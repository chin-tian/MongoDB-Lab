import argparse
import json
import math
import platform
import re
import statistics
import subprocess
import threading
import time
import traceback
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime
from time import perf_counter_ns

import pymongo
from bson import json_util
from pymongo import errors, monitoring

if __package__:
    from . import standalone_lab as lab
else:
    import standalone_lab as lab

require = lab.require
ROOT = lab.resources.ROOT
OUT = ROOT / 'results/raw/stage-03S'
SORT = [('created_at', -1), ('_id', -1)]
FIELDS = dict.fromkeys(['_id', 'user_id', 'status', 'created_at', 'amount_cents'], 1)
INDEXES = {'by_user': [('user_id', 1)],
           'recent': [('user_id', 1), ('status', 1), *SORT]}
ROUNDS = ['ABC', 'BCA', 'CAB']


def source():
    require(lab.check_source() == 5, 'unexpected manifest')
    counts = {}
    manifest = json.loads((lab.SOURCE / 'manifest.json').read_text())
    for name in manifest['sha256']:
        with (lab.SOURCE / name).open('rb') as stream:
            counts[name] = sum(1 for _ in stream)
    require(counts == {'orders.jsonl': 10000, 'expected.jsonl': 401, 'uniform.jsonl': 1000,
                       'hot.jsonl': 1000, 'hot_users.json': 1}, 'line count mismatch')
    requests = list(lab.rows('uniform.jsonl'))
    require(Counter(r['user_id'] for r in requests) == {u: 10 for u in range(1, 101)}
            and all(r['status'] == 'PAID' and r['request_id'] == i
                    for i, r in enumerate(requests, 1)), 'workload mismatch')
    return requests, dict(lines=counts, sha256=manifest['sha256'])


def target(token):
    lab.safe_target(lab.HOST, lab.PORT, lab.BASE)
    require(re.fullmatch(r'[0-9]{12}_[0-9]{6}', token), 'invalid batch')
    return 's3_' + token, 'lab_s3_' + token


def fetch(col, uid, status, comment=None):
    return list(col.find({'user_id': uid, 'status': status}, FIELDS, comment=comment)
                .sort(SORT).limit(20))


def ids(docs):
    return [d['_id'] for d in docs]


def metrics(rows, seconds):
    values = sorted(r['ns']/1e6 for r in rows if not r['error'])
    n = len(values)
    return dict(success=n, failures=len(rows)-n, timeouts=sum(r['timeout'] for r in rows),
                error_pct=100*(len(rows)-n)/len(rows) if rows else None, seconds=seconds,
                p50=values[math.ceil(.50*n)-1] if n else None,
                p95=values[math.ceil(.95*n)-1] if n else None, qps=n/seconds if seconds else None)


def measure(requests, query, guard):
    rows = []
    begin = perf_counter_ns()
    for req in requests:
        if guard.fault or time.monotonic()-guard.last >= 10:
            break
        error, timeout, result = None, False, []
        start = perf_counter_ns()
        try:
            result = query(req['user_id'], req['status'])
        except errors.PyMongoError as exc:
            error, timeout = type(exc).__name__, exc.timeout
        elapsed = perf_counter_ns()-start
        rows.append(dict(**req, ns=elapsed, error=error, timeout=timeout, result=result))
        if timeout or error in ('AutoReconnect', 'ConnectionFailure'):
            break
    wall = (perf_counter_ns()-begin)/1e9
    for row in rows:
        row['ids'] = ids(row.pop('result'))
    return rows, metrics(rows, wall)


def verify(rows, answers):
    return [r['request_id'] for r in rows if not r['error']
            and r['ids'] != answers[r['user_id'], r['status']]]


def change(old, new, reduction=False):
    if old and new is not None:
        return (old-new if reduction else new-old)*100/old


def summarize(rounds):
    def spread(values):
        valid = [v for v in values if v is not None]
        if valid:
            return dict(median=statistics.median(valid), low=min(valid), high=max(valid))
    groups = {g: {k: spread([r[g][k] for r in rounds]) for k in ('p50', 'p95', 'qps')}
              for g in 'ABC'}
    pairs = {}
    for a, b in ('AB', 'BC', 'AC'):
        pairs[a+b] = {}
        for key in ('p95', 'qps'):
            values = [change(r[a][key], r[b][key], key == 'p95') for r in rounds]
            pairs[a+b][key] = dict(values=values, spread=spread(values))
    return dict(groups=groups, pairs=pairs)


class Listener(monitoring.CommandListener):
    def __init__(self):
        self.events = []
        self.pending = {}

    def started(self, event):
        if event.command_name not in ('find', 'getMore'):
            return
        cmd = event.command
        row = dict(command=event.command_name, request=event.request_id,
                   ns=event.database_name+'.'+cmd.get('find', cmd.get('collection', '')),
                   comment=cmd.get('comment'), start_ns=perf_counter_ns(), outcome='pending')
        self.pending[event.request_id] = row
        self.events.append(row)

    def finish(self, event, outcome):
        row = self.pending.pop(event.request_id, None)
        if row is not None:
            row.update(outcome=outcome, driver_us=event.duration_micros, end_ns=perf_counter_ns())

    def succeeded(self, event):
        self.finish(event, 'ok')

    def failed(self, event):
        self.finish(event, 'failed')


def associate(issued, driver, server):
    maps = []
    for records in (driver, server):
        index = defaultdict(list)
        for r in records:
            index[r['ns'], r['comment']].append(r)
        maps.append(index)
    joined = []
    for row in issued:
        d, s = [m[row['ns'], row['comment']] for m in maps]
        joined.append(dict(**row, driver=d, server=s, missing=not d or not s,
                           duplicate=len(d)>1 or len(s)>1))
    return joined, dict(sent=len(joined), success=sum(r['ok'] for r in issued),
                        linked=sum(not r['missing'] and not r['duplicate'] for r in joined),
                        missing=sum(r['missing'] for r in joined),
                        duplicate=sum(r['duplicate'] for r in joined))


def profile_state(db):
    cfg = db.command({'profile': -1})
    return {key: cfg[key] for key in ('was', 'filter', 'slowms', 'sampleRate') if key in cfg}


@contextmanager
def profiling(db, condition, emit, identity):
    before = profile_state(db)
    emit('before', state=before)
    require(before['was'] == 0, 'unexpected active profiler')
    identity()
    try:
        try:
            db.command({'profile': 1, 'filter': condition})
        except errors.OperationFailure as exc:
            emit('unavailable', code=exc.code, kind=type(exc).__name__)
            yield False
        else:
            emit('enabled', state=profile_state(db))
            yield True
    finally:
        identity()
        if profile_state(db) != before:
            db.command({'profile': before['was'], 'filter': before.get('filter', 'unset')})
        after = profile_state(db)
        emit('restored', state=after, equal=after == before)
        require(after == before, 'profiler restore failed')


def profiles(db, condition):
    fields = ('ns op ts planSummary keysExamined docsExamined nreturned hasSortStage millis '
              'cpuNanos workingMillis durationMicros planningTimeMicros responseLength '
              'numYield fromPlanCache queryFramework command.comment').split()
    rows = []
    for row in db['system.profile'].find(condition, {**dict.fromkeys(fields, 1), '_id': 0}):
        row['comment'] = row.pop('command')['comment']
        rows.append(row)
    return rows


def stages(tree):
    if isinstance(tree, dict):
        if 'stage' in tree:
            yield tree
        for v in tree.values():
            yield from stages(v)
    elif isinstance(tree, list):
        for v in tree:
            yield from stages(v)


def explain(col, uid):
    command = dict(find=col.name, filter=dict(user_id=uid, status='PAID'),
                   projection=FIELDS, sort=dict(SORT), limit=20)
    plan = col.database.command({'explain': command, 'verbosity': 'executionStats'})
    stats = plan['executionStats']
    nodes = list(stages(plan['queryPlanner']['winningPlan']))
    path = [n['stage'] for n in nodes]
    return dict(uid=uid, docs=stats['totalDocsExamined'], keys=stats['totalKeysExamined'],
                returned=stats['nReturned'], path=path, sort='SORT' in path,
                collscan='COLLSCAN' in path, indexes=[n['indexName'] for n in nodes if 'indexName' in n],
                amplification=stats['totalDocsExamined']/stats['nReturned'] if stats['nReturned'] else None,
                plan=plan)

class Experiment(lab.Standalone):
    def __init__(self, token, folder, emit, requests):
        batch, self.name = target(token)
        super().__init__(batch, emit)
        self.out = folder
        self.requests = requests
        self.answers = {(r['user_id'], r['status']): r['ids'] for r in lab.rows('expected.jsonl')}

    def save(self, name, data):
        with (self.out / (name+'.json')).open('x', encoding='utf-8') as f:
            f.write(json_util.dumps(data))

    def prepare(self, db, group):
        self.authorize()
        require(db.name == self.name and db.client is self.client, 'foreign database')
        col = lab.load_orders(db, 'orders_'+group.lower(), self.authorize, self.guard, self.emit)
        builds = {}
        expected = {'_id_': [('_id', 1)]}
        for name in list(INDEXES)[:'ABC'.index(group)]:
            self.authorize()
            start = perf_counter_ns()
            col.create_index(INDEXES[name], name=name)
            builds[name] = (perf_counter_ns()-start)/1e6
            expected[name] = INDEXES[name]
        actual = {k: v['key'] for k, v in col.index_information().items()}
        require(actual == expected, 'index definition mismatch')
        # Full readback in source ID order, including exact decoded field types.
        for doc, ref in zip(col.find().sort('_id', 1), lab.orders(), strict=True):
            require(doc == ref and all(type(doc[k]) is type(v) for k, v in ref.items()),
                    'document mismatch')
        def lookup(uid, status):
            self.guard.check()
            return ids(fetch(col, uid, status))
        checks = lab.compare_answers(lookup)
        self.save(group+'-validation', dict(**checks, documents=10000, indexes=actual,
                                           build_ms=builds, boundary=lookup(1, 'PAID')))
        self.emit('validated', group=group, matched=checks['matched'], builds=builds)
        require(checks['matched'] == checks['checked'] == 401 and checks['boundary_82_in_67_out'],
                'ordered answers differ')
        return col

    def trace(self, col, group):
        self.authorize()
        listener = Listener()
        prefix = self.batch+'-'+group+'-'
        condition = {'ns': col.full_name, 'op': 'query', 'command.find': col.name,
                     'command.comment': {'$regex': '^'+prefix}}
        issued, server = [], []
        def record(phase, **details):
            self.emit('profiler', group=group, phase=phase, **details)

        with pymongo.MongoClient(host=lab.HOST, port=lab.PORT, directConnection=True,
                                 event_listeners=[listener], retryReads=False, retryWrites=False,
                                 appname='Lab3S-trace', tz_aware=True, timeoutMS=8000,
                                 serverSelectionTimeoutMS=2000, connectTimeoutMS=1500,
                                 socketTimeoutMS=6000) as client:
            db = client[self.name]
            require(client.admin.command('serverStatus')['pid'] == self.child.pid,
                    'diagnostic PID mismatch')
            def issue(req, tag):
                self.guard.check()
                comment = prefix+tag+str(req['request_id'])
                row = dict(**req, comment=comment, ns=col.full_name, ok=False)
                issued.append(row)
                start = perf_counter_ns()
                docs = fetch(db[col.name], req['user_id'], req['status'], comment)
                row.update(business_ns=perf_counter_ns()-start, ok=True, ids=ids(docs))
                require(row['ids'] == self.answers[req['user_id'], req['status']], 'trace mismatch')

            try:
                with profiling(col.database, condition, record, self.status) as enabled:
                    for req in self.requests[:5]:
                        issue(req, 'probe')
                    if enabled:
                        server = profiles(col.database, condition)
                        record('probe', found=len(server))
                    for req in self.requests[:100]:
                        issue(req, 'q')
                    if enabled:
                        server = profiles(col.database, condition)
            finally:
                self.save(group+'-trace', dict(issued=issued, events=listener.events, server=server))
            joined, counts = associate(issued[5:], listener.events, server)
            self.save(group+'-join', dict(counts=counts, rows=joined))
            self.emit('trace', group=group, **counts)

    def replay(self, col, label):
        self.authorize()
        state = profile_state(col.database)
        require(state['was'] == 0 and 'filter' not in state, 'profiling still enabled')
        for req in self.requests[:100]:
            self.guard.check()
            docs = fetch(col, req['user_id'], req['status'])
            require(ids(docs) == self.answers[req['user_id'], req['status']], 'warmup mismatch')
        self.guard.check('before_'+label)
        rows, stats = measure(self.requests, lambda u, s: fetch(col, u, s), self.guard)
        wrong = verify(rows, self.answers)
        self.save(label, dict(rows=rows, stats=stats, wrong=wrong, profile=state))
        self.emit('timing', label=label, **stats, wrong=len(wrong))
        self.guard.check('after_'+label)
        require(len(rows) == 1000 and not wrong and not stats['timeouts'], 'invalid timing round')
        return stats

    def experiment(self):
        self.authorize()
        require(self.name not in self.client.list_database_names(), 'database exists')
        db = self.client.get_database(self.name, write_concern=pymongo.WriteConcern(w=1, wtimeout=5000))
        cols = {}
        for group in 'ABC':
            col = cols[group] = self.prepare(db, group)
            if group == 'A':
                self.replay(col, 'explore-A')
            plans = [explain(col, u) for u in (1, 8, 91)]
            self.save(group+'-plans', plans)
            self.emit('plan', group=group, **{k:v for k,v in plans[0].items() if k != 'plan'})
            self.trace(col, group)
        rounds = []
        for i, order in enumerate(ROUNDS, 1):
            rounds.append({g: self.replay(cols[g], f'r{i}-{g}') for g in order})
        sizes = {}
        for g, col in cols.items():
            stats = db.command('collStats', col.name)
            sizes[g] = {k: stats[k] for k in ('indexSizes', 'totalIndexSize', 'count')}
        self.save('summary', dict(rounds=rounds, sizes=sizes, **summarize(rounds)))
        self.emit('source_recheck', hashes=lab.check_source())


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--run', action='store_true')
    args = parser.parse_args()
    token = datetime.now().strftime('%y%m%d%H%M%S_%f')
    batch, name = target(token)
    requests, data = source()
    print('3S', lab.HOST, lab.PORT, 'cache GiB', lab.CACHE, data['lines'], flush=True)
    if not args.run:
        print('Offline only. Five hashes OK. A exploration, A/B/C traces, then', ROUNDS)
        return 0
    folder = OUT / batch
    require(folder.resolve() == folder, 'redirected output')
    for filename in ('events.jsonl', 'summary.json'):
        subprocess.run(['git', 'check-ignore', '-q', '--', str(folder / filename)], cwd=ROOT, check=True)
    folder.mkdir(parents=True, exist_ok=False)
    print('Evidence', folder.relative_to(ROOT), flush=True)
    with (folder / 'events.jsonl').open('x', encoding='utf-8') as stream:
        lock = threading.Lock()
        buffered = []

        def emit(event, **fields):
            row = dict(event=event, at=datetime.now().astimezone().isoformat(), **fields)
            with lock:
                buffered.append(row)
                if event == 'monitor':
                    return
                for item in buffered:
                    print(json_util.dumps(item), file=stream)
                stream.flush()
                buffered.clear()
            if event in ('preflight', 'ready', 'validated', 'timing', 'trace', 'plan',
                         'stopped', 'manual_review', 'error', 'done'):
                print(event, {k:v for k,v in fields.items() if k not in ('samples','pid','started')},
                      flush=True)
        run = Experiment(token, folder, emit, requests)
        run.save('manifest', dict(batch=batch, database=name, python=platform.python_version(),
                                  driver=pymongo.version, input=data, rounds=ROUNDS, fields=FIELDS,
                                  sort=SORT, warmup=100, percentile='nearest rank',
                                  script=lab.digest(lab.resources.ROOT / 'scripts/performance_lab.py')))
        try:
            run.run()
        except Exception as exc:
            emit('error', kind=type(exc).__name__, code=getattr(exc, 'code', None),
                 reason=str(exc) if isinstance(exc, lab.Refused) else None,
                 frames=[(f.name, f.lineno) for f in traceback.extract_tb(exc.__traceback__)])
            return 1
        emit('done', success=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
