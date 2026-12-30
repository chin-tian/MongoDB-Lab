import argparse
import hashlib
import json
import subprocess
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from itertools import batched
from pathlib import Path

import psutil
from pymongo import MongoClient, ReadPreference, WriteConcern, errors

if __package__:
    from . import resource_check as resources
    from .mongo_check import role
else:
    import resource_check as resources
    from mongo_check import role

HOST, PORT = '127.0.0.1', 27117
LOCAL_CONFIG = resources.ROOT / 'config/standalone.local.json'
# Pin both paths independently of the local file. Editing it cannot redirect a launch.
PATHS_SHA256 = '44d123954d4e4a5920f1a8cce582c7bb4222c91635fddb64c388dc8aa5d525ac'
DB = 'mongo_course_lab'
SOURCE = resources.ROOT / 'results/raw/stage-02A/20261227-004156-121/default'
ORDER_SHA = '4cb66f6cd079c8a263a9a257ee82bf44b684605b5a454d0470d6365419027236'
MANIFEST_SHA = '81e5b2d99232d0bf9654d2be7412492147499c07452b678378cc2701f40156cb'
GIB = resources.GIB
CACHE = 0.5
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MARKER = 'MongoDB-Performance-Lab/2B/127.0.0.1/27117/v1'


class Refused(RuntimeError):
    pass


def require(ok, reason):
    if not ok:
        raise Refused(reason)


def local_paths(path=LOCAL_CONFIG):
    if not path.exists():
        return None, None
    require(path.resolve() == path and path.is_file(), 'invalid local path configuration')
    try:
        config = json.loads(path.read_text(encoding='utf-8-sig'))
        base, exe = config['data_root'], config['mongod']
        require(isinstance(base, str) and isinstance(exe, str), 'missing local paths')
    except (OSError, ValueError, KeyError, TypeError):
        raise Refused('invalid local path configuration') from None
    fingerprint = hashlib.sha256((base + '\0' + exe).encode('utf-8')).hexdigest()
    require(fingerprint == PATHS_SHA256, 'local paths not approved')
    return Path(base), Path(exe)


APPROVED_PATHS = local_paths()
BASE, EXE = APPROVED_PATHS


def digest(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def check_source(folder=SOURCE):
    manifest = folder / 'manifest.json'
    require(digest(manifest) == MANIFEST_SHA, 'unexpected input manifest')
    m = json.loads(manifest.read_text(encoding='utf-8'))
    require(m['orders'] == 10000 and m['sha256']['orders.jsonl'] == ORDER_SHA, 'wrong batch')
    for name, sha in m['sha256'].items():
        require(digest(folder / name) == sha, 'input file mismatch: ' + name)
    return len(m['sha256'])


def rows(name):
    with (SOURCE / name).open(encoding='utf-8') as stream:
        for line in stream:
            yield json.loads(line)


def orders():
    for doc in rows('orders.jsonl'):
        ms = doc.pop('created_at_ms')
        require(type(ms) is int, 'invalid milliseconds')
        doc['created_at'] = EPOCH + timedelta(milliseconds=ms)
        yield doc


def compare_answers(query):
    mismatches, checked, boundary = [], 0, False
    for expected in rows('expected.jsonl'):
        uid, status = expected['user_id'], expected['status']
        ids = query(uid, status)
        checked += 1
        if ids != expected['ids']:
            mismatches.append(dict(user_id=uid, status=status, expected=expected['ids'], actual=ids))
        if (uid, status) == (1, 'PAID'):
            boundary = len(ids) == 20 and ids[-1] == 82 and 67 not in ids
    return dict(checked=checked, matched=checked-len(mismatches), mismatches=mismatches,
                boundary_82_in_67_out=boundary)


def safe_target(host, port, base):
    require((host, port) == ('127.0.0.1', 27117), 'target not approved')
    require(base is not None and EXE is not None, 'local paths not configured')
    require((base, EXE) == APPROVED_PATHS, 'target not approved')


def check_directory(base):
    for path in (base.parent, base, base / '.lab-owner'):
        require(not path.is_symlink() and not path.is_junction() and path.resolve() == path,
                'redirected experiment path')
    if base.exists() and any(base.iterdir()):
        marker = base / '.lab-owner'
        require(marker.is_file() and marker.read_text(encoding='ascii') == MARKER,
                'unrecognized nonempty experiment directory')


def port_available(ports):
    for key in ('listening', 'ipv4_excluded', 'ipv6_excluded'):
        require(ports.get(key) is not None and PORT not in ports[key], 'unavailable port: ' + key)


def busy(row):
    return row['Input'] + row['Output'] >= 4096


def check_budget(rows):
    require(len(rows) == 6, 'incomplete sampling')
    require(all(r.get(k) is not None for r in rows[1:] for k in ('Input', 'Output')),
            'missing paging counters')
    require(min(r['available'] for r in rows) >= 3 * GIB, 'less than 3 GiB available')
    require(min(r['headroom'] for r in rows) >= 1.5 * GIB, 'insufficient commit headroom')
    require(min(r['disk']['E'] for r in rows) >= 2 * GIB, 'insufficient experiment disk')
    require(not any(all(map(busy, rows[i:i+3])) for i in range(1, 4)), 'sustained page activity')
    timestamps = [datetime.fromisoformat(r['time']) for r in rows]
    require(all(4.5 <= (b-a).total_seconds() <= 8 for a,b in zip(timestamps, timestamps[1:])),
            'unstable sampling intervals')


class Guard:
    """Keep checking page rates during startup, loading and verification."""
    def __init__(self, emit):
        self.emit = emit
        self.fault = None
        self.last = time.monotonic()
        self.active = True
        self.thread = threading.Thread(target=self.watch, daemon=True)

    def watch(self):
        recent = deque(maxlen=3)
        try:
            while self.active:
                for i, row in enumerate(resources.samples()):
                    if not self.active:
                        return
                    self.last = time.monotonic()
                    if i:
                        self.emit('monitor', **row)
                        recent.append(busy(row))
                        if len(recent) == 3 and all(recent):
                            self.fault = 'sustained page activity'
                            return
        except Exception:
            self.fault = 'monitor failed'

    def check(self, phase=None):
        row = resources.memory()
        if phase:
            self.emit(phase, **row)
        require(not self.fault, self.fault)
        require(time.monotonic() - self.last < 10, 'monitor stalled')
        require(row['headroom'] >= GIB and row['disk']['E'] >= GIB, 'low commit or disk space')
        if row['available'] < 1.5 * GIB:
            self.emit('low_memory', **row)
            time.sleep(5)
            row = resources.memory()
            self.emit('recheck', **row)
            require(row['available'] >= 1.5 * GIB, 'two low memory readings')


def crud(collection, batch, authorize, emit):
    key = {'_id': str(uuid.uuid4()), 'batch': batch}
    confirmed = False
    emit('crud_key', **key)
    try:
        authorize()
        inserted = collection.insert_one({**key, 'state': 'created'})
        require(inserted.acknowledged and inserted.inserted_id == key['_id'], 'unconfirmed insert')
        confirmed = True
        require(collection.find_one(key) == {**key, 'state': 'created'}, 'created mismatch')
        authorize()
        update = collection.update_one({**key, 'state': 'created'}, {'$set': {'state': 'verified'}})
        require(update.acknowledged and update.matched_count == update.modified_count == 1,
                'update count mismatch')
        require(collection.find_one(key) == {**key, 'state': 'verified'}, 'verified mismatch')
        authorize()
        deleted = collection.delete_one({**key, 'state': 'verified'})
        require(deleted.acknowledged and deleted.deleted_count == 1, 'delete count mismatch')
        confirmed = False
        require(collection.find_one(key) is None, 'record remains')
        emit('crud_ok', acknowledged=True, created=True, verified=True, matched=1, modified=1,
             deleted=1, absent=True)
    except Exception:
        # Resolve uncertain outcomes by reading this exact key. Never broaden cleanup.
        try:
            authorize()
            remaining = collection.find_one(key)
            emit('crud_failure_check', found=remaining is not None, confirmed=confirmed)
            if confirmed and remaining and remaining.get('state') in ('created', 'verified'):
                authorize()
                clean = collection.delete_one({**key, 'state': remaining['state']})
                emit('cleanup', removed=clean.acknowledged and clean.deleted_count == 1,
                     absent=collection.find_one(key) is None)
        except Exception:
            emit('manual_key_check_needed')
        raise


def load_orders(db, name, authorize, guard, emit):
    check_source()
    guard.check('before_load')
    authorize()
    collection = db.create_collection(name)
    count = 0
    for chunk in batched(orders(), 500):
        authorize()
        result = collection.insert_many(list(chunk), ordered=True)
        require(result.acknowledged and len(result.inserted_ids) == len(chunk), 'batch not confirmed')
        count += len(chunk)
        emit('load', collection=name, acknowledged=count)
    guard.check('after_load')
    total = collection.count_documents({})
    emit('counts', imported=count, actual=total)
    require(total == count == 10000, 'order count mismatch')
    require(collection.count_documents({'created_at': {'$type': 'date'}}) == total, 'date type mismatch')
    return collection


def pilot(db, batch, authorize, guard, emit):
    collection = load_orders(db, 'pilot_' + batch, authorize, guard, emit)

    def query(uid, status):
        guard.check()
        cursor = collection.find({'user_id': uid, 'status': status}, {'_id': 1})
        return [d['_id'] for d in cursor.sort([('created_at', -1), ('_id', -1)]).limit(20)]

    answers = compare_answers(query)
    emit('answers', **answers)
    require(answers['matched'] == answers['checked'] == 401 and answers['boundary_82_in_67_out'],
            'query mismatch')
    guard.check('after_queries')


class Standalone:
    def __init__(self, batch, emit):
        self.batch, self.emit = batch, emit
        self.folder = BASE / batch
        self.dbpath = self.folder / 'db'
        self.log = self.folder / 'mongod.log'
        self.child = self.client = self.started = None
        self.guard = Guard(emit)

    def preflight(self):
        safe_target(HOST, PORT, BASE)
        check_directory(BASE)
        require(not self.folder.exists(), 'batch directory already exists')
        require(EXE.is_file() and EXE.resolve() == EXE, 'unexpected mongod executable')
        help_text = subprocess.check_output([str(EXE), '--help'], timeout=10)
        require(b'--wiredTigerCacheSizeGB' in help_text, 'unsupported cache option')
        rows = list(resources.samples())
        self.emit('preflight', samples=rows, minimum=min(r['available'] for r in rows))
        check_budget(rows)
        ports = resources.port_check()
        self.emit('ports', **ports)
        port_available(ports)

    def start(self):
        safe_target(HOST, PORT, BASE)
        check_directory(BASE)
        BASE.mkdir(parents=True, exist_ok=True)
        if not any(BASE.iterdir()):
            with (BASE / '.lab-owner').open('x', encoding='ascii') as f:
                f.write(MARKER)
        check_directory(BASE)
        self.folder.mkdir()
        self.dbpath.mkdir()
        args = [str(EXE), '--bind_ip', HOST, '--port', str(PORT), '--dbpath', str(self.dbpath),
                '--logpath', str(self.log), '--wiredTigerCacheSizeGB', str(CACHE)]
        require(resources.memory()['available'] >= 3 * GIB, 'memory decreased before launch')
        self.child = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
        self.started = psutil.Process(self.child.pid).create_time()
        self.emit('started', pid=self.child.pid, created=self.started, dbpath=str(self.dbpath))

    def os_identity(self):
        safe_target(HOST, PORT, BASE)
        require(self.child is not None and self.child.poll() is None, 'child no longer running')
        proc = psutil.Process(self.child.pid)
        require(proc.create_time() == self.started and Path(proc.exe()) == EXE, 'process mismatch')
        listeners = [(c.pid, c.laddr.ip, c.laddr.port) for c in psutil.net_connections('tcp')
                     if c.status == 'LISTEN' and (c.laddr.port == PORT or c.pid == self.child.pid)]
        if not listeners:
            return False
        require(listeners == [(proc.pid, HOST, PORT)], 'listener mismatch')
        return True

    def status(self, require_cache=False):
        require(self.os_identity(), 'no verified listener')
        if self.client is None:
            self.client = MongoClient(host=HOST, port=PORT, directConnection=True,
                                      serverSelectionTimeoutMS=2000, connectTimeoutMS=1500,
                                      socketTimeoutMS=6000, timeoutMS=8000, retryWrites=False,
                                      retryReads=False, tz_aware=True, appname='MongoDB-Lab-2B')
        admin = self.client.admin
        require(role(admin.command('hello')) == 'standalone', 'unexpected server role')
        parsed = admin.command('getCmdLineOpts')['parsed']
        require(Path(parsed['storage']['dbPath']) == self.dbpath and self.dbpath.resolve() == self.dbpath
                and parsed['net']['port'] == PORT and parsed['net']['bindIp'] in (HOST, [HOST]),
                'server configuration mismatch')
        status = admin.command('serverStatus')
        require(status['pid'] == self.child.pid, 'server PID mismatch')
        require(status['process'] in ('mongod', 'mongod.exe') or Path(status['process']) == EXE,
                'server executable mismatch')
        if require_cache:
            cache = status['wiredTiger']['cache']['maximum bytes configured']
            self.emit('ready', role='standalone', server=status['version'], cache_bytes=cache,
                      rss=psutil.Process(self.child.pid).memory_info().rss, port=PORT)
            require(cache == int(CACHE * GIB), 'unexpected effective cache')

    def ready(self, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.os_identity():
                try:
                    self.status(require_cache=True)
                    return
                except errors.ConnectionFailure:
                    pass
            time.sleep(0.4)
        raise Refused('startup timed out')

    def authorize(self):
        self.guard.check()
        self.status()

    def stop(self):
        if self.child is None:
            return
        try:
            if self.child.poll() is None:
                self.status()
                try:
                    self.client.admin.command({'shutdown': 1, 'timeoutSecs': 5})
                except errors.AutoReconnect:
                    # A normal shutdown also closes the connection. Verify via the OS.
                    pass
                self.child.wait(timeout=45)
            ports = resources.port_check()
            released = PORT not in ports['listening']
            self.emit('stopped', exit_code=self.child.returncode, released=released,
                      original_listening=27017 in ports['listening'])
            require(released and self.child.returncode == 0, 'unexpected exit or port still occupied')
        finally:
            if self.client is not None:
                self.client.close()
            if self.child.poll() is None:
                self.emit('manual_review', pid=self.child.pid, started=self.started, port=PORT)

    def experiment(self):
        db = self.client.get_database(DB, write_concern=WriteConcern(w=1, wtimeout=5000),
                                      read_preference=ReadPreference.PRIMARY)
        crud(db['connection_check'], self.batch, self.authorize, self.emit)
        pilot(db, self.batch, self.authorize, self.guard, self.emit)

    def run(self):
        self.preflight()
        self.guard.last = time.monotonic()
        self.guard.thread.start()
        try:
            self.start()
            self.ready()
            self.guard.check('after_start')
            self.experiment()
        finally:
            self.guard.active = False
            self.stop()
            self.guard.thread.join(timeout=6)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--run', action='store_true', help='Run the guarded standalone lifecycle')
    args = parser.parse_args()
    safe_target(HOST, PORT, BASE)
    batch = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    print('Target', HOST, PORT, 'cache GiB', CACHE, 'batch', batch, flush=True)
    print('Sequence: preflight > start > identity > CRUD > load > 401 checks > shutdown')
    if not args.run:
        print('Offline preview only. SHA-256 checks:', check_source(), 'converted:', sum(1 for _ in orders()))
        return 0
    folder = resources.ROOT / 'results/raw/stage-02B' / batch
    require(folder.resolve() == folder, 'redirected evidence path')
    subprocess.run(['git', 'check-ignore', '-q', '--', str(folder / 'events.jsonl')],
                   check=True, cwd=resources.ROOT)
    folder.mkdir(parents=True, exist_ok=False)
    print('Evidence', folder.relative_to(resources.ROOT), flush=True)
    with (folder / 'events.jsonl').open('x', encoding='utf-8') as f:
        lock = threading.Lock()

        def emit(event, **fields):
            with lock:
                print(json.dumps(dict(event=event, at=datetime.now().isoformat(), **fields)),
                      file=f, flush=True)
            if event in ('preflight', 'ports', 'ready', 'crud_ok', 'counts', 'answers', 'stopped',
                         'manual_review', 'error', 'done'):
                print(event, {k: v for k, v in fields.items() if k not in
                              ('samples', 'mismatches', 'pid', 'started')}, flush=True)

        try:
            emit('source', hashes=check_source())
            Standalone(batch, emit).run()
        except Exception as exc:
            emit('error', kind=type(exc).__name__, reason=str(exc) if isinstance(exc, Refused) else None,
                 code=getattr(exc, 'code', None), winerror=getattr(exc, 'winerror', None))
            return 1
        emit('done', success=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
