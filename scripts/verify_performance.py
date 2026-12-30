import argparse
import hashlib
import json
import math
import re
from pathlib import Path
from statistics import median

RAW = Path(__file__).resolve().parents[1] / 'results/raw'
SOURCE = RAW / 'stage-02A/20261227-004156-121/default'


def check(ok, label):
    if not ok:
        raise ValueError(label)


def lines(path):
    return [json.loads(row) for row in path.read_text(encoding='utf8').splitlines()]


def audit(batch):
    check(re.fullmatch(r's3_[0-9]{12}_[0-9]{6}', batch), 'batch name')
    folder = RAW / 'stage-03S' / batch
    check(folder.resolve() == folder, 'redirected batch')

    def read(name):
        return json.loads((folder / (name+'.json')).read_text(encoding='utf8'))

    manifest = read('manifest')
    check(manifest['batch'] == batch, 'manifest batch')
    for name, digest in manifest['input']['sha256'].items():
        check(name in ('orders.jsonl','expected.jsonl','uniform.jsonl','hot.jsonl','hot_users.json')
              and hashlib.sha256((SOURCE/name).read_bytes()).hexdigest() == digest, 'source hash')
    expected = {(x['user_id'], x['status']): x['ids'] for x in lines(SOURCE/'expected.jsonl')}
    requests = lines(SOURCE/'uniform.jsonl')
    events = lines(folder/'events.jsonl')
    summary = read('summary')
    check(events[-1]['event'] == 'done' and events[-1]['success'], 'incomplete experiment')
    stop, = [e for e in events if e['event'] == 'stopped']
    check(stop['released'] and stop['exit_code'] == 0, 'shutdown')
    for g in 'ABC':
        val = read(g+'-validation')
        check(val['documents'] == 10000 and val['matched'] == val['checked'] == 401
              and val['boundary'] == expected[1,'PAID'] and not val['mismatches'], g+' results')
        states = [e for e in events if e['event']=='profiler' and e['group']==g]
        check([e['phase'] for e in states] == ['before','enabled','probe','restored']
              and states[0]['state'] == states[-1]['state'] and states[-1]['equal']
              and states[2]['found']==5, g+' profiler')
        raw = read(g+'-trace')
        joined = read(g+'-join')['rows']
        check(len(joined)==100 and len(raw['issued'])==105, 'trace count')
        for req, row in zip(requests[:100], joined, strict=True):
            check(all(row[k]==v for k,v in req.items()) and row['ids']==expected[req['user_id'],'PAID'],
                  'trace order')
            for source, key in [('events','driver'),('server','server')]:
                records = [e for e in raw[source] if (e['ns'], e['comment']) == (row['ns'],row['comment'])]
                check(len(records)==1 and records == row[key], 'trace linkage')
            check(row['driver'][0]['outcome']=='ok' and row['server'][0]['nreturned']==20, 'trace return')
        print(g, '401/401, 100 linked, profiler restored, docs/keys/sort flags',
              sorted({(x['server'][0]['docsExamined'], x['server'][0]['keysExamined'],
                       x['server'][0].get('hasSortStage')) for x in joined}))
    reductions = []
    for i, order in enumerate(['ABC','BCA','CAB'],1):
        p95 = {}
        for g in order:
            label = f'r{i}-{g}'
            data = read(label)
            check(data['profile']['was']==0 and 'filter' not in data['profile'], label+' profiler')
            ns = []
            for req, row in zip(requests, data['rows'], strict=True):
                check(all(row[k]==v for k,v in req.items()) and not row['error'] and not row['timeout']
                      and row['ids']==expected[req['user_id'],req['status']], label+' result')
                ns.append(row['ns'])
            check(len(ns)==1000, label+' count')
            ns.sort()
            p95[g] = ns[949]
            stats = summary['rounds'][i-1][g]
            check(stats==data['stats'] and stats['p95']==ns[949]/1e6 and stats['p50']==ns[499]/1e6
                  and stats['success']==1000 and stats['failures']==stats['timeouts']==0
                  and math.isclose(stats['qps'],1000/stats['seconds']), label+' stats')
            print(label, 'P50/P95 ms', ns[499]/1e6, ns[949]/1e6, 'QPS', round(stats['qps'],2))
        reductions.append(100*(1-p95['C']/p95['A']))
    reported = summary['pairs']['AC']['p95']
    check(all(math.isclose(a,b) for a,b in zip(reductions,reported['values'],strict=True))
          and math.isclose(median(reductions),reported['spread']['median']), 'paired reduction')
    print('A->C P95 reductions (%)', [round(v,4) for v in reductions], 'median', round(median(reductions),4))
    print('9000/9000 verified, clean shutdown, port released')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('batch', help='Completed experiment directory name under results/raw/stage-03S')
    audit(parser.parse_args().batch)
