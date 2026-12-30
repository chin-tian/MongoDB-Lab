import ctypes as ct
import json
import shutil
import statistics
import subprocess
import time
from datetime import datetime
from pathlib import Path

GIB = 2**30
ROOT = Path(__file__).resolve().parents[1]
PORTS = (27017, 27117, 27217, 27218, 27219, 27228)


class PerformanceInfo(ct.Structure):
    _fields_ = (
        [('cb', ct.c_ulong)]
        + [(k, ct.c_size_t) for k in (
            'CommitTotal CommitLimit CommitPeak PhysicalTotal PhysicalAvailable '
            'SystemCache KernelTotal KernelPaged KernelNonpaged PageSize').split()]
        + [(k, ct.c_ulong) for k in ('HandleCount', 'ProcessCount', 'ThreadCount')]
    )


class CounterValue(ct.Structure):
    _fields_ = [('status', ct.c_ulong), ('value', ct.c_double)]


def memory():
    info = PerformanceInfo()
    if not ct.windll.psapi.GetPerformanceInfo(ct.byref(info), ct.sizeof(info)):
        raise ct.WinError()
    return {
        'time': datetime.now().astimezone().isoformat(timespec='milliseconds'),
        'available': info.PhysicalAvailable * info.PageSize,
        'physical': info.PhysicalTotal * info.PageSize,
        'commit': info.CommitTotal * info.PageSize,
        'limit': info.CommitLimit * info.PageSize,
        'headroom': (info.CommitLimit - info.CommitTotal) * info.PageSize,
        'disk': {d: shutil.disk_usage(d + ':/').free for d in 'CDE'},
    }


def samples():
    pdh = ct.WinDLL('pdh')
    query = ct.c_void_p()
    counters = {}
    try:
        if not pdh.PdhOpenQueryW(None, 0, ct.byref(query)):
            for key in ('Input', 'Output'):
                handle = ct.c_void_p()
                path = rf'\Memory\Pages {key}/sec'
                if not pdh.PdhAddEnglishCounterW(query, path, 0, ct.byref(handle)):
                    counters[key] = handle
        for index in range(6):
            if index:
                time.sleep(5)
            row = memory()
            ready = query and pdh.PdhCollectQueryData(query) == 0 and index
            for key in ('Input', 'Output'):
                value = CounterValue()
                rate = None
                if ready and key in counters:
                    status = pdh.PdhGetFormattedCounterValue(
                        counters[key], 0x200, None, ct.byref(value))
                    if not status and value.status in (0, 1):
                        rate = round(value.value, 2)
                row[key] = rate
            yield row
    finally:
        if query:
            pdh.PdhCloseQuery(query)


def port_check():
    def lines(*args):
        return subprocess.check_output(args, timeout=15).decode('ascii', 'replace').splitlines()

    listeners = set()
    for line in lines('netstat.exe', '-ano'):
        parts = line.split()
        if len(parts) >= 5 and parts[0] == 'TCP' and parts[3] == 'LISTENING':
            listeners.add(int(parts[1].rsplit(':', 1)[1]))
    checks = {'listening': sorted(listeners.intersection(PORTS))}
    for family in ('ipv4', 'ipv6'):
        ranges = []
        for line in lines('netsh.exe', 'interface', family, 'show',
                          'excludedportrange', 'protocol=tcp'):
            parts = line.split()
            if len(parts) >= 2 and parts[0].isdigit() and parts[1].isdigit():
                ranges.append((int(parts[0]), int(parts[1])))
        checks[family + '_excluded'] = (
            [p for p in PORTS if any(lo <= p <= hi for lo, hi in ranges)]
            if ranges else None)
    return checks


def main():
    folder = ROOT / 'results/raw/stage-02A-recheck' / datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    if not folder.resolve().is_relative_to(ROOT):
        raise SystemExit('Output outside project')
    subprocess.run(['git', 'check-ignore', '-q', '--', str(folder / 'samples.jsonl')],
                   cwd=ROOT, check=True)
    folder.mkdir(parents=True, exist_ok=False)
    print(folder.relative_to(ROOT), flush=True)
    print('Time | available commit limit headroom C D E (GiB) | pages in/out per second')
    rows = []
    with (folder / 'samples.jsonl').open('x', encoding='utf-8') as f:
        for row in samples():
            rows.append(row)
            print(json.dumps(row), file=f, flush=True)
            sizes = [row[k] for k in ('available', 'commit', 'limit', 'headroom')]
            print(row['time'][11:19], *(f'{n/GIB:.3f}' for n in sizes + list(row['disk'].values())),
                  row['Input'], row['Output'], flush=True)
    free = [r['available'] for r in rows]
    print('Available GiB min/avg/max:', *(round(fn(free)/GIB, 6)
          for fn in (min, statistics.mean, max)), 'min bytes:', min(free))
    ports = port_check()
    print('TCP snapshot (null = unknown):', ports)
    with (folder / 'ports.json').open('x', encoding='utf-8') as f:
        json.dump(ports, f, indent=2)


if __name__ == '__main__':
    main()
