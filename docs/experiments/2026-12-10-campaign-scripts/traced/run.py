#!/usr/bin/env python3
"""Cluster-specific fresh-state Social Network SSD/NUMA ramp of a TRACED build (state/variant.json), Poisson arrivals (wrk2 -D exp). See protocol.json."""
import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import shutil
import traceback
import controller as c


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--rates', default='500,1000,1500,2000,' + ','.join(map(str, range(2200,8001,200))))
    p.add_argument('--prefix', default='sweep')
    p.add_argument('--no-overload-stop', action='store_true')
    p.add_argument('--resume', action='store_true', help='Reuse only completely preserved measured trials')
    args = p.parse_args()
    rates = list(map(int, args.rates.split(',')))
    with (c.ROOT/'campaign.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        results = []
        for rate in rates:
            label = f'{args.prefix}-{rate:05d}'
            directory = c.ROOT/label
            if directory.exists():
                if not args.resume or not (directory/f'rate-{rate:05d}'/'capture-preserved.json').exists():
                    raise FileExistsError(f'preserve existing incomplete trial: {directory}')
            else:
                c.deploy(label, 'off')
                c.measure(label, [rate], 180, 1001, point_warmup=30, connections=200, capture_snaplen=0)
            point = directory/f'rate-{rate:05d}'
            capture = point/'node-0.pcap'
            if capture.is_symlink():
                source = capture.resolve()
                saved = point/'node-0.saved.pcap'
                shutil.copyfile(source, saved)
                def digest(path):
                    with path.open('rb') as f:
                        h = hashlib.sha256()
                        for chunk in iter(lambda: f.read(1024*1024), b''):
                            h.update(chunk)
                        return h.hexdigest()
                original_hash = digest(source)
                assert digest(saved) == original_hash
                capture.unlink()
                saved.rename(capture)
                source.unlink()
                c.write(point/'capture-preserved.json', {'sha256':original_hash, 'bytes':capture.stat().st_size, 'copied_after_measurement':True})
            result = json.loads((point/'result.json').read_text())
            before = json.loads((directory/'pods-start.json').read_text())['items']
            after = json.loads((point/'pods.json').read_text())['items']
            end = json.loads((directory/'diag/pods-all.json').read_text())['items']
            identities = lambda pods: {v['metadata']['uid']:sum(s.get('restartCount',0) for s in v['status'].get('containerStatuses',[])) for v in pods}
            result['pods_replaced_or_restarted'] = identities(before) != identities(end)
            result['label'] = label
            results.append(result)
            c.write(c.ROOT/(args.prefix+'-results.json'), results)
            incomplete = result['completed_rps'] < rate * .85
            errors = result['non_2xx_3xx'] > .01 * result['completed_requests']
            saturated = result['p99_ms'] > 1000
            if (incomplete or errors or saturated or result['pods_replaced_or_restarted']) and not args.no_overload_stop:
                c.write(c.ROOT/(args.prefix+'-stop.json'), {'label':label,'reason':{'completed_below_85_percent':incomplete,'http_errors_above_1_percent':errors,'p99_above_1s':saturated,'pods_changed':result['pods_replaced_or_restarted']}})
                break
        c.status(stage='sweep-complete', prefix=args.prefix, points=len(results))

if __name__ == '__main__':
    try:
        main()
    except BaseException as error:
        c.status(stage='failed', error=repr(error))
        traceback.print_exc()
        raise
