"""Plot the failed trial without inventing HTTP timings for unsupported responses."""
from pathlib import Path
from datetime import datetime, timezone
import csv, gzip, json, sys
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
sys.path.insert(0, str(Path(__import__('os').environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'utils'))
import spikediag_analyze as s

root = Path(__file__).resolve().parents[1]
phase = root / 'fresh2000-numa-r2'
out = root / 'report'
result = json.loads((phase / 'rate-02000/result.json').read_text())
start = datetime.fromisoformat(result['started']).timestamp()
ticks = []
for line in gzip.open(phase / 'diag/sampler-node-2.txt.gz', 'rt'):
    tag, _, value = line.strip().partition(' ')
    if tag == '@':
        tick = {'t': float(value)}
        ticks.append(tick)
    elif tag == 'disk':
        tick['disks'] = {k: list(map(int, v.split(','))) for k, v in
                         (item.split('=') for item in value.split())}
    elif tag == 'psi':
        tick['psi'] = list(map(int, value.split()))
rows = []
for a, b in zip(ticks, ticks[1:]):
    if not start <= b['t'] <= start + result['offer_seconds']:
        continue
    dt = b['t'] - a['t']
    row = {'t': b['t'], 'elapsed_s': b['t']-start,
           'io_stall_fraction': (b['psi'][1]-a['psi'][1])/1e6/dt}
    for disk in ['sda', 'sdb']:
        row[disk+'_writes_completed'] = b['disks'][disk][2]
        row[disk+'_writes_per_s'] = (b['disks'][disk][2]-a['disks'][disk][2])/dt
    rows.append(row)
with (out / 'storage-episode.csv').open('w') as f:
    w = csv.DictWriter(f, list(rows[0])); w.writeheader(); w.writerows(rows)

slow = []
log = next((phase / 'rate-02000/logs').glob('urlshorten-db*'))
for line in gzip.open(log, 'rt'):
    _, _, payload = line.partition(' ')
    try:
        entry = json.loads(payload)
    except ValueError:
        continue
    if entry.get('msg') != 'Slow query':
        continue
    end = datetime.fromisoformat(entry['t']['$date']).timestamp()
    if start <= end <= start + result['offer_seconds']:
        duration = entry['attr']['durationMillis']
        slow.append({'completed': end, 'estimated_start': end-duration/1000,
                     'duration_ms': duration})
(out / 'mongo-slow-inserts.json').write_text(json.dumps(slow, indent=2)+'\n')

ops = np.load(phase / 'analysis/rate-02000-urlshorten-db.npz')['operations']
latency = (ops[:,1]-ops[:,0])*1000
fig, ax = plt.subplots(3, 1, sharex=True, figsize=(11,8), constrained_layout=True)
ax[0].scatter(ops[:,0]-start, latency, s=3, alpha=.45, rasterized=True)
ax[0].set_ylabel('URL MongoDB round trip (ms)')
ax[1].plot([r['elapsed_s'] for r in rows], [r['sdb_writes_per_s'] for r in rows], label='sdb: HDD')
ax[1].plot([r['elapsed_s'] for r in rows], [r['sda_writes_per_s'] for r in rows], label='sda: SSD', alpha=.7)
ax[1].set_ylabel('Completed writes/s'); ax[1].legend()
ax[2].plot([r['elapsed_s'] for r in rows], [r['io_stall_fraction'] for r in rows])
ax[2].set_ylabel('Host I/O stall fraction'); ax[2].set_xlabel('Seconds after workload start (16:08:27.076 UTC)')
for a in ax:
    a.grid(alpha=.25); a.set_xlim(28,55)
fig.suptitle('Default Redis NUMA affinity, failed second trial\nRedis migrated 0 pages; HTTP p99 9.12 s; 600 HTTP errors')
for ext in ['png','pdf']:
    fig.savefig(out / f'storage-episode.{ext}', dpi=170)
summary = {'slow_queries':len(slow), 'max_slow_query_ms':max(v['duration_ms'] for v in slow),
           'mongo_max_roundtrip_ms':float(latency.max()),
           'mongo_operations_over_100ms':int(sum(latency>100)),
           'interpretation':'Correlated MongoDB and HDD stall. Packet captures shared the HDD; precise trigger unresolved.'}
(out / 'storage-episode.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary))
