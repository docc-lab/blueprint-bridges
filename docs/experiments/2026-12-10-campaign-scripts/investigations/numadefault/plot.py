#!/usr/bin/env python3
"""Plot measured diagnostic results without interpolation or outlier removal."""
import json
from pathlib import Path
import sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

root = Path(__file__).resolve().parents[1]
label = sys.argv[1]
directory = root / label / 'analysis'
rows = json.loads((directory / 'summary.json').read_text())
x = [r['offered_rps'] for r in rows]
fig, axes = plt.subplots(3, 1, figsize=(9, 9), sharex=True, constrained_layout=True)
axes[0].plot(x, [r['p99_ms'] for r in rows], 'o-', label='wrk2 reported p99')
axes[0].plot(x, [r['wire_p99_ms'] for r in rows], 's-', label='HTTP wire p99 (whole step)')
axes[0].set_ylabel('Latency (ms)')
axes[0].legend()
axes[1].plot(x, [r['completed_rps'] for r in rows], 'o-', label='Completed')
axes[1].plot(x, x, '--', color='gray', label='Offered')
axes[1].set_ylabel('Requests/s')
axes[1].legend()
axes[2].plot(x, [r['nic_misses'] for r in rows], 'o-', label='NIC receive misses (all nodes)')
axes[2].plot(x, [r['pod_rto'] for r in rows], 's-', label='Application/storage TCP timeouts')
axes[2].set_ylabel('Counter increment')
axes[2].set_xlabel('Offered requests/s')
axes[2].legend()
for ax in axes:
    ax.grid(alpha=.25)
    ax.set_ylim(bottom=0)
fig.suptitle(f'Social Network diagnostic: {label}\nNo tracing; one exploratory run, growing state')
for ext in ('png','pdf'):
    fig.savefig(directory / f'overview.{ext}', dpi=160)
plt.close(fig)

for row in rows:
    name = f"rate-{row['offered_rps']:05d}"
    d = json.loads((directory / (name + '.json')).read_text())
    start = d['seconds'][0]['t']
    ts = [s['t']-start for s in d['seconds']]
    fig, axes = plt.subplots(2,1,figsize=(10,6),sharex=True,constrained_layout=True)
    axes[0].plot(ts,[s['p99_ms'] for s in d['seconds']],label='1 s HTTP wire p99')
    axes[0].plot(ts,[s['max_ms'] for s in d['seconds']],label='1 s HTTP wire maximum',alpha=.65)
    axes[0].set_ylabel('Latency (ms)');axes[0].legend()
    axes[1].bar(ts,[s['slow_150ms'] for s in d['seconds']],width=.8,label='HTTP requests >150 ms')
    axes[1].set_ylabel('Slow requests / second');axes[1].set_xlabel('Seconds from load start')
    axes[1].legend()
    for ax in axes:
        ax.axvspan(0,10,color='gray',alpha=.12)
        ax.grid(alpha=.25);ax.set_ylim(bottom=0)
    fig.suptitle(f"{label}: {row['offered_rps']:,} offered requests/s\nGray: nominal wrk2 calibration interval; no observations removed")
    fig.savefig(directory / f'{name}-timeline.png',dpi=150)
    plt.close(fig)
print(directory)
