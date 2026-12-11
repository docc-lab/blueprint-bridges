#!/usr/bin/env python3
"""Correlate captured HTTP stalls with node/pod counters; retain correlation as evidence, not proof."""
import argparse
import collections
from datetime import datetime
import gzip
import json
import re
from pathlib import Path
import sys

import numpy as np
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(Path(__import__('os').environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'utils'))
import spikediag_analyze as s
from http_fifo import decode as decode_http_fifo
from gc_logs import GC_LINE


def stamp(value):
    return datetime.fromisoformat(re.sub(r'(\.\d{6})\d+', r'\1', value.replace('Z', '+00:00'))).timestamp()


def write(path, obj):
    path.write_text(json.dumps(obj, indent=2) + '\n')


def gc_events(point, start, end):
    events = []
    for p in (point / 'logs').glob('*-service-*.log.gz'):
        for line in gzip.open(p, 'rt'):
            ts, _, rest = line.partition(' ')
            match = GC_LINE.match(rest)
            if not match:
                continue
            t = stamp(ts)
            if start <= t <= end:
                vals = match.groupdict()
                events.append({'t': t, 'pod': p.name.removesuffix('.log.gz'),
                               'stw_ms': float(vals['c1']) + float(vals['c3']),
                               'mark_ms': float(vals['c2']), 'heap_mb': int(vals['h0'])})
    return events


def analyze(label):
    phase = ROOT / label
    dest = phase / 'analysis'
    dest.mkdir(exist_ok=True)
    samplers = {p.name.removeprefix('sampler-').removesuffix('.txt.gz'): s.deltas(s.sampler(p))
                for p in (phase / 'diag').glob('sampler-node-*.txt.gz')}
    summary = []
    for point in sorted(phase.glob('rate-*')):
        if not (point / 'result.json').exists():
            continue
        result = json.loads((point / 'result.json').read_text())
        start, end = stamp(result['started']), stamp(result['finished'])
        pods = json.loads((point / 'pods.json').read_text())['items']
        names = {p['metadata']['uid']: p['metadata']['name'].split('-nt-es-')[0] for p in pods}
        if result['non_2xx_3xx']:
            # The strict 119-byte-success decoder cannot safely decode this trial.
            # Preserve wrk's error-inclusive latency and analyze independent counters.
            captured = {'retrans': []}
            http_meta = {'skipped': 'HTTP errors; strict success-only decoder unsupported'}
            pairs = []
            data = np.empty((0, 2))
            ms = steady = np.array([])
        else:
            captured = s.analyse_pcap(point / 'node-0.pcap')
            decoded, http_meta = decode_http_fifo(point / 'node-0.pcap')
            pairs = sorted((float(t0), float(t1)) for t0, t1, earliest in decoded if start <= t0 <= end)
            if not pairs:
                raise ValueError(f'{point}: no HTTP pairs')
            data = np.array(pairs)
            ms = (data[:, 1] - data[:, 0]) * 1000
            steady = ms[data[:, 0] >= start + 10]
            np.savez_compressed(dest / f'{point.name}-http.npz', sent=data[:, 0], received=data[:, 1])
        seconds = []
        for sec in range(int(end-start) + 1):
            mask = (data[:, 0] >= start+sec) & (data[:, 0] < start+sec+1)
            vals = ms[mask]
            if len(vals):
                seconds.append({'t': start+sec, 'requests': len(vals), 'mean_ms': float(np.mean(vals)),
                                'p99_ms': float(np.percentile(vals, 99)), 'max_ms': float(np.max(vals)),
                                'slow_150ms': int(sum(vals > 150))})
        nodes = {}
        podtotals = collections.defaultdict(collections.Counter)
        for node, deltas in samplers.items():
            window = [d for d in deltas if d['t0'] >= start and d['t1'] <= end]
            nodes[node] = {'intervals': len(window),
                           **{k: sum(d.get(k, 0) for d in window) for k in s.KEYS},
                           'softirq_max': max((d.get('softirq_max', 0) for d in window), default=0),
                           'host_busy_mean': float(np.mean([d['busy_mean'] for d in window])) if window else None}
            for d in window:
                for uid, counters in d.get('podtcp', {}).items():
                    if uid in names:
                        podtotals[names[uid]].update(counters)
                for uid, values in d.get('pods', {}).items():
                    if uid in names:
                        podtotals[names[uid]]['throttled_ms'] += values['throttled_ms']
                        podtotals[names[uid]]['throttled_periods'] += values['throttled']
                        podtotals[names[uid]]['cpu_seconds'] += values['cpu_cores'] * (d['t1'] - d['t0'])
        events = gc_events(point, start, end)
        eps = s.episodes([(t0, t1, None) for t0, t1 in pairs], .150)
        episodes = []
        for ep in eps:
            begin, finish = ep[0][0], max(x[1] for x in ep)
            tcp = collections.defaultdict(collections.Counter)
            throttle = collections.Counter()
            drops = collections.Counter()
            for node, deltas in samplers.items():
                for d in deltas:
                    if d['t1'] < begin-.6 or d['t0'] > finish+.6:
                        continue
                    drops[node] += sum(d.get(k, 0) for k in ('nic_rx_missed','nic_rx_dropped','nic_rx_errors','softnet_dropped'))
                    for uid, v in d.get('podtcp', {}).items():
                        if uid in names:
                            tcp[names[uid]].update(v)
                    for uid, v in d.get('pods', {}).items():
                        if uid in names and v['throttled_ms']:
                            throttle[names[uid]] += v['throttled_ms']
            episodes.append({'start': begin, 'end': finish, 'slow_requests': len(ep),
                             'starts_during_nominal_calibration': begin < start + 10,
                             'worst_ms': max((x[1]-x[0])*1000 for x in ep),
                             'nic_or_softnet_drops': {k:v for k,v in drops.items() if v},
                             'pod_tcp': dict(tcp), 'coincident_throttled_ms': dict(throttle),
                             'gc': [e for e in events if begin-.1 <= e['t'] <= finish+.1]})
        mongo = {}
        for name in ('post-db', 'urlshorten-db', 'usertimeline-db'):
            cap = s.analyse_mongo(point / f'{name}.pcap')
            ops = [(a,b) for a,b,*_ in cap['ops'] if start <= a <= end]
            values = np.array([(b-a)*1000 for a,b in ops])
            mongo[name] = {'paired_operations':len(ops), 'retransmitted_segments':len(cap['retrans']),
                           'p99_ms':float(np.percentile(values,99)) if len(values) else None,
                           'max_ms':float(max(values)) if len(values) else None,
                           'slow_100ms':sum(bool(v>100) for v in values)}
            np.savez_compressed(dest / f'{point.name}-{name}.npz', operations=np.array(ops))
        details = {'http_parser':http_meta, 'result':result, 'wire':{'paired_requests':len(pairs), 'p50_ms':float(np.percentile(ms,50)) if len(ms) else None,
                                           'p99_ms':float(np.percentile(ms,99)) if len(ms) else None, 'max_ms':float(ms.max()) if len(ms) else None,
                                           'p99_after_10s_ms':float(np.percentile(steady,99)) if len(steady) else None,
                                           'slow_150ms':int(sum(ms>150)) if len(ms) else None, 'http_retrans_segments':len(captured['retrans']) if len(ms) else None},
                   'nodes':nodes, 'pods':dict(podtotals), 'gc':events, 'episodes':episodes,
                   'mongo':mongo, 'seconds':seconds}
        write(dest / f'{point.name}.json', details)
        row = {k:result[k] for k in ('offered_rps','completed_rps','mean_ms','p99_ms','max_ms','non_2xx_3xx')}
        row.update(wire_p99_ms=details['wire']['p99_ms'], wire_slow_150ms=details['wire']['slow_150ms'],
                   nic_misses=sum(n.get('nic_rx_missed',0) for n in nodes.values()),
                   pod_rto=sum(v['rto'] for v in podtotals.values()),
                   throttle_ms=sum(v['throttled_ms'] for v in podtotals.values()),
                   gc_max_stw_ms=max((g['stw_ms'] for g in events),default=0))
        summary.append(row)
        print(json.dumps(row), flush=True)
    write(dest / 'summary.json', summary)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('label')
    args = parser.parse_args()
    analyze(args.label)
