#!/usr/bin/env python3
"""Analyze every completed fresh-state trial; keep wrk results even if HTTP decoding fails."""
from collections import Counter, defaultdict
from datetime import datetime
import csv
import gzip
import os
import json
from pathlib import Path
import re
import sys
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
sys.path.insert(0, os.path.join(os.environ.get('BLUEPRINT_REPO', os.path.expanduser('~/blueprint-bridges')), 'utils'))
import spikediag_analyze as diag
from spikediag_http_fifo import analyse as http
from gc_logs import GC_LINE
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/'report'
OUT.mkdir(exist_ok=True)


def stamp(value):
    return datetime.fromisoformat(re.sub(r'(\.\d{6})\d+',r'\1',value.replace('Z','+00:00'))).timestamp()


def save(path, value):
    path.write_text(json.dumps(value, indent=2)+'\n')


def add_state(row, point):
    for tag in ['before','after']:
        state=json.loads((point/f'app-{tag}.json').read_text())
        row[f'posts_per_user_{tag}']=state['usertimeline']['posts_per_doc']['mean']
        row[f'timeline_bytes_{tag}']=state['usertimeline']['avg_obj_size']
        row[f'home_redis_mib_{tag}']=state['redis_used_memory']['hometimeline-cache']/1024**2
    trace=point.parent/'analysis/http.npz'
    if trace.exists():
        with np.load(trace) as data:
            elapsed=data['sent']-stamp(row['started'])
            latency=(data['received']-data['sent'])*1000
            for name,lo,hi in [('first60',0,60),('last60',120,180)]:
                values=latency[(elapsed>=lo)&(elapsed<hi)]
                if len(values): row[f'wire_p99_{name}_ms']=float(np.percentile(values,99))
    return row


def analyze(point):
    trial = point.parent
    result = json.loads((point/'result.json').read_text())
    start, end = stamp(result['started']), stamp(result['finished'])
    out = trial/'analysis'; out.mkdir(exist_ok=True)
    dest = out/'summary.json'
    if dest.exists():
        row=add_state(json.loads(dest.read_text()),point)
        save(dest,row)
        return row
    row = {k:result[k] for k in ['offered_rps','completed_rps','successful_rps','completed_requests','sent_requests','mean_ms','p50_ms','p95_ms','p99_ms','max_ms','non_2xx_3xx','socket_errors','generator_cpu_seconds','wall_seconds']}
    row.update(label=trial.name, started=result['started'], finished=result['finished'])
    pods = json.loads((point/'pods.json').read_text())['items']
    names = {p['metadata']['uid']:p['metadata']['name'].split('-nt-es-')[0] for p in pods}
    after = json.loads((trial/'diag/pods-all.json').read_text())['items']
    identities=lambda ps:{p['metadata']['uid']:sum(s.get('restartCount',0) for s in p['status'].get('containerStatuses',[])) for p in ps}
    row['pods_changed'] = identities(pods) != identities(after)
    windows = {}
    pod_totals = defaultdict(Counter)
    host_totals = {}
    for path in sorted((trial/'diag').glob('sampler-node-*.txt.gz')):
        node = path.name.removeprefix('sampler-').removesuffix('.txt.gz')
        windows[node] = [d for d in diag.deltas(diag.sampler(path)) if start <= d['t0'] and d['t1'] <= end]
        totals = Counter()
        for d in windows[node]:
            totals.update({k:d.get(k,0) for k in diag.KEYS})
            for uid, values in d['pods'].items():
                if uid in names:
                    pod_totals[names[uid]].update(cpu_seconds=values['cpu_cores']*(d['t1']-d['t0']),throttled_ms=values['throttled_ms'],throttled_periods=values['throttled'])
            for uid, values in d['podtcp'].items():
                if uid in names: pod_totals[names[uid]].update(values)
        host_totals[node] = dict(totals)
    row['sampler_intervals'] = {n:len(ds) for n,ds in windows.items()}
    row['nic_misses'] = sum(t.get('nic_rx_missed',0) for t in host_totals.values())
    row['nic_drops'] = sum(t.get('nic_rx_dropped',0)+t.get('softnet_dropped',0) for t in host_totals.values())
    row['pod_rto'] = sum(t.get('rto',0) for t in pod_totals.values())
    row['throttled_ms'] = sum(t.get('throttled_ms',0) for t in pod_totals.values())
    save(out/'counters.json', {'hosts':host_totals,'pods':dict(pod_totals)})
    gc = []
    for path in (point/'logs').glob('*-service-*.log.gz'):
        for line in gzip.open(path,'rt'):
            ts,_,message=line.partition(' ')
            match=GC_LINE.match(message)
            if match and start <= stamp(ts) <= end:
                gc.append({'t':stamp(ts),'pod':path.name,'stw_ms':float(match['c1'])+float(match['c3']),'mark_ms':float(match['c2'])})
    row['gc_max_stw_ms']=max((v['stw_ms'] for v in gc),default=0)
    save(out/'gc-events.json',gc)
    redis=[]
    for line in (trial/'diag/redis-cpu.txt').read_text().splitlines():
        v=list(map(float,line.split()))
        if start <= v[0] <= end: redis.append(v)
    if redis:
        a,b=redis[0],redis[-1]
        row.update(redis_numa_pages_migrated=int(b[-2]-a[-2]),redis_cpu_cores=(b[5]-a[5])/1e9/(b[0]-a[0]),redis_scheduler_wait_seconds=(b[6]-a[6])/1e9,redis_cpus=sorted({int(v[1]) for v in redis}))
    capture_log=(point/'node-0.stderr').read_text()
    dropped=re.search(r'(\d+) packets dropped by kernel',capture_log)
    row['capture_drops']=int(dropped[1]) if dropped else None
    seconds=[]
    try:
        if row['capture_drops'] != 0:
            raise ValueError(f"capture dropped packets or lacks drop report: {row['capture_drops']}")
        if row['non_2xx_3xx']:
            raise ValueError('HTTP failures unsupported by strict success decoder; wrk latency retained')
        pairs,meta=http(point/'node-0.pcap')
        if meta.get('requests') != result['sent_requests'] or len(pairs) < result['completed_requests']:
            raise ValueError(f'HTTP capture counts disagree with wrk: {meta}')
        data=np.array([(a,b) for a,b,_ in pairs if start <= a <= end])
        if len(data)==0: raise ValueError('no decoded HTTP pairs')
        ms=(data[:,1]-data[:,0])*1000
        row.update(wire_p99_ms=float(np.percentile(ms,99)),wire_max_ms=float(np.max(ms)),wire_slow_150ms=int(sum(ms>150)),http_decode=meta)
        np.savez_compressed(out/'http.npz',sent=data[:,0],received=data[:,1])
        for sec in range(int(end-start)+1):
            window=ms[(data[:,0]>=start+sec)&(data[:,0]<start+sec+1)]
            if len(window): seconds.append({'second':sec,'requests':len(window),'p50_ms':float(np.percentile(window,50)),'p99_ms':float(np.percentile(window,99)),'max_ms':float(np.max(window))})
    except (ValueError,AssertionError) as error:
        row['http_decode_error']=str(error)
    save(out/'seconds.json', seconds)
    add_state(row,point)
    save(dest,row)
    print(json.dumps(row),flush=True)
    return row


def main():
    rows=[]
    for point in sorted(ROOT.glob('*/rate-*')):
        if not (point/'result.json').exists() or not (point.parent/'diag/pods-all.json').exists() or not (point/'capture-preserved.json').exists(): continue
        rows.append(analyze(point))
    if not rows: return
    rows.sort(key=lambda r:r['started'])
    save(OUT/'trials.json',rows)
    fields=['label','offered_rps','completed_rps','successful_rps','mean_ms','p50_ms','p95_ms','p99_ms','max_ms','non_2xx_3xx','pod_rto','throttled_ms','nic_misses','nic_drops','redis_numa_pages_migrated','redis_cpu_cores','gc_max_stw_ms','capture_drops','wire_p99_ms','wire_slow_150ms','posts_per_user_before','posts_per_user_after','timeline_bytes_before','timeline_bytes_after','home_redis_mib_before','home_redis_mib_after','wire_p99_first60_ms','wire_p99_last60_ms']
    with (OUT/'trials.csv').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fields,extrasaction='ignore');writer.writeheader();writer.writerows(rows)
    fig,axes=plt.subplots(2,2,figsize=(11,7.5),layout='constrained')
    initial=sorted([r for r in rows if r['label'].startswith(('sweep-','fine-','exp-'))],key=lambda r:r['offered_rps'])
    repeat=[r for r in rows if not r['label'].startswith(('sweep-','fine-','exp-'))]
    xs=[r['offered_rps'] for r in initial]
    axes[0,0].plot(xs,xs,'--',color='0.6',label='Offered')
    axes[0,0].plot(xs,[r['completed_rps'] for r in initial],'o-',label='Completed')
    axes[0,0].set(ylabel='Completed requests/s',title='Throughput')
    for key,label in [('mean_ms','mean'),('p50_ms','median'),('p99_ms','p99'),('max_ms','maximum')]:
        axes[0,1].plot(xs,[r[key] for r in initial],'o-',label=label)
    axes[0,1].set(yscale='log',ylabel='Latency (ms, log scale)',title='Full measured windows; no outlier removal')
    axes[1,0].plot(xs,[100*r['non_2xx_3xx']/r['completed_requests'] for r in initial],'o-',label='HTTP errors')
    axes[1,0].plot(xs,[100*(1-r['completed_rps']/r['offered_rps']) for r in initial],'s-',label='Completion shortfall')
    axes[1,0].set(ylabel='Percent',title='Errors and load delivery')
    axes[1,1].plot(xs,[r.get('redis_cpu_cores',float('nan')) for r in initial],'o-',label='Home Redis main thread')
    axes[1,1].axhline(1,color='0.6',ls='--')
    axes[1,1].set(ylabel='CPU cores',title='Redis CPU consumption')
    for repeat_index,r in enumerate(repeat):
        axes[0,0].scatter(r['offered_rps'],r['completed_rps'],marker='x',s=65,color='black',label='Fresh repeat' if repeat_index == 0 else None)
        axes[0,1].scatter(r['offered_rps'],r['p99_ms'],marker='x',s=65,color='black',label='Fresh repeat' if repeat_index == 0 else None)
        axes[1,1].scatter(r['offered_rps'],r.get('redis_cpu_cores',float('nan')),marker='x',s=65,color='black',label='Fresh repeat' if repeat_index == 0 else None)
    for ax in axes.flat:
        ax.set_xlabel('Offered requests/s');ax.grid(alpha=.2);ax.legend(fontsize=8)
    fig.suptitle('Social Network: fresh state per rate, SSD data + Redis NUMA affinity\nNo tracing · 200 connections / 20 threads · 180 s measured after 30 s warmup')
    for ext in ['png','pdf']:fig.savefig(OUT/f'ramp.{ext}',dpi=180)
    plt.close(fig)
    fig,axes=plt.subplots(1,3,figsize=(14,4),layout='constrained')
    for ax,key,title in zip(axes,['mean_ms','p50_ms','p99_ms'],['Mean latency','Median latency','p99 latency']):
        ax.plot([r['completed_rps']/1000 for r in initial],[r[key] for r in initial],'o-',label='Initial sweep')
        if repeat: ax.scatter([r['completed_rps']/1000 for r in repeat],[r[key] for r in repeat],marker='x',color='black',label='Fresh repeats')
        ax.set(xlabel='Achieved throughput (k requests/s)',ylabel='Latency (ms)',title=title)
        ax.grid(alpha=.2);ax.legend(fontsize=8)
    fig.suptitle('Social Network, no tracing: SSD + Redis NUMA affinity\nFresh prefilled state for every 180-second measured point')
    for ext in ['png','pdf']:fig.savefig(OUT/f'latency-throughput.{ext}',dpi=180)
    plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(10,4),layout='constrained')
    for ax,key,title,unit,scale in [(axes[0],'timeline_bytes','Mean user-timeline document','KiB',1024),(axes[1],'home_redis_mib','Home-timeline Redis memory','MiB',1)]:
        for tag,style in [('before','o-'),('after','s-')]:
            ax.plot(xs,[r[f'{key}_{tag}']/scale for r in initial],style,label=tag.capitalize()+' measurement')
        ax.set(xlabel='Offered requests/s',ylabel=unit,title=title);ax.grid(alpha=.2);ax.legend(fontsize=8)
    fig.suptitle('State growth within fresh-deployment load points')
    for ext in ['png','pdf']:fig.savefig(OUT/f'state-growth.{ext}',dpi=180)
    plt.close(fig)
    fig,axes=plt.subplots(len(rows),1,figsize=(11,max(3,len(rows)*1.7)),layout='constrained',squeeze=False)
    for ax,row in zip(axes.flat,rows):
        seconds=json.loads((ROOT/row['label']/'analysis/seconds.json').read_text())
        if seconds:
            for key,label in [('p99_ms','1-second p99'),('max_ms','1-second maximum')]:ax.plot([v['second'] for v in seconds],[v[key] for v in seconds],label=label,linewidth=.8)
            ax.set_yscale('log');ax.legend(loc='upper left',fontsize=7)
        else:ax.text(.1,.4,row.get('http_decode_error','no HTTP timeline'),transform=ax.transAxes,wrap=True)
        ax.set(title=f"{row['label']}: {row['completed_rps']:.1f} completed/s; wrk p99 {row['p99_ms']:.2f} ms",ylabel='Latency (ms)');ax.grid(alpha=.2)
    axes[-1,0].set_xlabel('Seconds since measured load started (request send-time bins)')
    for ext in ['png','pdf']:fig.savefig(OUT/f'timelines.{ext}',dpi=160)
    plt.close(fig)

if __name__=='__main__':main()
