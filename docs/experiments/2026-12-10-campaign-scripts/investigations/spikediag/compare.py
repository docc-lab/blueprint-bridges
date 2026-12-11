#!/usr/bin/env python3
"""Make unsmoothed diagnostic comparisons from completed fresh-state trials."""
from pathlib import Path
import csv,json,re,collections
from datetime import datetime
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'report';OUT.mkdir(exist_ok=True)
rows=[]
for p in sorted(ROOT.glob('fresh*')):
 point=p/'rate-02000'
 if not (point/'result.json').exists():continue
 r=json.loads((point/'result.json').read_text())
 row={'trial':p.name,'stagger':'stagger' in p.name,'pinned':'pin' in p.name,'connections':r['connections'],
      'offered_rps':r['offered_rps'],'completed_rps':r['completed_rps'],'mean_ms':r['mean_ms'],'p99_ms':r['p99_ms'],'max_ms':r['max_ms']}
 capture=p/'rate-02000/node-0.stderr'
 if capture.exists():
  m=re.search(r'snapshot length (\d+) bytes',capture.read_text())
  if m:row['http_capture_snaplen']=int(m[1])
 row['migration_trace_enabled']=(p/'redis-migrate-start.json').exists()
 if (point/'redis-after.txt').exists():
  ds=[dict(l.split(':',1) for l in (point/f'redis-{tag}.txt').read_text().splitlines() if ':' in l) for tag in ['before','after']]
  row['redis_cpu_cores']=sum(float(ds[1][k])-float(ds[0][k]) for k in ['used_cpu_user_main_thread','used_cpu_sys_main_thread'])/r['offer_seconds']
  cs=[dict(x.split('=',1) for x in d['cmdstat_zadd'].split(',')) for d in ds]
  row['redis_commands']=int(cs[1]['calls'])-int(cs[0]['calls'])
  row['redis_command_usec']=(int(cs[1]['usec'])-int(cs[0]['usec']))/row['redis_commands']
  row['redis_memory_start_MiB']=int(ds[0]['used_memory'])/2**20
  row['redis_memory_end_MiB']=int(ds[1]['used_memory'])/2**20
  row['redis_snapshots']=int(ds[1]['rdb_saves'])-int(ds[0]['rdb_saves'])
 fifo=p/'analysis/rate-02000-http-fifo.json'
 if fifo.exists():
  f=json.loads(fifo.read_text());row.update({k:f[k] for k in ['queue_p99_ms','active_p99_ms','fraction_queued','max_outstanding_per_connection']})
  row['fifo_p99_ms']=f['p99_ms']
 summary=p/'analysis/summary.json'
 if summary.exists():
  a=json.loads(summary.read_text())[0];row.update({k:a[k] for k in ['nic_misses','pod_rto','throttle_ms','gc_max_stw_ms']})
 for tag in ['before','after']:
  proc=point/f'redis-process-{tag}.txt'
  if proc.exists():
   s=proc.read_text()
   for k in ['se.nr_migrations','numa_pages_migrated','total_numa_faults']:
    m=re.search(r'^'+re.escape(k)+r'\s+:\s+(\d+)',s,re.M)
    if m:row[k.replace('.','_')+'_'+tag]=int(m[1])
 if 'numa_pages_migrated_before' in row:
  row['numa_migrated_GiB']=(row['numa_pages_migrated_after']-row['numa_pages_migrated_before'])*4096/2**30
 if (p/'redis-perf-start.json').exists():
  epoch=json.loads((p/'redis-perf-start.json').read_text())['epoch']
  start=datetime.fromisoformat(r['started']).timestamp();totals=collections.Counter()
  for a in csv.reader((p/'diag/redis-perf.csv').open()):
   try:t=epoch+float(a[0])-start;value=float(a[1]);event=a[3]
   except (ValueError,IndexError):continue
   # Exclude the first partial 1 s interval, which may include warmup.
   if 1<=t<=r['offer_seconds']:totals[event]+=value
  for key in ['page-faults','cpu-migrations','instructions','cycles','task-clock']:
   row['perf_'+key.replace('-','_')]=totals[key]
  if totals['task-clock']:row['perf_frequency_GHz']=totals['cycles']/totals['task-clock']/1e6
 rows.append(row)
keys=sorted(set(k for r in rows for k in r))
with (OUT/'trials.csv').open('w') as f:
 w=csv.DictWriter(f,keys,lineterminator='\n');w.writeheader();w.writerows(rows)
(OUT/'trials.json').write_text(json.dumps(rows,indent=2)+'\n')
conditions=[('Original\n200 connections',False,False,200),('Spread starts\n200 connections',True,False,200),('Original\n800 connections',False,False,800),('Original + pinned Redis\n200 connections',False,True,200),('Spread starts + pinned Redis\n200 connections',True,True,200)]
fig,axs=plt.subplots(2,1,figsize=(11,7),sharex=True,constrained_layout=True)
colors=['#bf5b17','#1b9e77','#7570b3','#d95f02','#66a61e']
for i,(label,stagger,pin,conn) in enumerate(conditions):
 rs=[r for r in rows if r['stagger']==stagger and r['pinned']==pin and r['connections']==conn]
 xs=i+np.linspace(-.12,.12,len(rs)) if len(rs)>1 else [i]*len(rs)
 for ax,key in zip(axs,['p99_ms','redis_cpu_cores']):
  ax.scatter(xs,[r[key] for r in rs],s=55,color=colors[i],zorder=3)
 axs[0].text(i,1.01,f'n={len(rs)}',ha='center',transform=axs[0].get_xaxis_transform())
axs[0].set_ylabel('wrk2 p99 (ms)');axs[1].set_ylabel('Redis main-thread CPU cores')
axs[1].set_xticks(range(len(conditions)),[c[0] for c in conditions])
for ax in axs:ax.grid(axis='y',alpha=.25);ax.set_ylim(bottom=0)
fig.suptitle('Social Network: 2,000 offered requests/s, no tracing\nEach dot is a separate fresh deployment, seed, prefill, 30 s warmup and 120 s trial')
for ext in ['png','pdf']:fig.savefig(OUT/f'controlled-comparison.{ext}',dpi=160)
plt.close(fig)
labels=['fresh2000-r1','fresh2000-r2','fresh2000-stagger-r1']
if all((ROOT/l/'analysis/rate-02000-http-fifo.npz').exists() for l in labels):
 fig,axs=plt.subplots(2,3,figsize=(15,6),constrained_layout=True)
 for j,label in enumerate(labels):
  p=ROOT/label;x=np.load(p/'analysis/rate-02000-http-fifo.npz');r=json.loads((p/'rate-02000/result.json').read_text());start=datetime.fromisoformat(r['started']).timestamp()
  sent=x['sent']-start;ms=(x['received']-x['sent'])*1000
  bins=np.arange(30,31.001,.01);counts,_=np.histogram(sent,bins)
  axs[0,j].bar(bins[:-1]-30,counts,width=.009,color=colors[j]);axs[0,j].axhline(20,linestyle='--',color='gray');axs[0,j].set_ylim(0,80)
  axs[0,j].set_title(['Original starts: trial 1','Original starts: trial 2','Spread starts: trial 1'][j]);axs[0,j].set_xlabel('Seconds within illustrative 30–31 s window');axs[0,j].set_ylabel('Requests / 10 ms')
  times=[];p99=[]
  for t in range(120):
   v=ms[(sent>=t)&(sent<t+1)]
   if len(v):times.append(t);p99.append(np.percentile(v,99))
  axs[1,j].plot(times,p99,color=colors[j]);axs[1,j].axvspan(0,10,color='gray',alpha=.15);axs[1,j].set_ylim(0,450)
  axs[1,j].set_xlabel('Seconds since load started');axs[1,j].set_ylabel('HTTP p99 in each 1 s bin (ms)')
  for ax in axs[:,j]:ax.grid(alpha=.2)
 fig.suptitle('Same 2,000 requests/s, 200 connections and 20 threads\nRaw binned observations; no smoothing or outlier removal')
 for ext in ['png','pdf']:fig.savefig(OUT/f'arrivals-and-latency.{ext}',dpi=160)
 plt.close(fig)
print(OUT)
