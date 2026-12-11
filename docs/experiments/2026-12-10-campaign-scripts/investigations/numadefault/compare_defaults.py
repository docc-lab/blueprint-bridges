from pathlib import Path
from datetime import datetime
import csv,json,re
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
ROOT=Path(__file__).resolve().parents[1]
# The spike-diagnosis campaign's results directory, compared against.
OLD=Path(__import__('os').environ.get('SPIKEDIAG_ROOT', Path('/storage') / __import__('getpass').getuser() / 'spikediag-20261210T1348Z'))
OUT=ROOT/'report';OUT.mkdir(exist_ok=True)
CASES=[(OLD,'fresh2000-r1','Unrestricted'),(OLD,'fresh2000-r2','Unrestricted'),(OLD,'fresh2000-short-r3','Unrestricted'),(OLD,'fresh2000-pin-r1','Main thread on CPU 8'),(OLD,'fresh2000-pin-short-r2','Main thread on CPU 8')]+[(ROOT,f'fresh2000-numa-r{i}','Default NUMA node affinity') for i in range(1,3)]+[(ROOT,'fresh2000-numa-ram-r3','NUMA, RAM capture, fresh'),(ROOT,'sameprocess-ramcapture-r1','NUMA, RAM capture, growing'),(ROOT,'fresh2000-numa-ssd-r1','NUMA, SSD databases, fresh')]
rows=[]
for root,label,policy in CASES:
 p=root/label;point=p/'rate-02000'
 if not (point/'result.json').exists():continue
 r=json.loads((point/'result.json').read_text())
 row=dict(trial=label,root=str(root),policy=policy,**{k:r[k] for k in ['mean_ms','p99_ms','max_ms','completed_rps','offered_rps','offer_seconds','connections']})
 row['socket_errors']=sum(r['socket_errors'].values());row['http_errors']=r['non_2xx_3xx']
 ds=[dict(l.split(':',1) for l in (point/f'redis-{tag}.txt').read_text().splitlines() if ':' in l) for tag in ['before','after']]
 row['redis_main_cpu_cores']=sum(float(ds[1][k])-float(ds[0][k]) for k in ['used_cpu_user_main_thread','used_cpu_sys_main_thread'])/r['offer_seconds']
 snapshots=[]
 for tag in ['before','after']:
  f=point/f'redis-process-{tag}.txt'
  if not f.exists():continue
  s=f.read_text();v={}
  for key in ['numa_pages_migrated','se.nr_migrations']:
   m=re.search(r'^'+re.escape(key)+r'\s+:\s+(\d+)',s,re.M)
   if m:v[key]=int(m[1])
  snapshots.append(v)
  memory={}
  for line in s.splitlines():
   for node,count in re.findall(r'\bN(\d+)=(\d+)',line):memory[node]=memory.get(node,0)+int(count)*4096/2**20
  for node,mib in memory.items():row[f'numa{node}_resident_MiB_{tag}']=mib
 if len(snapshots)==2:
  row['numa_migrated_MiB']=(snapshots[1]['numa_pages_migrated']-snapshots[0]['numa_pages_migrated'])*4096/2**20
  row['cpu_migrations']=(snapshots[1]['se.nr_migrations']-snapshots[0]['se.nr_migrations'])
 cpu_path=p/'diag/redis-cpu.txt'
 if cpu_path.exists():
  cpu=np.loadtxt(cpu_path,ndmin=2);start=datetime.fromisoformat(r['started']).timestamp();cpu=cpu[(cpu[:,0]>=start)&(cpu[:,0]<start+r['offer_seconds'])]
  socket=(cpu[:,1].astype(int)%20>=10).astype(int)
  row['observed_socket_transitions']=int(np.count_nonzero(np.diff(socket)))
  row['socket1_sample_fraction']=float(socket.mean())
 f=p/'analysis/summary.json'
 if f.exists():
  a=json.loads(f.read_text())[0];row.update({k:a[k] for k in ['nic_misses','pod_rto','throttle_ms','gc_max_stw_ms']})
 rows.append(row)
keys=sorted({k for r in rows for k in r})
with (OUT/'trials.csv').open('w') as out:
 w=csv.DictWriter(out,keys,lineterminator='\n');w.writeheader();w.writerows(rows)
(OUT/'trials.json').write_text(json.dumps(rows,indent=2)+'\n')
policies=['Unrestricted','Main thread on CPU 8','Default NUMA node affinity','NUMA, RAM capture, fresh','NUMA, RAM capture, growing','NUMA, SSD databases, fresh'];colors=['#b35806','#8073ac','#1b9e77','#1b9e77','#1b9e77','#01665e']
fig,axs=plt.subplots(2,1,figsize=(14,7),sharex=True,constrained_layout=True)
for i,policy in enumerate(policies):
 rs=[r for r in rows if r['policy']==policy];xs=i+np.linspace(-.12,.12,len(rs)) if len(rs)>1 else [i]*len(rs)
 for ax,key in zip(axs,['p99_ms','redis_main_cpu_cores']):ax.scatter(xs,[r[key] for r in rs],color=colors[i],s=60,zorder=3)
 axs[0].text(i,1.02,f'n={len(rs)}',ha='center',transform=axs[0].get_xaxis_transform())
axs[0].set_yscale('log'); axs[0].set_ylabel('wrk2 p99 (ms, log scale)');axs[1].set_ylabel('Redis main-thread CPU cores');axs[1].set_xticks(range(6),['Unrestricted\nFresh, capture on disk','CPU 8\nFresh, capture on disk','NUMA node 0\nFresh, capture on disk','NUMA node 0\nFresh, capture in RAM','NUMA node 0\nGrowing, capture in RAM','NUMA node 0 + SSD DBs\nFresh, capture in RAM'])
for ax in axs:ax.grid(axis='y',alpha=.25)
axs[1].set_ylim(bottom=0)
for i,policy in enumerate(policies):
 rs=[r for r in rows if r['policy']==policy];xs=i+np.linspace(-.12,.12,len(rs)) if len(rs)>1 else [i]*len(rs)
 for x,r in zip(xs,rs):
  if r['http_errors']:
   axs[0].scatter([x],[r['p99_ms']],color='red',marker='x',s=130,zorder=4)
   axs[0].annotate(f"{r['http_errors']} HTTP errors",(x,r['p99_ms']),xytext=(8,-4),textcoords='offset points',color='red')
fig.suptitle('Social Network at 2,000 offered requests/s\nOriginal generator; 200 connections; 30 s warmup; 120 s on-disk / 180 s RAM-capture measurements')
for ext in ['png','pdf']:fig.savefig(OUT/f'numa-default-comparison.{ext}',dpi=170)
print(json.dumps(rows,indent=2))
