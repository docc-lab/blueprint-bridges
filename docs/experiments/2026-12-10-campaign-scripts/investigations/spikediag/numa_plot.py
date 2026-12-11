from pathlib import Path
import csv,json
from datetime import datetime
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
root=Path(__file__).resolve().parents[1];label='fresh2000-stagger-r2';p=root/label
r=json.loads((p/'rate-02000/result.json').read_text());start=datetime.fromisoformat(r['started']).timestamp()
x=np.load(p/'analysis/rate-02000-http-fifo.npz');sent=x['sent']-start;lat=(x['received']-x['sent'])*1000
bins=[]
for t in range(120):
 v=lat[(sent>=t)&(sent<t+1)];bins.append({'second':t,'http_p99_ms':float(np.percentile(v,99)) if len(v) else None})
base=json.loads((p/'redis-perf-start.json').read_text())['epoch'];perf={}
for a in csv.reader((p/'diag/redis-perf.csv').open()):
 try:t=base+float(a[0])-start;value=float(a[1])
 except (ValueError,IndexError):continue
 if 0<=t<=120:perf.setdefault(t,{})[a[3]]=value
cpu=np.loadtxt(p/'diag/redis-cpu.txt');cpu=cpu[(cpu[:,0]>=start)&(cpu[:,0]<start+120)]
socket=(cpu[:,1].astype(int)%20>=10).astype(int)
fig,axs=plt.subplots(3,1,figsize=(11,8),sharex=True,constrained_layout=True)
axs[0].plot([b['second'] for b in bins],[b['http_p99_ms'] for b in bins],color='#bf5b17')
axs[0].set_ylabel('HTTP p99 per 1 s (ms)')
axs[1].bar([t-.5 for t in perf],[d.get('page-faults',0) for d in perf.values()],width=.85,color='#7570b3')
axs[1].set_ylabel('Redis page faults / s')
axs[2].scatter(cpu[:,0]-start,socket,s=5,color='#1b9e77',alpha=.5)
axs[2].set_yticks([0,1],['Socket 0','Socket 1']);axs[2].set_ylim(-.3,1.3);axs[2].set_xlabel('Seconds from measurement start')
for ax in axs:
 ax.grid(alpha=.2);ax.axvspan(0,10,color='gray',alpha=.1)
axs[0].set_ylim(bottom=0);axs[1].set_ylim(bottom=0)
fig.suptitle('Redis changes sockets during a 910 ms p99 run\nSame 2,000 requests/s; CPU frequency ≈2.2 GHz; raw observations, no smoothing')
for ext in ['png','pdf']:fig.savefig(root/'report'/f'numa-and-latency.{ext}',dpi=170)
plt.close(fig)
for b in bins:
 sec=b['second'];events=[d for t,d in perf.items() if sec<=t-.5<sec+1]
 b['page_faults']=sum(d.get('page-faults',0) for d in events)
 m=(cpu[:,0]>=start+sec)&(cpu[:,0]<start+sec+1);b['socket1_fraction']=float(socket[m].mean()) if any(m) else None
(root/'report/numa-timeline.json').write_text(json.dumps(bins,indent=2)+'\n')
print('Largest p99 bins',sorted(bins,key=lambda b:b['http_p99_ms'] or 0,reverse=True)[:8])
print('Largest fault bins',sorted(bins,key=lambda b:b['page_faults'],reverse=True)[:8])
