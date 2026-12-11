#!/usr/bin/env python3
"""ABBA arrival-schedule comparison within one deployment, with fixed Redis CPU.
The dataset grows between periods; this is a diagnostic crossover, not a fresh-point
benchmark. Both endpoint A periods bracket the B periods to expose time/state drift.
"""
import collections,json,os,re,subprocess,sys,time
from pathlib import Path
import controller as c
ROOT=c.ROOT
(ROOT/'crossover.pid').write_text(str(os.getpid())+'\n')
previous='fresh2000-stagger-r2'
for _ in range(600):
 s=json.loads((ROOT/'status.json').read_text())
 if s.get('phase')==previous and s.get('stage')=='phase-complete':break
 time.sleep(3)
else:raise RuntimeError('preceding fresh trials did not complete')
proc=json.loads((ROOT/previous/'redis-process.json').read_text())
text=(ROOT/previous/'rate-02000/redis-process-after.txt').read_text()
nodes=collections.Counter()
for line in text.splitlines():
 if re.match(r'^[0-9a-f]+ ',line):nodes.update({k:int(v) for k,v in re.findall(r'\b(N\d+)=(\d+)',line)})
cpu=8 if nodes['N0']>=nodes['N1'] else 18
old_affinity=re.search(r'^Cpus_allowed_list:\s+(.+)$',text,re.M).group(1).strip()
applied=c.ssh(proc['node'],f"sudo taskset -pc {cpu} {proc['pid']}")
c.write(ROOT/'crossover-protocol.json',{'previous_phase':previous,'redis':proc,'cpu':cpu,'old_affinity':old_affinity,
 'numa_pages_before':dict(nodes),'applied':applied,'order':['original','spread','spread','original'],
 'rate':2000,'connections':200,'seconds_per_period':45,'warmup_seconds':0,
 'state_reset':False,'note':'same deployment, growing dataset; diagnostic crossover only'})
original_path=os.environ['PATH'];jobs=[]
try:
 for label,spread in [('cross-original-1',False),('cross-spread-1',True),('cross-spread-2',True),('cross-original-2',False)]:
  os.environ['PATH']=(str(ROOT/'wrk-stagger')+':' if spread else '')+original_path
  if spread:os.environ['WRK_STAGGER_CONNECTIONS']='1'
  else:os.environ.pop('WRK_STAGGER_CONNECTIONS',None)
  c.measure(label,[2000],45,1001,0,200)
  with (ROOT/'logs'/f'post-{label}.log').open('w') as out:
   jobs.append(subprocess.Popen([sys.executable,str(ROOT/'state/post.py'),label],stdout=out,stderr=subprocess.STDOUT))
finally:
 c.ssh(proc['node'],f"sudo taskset -pc {old_affinity} {proc['pid']}")
for job in jobs:
 if job.wait():raise RuntimeError('crossover analysis failed; inspect post logs')
c.write(ROOT/'crossover-complete.json',{'at':c.now()})
