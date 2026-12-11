#!/usr/bin/env python3
"""Sequential fresh-state trials; saved-data analyses overlap the next prefill."""
from pathlib import Path
import json,os,subprocess,sys,time
ROOT=Path(__file__).resolve().parents[1]
PYTHON=sys.executable
CASES=[
 ('fresh2000-pin-r1',False,8),
 ('fresh2000-pin-stagger-r1',True,8),
 ('fresh2000-stagger-r2',True,None),
]
(ROOT/'campaign.pid').write_text(str(os.getpid())+'\n')
analyses=[]
for label,stagger,cpu in CASES:
 (ROOT/'campaign-status.json').write_text(json.dumps({'label':label,'stage':'deploy','remaining':[c[0] for c in CASES[CASES.index((label,stagger,cpu))+1:]]},indent=2))
 cmd=[PYTHON,str(ROOT/'state/controller.py'),'deploy','--label',label,'--redis-save','off']
 if cpu is not None:cmd+=['--redis-cpu',str(cpu)]
 with (ROOT/'logs'/f'deploy-{label}.log').open('w') as out:subprocess.run(cmd,stdout=out,stderr=subprocess.STDOUT,check=True)
 env=dict(os.environ)
 if stagger:
  env['PATH']=str(ROOT/'wrk-stagger')+':'+env['PATH'];env['WRK_STAGGER_CONNECTIONS']='1'
 with (ROOT/'logs'/f'measure-{label}.log').open('w') as out:
  subprocess.run([PYTHON,str(ROOT/'state/controller.py'),'measure','--label',label,'--seconds','120','--rates','2000','--point-warmup','30'],env=env,stdout=out,stderr=subprocess.STDOUT,check=True)
 with (ROOT/'logs'/f'post-{label}.log').open('w') as out:
  analyses.append(subprocess.Popen([PYTHON,str(ROOT/'state/post.py'),label],stdout=out,stderr=subprocess.STDOUT))
for p in analyses:
 if p.wait():raise RuntimeError('saved-data analysis failed; inspect post logs')
(ROOT/'campaign-status.json').write_text(json.dumps({'stage':'complete'}))
