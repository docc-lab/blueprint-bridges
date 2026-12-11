#!/usr/bin/env python3
from pathlib import Path
import json,subprocess,sys,time
ROOT=Path(__file__).resolve().parents[1]
for _ in range(600):
 if (ROOT/'crossover-complete.json').exists():break
 time.sleep(3)
else:raise RuntimeError('crossover did not complete')
for label,pinned in [('fresh2000-short-r3',False),('fresh2000-pin-short-r2',True)]:
 cmd=[sys.executable,str(ROOT/'state/controller.py'),'deploy','--label',label,'--redis-save','off']
 if pinned:cmd+=['--redis-cpu','8']
 with (ROOT/'logs'/f'deploy-{label}.log').open('w') as log:subprocess.run(cmd,stdout=log,stderr=subprocess.STDOUT,check=True)
 with (ROOT/'logs'/f'measure-{label}.log').open('w') as log:
  subprocess.run([sys.executable,str(ROOT/'state/controller.py'),'measure','--label',label,'--seconds','120','--rates','2000','--point-warmup','30','--capture-snaplen','192'],stdout=log,stderr=subprocess.STDOUT,check=True)
 with (ROOT/'logs'/f'post-{label}.log').open('w') as log:
  subprocess.run([sys.executable,str(ROOT/'state/post.py'),label],stdout=log,stderr=subprocess.STDOUT,check=True)
(ROOT/'capture-control-complete.json').write_text(json.dumps({'complete':True}))
