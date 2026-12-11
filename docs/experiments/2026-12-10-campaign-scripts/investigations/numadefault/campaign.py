from pathlib import Path
import subprocess,sys,json
root=Path(__file__).resolve().parents[1]
for i in range(1,4):
 label=f'fresh2000-numa-r{i}'
 for action,args in [('deploy',['--redis-save','off']),('measure',['--rates','2000','--seconds','120','--point-warmup','30','--capture-snaplen','192'])]:
  with (root/'logs'/f'{action}-{label}.log').open('w') as log:
   subprocess.run([sys.executable,str(root/'state/controller.py'),action,'--label',label,*args],stdout=log,stderr=subprocess.STDOUT,check=True)
 with (root/'logs'/f'post-{label}.log').open('w') as log:
  subprocess.run([sys.executable,str(root/'state/post.py'),label],stdout=log,stderr=subprocess.STDOUT,check=True)
(root/'campaign-complete.json').write_text(json.dumps({'complete':True,'fresh_trials':3})+'\n')
