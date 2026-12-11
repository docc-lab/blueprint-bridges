from pathlib import Path
import subprocess,sys
root=Path(__file__).resolve().parents[1]
label='fresh2000-numa-ram-r3'
for action,args in [('deploy',['--redis-save','off']),('measure',['--rates','2000','--seconds','180','--point-warmup','30','--capture-snaplen','0'])]:
 with (root/'logs'/f'{action}-{label}.log').open('w') as log:
  subprocess.run([sys.executable,str(root/'state/controller.py'),action,'--label',label,*args],stdout=log,stderr=subprocess.STDOUT,check=True)
with (root/'logs'/f'post-{label}.log').open('w') as log:
 subprocess.run([sys.executable,str(root/'state/post.py'),label],stdout=log,stderr=subprocess.STDOUT,check=True)
