from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import subprocess,json
root=Path(__file__).resolve().parents[1]
rows=[]
for label in ['sameprocess-ramcapture-r1','fresh2000-numa-ram-r3','fresh2000-numa-ssd-r1']:
 point=root/label/'rate-02000'
 for c in json.loads((point/'capture-processes.json').read_text()):
  source=c['remote']+'/'+c['tag']+'.pcap';target=point/(c['tag']+'.pcap')
  size=int(subprocess.check_output(['ssh',f"node-{c['node']}",'stat -c %s '+source],text=True))
  assert not target.is_symlink() and target.stat().st_size==size,(source,target,size)
  rows.append(dict(node=c['node'],source=source,target=str(target),bytes=size))
active=[]
for i in range(10):
 listing=subprocess.check_output(['ssh',f'node-{i}','ps -eo pid,comm,args --no-headers'],text=True)
 for line in listing.splitlines():
  pid,comm,args=line.split(None,2);argv=args.split()
  owned=(comm=='tcpdump' and '/dev/shm/numadefault-dec10/' in args) or (comm in ['bash','python3'] and len(argv)>1 and argv[1].startswith('/dev/shm/numadefault-dec10/'))
  if owned:active.append((i,pid,comm))
assert not active,active
(root/'state/ram-capture-preservation.json').write_text(json.dumps(rows,indent=2)+'\n')
def cleanup(i):
 subprocess.run(['ssh',f'node-{i}','sudo rm -rf -- /dev/shm/numadefault-dec10'],check=True)
list(ThreadPoolExecutor(max_workers=10).map(cleanup,range(10)))
print('Verified 21 persistent capture copies; no owned RAM capture/sampler processes remain; cleared duplicate RAM files.')
