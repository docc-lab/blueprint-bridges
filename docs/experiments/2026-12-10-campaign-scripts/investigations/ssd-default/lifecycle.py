from pathlib import Path
import subprocess,json,time,yaml,copy
root=Path(__file__).parent
ns='ssd-storage-test'
def k(*args,check=True):
 p=subprocess.run(['kubectl','-n',ns,*args],check=check,capture_output=True,text=True)
 return p.stdout

def pod():return next(p for p in json.loads(k('get','pods','-l','ssd-smoke=mongo-root','-o','json'))['items'] if not p['metadata'].get('deletionTimestamp'))
def count(p):return k('exec',p['metadata']['name'],'--','mongo','--quiet','--eval','db.getSiblingDB("blueprint_storage_test").sentinel.countDocuments({key:"persist"})').strip()
before=pod();name=before['metadata']['name']
k('exec',name,'--','mongo','--quiet','--eval','db.getSiblingDB("blueprint_storage_test").sentinel.insertOne({key:"persist"})')
assert count(before)=='1'
k('exec',name,'--','sh','-c','kill -TERM 1',check=False)
for _ in range(90):
 p=pod();c=p['status'].get('containerStatuses',[{}])[0]
 if c.get('restartCount',0)>=1 and c.get('ready'):break
 time.sleep(1)
else:raise RuntimeError('Mongo container restart failed')
assert p['metadata']['uid']==before['metadata']['uid'] and count(p)=='1'
k('rollout','restart','deployment/ssd-smoke-mongo-root')
k('rollout','status','deployment/ssd-smoke-mongo-root','--timeout=120s')
new=pod();assert new['metadata']['uid']!=before['metadata']['uid'] and count(new)=='0'
(root/'lifecycle.json').write_text(json.dumps({'same_pod_restart_retained_data':True,'replacement_pod_started_empty':True,'old_uid':before['metadata']['uid'],'new_uid':new['metadata']['uid']},indent=2)+'\n')
print('Container restart retained the document; replacement pod started empty.')
# Deliberately bypass host preflight to prove the pod's independent check rejects HDD.
subprocess.run(['ssh','node-2','sudo mkdir -p /storage/blueprint/ssd-negative-test && sudo touch /storage/blueprint/ssd-negative-test/.blueprint-benchmark-storage-v1'],check=True)
d=yaml.safe_load((root/'store-smoke/mongo-root.yaml').read_text());d['metadata']['name']='ssd-smoke-hdd'
d['spec']['selector']['matchLabels']={'ssd-smoke':'hdd'};d['spec']['template']['metadata']['labels']={'ssd-smoke':'hdd'}
d['spec']['template']['spec']['volumes'][0]['hostPath']['path']='/storage/blueprint/ssd-negative-test'
f=root/'hdd-negative.yaml';f.write_text(yaml.safe_dump(d,sort_keys=False));k('apply','-f',str(f))
for _ in range(60):
 ps=json.loads(k('get','pods','-l','ssd-smoke=hdd','-o','json'))['items']
 if ps:
  p=ps[0];log=k('logs',p['metadata']['name'],'-c','blueprint-ssd-0',check=False)
  if 'rotational device' in log:break
 time.sleep(1)
else:raise RuntimeError('HDD guard did not report expected failure')
assert not any(c.get('state',{}).get('running') for c in p['status'].get('containerStatuses',[]))
(root/'hdd-rejected.log').write_text(log)
print('HDD-backed mount rejected before MongoDB started.')
k('delete','-f',str(f),'--wait=true')
subprocess.run(['ssh','node-2','sudo rm /storage/blueprint/ssd-negative-test/.blueprint-benchmark-storage-v1 && sudo rmdir /storage/blueprint/ssd-negative-test'],check=True)
