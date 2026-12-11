from pathlib import Path
import collections,json,sys
import numpy as np
sys.path.insert(0, str(Path(__import__('os').environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'utils'))
from spikediag_http_fifo import analyse
root=Path(__file__).resolve().parents[1]
label=sys.argv[1];point=root/label/'rate-02000';caps=[]
for name in ['node-0','node-7']:
 pairs,meta=analyse(point/f'{name}.pcap',with_connections=True,with_sequences=True)
 byconn=collections.defaultdict(dict)
 for t0,t1,earliest,key,seq in pairs:byconn[key][seq]=(t0,t1)
 caps.append(byconn)
 print(name,meta,flush=True)
rows=[]
for conn,client in caps[0].items():
 for seq,a in client.items():
  b=caps[1].get(conn,{}).get(seq)
  if b is not None:rows.append((a[0],a[1],b[0],b[1]))
a=np.array(rows);outer=(a[:,1]-a[:,0])*1000;inner=(a[:,3]-a[:,2])*1000;network=outer-inner
out={'paired_at_both_ends':len(a),'network_plus_kernel_delta_ms':{str(p):float(np.percentile(network,p)) for p in [0,50,99,100]},
 'slow_http_requests':int(sum(outer>150)),'slow_request_inside_fraction':float(inner[outer>150].sum()/outer[outer>150].sum()) if any(outer>150) else None}
(root/label/'analysis/http-path.json').write_text(json.dumps(out,indent=2)+'\n')
np.savez_compressed(root/label/'analysis/http-path.npz',client_sent=a[:,0],client_received=a[:,1],server_received=a[:,2],server_sent=a[:,3])
print(json.dumps(out,indent=2))
