#!/usr/bin/env python3
"""SN-specific HTTP FIFO decoder. Handles pipelining; rejects ambiguous response segments.
Request starts are visible POST prefixes. Responses are fixed 119-byte HTTP 200 messages
in this ComposePost workload. Full captures independently validate this assumption.
"""
from collections import defaultdict,deque,Counter
from pathlib import Path
import sys,json
import numpy as np
sys.path.insert(0, str(Path(__import__('os').environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'utils'))
import spikediag_analyze as s
ROOT=Path(__file__).resolve().parents[1]
def decode(path):
 pending=defaultdict(deque);high={};pairs=[];previous={};errors=Counter();requests=0;responses=0;max_pending=0
 for ts,src,sport,dst,dport,seq,ack,flags,window,plen,head in s.packets(path):
  if not plen:continue
  k=(bytes(src),sport,bytes(dst),dport)
  if seq+plen<=high.get(k,-1):errors['duplicate_data']+=1;continue
  if seq<high.get(k,seq):errors['overlap']+=1;continue
  high[k]=seq+plen
  if dport==2000 and head.startswith(b'POST /ComposePost?'):
   key=(bytes(src),sport,bytes(dst));pending[key].append(ts);requests+=1;max_pending=max(max_pending,len(pending[key]))
  elif sport==2000:
   key=(bytes(dst),dport,bytes(src))
   if not head.startswith(b'HTTP/1.1 200 OK\r\n') or plen!=119:
    errors['ambiguous_response']+=1
    raise ValueError((path,ts,plen,head))
   responses+=1
   if pending[key]:
    sent=pending[key].popleft();pairs.append((sent,ts,max(sent,previous.get(key,sent))));previous[key]=ts
   else:errors['unmatched_response']+=1
 meta=dict(requests=requests,responses=responses,paired=len(pairs),max_outstanding_per_connection=max_pending,errors=dict(errors),pending=sum(map(len,pending.values())))
 return np.array(pairs),meta
if __name__=='__main__':
 phase=ROOT/sys.argv[1]
 for point in sorted(phase.glob('rate-*')):
  pairs,meta=decode(point/'node-0.pcap')
  result=json.loads((point/'result.json').read_text());start=s.iso(result['started']) if hasattr(s,'iso') else None
  from datetime import datetime
  start=datetime.fromisoformat(result['started']).timestamp()
  vals=(pairs[:,1]-pairs[:,0])*1000;steady=vals[pairs[:,1]>=start+10.01]
  meta.update(mean_ms=float(steady.mean()),p99_ms=float(np.percentile(steady,99)),max_ms=float(steady.max()),wrk_p99=result['p99_ms'])
  queue=(pairs[:,2]-pairs[:,0])*1000;active=(pairs[:,1]-pairs[:,2])*1000
  mask=pairs[:,1]>=start+10.01
  meta.update(queue_p99_ms=float(np.percentile(queue[mask],99)),active_p99_ms=float(np.percentile(active[mask],99)),fraction_queued=float(np.mean(queue[mask]>.1)),slow_150ms=int(sum(vals>150)))
  dest=phase/'analysis';np.savez_compressed(dest/f'{point.name}-http-fifo.npz',sent=pairs[:,0],received=pairs[:,1],earliest_service=pairs[:,2])
  (dest/f'{point.name}-http-fifo.json').write_text(json.dumps(meta,indent=2)+'\n');print(point.name,json.dumps(meta),flush=True)
