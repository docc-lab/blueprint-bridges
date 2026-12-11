#!/usr/bin/env python3
import collections,json,sys
from pathlib import Path
import numpy as np
sys.path.insert(0, str(Path(__import__('os').environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'utils'))
import spikediag_analyze as s
ROOT=Path(__file__).resolve().parents[1]
def stats(path):
 out={}
 lines=path.read_text().splitlines()
 for h,v in zip(lines[::2],lines[1::2]):
  for k,x in zip(h.split()[1:],v.split()[1:]):
   out[h.split(':')[0]+k]=int(x)
 return out

def run(label):
 point=ROOT/label/'rate-02000'
 summary={}
 for base in ('hometimeline-service','hometimeline-cache'):
  before=stats(point/f'{base}-tcp-before.txt');after=stats(point/f'{base}-tcp-after.txt')
  summary[base]={'tcp_deltas':{k:after[k]-v for k,v in before.items() if after[k]!=v}}
  d=s.analyse_pcap(point/f'{base}.pcap',http_port=6379)
  ret=d['retrans']
  summary[base].update(packets=d['packets'],retrans_count=len(ret),retrans_by_endpoint=dict(collections.Counter(f'{r[1]}:{r[2]}->{r[3]}:{r[4]}' for r in ret)),zero_windows=len(d['zero_windows']),rsts=len(d['rsts']))
  delays=[r[-1] for r in ret if r[-1] is not None]
  summary[base]['retrans_delay_ms_percentiles']={str(p):float(np.percentile(delays,p)) for p in (0,50,90,99,100)} if delays else {}
  pairs=np.array([p for values in d['http'].values() for p in values])
  if len(pairs):
   ms=(pairs[:,1]-pairs[:,0])*1000
   summary[base]['first_response_ms']={str(p):float(np.percentile(ms,p)) for p in (0,50,90,99,100)}
   np.savez_compressed(ROOT/label/'analysis'/f'{base}-first-response.npz',sent=pairs[:,0],received=pairs[:,1])
  (ROOT/label/'analysis'/f'{base}-retrans.json').write_text(json.dumps(ret))
 (ROOT/label/'analysis'/'redis-summary.json').write_text(json.dumps(summary,indent=2)+'\n')
 for base,d in summary.items():
  print(base,{k:v for k,v in d.items() if k!='retrans_by_endpoint'})
if __name__=='__main__':run(sys.argv[1])
