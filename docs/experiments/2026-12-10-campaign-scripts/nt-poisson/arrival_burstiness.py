"""Summarize captured request-send cadence over seconds 10–170; latency results stay unfiltered."""
import json
from datetime import datetime
from pathlib import Path
import numpy as np
ROOT=Path(__file__).resolve().parents[1]
rows=[]
for trial in json.loads((ROOT/'report/trials.json').read_text()):
 path=ROOT/trial['label']/'analysis/http.npz'
 if not path.exists():continue
 with np.load(path) as data:
  t=data['sent']-datetime.fromisoformat(trial['started']).timestamp()
  t=t[(t>=10)&(t<170)]-10
  bins=np.bincount((t*1000).astype(int),minlength=160000)
  phases=[]
  for offset in [0,.25,.5,.75]:
   shifted=np.bincount((t*1000+offset).astype(int),minlength=160001)[1:160000]
   phases.append(float(shifted.var()/shifted.mean()))
  rows.append({'label':trial['label'],'rate':trial['offered_rps'],'window_seconds':[10,170],'bin_ms':1,'mean_per_ms':float(bins.mean()),'p99_per_ms':float(np.percentile(bins,99)),'maximum_per_ms':int(bins.max()),'empty_ms_fraction':float(np.mean(bins==0)),'fano_factor':float(bins.var()/bins.mean()),'fano_across_bin_phase_offsets':phases})
(ROOT/'report/arrival-burstiness.json').write_text(json.dumps(rows,indent=2)+'\n')
for r in sorted(rows,key=lambda r:(r['rate'],r['label'])):print(r['label'],round(r['empty_ms_fraction'],3),[round(v,2) for v in r['fano_across_bin_phase_offsets']])
