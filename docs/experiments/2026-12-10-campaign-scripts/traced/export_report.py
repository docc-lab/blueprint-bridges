"""Export compact measured data and a standalone plot reproducer to the repository."""
import json, os, shutil
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
DEST=Path(os.environ.get('BLUEPRINT_REPO', Path.home() / 'blueprint-bridges')) / 'docs/experiments/assets/2026-12-10-socialnet-ssd-ramp'
DEST.mkdir(parents=True,exist_ok=True)
rows=json.loads((ROOT/'report/trials.json').read_text())
for path in (ROOT/'report').iterdir():
    if path.suffix in ('.png','.pdf','.json','.csv'):
        shutil.copy2(path,DEST/path.name)
timelines={r['label']:json.loads((ROOT/r['label']/'analysis/seconds.json').read_text()) for r in rows}
(DEST/'timelines.json').write_text(json.dumps(timelines,indent=2)+'\n')
for source,name in [(ROOT/'protocol.json','protocol.json'),(ROOT/'state/current-provenance.json','provenance.json')]:
    shutil.copy2(source,DEST/name)
source=(ROOT/'state/analyze_ramp.py').read_text()
body=source[source.index('    fig,axes=plt.subplots(2,2'):source.index("\nif __name__=='__main__':")]
# The plotting half depends only on compact summaries and one-second windows.
setup='''#!/usr/bin/env python3
"""Regenerate PNG/PDF figures from the adjacent measured summaries. No smoothing."""
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
OUT=Path(__file__).resolve().parent

def main():
    rows=json.loads((OUT/'trials.json').read_text())
    timelines=json.loads((OUT/'timelines.json').read_text())
'''
body=body.replace("json.loads((ROOT/row['label']/'analysis/seconds.json').read_text())", "timelines[row['label']]")
(DEST/'plot.py').write_text(setup+body+"\nif __name__ == '__main__': main()\n")
print('Exported',len(rows),'completed trials to',DEST)
