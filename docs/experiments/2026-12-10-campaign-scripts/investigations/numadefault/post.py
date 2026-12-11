from pathlib import Path
import subprocess,sys,os
os.nice(10)
root=Path(__file__).resolve().parent
for script in ['analyze.py','http_fifo.py','redis_analyze.py','plot.py']:
 subprocess.run([sys.executable,str(root/script),sys.argv[1]],check=True)
