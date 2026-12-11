"""Stop only the perf descendant of our recorded wrapper; wait before copying data.

Run on the target node as: python3 stop_perf.py /path/to/our-perf.pid
"""
from pathlib import Path
import subprocess
import sys
import time

root = int(Path(sys.argv[1]).read_text())
rows = {}
for line in subprocess.check_output(['ps', '-eo', 'pid=,ppid=,args='], text=True).splitlines():
    pid, parent, command = line.split(None, 2)
    rows[int(pid)] = (int(parent), command)
descendants = {root}
while True:
    more = {pid for pid, (parent, command) in rows.items() if parent in descendants}
    if more <= descendants:
        break
    descendants.update(more)
targets = [pid for pid in descendants if pid in rows
           and Path(rows[pid][1].split()[0]).name == 'perf']
for pid in targets:
    subprocess.run(['sudo', '-n', 'kill', '-INT', str(pid)], check=True)
deadline = time.monotonic() + 30
for pid in targets:
    while True:
        try:
            state = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[0]
        except FileNotFoundError:
            break
        if state == 'Z':
            break
        if time.monotonic() > deadline:
            raise TimeoutError(f'perf {pid} did not finish; do not copy an unfinished data file')
        time.sleep(.1)
