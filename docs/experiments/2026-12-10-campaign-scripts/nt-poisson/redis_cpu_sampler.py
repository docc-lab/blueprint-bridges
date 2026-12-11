#!/usr/bin/env python3
"""Read-only main-thread CPU placement and scheduler wait sampling."""
import pathlib,sys,time,re
p=pathlib.Path('/proc')/sys.argv[1]
while p.exists() and not pathlib.Path('/run/blueprint-ssd-ramp/stop').exists():
 t=time.time()
 try:
  f=(p/'stat').read_text().rsplit(')',1)[1].split()
  sched=(p/'schedstat').read_text().split()
  detail=(p/'sched').read_text()
  numa=re.search(r'^numa_pages_migrated\s+:\s+(\d+)',detail,re.M)
  migrations=re.search(r'^se.nr_migrations\s+:\s+(\d+)',detail,re.M)
  print(t,f[36],f[11],f[12],f[21],*sched,int(numa.group(1)) if numa else -1,int(migrations.group(1)) if migrations else -1,flush=True)
 except FileNotFoundError:break
 time.sleep(max(0,.1-(time.time()-t)))
