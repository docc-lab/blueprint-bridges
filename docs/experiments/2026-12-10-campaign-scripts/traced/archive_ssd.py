"""Run on a worker as root: move SSD data dirs of pods that no longer exist to HDD /storage.

Directories under the SSD root are named by pod UID. Anything not in BLUEPRINT_ACTIVE_PODS
(every pod UID in the cluster) is moved, never deleted, to /storage/$USER/ssd-archive/.
Skipped when /storage shares the SSD's filesystem (moving would free nothing)."""
import getpass, json, os, shutil, sys
from pathlib import Path
root = Path('/var/lib/blueprint/ssd').resolve()
archive = Path('/storage') / (os.environ.get('SUDO_USER') or getpass.getuser()) / 'ssd-archive'   # runs under sudo
active = set(json.loads(os.environ['BLUEPRINT_ACTIVE_PODS']))
assert len(active) > 10, 'refusing: active pod list looks empty'
if not root.is_dir():
    print(json.dumps({'moved': [], 'note': 'no ssd root'})); sys.exit()
archive.mkdir(parents=True, exist_ok=True)
if os.stat(root).st_dev == os.stat(archive).st_dev:
    print(json.dumps({'moved': [], 'note': 'archive on same filesystem; skipped'})); sys.exit()
moved = []
for d in sorted(root.iterdir()):
    if d.is_dir() and d.name not in active and len(d.name) == 36:
        dest = archive / d.name
        assert not dest.exists(), dest
        shutil.move(str(d), str(dest))
        moved.append(d.name)
st = os.statvfs(root)
print(json.dumps({'moved': moved, 'ssd_free_gib': round(st.f_bavail * st.f_frsize / 2**30, 1)}))
