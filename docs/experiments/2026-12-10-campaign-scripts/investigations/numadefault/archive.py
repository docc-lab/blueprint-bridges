"""Preserve the reproducible experiment without multi-gigabyte packet captures."""
from pathlib import Path
import hashlib, json, tarfile

root = Path(__file__).resolve().parents[1]
target = root / 'reproduction.tar.gz'
files = []
for path in sorted(root.rglob('*')):
    if not path.is_file() or path.is_symlink():
        continue
    rel = path.relative_to(root)
    if path == target or path.suffix in {'.pcap', '.pyc', '.data'} or '__pycache__' in rel.parts:
        continue
    if path.name in {'reproduction.sha256', 'archive-inventory.json'}:
        continue
    files.append(path)
with tarfile.open(target, 'w:gz') as out:
    for path in files:
        out.add(path, arcname=path.relative_to(root), recursive=False)
sha = hashlib.sha256(target.read_bytes()).hexdigest()
(root / 'reproduction.sha256').write_text(f'{sha}  reproduction.tar.gz\n')
inventory = {'files':len(files), 'bytes':target.stat().st_size, 'sha256':sha,
             'excluded':'Raw pcaps, perf binary data, Python bytecode and symlinks. All raw data remain at the experiment root.'}
(root / 'archive-inventory.json').write_text(json.dumps(inventory,indent=2)+'\n')
print(json.dumps(inventory))
