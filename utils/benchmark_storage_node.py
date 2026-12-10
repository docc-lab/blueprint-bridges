#!/usr/bin/env python3
"""Worker-side SSD inspection/setup. Sent over SSH by benchmark_storage.py."""
import argparse
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import time

ROOT = Path('/var/lib/blueprint/ssd')
MARKER = '.blueprint-benchmark-storage-v1'


def output(*args):
    return subprocess.check_output(args, text=True, timeout=30)


def physical_disks(devices):
    """Walk inverse lsblk ancestry; reject mixed, unknown and virtual-only media."""
    leaves = []
    for device in devices:
        children = device.get('children', [])
        if children:
            leaves.extend(physical_disks(children))
        elif device.get('type') == 'disk' and device.get('rota') in (False, 0, '0'):
            leaves.append(device['name'])
        else:
            raise ValueError(f"not verified SSD-backed: {device}")
    if not leaves:
        raise ValueError('no physical block-device ancestry found')
    return sorted(set(leaves))


def inspect(path, min_free_gib=10):
    path = Path(path).resolve()
    existing = path
    while not existing.exists():
        existing = existing.parent
    mount = json.loads(output('findmnt', '-J', '-T', str(existing), '-o',
                              'SOURCE,TARGET,FSTYPE,MAJ:MIN'))['filesystems'][0]
    if mount['fstype'] in ('tmpfs', 'ramfs', 'overlay', 'nfs', 'nfs4'):
        raise ValueError(f"{path}: {mount['fstype']} is not verifiable local SSD storage")
    devices = json.loads(output('lsblk', '-J', '-s', '-p', '-o', 'NAME,TYPE,ROTA',
                                '/dev/block/' + mount['maj:min']))['blockdevices']
    disks = physical_disks(devices)
    free = shutil.disk_usage(existing).free
    if free < min_free_gib * 1024**3:
        raise ValueError(f'{path}: {free / 1024**3:.1f} GiB free; need {min_free_gib} GiB')
    return dict(path=str(path), mount=mount, physical_disks=disks, free_bytes=free)


def configure(target=None, min_free_gib=10):
    # Never replace an existing root, adopt arbitrary data, or format a device.
    if ROOT.exists() or ROOT.is_symlink():
        if not (ROOT / MARKER).is_file():
            raise ValueError(f'{ROOT}: existing path is not managed by Blueprint')
        if target and ROOT.resolve() != Path(target).resolve():
            raise ValueError(f'{ROOT} already points to {ROOT.resolve()}; refusing relocation')
        return inspect(ROOT, min_free_gib)
    failures = []
    candidates = [Path(target)] if target else [Path('/storage/blueprint/ssd'), ROOT]
    for candidate in candidates:
        try:
            if not candidate.is_absolute() or '..' in candidate.parts or len(candidate.parts) < 4:
                raise ValueError('SSD directory must be an absolute dedicated subdirectory')
            if candidate != ROOT and (ROOT in candidate.parents or candidate in ROOT.parents):
                raise ValueError('SSD target must not contain or be inside the managed alias')
            evidence = inspect(candidate, min_free_gib)
            if candidate.exists() and any(candidate.iterdir()) and not (candidate / MARKER).is_file():
                raise ValueError(f'{candidate}: refusing to adopt nonempty unmanaged directory')
            candidate.mkdir(parents=True, exist_ok=True)
            (candidate / MARKER).touch()
            ROOT.parent.mkdir(parents=True, exist_ok=True)
            if candidate.resolve() != ROOT:
                ROOT.symlink_to(candidate.resolve(), target_is_directory=True)
            return dict(evidence, alias=str(ROOT))
        except ValueError as error:
            failures.append(str(error))
    raise ValueError('; '.join(failures) + '; provide an SSD directory with configure --target')


def prune(active_uids, min_age_hours=1):
    """Delete only our marked, old, inactive pod directories; never follow symlinks."""
    if not math.isfinite(min_age_hours) or min_age_hours < 1:
        raise ValueError('pruning retains at least one hour of data')
    if not (ROOT / MARKER).is_file():
        raise ValueError(f'{ROOT}: not a managed benchmark storage root')
    removed = []
    for path in ROOT.iterdir():
        if not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', path.name):
            continue
        marker = path / '.blueprint-pod'
        if (path.is_symlink() or not path.is_dir() or path.name in active_uids
                or not marker.is_file() or marker.is_symlink()):
            continue
        if marker.read_text().strip() != path.name:
            continue
        if time.time() - marker.stat().st_mtime < min_age_hours * 3600:
            continue
        shutil.rmtree(path)
        removed.append(path.name)
    return removed


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('configure', 'check', 'prune'))
    p.add_argument('--target')
    p.add_argument('--min-free-gib', type=int, default=10)
    p.add_argument('--min-age-hours', type=float, default=1)
    args = p.parse_args()
    if args.min_free_gib < 1 or not math.isfinite(args.min_age_hours) or args.min_age_hours < 1:
        p.error('minimum free space must be positive; pruning retains at least one hour')
    if args.action == 'configure':
        result = configure(args.target, args.min_free_gib)
    elif args.action == 'check':
        if not (ROOT / MARKER).is_file():
            raise ValueError(f'{ROOT}: run benchmark_storage.py configure first')
        result = inspect(ROOT, args.min_free_gib)
    else:
        result = prune(set(json.loads(os.environ['BLUEPRINT_ACTIVE_PODS'])), args.min_age_hours)
    print(json.dumps(result))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(f'ERROR: {error}')
