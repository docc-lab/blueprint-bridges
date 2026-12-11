#!/usr/bin/env python3
"""Remove leftover Blueprint deployments before a new one is placed, so it gets the whole cluster.

Placement sizes a deployment from each node's allocatable CPU, assuming earlier Blueprint
deployments are gone. A leftover one, such as an earlier one-shot deployment in `default` while a
sweep deploys into its own namespace, still holds its CPU: the new pods then stay Pending, and
the leftover competes with the measurement. The deploy scripts and the sweep driver call this
before placement.

What it removes, in namespaces other than the target:

* Blueprint resources (Deployments, DaemonSets, StatefulSets, Services, ConfigMaps, Jobs labelled
  `io.kompose.service=<name>-ctr` or `retctx-e2e`) in one-shot namespaces: `default` (where the
  Social Network deploy script puts them) and any namespace labelled
  `blueprint.uservices/one-shot=true`. Only one benchmark deployment
  occupies the cluster at a time, as the Social Network deploy script already enforces in `default`.
* The same in any other (sweep) namespace, unless a sweep may still be running there: a sweep
  writes a heartbeat annotation on its namespace at every stage, and recreates its pods at every
  load point. A namespace is left alone while its heartbeat, or (for campaigns that write none,
  such as the Hotel Reservation ones in dsb-hotel) its newest Blueprint pod, is less than an hour
  old, unless the heartbeat says the sweep finished or failed. Then the caller stops
  and says how to remove it by hand.

Never removed: anything that is not a Blueprint resource, and namespaces themselves. Before
deleting, the resources' full definitions are saved to <record>/removed-<namespace>-<time>.yaml,
so `kubectl apply -f` restores them (without their data).

Non-Blueprint pods that request CPU are reported; with --refuse-others the caller stops on them
(a measurement needs the cluster to itself). Placement counts them as occupying their CPU.

Usage:
  cluster_cleanup.py --target NS [--include-target] [--record DIR] [--check-only] [--refuse-others]

Exit status: 0 when nothing is in the way (after removal), 2 when something must be resolved by
hand (a possibly running sweep, or other workloads with --refuse-others), or with --check-only
when anything would be removed.
"""
import argparse
import datetime
import json
import subprocess
import sys
import time
from pathlib import Path

import deployment_checks

ONE_SHOT_NAMESPACES = ('default',)   # dsb-hotel and dsb-sn also hold campaign sweeps
ONE_SHOT_LABEL = 'blueprint.uservices/one-shot'
SWEEP_LABEL = 'blueprint.uservices/sweep'
HEARTBEAT = 'blueprint.uservices/sweep-heartbeat'
STAGE = 'blueprint.uservices/sweep-stage'
FINISHED_STAGES = ('failed', 'sweep-complete', 'complete')
ACTIVE_SECONDS = 3600
KINDS = 'deployments,daemonsets,statefulsets,services,configmaps,jobs'


def system_namespace(namespace):
    return namespace in ('kube-system', 'kube-public', 'kube-node-lease', 'registry') or namespace.endswith('-system')


def blueprint(obj):
    labels = obj['metadata'].get('labels') or {}
    return bool(labels.get('retctx-e2e')) or str(labels.get('io.kompose.service', '')).endswith('-ctr')


def _age(timestamp, now):
    t = datetime.datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
    return (now - t).total_seconds()


def plan(namespaces, pods, resources, target, include_target=False, now=None):
    """Decide what to remove. Pure: takes `kubectl get -o json` items, returns a dict.

    remove: {namespace: [resources]}; blocked: {namespace: reason}; others: [(namespace, pod, cpu)]."""
    now = now or datetime.datetime.now(datetime.timezone.utc)
    meta = {n['metadata']['name']: n['metadata'] for n in namespaces}
    by_ns = {}
    for r in resources:
        if blueprint(r):
            by_ns.setdefault(r['metadata']['namespace'], []).append(r)
    # A sweep between points has no Blueprint resources but may still have terminating pods, or
    # only its heartbeat: those namespaces count too, so a new deployment does not start under it.
    candidates = set(by_ns) | {p['metadata']['namespace'] for p in pods if blueprint(p)} | {
        name for name, m in meta.items() if (m.get('annotations') or {}).get(HEARTBEAT)}
    remove, blocked, others = {}, {}, []
    for ns in sorted(candidates):
        items = by_ns.get(ns, [])
        if (ns == target and not include_target) or system_namespace(ns):
            continue
        m = meta.get(ns, {})
        labels, notes = m.get('labels') or {}, m.get('annotations') or {}
        one_shot = ns in ONE_SHOT_NAMESPACES or labels.get(ONE_SHOT_LABEL) == 'true'
        if not one_shot:   # the target too, with --include-target: never remove a running sweep
            beat, stage = notes.get(HEARTBEAT), notes.get(STAGE)
            ns_pods = [p for p in pods if p['metadata']['namespace'] == ns and blueprint(p)]
            newest = min((_age(p['metadata']['creationTimestamp'], now) for p in ns_pods), default=None)
            if beat and stage not in FINISHED_STAGES and _age(beat, now) < ACTIVE_SECONDS:
                blocked[ns] = f'a sweep reported stage {stage!r} {int(_age(beat, now) // 60)} min ago'
                continue
            if not beat and newest is not None and newest < ACTIVE_SECONDS:
                blocked[ns] = f'its newest pod is {int(newest // 60)} min old; a sweep may be running there'
                continue
        if items:
            remove[ns] = items
    for p in pods:
        ns = p['metadata']['namespace']
        if ns == target or system_namespace(ns) or blueprint(p):
            continue
        if p['status'].get('phase') in ('Succeeded', 'Failed'):
            continue
        cpu = deployment_checks.requests(p['spec'])['cpu']
        if cpu > 0:
            others.append((ns, p['metadata']['name'], float(cpu)))
    return {'remove': remove, 'blocked': blocked, 'others': others}


def kubectl_json(*args):
    out = subprocess.run(['kubectl', *args, '-o', 'json'], capture_output=True, text=True, check=True, timeout=60).stdout
    return json.loads(out)['items']


def remove(namespace, items, record_dir):
    record_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    names = [f"{r['kind'].lower()}/{r['metadata']['name']}" for r in items]
    saved = subprocess.run(['kubectl', '-n', namespace, 'get', *names, '-o', 'yaml'],
                           capture_output=True, text=True, check=True, timeout=120).stdout
    record = record_dir / f'removed-{namespace}-{stamp}.yaml'
    record.write_text(saved)
    print(f'  {namespace}: removing {len(names)} Blueprint resources (saved to {record})', flush=True)
    subprocess.run(['kubectl', '-n', namespace, 'delete', *names, '--ignore-not-found=true', '--wait=true',
                    '--timeout=300s'], check=True, timeout=330, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + 300
    while any(blueprint(p) for p in kubectl_json('-n', namespace, 'get', 'pods')):
        if time.monotonic() > deadline:
            raise RuntimeError(f'{namespace}: Blueprint pods did not terminate within 5 minutes')
        time.sleep(3)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    p.add_argument('--target', required=True, help='namespace the new deployment goes into')
    p.add_argument('--include-target', action='store_true',
                   help="also remove the target namespace's earlier Blueprint resources (with the same "
                        "protection for a sweep that may be running there)")
    p.add_argument('--record', type=Path, default=Path.home() / 'blueprint-removed',
                   help='where removed definitions are saved (default ~/blueprint-removed)')
    p.add_argument('--check-only', action='store_true', help='report, remove nothing')
    p.add_argument('--refuse-others', action='store_true',
                   help='stop if non-Blueprint pods request CPU (for measurements)')
    a = p.parse_args(argv)
    result = plan(kubectl_json('get', 'namespaces'), kubectl_json('get', 'pods', '-A'),
                  kubectl_json('get', KINDS, '-A'), a.target, a.include_target)
    status = 0
    for ns, reason in result['blocked'].items():
        print(f'  {ns}: left alone, {reason}. If nothing is running there, remove it with: '
              f'kubectl delete namespace {ns}', file=sys.stderr)
        status = 2
    if result['others']:
        print('  other workloads requesting CPU (counted as occupied by placement):', file=sys.stderr)
        for ns, name, cpu in result['others'][:15]:
            print(f'    {ns}/{name}: {cpu:g} CPU', file=sys.stderr)
        if len(result['others']) > 15:
            print(f"    ... and {len(result['others']) - 15} more", file=sys.stderr)
        if a.refuse_others:
            status = 2
    if not result['remove']:
        print('  no leftover Blueprint deployments to remove', flush=True)
    for ns, items in result['remove'].items():
        if a.check_only:
            print(f'  {ns}: would remove {len(items)} Blueprint resources', file=sys.stderr)
            status = 2   # --check-only answers "is the cluster clear?"
        elif status == 0:
            remove(ns, items, a.record)
    if status and result['remove'] and not a.check_only:
        print('  nothing removed, because of the above', file=sys.stderr)
    return status


if __name__ == '__main__':
    try:
        sys.exit(main())
    except (subprocess.SubprocessError, RuntimeError, OSError) as error:
        sys.exit(f'ERROR: cleanup failed: {error}')
