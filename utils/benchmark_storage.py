#!/usr/bin/env python3
"""Verified local SSD storage for the Kubernetes benchmark runners."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import json
import math
import os
from pathlib import Path
import shlex
import subprocess
import sys

import yaml
from deployment_checks import eligible

HERE = Path(__file__).resolve().parent
ROOT = '/var/lib/blueprint/ssd'
LABEL = 'blueprint.uservices/ssd-ready'
ANNOTATION = 'blueprint.uservices/storage'
VOLUME = 'blueprint-ssd'
ENV_UID = 'BLUEPRINT_STORAGE_POD_UID'
KINDS = {'Deployment', 'StatefulSet', 'DaemonSet'}
STORES = {27017: ('mongodb', [('data', '/data/db'), ('config', '/data/configdb')]),
          6379: ('redis', [('data', '/data')]),
          9200: ('elasticsearch', [('data', '/usr/share/elasticsearch/data')])}


# `utils/setup_environment.sh --storage off|ssd` saves the cluster's choice here (gitignored), so
# HDD-only testbeds opt out once instead of on every command.
SAVED_POLICY = Path(__file__).resolve().parent.parent / '.blueprint-storage'
OPT_OUT = ("No SSD is required to run, only to measure representative latency. To use spinning "
           "disks anyway (e.g. Emulab d710), run 'utils/setup_environment.sh --storage off' once, "
           "or pass '--storage off' to a single build; databases then use the images' default "
           "storage and latency includes disk stalls. See docs/manual/cluster_setup.md "
           "(HDD-only testbeds).")


def saved_policy():
    try:
        return SAVED_POLICY.read_text().strip() or None
    except FileNotFoundError:
        return None


def policy(value=None):
    """Explicit value, then BLUEPRINT_BENCHMARK_STORAGE, then the saved setup choice, then ssd."""
    mode = value or os.environ.get('BLUEPRINT_BENCHMARK_STORAGE') or saved_policy() or 'ssd'
    if mode not in ('ssd', 'off'):
        raise ValueError(f'storage mode must be ssd or off, not {mode!r} '
                         f'(--storage, BLUEPRINT_BENCHMARK_STORAGE or {SAVED_POLICY})')
    return mode


def min_free_gib():
    value = int(os.environ.get('BLUEPRINT_SSD_MIN_FREE_GIB', '10'))
    if value < 1:
        raise ValueError('BLUEPRINT_SSD_MIN_FREE_GIB must be positive')
    return value


def kube(*args):
    return subprocess.check_output(['kubectl', *map(str, args)], text=True, timeout=90)


def store(container):
    matches = [STORES[p['containerPort']] for p in container.get('ports', [])
               if p.get('containerPort') in STORES]
    if len(matches) > 1:
        raise ValueError(f"ambiguous database ports in {container['name']}")
    return matches[0] if matches else None


def prepare_documents(documents, mode=None):
    """Generation is offline. Host setup and media checks happen before apply."""
    mode = policy(mode)
    for doc in documents:
        if doc.get('kind') not in KINDS:
            continue
        template = doc['spec']['template']
        pod = template['spec']
        targets = [(i, c, store(c)) for i, c in enumerate(pod['containers']) if store(c)]
        if not targets:
            continue
        metadata = template.setdefault('metadata', {})
        annotations = metadata.setdefault('annotations', {})
        managed = annotations.get(ANNOTATION) == 'ssd-v1'
        if managed:
            pod['initContainers'] = [c for c in pod.get('initContainers', [])
                                     if not c['name'].startswith('blueprint-ssd-')]
            pod['volumes'] = [v for v in pod.get('volumes', []) if v['name'] != VOLUME]
            pod.get('nodeSelector', {}).pop(LABEL, None)
            for c in pod['containers']:
                c['env'] = [e for e in c.get('env', []) if e['name'] != ENV_UID]
                c['volumeMounts'] = [v for v in c.get('volumeMounts', []) if v['name'] != VOLUME]
        annotations[ANNOTATION] = 'image-default' if mode == 'off' else 'ssd-v1'
        if mode == 'off':
            continue
        if any(v['name'] == VOLUME for v in pod.get('volumes', [])):
            raise ValueError(f'{VOLUME} is reserved for managed benchmark storage')
        if any(c['name'].startswith('blueprint-ssd-') for c in pod.get('initContainers', [])):
            raise ValueError('blueprint-ssd- init container names are reserved')
        pod.setdefault('nodeSelector', {})[LABEL] = 'true'
        pod.setdefault('volumes', []).append({'name': VOLUME, 'hostPath': {'path': ROOT, 'type': 'Directory'}})
        uid_env = {'name': ENV_UID, 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.uid'}}}
        for index, container, (owner, paths) in targets:
            mounts = container.setdefault('volumeMounts', [])
            if any(m['mountPath'] in {p for _, p in paths} for m in mounts):
                raise ValueError(f"{container['name']}: existing data mount; use storage=off to retain an external storage policy")
            if any(e['name'] == ENV_UID for e in container.get('env', [])):
                raise ValueError(f'{ENV_UID} is reserved for managed benchmark storage')
            container.setdefault('env', []).append(copy.deepcopy(uid_env))
            directories = []
            for name, mount in paths:
                directory = f'{index}-{name}'
                directories.append(directory)
                mounts.append({'name': VOLUME, 'mountPath': mount,
                               'subPathExpr': f'$({ENV_UID})/{directory}'})
            security = {**pod.get('securityContext', {}), **container.get('securityContext', {})}
            if 'runAsUser' in security:
                owner = f"{security['runAsUser']}:{security.get('runAsGroup', security['runAsUser'])}"
            pod.setdefault('initContainers', []).append({
                'name': f'blueprint-ssd-{index}', 'image': container['image'],
                'imagePullPolicy': container.get('imagePullPolicy', 'IfNotPresent'),
                'command': ['sh', '-ec', (HERE / 'benchmark_storage_init.sh').read_text(),
                            'blueprint-ssd', owner, *directories],
                'env': [copy.deepcopy(uid_env), {'name': 'BLUEPRINT_STORAGE_MIN_KIB',
                                               'value': str(min_free_gib() * 1024**2)}],
                'securityContext': {'runAsUser': 0, 'runAsGroup': 0, 'runAsNonRoot': False},
                'resources': {'requests': {'cpu': '10m', 'memory': '16Mi'},
                              'limits': {'cpu': '100m', 'memory': '64Mi'}},
                'volumeMounts': [{'name': VOLUME, 'mountPath': '/blueprint-storage'}],
            })
    return documents


def read_documents(path):
    path = Path(path)
    files = sorted(path.glob('*.yaml')) if path.is_dir() else [path]
    return [(f, [d for d in yaml.safe_load_all(f.read_text()) if d]) for f in files]


def prepare(path, mode=None):
    for file, documents in read_documents(path):
        prepare_documents(documents, mode)
        file.write_text(yaml.safe_dump_all(documents, sort_keys=False))


def remote(node, action, target=None, active=None, age=1):
    if not node or node.startswith('-') or any(c.isspace() for c in node):
        raise ValueError(f'invalid SSH node name {node!r}')
    argv = ['sudo', '-n']
    if active is not None:
        argv += ['env', 'BLUEPRINT_ACTIVE_PODS=' + json.dumps(active)]
    argv += ['python3', '-', action, '--min-free-gib', str(min_free_gib()), '--min-age-hours', str(age)]
    if target:
        argv += ['--target', target]
    result = subprocess.run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', node,
                             shlex.join(argv)], input=(HERE / 'benchmark_storage_node.py').read_text(),
                            capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise ValueError(f'{node}: {result.stderr.strip() or result.stdout.strip()}')
    return json.loads(result.stdout)


def configure_nodes(nodes, target=None):
    def configure(node):
        name = node['metadata']['name']
        try:
            result = remote(name, 'configure', target)
        except (ValueError, subprocess.SubprocessError) as error:
            if LABEL in node['metadata'].get('labels', {}):
                kube('label', 'node', name, LABEL + '-')
            return name, {'error': str(error)}
        kube('label', 'node', name, LABEL + '=true', '--overwrite')
        return name, result
    return dict(ThreadPoolExecutor(max_workers=8).map(configure, nodes))


def preflight_documents(documents, evidence=None):
    workloads = [d for d in documents if d.get('kind') in KINDS
                 and d['spec']['template'].get('metadata', {}).get('annotations', {}).get(ANNOTATION) == 'ssd-v1']
    if not workloads:
        return {}
    nodes = json.loads(kube('get', 'nodes', '-o', 'json'))['items']
    candidates = {}
    eligible_names = {}
    for doc in workloads:
        pod = copy.deepcopy(doc['spec']['template']['spec'])
        pod.get('nodeSelector', {}).pop(LABEL, None)
        # Inspect every eligible node; storage does not override existing placement.
        selected = [n for n in nodes if eligible(n, pod)]
        if not selected:
            raise ValueError(f"{doc['metadata']['name']}: no eligible node for SSD storage")
        eligible_names[doc['metadata']['name']] = [n['metadata']['name'] for n in selected]
        candidates.update((n['metadata']['name'], n) for n in selected)
    results = configure_nodes(list(candidates.values()))
    if evidence:
        Path(evidence).write_text(json.dumps(results, indent=2) + '\n')
    for name, names in eligible_names.items():
        if not any('error' not in results[n] for n in names):
            raise ValueError(f'{name}: no verified SSD node: ' + '; '.join(results[n]['error'] for n in names)
                             + '\n' + OPT_OUT)
    failures = {n: r['error'] for n, r in results.items() if 'error' in r}
    if failures:
        print('Excluded nodes without verified SSD storage: ' + json.dumps(failures), flush=True)
    print('SSD preflight passed: ' + ', '.join(n for n, r in results.items() if 'error' not in r), flush=True)
    return results


def preflight(path, evidence=None):
    return preflight_documents([d for _, docs in read_documents(path) for d in docs], evidence)


def verify_documents(documents, namespace=None, evidence=None):
    results = []
    for doc in documents:
        if doc.get('kind') not in KINDS:
            continue
        template = doc['spec']['template']
        if template.get('metadata', {}).get('annotations', {}).get(ANNOTATION) != 'ssd-v1':
            continue
        ns = doc['metadata'].get('namespace') or namespace
        prefix = ['-n', ns] if ns else []
        selector = ','.join(f'{k}={v}' for k, v in doc['spec']['selector']['matchLabels'].items())
        pods = json.loads(kube(*prefix, 'get', 'pods', '-l', selector, '-o', 'json'))['items']
        pods = [p for p in pods if not p['metadata'].get('deletionTimestamp')]
        if not pods:
            raise ValueError(f"{doc['metadata']['name']}: no pods for storage verification")
        expected = {c['name'] for c in template['spec']['initContainers'] if c['name'].startswith('blueprint-ssd-')}
        for pod in pods:
            done = {c['name'] for c in pod['status'].get('initContainerStatuses', [])
                    if c.get('state', {}).get('terminated', {}).get('exitCode') == 0}
            if not expected <= done:
                raise ValueError(f"{pod['metadata']['name']}: SSD init checks have not succeeded")
            if not any(c['type'] == 'Ready' and c['status'] == 'True'
                       for c in pod['status'].get('conditions', [])):
                raise ValueError(f"{pod['metadata']['name']}: database pod is not Ready")
            logs = {name: kube(*prefix, 'logs', pod['metadata']['name'], '-c', name) for name in sorted(expected)}
            if not all('Blueprint SSD storage verified:' in log for log in logs.values()):
                raise ValueError(f"{pod['metadata']['name']}: missing SSD verification evidence")
            results.append({'pod': pod['metadata']['name'], 'uid': pod['metadata']['uid'],
                            'node': pod['spec']['nodeName'], 'checks': logs})
    if evidence:
        Path(evidence).write_text(json.dumps(results, indent=2) + '\n')
    print(f'SSD startup checks verified for {len(results)} database pods', flush=True)
    return results


def verify(path, namespace=None, evidence=None):
    return verify_documents([d for _, docs in read_documents(path) for d in docs], namespace, evidence)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('prepare', 'preflight', 'verify', 'configure', 'prune'))
    p.add_argument('path', type=Path, nargs='?')
    p.add_argument('--mode', choices=('ssd', 'off'))
    p.add_argument('--namespace')
    p.add_argument('--evidence', type=Path)
    p.add_argument('--node', action='append', help='Worker hostname; repeat for several nodes')
    p.add_argument('--target', help='Dedicated existing SSD filesystem directory, for configure')
    p.add_argument('--min-age-hours', type=float, default=1)
    args = p.parse_args()
    if args.action in ('prepare', 'preflight', 'verify'):
        if not args.path:
            p.error('manifest directory or multi-document YAML file is required')
        if args.action == 'prepare':
            prepare(args.path, args.mode)
        elif args.action == 'preflight':
            preflight(args.path, args.evidence)
        else:
            verify(args.path, args.namespace, args.evidence)
        return
    if not math.isfinite(args.min_age_hours) or args.min_age_hours < 1:
        p.error('pruning retains at least one hour of data')
    nodes = json.loads(kube('get', 'nodes', '-o', 'json'))['items']
    nodes = [n for n in nodes if n['metadata']['name'] in args.node] if args.node else [n for n in nodes if eligible(n, {})]
    if not nodes or (args.node and set(args.node) != {n['metadata']['name'] for n in nodes}):
        p.error('no matching nodes, or an unknown --node')
    if args.action == 'configure':
        result = configure_nodes(nodes, args.target)
    else:
        # An API failure aborts before any deletion; protect pods in ALL namespaces.
        active = [v['metadata']['uid'] for v in json.loads(kube('get', 'pods', '-A', '-o', 'json'))['items']]
        result = {n['metadata']['name']: remote(n['metadata']['name'], 'prune', active=active,
                                              age=args.min_age_hours) for n in nodes}
    if args.evidence:
        args.evidence.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result, indent=2))
    if args.action == 'configure' and any('error' in r for r in result.values()):
        raise ValueError('some nodes lack verified SSD storage; see the node-specific errors above.\n' + OPT_OUT)


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f'ERROR: {error}')
