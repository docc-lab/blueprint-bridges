#!/usr/bin/env python3
"""Fit a node placement to the cluster it will run on.

The placement layouts in gen_node_pinning.py were written for a 10-node CloudLab c220g5 cluster
(nodes node-1 to node-9, 40 cores each). This module adapts a layout to any cluster:

1. It reads every Ready, schedulable, untainted node and its allocatable CPU, minus what cluster
   services (kube-system and other *-system namespaces, and node agents run as DaemonSets) already
   request there, and minus the bridges' collector DaemonSet.
2. If the layout's node names all exist and every node's group fits, the layout is returned
   unchanged, so results on the reference cluster stay reproducible.
3. Otherwise every CPU request is scaled by one common factor, which keeps the services'
   proportions, and the layout's groups (a service with its caches and databases) are spread over
   the real nodes. With anti_affinity, services that call each other are not put on one node; when
   the cluster has too few nodes for that, the constraint is dropped with a warning.

fit_manifests() does the same for the per-node pieces of any deployment (Social Network or Hotel):
the collector DaemonSet's CPU and memory and its GOMEMLIMIT, and Elasticsearch's heap. They keep
their reference values (1 CPU, 4 GiB, 4 GB heap) unless the smallest node is too small for them.
"""
import json
from pathlib import Path
import re
import subprocess
import sys
from decimal import Decimal

import deployment_checks

COLLECTOR_CPU_M = 1000        # the otelcol DaemonSet's request on every node (inject_perf_env.py)
MIN_CPU_M = 100               # floor for one scaled request
HEADROOM = Decimal('0.95')    # leave 5% of each node unrequested when scaling

# Traced call edges of the Social Network (see gen_node_pinning.ANTI_AFFINITY_PLACEMENT).
CALLS = {
    'wrk2api-service': ['composepost-service', 'hometimeline-service', 'socialgraph-service', 'user-service',
                        'usertimeline-service'],
    'composepost-service': ['hometimeline-service', 'media-service', 'post-storage-service', 'text-service',
                            'uniqueid-service', 'user-service', 'usertimeline-service'],
    'hometimeline-service': ['post-storage-service', 'socialgraph-service'],
    'text-service': ['urlshorten-service', 'usermention-service'],
    'socialgraph-service': ['userid-service'],
    'user-service': ['socialgraph-service'],
    'uniqueid-service': ['usertimeline-service'],
    'usertimeline-service': ['post-storage-service'],
}
EDGES = {frozenset((a, b)) for a, callees in CALLS.items() for b in callees}


def _cluster_service(pod):
    """Pods that will still be there after a benchmark deployment replaces the current one."""
    namespace = pod['metadata']['namespace']
    if namespace == 'kube-system' or namespace.endswith('-system'):
        return True
    owners = pod['metadata'].get('ownerReferences') or []
    return any(o.get('kind') == 'DaemonSet' for o in owners) and not pod['metadata']['name'].startswith('otelcol-')


def node_resources(nodes=None, pods=None):
    """{node name: {'cpu': millicores, 'memory': bytes}} left after cluster services, in node-name
    order, for Ready, schedulable, untainted nodes; None if the cluster cannot be reached."""
    try:
        if nodes is None:
            nodes = json.loads(subprocess.run(['kubectl', 'get', 'nodes', '-o', 'json'], capture_output=True,
                                              text=True, check=True, timeout=30).stdout)['items']
        if pods is None:
            pods = json.loads(subprocess.run(['kubectl', 'get', 'pods', '-A', '-o', 'json'], capture_output=True,
                                             text=True, check=True, timeout=30).stdout)['items']
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    used = {}
    for pod in pods:
        if pod['status'].get('phase') in ('Succeeded', 'Failed') or not _cluster_service(pod):
            continue
        node = pod['spec'].get('nodeName')
        demand = deployment_checks.requests(pod['spec'])
        cpu, memory = used.get(node, (0, 0))
        used[node] = (cpu + demand['cpu'] * 1000, memory + demand['memory'])
    capacity = {}
    for node in nodes:
        if node.get('spec', {}).get('unschedulable'):
            continue
        if not any(c['type'] == 'Ready' and c['status'] == 'True' for c in node['status'].get('conditions', [])):
            continue
        if any(t.get('effect') in ('NoSchedule', 'NoExecute') for t in node['spec'].get('taints') or []):
            continue
        name = node['metadata']['labels'].get('kubernetes.io/hostname', node['metadata']['name'])
        allocatable = node['status']['allocatable']
        cpu, memory = used.get(node['metadata']['name'], (0, 0))
        capacity[name] = {
            'cpu': int(deployment_checks.quantity(allocatable.get('cpu', 0)) * 1000 - cpu),
            'memory': int(deployment_checks.quantity(allocatable.get('memory', 0)) - memory)}

    def key(n):
        m = re.search(r'(\d+)$', n)
        return (0, int(m.group(1)), n) if m else (1, 0, n)
    return dict(sorted(capacity.items(), key=lambda kv: key(kv[0])))


def cluster_capacity(nodes=None, pods=None):
    """{node name: CPU millicores available to benchmark services}, after cluster services and the
    collector DaemonSet; None if the cluster cannot be reached."""
    resources = node_resources(nodes, pods)
    if resources is None:
        return None
    return {n: r['cpu'] - COLLECTOR_CPU_M for n, r in resources.items()}


MI, GI = 1024 ** 2, 1024 ** 3
COLLECTOR_REFERENCE = {'cpu': 1000, 'memory': 4 * GI}
ES_HEAP_REFERENCE = 4 * GI


def per_node_sizes(resources):
    """Collector CPU (millicores) and memory, and Elasticsearch heap, for the smallest node.

    On nodes with at least 8 cores and 16 GiB free these are the reference values."""
    cpu = min(r['cpu'] for r in resources.values())
    memory = min(r['memory'] for r in resources.values())
    collector_cpu = min(COLLECTOR_REFERENCE['cpu'], max(200, cpu // 8 // 50 * 50))
    collector_memory = min(COLLECTOR_REFERENCE['memory'], max(512 * MI, memory // 4 // (256 * MI) * 256 * MI))
    heap = min(ES_HEAP_REFERENCE, max(512 * MI, memory // 6 // (256 * MI) * 256 * MI))
    return collector_cpu, collector_memory, heap


def _env(container, name, value):
    env = container.setdefault('env', [])
    for entry in env:
        if entry.get('name') == name:
            entry['value'] = value
            entry.pop('valueFrom', None)
            return
    env.append({'name': name, 'value': value})


def fit_manifests(directory, resources=None, log=print):
    """Size the collector DaemonSet and Elasticsearch heap in generated manifests for this cluster."""
    import yaml
    if resources is None:
        resources = node_resources()
    if not resources:
        log('cluster not reachable: collector and Elasticsearch sizes left as generated')
        return None
    collector_cpu, collector_memory, heap = per_node_sizes(resources)
    reference = (collector_cpu, collector_memory, heap) == (
        COLLECTOR_REFERENCE['cpu'], COLLECTOR_REFERENCE['memory'], ES_HEAP_REFERENCE)
    if reference:
        log('collector (1 CPU, 4 GiB) and Elasticsearch heap (4 GB) fit this cluster as generated')
        return None
    changed = []
    for path in sorted(Path(directory).glob('*.yaml')):
        doc = yaml.safe_load(path.read_text())
        if not doc or doc.get('kind') not in deployment_checks.KINDS:
            continue
        name = doc['metadata']['name']
        touched = False
        for container in doc['spec']['template']['spec']['containers']:
            if name.startswith('otelcol-'):
                size = {'cpu': f'{collector_cpu}m', 'memory': f'{collector_memory // MI}Mi'}
                container['resources'] = {'requests': dict(size), 'limits': dict(size)}
                _env(container, 'GOMEMLIMIT', f'{collector_memory * 8 // 10 // MI}MiB')
                touched = True
            elif name.startswith('elasticsearch-') and any(
                    e.get('name') == 'ES_JAVA_OPTS' for e in container.get('env', [])):
                _env(container, 'ES_JAVA_OPTS', f'-Xms{heap // MI}m -Xmx{heap // MI}m')
                touched = True
        if touched:
            path.write_text(yaml.safe_dump(doc, sort_keys=False))
            changed.append(name)
    note = (f'sized for the smallest node: collector {collector_cpu}m CPU / {collector_memory // MI} MiB, '
            f'Elasticsearch heap {heap // MI} MB ({", ".join(changed) or "nothing to change"})')
    log(note)
    return note


def _traced(group):
    return {s for s, _ in group if s.endswith('-service')}


def _conflicts(group, others):
    return any(frozenset((a, b)) in EDGES for a in _traced(group) for b in _traced(others))


def _pack(groups, capacity, scale, anti_affinity):
    """Spread groups over nodes, largest first, each onto the node with the most room left."""
    room = dict(capacity)
    placed = {n: [] for n in capacity}
    order = sorted(groups, key=lambda g: -sum(c for _, c in g))
    for group in order:
        scaled = [(s, max(MIN_CPU_M, int(c * scale) // 50 * 50)) for s, c in group]
        demand = sum(c for _, c in scaled)
        fits = [n for n in room if room[n] >= demand
                and not (anti_affinity and _conflicts(group, placed[n]))]
        if not fits:
            return None
        node = max(fits, key=lambda n: room[n])
        room[node] -= demand
        placed[node].extend(scaled)
    return [(n, svcs) for n, svcs in placed.items() if svcs]


def fit(placement, anti_affinity=False, capacity=None, log=print):
    """Return (placement, note). The layout is unchanged when it fits the cluster as written."""
    if capacity is None:
        capacity = cluster_capacity()
    if not capacity:
        return placement, 'cluster not reachable: layout used as written'
    if all(node in capacity and sum(c for _, c in svcs) <= capacity[node] for node, svcs in placement):
        return placement, 'layout fits this cluster as written'
    groups = [svcs for _, svcs in placement]
    total = sum(c for g in groups for _, c in g)
    largest = max(sum(c for _, c in g) for g in groups)
    usable = {n: int(c * HEADROOM) for n, c in capacity.items() if c > MIN_CPU_M}
    if not usable:
        raise ValueError('no schedulable node has CPU left for the benchmark')
    scale = min(1.0, sum(usable.values()) / total, max(usable.values()) / largest)
    for constrained in ((True, False) if anti_affinity else (False,)):
        s = scale
        while s * total >= MIN_CPU_M:
            for candidate in (groups, [[item] for g in groups for item in g]):
                result = _pack(candidate, usable, s, constrained)
                if result:
                    note = (f'fitted to {len(capacity)} schedulable nodes '
                            f'({min(capacity.values()) / 1000:.1f}-{max(capacity.values()) / 1000:.1f} free cores): '
                            f'CPU requests scaled by {s:.2f}')
                    if candidate is not groups:
                        note += ', groups split'
                    if anti_affinity and not constrained:
                        note += '; too few nodes to keep calling services apart, so anti-affinity was dropped'
                        log('WARNING: ' + note)
                    return result, note
            s *= 0.9
    raise ValueError(f'cannot fit {len(groups)} placement groups on {len(capacity)} nodes')


if __name__ == '__main__':
    if sys.argv[1:2] == ['manifests'] and len(sys.argv) == 3:
        fit_manifests(sys.argv[2])
    elif len(sys.argv) == 1:
        json.dump(node_resources(), sys.stdout, indent=2)
        print()
    else:
        sys.exit('usage: fit_placement.py [manifests <k8s-dir>]')
