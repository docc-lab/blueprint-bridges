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
"""
import json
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


def cluster_capacity(nodes=None, pods=None):
    """{node name: CPU millicores available to the benchmark}, in node-name order, or None."""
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
        used[node] = used.get(node, 0) + deployment_checks.requests(pod['spec'])['cpu'] * 1000
    capacity = {}
    for node in nodes:
        if node.get('spec', {}).get('unschedulable'):
            continue
        if not any(c['type'] == 'Ready' and c['status'] == 'True' for c in node['status'].get('conditions', [])):
            continue
        if any(t.get('effect') in ('NoSchedule', 'NoExecute') for t in node['spec'].get('taints') or []):
            continue
        name = node['metadata']['labels'].get('kubernetes.io/hostname', node['metadata']['name'])
        cpu = deployment_checks.quantity(node['status']['allocatable'].get('cpu', 0)) * 1000
        capacity[name] = int(cpu - used.get(node['metadata']['name'], 0) - COLLECTOR_CPU_M)

    def key(n):
        m = re.search(r'(\d+)$', n)
        return (0, int(m.group(1)), n) if m else (1, 0, n)
    return dict(sorted(capacity.items(), key=lambda kv: key(kv[0])))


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
    capacity = cluster_capacity()
    json.dump(capacity, sys.stdout, indent=2)
    print()
