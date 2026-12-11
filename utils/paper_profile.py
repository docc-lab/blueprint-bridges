#!/usr/bin/env python3
"""The Social Network settings of the December 2026 (arXiv) overhead campaign.

`build_deploy_dsb.sh --paper` builds and deploys exactly what the campaign controllers in
docs/experiments/2026-12-10-campaign-scripts deploy for each load point:

* build: the upstream-matching spec (docker_<kind>_es_bd), passthrough collector, anti-affinity
  placement with the frontend as a Deployment, natural GC in the generated code, and for the
  bridges a checkpoint distance drawn from 2-6, inverse-depth reverse routing and reverse trusses
  with leaf rejection (BUILD_OPTIONS);
* manifests (`apply`): the services' Go runtime pinned (SERVICE_ENV), Jaeger and Elasticsearch
  tuned as the real-work trace store, no collector on the node that holds Jaeger and
  Elasticsearch, Recreate updates, and no tracepressure service. Without tracing (nt) the
  collector, Jaeger and Elasticsearch are not deployed at all, as in the campaign;
* after rollout (`configure_redis`): RDB snapshots off on the three state caches.

The placement and sizes are those of the reference cluster (ten CloudLab c220g5 nodes) and are not
fitted to other clusters: where they do not fit, the preflight refuses, because the result would
not be the paper's configuration. The measurement protocol (a fresh deployment per load point,
seeding, settle, prefill, warmup, measurement) is the controllers' and is not part of a deploy.

`--adapt` (build_deploy_dsb.sh --paper --adapt) keeps every setting but fits the placement and the
collector, Jaeger and Elasticsearch sizes to the cluster: Jaeger and Elasticsearch keep the CPU the
fitted placement gives them and the heap fit_placement sized, instead of the reference 24 + 8 CPUs
and 4 GB.

Usage:
  paper_profile.py options <spec>              print the build options for a spec
  paper_profile.py apply <k8s-dir> <pinning> <spec> [--adapt]   apply the manifest settings
  paper_profile.py redis <variant>             turn snapshots off in the running caches
"""
import math
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

import deployment_checks
from prepare_dsb_sn_nw import REALWORK_STORE, tune_backend

KINDS = ('nt', 'v', 'pb', 'cgpb', 'sb')
BRIDGES = ('pb', 'cgpb', 'sb')
COMMON_OPTIONS = ['--gc', 'natural', '--collector', 'passthrough', '--anti-affinity', '--wrk2api-deploy']
BRIDGE_OPTIONS = ['--cpd-min', '2', '--cpd-max', '6', '--reverse-policy', 'inverse_depth',
                  '--reverse-truss', '--rt-leaf-reject', '1']
SERVICE_ENV = {'GOGC': 'off', 'GOMEMLIMIT': '1GiB', 'GODEBUG': 'gctrace=1', 'GOMAXPROCS': '8',
               'GC_INTERVAL_SEC': '0'}
STATE_REDIS = ('hometimeline-cache', 'usertimeline-cache', 'social-cache')


def kind(spec):
    m = re.fullmatch(r'docker_([a-z]+)_es_bd', spec)
    if not m or m.group(1) not in KINDS:
        raise ValueError(f'--paper needs one of docker_{{{",".join(KINDS)}}}_es_bd, not {spec}')
    return m.group(1)


def build_options(spec):
    return COMMON_OPTIONS + (BRIDGE_OPTIONS if kind(spec) in BRIDGES else [])


def _env(container, values):
    env = {e['name']: e for e in container.get('env', [])}
    env.update({k: {'name': k, 'value': v} for k, v in values.items()})
    container['env'] = list(env.values())


def _fitted_store(doc, tuning):
    """tune_backend, keeping the fitted CPU and Elasticsearch heap already in the manifest."""
    before = [(c.get('resources'), next((e['value'] for e in c.get('env', []) if e.get('name') == 'ES_JAVA_OPTS'), None))
              for c in doc['spec']['template']['spec']['containers']]
    if not tune_backend(doc, tuning):
        return
    for container, (resources, heap) in zip(doc['spec']['template']['spec']['containers'], before):
        if resources and resources.get('requests', {}).get('cpu'):
            container['resources'] = resources
            cpus = max(1, math.ceil(deployment_checks.quantity(resources['requests']['cpu'])))
            _env(container, {'GOMAXPROCS': str(cpus)})
        if heap:
            _env(container, {'ES_JAVA_OPTS': heap})


ES_STARTUP_SECONDS_ADAPTED = 1200


def _slow_store_startup(docs):
    """Adapted clusters: Jaeger waits for Elasticsearch, and Elasticsearch may take longer to start.

    Jaeger exits when Elasticsearch does not answer yet. On the reference cluster Elasticsearch is up
    in about 26 s and Jaeger restarts twice; with less CPU or an HDD it can take minutes, and
    Kubernetes' growing restart delay (up to 5 minutes) can then hold Jaeger back past the deploy
    timeout. An init container that polls Elasticsearch with its own image (which has curl)
    removes the race; the startup probe allows Elasticsearch 20 minutes instead of 5."""
    es = next((d for d in docs.values() if d['metadata']['name'].startswith('elasticsearch-')), None)
    jaeger = next((d for d in docs.values() if d['metadata']['name'].startswith('jaeger-')), None)
    if es is None or jaeger is None:
        return
    es_container = es['spec']['template']['spec']['containers'][0]
    es_container['startupProbe'] = {'tcpSocket': {'port': 9200}, 'periodSeconds': 2,
                                    'failureThreshold': ES_STARTUP_SECONDS_ADAPTED // 2}
    url = next(e['value'] for c in jaeger['spec']['template']['spec']['containers']
               for e in c.get('env', []) if e.get('name') == 'ES_SERVER_URLS').split(',')[0]
    jaeger['spec']['template']['spec']['initContainers'] = [{
        'name': 'wait-for-elasticsearch', 'image': es_container['image'],
        'command': ['sh', '-c', f'until curl -sf -o /dev/null {url}; do sleep 2; done']}]


def apply(directory, pinning, spec, adapt=False):
    directory = Path(directory)
    excluded_prefixes = ('tracepressure-',) + (
        ('otelcol-', 'jaeger-', 'elasticsearch-') if kind(spec) == 'nt' else ())
    placement = yaml.safe_load(Path(pinning).read_text())
    backend = {'jaeger', 'elasticsearch'}
    trace_nodes = sorted(node for node, services in placement.items()
                         if any(next(iter(s)).split('-')[0] in backend for s in services))
    # Collectors on every node that runs an application service: the collector Service is
    # node-local (internalTrafficPolicy: Local), so a service's spans go to its own node's
    # collector. On the reference cluster that is every node but the trace store's (node-9).
    service_nodes = sorted(node for node, services in placement.items()
                           if any(next(iter(s)).split('-')[0] not in backend for s in services))
    excluded = directory.parent / 'k8s-excluded'
    for path in sorted(p for p in directory.glob('*.yaml') if p.name.startswith(excluded_prefixes)):
        # Not deployed in the campaign. Moved aside, not deleted, so the build stays inspectable.
        excluded.mkdir(exist_ok=True)
        shutil.move(str(path), excluded / path.name)
    docs = {}
    for path in sorted(directory.glob('*.yaml')):
        doc = yaml.safe_load(path.read_text())
        if not doc or doc.get('kind') not in ('Deployment', 'DaemonSet'):
            continue
        docs[path] = doc
    for path, doc in docs.items():
        name = doc['metadata']['name']
        pod = doc['spec']['template']['spec']
        if doc['kind'] == 'Deployment':
            doc['spec']['strategy'] = {'type': 'Recreate'}
        elif name.startswith('otelcol-'):
            pod.setdefault('affinity', {})['nodeAffinity'] = {
                'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [{
                    'matchExpressions': [{'key': 'kubernetes.io/hostname', 'operator': 'In',
                                          'values': service_nodes}]}]}}
        if adapt:
            _fitted_store(doc, REALWORK_STORE)
        else:
            tune_backend(doc, REALWORK_STORE)
        if '-service-' in name:
            for container in pod['containers']:
                _env(container, SERVICE_ENV)
                limit = container.get('resources', {}).get('limits', {}).get('cpu')
                if adapt and limit:
                    # GOMAXPROCS follows the fitted CPU limit (8 on the reference cluster), so a
                    # smaller limit does not turn into CFS throttling.
                    _env(container, {'GOMAXPROCS': str(max(1, math.ceil(deployment_checks.quantity(limit))))})
    if adapt:
        _slow_store_startup(docs)
    for path, doc in docs.items():
        path.write_text(yaml.safe_dump(doc, sort_keys=False))
    services = dict(SERVICE_ENV, GOMAXPROCS='from each CPU limit') if adapt else SERVICE_ENV
    print(f'paper settings applied{" (adapted to this cluster)" if adapt else ""}: collectors on {", ".join(service_nodes)}; '
          f'trace store on {", ".join(trace_nodes)}; services {services}')


def configure_redis(variant, namespace='default'):
    for base in STATE_REDIS:
        target = f'deployment/{base}-{variant}-ctr'
        out = subprocess.run(['kubectl', '-n', namespace, 'exec', target, '--', 'redis-cli', 'CONFIG', 'SET', 'save', ''],
                             capture_output=True, text=True, check=True, timeout=60).stdout.strip()
        if out != 'OK':
            raise RuntimeError(f'{base}: CONFIG SET save returned {out!r}')
        got = subprocess.run(['kubectl', '-n', namespace, 'exec', target, '--', 'redis-cli', 'CONFIG', 'GET', 'save'],
                             capture_output=True, text=True, check=True, timeout=60).stdout.split('\n')
        if len(got) < 2 or got[1].strip():
            raise RuntimeError(f'{base}: snapshots still configured: {got}')
    print('Redis snapshots off: ' + ', '.join(STATE_REDIS))


def main(argv):
    if len(argv) == 2 and argv[0] == 'options':
        print(' '.join(build_options(argv[1])))
    elif len(argv) in (4, 5) and argv[0] == 'apply' and argv[4:] in ([], ['--adapt']):
        apply(argv[1], argv[2], argv[3], adapt=argv[4:] == ['--adapt'])
    elif len(argv) == 2 and argv[0] == 'redis':
        configure_redis(argv[1])
    else:
        sys.exit(__doc__)


if __name__ == '__main__':
    try:
        main(sys.argv[1:])
    except (ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f'ERROR: {error}')
