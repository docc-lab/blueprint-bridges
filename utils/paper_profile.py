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

Usage:
  paper_profile.py options <spec>              print the build options for a spec
  paper_profile.py apply <k8s-dir> <pinning> <spec>   apply the manifest settings
  paper_profile.py redis <variant>             turn snapshots off in the running caches
"""
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml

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


def apply(directory, pinning, spec):
    directory = Path(directory)
    excluded_prefixes = ('tracepressure-',) + (
        ('otelcol-', 'jaeger-', 'elasticsearch-') if kind(spec) == 'nt' else ())
    placement = yaml.safe_load(Path(pinning).read_text())
    backend = {'jaeger', 'elasticsearch'}
    trace_nodes = sorted(node for node, services in placement.items()
                         if any(next(iter(s)).split('-')[0] in backend for s in services))
    service_nodes = sorted(node for node in placement if node not in trace_nodes)
    excluded = directory.parent / 'k8s-excluded'
    for path in sorted(p for p in directory.glob('*.yaml') if p.name.startswith(excluded_prefixes)):
        # Not deployed in the campaign. Moved aside, not deleted, so the build stays inspectable.
        excluded.mkdir(exist_ok=True)
        shutil.move(str(path), excluded / path.name)
    for path in sorted(directory.glob('*.yaml')):
        doc = yaml.safe_load(path.read_text())
        if not doc or doc.get('kind') not in ('Deployment', 'DaemonSet'):
            continue
        name = doc['metadata']['name']
        pod = doc['spec']['template']['spec']
        if doc['kind'] == 'Deployment':
            doc['spec']['strategy'] = {'type': 'Recreate'}
        elif name.startswith('otelcol-'):
            pod.setdefault('affinity', {})['nodeAffinity'] = {
                'requiredDuringSchedulingIgnoredDuringExecution': {'nodeSelectorTerms': [{
                    'matchExpressions': [{'key': 'kubernetes.io/hostname', 'operator': 'In',
                                          'values': service_nodes}]}]}}
        tune_backend(doc, REALWORK_STORE)
        if '-service-' in name:
            for container in pod['containers']:
                _env(container, SERVICE_ENV)
        path.write_text(yaml.safe_dump(doc, sort_keys=False))
    print(f'paper settings applied: collectors on {", ".join(service_nodes)}; '
          f'trace store on {", ".join(trace_nodes)}; services {SERVICE_ENV}')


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
    elif len(argv) == 4 and argv[0] == 'apply':
        apply(argv[1], argv[2], argv[3])
    elif len(argv) == 2 and argv[0] == 'redis':
        configure_redis(argv[1])
    else:
        sys.exit(__doc__)


if __name__ == '__main__':
    try:
        main(sys.argv[1:])
    except (ValueError, RuntimeError, subprocess.SubprocessError) as error:
        sys.exit(f'ERROR: {error}')
