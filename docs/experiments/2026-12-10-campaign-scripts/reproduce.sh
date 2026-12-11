#!/bin/bash
# Reproduce one variant of the December 2026 (arXiv) Social Network load sweeps.
# Guide: docs/manual/reproducing.md
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../../.." && pwd)
NS=dsb-ssd-ramp
die() { echo "ERROR: $*" >&2; exit 1; }
say() { echo "=== $* ==="; }

usage() {
cat <<'EOF'
Usage: reproduce.sh <nt|v|pb|cgpb|sb> <results-dir> [options]

Builds the variant with the paper's settings (build_deploy_dsb.sh --paper), creates a results
directory with the campaign controller, and runs the load sweep: a fresh deployment per load
point, seeding, settle, prefill, 30 s warmup and 180 s measurement with Poisson arrivals, rising
in 200 req/s steps until a stop rule fires.

Options:
  --any-cluster   Run on a cluster other than the reference one: the same settings and protocol,
                  with placement and trace-store sizes fitted to this cluster (--paper --adapt),
                  any node names and count, and SSD storage optional. The results are not
                  comparable with the paper's numbers, only with each other.
  --install-tools Install perf and tcpdump on every node with apt (the sweep samples with them)
  --rates LIST    Comma-separated offered loads (default: 2000..8000 for nt, 1600..8000 traced,
                  in steps of 200; the sweep stops at saturation anyway)
  --arrivals fixed   Use wrk2's fixed per-connection schedule for warmup and measurement instead
                  of Poisson arrivals: the earlier fixed-interval sweep. With nt, the default
                  rates become that sweep's: 500,1000,1500,2000, then 2200..3200 by 200
  --skip-build    Reuse the images of an earlier build of this variant; the manifests are
                  still regenerated from the current checkout (a few minutes, no image builds)
  --build-collector  Also build the collector base image; needed once on a fresh cluster
  --resume        Continue an interrupted sweep in an existing results directory
  -h, --help      This help

Requirements (checked before anything runs): this script runs on the cluster's head node, with
utils/setup_environment.sh completed; passwordless SSH and sudo to every node; perf on every
worker and tcpdump on the head (--install-tools); nothing else running in namespace dsb-ssd-ramp.
Without --any-cluster also: the reference cluster, ten CloudLab c220g5 nodes named
node-0..node-9 with node-0 as the control plane, and SSD storage.
EOF
exit "${1:-0}"
}

[ $# -ge 1 ] && { [ "$1" = -h ] || [ "$1" = --help ]; } && usage 0
[ $# -ge 2 ] || usage 1
KIND=$1; ROOT=$2; shift 2
RATES=""; SKIP_BUILD=0; RESUME=0; COLLECTOR=(); ARRIVALS=exp; ANY=0; INSTALL=0
while [ $# -gt 0 ]; do
  case "$1" in
    --any-cluster) ANY=1; shift;;
    --install-tools) INSTALL=1; shift;;
    --rates) RATES=$2; shift 2;;
    --skip-build) SKIP_BUILD=1; shift;;
    --arrivals) ARRIVALS=$2; shift 2;;
    --build-collector) COLLECTOR=(--build-collector); shift;;
    --resume) RESUME=1; shift;;
    -h|--help) usage 0;;
    *) die "unknown option $1 (try --help)";;
  esac
done
VARIANT_FILE="$HERE/variants/$KIND.json"
[ -f "$VARIANT_FILE" ] || die "unknown variant '$KIND' (nt, v, pb, cgpb or sb)"
CONTROLLER=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['controller'])" "$VARIANT_FILE")
# A build adapted to another cluster gets its own name, so it never stands in for the paper's.
NAME="${KIND}_repro"; [ "$ANY" = 1 ] && NAME="${KIND}_adapt"
BUILD="build_$NAME"
case "$ARRIVALS" in exp|fixed) ;; *) die "--arrivals must be exp or fixed";; esac
if [ -z "$RATES" ] && [ "$ARRIVALS" = fixed ] && [ "$KIND" = nt ]; then
  RATES=500,1000,1500,2000,2200,2400,2600,2800,3000,3200
fi
if [ -z "$RATES" ]; then
  start=1600; [ "$KIND" = nt ] && start=2000
  RATES=$(python3 -c "import sys; print(','.join(map(str, range(int(sys.argv[1]), 8001, 200))))" "$start")
fi
ROOT=$(realpath -m "$ROOT")

say "checking the cluster"
cd "$REPO"
# shellcheck disable=SC1091
source .venv/bin/activate || die "no .venv: run utils/setup_environment.sh first"
kubectl get nodes >/dev/null 2>&1 || die "kubectl cannot reach the cluster"
REGISTRY=${BLUEPRINT_REGISTRY:-10.10.1.1:30000}
# The nodes, head first: on the reference cluster node-0..node-9; otherwise the Kubernetes node at
# the registry's address (or this machine) followed by every other Ready node.
CLUSTER_JSON=$(python3 - "$ANY" "$REGISTRY" <<'PY'
import json, re, socket, subprocess, sys
any_cluster, registry = sys.argv[1] == '1', sys.argv[2]
items = json.loads(subprocess.check_output(['kubectl', 'get', 'nodes', '-o', 'json']))['items']
ready = lambda n: any(c['type'] == 'Ready' and c['status'] == 'True' for c in n['status']['conditions'])
if not any_cluster:
    nodes = {n['metadata']['name']: n for n in items}
    problems = []
    for i in range(10):
        node = nodes.get(f'node-{i}')
        if node is None:
            problems.append(f'node-{i} missing'); continue
        if not ready(node):
            problems.append(f'node-{i} not Ready')
        if i and int(node['status']['allocatable']['cpu']) < 40:
            problems.append(f"node-{i} has {node['status']['allocatable']['cpu']} CPUs, needs 40 (c220g5)")
    if problems:
        print('\n'.join('  ' + p for p in problems), file=sys.stderr)
        print('  To run on this cluster anyway, with settings fitted to it: --any-cluster', file=sys.stderr)
        sys.exit(1)
    print(json.dumps({'nodes': [f'node-{i}' for i in range(10)]}))
    sys.exit()
head_ip = registry.rsplit(':', 1)[0]
def key(name):
    m = re.search(r'(\d+)$', name)
    return (0, int(m.group(1)), name) if m else (1, 0, name)
names = sorted((n['metadata']['name'] for n in items if ready(n)), key=key)
head = next((n['metadata']['name'] for n in items
             if any(a['address'] == head_ip for a in n['status'].get('addresses', []))), None)
if head is None:
    head = socket.gethostname()
workers = [n for n in names if n != head]
if not workers:
    sys.exit('  no Ready worker nodes')
print(json.dumps({'nodes': [head] + workers, 'head_ip': head_ip, 'registry': registry}))
PY
) || die "this is not the reference cluster (see above); the paper configuration needs it"
mapfile -t NODES < <(python3 -c "import json,sys; print('\n'.join(json.loads(sys.argv[1])['nodes']))" "$CLUSTER_JSON")
HEAD=${NODES[0]}
echo "   nodes: ${NODES[*]} (head $HEAD)"

for n in "${NODES[@]}"; do
  ssh -o BatchMode=yes -o ConnectTimeout=10 "$n" sudo -n true 2>/dev/null \
    || die "no passwordless SSH + sudo to $n (the controller samples counters on every node)"
done
if [ "$INSTALL" = 1 ]; then
  say "installing perf and tcpdump on every node"
  for n in "${NODES[@]}"; do
    ssh -o BatchMode=yes "$n" 'sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "linux-tools-$(uname -r)" tcpdump >/dev/null' \
      || die "installing perf/tcpdump on $n failed"
  done
fi
for n in "${NODES[@]:1}"; do
  ssh -o BatchMode=yes "$n" 'perf --version' >/dev/null 2>&1 \
    || die "perf is missing on $n (Redis counters are sampled with it). Install it on every node: rerun with --install-tools"
done
ssh -o BatchMode=yes "$HEAD" 'command -v tcpdump' >/dev/null 2>&1 \
  || die "tcpdump is missing on $HEAD (the load generator's traffic is captured). Rerun with --install-tools"
STORAGE=$(python3 -c 'import sys; sys.path.insert(0,"utils"); import benchmark_storage as b; print(b.policy())')
if [ "$STORAGE" != ssd ]; then
  [ "$ANY" = 1 ] || die "storage mode is off; the paper configuration uses verified SSD storage (--any-cluster allows it)"
  echo "   NOTE: storage off: databases are not on verified SSDs; latency can differ a lot from SSD runs"
fi
command -v wrk >/dev/null || die "wrk not installed (utils/setup_environment.sh builds it)"
if [ "$RESUME" = 0 ] && [ -n "$(kubectl get pods -n "$NS" -o name 2>/dev/null)" ]; then
  die "namespace $NS has pods: another sweep is using it, and every point tears the namespace down. Wait for it to finish."
fi
# Nothing else may hold CPU: placement treats every node's allocatable CPU (after system pods) as
# free, and other workloads would also compete with the measurement. An earlier one-shot deployment
# in `default` is the usual case.
OTHERS=$(python3 - "$NS" <<'PY'
import json, subprocess, sys
sys.path.insert(0, 'utils')
import deployment_checks
ns = sys.argv[1]
found = []
for pod in json.loads(subprocess.check_output(['kubectl', 'get', 'pods', '-A', '-o', 'json']))['items']:
    namespace, name = pod['metadata']['namespace'], pod['metadata']['name']
    if namespace in (ns, 'kube-system', 'registry') or namespace.endswith('-system'):
        continue
    if pod['status'].get('phase') in ('Succeeded', 'Failed'):
        continue
    cpu = deployment_checks.requests(pod['spec'])['cpu']
    if cpu > 0 or '-ctr-' in name:
        found.append(f'  {namespace}/{name}: {float(cpu):g} CPU requested')
print('\n'.join(found))
PY
) || die "could not list the cluster's pods"
if [ -n "$OTHERS" ]; then
  echo "$OTHERS" | head -15 >&2
  [ "$(echo "$OTHERS" | wc -l)" -gt 15 ] && echo "  ... and $(( $(echo "$OTHERS" | wc -l) - 15 )) more" >&2
  die "other workloads are running (above). The sweep needs the cluster to itself: placement assumes their CPU is free, and they would compete with the measurement. Remove them first; for an earlier one-shot deployment in default, list its resources with: kubectl -n default get deploy,ds,svc -o name | grep -- '-ctr\$'"
fi
if [ -e "$ROOT" ] && [ "$RESUME" = 0 ]; then
  die "$ROOT exists; choose a new results directory (or --resume an interrupted sweep there)"
fi
[ "$RESUME" = 1 ] && [ ! -d "$ROOT/state" ] && die "--resume: $ROOT has no earlier sweep"
if [ "$RESUME" = 1 ]; then
  saved=$(python3 -c "import json,sys; d=json.load(open(sys.argv[1])); print(d.get('arrivals','exp'), 'any' if d.get('cluster') else 'reference')" "$ROOT/state/variant.json")
  want="$ARRIVALS $([ "$ANY" = 1 ] && echo any || echo reference)"
  [ "$saved" = "$want" ] || die "--resume: this sweep ran with different options ($saved); repeat its original command"
fi

if [ "$RESUME" = 0 ]; then
  ADAPT=(); [ "$ANY" = 1 ] && ADAPT=(--adapt)
  REUSE=(); [ "$SKIP_BUILD" = 1 ] && REUSE=(--skip-build)
  say "building $KIND with the paper settings${ADAPT:+, fitted to this cluster}${REUSE:+, reusing its images} (no deployment yet)"
  mkdir -p "$ROOT/logs"
  utils/build_deploy_dsb.sh -s "docker_${KIND}_es_bd" -n "$NAME" --extra repro --paper "${ADAPT[@]}" "${REUSE[@]}" "${COLLECTOR[@]}" > "$ROOT/logs/build.log" 2>&1 \
    || die "build failed; see $ROOT/logs/build.log"
fi
[ -d "examples/dsb_sn/$BUILD/k8s" ] || die "no build at examples/dsb_sn/$BUILD"

if [ "$RESUME" = 0 ]; then
  say "creating $ROOT"
  mkdir -p "$ROOT/state" "$ROOT/logs"
  for f in "$HERE/$CONTROLLER"/*; do
    case "$f" in */__pycache__|*/REPRODUCTION.txt|*/protocol.json|*/variant.json) ;; *) cp "$f" "$ROOT/state/";; esac
  done
  cp "$HERE/$CONTROLLER/protocol.json" "$ROOT/protocol.json"
  # The variant, its build, the arrival schedule and, on another cluster, that cluster: its nodes,
  # head address, the interface the head's traffic is captured on, and where the build put the
  # collectors.
  CAPTURE=any; ssh -o BatchMode=yes "$HEAD" 'ip link show vxlan.calico' >/dev/null 2>&1 && CAPTURE=vxlan.calico
  python3 - "$VARIANT_FILE" "$ARRIVALS" "$ROOT/state/variant.json" "$ANY" "$CLUSTER_JSON" "examples/dsb_sn/$BUILD/k8s" "$BUILD" "$CAPTURE" <<'PY'
import json, sys, yaml
from pathlib import Path
source, arrivals, dest, any_cluster, cluster, k8s, build, capture = sys.argv[1:]
d = json.load(open(source))
d['arrivals'] = arrivals
d['build'] = build
if any_cluster == '1':
    c = json.loads(cluster)
    c['capture_interface'] = capture
    # Where the build put the collectors: the DaemonSet's node affinity (none for nt).
    collectors = []
    for path in sorted(Path(k8s).glob('otelcol-*.yaml')):
        doc = yaml.safe_load(path.read_text())
        if not doc or doc.get('kind') != 'DaemonSet':
            continue   # the collector's Service, ConfigMap, ...
        terms = doc['spec']['template']['spec']['affinity']['nodeAffinity'][
            'requiredDuringSchedulingIgnoredDuringExecution']['nodeSelectorTerms']
        collectors = terms[0]['matchExpressions'][0]['values']
    if not collectors and json.load(open(source))['kind'] != 'nt':
        sys.exit(f'no collector DaemonSet with node affinity in {k8s}: was it built with --paper --adapt?')
    c['collector_nodes'] = collectors
    d['cluster'] = c
json.dump(d, open(dest, 'w'), indent=2)
PY
  python3 - "$ROOT" "$KIND" "$RATES" "$ARRIVALS" "$ANY" <<'PY'
import json, subprocess, sys, datetime
root, kind, rates, arrivals, any_cluster = sys.argv[1:]
record = {'reproduction_of': 'December 2026 Social Network load sweeps (arXiv)', 'kind': kind, 'arrivals': arrivals,
          'cluster': 'other cluster, settings fitted to it (--any-cluster): not comparable with the paper'
                     if any_cluster == '1' else 'reference (ten CloudLab c220g5 nodes)',
          'started': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'rates': rates,
          'git_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
          'git_dirty': bool(subprocess.check_output(['git', 'status', '--porcelain', '--untracked-files=no'], text=True).strip()),
          'wrk': subprocess.run(['wrk'], capture_output=True, text=True).stdout.splitlines()[:1],
          'nodes': {n['metadata']['name']: {k: n['status']['allocatable'].get(k) for k in ('cpu', 'memory')}
                    for n in json.loads(subprocess.check_output(['kubectl', 'get', 'nodes', '-o', 'json']))['items']}}
json.dump(record, open(f'{root}/reproduction.json', 'w'), indent=2)
PY
  say "preparing manifests (image digests, namespace $NS, NodePort 23231)"
  python3 "$ROOT/state/controller.py" prepare > "$ROOT/logs/prepare.log" 2>&1 || die "prepare failed; see $ROOT/logs/prepare.log"
fi

say "sweeping $KIND ($ARRIVALS arrivals) at $RATES (about 9 minutes per point; progress in $ROOT/status.json)"
EXTRA=(); [ "$RESUME" = 1 ] && EXTRA=(--resume)
# Seeding, settle and prefill use wrk2's fixed schedule, as in the campaign; warmup and measurement
# pass their arrival schedule explicitly.
set +e
BLUEPRINT_WRK_DIST=fixed python3 "$ROOT/state/run.py" --prefix "$KIND" --rates "$RATES" "${EXTRA[@]}" \
  2>&1 | tee -a "$ROOT/logs/sweep.log"
status=${PIPESTATUS[0]}
set -e
[ "$status" = 0 ] || die "sweep failed: $(cat "$ROOT/status.json" 2>/dev/null)"
say "done: results in $ROOT/$KIND-results.json, stop reason in $ROOT/$KIND-stop.json"
echo "Analyse with: python3 $ROOT/state/analyze_ramp.py   (writes $ROOT/report/)"
