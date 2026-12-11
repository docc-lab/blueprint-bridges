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
  --rates LIST    Comma-separated offered loads (default: 2000..8000 for nt, 1600..8000 traced,
                  in steps of 200; the sweep stops at saturation anyway)
  --arrivals fixed   Use wrk2's fixed per-connection schedule for warmup and measurement instead
                  of Poisson arrivals: the earlier fixed-interval sweep. With nt, the default
                  rates become that sweep's: 500,1000,1500,2000, then 2200..3200 by 200
  --skip-build    Reuse an earlier build of this variant (examples/dsb_sn/build_<kind>_repro)
  --build-collector  Also build the collector base image; needed once on a fresh cluster
  --resume        Continue an interrupted sweep in an existing results directory
  -h, --help      This help

Requirements (checked before anything runs): the reference cluster, ten CloudLab c220g5 nodes
named node-0..node-9 with node-0 as the Kubernetes control plane and this script running on it;
utils/setup_environment.sh completed with SSD storage; passwordless SSH and sudo to node-1..9;
nothing else running in namespace dsb-ssd-ramp.
EOF
exit "${1:-0}"
}

[ $# -ge 1 ] && { [ "$1" = -h ] || [ "$1" = --help ]; } && usage 0
[ $# -ge 2 ] || usage 1
KIND=$1; ROOT=$2; shift 2
RATES=""; SKIP_BUILD=0; RESUME=0; COLLECTOR=(); ARRIVALS=exp
while [ $# -gt 0 ]; do
  case "$1" in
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
BUILD=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['build'])" "$VARIANT_FILE")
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
python3 - <<'PY' || die "this is not the reference cluster (see above); the paper configuration needs it"
import json, subprocess, sys
nodes = {n['metadata']['name']: n for n in json.loads(subprocess.check_output(['kubectl', 'get', 'nodes', '-o', 'json']))['items']}
problems = []
for i in range(10):
    name = f'node-{i}'
    node = nodes.get(name)
    if node is None:
        problems.append(f'{name} missing'); continue
    if not any(c['type'] == 'Ready' and c['status'] == 'True' for c in node['status']['conditions']):
        problems.append(f'{name} not Ready')
    if i and int(node['status']['allocatable']['cpu']) < 40:
        problems.append(f"{name} has {node['status']['allocatable']['cpu']} CPUs, needs 40 (c220g5)")
for p in problems:
    print('  ' + p, file=sys.stderr)
sys.exit(1 if problems else 0)
PY
for i in $(seq 1 9); do
  ssh -o BatchMode=yes -o ConnectTimeout=10 "node-$i" sudo -n true 2>/dev/null \
    || die "no passwordless SSH + sudo to node-$i (the controller samples counters there)"
done
[ "$(python3 -c 'import sys; sys.path.insert(0,"utils"); import benchmark_storage as b; print(b.policy())')" = ssd ] \
  || die "storage mode is off; the paper configuration uses verified SSD storage"
command -v wrk >/dev/null || die "wrk not installed (utils/setup_environment.sh builds it)"
if [ "$RESUME" = 0 ] && [ -n "$(kubectl get pods -n "$NS" -o name 2>/dev/null)" ]; then
  die "namespace $NS has pods: another sweep is using it, and every point tears the namespace down. Wait for it to finish."
fi
if [ -e "$ROOT" ] && [ "$RESUME" = 0 ]; then
  die "$ROOT exists; choose a new results directory (or --resume an interrupted sweep there)"
fi
[ "$RESUME" = 1 ] && [ ! -d "$ROOT/state" ] && die "--resume: $ROOT has no earlier sweep"
if [ "$RESUME" = 1 ]; then
  saved=$(python3 -c "import json,sys; print(json.load(open(sys.argv[1])).get('arrivals','exp'))" "$ROOT/state/variant.json")
  [ "$saved" = "$ARRIVALS" ] || die "--resume: this sweep used --arrivals $saved; repeat its original command"
fi

if [ "$SKIP_BUILD" = 0 ] && [ "$RESUME" = 0 ]; then
  say "building $KIND with the paper settings (images go to the cluster registry; no deployment yet)"
  mkdir -p "$ROOT/logs"
  utils/build_deploy_dsb.sh -s "docker_${KIND}_es_bd" -n "${KIND}_repro" --extra repro --paper "${COLLECTOR[@]}" > "$ROOT/logs/build.log" 2>&1 \
    || die "build failed; see $ROOT/logs/build.log"
fi
[ -d "examples/dsb_sn/$BUILD/k8s" ] || die "no build at examples/dsb_sn/$BUILD (run without --skip-build)"

if [ "$RESUME" = 0 ]; then
  say "creating $ROOT"
  mkdir -p "$ROOT/state" "$ROOT/logs"
  for f in "$HERE/$CONTROLLER"/*; do
    case "$f" in */__pycache__|*/REPRODUCTION.txt|*/protocol.json|*/variant.json) ;; *) cp "$f" "$ROOT/state/";; esac
  done
  cp "$HERE/$CONTROLLER/protocol.json" "$ROOT/protocol.json"
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); d['arrivals']=sys.argv[2]; json.dump(d, open(sys.argv[3], 'w'), indent=2)" \
    "$VARIANT_FILE" "$ARRIVALS" "$ROOT/state/variant.json"
  python3 - "$ROOT" "$KIND" "$RATES" "$ARRIVALS" <<'PY'
import json, subprocess, sys, datetime
root, kind, rates, arrivals = sys.argv[1:]
json.dump({'reproduction_of': 'December 2026 Social Network load sweeps (arXiv)', 'kind': kind, 'arrivals': arrivals,
           'started': datetime.datetime.now(datetime.timezone.utc).isoformat(), 'rates': rates,
           'git_commit': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
           'git_dirty': bool(subprocess.check_output(['git', 'status', '--porcelain', '--untracked-files=no'], text=True).strip()),
           'wrk': subprocess.run(['wrk'], capture_output=True, text=True).stdout.splitlines()[:1]},
          open(f'{root}/reproduction.json', 'w'), indent=2)
PY
  say "preparing manifests (image digests, namespace $NS, NodePort 23231)"
  python3 "$ROOT/state/controller.py" prepare > "$ROOT/logs/prepare.log" 2>&1 || die "prepare failed; see $ROOT/logs/prepare.log"
fi

say "sweeping $KIND ($ARRIVALS arrivals) at $RATES (about 9 minutes per point; progress in $ROOT/status.json)"
EXTRA=(); [ "$RESUME" = 1 ] && EXTRA=(--resume)
# Seeding, settle and prefill use wrk2's fixed schedule, as in the campaign; warmup and measurement
# pass -D exp explicitly.
BLUEPRINT_WRK_DIST=fixed python3 "$ROOT/state/run.py" --prefix "$KIND" --rates "$RATES" "${EXTRA[@]}" \
  2>&1 | tee -a "$ROOT/logs/sweep.log"
status=${PIPESTATUS[0]}
[ "$status" = 0 ] || die "sweep failed: $(cat "$ROOT/status.json" 2>/dev/null)"
say "done: results in $ROOT/$KIND-results.json, stop reason in $ROOT/$KIND-stop.json"
echo "Analyse with: python3 $ROOT/state/analyze_ramp.py   (writes $ROOT/report/)"
