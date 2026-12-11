#!/bin/bash
# Turnkey compile (+optional deploy +seed) for a DSB-SN variant.
#
#   build_deploy_dsb.sh -s <wiring_spec> -n <build_name> [options]
#
# Reconstructs the full pipeline: (collector image) -> Blueprint wiring into a
# custom build_<name>/ -> goimports (strip dead-import codegen) -> configure the
# otelcol priority processor and checkpoint distance -> env-into-compose ->
# d2k8s (otelcol DaemonSet+Local, wrk2api DaemonSet WITHOUT Local) -> inject
# Jaeger/otelcol perf env -> node-pin -> (apply) -> (seed). The goimports,
# perf-env, and pinning steps re-apply fixes that wiring/d2k8s/kompose do NOT
# produce. Collector options override the shared configuration. --apply first EVICTS
# whatever DSB-SN variant is currently live (auto-detected from running pods), so
# only one variant ever occupies the shared-pressure cluster.
#
# Controller knobs (priorityprocessor): --soft/--hard/--cp-safety (defaults
# 50/70/1 = rev2-proven); force_gc + gc intervals are script vars near the top.
# --no-pin-requests: node-pin places services on nodes but sets NO CPU requests
#   (just nodeSelector co-location) — avoids over-reserving cores. Applies to both
#   the generated pinning file and the apply step (existing files' requests ignored).
# --collector <mode>: otelcol pipeline mode. Currently only `passthrough` = strip
#   the priority processor AND memory_limiter, leaving receivers -> batch -> exporters.
#   USE FOR OVERHEAD EXPERIMENTS so the collector adds no shedding/limiting of its own
#   (otherwise bridge=priority vs vanilla=memory_limiter confounds the comparison, and
#   priority-refused batches + SDK retry can cause a backpressure runaway). Default
#   (unset) keeps the wiring's processor (priority for bridges) for shedding studies.
#
# Examples:
#   build_deploy_dsb.sh -s docker_pb_es -n pb_esrev2 --cpd 2 --gc natural --apply --seed
#   build_deploy_dsb.sh -s docker_pb_es -n pb_sweep  --cpd 6 --soft 50 --hard 70 --cp-safety 1 --apply
#   build_deploy_dsb.sh -s docker_v_es  -n v_esrev0  --build-collector --apply
set -uo pipefail

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
DSB=$REPO/examples/dsb_sn
UTILS=$REPO/utils
# Locations, overridable from the environment (see --help). The wiring specs read the same variables.
export BLUEPRINT_REGISTRY=${BLUEPRINT_REGISTRY:-10.10.1.1:30000}
export BLUEPRINT_COLLECTOR_SRC=${BLUEPRINT_COLLECTOR_SRC:-$(dirname "$REPO")/opentelemetry-collector-contrib}
export IMAGE_TAG=${IMAGE_TAG:-v$(date -u +%Y%m%d-%H%M%S)}
REGISTRY=$BLUEPRINT_REGISTRY
COLLECTOR_SRC=$BLUEPRINT_COLLECTOR_SRC
SEED_HOST=${SEED_HOST:-${REGISTRY%%:*}}   # any node address reaches a NodePort; default: the registry host
SEED_DIR=$DSB/scripts                     # the seeder reads datasets/ relative to its working directory
SEED_PY=$DSB/scripts/init_social_graph.py

NODEPIN=""; WAIT_TIMEOUT=600
# Storage default: env, else the choice saved by 'setup_environment.sh --storage', else ssd.
STORAGE=${BLUEPRINT_BENCHMARK_STORAGE:-$(cat "$REPO/.blueprint-storage" 2>/dev/null || true)}
STORAGE=${STORAGE:-ssd}
SPEC=""; NAME=""; CPD=""; GC=""; EXTRA=""; COLLECTOR=""
CPD_MIN=""; CPD_MAX=""
REVERSE_POLICY=""; REVERSE_PROBABILITY=""
REVERSE_TRUSS=off; RT_LEAF_REJECT=0
BUILD_COLLECTOR=0; DO_APPLY=0; DO_SEED=0; DO_NOSEED=0; SKIP_BUILD=0; NOPIN_REQ=0; WRK_DAEMON=1; ANTI=0; ONEPER=0
# Priority processor defaults match the shared collector configuration.
# Step [2] applies the requested controller options to each generated build.
SOFT_PCT=50; HARD_PCT=70; CP_SAFETY=1; FORCE_GC=true; GC_SOFT=1s; GC_ULTRA=0s

die(){ echo "ERROR: $*" >&2; exit 1; }
usage(){
cat <<'EOHELP'
build_deploy_dsb.sh — turnkey compile (+optional deploy +seed) of a DSB-SN bridge variant

USAGE
  build_deploy_dsb.sh -s <wiring_spec> -n <build_name> [options]

REQUIRED
  -s <spec>            Wiring spec: docker_<kind>_es (Social Network), docker_<kind>_es_bd
                       (Social Network matching upstream DeathStarBench) or docker_<kind>_es_nw
                       (zero-work Social Network), where <kind> is one of
                         pb    path bridge (P-Bridge)
                         cgpb  call-graph bridge (CG-Bridge)
                         sb    structural bridge (S-Bridge)
                         v     vanilla tracing, the baseline
                         nt    no tracing
                         rc    random checkpoints, a control (docker_rc_es only)
                       The kind becomes OT_BRIDGE for code generation and BRIDGE_KIND in every
                       container. `go run examples/dsb_sn/wiring/main.go -h` lists every spec.
  -n <name>            Build dir name -> examples/dsb_sn/build_<name>/

BUILD OPTIONS
  --paper              The December 2026 (arXiv) campaign's settings, exactly: spec
                       docker_<nt|v|pb|cgpb|sb>_es_bd; passthrough collector; anti-
                       affinity placement as written (not fitted); natural GC
                       build; for bridges cpd 2-6, inverse_depth, reverse trusses,
                       leaf rejection 1; services GOGC=off GOMEMLIMIT=1GiB
                       GOMAXPROCS=8; real-work Jaeger/ES tuning; no collector on
                       the trace-store node; Redis snapshots off. Refuses options
                       it sets. See utils/paper_profile.py.
  --adapt              With --paper: the same settings, but placement and the
                       collector, Jaeger and Elasticsearch sizes fitted to this
                       cluster, and storage off allowed. For other clusters; the
                       results are not comparable with the paper's.
  --cpd <N>            Checkpoint distance, baked into the otelcol image config.
  --cpd-min <N>        Random distance minimum (inclusive; PB/CGPB/SB).
  --cpd-max <N>        Random distance maximum (inclusive; requires --cpd-min).
                       Use both instead of --cpd; 1 <= min <= max <= 256.
  --reverse-policy <P> Reverse routing: ttl (default), probability,
                       inverse_depth, or depth_linear (PB/CGPB/SB).
  --reverse-probability <p>
                       Per-truss probability in [0,1]; requires probability policy.
                       These configure routing in the collector; --reverse-truss
                       turns upward trusses on in the services.
  --reverse-truss      Enable upward trusses (PB/CGPB/SB): stamps REVERSE_TRUSS=on,
                       RT_ROOT=off and RT_SAMPLE=10000 on every application
                       service. Without it, any RT setting is removed (off).
  --rt-leaf-reject <p> Probability in [0,1] of rejecting an unscheduled leaf
                       checkpoint (RT_LEAF_REJECT, default 0); needs --reverse-truss.
  --gc natural|forced  App-pod GC: natural = GOGC=100 + interval off;
                       forced = GOGC=off + forced GC 10x/s (deterministic cadence).
  --extra <str>        Append to the kompose suffix (e.g. --extra rev2 => v-esrev2).
                       Distinct suffix = distinct image names in the registry.
  --build-collector    Rebuild + push the otelcontribcol base image first.
  --skip-build         Skip image builds and reuse images already in the registry. Set
                       IMAGE_TAG to their tag (see the image: lines of an earlier build's
                       manifests); otherwise the manifests name a new tag that does not exist.

COLLECTOR PIPELINE
  --collector passthrough
                       Strip priority processor AND memory_limiter ->
                       receivers -> batch -> exporters. USE FOR OVERHEAD RUNS
                       (identical, non-interfering collectors for all variants).
                       Unset = wiring default (priority processor; for shedding studies).
  --soft <pct>         Priority controller soft threshold %        (default 50)
  --hard <pct>         Priority controller hard (force-GC) %       (default 70)
  --cp-safety <f>      CP-vs-LP shedding dial (higher=protect CP)  (default 1)

PLACEMENT (stage [6]; written to examples/dsb_sn/node-pinning-<name>.yaml)
  Generated placements are FITTED TO THE CLUSTER automatically: used as written
  where they fit (the reference 40-core CloudLab nodes), otherwise CPU requests
  are scaled by one factor and spread over the real nodes. An unedited generated
  file is refreshed on every build; a hand-edited file is kept.
  (default)            Canonical rev2 hot-triple: composepost+hometimeline(+cache)
                       co-located on the hot node (asymmetric-pressure design).
  --anti-affinity      No two traced services with a call edge share a node
                       Un-masks per-hop bridge overhead.
  --one-per-node       Every named service on its OWN node. Nodes AUTO-DETECTED
                       from `kubectl get nodes` (tainted control-plane excluded).
                       With fewer than 14 nodes, services are spread as evenly as
                       possible, calling services apart. Caches/DBs ride with their
                       service; near-idle userid+tracepressure share the CP node.
  --node-pinning FILE   Use a custom placement file (node hostnames and service names).
  --wait-timeout SEC    Total rollout readiness deadline (default: 600 seconds).
  --no-pin-requests    Placement-only: nodeSelector but NO CPU requests/limits
                       (don't over-reserve cores). Applies to generated AND
                       pre-existing pinning files.
  --wrk2api-deploy     wrk2api as a single pinnable Deployment instead of the
                       per-node DaemonSet. Implied by --anti-affinity /
                       --one-per-node.

DEPLOY
  --storage ssd|off    Verified SSD data for MongoDB, Redis and Elasticsearch (default ssd).
                       off explicitly retains image/default external storage. Requires worker
                       SSH + passwordless sudo for SSD preflight; no disk formatting.
  --apply              Evict whatever DSB-SN variant is live (auto-detected from
                       otelcol-<v>-ctr pods) and leftover Blueprint deployments in other
                       namespaces (definitions saved to the build dir's removed/; a sweep
                       that may be running stops the deploy instead), apply this build,
                       wait for rollout readiness.
  --seed               After apply: expose wrk2api as a NodePort and seed the social graph
                       (needs the Python venv, which provides aiohttp).
  --noseed             After apply: expose wrk2api as a NodePort only (zero-work variants have
                       no databases to seed).

MISC
  -h, --help           This help.

ENVIRONMENT
  BLUEPRINT_REGISTRY       registry images are pushed to and pulled from (default 10.10.1.1:30000)
  BLUEPRINT_COLLECTOR_SRC  collector checkout with the configuration files and build-and-push.sh
                           (default: opentelemetry-collector-contrib next to this repository)
  SEED_HOST                node address used to reach the wrk2api NodePort (default: the registry host)
  IMAGE_TAG                tag of the application images (default: a new timestamp, v<date>-<time>)
  BLUEPRINT_REDIS_NUMA_NODE Redis startup NUMA CPU placement: auto (default), off,
                           or a NUMA node number. Applies before initialization/seeding.
  BLUEPRINT_BENCHMARK_STORAGE  ssd or off; overridden by --storage. Unset: the choice saved by
                               'setup_environment.sh --storage off|ssd', else ssd.
  BLUEPRINT_SSD_MIN_FREE_GIB   Minimum free space at preflight/startup (default 10).

EXAMPLES
  # overhead-experiment fourway builds (passthrough, anti-affinity, no requests):
  build_deploy_dsb.sh -s docker_v_es  -n v_esrev2  --extra rev2 --cpd 2 --gc natural \
      --collector passthrough --anti-affinity --wrk2api-deploy --no-pin-requests --apply --seed
  # same at cpd=6 under a DISTINCT suffix (separate images, cpd baked in):
  build_deploy_dsb.sh -s docker_pb_es -n pb_esrev2c6 --extra rev2c6 --cpd 6 --gc natural \
      --collector passthrough --anti-affinity --wrk2api-deploy --no-pin-requests
  # one-per-node isolation on a >=15-node cluster:
  build_deploy_dsb.sh -s docker_sb_es -n sb_es15 --extra 15 --cpd 2 --gc natural \
      --collector passthrough --one-per-node --wrk2api-deploy --no-pin-requests --apply --seed
  # shedding study (priority processor active, custom thresholds), hot-triple placement:
  build_deploy_dsb.sh -s docker_cgpb_es -n cgpb_shed --cpd 6 --gc forced \
      --soft 50 --hard 70 --cp-safety 1 --apply
  # regenerate manifests only, reuse existing images (fast; no docker builds):
  build_deploy_dsb.sh -s docker_v_es -n v_esrev2 --extra rev2 --skip-build \
      --collector passthrough --anti-affinity --wrk2api-deploy --no-pin-requests
  # rebuild the collector base image too (after editing a processor in contrib):
  build_deploy_dsb.sh -s docker_pb_es -n pb_esrev2 --extra rev2 --cpd 2 --build-collector --apply
EOHELP
exit "${1:-1}"
}

# Help must work before ANY environment checks (docker guard below re-execs).
for a in "$@"; do case "$a" in -h|--help) usage 0;; esac; done

# Docker access guard: d2k8s + image builds need the docker socket (root:docker).
# On CloudLab a session can predate `usermod -aG docker` (group not active yet),
# so plain `docker` is denied. If the user IS a docker group member, re-exec the
# whole script under `sg docker` (activates the group without re-login). Idempotent:
# after re-exec `docker info` succeeds, so it runs once.
if ! docker info >/dev/null 2>&1; then
  ME=$(id -un)
  if getent group docker | grep -qw "$ME"; then
    echo "=== [docker] not active in this shell -> re-exec under 'sg docker' ==="
    exec sg docker -c "$(printf '%q ' "$0" "$@")"
  else
    die "docker not accessible and '$ME' is not in the 'docker' group. Fix: sudo usermod -aG docker $ME (then re-login), or run utils/setup_environment.sh"
  fi
fi

# --paper: the December 2026 (arXiv) campaign's settings (utils/paper_profile.py). Its build options are
# appended here, so they come from one place; options it sets may not also be given by hand.
PAPER=0; ADAPT=0
for a in "$@"; do [ "$a" = --paper ] && PAPER=1; [ "$a" = --adapt ] && ADAPT=1; done
[ "$ADAPT" = 1 ] && [ "$PAPER" = 0 ] && die "--adapt adapts --paper to this cluster; give --paper too"

if [ "$PAPER" = 1 ]; then
  ARGS=(); PSPEC=""; prev=""
  for a in "$@"; do
    [ "$prev" = -s ] && PSPEC=$a
    case "$a" in
      --paper|--adapt) ;;
      --gc|--collector|--anti-affinity|--one-per-node|--wrk2api-deploy|--node-pinning|--no-pin-requests|--cpd|--cpd-min|--cpd-max|--reverse-policy|--reverse-probability|--reverse-truss|--rt-leaf-reject|--soft|--hard|--cp-safety)
        die "--paper sets the placement, collector, GC and tracing options itself; drop $a" ;;
      *) ARGS+=("$a") ;;
    esac
    prev=$a
  done
  POPTS=$(python3 "$UTILS/paper_profile.py" options "$PSPEC") || die "--paper: unsupported spec"
  # shellcheck disable=SC2206
  set -- "${ARGS[@]}" $POPTS
  echo "=== --paper: December 2026 campaign settings: $POPTS (+ pinned Go runtime, trace-store tuning, Redis snapshots off) ==="
  [ "$ADAPT" = 1 ] && echo "=== --adapt: placement and sizes fitted to this cluster (not the paper's exact configuration) ==="
fi
while [ $# -gt 0 ]; do
  case "$1" in
    -s) SPEC=$2; shift 2;;
    -n) NAME=$2; shift 2;;
    --cpd) CPD=$2; shift 2;;
    --cpd-min) CPD_MIN=$2; shift 2;;
    --cpd-max) CPD_MAX=$2; shift 2;;
    --reverse-policy) REVERSE_POLICY=$2; shift 2;;
    --reverse-probability) REVERSE_PROBABILITY=$2; shift 2;;
    --reverse-truss) REVERSE_TRUSS=on; shift;;
    --rt-leaf-reject) RT_LEAF_REJECT=$2; shift 2;;
    --gc) GC=$2; shift 2;;
    --extra) EXTRA=$2; shift 2;;
    --collector) COLLECTOR=$2; shift 2;;
    --build-collector) BUILD_COLLECTOR=1; shift;;
    --soft) SOFT_PCT=$2; shift 2;;
    --hard) HARD_PCT=$2; shift 2;;
    --cp-safety) CP_SAFETY=$2; shift 2;;
    --node-pinning) NODEPIN=$2; shift 2;;
    --wait-timeout) WAIT_TIMEOUT=$2; shift 2;;
    --no-pin-requests) NOPIN_REQ=1; shift;;
    --wrk2api-deploy) WRK_DAEMON=0; shift;;       # wrk2api as a Deployment (pinnable), NOT a per-node DaemonSet
    --anti-affinity) ANTI=1; shift;;              # placement: no co-located traced call edges (implies pin wrk2api)
    --one-per-node) ONEPER=1; shift;;             # placement: every named service on its own auto-detected node
    --skip-build) SKIP_BUILD=1; shift;;
    --storage) STORAGE=$2; shift 2;;
    --apply) DO_APPLY=1; shift;;
    --seed) DO_SEED=1; shift;;
    --noseed) DO_NOSEED=1; shift;;
    -h|--help) usage 0;;
    *) die "unknown arg: $1 (try -h)";;
  esac
done
[ -n "$SPEC" ] && [ -n "$NAME" ] || usage
[[ "$NAME" =~ ^[A-Za-z0-9_-]+$ ]] || die "build name may contain only letters, digits, underscores and hyphens"
[[ "$WAIT_TIMEOUT" =~ ^[1-9][0-9]*$ ]] || die "--wait-timeout must be positive seconds"
[[ "$STORAGE" = ssd || "$STORAGE" = off ]] || die "--storage must be ssd or off"
[ "$PAPER" = 1 ] && [ "$ADAPT" = 0 ] && [ "$STORAGE" != ssd ] && die "--paper uses verified SSD storage; it cannot be combined with storage off (--paper --adapt can)"
[ "$STORAGE" = off ] && echo "NOTE: storage off: databases use the images' default (possibly spinning) disks; latency is not comparable with SSD runs."
[ "$ANTI" = 1 ] && [ "$ONEPER" = 1 ] && die "--anti-affinity and --one-per-node are mutually exclusive"
python3 -c 'import sys; p=float(sys.argv[1]); assert 0 <= p <= 1' "$RT_LEAF_REJECT" 2>/dev/null || die "--rt-leaf-reject must be a number in [0,1]"
if [ "$REVERSE_TRUSS" = on ]; then
  [[ "$SPEC" =~ ^docker_(pb|cgpb|sb)_ ]] || die "--reverse-truss needs a bridge spec (docker_pb_*, docker_cgpb_* or docker_sb_*)"
elif [ "$RT_LEAF_REJECT" != 0 ]; then
  die "--rt-leaf-reject needs --reverse-truss"
fi
if [ -n "$NODEPIN" ]; then
  NODEPIN=$(realpath "$NODEPIN") || die "invalid --node-pinning path"
  [ -f "$NODEPIN" ] || die "node-pinning file does not exist: $NODEPIN"
fi
if [ "$ANTI" = 1 ] || [ "$ONEPER" = 1 ]; then WRK_DAEMON=0; fi
[ -n "$GC" ] && [ "$GC" != natural ] && [ "$GC" != forced ] && die "--gc must be natural|forced"
[ -n "$COLLECTOR" ] && [ "$COLLECTOR" != passthrough ] && die "--collector must be: passthrough (more modes TBD)"
PYTHONPATH="$UTILS${PYTHONPATH:+:$PYTHONPATH}" python3 - "$CPD" "$CPD_MIN" "$CPD_MAX" "$SPEC" "$REVERSE_POLICY" "$REVERSE_PROBABILITY" <<'PY' || die "invalid checkpoint options"
import sys
from checkpoint_distance import validate
import reverse_policy
try:
    cpd, low, high = [int(v) if v else None for v in sys.argv[1:4]]
    validate(cpd, low, high)
    if low is not None and not sys.argv[4].startswith(('docker_pb', 'docker_cgpb', 'docker_sb')):
        raise ValueError('random checkpoint distance requires PB, CGPB, or SB')
    policy = sys.argv[5] or None
    probability = float(sys.argv[6]) if sys.argv[6] else None
    reverse_policy.validate(policy, probability)
    if policy is not None and not sys.argv[4].startswith(('docker_pb', 'docker_cgpb', 'docker_sb')):
        raise ValueError('reverse routing policies require PB, CGPB, or SB')
except ValueError as error:
    sys.exit(str(error))
PY

VARIANT=${NAME//_/-}                       # provisional; re-derived from generated compose below
BUILD=$DSB/build_$NAME
K8S=$BUILD/k8s
echo "=== build_deploy_dsb: spec=$SPEC name=$NAME (provisional variant=$VARIANT) cpd=${CPD:-default} gc=${GC:-default} ==="

# 1. Blueprint wiring -> build_<name>/ ------------------------------------------
echo "=== [1] wiring: go run wiring/main.go -w $SPEC -o build_$NAME ==="
cd "$DSB" || die "no $DSB"
rm -rf "$BUILD"
EXTRA_ARG=""; [ -n "$EXTRA" ] && EXTRA_ARG="-extra $EXTRA"
# Select the OT client/server wrapper template per bridge kind (read by the
# opentelemetry plugin's codegen). Derived from the spec: docker_<kind>_es -> <kind>.
# vanilla => plain spans, no bridge data; pb/cgpb/sb => their bridge wrappers.
OT_BRIDGE=$(echo "$SPEC" | sed -E 's/^docker_//; s/_(nw|bd)$//; s/_es$//'); export OT_BRIDGE
echo "   OT_BRIDGE=$OT_BRIDGE (per-variant OT wrapper template)"
go run wiring/main.go -w "$SPEC" $EXTRA_ARG -o "build_$NAME" || die "wiring failed (watch for dead-import codegen errors in generated golang/)"
[ -d "$BUILD/docker" ] || die "wiring produced no build_$NAME/docker"

# 1b. resolve the AUTHORITATIVE kompose suffix from the generated compose --------
#     (the real service suffix comes from the wiring spec/-extra, not the -o name;
#      a mismatch would make --daemon-services silently no-op.)
COMPOSE=$BUILD/docker/docker-compose.yml
[ -f "$COMPOSE" ] || die "no $COMPOSE"
SUF=$(grep -oE 'otelcol_[a-z0-9_]+_ctr' "$COMPOSE" | head -1 | sed -E 's/^otelcol_//; s/_ctr$//')
[ -n "$SUF" ] || die "could not detect otelcol service suffix from $COMPOSE"
DVAR=${SUF//_/-}
if [ "$DVAR" != "$VARIANT" ]; then
  echo "   NOTE: wiring produced suffix '$DVAR' (build name implied '$VARIANT') -> using '$DVAR' for all service names."
  VARIANT=$DVAR
fi
OTELCOL_SVC=otelcol-${VARIANT}-ctr
WRK_SVC=wrk2api-service-${VARIANT}-ctr
grep -qE "wrk2api_service_${SUF}_ctr|wrk2api-service-${VARIANT}-ctr" "$COMPOSE" || \
  echo "   WARN: wrk2api service not found by expected name in compose; --daemon-services may no-op for it."

# 1c. fix dead-import codegen ---------------------------------------------------
#     The OT wrapper generator emits unused imports (e.g. encoding/base64,
#     encoding/binary) for variants that don't use them (PB/vanilla) -> `go build`
#     fails on every service. goimports strips genuinely-unused imports per file.
echo "=== [1c] goimports -w (strip dead-import codegen) ==="
GOIMPORTS="$(go env GOPATH)/bin/goimports"
[ -x "$GOIMPORTS" ] || { echo "   installing goimports..."; source "$UTILS/go_tool_versions.sh"; GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "golang.org/x/tools/cmd/goimports@$GOIMPORTS_VERSION" || die "goimports install failed"; }
"$GOIMPORTS" -w "$BUILD/docker" || die "goimports failed"

# 2. otelcol config.yaml: configure the collector pipeline + set cpd -------------
#    DEFAULT: apply controller options to the priority processor. Replacing the
#    block also supports older collector checkouts with legacy threshold keys.
#    `--collector passthrough`: strip BOTH priority and memory_limiter, leaving a
#    clean passthrough pipeline (receivers -> batch -> exporters). Use this for
#    OVERHEAD experiments where the collector must impose NO shedding/limiting of its
#    own (otherwise bridge=priority vs vanilla=memory_limiter confounds the result
#    AND priority-refused batches + SDK retry can cause a backpressure runaway).
#    cpd lives under receivers.configdiscovery.config_map (set in both modes).
OTELCFG=$BUILD/docker/otelcol_${SUF}_ctr/config.yaml
[ -f "$OTELCFG" ] || die "otelcol config.yaml not found at $OTELCFG"
echo "=== [2] collector=${COLLECTOR:-default} (priority-normalize) + cpd=${CPD:-unchanged} ==="
PYTHONPATH="$UTILS${PYTHONPATH:+:$PYTHONPATH}" python3 - "$OTELCFG" "${CPD:-}" "$SOFT_PCT" "$HARD_PCT" "$CP_SAFETY" "$FORCE_GC" "$GC_SOFT" "$GC_ULTRA" "${COLLECTOR:-}" "$CPD_MIN" "$CPD_MAX" "$REVERSE_POLICY" "$REVERSE_PROBABILITY" <<'PY' || die "collector config failed"
import sys, yaml
from checkpoint_distance import configure
import reverse_policy
path, cpd, soft, hard, safety, force_gc, gc_soft, gc_ultra, collector = sys.argv[1:10]
cpd_min, cpd_max = [int(v) if v else None for v in sys.argv[10:12]]
policy = sys.argv[12] or None
probability = float(sys.argv[13]) if sys.argv[13] else None
with open(path) as f: cfg = yaml.safe_load(f)
procs = cfg.setdefault('processors', {})
if collector == 'passthrough':
    procs.pop('priority', None)
    procs.pop('memory_limiter', None)
    if not isinstance(procs.get('batch'), dict): procs['batch'] = {}
    tr = ((cfg.get('service') or {}).get('pipelines') or {}).get('traces')
    if isinstance(tr, dict): tr['processors'] = ['batch']
    print("  collector=passthrough -> traces processors:[batch]; priority + memory_limiter removed")
else:
    pr = procs.get('priority')
    if isinstance(pr, dict):
        procs['priority'] = {
            'check_interval': pr.get('check_interval', '100ms'),
            'soft_percentage': int(soft),
            'hard_percentage': int(hard),
            'cp_safety_factor': float(safety) if '.' in safety else int(safety),
            'force_gc': force_gc.lower() == 'true',
            'gc_soft_interval': gc_soft,
            'gc_ultrasoft_interval': gc_ultra,
        }
        print("  priority ->", procs['priority'])
    else:
        print("  WARN: no 'priority' processor in config; left untouched")
discovery = (cfg.get('receivers') or {}).get('configdiscovery')
if isinstance(discovery, dict):
    cm = discovery.setdefault('config_map', {})
    configure(cm, int(cpd) if cpd else None, cpd_min, cpd_max)
    reverse_policy.configure(cm, policy, probability)
    print("  checkpoint config ->", {key: cm[key] for key in ('cpd', 'cpd_min', 'cpd_max', 'reverse_policy', 'reverse_probability') if key in cm})
elif cpd_min is not None or policy is not None:
    raise ValueError('checkpoint options require receivers.configdiscovery')
with open(path, 'w') as f: yaml.safe_dump(cfg, f, default_flow_style=False, sort_keys=False)
PY

# 3. env map into compose (.local.env -> docker/.env) ---------------------------
echo "=== [3] env into compose ==="
cp "$BUILD/.local.env" "$BUILD/docker/.env" || die "no .local.env"
set -a; . "$BUILD/docker/.env"; set +a      # export the address map for compose interpolation

# 4. d2k8s: build/push images + emit k8s; otelcol=DaemonSet+Local, wrk2api=DaemonSet (no Local)
SKIPF="--skip-build"  # Build only after placement and capacity validation.
echo "=== [4] d2k8s (otelcol+wrk2api daemonsets; wrk2api no-local-policy)${SKIPF:+ [skip-build]} ==="
# wrk2api: DaemonSet (default) OR a single Deployment (--wrk2api-deploy) so it can
# be node-pinned and anti-affined from its backends (un-masks the gateway->svc hop).
if [ "$WRK_DAEMON" = 1 ]; then
  DAEMON_SVCS="${OTELCOL_SVC},${WRK_SVC}"; NOLOCAL=(--no-local-policy "${WRK_SVC}")
else
  DAEMON_SVCS="${OTELCOL_SVC}";            NOLOCAL=()
  echo "   wrk2api as Deployment (not DaemonSet)"
fi
python3 "$REPO/d2k8s/d2k8s.py" \
  --registry "$REGISTRY" \
  --daemon-services "${DAEMON_SVCS}" \
  "${NOLOCAL[@]}" \
  $SKIPF \
  "$BUILD/docker/docker-compose.yml" "$K8S" || die "d2k8s failed"
[ -d "$K8S" ] || die "d2k8s produced no k8s dir"

# Before sizing and placement: with --apply, remove leftover Blueprint deployments in other namespaces (a Hotel
# Reservation deployment, a finished or failed sweep), so placement's view of free CPU is true.
# Their definitions are saved to $BUILD/removed/. A sweep that may still be running stops the
# deploy instead. The previous Social Network deployment in default is replaced in step 7.
if [ "$DO_APPLY" = 1 ]; then
  echo "=== making room: leftover Blueprint deployments in other namespaces ==="
  python3 "$UTILS/cluster_cleanup.py" --target default --record "$BUILD/removed" \
    || die "the cluster is not free (above); deploying now would compete with it"
fi

# 5. inject manual perf env (Jaeger ES knobs + otelcol GOMEMLIMIT/resources [+GC])
echo "=== [5] inject Jaeger/otelcol perf env ${GC:+(+gc=$GC)} ==="
python3 "$UTILS/inject_perf_env.py" "$K8S" "$VARIANT" ${GC:+--gc "$GC"} \
  --reverse-truss "$REVERSE_TRUSS" --rt-leaf-reject "$RT_LEAF_REJECT" || die "perf-env injection failed"
# Collector and Elasticsearch sizes follow the smallest node (unchanged on nodes with >= 8 cores, 16 GiB).
if [ "$PAPER" = 1 ] && [ "$ADAPT" = 0 ]; then
  echo "   --paper: collector and Elasticsearch keep the reference sizes (not fitted to this cluster)"
else
  python3 "$UTILS/fit_placement.py" manifests "$K8S" || die "sizing for this cluster failed"
fi

# 6. node pinning (d2k8s strips it -> must re-apply each regeneration) -----------
#    If no pinning file exists for this build, generate the canonical rev2
#    asymmetric-pressure placement (hot node-1 = composepost+hometimeline) stamped
#    with this variant's suffix. An existing file is respected (hand edits kept).
USER_NODEPIN=$NODEPIN
NODEPIN=${NODEPIN:-$DSB/node-pinning-${NAME}.yaml}
NOREQ=""; [ "$NOPIN_REQ" = 1 ] && NOREQ="--no-requests"   # placement-only (no CPU requests)
AAFLAG=""; [ "$ANTI" = 1 ] && AAFLAG="--anti-affinity"    # no co-located traced call edges (pins wrk2api too)
[ "$ONEPER" = 1 ] && AAFLAG="--one-per-node"              # every named service isolated (auto-detected nodes)
if [ -z "$USER_NODEPIN" ]; then
  # Generated placement, fitted to this cluster; an unedited earlier file is refreshed, a hand-edited one kept.
  echo "=== [6] placement (${AAFLAG:-canonical}) for '$VARIANT'${NOREQ:+ (placement-only)} -> $NODEPIN ==="
  ASWRITTEN=""; [ "$PAPER" = 1 ] && [ "$ADAPT" = 0 ] && ASWRITTEN="--as-written"   # the paper's placement, never refitted
  python3 "$UTILS/gen_node_pinning.py" "$VARIANT" "$NODEPIN" $NOREQ $AAFLAG --refresh $ASWRITTEN || die "pinning generation failed"
fi
echo "=== [6] node pinning from $NODEPIN${NOREQ:+ (placement-only: strip requests)} ==="
python3 "$UTILS/pin_nodes.py" "$NODEPIN" "$K8S" $NOREQ || die "pin_nodes failed"
if [ "$PAPER" = 1 ]; then
  ADAPTFLAG=""; [ "$ADAPT" = 1 ] && ADAPTFLAG="--adapt"
  python3 "$UTILS/paper_profile.py" apply "$K8S" "$NODEPIN" "$SPEC" $ADAPTFLAG || die "--paper manifest settings failed"
fi

python3 "$UTILS/deployment_checks.py" prepare "$K8S" || die "readiness probe preparation failed"
python3 "$UTILS/benchmark_storage.py" prepare "$K8S" --mode "$STORAGE" || die "SSD manifest preparation failed"
if [ "$SKIP_BUILD" != 1 ] || [ "$DO_APPLY" = 1 ] || [ "$BUILD_COLLECTOR" = 1 ]; then
  python3 "$UTILS/benchmark_storage.py" preflight "$K8S" --evidence "$BUILD/storage-preflight.json" || die "SSD storage preflight failed"
  python3 "$UTILS/deployment_checks.py" preflight "$K8S" || die "cluster preflight failed before image builds"
fi

# 0. collector base image (bridge processors live here) -------------------------
if [ "$BUILD_COLLECTOR" = 1 ]; then
  echo "=== [0] build+push otelcontribcol ==="
  ( cd "$COLLECTOR_SRC" && ./build-and-push.sh "$REGISTRY" ) || die "collector image build failed"
fi

if [ "$SKIP_BUILD" != 1 ]; then
  echo "=== build and push validated application images ==="
  python3 "$REPO/d2k8s/d2k8s.py" --registry "$REGISTRY" --build-only \
    "$COMPOSE" "$K8S" || die "image build/push failed; deployment aborted"
fi

echo "=== BUILD COMPLETE -> $K8S ==="
[ "$DO_APPLY" = 1 ] || { echo "(skip apply; run with --apply to deploy)"; exit 0; }

# 7. teardown ACTIVE variant(s) + apply + wait Running --------------------------
#    --apply evicts whatever DSB-SN variant is currently live (detected from the
#    running otelcol-<variant>-ctr pods — otelcol is unique, one per variant), not
#    just this build: only one variant should occupy the shared-pressure cluster
#    at a time. Each active variant is removed via its own build_*/k8s manifests
#    when the dir is locatable, else by name match on the live objects.
echo "=== [7] teardown active variant(s) + apply ==="
python3 "$UTILS/benchmark_storage.py" preflight "$K8S" --evidence "$BUILD/storage-preflight.json" || die "SSD preflight failed before teardown"
ACTIVE=$(kubectl get pods -o name 2>/dev/null | sed -nE 's#^pod/otelcol-(.+)-ctr-.*$#\1#p' | sort -u)
if [ -n "$ACTIVE" ]; then
  for v in $ACTIVE; do
    DIR=""
    for d in "$DSB"/build_*/k8s; do
      [ -d "$d" ] && ls "$d"/otelcol-"$v"-ctr-* >/dev/null 2>&1 && { DIR="$d"; break; }
    done
    if [ -n "$DIR" ]; then
      echo "   teardown active variant '$v' via $DIR"
      kubectl delete -f "$DIR" --ignore-not-found=true --wait=true || die "previous deployment teardown failed"
    else
      echo "   teardown active variant '$v' by name (build dir not found)"
      for kind in deployment daemonset statefulset service configmap; do
        kubectl get "$kind" -o name 2>/dev/null | grep -E -- "-${v}-ctr$" \
          | xargs -r kubectl delete --ignore-not-found=true --wait=true
      done
    fi
  done
else
  echo "   no active DSB-SN variant detected (clean apply)"
fi
kubectl delete -f "$K8S" --ignore-not-found=true --wait=true || die "same-variant teardown failed"  # same-variant safety
kubectl apply  -f "$K8S" || die "kubectl apply failed"
echo "=== wait for $VARIANT workload readiness ==="
python3 "$UTILS/deployment_checks.py" wait "$K8S" --timeout "$WAIT_TIMEOUT" \
  || die "deployment did not become ready; seeding aborted"
python3 "$UTILS/benchmark_storage.py" verify "$K8S" --evidence "$BUILD/storage-verification.json" \
  || die "SSD startup verification failed; seeding aborted"
if [ "$PAPER" = 1 ]; then
  python3 "$UTILS/paper_profile.py" redis "$VARIANT" || die "--paper: turning Redis snapshots off failed"
fi

# 8. NodePort-patch wrk2api (always, for --seed or --noseed), then init_social_graph
#    ONLY for --seed. --noseed exists for zero-work variants that have no DBs to
#    seed but still need the wrk2api NodePort for load generation.
if [ "$DO_SEED" != 1 ] && [ "$DO_NOSEED" != 1 ]; then echo "(skip seed; run with --seed or --noseed)"; exit 0; fi
echo "=== [8] wrk2api NodePort patch ==="
kubectl patch service "$WRK_SVC" -p '{"spec":{"type":"NodePort"}}' || die "frontend NodePort update failed"  # NodePort works on a DaemonSet-backed svc
NP=""
for i in $(seq 1 15); do
  NP=$(kubectl get svc "$WRK_SVC" -o jsonpath='{.spec.ports[?(@.port==2000)].nodePort}' 2>/dev/null)
  [ -n "$NP" ] && break; sleep 1
done
[ -n "$NP" ] || die "could not get wrk2api NodePort"
echo "   wrk2api NodePort: $NP"
if [ "$DO_SEED" = 1 ]; then
  sleep 15
  ( cd "$SEED_DIR" && python3 "$SEED_PY" --ip "$SEED_HOST" --port "$NP" 2>&1 | tail -5 ) \
    || die "seed failed (the venv must be active: it provides aiohttp)"
  echo "=== DONE: $VARIANT deployed + seeded. Drive load via wrk2api NodePort $NP, or per-node wrk2api daemonset pods. ==="
else
  echo "=== DONE: $VARIANT deployed + NodePort ready (--noseed; DB init skipped). NodePort $NP ==="
fi
