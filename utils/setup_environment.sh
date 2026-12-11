#!/usr/bin/env bash
#
# setup_environment.sh — one-time bootstrap of the build and deploy toolchain on a cluster's head
# node. Requirements and usage: docs/manual/cluster_setup.md.
#
# Installs EVERYTHING needed to build & deploy DSB-SN variants:
#   1. Base apt packages (git, curl, python3-venv/pip)
#   2. Clone the sibling repos next to this repository:
#        - docc-lab's opentelemetry-collector-contrib (branch retctx-reject-impl)
#        - DeathStarBench (--recurse-submodules)
#   3. Build DeathStarBench's wrk2 load generator, patched with utils/wrk2/pareto.patch and
#      utils/wrk2/poisson-default.patch (Poisson arrivals unless -D fixed)
#        (apt: build-essential libssl-dev libz-dev luarocks; luarocks install luasocket;
#        make; install to /usr/local/bin/wrk)
#   4. Toolchain via install_blueprint_deps.sh:
#        - Go (reuse supported installation or install from go.dev; PATH into ~/.bashrc + ~/.profile)
#        - protobuf compiler + lib (apt: protobuf-compiler libprotobuf-dev)
#        - Go protoc plugins: protoc-gen-go + protoc-gen-go-grpc
#        - kompose (latest GitHub release binary)
#   5. Python venv with build, seeding, experiment, and plotting requirements
#   6. Add the current user to the 'docker' group
#   7. Apply the in-cluster docker registry (namespace + pvc + deployment + service)
#   8. Pin all k8s nodes' CPUs to 2.2 GHz for deterministic clocks across runs
#        (pin-cpu-22ghz.sh pin --all)
#   9. Configure and verify existing SSD space on worker nodes (no formatting).
#
# Idempotent: safe to re-run. Assumes passwordless sudo. The registry + CPU-pin
# steps need a working kubectl context (skipped with a notice if unreachable).
#
# Override repo URLs via env if you use forks, e.g.:
#   DSB_REPO=https://github.com/docc-lab/DeathStarBench.git ./setup_environment.sh
#
# Run with bash; if launched via `sh`, re-exec under bash (Ubuntu /bin/sh is dash).
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi
set -euo pipefail

usage(){
cat <<'EOHELP'
setup_environment.sh — one-time bootstrap of the build and deploy toolchain on a cluster's head node
(requirements and details: docs/manual/cluster_setup.md)

USAGE
  utils/setup_environment.sh                # run all 9 stages (idempotent, safe to re-run)
  utils/setup_environment.sh --storage off  # HDD-only testbed (e.g. Emulab d710): skip the SSD
                                            # requirement, here and in every later build
  utils/setup_environment.sh -h|--help      # this help

STAGES (all idempotent)
  1/9  base apt packages       git curl ca-certificates python3-venv python3-pip
  2/9  clone sibling repos     opentelemetry-collector-contrib + DeathStarBench
                               (--recurse-submodules), next to this repository.
                               Skipped per-repo if already cloned — a restored copy
                               with local changes is never touched.
  3/9  build wrk2              DeathStarBench's load generator, patched for -D pareto and a -D exp default -> /usr/local/bin/wrk
  4/9  toolchain               Go (go.dev tarball, PATH into ~/.bashrc + ~/.profile),
                               protobuf compiler+lib, protoc-gen-go(-grpc), kompose
  5/9  python venv             .venv in this repository, with utils/requirements.txt
  6/9  docker group            adds $USER to 'docker' (newgrp docker / re-login after)
  7/9  in-cluster registry     namespace+pvc+deployment+service at NodePort 30000
                               (skipped with a notice if kubectl is unreachable)
  8/9  CPU pin                 pins EVERY k8s node to a fixed clock via
                               pin-cpu-22ghz.sh pin <ghz> --all. Nodes are
                               AUTO-DETECTED from `kubectl get nodes` — works for
                               any cluster size. NOT reboot-persistent.
  9/9  SSD storage             verifies existing worker SSD filesystems and prepares
                               database storage roots; requires worker SSH + sudo.
                               --storage off skips it and saves the choice (in
                               .blueprint-storage) for the build/deploy scripts;
                               --storage ssd restores the default.

ENVIRONMENT OVERRIDES
  BLUEPRINT_BENCHMARK_STORAGE=ssd|off   one-off override of the storage mode (default: the
                                        saved --storage choice, else ssd)
  BLUEPRINT_SSD_MIN_FREE_GIB=<GiB>      free-space floor (default 10)
  CPU_GHZ=<ghz>         target clock for stage 8 (default 2.2 = c220g5 base clock)
  COLLECTOR_REPO=<url>  collector fork to clone (default docc-lab/opentelemetry-collector-contrib)
  COLLECTOR_BRANCH=<b>  collector branch to clone (default retctx-reject-impl, the bridges' collector)
  DSB_REPO=<url>        DeathStarBench fork (default delimitrou/DeathStarBench)

EXAMPLES
  # standard fresh-cluster bootstrap:
  utils/setup_environment.sh
  # pin to 2.0 GHz instead of 2.2:
  CPU_GHZ=2.0 utils/setup_environment.sh
  # use the docc-lab DSB fork:
  DSB_REPO=https://github.com/docc-lab/DeathStarBench.git utils/setup_environment.sh
  # re-run later just to fix the registry + pin after a cluster rebuild (stages are
  # idempotent — clones/toolchain will fast-skip):
  utils/setup_environment.sh

AFTER IT FINISHES
  1. source ~/.bashrc              (pick up the Go PATH)
  2. newgrp docker                 (or re-login, for docker without sudo)
  3. source .venv/bin/activate     (from this repository: build, seed, and experiment dependencies)
  4. re-run 'utils/pin-cpu-22ghz.sh pin <ghz> --all' after ANY node reboot (pin is not persistent)
EOHELP
exit "${1:-0}"
}
STORAGE_ARG=""
while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help) usage 0;;
    --storage) [ $# -ge 2 ] || { echo "--storage needs ssd or off" >&2; usage 1; }; STORAGE_ARG=$2; shift 2;;
    --storage=*) STORAGE_ARG=${1#--storage=}; shift;;
    *) echo "unknown argument: $1" >&2; usage 1;;
  esac
done
case "$STORAGE_ARG" in ""|ssd|off) :;; *) echo "--storage must be ssd or off" >&2; usage 1;; esac

log(){  printf '\n\033[1;32m=== %s ===\033[0m\n' "$*"; }
warn(){ printf '\033[1;33m[warn]\033[0m %s\n' "$*"; }

# --- locations ------------------------------------------------------------
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)   # <repository>/utils
BP_ROOT=$(dirname "$SCRIPT_DIR")                            # <repository>
BASE=$(dirname "$BP_ROOT")                                  # parent dir holding sibling repos
VENV="$BP_ROOT/.venv"

# Repo URLs (override via env to use forks).
COLLECTOR_REPO=${COLLECTOR_REPO:-https://github.com/docc-lab/opentelemetry-collector-contrib.git}
COLLECTOR_BRANCH=${COLLECTOR_BRANCH:-retctx-reject-impl}
DSB_REPO=${DSB_REPO:-https://github.com/delimitrou/DeathStarBench.git}
# Target CPU clock for the 2.2 GHz pin stage (override, e.g. CPU_GHZ=2.0 ./setup_environment.sh).
CPU_GHZ=${CPU_GHZ:-2.2}

# =========================================================================
log "1/9  base apt packages"
# =========================================================================
sudo apt-get update -qq
sudo apt-get install -y git curl ca-certificates python3-venv python3-pip

# =========================================================================
log "2/9  clone sibling repos into $BASE"
# =========================================================================
clone_if_absent(){   # <url> <dest> [extra git clone args...]
  local url=$1 dest=$2; shift 2
  if [ -d "$dest/.git" ]; then
    echo "already cloned: $dest"
  else
    echo "cloning $url -> $dest"
    git clone "$@" "$url" "$dest"
  fi
}
clone_if_absent "$COLLECTOR_REPO" "$BASE/opentelemetry-collector-contrib" --branch "$COLLECTOR_BRANCH"
clone_if_absent "$DSB_REPO"       "$BASE/DeathStarBench" --recurse-submodules
# ensure submodules are present even if DSB was cloned earlier without them
[ -d "$BASE/DeathStarBench/.git" ] && \
  git -C "$BASE/DeathStarBench" submodule update --init --recursive || \
  warn "DeathStarBench submodule update skipped/failed"

# =========================================================================
log "3/9  build DeathStarBench wrk2 load generator -> /usr/local/bin/wrk"
# =========================================================================
sudo apt-get install -y build-essential libssl-dev libz-dev luarocks
sudo luarocks install luasocket
WRK2_DIR="$BASE/DeathStarBench/wrk2"
if [ -d "$WRK2_DIR" ]; then
  # bursty arrivals (-D pareto); see utils/wrk2/README.md
  WRK2_PATCH="$SCRIPT_DIR/wrk2/pareto.patch"
  if git -C "$BASE/DeathStarBench" apply --reverse --check "$WRK2_PATCH" 2>/dev/null; then
    echo "wrk2 pareto patch already applied"
  elif ! git -C "$BASE/DeathStarBench" apply "$WRK2_PATCH"; then
    warn "wrk2 pareto patch does not apply; building wrk2 without -D pareto"
  fi
  # Poisson arrivals (-D exp) by default; -D fixed restores wrk2's fixed interval.
  # See utils/wrk2/README.md and docs/experiments/2026-12-10-socialnet-ssd-ramp.md.
  POISSON_PATCH="$SCRIPT_DIR/wrk2/poisson-default.patch"
  if git -C "$BASE/DeathStarBench" apply --reverse --check "$POISSON_PATCH" 2>/dev/null; then
    echo "wrk2 Poisson-default patch already applied"
  elif ! git -C "$BASE/DeathStarBench" apply "$POISSON_PATCH"; then
    warn "wrk2 Poisson-default patch does not apply; wrk defaults to fixed intervals, pass -D exp"
  fi
  make -C "$WRK2_DIR"
  sudo cp "$WRK2_DIR/wrk" /usr/local/bin/wrk && sudo chmod +x /usr/local/bin/wrk
  echo "wrk installed: $(command -v wrk)"
else
  warn "no $WRK2_DIR — DeathStarBench clone is missing wrk2; skipping wrk build"
fi

# =========================================================================
log "4/9  toolchain (Go + protobuf + kompose) via install_blueprint_deps.sh"
# =========================================================================
bash "$SCRIPT_DIR/install_blueprint_deps.sh"
# make the freshly-installed Go usable for the remainder of THIS script
export PATH="$PATH:/usr/local/go/bin:$HOME/go/bin"

# =========================================================================
log "5/9  python venv + deps -> $VENV"
# =========================================================================
[ -d "$VENV" ] || python3 -m venv "$VENV"
"$VENV/bin/pip" install --upgrade pip -q
"$VENV/bin/pip" install -q -r "$SCRIPT_DIR/requirements.txt"
"$VENV/bin/pip" check
echo "venv ready: $VENV"

# =========================================================================
log "6/9  add $USER to the 'docker' group"
# =========================================================================
if id -nG "$USER" | tr ' ' '\n' | grep -qx docker; then
  echo "$USER already in docker group"
else
  sudo usermod -aG docker "$USER"
  warn "added $USER to 'docker' — log out/in (or run 'newgrp docker') for it to take effect"
fi

# =========================================================================
log "7/9  apply in-cluster docker registry (namespace 'registry', NodePort 30000)"
# =========================================================================
if kubectl cluster-info >/dev/null 2>&1; then
  kubectl create namespace registry --dry-run=client -o yaml | kubectl apply -f -
  kubectl apply -f "$SCRIPT_DIR/registry-pvc.yaml" \
                -f "$SCRIPT_DIR/registry-deployment.yaml" \
                -f "$SCRIPT_DIR/registry-service.yaml"
  if ! kubectl -n registry rollout status deployment/docker-registry --timeout=180s; then
    kubectl -n registry get pods,pvc -o wide
    kubectl -n registry describe deployment/docker-registry
    echo "ERROR: registry did not become ready; check storage and image pulls." >&2
    exit 1
  fi
  echo "registry ready."
else
  warn "kubectl cluster not reachable — skipping registry apply. Run later:"
  warn "  kubectl create namespace registry --dry-run=client -o yaml | kubectl apply -f -"
  warn "  kubectl apply -f $SCRIPT_DIR/registry-pvc.yaml -f $SCRIPT_DIR/registry-deployment.yaml -f $SCRIPT_DIR/registry-service.yaml"
fi

# =========================================================================
log "8/9  pin all node CPUs to ${CPU_GHZ} GHz (deterministic clocks across runs)"
# =========================================================================
if kubectl cluster-info >/dev/null 2>&1; then
  bash "$SCRIPT_DIR/pin-cpu-22ghz.sh" pin "$CPU_GHZ" --all \
    || warn "CPU pin reported errors on one or more nodes (see output above)"
  warn "CPU pin is NOT persistent across reboots — re-run 'utils/pin-cpu-22ghz.sh pin $CPU_GHZ --all' after any node reboot."
else
  warn "kubectl cluster not reachable — skipping CPU pin. Run later: utils/pin-cpu-22ghz.sh pin $CPU_GHZ --all"
fi

# =========================================================================
log "9/9  verify SSD storage on worker nodes"
# =========================================================================
SAVED_STORAGE="$BP_ROOT/.blueprint-storage"
if [ -n "$STORAGE_ARG" ]; then
  echo "$STORAGE_ARG" > "$SAVED_STORAGE"
  echo "saved storage mode '$STORAGE_ARG' to $SAVED_STORAGE (used by later builds; change with --storage ssd|off)"
fi
STORAGE_MODE=${BLUEPRINT_BENCHMARK_STORAGE:-$(cat "$SAVED_STORAGE" 2>/dev/null || true)}
case "${STORAGE_MODE:-ssd}" in
  off) warn "SSD requirement off: databases will use the images' default (possibly spinning) disks." ;;
  ssd)
    if kubectl cluster-info >/dev/null 2>&1; then
      if ! "$VENV/bin/python" "$SCRIPT_DIR/benchmark_storage.py" configure; then
        echo "ERROR: no verified SSD storage on some worker nodes (see above)." >&2
        echo "       On an HDD-only testbed, re-run: utils/setup_environment.sh --storage off" >&2
        exit 1
      fi
    else
      warn "kubectl unavailable — SSD setup deferred until the build/deploy preflight."
    fi ;;
  *) echo "ERROR: BLUEPRINT_BENCHMARK_STORAGE must be ssd or off" >&2; exit 1 ;;
esac

# =========================================================================
log "DONE"
# =========================================================================
cat <<SUMMARY

Next steps:
  1. Open a NEW shell (or: source ~/.bashrc) to pick up the Go PATH.
  2. For docker without sudo: log out/in, or run 'newgrp docker'.
  3. Activate the venv before running build_deploy_dsb.sh so its 'python3' has
     all build, seed, and experiment dependencies (scripts call python3 directly):
         source $VENV/bin/activate
  4. Build + deploy a variant, e.g.:
         cd $BP_ROOT
         utils/build_deploy_dsb.sh -s docker_pb_es -n pb_test --cpd 2 --gc natural --build-collector --apply --seed

Locations:
  collector       : $BASE/opentelemetry-collector-contrib
  DeathStarBench  : $BASE/DeathStarBench
  python venv     : $VENV
SUMMARY
