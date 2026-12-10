#!/usr/bin/env bash
#
# install_blueprint_deps.sh — install & configure all toolchain deps for Blueprint/DSB-SN.
#
#   1. Reuse Go >= 1.23.6, or install Go from go.dev (GO_VERSION overrides the version).
#   2. System protobuf compiler + lib (apt: protobuf-compiler libprotobuf-dev)
#   3. Pinned Go tools: protoc-gen-go, protoc-gen-go-grpc, goimports
#   4. kompose (latest GitHub release binary → /usr/local/bin)
#
# Idempotent: safe to re-run. Uses sudo for /usr/local + apt (passwordless sudo assumed).
#
# Run with bash (or ./). If launched via `sh script`, re-exec under bash, since this
# uses bash features (pipefail). On Ubuntu /bin/sh is dash and would error otherwise.
if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi

set -euo pipefail

log(){ printf '\n\033[1;32m=== %s ===\033[0m\n' "$*"; }
warn(){ printf '\033[1;33m[warn]\033[0m %s\n' "$*"; }

# --- arch detection -------------------------------------------------------
case "$(uname -m)" in
  x86_64|amd64)  ARCH=amd64 ;;
  aarch64|arm64) ARCH=arm64 ;;
  *) echo "unsupported arch: $(uname -m)" >&2; exit 1 ;;
esac
OS=linux
BP_GO_ROOT=/usr/local/go
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$SCRIPT_DIR/go_tool_versions.sh"
GOBIN_USER="$HOME/go/bin"

# =========================================================================
log "1/4  Go (minimum 1.23.6)"
# Reuse a supported toolchain instead of silently replacing it on every run.
export PATH="$PATH:$BP_GO_ROOT/bin:$GOBIN_USER"
CURRENT_GO=""
if command -v go >/dev/null; then
  CURRENT_GO=$(GOTOOLCHAIN=local go version | awk '{print $3}')
fi
TARGET_GO=${GO_VERSION:-}
if [ -n "$TARGET_GO" ]; then
  TARGET_GO="go${TARGET_GO#go}"
elif [[ "$CURRENT_GO" =~ ^go[0-9]+\.[0-9]+\.[0-9]+$ ]] && \
     dpkg --compare-versions "${CURRENT_GO#go}" ge 1.23.6; then
  TARGET_GO=$CURRENT_GO
else
  TARGET_GO=$(curl -fsSL "https://go.dev/VERSION?m=text" | head -n1)
fi
[[ "$TARGET_GO" =~ ^go[0-9]+\.[0-9]+\.[0-9]+$ ]] && \
  dpkg --compare-versions "${TARGET_GO#go}" ge 1.23.6 || {
    echo "Blueprint needs Go >= 1.23.6; got '$TARGET_GO'" >&2; exit 1;
  }
if [ "$CURRENT_GO" = "$TARGET_GO" ]; then
  echo "Reusing $CURRENT_GO"
else
  TARBALL="${TARGET_GO}.${OS}-${ARCH}.tar.gz"
  echo "installing $TARGET_GO (was: ${CURRENT_GO:-none})"
  curl -fsSL -o "/tmp/${TARBALL}" "https://go.dev/dl/${TARBALL}"
  sudo rm -rf "$BP_GO_ROOT"
  sudo tar -C /usr/local -xzf "/tmp/${TARBALL}"
  rm -f "/tmp/${TARBALL}"
  export PATH="$BP_GO_ROOT/bin:$PATH"
fi

# PATH config in ~/.bashrc and ~/.profile (idempotent, marker-guarded).
# Plain printf (no bash-only `read -d`) so it's robust.
PATH_BLOCK_BEGIN="# >>> blueprint go path >>>"
PATH_BLOCK_END="# <<< blueprint go path <<<"
for rc in "$HOME/.bashrc" "$HOME/.profile"; do
  touch "$rc"
  if grep -qF "$PATH_BLOCK_BEGIN" "$rc"; then
    echo "PATH block already present in $rc"
  else
    {
      printf '\n%s\n' "$PATH_BLOCK_BEGIN"
      printf 'export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin\n'
      printf '%s\n' "$PATH_BLOCK_END"
    } >> "$rc"
    echo "added Go PATH block to $rc"
  fi
done
# make go usable for the rest of THIS script
export PATH="$PATH:/usr/local/go/bin:$GOBIN_USER"
go version

# =========================================================================
log "2/4  system protobuf compiler (apt)"
# =========================================================================
sudo apt-get update -qq
sudo apt-get install -y protobuf-compiler libprotobuf-dev
protoc --version

# =========================================================================
log "3/4  Go code-generation tools (pinned for compatibility)"
# =========================================================================
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "google.golang.org/protobuf/cmd/protoc-gen-go@$PROTOC_GEN_GO_VERSION"
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@$PROTOC_GEN_GO_GRPC_VERSION"
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "golang.org/x/tools/cmd/goimports@$GOIMPORTS_VERSION"
echo "installed to $(go env GOPATH)/bin :"
ls -1 "$(go env GOPATH)/bin" | grep -E 'protoc-gen-go' || warn "plugins not found in GOPATH/bin"

# =========================================================================
log "4/4  kompose (latest GitHub release)"
# =========================================================================
KOMPOSE_TAG=$(curl -fsSL https://api.github.com/repos/kubernetes/kompose/releases/latest \
              | grep -oE '"tag_name":\s*"[^"]+"' | head -n1 | cut -d'"' -f4)   # e.g. v1.34.0
[ -n "$KOMPOSE_TAG" ] || { echo "could not resolve latest kompose tag" >&2; exit 1; }
echo "kompose $KOMPOSE_TAG"
curl -fsSL -o /tmp/kompose \
  "https://github.com/kubernetes/kompose/releases/download/${KOMPOSE_TAG}/kompose-${OS}-${ARCH}"
chmod +x /tmp/kompose
sudo mv /tmp/kompose /usr/local/bin/kompose
kompose version

# =========================================================================
log "DONE — open a new shell (or 'source ~/.bashrc') to pick up PATH"
# =========================================================================
cat <<SUMMARY
  go               : $(go version | awk '{print $3, $4}')
  protoc           : $(protoc --version)
  protoc-gen-go    : $(command -v protoc-gen-go || echo MISSING)
  protoc-gen-go-grpc: $(command -v protoc-gen-go-grpc || echo MISSING)
  goimports        : $(command -v goimports || echo MISSING)
  kompose          : $(kompose version 2>/dev/null | head -n1)
SUMMARY
