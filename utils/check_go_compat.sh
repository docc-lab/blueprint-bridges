#!/usr/bin/env bash
# Compile workspace modules, run bridge regressions, and build generated service code.
# Usage: utils/check_go_compat.sh [go1.23.6 go1.24.0 ...]
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
source "$ROOT/utils/go_tool_versions.sh"
command -v protoc >/dev/null || { echo 'Install protobuf-compiler first.' >&2; exit 1; }
if [ "$#" = 0 ]; then
  set -- go1.23.6 go1.24.0 go1.25.2 go1.26.0 go1.27.5
fi
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
export GOBIN="$WORK/bin"
export PATH="$GOBIN:$PATH"
# Install with the oldest supported toolchain, without silently auto-upgrading it.
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "google.golang.org/protobuf/cmd/protoc-gen-go@$PROTOC_GEN_GO_VERSION"
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "google.golang.org/grpc/cmd/protoc-gen-go-grpc@$PROTOC_GEN_GO_GRPC_VERSION"
GOTOOLCHAIN="$CODEGEN_TOOLCHAIN" go install "golang.org/x/tools/cmd/goimports@$GOIMPORTS_VERSION"
for version in "$@"; do
  export GOTOOLCHAIN="$version" # deliberately no +auto
  test "$(go env GOVERSION)" = "$version"
  go version
  modules=$(go list -m -f '{{if .Main}}{{.Dir}}{{end}}')
  while IFS= read -r module; do
    [ -n "$module" ] || continue
    (cd "$module" && go build ./...)
  done <<< "$modules"
  go test ./plugins/golang/gogen/ ./runtime/core/backend/ ./runtime/plugins/otelcol/ ./runtime/plugins/opentelemetry/interceptors/
  output="$WORK/$version"
  go run ./examples/greeter/wiring -w docker -o "$output" > "$WORK/generate.log" 2>&1 || {
    cat "$WORK/generate.log"; exit 1;
  }
  goimports -w "$output/docker"
  while IFS= read -r -d '' module; do
    # Use the generated workspace, as the generated Dockerfile does.
    (cd "$(dirname "$module")" && GOWORK=auto go build ./...)
  done < <(find "$output/docker" -name go.mod -print0)
  echo "PASS: $version (workspace build, tracing tests, generated Docker service code)"
done
