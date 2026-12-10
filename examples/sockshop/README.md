# SockShop microservices

A Blueprint translation of SockShop. [workflow](workflow) contains services;
[wiring](wiring) defines their deployment. The Docker spec uses gRPC between
services, HTTP at the frontend, and the custom OpenTelemetry collector exporting
to Jaeger.

## Prerequisites

Install the [compiler requirements](../../docs/manual/requirements.md), including
`goimports`, and Docker Engine with Compose v2+ and BuildKit. This traced example
also requires the sibling `opentelemetry-collector-contrib` checkout and a built
collector image. Follow [cluster setup](../../docs/manual/cluster_setup.md),
including its collector image build step, or provide your existing collector
checkout through `BLUEPRINT_COLLECTOR_SRC` and image registry through
`BLUEPRINT_REGISTRY`. The image must be available as
`$BLUEPRINT_REGISTRY/otelcontribcol:latest` (default `10.10.1.1:30000`).

For a complete Kubernetes onboarding path, use the
[getting-started guide](../../docs/manual/gettingstarted.md).

## Compile and run with Compose

From this example directory:

```bash
go run wiring/main.go -h
OT_BRIDGE=pb go run wiring/main.go -o build_direct -w docker
goimports -w build_direct/docker
cp build_direct/.local.env build_direct/docker/.env
docker compose -f build_direct/docker/docker-compose.yml up --build -d
```

The generated directory contains each service's Dockerfile and Go source, Compose
configuration, generated test clients, and the workload generator. The generated
`.local.env` assigns host ports; do not copy port numbers from another build.

From the example directory, load those addresses and exercise the catalogue:

```bash
source build_direct/.local.env
curl -fsS "http://$FRONTEND_HTTP_DIAL_ADDR/ListItems?pageSize=100&pageNum=1"
curl -fsS "http://$FRONTEND_HTTP_DIAL_ADDR/LoadCatalogue"
curl -fsS "http://$FRONTEND_HTTP_DIAL_ADDR/ListItems?pageSize=100&pageNum=1"
echo "Jaeger: http://localhost:${JAEGER_UI_BIND_ADDR##*:}"
```

The first list is empty; loading the catalogue populates it. Open the printed
Jaeger URL to search for frontend traces. Stop the application with:

```bash
docker compose -f build_direct/docker/docker-compose.yml down
```

## Modify the application

Edit the workflow services or copy a spec from [wiring/specs](wiring/specs), then
register a new spec in [wiring/main.go](wiring/main.go). Regenerate into a new
output directory after changing wiring or collector configuration.
