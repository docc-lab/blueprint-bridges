# DeathStarBench Social Network

A Blueprint translation of DeathStarBench Social Network. Service logic lives in
[workflow](workflow), tests in [tests](tests), and deployment/tracing specifications
in [wiring](wiring). Current bridge variants use gRPC internally and an HTTP
`wrk2api` frontend.

## Build, deploy, and verify

First complete the [cluster setup](../../docs/manual/cluster_setup.md). From the
repository root:

```bash
source .venv/bin/activate
utils/build_deploy_dsb.sh -s docker_pb_es -n first_run --cpd 2 \
  --gc natural --build-collector --apply --seed
python utils/smoke_deployment.py --app social-network \
  --build-dir examples/dsb_sn/build_first_run
```

`--build-collector` is needed before the first deployment and when rebuilding the
collector. The smoke check registers a dedicated test user, composes a post, and
requires a fresh distributed trace in Jaeger. It saves `smoke-result.json`.

The default placement assumes nodes `node-1` through `node-9`. On a different
cluster, provide `--node-pinning FILE`; see the
[placement guide](../../docs/manual/deploying.md#placement). `--no-pin-requests`
removes resource reservations but keeps node selectors. Placement and CPU/memory
capacity are checked before images are built. Readiness failure aborts seeding;
`--wait-timeout SECONDS` adjusts the total readiness deadline (default 600).

MongoDB, Redis and Elasticsearch use verified SSD storage by default, requiring
worker SSH and passwordless `sudo`. Each replacement pod starts with fresh data;
container restarts retain it. See [storage checks and cleanup](../../docs/manual/deploying.md#ssd-database-and-trace-storage).
`--storage off` explicitly bypasses this policy. Direct Compose generation below
retains the images' default storage.

**Applying a Social Network build removes the currently running Social Network
variant.** Choose a distinct build name to preserve generated files, and `--extra`
to distinguish resource/image names. See the
[deployment guide](../../docs/manual/deploying.md) for variants, seeding, workloads,
collector settings, and teardown.

## Generate directly

The build machine needs the [compiler prerequisites](../../docs/manual/requirements.md)
and the sibling `opentelemetry-collector-contrib` checkout created by setup. For
Docker Compose, first build/push the collector image as described in the cluster
guide. `BLUEPRINT_COLLECTOR_SRC` and `BLUEPRINT_REGISTRY` override those locations.
From this example directory:

```bash
go run wiring/main.go -h
OT_BRIDGE=pb go run wiring/main.go -w docker_pb_es -o build_direct
goimports -w build_direct/docker
cp build_direct/.local.env build_direct/docker/.env
docker compose -f build_direct/docker/docker-compose.yml up --build -d
```

Choose `OT_BRIDGE=sb` with `docker_sb_es`, or `cgpb` with `docker_cgpb_es`.
Generated `.local.env` contains the frontend host address. Current specs are
`docker_<kind>`, `docker_<kind>_es`, and the variants documented in the deployment
guide. The old `docker` spec and Thrift port list no longer apply.

## Workflow tests

```bash
cd tests
go test
```

Some workflow tests require a local MongoDB instance: the in-memory database does
not implement every query operator used by UserTimelineService. Generated client
tests do not replace the HTTP-and-trace smoke check above.
