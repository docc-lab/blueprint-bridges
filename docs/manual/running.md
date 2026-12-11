# Running a Blueprint Application

[Compiling](compiling.md) an application produces a build directory, not a running system. This page
explains what is in that directory, the three ways to run it, and the settings each running process
reads. It uses the Social Network build `examples/dsb_sn/build_pb_pois1210` as the example; every
build has the same shape.

For the benchmark applications on a Kubernetes cluster you normally don't do any of this by hand:
`utils/build_deploy_dsb.sh` and `utils/build_deploy_hotel` compile, build images, deploy and seed in
one step. See [Deploying the benchmark applications](deploying.md). Read on if you want to run a
build yourself, run a different application, or understand what those scripts do.

## What a build contains

```
build_pb_pois1210/
  docker/        one directory per container, plus docker-compose.yml and .env
  k8s/           Kubernetes Deployments and Services (generated from the Compose file)
  golang/        a Go workspace for processes that are not inside a container
  gotests/       the application's workflow tests, compiled against this build
```

Each container directory under `docker/` (for example `composepost_service_pb_es_bdpois1210_ctr/`)
holds a `Dockerfile`, the generated Go source of the process it runs, and `run.sh`, the container's
entrypoint, which checks the process's settings and starts it. (`build.sh` is a hook for extra image
build commands and is usually empty.)
Containers that run a stock image (MongoDB, Redis, Memcached, Jaeger, Elasticsearch) have no
directory; the Compose file names their image directly.

## Addresses: the one thing you must configure

Every service and backend has addresses, generated from the wiring spec. Each address is an
environment variable named after its IR node, upper-cased:

| Variable | Meaning | Example |
|---|---|---|
| `<NODE>_BIND_ADDR` | where the process listens | `COMPOSEPOST_SERVICE_PB_ES_BDPOIS1210_GRPC_BIND_ADDR=0.0.0.0:12345` |
| `<NODE>_DIAL_ADDR` | where its clients connect | `TEXT_SERVICE_PB_ES_BDPOIS1210_GRPC_DIAL_ADDR=text_service_pb_es_bdpois1210_ctr:12345` |

A process gets only the addresses it uses: its own bind address and the dial address of everything
it calls. The compiled Go binary takes them as flags, named after the IR node in lower case
(`--text_service_pb_es_bdpois1210.grpc.dial_addr=...`); `run.sh` turns the environment variables
into those flags. Run `./run.sh -h` in a container directory to list the variables that process
needs and which of them are missing. The comment at the top of each generated `main.go` lists the
flags too.

You only set addresses by hand when you run processes yourself. Docker Compose and Kubernetes fill
them in, as below.

## Option 1: Docker Compose (one machine)

```sh
cd examples/dsb_sn/build_pb_pois1210/docker
docker compose build
docker compose up -d
docker compose ps
```

Inside the Compose network, dial addresses use container hostnames (`text_service_..._ctr:12345`)
and are written into `docker-compose.yml`. Each container's port is also published on the host, at
the address in `docker/.env`, which Compose reads automatically (for example
`COMPOSEPOST_SERVICE_PB_ES_BDPOIS1210_GRPC_BIND_ADDR=0.0.0.0:12346`). Edit `.env` to change those
host ports; Compose refuses to start if one is unset.

Stop and remove the containers with `docker compose down`. Database data lives in the containers, so
it is gone after `down`.

This is the quickest way to check that an application works. It is not suitable for performance
measurement: everything shares one machine.

## Option 2: Kubernetes (a cluster)

`k8s/` holds a Deployment and a Service per container, generated from the Compose file with
kompose. They need images in a registry the cluster can pull from, and the Social Network still
needs its data loaded. Use the deploy scripts for this, which also add placement, readiness
checks, SSD-backed storage and Redis NUMA pinning:

```sh
utils/build_deploy_dsb.sh -s docker_pb_es_bd -n pb_test --anti-affinity --wrk2api-deploy --seed --apply
```

See [Deploying the benchmark applications](deploying.md) for the options, and
[Setting up a cluster](cluster_setup.md) for the cluster itself.

## Option 3: individual processes

To run a process outside a container, for example under a debugger, run its generated Go program
with its addresses as flags. `run.sh -h` lists the addresses it needs; the comment at the top of the
program's `main.go` gives the matching flag names.

```sh
cd examples/dsb_sn/build_pb_pois1210/docker/text_service_pb_es_bdpois1210_ctr
./run.sh -h          # lists the variables this process needs, and which are missing
cd text_service_pb_es_bdpois1210_proc
go run ./text_service_pb_es_bdpois1210_proc \
  --text_service_pb_es_bdpois1210.grpc.bind_addr=0.0.0.0:12345 \
  --otelcol_pb_es_bdpois1210.dial_addr=localhost:4317 \
  --urlshorten_service_pb_es_bdpois1210.grpc.dial_addr=localhost:12366 \
  ...                # one flag per address listed
```

Everything it calls (other services, databases, the collector) must be reachable at the dial
addresses you give it. Processes outside containers live in the `golang/` workspace and run the same
way, with `go run` and the flags listed in their `main.go`.

## Run-time settings

Besides addresses, processes read these environment variables. Compose and Kubernetes manifests set
the generated values; set them yourself when running processes by hand.

| Variable | Read by | Meaning |
|---|---|---|
| `BRIDGE_KIND`, `REVERSE_TRUSS` and the other tracing settings | every traced process | which bridge the span processor uses and how it behaves; see [Run-time settings](interceptors.md#run-time-settings) |
| `GC_INTERVAL_SEC` | every generated Go process | run the Go garbage collector every N seconds (fractions allowed); unset or `<= 0` leaves Go's default |
| `GOGC`, `GOMEMLIMIT`, `GOMAXPROCS` | Go runtime | standard Go settings; the benchmark deployments set them explicitly so runs are comparable |

## Sending requests

The Social Network's HTTP frontend is `wrk2api`. With the deploy scripts it is a NodePort, printed
at the end of the deploy; with Compose it is the host port in `.env` for
`WRK2API_SERVICE_..._HTTP_BIND_ADDR`. Drive it with wrk2, which setup installs with Poisson arrivals
as the default:

```sh
wrk -D exp -t 4 -c 50 -d 60s -R 500 -L \
  -s examples/dsb_sn/scripts/compose-post.lua http://<host>:<port>
```

Then check that traces arrive: see
[Verify HTTP and trace delivery](deploying.md#verify-http-and-trace-delivery).

## Running the workflow tests

`gotests/` holds the application's [workflow tests](workflow_tests.md), compiled to run against
this build. They need the same addresses as the services they call, passed as arguments; a test
started without them fails and reports which arguments are missing.
