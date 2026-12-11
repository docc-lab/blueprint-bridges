# Blueprint Bridges

Blueprint Bridges implements *bridges*, a primitive for distributed tracing, in OpenTelemetry. It
is built on [Blueprint](https://github.com/blueprint-uservices/blueprint), a compiler for
microservice applications.

Tracing infrastructures lose trace records under load, and the traces they store are then often
fragments of a request's workflow, separated by *holes* of missing records. Tools that depend on a
trace's topology, from critical-path analysis to autoscaling, are misled by them. Bridges let trace
fragments be reconnected across holes:

* Services propagate small amounts of ancestry data, *trusses*, with each request, in the trace
  context's baggage.
* A truss only has to be stored reliably once. Every few hops a span becomes a *checkpoint*, exports
  the truss it has accumulated, and starts a new one. The collector protects checkpoints and sheds
  other spans first when it is overloaded.
* From the surviving fragments and checkpoints, a reconstructor reconnects the fragments and marks
  where data was lost.

This repository is a fork of Blueprint. Blueprint's compiler, plugins and applications work as
documented in its [user manual](docs/manual).

## Quick start: a traced DeathStarBench deployment

On a Kubernetes cluster with Docker and a node that can reach every worker (the requirements are in
[Setting up a cluster](docs/manual/cluster_setup.md)), three commands go from a fresh checkout to a
traced Social Network under load:

```sh
# 1. One-shot cluster setup: toolchain, Python environment, collector source, wrk2, registry, CPU
#    pin and SSD database storage. Idempotent. On a testbed without SSDs, add --storage off.
utils/setup_environment.sh
source ~/.bashrc                       # pick up Go; log in again (or newgrp docker) for docker access
source .venv/bin/activate

# 2. One-shot build and deploy: compile, build and push images, deploy, load the social graph.
#    -s picks the application variant and bridge (pb, cgpb, sb, v or nt); see the deploy guide.
utils/build_deploy_dsb.sh -s docker_pb_es -n pb --cpd 2 --build-collector --apply --seed

# 3. Check that a request is served and its trace arrives, then send load to the NodePort it printed.
python utils/smoke_deployment.py --app social-network --build-dir examples/dsb_sn/build_pb
wrk -t 4 -c 50 -d 60s -R 500 -L -s examples/dsb_sn/scripts/compose-post.lua http://<node>:<nodeport>
```

Hotel Reservation works the same way with `utils/build_deploy_hotel.sh`. Next:

* [Reproducing our results](docs/manual/reproducing.md): one command per tracing variant reruns
  the December 2026 Social Network load sweeps behind the paper; the guide also covers every
  earlier run.

* [Deploying the benchmark applications](docs/manual/deploying.md): variants, bridge settings,
  placement, storage, teardown and troubleshooting for both deploy scripts.
* [Measuring performance](#measuring-performance-pitfalls-and-defaults): what to get right before
  trusting a latency curve, and the
  [scripts behind the December 2026 load sweeps](docs/experiments/2026-12-10-campaign-scripts).
* [Running a Blueprint application](docs/manual/running.md): running a build by hand, with
  Docker Compose or as single processes.

## Contents

| Path | Contents |
|---|---|
| [`runtime/plugins/otelcol`](runtime/plugins/otelcol) | The span processors: the bridges, a vanilla baseline, upward trusses and the OTLP export |
| [`runtime/core/backend`](runtime/core/backend) | The trace carrier and the reverse context that holds upward trusses, shared by the instrumentation and the processors |
| [`runtime/plugins/opentelemetry/interceptors`](runtime/plugins/opentelemetry/interceptors) | Tracing instrumentation as gRPC interceptors and HTTP middleware |
| [`plugins/opentelemetry`](plugins/opentelemetry) | Wiring functions that instrument services, and the generated wrapper instrumentation |
| [`plugins/otelcol`](plugins/otelcol) | Deploys the OpenTelemetry Collector the processors export to |
| [`plugins/grpc`](plugins/grpc), [`plugins/http`](plugins/http) | Support for interceptors and middleware in general, not only for tracing |
| [`examples/dsb_sn`](examples/dsb_sn), [`examples/dsb_hotel`](examples/dsb_hotel) | DeathStarBench Social Network and Hotel Reservation, with the variants used in experiments |
| [`examples/leaf`](examples/leaf) | Small synthetic service graphs for testing |
| [`k8s-convert`](k8s-convert), [`d2k8s`](d2k8s) | Tools that turn generated Docker Compose deployments into Kubernetes manifests |
| [`utils`](utils) | Scripts that build, deploy and measure the applications on a cluster |

The other applications from Blueprint (Sock Shop, Train Ticket and the greeter examples) are in
[`examples`](examples).

## Bridges

There are three kinds of bridge. Each preserves more of the topology inside holes than the one
before it, and costs more:

| Bridge | `BRIDGE_KIND` | Preserves | Truss contents |
|---|---|---|---|
| Path bridge (P-Bridge) | `pb` | Connectivity: which fragments belong together, along which path | The last checkpoint, depth, and a Bloom filter of the ancestors since that checkpoint |
| Call-graph bridge (CG-Bridge) | `cgpb` | The call graph, without the order of calls | P-Bridge, plus at most one *fan-out witness*: a span where the call path branched |
| Structural bridge (S-Bridge) | `sb` | The call graph and the order of sibling calls, for critical-path analysis | CG-Bridge, plus the order in which siblings started and ended |

Vanilla OpenTelemetry tracing (`v`) runs on the same export path and serves as the baseline.

* **Vertical trusses** travel down the call path with requests. The S-Bridge also uses *orthogonal
  trusses*, which pass the order in which siblings ended on to later spans.
* **Fan-out witnesses** (CG-Bridge and S-Bridge) record where a call path branches. When a span
  starts its second child, that child's truss gets a witness: the span and the child's depth. The
  witness then passes down through first children only. Later children start without one, a second
  child further down replaces it with its own, and a checkpoint exports it and opens its window
  without one. A truss carries at most one witness, and often none.
* **Upward trusses** travel back up the call path in responses (`REVERSE_TRUSS=on`). Leaf services
  would otherwise have to checkpoint every truss that reaches them; instead, an ancestor checkpoints
  it. A policy picks the ancestor: a TTL, a fixed probability, or a probability that depends on
  depth.
* **Checkpoints** are placed a checkpoint distance apart. The distance is fixed, or drawn at random
  from a range so that checkpoints do not always land on the same services. Spans are exported in
  separate checkpoint and non-checkpoint batches, marked with the `bridges-priority` gRPC metadata.

The span processors read their parameters (checkpoint distance, upward-truss policy) from the
collector when they start. The collector side, which admits checkpoints and sheds other spans first
under memory pressure, is a set of OpenTelemetry Collector components maintained in a separate
repository. Trace reconstruction is not part of this repository.

## Developing with Blueprint Bridges

Blueprint supports **Go 1.23.6 and newer**. The separate collector build tools require
Go 1.24.4 or newer; see the [requirements](docs/manual/requirements.md) for details
and the tested compatibility matrix.

Start with Blueprint's [requirements](docs/manual/requirements.md) and
[getting started](docs/manual/gettingstarted.md) guide.

To trace a service with a bridge, instrument it in the wiring spec:

```go
collector := otelcol.Collector(spec, "otelcol", jaegerCollector, 8080, "jaeger")

opentelemetry.InstrumentGRPC(spec, serviceName, collector)
grpc.Deploy(spec, serviceName)
```

The bridge is chosen when compiling, with `OT_BRIDGE`, and when running, with `BRIDGE_KIND` in each
service's environment; the two must match. For example, the Social Network with the structural
bridge (its specs set `BRIDGE_KIND` in every generated container):

```sh
cd examples/dsb_sn/wiring
OT_BRIDGE=sb go run main.go -w docker_sb_es_bd -o build
```

[Interceptors and Middleware](docs/manual/interceptors.md) describes the instrumentation, its
settings and how to write your own interceptors.

To run the benchmark applications on a Kubernetes cluster, see the
[Quick start](#quick-start-a-traced-deathstarbench-deployment) above.

## Measuring performance: pitfalls and defaults

Each item below distorted latency curves on the CloudLab c220g5 cluster in December 2026. The
deployment scripts and the load generator now guard against the first three by default, and each
guard can be turned off for comparisons. The others are protocol rules.

| Problem | Symptom | What we do now |
|---|---|---|
| **Linux NUMA balancing moves Redis between sockets.** CPU quotas don't pin processes, so the kernel migrates Redis's thread and then its memory (`numa_misplaced` page moves, GiBs per run). | p99 of 400–900 ms at 2,000 req/s, varying between fresh runs | Generated Redis containers start restricted to one NUMA node (`BLUEPRINT_REDIS_NUMA_NODE=auto`; `off` to compare). See [Redis NUMA placement](docs/manual/deploying.md#redis-numa-placement). |
| **Database data on spinning disks.** The CloudLab setup puts Docker and Kubernetes data on whichever disk is free, which is the HDD on 9 of 10 nodes. | A MongoDB insert took 9.7 s, giving 600 HTTP errors and a 9 s p99 | `build_deploy_dsb.sh` and `build_deploy_hotel.sh` default to `--storage ssd`. It puts MongoDB, Redis and Elasticsearch data on verified non-rotational disks, checks again inside each pod and refuses an HDD. On a testbed without SSDs (e.g. Emulab d710), run `utils/setup_environment.sh --storage off` once; later builds then keep the images' default storage. `--storage off` on a single build does the same for that build. See [HDD-only testbeds](docs/manual/cluster_setup.md#hdd-only-testbeds). See [Setting up a cluster](docs/manual/cluster_setup.md). |
| **wrk2's fixed-interval schedule clumps requests.** Each connection fires on a rigid timetable from start offsets about 1 ms apart, so requests leave in clumps of about 20. How the clumps line up depends on the rate. | Non-monotonic curves: median 16 ms at 500 req/s, 23 ms at 2,000, 18 ms at 2,400. The application's real latency is 6 ms. | Poisson arrivals are the default. Setup patches wrk2 so that `-D exp` is its default ([`utils/wrk2`](utils/wrk2)), and `run_wrk` passes the mode explicitly. Use `-D fixed`, or `BLUEPRINT_WRK_DIST=fixed` for `run_wrk`, to get the old schedule back. See [fixed vs. Poisson](docs/experiments/2026-12-10-socialnet-ssd-ramp.md). |
| **State builds up across a ramp.** Social Network is write-heavy, so later points measure a bigger database. | Latency drifts with ramp order | Redeploy, seed and prefill before every load point. Record before/after state. |
| **Diagnostics share the database disk.** Packet captures on the data disk competed with MongoDB. | Stalls that disappear when captures move | Keep captures and samplers on tmpfs (`/run`). |
| **Redis snapshots.** Periodic `BGSAVE` forks under load. | Occasional disturbances | Turn snapshots off for measured runs and record the setting. |
| **Misreading tail spikes as packet loss.** TCP loss probes and retransmissions turned out to be duplicates, with no retransmission timeouts and no NIC drops. Two-sided captures put 99.96% of slow-request time inside the application. | Hours spent on network tuning | Check application placement (NUMA, disks) before the network. The packet decoder now handles wrk2's pipelining (several requests outstanding per connection). |

Two notes on terminology and capacity:

* **Placement terms:** "CPU pinning" in the setup scripts fixes the clock frequency at 2.2 GHz,
  and "node pinning" picks a Kubernetes node. Neither sets CPU affinity.
* **Capacity:** with all of the above, the no-tracing Social Network saturates between 3,400 and
  3,600 req/s. The limit is the home-timeline Redis main thread, which reaches one full core.

## Tests

```sh
cd runtime
go test ./core/backend/ ./plugins/otelcol/ ./plugins/opentelemetry/interceptors/
```

## Credits and license

Blueprint is the work of Vaastav Anand, Deepak Garg, Antoine Kaufmann and Jonathan Mace:

> Vaastav Anand, Deepak Garg, Antoine Kaufmann, Jonathan Mace.
> [Blueprint: A Toolchain for Highly-Reconfigurable Microservices](https://blueprint-uservices.github.io/assets/pdf/anand2023blueprint.pdf).
> *29th ACM Symposium on Operating Systems Principles (SOSP '23)*.

This repository is distributed under Blueprint's BSD 3-Clause license; see [`LICENSE`](LICENSE).
