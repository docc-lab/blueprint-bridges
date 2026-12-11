# Deploying the benchmark applications

Two scripts take a DeathStarBench application from source to a running Kubernetes deployment in
one command:

| Application | Script | Kubernetes namespace |
|---|---|---|
| [Social Network](../../examples/dsb_sn) | [`utils/build_deploy_dsb.sh`](../../utils/build_deploy_dsb.sh) | `default` |
| [Hotel Reservation](../../examples/dsb_hotel) | [`utils/build_deploy_hotel.sh`](../../utils/build_deploy_hotel.sh) | `dsb-hotel` |

Each one compiles the application with Blueprint, builds the container images and pushes them to
the cluster's registry, converts the generated Docker Compose deployment to Kubernetes manifests,
and, if asked, deploys it. Both print a complete option reference with `--help`; this guide covers
what you need to use them.

## Which command do I want?

Copy the line closest to what you are doing; the sections below explain each option. All of them run
from the repository root with `.venv` active.

| Goal | Command |
|---|---|
| First deployment: check that everything works | `utils/build_deploy_dsb.sh -s docker_pb_es -n pb --cpd 2 --build-collector --apply --seed` |
| Deploy exactly what the paper (December 2026 arXiv campaign) measured, for `nt`, `v`, `pb`, `cgpb` or `sb` | `utils/build_deploy_dsb.sh -s docker_pb_es_bd -n pb --paper --apply --seed` ([details](#the-paper-configuration)) |
| Study load shedding (the priority processor sheds under memory pressure; tune it with `--soft`, `--hard`, `--cp-safety`) | `utils/build_deploy_dsb.sh -s docker_cgpb_es -n shed --cpd 6 --apply --seed` |
| Generate manifests only, no images, no cluster changes | add `--skip-build` and leave out `--apply` |
| Redeploy an earlier build without rebuilding images | `IMAGE_TAG=<tag> utils/build_deploy_dsb.sh ... --skip-build --apply --seed` |
| Testbed without SSDs | run `utils/setup_environment.sh --storage off` once; see [HDD-only testbeds](cluster_setup.md#hdd-only-testbeds) |
| Hotel Reservation | `utils/build_deploy_hotel.sh -s docker_cgpb_es --cpd 3 --build-collector --apply --nodeport` |

### The paper configuration

`--paper` builds and deploys the Social Network exactly as the December 2026 campaign measured it
for the arXiv paper. It takes the spec's tracing kind (`docker_<nt|v|pb|cgpb|sb>_es_bd`) and sets
everything else:

| | Setting |
|---|---|
| Application | upstream-matching Social Network (`_es_bd`), Jaeger with Elasticsearch |
| Placement | anti-affinity, as written for the reference cluster; frontend as a Deployment |
| Collector | passthrough; on every node that runs an application service (all but the trace store's node) |
| Bridges (`pb`, `cgpb`, `sb`) | checkpoint distance drawn from 2–6, `inverse_depth` reverse routing, reverse trusses on, leaf rejection 1 |
| Services | `GOGC=off`, `GOMEMLIMIT=1GiB`, `GOMAXPROCS=8`, 8 CPUs each |
| Trace store | Jaeger 24 CPUs with bulk-indexing settings, Elasticsearch 8 CPUs and a 4 GB heap |
| Redis | RDB snapshots off on the three state caches, set after rollout |
| Storage, NUMA | verified SSD storage; Redis on one NUMA node |

It refuses options it sets (such as `--cpd` or `--gc`) and `storage off`. It is not fitted to other
clusters: where the reference sizes do not fit, the preflight stops, because anything else would not
be the paper's configuration.

**`--paper --adapt`** keeps every setting in the table but fits it to the cluster, for running the
paper's configuration elsewhere:

* placement and CPU sizes are fitted as in [Any cluster size](#any-cluster-size);
* Jaeger and Elasticsearch keep the real-work settings, with the CPU the fitted placement gives
  them and the heap fitted to the smallest node;
* each service's `GOMAXPROCS` follows its CPU limit, so a smaller limit does not cause throttling;
* collectors run on every node that hosts an application service;
* storage off is allowed.

The results are comparable with each other, not with the paper's numbers. The settings live in
[`utils/paper_profile.py`](../../utils/paper_profile.py). Applied to the pb build, they produce
manifests identical to the campaign's, apart from namespace, labels, image digests and NodePort.

A deployment is not a measurement: the sweeps (a fresh deployment per load point, seeding, settle,
prefill, warmup, measurement and stop rules) are run by the campaign controllers. To rerun them,
see [Reproducing our results](reproducing.md).

## Any cluster size

Both scripts size every deployment for the cluster they find, with no options to set. They read
each schedulable node's allocatable CPU and memory from Kubernetes, then:

* **Placement** (Social Network): the layouts are fitted to the real nodes; see [Placement](#placement).
* **Collector**: the per-node DaemonSet keeps 1 CPU and 4 GiB (with `GOMEMLIMIT` at 80%) unless
  the smallest node is too small. Then it gets an eighth of that node's CPU and a quarter of its memory.
* **Elasticsearch**: its heap stays 4 GB unless the smallest node has too little memory. Then it
  gets a sixth of it.
* **`--one-per-node`**: with fewer nodes than services, services share nodes as evenly as
  possible, with a warning, instead of refusing.

On nodes with at least 8 free cores and 16 GiB, as on the reference CloudLab cluster, nothing
changes, so results stay comparable. On smaller nodes the deployment fits and runs, but its latency
is not comparable with the reference cluster. Hotel Reservation's services carry no CPU or memory
requests or limits by default, so the scheduler places them wherever they fit; only the collector
and Elasticsearch are sized.

## Before you start

* The cluster is set up as described in [Setting up a cluster](cluster_setup.md), and the
  collector image has been built and pushed once, or the first command includes `--build-collector` (see
  [Building the collector image](cluster_setup.md#building-the-collector-image)).
* Run the scripts from the repository root, in a shell where the Python environment is active:

  ```sh
  cd ~/blueprint-bridges
  source .venv/bin/activate
  ```

## Social Network

### Quick start

Build the Social Network with the path bridge (P-Bridge), deploy it, and load the social graph:

```sh
utils/build_deploy_dsb.sh -s docker_pb_es -n pb --cpd 2 --build-collector --apply --seed
```

When it finishes, it prints the NodePort of the `wrk2api` frontend:

```
=== DONE: pb-es deployed + seeded. Drive load via wrk2api NodePort 31234, ...
```

Send requests to it with wrk2, for example 500 posts per second for one minute:

```sh
wrk -D exp -t 4 -c 50 -d 60s -R 500 -L \
    -s examples/dsb_sn/scripts/compose-post.lua http://10.10.1.1:31234
```

[`examples/dsb_sn/scripts`](../../examples/dsb_sn/scripts) also has scripts that read timelines and
a mixed workload.

### Choosing the application variant

`-s` selects a wiring spec, which fixes both the version of the application and the tracing:

| Spec | Application |
|---|---|
| `docker_<kind>_es` | Blueprint's Social Network |
| `docker_<kind>_es_bd` | Social Network matching upstream DeathStarBench operation for operation |
| `docker_<kind>_es_nw` | Zero-work Social Network: the same services and calls, without databases, caches or computation |

| `<kind>` | Tracing |
|---|---|
| `pb` | Path bridge (P-Bridge) |
| `cgpb` | Call-graph bridge (CG-Bridge) |
| `sb` | Structural bridge (S-Bridge) |
| `v` | Vanilla OpenTelemetry, the baseline |
| `nt` | No tracing |
| `rc` | Random checkpoints, a control (`docker_rc_es` only) |

These specs store traces in Jaeger backed by Elasticsearch. `go run examples/dsb_sn/wiring/main.go -h`
lists every spec. The script sets the matching bridge kind for code generation (`OT_BRIDGE`) and for
the running services (`BRIDGE_KIND`); see [Interceptors and Middleware](interceptors.md#choosing-the-bridge).

`-n` names the build. Its output goes to `examples/dsb_sn/build_<name>/`, and a rebuild under the
same name replaces it. The Kubernetes resources are named after the spec, for example
`composepost-service-pb-es-ctr`. `--extra <suffix>` appends to that name, which keeps the images of
builds that differ in their configuration apart in the registry.

### Common tasks

**Build without deploying.** Leave out `--apply`; the manifests are written to
`examples/dsb_sn/build_<name>/k8s`:

```sh
utils/build_deploy_dsb.sh -s docker_sb_es -n sb --cpd 2
```

**Deploy.** `--apply` first removes whichever Social Network variant is running, so only one
occupies the cluster. Before placement it also removes leftover Blueprint deployments in other
namespaces (a Hotel Reservation deployment, a finished or failed sweep), saving their definitions
to the build directory's `removed/`, so that placement sees the CPU it can actually use; a sweep
that may still be running stops the deploy instead, and non-Blueprint workloads are left alone
and planned around. The Hotel Reservation script does the same (and replaces an earlier
deployment in its own namespace). Then it applies the build and waits for successful workload rollouts with startup/readiness probes. A failure aborts seeding; `--wait-timeout SECONDS` sets the total deadline (default 600). `--seed` then
exposes `wrk2api` as a NodePort and loads the social graph; zero-work variants have no databases, so
use `--noseed` with them, which only exposes the NodePort.

**Set the checkpoint distance.** `--cpd <N>` places a checkpoint every N hops. `--cpd-min` and
`--cpd-max` instead draw each distance at random from a range (1 to 256). The values are written into
the collector's configuration, which the span processors read when they start.

**Turn on upward (reverse) trusses.** For the bridge specs, `--reverse-truss` makes responses carry
trusses back up the call path: it sets `REVERSE_TRUSS=on` in every application service. Without
it, any reverse-truss setting is removed from the services, so a stray one cannot enable them in
only some of them.
`--rt-leaf-reject <p>` sets the probability that a leaf span which was not scheduled as a checkpoint
declines to become one (default 0; the December sweeps use 1). Where reverse checkpoints go is
decided by the collector: `--reverse-policy` (`ttl`, the default, `probability`, `inverse_depth` or
`depth_linear`) and `--reverse-probability` for the `probability` policy. See
[What happens on a call](interceptors.md#what-happens-on-a-call).

**Choose the collector's behavior.** By default, the collector runs the bridges' priority processor,
which sheds low-priority spans under memory pressure; `--soft`, `--hard` and `--cp-safety` tune it.
For measuring tracing overhead without any shedding, use `--collector passthrough`.

**Choose the garbage collection mode.** `--gc natural` runs the services with Go's default
(`GOGC=100`); `--gc forced` turns automatic collection off and collects ten times a second instead.

**Rebuild the collector image as well**, after changing the collector:

```sh
utils/build_deploy_dsb.sh -s docker_pb_es -n pb --cpd 2 --build-collector --apply --seed
```

**Reuse images from an earlier build.** `--skip-build` regenerates the manifests without building or
pushing images. Set `IMAGE_TAG` to the tag of the images to reuse, which appears in the `image:`
lines of the earlier build's manifests:

```sh
IMAGE_TAG=v20261113-084318 utils/build_deploy_dsb.sh -s docker_pb_es -n pb --cpd 2 --skip-build --apply
```

**Remove a deployment:**

```sh
kubectl delete -f examples/dsb_sn/build_<name>/k8s
```

### Option reference

`utils/build_deploy_dsb.sh --help` prints the same list with examples.

| Option | Default | Effect |
|---|---|---|
| `-s <spec>` | required | Wiring spec: application variant and tracing ([choosing the variant](#choosing-the-application-variant)) |
| `-n <name>` | required | Build name; output in `examples/dsb_sn/build_<name>/`, replaced on rebuild |
| `--paper` | off | The paper's configuration exactly ([details](#the-paper-configuration)); refuses options it sets |
| `--extra <suffix>` | none | Appended to resource and image names, so builds with different settings keep separate images |
| **Tracing** | | |
| `--cpd <N>` | spec default | Fixed checkpoint distance in hops |
| `--cpd-min <N>`, `--cpd-max <N>` | none | Random checkpoint distance per truss, drawn from the range (1–256); use instead of `--cpd` |
| `--reverse-truss` | off | Upward trusses in the services (bridge specs only) |
| `--rt-leaf-reject <p>` | 0 | Leaf-checkpoint rejection probability; needs `--reverse-truss` |
| `--reverse-policy <P>` | `ttl` | Collector's reverse-checkpoint routing: `ttl`, `probability`, `inverse_depth`, `depth_linear` |
| `--reverse-probability <p>` | none | Per-truss probability for `--reverse-policy probability` |
| **Collector** | | |
| `--collector passthrough` | priority processor | Forward every span without shedding: for overhead measurements |
| `--soft`, `--hard`, `--cp-safety` | 50, 70, 1 | Memory thresholds (percent) and checkpoint safety margin of the priority processor |
| `--build-collector` | off | Rebuild and push the collector base image first |
| **Services** | | |
| `--gc natural\|forced` | spec default | Go GC: `natural` is `GOGC=100`; `forced` turns automatic GC off and collects 10 times a second |
| **Placement** | | |
| (none) | hot node | ComposePost and home timeline share a node ([Placement](#placement)) |
| `--anti-affinity` | | No two services that call each other share a node |
| `--one-per-node` | | Every service on its own node; shares nodes evenly when there are fewer than 14 |
| `--node-pinning <file>` | generated | Your own placement file |
| `--no-pin-requests` | off | Drop CPU/memory requests and limits; keep node selectors |
| `--wrk2api-deploy` | DaemonSet | Run the HTTP frontend as one placeable Deployment (implied by the two layouts above) |
| **Build and deploy** | | |
| `--skip-build` | off | Generate manifests without building images; set `IMAGE_TAG` to reuse earlier images |
| `--storage ssd\|off` | `ssd`, or the setup choice | Verified SSD storage for databases ([SSD storage](#ssd-database-and-trace-storage)) |
| `--apply` | off | Remove the running variant, deploy, and wait for readiness |
| `--wait-timeout <s>` | 600 | Deadline for `--apply` |
| `--seed` | off | Expose `wrk2api` as a NodePort and load the social graph |
| `--noseed` | off | Expose the NodePort only (zero-work specs) |

### Placement

Each build pins its services to nodes. The placement is read from
`examples/dsb_sn/node-pinning-<name>.yaml`; if that file does not exist, the script generates it with
[`utils/gen_node_pinning.py`](../../utils/gen_node_pinning.py) in one of three layouts:

| Layout | Option | Description |
|---|---|---|
| Hot node | (default) | ComposePost and the home timeline share one node, so that node's collector takes most of the tracing load; the other services are spread over the remaining nodes. For studies of load shedding. |
| Anti-affinity | `--anti-affinity` | No two services that call each other share a node, so every traced call crosses the network. For overhead studies. |
| One per node | `--one-per-node` | Every service on its own node, chosen from the schedulable nodes. With fewer than 14, services share nodes evenly, calling services kept apart. |

**The placement adapts to your cluster automatically.** The layouts were written for a 10-node
CloudLab c220g5 cluster: nodes `node-1` to `node-9` with 40 cores each, and up to 24 CPUs for one
service. Before every build the script reads the cluster's schedulable nodes and their allocatable
CPU, minus what cluster services and the collector already use there:

* If the layout fits as written, it is used unchanged. On the reference cluster, results stay
  comparable with earlier runs.
* Otherwise every CPU request is scaled by one common factor, so the services keep their
  proportions, and the layout's groups are spread over the real nodes, whatever their names and
  number. `--anti-affinity` still keeps services that call each other on different nodes, unless
  the cluster has too few nodes for that, which the script reports. On nine 8-core nodes (Emulab
  d710), for example, requests are scaled to about a fifth.

The result is written to the placement file, with a `# Cluster fit:` line saying what was done.
A generated file is refreshed on the next build, so it follows the cluster; a file you edited is
never changed. To use your own placement, edit that file or pass `--node-pinning FILE`, using your
nodes' `kubernetes.io/hostname` labels. Scaled requests make a deployment fit, not fast: latency on
smaller nodes is not comparable with the reference cluster. `--no-pin-requests`
removes its CPU/memory requests and limits **but keeps the node selectors**; it
cannot fix missing node names. Before any images are built, preflight checks
Ready/schedulable nodes, selectors, taints, and planned CPU/memory requests against
allocatable capacity. It includes the collector DaemonSet's requests. Existing
workloads, quotas, and affinity can still affect scheduling; readiness checks
remain authoritative. For example:

```yaml
# examples/dsb_sn/node-pinning-<name>.yaml: node name -> the deployments placed on it
node-1:
  - composepost-service-pb-es-ctr:
      requests_cpu: 12000      # millicores; optional, as are limits_cpu, requests_memory, limits_memory
  - hometimeline-service-pb-es-ctr: {}
```

A hand-edited file is never overwritten. The `--anti-affinity` and
`--one-per-node` options imply `--wrk2api-deploy`, which runs the frontend as a single Deployment that
can be placed, instead of one pod per node.

### SSD database and trace storage

Both one-shot scripts default to **verified SSD storage** for MongoDB, Redis and
Elasticsearch. The shared `run_dsb_sn_e2e.py` and `run_dsb_sn_nw.py` campaign
runners apply the same policy, including Hotel Reservation campaigns. Memcached
and in-memory Jaeger do not need disk mounts.

Before image builds or deployment teardown, the scripts inspect the eligible
workers over SSH using passwordless `sudo`. They follow filesystem mounts and
LVM/partition ancestry to check that every backing disk reports `ROTA=0`, and
require at least 10 GiB free. Existing placement is preserved. Only verified
nodes receive the `blueprint.uservices/ssd-ready=true` label; database pods
require that label.

Setup creates a dedicated `/var/lib/blueprint/ssd` root on each worker. If
`/storage` is SSD-backed, that root is a symlink to `/storage/blueprint/ssd`;
otherwise it uses the root filesystem only if that filesystem is SSD-backed.
No disks are formatted, existing runtime directories are not relocated, and
unmanaged database directories are never adopted. See
[worker storage setup](cluster_setup.md#check-database-storage-before-performance-experiments)
for a custom SSD filesystem.

Each database has an init container, using the same database image, which checks
the **actual mounted device** through sysfs and checks free space again before
the database starts. It creates data directories owned by the image's database
user. The normal database command and entrypoint remain intact. Startup fails
on an HDD, unverifiable storage, missing setup, or insufficient space; seeding
and benchmark deployment do not continue after a failed check. Review
`storage-preflight.json` and `storage-verification.json` beside a one-shot build's
`k8s/` directory, or in a campaign's run directory, for evidence.

Data belongs to the **pod UID**. A container restart within a pod retains data;
a replacement pod gets empty directories, matching the prior benchmark
containers' ephemeral data behavior. This is benchmark storage, not a persistent
database provisioning system. It is not replicated across nodes. Generate and
apply a new deployment for a fresh experiment and run the usual initialization.

Deleted pods leave their data for inspection. To reclaim only Blueprint-managed
directories belonging to deleted pods, retaining at least one hour of recent
data and protecting live pods in every namespace:

```sh
python utils/benchmark_storage.py prune --min-age-hours 1
```

The free-space check is a startup floor, not a capacity reservation or quota.
Size the selected filesystem for the planned database and trace growth and prune
between campaigns. To raise the floor, set `BLUEPRINT_SSD_MIN_FREE_GIB=20`.

For an HDD-only testbed, an intentional comparison or externally managed storage,
use `--storage off` on either build script, or `BLUEPRINT_BENCHMARK_STORAGE=off`
on a campaign runner. `utils/setup_environment.sh --storage off` makes `off` the
saved default for the checkout (see
[HDD-only testbeds](cluster_setup.md#hdd-only-testbeds)). This preserves existing
external mounts or the image's default storage and records `image-default` on
the pod template; it provides **no SSD verification**. `--skip-build` without
`--apply` can generate SSD manifests offline; run
`python utils/benchmark_storage.py preflight <k8s-directory>` before applying them
manually. The independent init check still runs on every new pod.

Workers need Python 3 and util-linux (`findmnt`, `lsblk`), reachable SSH hostnames
and passwordless `sudo`. The init check uses `sh`, `awk`, `readlink`, `df`, `id`,
`mkdir` and `chown` from the database image, with a root init container and a
hostPath mount. Stock MongoDB, Redis and Elasticsearch images supply these; custom
images must retain them and the expected database account, or specify a numeric
`runAsUser`/`runAsGroup`. A virtual disk's `ROTA` flag reflects what the host
reports; it does not independently establish a cloud provider's underlying media.

### Redis NUMA placement

Generated Redis containers now start with CPU affinity restricted to one NUMA node.
The default, `BLUEPRINT_REDIS_NUMA_NODE=auto`, selects the first node with CPUs and
memory available to the container, intersecting its CPU list with the container's
allowed CPUs. It applies affinity **before Redis initializes or loads data**;
Redis's user-space helper threads inherit it, and the policy survives pod
restarts. Redis's normal entrypoint still sets permissions and drops privileges. The startup log records
the selected NUMA node and CPU list.

This addresses the cross-socket migrations observed in the
[Social Network latency investigation](../experiments/2026-12-10-social-network-latency.md).
It leaves scheduling free within that NUMA node. It does not reserve exclusive
cores or impose a hard memory-binding policy: memory normally follows first touch,
and the kernel may fall back under memory pressure. Existing CPU quotas still
apply. Only Redis receives this policy; application services, MongoDB and memcached
retain their existing placement.
Kernel-managed workers such as `iou-sqp` can retain a wider CPU mask; this policy
does not override their kernel-managed affinity.

Choose a specific NUMA node, or disable the policy for a comparison, when generating
the deployment:

```sh
BLUEPRINT_REDIS_NUMA_NODE=1 utils/build_deploy_dsb.sh -s docker_nt_es_bd -n numa1
BLUEPRINT_REDIS_NUMA_NODE=off utils/build_deploy_dsb.sh -s docker_nt_es_bd -n unrestricted
```

The variable also applies when invoking Blueprint wiring directly. `off` preserves
the image's original command. Regenerate existing manifests to adopt a new default;
this does not retrofit running pods. When the launcher is present, its container
environment can also select `auto`, `off`, or a node number at runtime.

The default Redis image supplies `sh`, `awk`, `base64`, `taskset` and
`docker-entrypoint.sh`. A custom `REDIS_IMAGE` must supply those tools and support
Redis's `server-cpulist` option, or use `BLUEPRINT_REDIS_NUMA_NODE=off`. The launcher
needs readable `/proc/self/status` and `/sys/devices/system/node`, plus writable
`/tmp`. An invalid node or missing required tool fails startup instead of silently
running without affinity. On a single-node NUMA topology, `auto` uses that node's
allowed CPUs.

To inspect a running Redis pod:

```sh
kubectl exec <redis-pod> -- sh -c 'grep Cpus_allowed_list /proc/1/status; redis-cli CONFIG GET server-cpulist'
kubectl logs <redis-pod> | head
```

### How the build works

| Step | Action |
|---|---|
| 0 | Validate command-line options; reserve one image tag for generation and build. |
| 1 | Compiles the wiring spec into `examples/dsb_sn/build_<name>/`, with `OT_BRIDGE` set from the spec. |
| 2 | Removes unused imports from the generated code (`goimports`). |
| 3 | Sets up the collector's configuration: the priority processor or passthrough, and the checkpoint distance. |
| 4 | Converts the Compose deployment to Kubernetes manifests with [`d2k8s`](../../d2k8s), without building images yet. The collector runs as a DaemonSet on every node. |
| 5 | Adds the performance settings Kubernetes conversion does not produce: Elasticsearch bulk-indexing settings for Jaeger, memory and CPU for the collector, and the GC mode ([`utils/inject_perf_env.py`](../../utils/inject_perf_env.py)). |
| 6 | Applies placement and readiness probes, checks cluster capacity, then builds/pushes the collector (if requested) and application images. Any image operation failure aborts. |
| 7 | With `--apply`: removes the running variant, applies the manifests and waits for rollout readiness. |
| 8 | With `--seed` or `--noseed`: exposes `wrk2api` as a NodePort; with `--seed`, loads the social graph ([`init_social_graph.py`](../../examples/dsb_sn/scripts/init_social_graph.py), Facebook's Reed98 network: 962 users, 37,624 follows). |

## Hotel Reservation

### Quick start

```sh
utils/build_deploy_hotel.sh -s docker_cgpb_es --cpd 3 --build-collector --apply --nodeport
```

The build goes to `examples/dsb_hotel/build_<name>/` (the name defaults to the spec without
`docker_`, so `cgpb_es` here). The services fill their databases themselves when they start, so
there is no separate seeding step. When the deployment is ready, the script prints how to reach the
frontend and Jaeger:

```
Frontend: kubectl -n dsb-hotel port-forward service/frontend-service-hotel-cgpb-es-ctr 9000:2000
Jaeger:   kubectl -n dsb-hotel port-forward service/jaeger-hotel-cgpb-es-ctr 16686:16686
```

With `--nodeport`, the frontend is also exposed on a NodePort, shown by
`kubectl -n dsb-hotel get service frontend-service-hotel-cgpb-es-ctr`. Load it with the search
workload:

```sh
wrk -D exp -t 4 -c 50 -d 60s -R 500 -L \
    -s examples/dsb_hotel/scripts/search-hotels.lua http://10.10.1.1:<NodePort>
```

### Options

The specs follow the Social Network's naming: `docker_<kind>` (Jaeger with in-memory storage),
`docker_<kind>_es` (Jaeger with Elasticsearch) and the zero-work `docker_<kind>_es_nw`. Most options match
`build_deploy_dsb.sh`: `--cpd`, `--cpd-min` and `--cpd-max`, `--collector passthrough`, `--soft`,
`--hard`, `--cp-safety`, `--gc` (default `forced` here), `--extra`, `--build-collector` and
`--one-per-node`. The differences:

| Option | Effect |
|---|---|
| `-n <name>` | Build name; the output directory must not exist yet. |
| `--node-pinning <file>` | Placement file in the format above; requires `--frontend-deploy`. |
| `--nodeport [port]` | Expose the frontend on a NodePort, chosen by Kubernetes unless given. |
| `--skip-build` | Generate the manifests without building images; `--image-tag` names the existing images to use. |
| `--reverse-truss` | Enable upward trusses, with the frontend as the root. |
| `--rt-leaf-reject <p>` | Leaf-checkpoint rejection probability (default 0). |
| `--reverse-policy`, `--reverse-probability` | Collector's reverse-checkpoint routing, as for the Social Network; Hotel also offers `depth_cubic`. |
| `--sample-ratio <r>` | Head sampling ratio for traces. |
| `--rpc-timeout <d>` | Timeout of the services' RPC clients. |
| `--output <dir>` | Write the build somewhere other than `examples/dsb_hotel/build_<name>/`. |
| `--registry`, `--image-tag` | Registry and image tag to push to and deploy from. |
| `--collector-image`, `--collector-config` | Use a different collector base image or collector YAML. |
| `--collector-src`, `--collector-toolchain` | Collector checkout and Go toolchain for `--build-collector`. |
| `--storage ssd\|off` | As for the Social Network. |

`--rt-policy` and `--rt-depth` are deprecated and have no effect beyond compatibility; use
`--reverse-policy` and the checkpoint distance options. `build_deploy_hotel.sh --help` lists every
option.

Deployments go to their own namespace (`--namespace`, default `dsb-hotel`). To remove them:

```sh
kubectl delete namespace dsb-hotel
```

## Configuration

Both scripts take their locations from the environment, so they work wherever the repository lives:

| Variable | Default | Used for |
|---|---|---|
| `BLUEPRINT_REGISTRY` | `10.10.1.1:30000` | Registry that images are pushed to and pulled from |
| `BLUEPRINT_COLLECTOR_SRC` | `opentelemetry-collector-contrib` next to this repository | Collector checkout: its configuration files and `build-and-push.sh` |
| `SEED_HOST` | the registry's host | Node address the Social Network seeder sends requests to |
| `IMAGE_TAG` | a new timestamp | Tag of the application images (Social Network) |
| `BLUEPRINT_REDIS_NUMA_NODE` | `auto` | Redis startup affinity: one available NUMA node, a specific node number, or `off` |

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| Pods stay `Pending`, or preflight says requests exceed allocatable CPU | A hand-edited or `--node-pinning` placement names a node that does not exist, or asks for more CPU than it has (generated placements are fitted automatically). Check the file against `kubectl get nodes`, or remove your edits so the placement is generated again. `--no-pin-requests` drops the CPU requests altogether. |
| `ImagePullBackOff` after `--skip-build` | The manifests name images that were never pushed. Set `IMAGE_TAG` to the tag of an earlier build. |
| A service exits at startup with `tracing invariant broken: the span processor (BRIDGE_KIND) is the bridge the instrumentation was built for` | The service was generated for one bridge and runs another. The scripts set both; when building by hand, keep `OT_BRIDGE` and `BLUEPRINT_BRIDGE_KIND` equal. |
| Collector pods in `CrashLoopBackOff` | The collector image does not match its configuration. Rebuild it with `--build-collector`. |
| Seeding fails or the application returns errors right after it | The Python environment was not active, so the seeder lacked aiohttp. Activate it and rerun with `--seed`. |
| Load-test results vary from run to run | Check CPU frequency with `utils/pin-cpu-22ghz.sh check --all` and Redis's [startup NUMA policy](#redis-numa-placement). Regenerate old manifests to adopt the Redis default. Also [check database storage and capture placement](cluster_setup.md#check-database-storage-before-performance-experiments). |

## Verify HTTP and trace delivery

After a deployment succeeds, run one of these from the repository root:

```sh
python utils/smoke_deployment.py --app social-network --build-dir examples/dsb_sn/build_pb
python utils/smoke_deployment.py --app hotel --build-dir examples/dsb_hotel/build_cgpb_es
```

The Social Network check creates a dedicated test user and composes a post. Hotel
logs in with its seeded user and searches for hotels. Each check requires a
successful response and a **new trace spanning at least two services** in Jaeger;
it will not pass on old traces from a previous request. Localhost port forwards
are removed on exit. The result is saved as `smoke-result.json` in the build
folder. `--timeout SECONDS` controls the trace wait (default 120).
