# Reproducing our results

This guide reruns every Social Network experiment of December 2026: the load sweeps behind the
arXiv paper's latency and throughput results, and the investigations that shaped their protocol.
The paper's sweeps take one command per tracing variant, with the same build, deployment,
workload, measurement protocol and stop rules as the original runs, on the same hardware.

## Every run, and how to rerun it

| Run | Report | How to rerun |
|---|---|---|
| **Poisson load sweeps:** `nt`, `v`, `pb`, `cgpb`, `sb` (the paper's results) | [campaign report](../experiments/2026-12-10-socialnet-ssd-ramp.md) | [`reproduce.sh <kind>`](#run-it) |
| Fixed-interval load sweep, `nt` | [campaign report](../experiments/2026-12-10-socialnet-ssd-ramp.md) | [`reproduce.sh nt --arrivals fixed`](#the-fixed-interval-sweep) |
| Latency-spike diagnosis | [latency investigation](../experiments/2026-12-10-social-network-latency.md) | [investigation steps](#the-investigations) |
| Redis NUMA default and storage stall | [NUMA report](../experiments/2026-12-10-redis-numa-default.md) | [investigation steps](#the-investigations) |
| SSD storage default: deploy and lifecycle checks | [SSD report](../experiments/2026-12-10-ssd-default.md) | [investigation steps](#the-investigations) |

Without the reference hardware, any of the load sweeps can run on another cluster with the same
settings and protocol, fitted to that cluster: see [On another cluster](#on-another-cluster).

The tracing variants:

| Variant | Tracing |
|---|---|
| `nt` | none (the baseline) |
| `v` | vanilla OpenTelemetry |
| `pb` | path bridge (P-Bridge) |
| `cgpb` | call-graph bridge (CG-Bridge) |
| `sb` | structural bridge (S-Bridge) |

## Getting the cluster

All runs used one CloudLab experiment, instantiated from CloudLab's Kubernetes profile (source:
<https://gitlab.flux.utah.edu/johnsond/k8s-profile>, commit `451468d`). The profile installs
Kubernetes with Kubespray. Our parameters, with every other parameter left at its default:

| Parameter | Value |
|---|---|
| Number of nodes (`nodeCount`) | 10 |
| Hardware type (`nodeType`) | `c220g5` (CloudLab Wisconsin) |
| Disk image (`diskImage`) | `emulab-ops//UBUNTU22-64-STD` (Ubuntu 22.04) |
| Kubespray version (`kubesprayVersion`) | `release-2.25` (installed Kubernetes v1.29.10) |
| Container manager (`containerManager`) | `docker` |
| Network plugin (`kubeNetworkPlugin`) | `calico` |
| Kube-proxy mode (`kubeProxyMode`) | `ipvs` |
| Local registry (`doLocalRegistry`) | on (at `10.10.1.1:30000`) |
| MetalLB (`kubeDoMetalLB`), NFS (`doNFS`) | on, on |
| Kubernetes on all workers (`kubeAllWorkers`) | off (`node-0` is the control plane) |

When the profile reports setup complete, clone this repository into your home directory on
`node-0` and run [`utils/setup_environment.sh`](cluster_setup.md) with its defaults. It installs
the toolchain and DeathStarBench, builds wrk2 with Poisson arrivals as default, and puts database
storage on verified SSDs.

## What you need

* **The reference cluster:** ten CloudLab **c220g5** nodes named `node-0` to `node-9`, running
  Kubernetes with `node-0` as the control plane. `node-0` also runs the load generator and the
  sweep; `node-9` holds Jaeger and Elasticsearch. The placement and CPU sizes are those of this
  cluster and are not adapted: the script checks the nodes and refuses to run elsewhere. (To run
  the benchmarks on other hardware, use the deploy scripts without `--paper`; see
  [Deploying the benchmark applications](deploying.md#any-cluster-size). The numbers will not be
  comparable.)
* **The cluster set up as in [Getting the cluster](#getting-the-cluster),** including SSD
  database storage (the default). Every node needs an SSD; see
  [Check database storage](cluster_setup.md#check-database-storage-before-performance-experiments).
* **Passwordless SSH and sudo** from `node-0` to every node, itself included. The sweep samples
  CPU, scheduler and Redis counters on the workers and captures the load generator's traffic on
  the head.
* **`perf` on every worker and `tcpdump` on the head.** `setup_environment.sh` installs neither.
  Add `--install-tools` to the first run and the script installs both with apt
  (`linux-tools-$(uname -r)` and `tcpdump`) on every node.
* **Time:** about 9 minutes per load point, because every point starts from a fresh deployment.
  A variant takes 1.5 to 2 hours (10 to 12 points); all five take 8 to 10 hours.
* **An otherwise idle cluster.** The sweep owns the Kubernetes namespace `dsb-ssd-ramp` and the
  NodePort 23231, and tears the namespace down at every point. Run one variant at a time.
  Leftover Blueprint deployments are removed for you (see the checks below); anything else that
  requests CPU stops the run, because it would compete with the measurement.

## Run it

From the repository root on `node-0`:

```sh
docs/experiments/2026-12-10-campaign-scripts/reproduce.sh v ~/repro/v
```

Run it inside `tmux` or `screen`, since it takes hours. Use a new results directory for every
run; the script refuses to write into an existing one. To run all five variants back to back:

```sh
for kind in nt v pb cgpb sb; do
  docs/experiments/2026-12-10-campaign-scripts/reproduce.sh $kind ~/repro/$kind || break
done
```

The script does the following:

1. **Checks** the cluster before changing anything:
   * `node-0` … `node-9` are present and Ready, and the workers have 40 CPUs each;
   * SSH and sudo reach every node, `perf` is on every worker and `tcpdump` on the head;
   * storage is in SSD mode and wrk2 is installed;
   * the results directory holds no measurements. A directory from an attempt that stopped
     before measuring anything (a failed check, rehearsal, build or first deployment) is reused:
     repeat the same command. Its point directories are moved to `earlier-attempts/`;
   * the cluster is free. Leftover Blueprint deployments are removed: an earlier one-shot
     deployment in `default`, or a sweep in any namespace that finished, failed or has been idle
     for an hour. Their full definitions are saved first to `<results-dir>/logs/removed/`, so
     `kubectl apply -f` on that file brings them back (without their data). The run stops instead
     if a sweep may still be running (its pods or its progress note are under an hour old), or if
     any non-Blueprint workload requests CPU. Nothing else is touched: not the registry, NFS,
     dashboards or other people's workloads, and no namespace is deleted.
     (`utils/cluster_cleanup.py --target dsb-ssd-ramp --check-only` shows what would happen.)
2. **Describes the cluster and rehearses** the sweep. Each node's network interface is the one
   carrying its Kubernetes address; it is recorded in `state/variant.json`, and NIC counters are
   read from it. Then every kind of node command the sweep runs is run once on every node:
   passwordless sudo, NIC counters, both samplers, the pod cgroup layout and pod process lookup,
   `perf` counters and the page-migration tracepoint on the workers, and the packet capture on
   the head. The rehearsal takes under a minute and changes nothing a sweep uses. A failure names
   the node, the check, the command and its error (all checks: `rehearsal.json`), before
   anything is built or deployed.
3. **Builds** the variant with the paper's settings:
   `utils/build_deploy_dsb.sh -s docker_<kind>_es_bd -n <kind>_repro --extra repro --paper`. The
   images go to the cluster registry; nothing is deployed yet. `--paper` is described in
   [The paper configuration](deploying.md#the-paper-configuration). Its manifests are identical to
   the campaign's, apart from names, image digests and the NodePort.
4. **Completes the results directory:**
   * the campaign controller, in `state/`;
   * the variant description, `state/variant.json` (on another cluster, where the build placed
     the collectors is added now);
   * the protocol, `protocol.json`;
   * `reproduction.json`, with the git commit, whether the working tree had changes, and the wrk
     version.
5. **Prepares** the manifests: pins every image by digest, and sets the namespace and the NodePort.
6. **Sweeps** the offered load upwards in 200 req/s steps: from 2,000 req/s for `nt`, from 1,600
   for the traced variants. It stops when a stop rule fires (below).

Options:

* `--build-collector` also builds the collector base image. It is needed once on a fresh cluster,
  so add it to the first variant you run.
* `--rates 1600,2400,3200` measures selected loads only.
* `--resume` continues an interrupted sweep; see [Interruptions](#interruptions).
* `--skip-build` reuses the images of an earlier build of the same variant: the newest image tag
  under which all of the variant's images are on this machine and in the registry (checked before
  anything else; the run stops if there is none). The manifests are regenerated from the current
  checkout with that tag, which takes a few minutes instead of a full image build.
* `--arrivals fixed` uses wrk2's fixed schedule instead of Poisson arrivals; see
  [The fixed-interval sweep](#the-fixed-interval-sweep).
* `--install-tools` installs `perf` and `tcpdump` on every node.
* `--no-cleanup` stops if leftover Blueprint deployments are found, instead of removing them.
* `--any-cluster` runs on a cluster other than the reference one; see
  [On another cluster](#on-another-cluster).

**Same code as the campaign.** `--paper` builds from the current checkout. Between the commits the
campaigns ran at and the current one, the code that goes into the images changed only in source
comments, so a reproduction runs the same programs.

## What happens at each load point

| Step | Detail |
|---|---|
| Fresh deployment | Everything in the namespace is deleted and redeployed. For traced variants, old SSD data directories (mostly Elasticsearch's) are first moved, never deleted, to `/storage/$USER/ssd-archive` on each worker. |
| Checks | Rollout readiness, SSD backing of every database, Redis NUMA affinity. For traced variants also: every SDK has fetched its checkpoint configuration, and collectors run on `node-1` … `node-8` only. |
| Redis | RDB snapshots turned off on the three state caches |
| Seed | The Reed98 social graph: 962 users, 37,624 follow edges |
| Settle | 100 req/s for 30 s |
| Prefill | Posts until every posting user has at least 128 |
| Warmup | 30 s at the target rate |
| Measurement | 180 s at the target rate: wrk2, 200 connections, 20 threads, seed 1001, Poisson arrivals (`-D exp`), compose-post workload |

Seeding, settle and prefill use wrk2's fixed schedule, as in the campaign; warmup and measurement
use Poisson arrivals. [Fixed vs. Poisson](../experiments/2026-12-10-socialnet-ssd-ramp.md)
explains why the measured phases must be Poisson.

**Stop rules.** The sweep ends after the first point that:

* completes less than 85% of the offered load;
* has more than 1% HTTP errors;
* has a pod restarted or replaced during the point;
* (traced variants) has a p99 latency above 1 s.

## Results

```
~/repro/v/
  v-results.json        one entry per measured point
  v-stop.json           which point ended the sweep, and why
  status.json           current stage (deploy, seed, prefill, ready, ...) or the error
  reproduction.json     commit, wrk version, rates
  v-01600/              one directory per load point
    rate-01600/result.json      the measurement
    rate-01600/...              wrk output, Redis, collector and host counters, logs, packet capture
    storage-verification.json, redis-startup-verification.json, sdk-discovery.json, ...
  logs/                 build, prepare and sweep logs
```

In `result.json`:

* `offered_rps` and `completed_rps`;
* `mean_ms`, `p50_ms` (the median), `p99_ms` and `max_ms`;
* `non_2xx_3xx` (HTTP errors) and `socket_errors`.

To produce the tables and figures, run this after the sweep:

```sh
python3 ~/repro/v/state/analyze_ramp.py
```

It writes `report/trials.csv`, `report/trials.json` and PNG/PDF figures into the results directory.
It does no smoothing or outlier removal. Do not run `export_report.py`: it copies a report into the
repository's own documentation assets.

## Comparing with the paper

Results of the original campaign (one run per point). Latencies are mean / median / p99 in ms.

| Offered req/s | `nt` | `v` | `pb` |
|---:|---:|---:|---:|
| 1,600 | | 6.23 / 5.95 / 11.47 | 6.50 / 6.21 / 11.97 |
| 2,000 | 6.09 / 5.75 / 11.83 | 6.43 / 6.06 / 12.52 | 6.73 / 6.34 / 13.14 |
| 2,400 | 6.48 / 6.01 / 13.40 | 6.90 / 6.39 / 14.50 | 7.26 / 6.70 / 15.62 |
| 2,800 | 7.68 / 6.78 / 20.72 | 8.21 / 7.21 / 22.61 | 9.32 / 7.63 / 36.06 |
| 3,000 | 9.33 / 7.47 / 38.30 | 11.09 / 8.24 / 53.47 | 13.36 / 8.69 / 83.90 |
| 3,200 | 14.24 / 10.02 / 69.82 | 19.84 / 12.14 / 120.64 | 25.82 / 14.69 / 160.26 |
| 3,400 | 74.32 / 35.58 / 605 | 113.24 / 62.49 / 709 | 61.98 / 33.28 / 441 |
| 3,600 | 378 / 192 / 2,360 (stopped) | 858 / 517 / 4,340 (stopped) | 1,315 / 934 / 5,570 (stopped) |

Highest completed throughput: `nt` 3,577, `v` 3,555, `pb` 3,547 req/s, all at 3,600 offered. Each
sweep stopped on its latency rule while still completing about 99% of the load, so these are not
the variants' ceilings. `cgpb` and `sb` are added when their sweeps finish. The full tables, with
throughput and errors, are in the
[campaign report](../experiments/2026-12-10-socialnet-ssd-ramp.md).

What to expect from a faithful reproduction:

* **Below about 2,800 req/s,** mean and median should be within a few percent of these. Latency is
  stable there, and the differences between variants (about 6% from `nt` to `v`, 4–5% from `v` to
  `pb`) are larger than the run-to-run spread.
* **From the knee (about 2,800–3,000 req/s) on,** p99 and max vary much more between fresh
  deployments, and at saturation (3,400–3,600 req/s) one run can land on either side of another
  variant. Repeat those points (`--rates`, a new results directory each time) before comparing
  variants there.
* **Saturation** comes from the home-timeline Redis, whose main thread reaches one full core at
  3,400–3,600 req/s in every variant. `redis-*-after.txt` in each point shows it.

To confirm a run used the paper's configuration, check `reproduction.json` (`git_dirty` should be
false) and the per-point evidence: `storage-verification.json`, `redis-startup-verification.json`,
`redis-config.json` and, for traced variants, `sdk-discovery.json`.

## On another cluster

On a cluster that is not ten c220g5 nodes, add `--any-cluster`:

```sh
docs/experiments/2026-12-10-campaign-scripts/reproduce.sh v ~/repro/v --any-cluster --install-tools
```

Everything that defines the experiment stays the same:

* the build settings: tracing variants, collector, checkpoint distances, reverse trusses, GC;
* the service runtime settings and the real-work trace-store settings;
* Redis snapshots off;
* the protocol at each load point;
* the stop rules and the results layout.

What adapts to the cluster:

| | Reference cluster | `--any-cluster` |
|---|---|---|
| Build | `--paper` | `--paper --adapt` ([what it fits](deploying.md#the-paper-configuration)), build name `<kind>_adapt` |
| Placement and CPU | as written for ten c220g5 nodes | fitted to the nodes Kubernetes reports, scaled by one common factor, calling services kept apart |
| Jaeger, Elasticsearch | 24 and 8 CPUs, 4 GB heap | the fitted CPU, heap from the smallest node |
| Service `GOMAXPROCS` | 8 | each service's CPU limit, rounded up |
| Nodes | `node-0` … `node-9` | any names and number. The head is the node at the registry's address (`BLUEPRINT_REGISTRY`, default `10.10.1.1`), or this machine; the workers are every other Ready node. |
| Collectors | `node-1` … `node-8` | every node that runs an application service |
| Head packet capture | interface `vxlan.calico` | `vxlan.calico` if present, else `any` |
| NIC counters | the interface carrying each node's Kubernetes address (`enp94s0f1` on the reference cluster) | the same, discovered per node |
| Storage | verified SSD, required | SSD if set up, otherwise allowed off with a warning |

Requirements are otherwise the same: the head runs this script with `kubectl`, SSH and sudo reach
every node, and the cluster runs nothing else. The cluster discovered, and each node's allocatable
CPU and memory, are recorded in `state/variant.json` and `reproduction.json`.

**Reading the results.** The variants are measured under identical conditions on the same cluster,
so the comparison between variants holds: overhead at each load and where each one saturates.
The absolute numbers are this cluster's: latencies, and the load at which the knee and saturation
come. Smaller nodes, fewer cores per service, and HDDs move all of them, so do not compare them
with the paper's tables. Start with `--rates` around the expected capacity: on a cluster with much
less CPU, saturation can come well below 1,600 req/s, the first default point for traced
variants.

**Status.** The adapted placement and manifests have been checked against a simulated cluster of
five 8-core workers, including the scheduler preflight; no complete sweep has run on another
cluster yet. The investigation scripts remain specific to the reference cluster.

## The fixed-interval sweep

Before the Poisson sweeps, `nt` was swept with wrk2's original fixed per-connection schedule. The
[campaign report](../experiments/2026-12-10-socialnet-ssd-ramp.md) shows how that schedule
phase-locks the connections into bursts, which is why the paper's sweeps use Poisson arrivals. To
rerun it:

```sh
docs/experiments/2026-12-10-campaign-scripts/reproduce.sh nt ~/repro/nt-fixed --arrivals fixed
```

It runs the same protocol as the Poisson sweeps, except for the arrival schedule during warmup and
measurement, at the original rates: 500, 1,000, 1,500 and 2,000 req/s, then 2,200 to 3,200 in steps
of 200. The original sweep ran in two parts, labelled `sweep-` and `fine-`; a reproduction runs the
same rates in one sweep, labelled `nt-`. Reference results (mean / median / p99 ms):

| req/s | 500 | 1,000 | 1,500 | 2,000 | 2,200 | 2,400 | 2,600 | 2,800 | 3,000 | 3,200 |
|---|---|---|---|---|---|---|---|---|---|---|
| mean | 16.62 | 15.44 | 16.11 | 23.85 | 23.09 | 18.78 | 18.69 | 16.04 | 23.75 | 19.40 |
| median | 16.96 | 15.85 | 16.38 | 23.34 | 22.62 | 18.69 | 18.91 | 16.14 | 23.84 | 18.72 |
| p99 | 28.05 | 26.09 | 28.27 | 40.10 | 39.58 | 35.65 | 34.17 | 29.49 | 46.27 | 48.74 |

Latency here does not rise steadily with load. It depends on how the fixed schedule happens to
align the connections at each rate, so expect a reproduction to show the same pattern.

## The investigations

Three investigations came before the sweeps, and their findings set the sweeps' protocol: Redis
NUMA placement, SSD database storage, warmup, and Redis snapshots off. Their scripts are in
[`docs/experiments/2026-12-10-campaign-scripts/investigations`](../experiments/2026-12-10-campaign-scripts/investigations).
Unlike the sweeps, they are sequences of single diagnostic trials at 2,000 req/s with heavy
instrumentation: packet captures, perf counters and scheduler samplers. They have no single-command
driver. The scripts were copied from the runs with only their paths generalised and wrk2's fixed
schedule made explicit, and have not been rerun since.

**Common setup.** On the [cluster](#getting-the-cluster), from the repository root:

```sh
source .venv/bin/activate
utils/build_deploy_dsb.sh -s docker_nt_es_bd -n diag_repro --extra repro --paper
```

These flags are the same as the investigations' builds; they ran before SSD storage was the
default. Then create a new results directory per investigation:

```sh
NEW=~/repro/spikediag     # or ~/repro/numadefault
mkdir -p $NEW/state $NEW/logs
cp docs/experiments/2026-12-10-campaign-scripts/investigations/spikediag/* $NEW/state/   # or .../numadefault/*
echo '{"variant": "nt-es-bdrepro", "build": "build_diag_repro"}' > $NEW/state/variant.json
python3 $NEW/state/controller.py prepare
```

`prepare` pins the images and writes `manifest/`. Each trial is a `deploy` (fresh deployment, seed,
settle, prefill) followed by a `measure`. A trial looks like this:

```sh
python3 $NEW/state/controller.py deploy  --label fresh2000-r1 --redis-save off
python3 $NEW/state/controller.py measure --label fresh2000-r1 --rates 2000 --seconds 120 --point-warmup 30 --capture-snaplen 192
python3 $NEW/state/post.py fresh2000-r1
python3 $NEW/state/controller.py teardown    # after the last trial
```

The investigations use their own namespaces (`dsb-spikediag`, `dsb-numadefault`) and NodePort
23229. They still need the cluster to themselves: run nothing else at the same time.

**Latency-spike diagnosis** (`investigations/spikediag`):

Every deploy uses `--redis-save off`; `pin` trials add `--redis-cpu 8`, which pins the
home-timeline Redis to one CPU. Every measure of a `fresh2000` trial uses
`--rates 2000 --seconds 120 --point-warmup 30`. The remaining differences:

| Trials, in the order they ran | Measure options | Packet captures |
|---|---|---|
| `scout` | `--rates 500,1000,2000,3000,4000,5000,6000,7000,8000 --seconds 45`, no warmup | `--capture-snaplen 192` |
| `fresh2000-r1` | | `--capture-snaplen 192` |
| `fresh2000-c800-r1` | `--connections 800` | `--capture-snaplen 192` |
| `fresh2000-r2`, `fresh2000-stagger-r1` | `stagger`: spread-start wrk2 (below) | full HTTP and Redis (the default) |
| `fresh2000-pin-r1`, `fresh2000-pin-stagger-r1`, `fresh2000-stagger-r2` | run by `campaign.py` | full (the default) |
| `cross-original-1`, `cross-spread-1`, `cross-spread-2`, `cross-original-2` | run by `crossover.py` in `fresh2000-stagger-r2`'s deployment: 45 s periods alternating the original and the spread-start wrk2 | full (the default) |
| `fresh2000-short-r3`, `fresh2000-pin-short-r2` | run by `capture_control.py` | `--capture-snaplen 192`; also records Redis page migrations |

Each trial's `protocol.json` in the original results records its settings. `campaign.py`,
`crossover.py` and `capture_control.py` reproduce their trials exactly when run from
`$NEW/state`; the earlier trials were started by hand with the options above. This was an
evolving diagnosis, so the trials are not identically instrumented repetitions. The spread-start trials need a wrk2
built with `utils/wrk2/stagger-starts.patch`, placed at `$NEW/wrk-stagger/wrk`; see
[`utils/wrk2/README.md`](../../utils/wrk2/README.md). The analyses are `analyze.py`, `http_fifo.py`,
`http_path.py`, `redis_analyze.py`, `compare.py` and `plot.py`, all in `state/`.

**Redis NUMA default and storage stall** (`investigations/numadefault`):

| Trials | Sequence |
|---|---|
| `fresh2000-numa-r1`, `-r2` | `campaign.py`: deploy `--redis-save off`, measure `--rates 2000 --seconds 120 --point-warmup 30 --capture-snaplen 192` |
| `sameprocess-ramcapture-r1` | No new deployment: measure again in `fresh2000-numa-r2`'s processes, `--seconds 180 --point-warmup 30 --capture-snaplen 0`, captures held in RAM |
| `fresh2000-numa-ram-r3` | `ram_control.py`: as above, from a fresh deployment |
| `fresh2000-numa-ssd-r1` | `ssd_control.py`: as `-ram-r3`, with databases on SSD and their backing verified |

The analyses are `analyze.py`, `storage_episode.py`, `compare_defaults.py` (which needs the
spike-diagnosis results; set `SPIKEDIAG_ROOT`) and `redis_analyze.py`.

**What cannot be repeated deliberately.** The NUMA trials `fresh2000-numa-r1` and `-r2`, and all
the spike-diagnosis trials, ran before SSD storage was verified. Their databases were in the
container layer, on whatever disk each node's Docker happened to use; the second NUMA trial's
stall came from that. `setup_environment.sh` now places that storage deliberately, and `--paper`
builds deploy databases on verified SSDs, so a rerun of these trials runs with SSD storage, the
configuration of `fresh2000-numa-ssd-r1`. That is the configuration the reports recommend.

**SSD storage default** (`investigations/ssd-default`). These are functional checks, not
measurements:

* `utils/setup_environment.sh` labels and verifies each node's SSD;
* the deploy scripts run the storage preflight and verification at every deploy;
* `lifecycle.py` checks that a MongoDB container restart keeps its data, that a replacement pod
  starts empty, and that an HDD-backed directory is refused.

To repeat them, deploy either application with its deploy script and read the evidence files the
[deploy guide](deploying.md#ssd-database-and-trace-storage) lists. For the lifecycle check, copy
`investigations/ssd-default` to a new directory, then run:

```sh
kubectl create namespace ssd-storage-test
kubectl apply -f store-smoke/mongo-root.yaml     # MongoDB on node-2's SSD
python3 lifecycle.py
kubectl delete namespace ssd-storage-test
```

The negative check marks a directory on `node-2`'s `/storage`, which on a c220g5 is the HDD, as if
it were prepared, then checks that the pod's own init container refuses it. It removes the marker
afterwards.

## Interruptions

If a sweep stops partway (a failure, a reboot, Ctrl-C), `status.json` says where. Completed points
are kept. To continue:

1. Move the incomplete point's directory aside, for example
   `mv ~/repro/v/v-03000 ~/repro/v/aborted-v-03000`. The runner refuses to reuse an incomplete
   point, and nothing is deleted.
2. Run the same command with `--resume`. Points measured completely are reused, not repeated.

## Troubleshooting

| Message | Cause and fix |
|---|---|
| `this is not the reference cluster` | Node names, readiness or CPU counts differ from ten c220g5 nodes. Use `--any-cluster` to run with settings fitted to this cluster. |
| `perf is missing on node-N`, `tcpdump is missing` | Rerun with `--install-tools`. |
| `the rehearsal failed` | A node lacks something the sweep uses; each failed check is listed with its node, command and error (all checks: `rehearsal.json`). Fix it on that node and repeat the same command; the directory is reused. Nothing was built or deployed. |
| `<dir> holds measurements` | Choose a new results directory, or `--resume` the sweep in it. |
| `other workloads requesting CPU` | Non-Blueprint pods outside the system namespaces request CPU (listed above the error). They would compete with the measurement; stop them, or move them off the cluster, and rerun. |
| `<namespace>: left alone, ... a sweep may be running there` | A sweep's pods or progress note are under an hour old. Wait for it to finish (it then marks itself finished and is removed automatically). If you know nothing is running there, `kubectl delete namespace <namespace>`. |
| Pods stay Pending, `Insufficient cpu` in `<point>/deploy-failure/events.txt` | A workload started after the build holds CPU on that node, so the plan no longer fits. `kubectl describe node <node>` lists every pod on it with its request; stop the newcomer and `--resume`. |
| `no passwordless SSH + sudo to node-N` | Set up SSH keys from `node-0` to the workers and passwordless sudo there. |
| `storage mode is off` | Setup was run with `--storage off`. Rerun `utils/setup_environment.sh --storage ssd` on a cluster with SSDs. |
| `--skip-build: nothing to reuse` | No earlier build of this variant has all its images on this machine and in the registry. Run without `--skip-build`. |
| `<image>: not on this machine, or not pushed` (in `logs/prepare.log`) | The build names an image that was never built or pushed. Rebuild without `--skip-build`. |
| `build failed` | See `logs/build.log`. If the collector image is missing from the registry (a fresh cluster), rerun with `--build-collector`. |
| SSD preflight: less than 10 GiB free | Elasticsearch leaves 5–7 GB per traced point on `node-9`. Old data is archived automatically at every deploy. If the SSD is still full, other data is using it. |
| `rollout status ... timed out`, `deploy failed` | A pod did not become ready. Its logs and description, and every pod's status and the events, are in the point's `deploy-failure/` directory. On another cluster, a slow Elasticsearch start is the usual cause; adapted builds wait up to 20 minutes for it. |
| `sdk discovery` assertion | A traced service did not fetch its checkpoint configuration from the collector. Check the collector pods' logs in the point's `logs/`. |

The controllers and their history are in
[`docs/experiments/2026-12-10-campaign-scripts`](../experiments/2026-12-10-campaign-scripts).
