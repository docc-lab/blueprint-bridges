# Reproducing the paper's Social Network results

This guide reproduces the load sweeps behind the Social Network latency and throughput results of
the arXiv paper (December 2026). One command runs the whole sweep for one tracing variant. The
sweep uses the same build, deployment, workload, measurement protocol and stop rules as the
original campaign, on the same hardware.

| Variant | Tracing |
|---|---|
| `nt` | none (the baseline) |
| `v` | vanilla OpenTelemetry |
| `pb` | path bridge (P-Bridge) |
| `cgpb` | call-graph bridge (CG-Bridge) |
| `sb` | structural bridge (S-Bridge) |

## What you need

* **The reference cluster:** ten CloudLab **c220g5** nodes named `node-0` to `node-9`, running
  Kubernetes with `node-0` as the control plane. `node-0` also runs the load generator and the
  sweep; `node-9` holds Jaeger and Elasticsearch. The placement and CPU sizes are those of this
  cluster and are not adapted: the script checks the nodes and refuses to run elsewhere. (To run
  the benchmarks on other hardware, use the deploy scripts without `--paper`; see
  [Deploying the benchmark applications](deploying.md#any-cluster-size). The numbers will not be
  comparable.)
* **The cluster set up with** [`utils/setup_environment.sh`](cluster_setup.md), including SSD
  database storage (the default). Every node needs an SSD; see
  [Check database storage](cluster_setup.md#check-database-storage-before-performance-experiments).
* **Passwordless SSH and sudo** from `node-0` to `node-1` … `node-9`. The sweep samples CPU,
  scheduler and Redis counters on the workers.
* **Time:** about 9 minutes per load point, because every point starts from a fresh deployment.
  A variant takes 1.5 to 2 hours (10 to 12 points); all five take 8 to 10 hours.
* **An otherwise idle cluster.** The sweep owns the Kubernetes namespace `dsb-ssd-ramp` and the
  NodePort 23231, and tears the namespace down at every point. Run one variant at a time.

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
   * SSH and sudo reach every worker;
   * storage is in SSD mode and wrk2 is installed;
   * nothing else is running in `dsb-ssd-ramp`, and the results directory is new.
2. **Builds** the variant with the paper's settings:
   `utils/build_deploy_dsb.sh -s docker_<kind>_es_bd -n <kind>_repro --extra repro --paper`. The
   images go to the cluster registry; nothing is deployed yet. `--paper` is described in
   [The paper configuration](deploying.md#the-paper-configuration). Its manifests are identical to
   the campaign's, apart from names, image digests and the NodePort.
3. **Creates the results directory:**
   * the campaign controller, in `state/`;
   * the variant description, `state/variant.json`;
   * the protocol, `protocol.json`;
   * `reproduction.json`, with the git commit, whether the working tree had changes, and the wrk
     version.
4. **Prepares** the manifests: pins every image by digest, and sets the namespace and the NodePort.
5. **Sweeps** the offered load upwards in 200 req/s steps: from 2,000 req/s for `nt`, from 1,600
   for the traced variants. It stops when a stop rule fires (below).

Options:

* `--build-collector` also builds the collector base image. It is needed once on a fresh cluster,
  so add it to the first variant you run.
* `--rates 1600,2400,3200` measures selected loads only.
* `--resume` continues an interrupted sweep; see [Interruptions](#interruptions).
* `--skip-build` reuses an earlier build of the same variant.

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
| 3,600 | 378 / 192 / 2,360 (stopped) | 858 / 517 / 4,340 (stopped) | |

`cgpb` and `sb`, and the rest of `pb`, are added when their sweeps finish. The full tables, with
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
| `this is not the reference cluster` | Node names, readiness or CPU counts differ from ten c220g5 nodes. The paper configuration is not adapted to other hardware. |
| `namespace dsb-ssd-ramp has pods` | Another sweep is running. Wait for it; the sweep tears the namespace down at every point. |
| `no passwordless SSH + sudo to node-N` | Set up SSH keys from `node-0` to the workers and passwordless sudo there. |
| `storage mode is off` | Setup was run with `--storage off`. Rerun `utils/setup_environment.sh --storage ssd` on a cluster with SSDs. |
| `build failed` | See `logs/build.log`. If the collector image is missing from the registry (a fresh cluster), rerun with `--build-collector`. |
| SSD preflight: less than 10 GiB free | Elasticsearch leaves 5–7 GB per traced point on `node-9`. Old data is archived automatically at every deploy. If the SSD is still full, other data is using it. |
| `sdk discovery` assertion | A traced service did not fetch its checkpoint configuration from the collector. Check the collector pods' logs in the point's `logs/`. |

The controllers and their history are in
[`docs/experiments/2026-12-10-campaign-scripts`](../experiments/2026-12-10-campaign-scripts).
