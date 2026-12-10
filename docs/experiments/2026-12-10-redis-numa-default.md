# Default Redis NUMA placement — 10 December 2026

The default Redis NUMA policy restricted each Redis instance to one NUMA node
on its respective host at startup. The monitored home-timeline Redis showed no
cross-node execution or page migration in the measured trials. It did **not**
eliminate every latency problem: the second
fresh trial reached **9.12 seconds p99 with 600 HTTP errors**, while Redis migrated
zero pages. That failure coincided with a URL-shortening MongoDB stall and an HDD
write-completion stall. Packet captures shared that HDD and are a possible source
of interference. The exact trigger remains unresolved.

## Change under test

Commit `2006bd4b` makes generated Redis containers select one available NUMA node
at startup. The launcher intersects that node's CPUs with the container's allowed
CPU set and checks that the node is in its allowed memory-node set. `taskset` runs
before Redis initialization, so CPU affinity is already in effect when Redis
loads data or creates user-space helper threads. The official entrypoint still
drops privileges; Redis remains PID 1.

The policy permits scheduling among cores on the selected NUMA node. It does not
reserve cores or impose a hard memory-binding policy. The default allocator uses
first-touch locality, with possible fallback under memory pressure. Kernel-managed
`iou-sqp` workers retain their wider CPU mask. This policy currently applies only
to Redis, as requested.

This is stronger startup coverage than setting only Redis's `server-cpulist`:
[Redis 8.6.10 applies that option after loading its database](https://github.com/redis/redis/blob/8.6.10/src/server.c#L7460).
The launcher also sets that native option so the main-thread policy is visible
through `CONFIG GET`.

Usage, the `BLUEPRINT_REDIS_NUMA_NODE=off` comparison switch, explicit node
selection and image requirements are in the
[deployment guide](../manual/deploying.md#redis-numa-placement).

## Validation and protocol

* The normal one-shot Social Network build generated the manifests, reusing the
  original application image tags. The experiment then pinned the same image
  digests as the earlier investigation and deployed into `dsb-numadefault`.
* Comparing normalized manifests found only the Redis startup policy, namespace
  and generated annotations changed. The 22-pod layout, application settings,
  resource quotas and image contents match the earlier baseline.
* All three Redis instances received the default policy, selecting CPUs
  `0-9,20-29` on NUMA node 0 of their respective hosts. No manual affinity
  adjustment was made after deployment.
* Each fresh trial recreates the application, seeds and prefills the same fixture, warms
  for 30 seconds at 2,000 requests/s, then measures for 120 seconds in the initial
  pair, or 180 seconds in the RAM-capture follow-ups. The original
  generator uses 200 connections, 20 threads and workload seed 1001. Redis
  snapshots are disabled, as in the earlier comparison.
* Instrumentation matches the final earlier controls: 192-byte packet snapshots,
  application/kernel counters, Redis CPU placement and hardware counters, and the
  migration tracepoint on home-timeline Redis. Follow-ups put full packet captures
  in RAM and copy them after the workload finishes. Successful HTTP traffic is decoded FIFO; the failed
  trial uses wrk latency because the decoder rejects HTTP 500 responses. These
  are no-tracing Social Network trials, not the full paper campaign.
* Go tests passed with the minimum supported Go 1.23.6. Fifteen subcases cover
  configuration, explicit opt-out, allowed CPU/memory intersections and rejection
  of unavailable nodes. Container checks used the actual Kompose-generated args;
  they verified automatic and explicit selection, a restricted memory-node set,
  opt-out, startup failure for an unavailable node, UID 999 and Redis as PID 1.

## Results

| Trial | Storage / capture | State | p99 | Maximum | HTTP errors | Home Redis NUMA pages migrated |
|---|---|---|---:|---:|---:|---:|
| `fresh2000-numa-r1` | Original database media; captures on disk | Fresh | 35.04 ms | 55.81 ms | 0 | 0 |
| `fresh2000-numa-r2` | Original database media; captures on disk | Fresh | **9,120 ms** | **9,690 ms** | **600** | **0** |
| `sameprocess-ramcapture-r1` | Same databases; captures in RAM | Continues r2 state/processes | 37.82 ms | 78.72 ms | 0 | 0 |
| `fresh2000-numa-ram-r3` | Original database media; captures in RAM | Fresh | 29.60 ms | 80.51 ms | 0 | 0 |
| `fresh2000-numa-ssd-r1` | All MongoDB data on SSD; captures in RAM | Fresh | 40.51 ms | 60.64 ms | 0 | 0 |

The failed trial is retained in all aggregate results. The original three-trial
sequence stopped when the strict HTTP-success decoder encountered a 500 response;
that was an analysis limitation, not a reason to discard the run. Its wrk latency
and error counts, MongoDB request/reply timings, application logs and kernel
counters remain valid independent measurements. No HTTP wire percentile is
reported for that trial.

![NUMA default trials, including the failure and storage controls](assets/2026-12-10-redis-numa-default/numa-default-comparison.png)

The CPU panel divides before/after Redis main-thread CPU counter deltas by the
workload duration. Snapshots bracket measurement and capture collection, so these
are approximate active-run CPU values; latency comes directly from wrk.

The historical comparison uses only original-start, 200-connection runs. It
excludes the spread-start and 800-connection experiments. Earlier single-core
controls pinned only the home-timeline Redis main thread; the new default applies
to all three Redis instances and their user-space helpers. This is an operational
validation of the proposed default, not an isolation of every difference between
single-core and whole-NUMA-node affinity.

## The second trial's storage stall

The strongest evidence is independent of the HTTP decoder:

* URL-shortening MongoDB logged 1,877 slow inserts, up to **9,787 ms**. Its packet
  capture contained 1,878 operations over 100 ms and a maximum round trip of
  **9,791 ms**. Post and user-timeline MongoDB maximum round trips were 56 and
  61 ms, respectively.
* On node 2, the HDD's completed-write count stayed at 338,564 from the sample at
  16:09:07.982 UTC through 16:09:13.096 UTC. The next sample at 16:09:13.740 showed
  completed writes again; the queued MongoDB operations completed around
  16:09:13.779. These are sampled counters, not per-I/O tracing: they establish
  a completion stall, not which exact I/O caused it.
* Node 2 showed substantial I/O pressure during that interval. The SSD kept
  completing writes. There were no benchmark-pod TCP retransmission timeouts,
  NIC receive misses, major page faults, swapping or Redis NUMA page migrations.
  The longest observed Go GC stop-the-world interval was 1.538 ms.
* URL MongoDB accumulated about 1,707 ms in its cgroup throttled-time counter
  in the sampling intervals around the release. There was no observed throttling during
  the preceding multi-second wait. That timing does not support CPU quota as the
  initiating cause of this episode.
* All application pods remained running, with no restarts. Redis snapshots were
  disabled. No kernel disk-error/reset message explained the event.

![MongoDB latency and disk completion stall](assets/2026-12-10-redis-numa-default/storage-episode.png)

Docker inspection confirmed `/data/db` was an anonymous volume beneath
`/var/lib/docker/volumes`. That directory and our on-disk packet captures shared
node 2's HDD. Capturing there was a measurement-design mistake: even modest
sequential writes can interfere with database I/O on the same physical device.
The experiment did not trace individual block requests, so capture writes,
MongoDB checkpoint/journal work and other activity have not been causally
separated. Moving captures to RAM removes that source of disk traffic; one clean
follow-up alone cannot prove which activity triggered the failure. The fresh RAM
repeat also completed without errors, at 29.60 ms p99. It retains the original
database media. Both RAM runs use full captures and a 180-second duration, versus
192-byte snapshots and 120 seconds in the first pair; this is not a single-variable
randomized test of capture placement.

The clean same-process RAM follow-up lasted 180 seconds and had no HTTP/socket
errors, benchmark-pod TCP timeouts, NIC misses or pod quota throttling. Its HTTP
wire p99 was 37.61 ms, consistent with wrk's 37.82 ms. It used growing state and a
later time window, so it is not a fresh randomized A/B comparison.

## Physical storage inventory and experiment implications

Every node has a 480 GB Intel SSD (`INTEL SSDSC2BB480G7K`, displayed as 447.1 GiB)
and a nominal 1.2 TB HDD. The HDD models are `ST1200MM0088`, except nodes 0 and 7,
which have `AL14SEB120N`.

| Nodes | Root filesystem | `/storage`, Docker and kubelet |
|---|---|---|
| 0–7 and 9 | SSD, `/dev/sda3` | HDD, `/dev/sdb` → LVM `emulab/k8s` |
| 8 | HDD, `/dev/sda3` | SSD, `/dev/sdb` → LVM `emulab/k8s` |

The provisioner's `/local/repository/setup-disk-space.sh` selects unused devices
without testing `ROTA`, creates the LVM storage filesystem, then bind-mounts its
`docker` and `kubelet` subdirectories into `/var/lib`. This explains the observed
layout; it is outside Blueprint's environment installer. Database media were
therefore inconsistent even within this cluster: URL, post, social and user-
timeline MongoDB used HDDs; user MongoDB on node 8 used SSD.

SSD-backed database storage is an appropriate baseline for these latency-sensitive
online workloads. [AWS distinguishes transactional SSD workloads from throughput-oriented HDD workloads](https://aws.amazon.com/ebs/volume-types/),
and [Azure excludes transactional databases from appropriate HDD uses](https://learn.microsoft.com/en-us/azure/virtual-machines/disks-types).
Local SSD measurements still differ from network-attached cloud storage. These
observations do not determine which storage the original paper experiments used.

## SSD-backed follow-up

The SSD trial recreated all five MongoDB data/config directories on known SSD
paths. Nodes 2, 3, 4 and 5 used fresh `/var/tmp/blueprint-numa-ssd-r1/…`
directories on their SSD root filesystems. Node 8 used a fresh directory under
`/storage/blueprint-numa-ssd-r1/…`, which is already SSD-backed. Before seeding,
the controller resolved every data mount through `findmnt` and `lsblk` and
required `ROTA=0` for every device in its ancestry.

Only MongoDB data/config mounts changed from the fresh RAM-capture control.
Images, CPUs, service placement, NUMA policy, fixture, workload seed, 30-second
warmup, 180-second measurement and RAM capture settings remained the same.
The root filesystems identify as ext3 (served by the ext4 kernel driver), while
the original `/storage` filesystem is ext4. This is a validation of a new storage
configuration, not a clean isolation of media type from filesystem differences.

The trial completed at **1,998.26 requests/s**, **40.51 ms p99**, and **60.64 ms
maximum**, with **zero HTTP or socket errors**. Its p99 is higher than the fresh
HDD/RAM-capture control's 29.60 ms; this single comparison does not demonstrate a
latency speedup or establish that SSD alone cured the prior event.

The SSD run had zero monitored Redis NUMA page migrations, zero packet-capture
drops, zero NIC receive misses, zero benchmark-pod TCP timeouts and zero pod CPU
throttling. Its decoded HTTP wire p99 was 40.34 ms; maximum Go
stop-the-world time was 3.863 ms. The captured MongoDB
operations had no round trips over 100 ms.

These are experiment-specific hostPath mounts. The live `dsb-numadefault`
deployment uses them, but the generic compiler and environment installer do not
yet choose or relocate database storage. The rest of the runtime keeps its
existing placement. Making SSD placement portable and explicit in the normal
Social Network and Hotel Reservation runners is follow-up work before the paper
campaign. Fresh SSD trials need fresh data paths; reapplying these same manifests
would retain the existing database contents.

Follow-up: the standard runners now implement [verified SSD data placement](../manual/deploying.md#ssd-database-and-trace-storage)
with per-pod data directories. The paragraph above records the experimental
configuration used for these measurements; its fixed hostPath lifecycle differs
from the subsequent default.


## Artifacts

Raw results, generated manifests, runtime verification and analysis scripts:
`/storage/tomislav/numadefault-20261210T1550Z`.

The [trial CSV](assets/2026-12-10-redis-numa-default/trials.csv),
[trial JSON](assets/2026-12-10-redis-numa-default/trials.json),
[storage inventory](assets/2026-12-10-redis-numa-default/storage-inventory.json),
[SSD mount checks](assets/2026-12-10-redis-numa-default/ssd-storage-verification.json)
and figures are checked in. A compact `reproduction.tar.gz` at the raw-result
root includes scripts, manifests, counters, logs and decoded timings; it excludes
the large packet captures, which remain there separately. RAM capture copies
were verified against the persistent files before the temporary RAM files were
removed. No diagnostic load, sampler or packet-capture process is left running.

The earlier investigation, including the 910 ms migration episode, is documented
[separately](2026-12-10-social-network-latency.md). Neither study establishes that
all possible latency outliers are eliminated. Tracing variants, longer runs,
near-capacity loads and the realistic Hotel Reservation fixture still require
separate validation.
