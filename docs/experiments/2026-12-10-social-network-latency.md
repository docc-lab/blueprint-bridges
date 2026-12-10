# Social Network latency investigation — 10 December 2026

Redis CPU placement and automatic NUMA page migration explain a reproduced class
of spikes on this cluster. Pinning its main thread before seeding prevented that
behavior in the tested controls. Packet-loss evidence from the older cluster does
not explain these episodes. This does not establish the cause of every historical
outlier, or validate the full tracing and Hotel Reservation experiments.

## Question and scope

Do the unexplained Social Network p99 spikes on this cluster come from packet loss,
as some spikes did on the smaller November experiment cluster?

The current tests use the upstream-matching Social Network ComposePost workload,
without tracing. They establish a baseline before regenerating tracing comparisons
or running the larger Hotel Reservation workload. They are diagnostic trials, not
the five-repetition performance campaign from the paper.

## NUMA evidence and intervention

The home-timeline Redis container has a four-CPU quota, but its main thread is
allowed on all 40 logical CPUs across both sockets. A CPU quota limits execution
time; it does not assign cores. Linux automatic NUMA balancing is enabled. The
scheduler can move the thread between sockets, and the kernel can then migrate
pages toward the thread. The
[Linux 5.15 documentation](https://origin.kernel.org/doc/html/v5.15/admin-guide/sysctl/kernel.html#numa-balancing)
describes the deliberate page faults used to discover memory locality and their
potential overhead. We did not change this global kernel setting.
The trace identifies the reason for page migration; it does not identify the exact
scheduler decision that caused the first cross-socket thread move.

The strongest episode was `fresh2000-stagger-r2`, with a **910.34 ms p99**:

* Redis ran almost entirely on socket 0 for the first minute, then mostly on socket
  1. Sampling its CPU every 100 ms observed 44 socket transitions during the trial.
  The hardware counter recorded 955 CPU migrations, which also includes moves
  between cores on the same socket.
* Its resident pages started at approximately 872 MiB on NUMA node 0 and 13 MiB on
  node 1; they ended at 235 MiB and 1,479 MiB respectively.
* `numa_pages_migrated` increased by 1,018,272 pages: **3.884 GiB of cumulative
  migration**. This counts repeated moves of a page, not distinct dataset bytes.
* Redis incurred approximately 10.22 million page faults. Their rate rose to
  roughly 130,000–170,000/s during the socket transition, alongside per-second
  HTTP p99 values above one second. There were no major page faults or swap
  activity in this episode. Hardware counters put CPU frequency near 2.198 GHz.
* There were no measured application/storage TCP retransmission timeouts, NIC
  receive misses, or pod CPU-quota throttling during this episode.

![Latency, page faults and CPU socket during the NUMA episode](2026-12-10-social-network-latency/numa-and-latency.png)

After that run, we pinned the **same Redis process** to CPU 18 on socket 1, where
most of its heap now resided. Four 45-second runs, alternating original / spread /
spread / original generator starts, had p99 values of **42.85, 39.39, 41.18 and
45.25 ms**. The application state kept growing; we did not reset it for this
intervention. That recovery strengthens the placement explanation, although time
and workload history also changed between runs.

A separate fresh original-start run, `fresh2000-short-r3`, reproduced **395.77 ms
p99** with 192-byte packet snapshots instead of full captures. Redis accumulated
**5.745 GiB** of page migration. A kernel migration trace explicitly reported
`mode=MIGRATE_ASYNC reason=numa_misplaced`. This run additionally recorded migration
events, so its instrumentation differs from the earlier 910 ms episode. The
matching pinned control used the same instrumentation and capture size and gave
**25.33 ms p99**, a 42.59 ms maximum, and zero CPU or NUMA page migrations during
measurement. Across the three fresh pinned trials, p99 was 25.33–38.08 ms; the
other two still had isolated maxima of 125.95 and 137.73 ms. Placement did not make
every individual request identical.

Fresh controls pin only the home-timeline Redis main thread to CPU 8, on socket 0,
**before graph seeding and prefill**. Other Redis threads keep their normal
affinity. This is an affinity/locality control, not exclusive CPU reservation.
The first pinned run had no main-thread or NUMA page migrations during measurement,
used about 0.57 CPU, and averaged 2.197 GHz. Its p99 was 38.08 ms.

The first 284.93 ms outlier did not have the later CPU/NUMA telemetry. It would be
incorrect to retrospectively assign that particular run, or every old spike, to
NUMA migration solely because these later episodes were reproduced.

## Network and application observations

* A fresh 2,000 requests/s trial reproduced a 284.93 ms p99, while completing
  1,997.43 requests/s without HTTP or socket errors. Its fresh repeat had a
  40.10 ms p99. Both observations must be retained.
* The slow trial had no application/storage TCP retransmission timeouts, NIC
  receive misses, pod CPU throttling, major page faults, compaction stalls or swap
  activity. The largest recorded Go stop-the-world pause was 1.275 ms. These
  observations do not exclude concurrent GC work or every possible kernel delay.
* Matching 239,471 requests at the generator and front-end interfaces put 99.964%
  of the aggregate elapsed time of requests exceeding 150 ms inside the front end
  and its downstream application path. The difference between the two durations
  was 0.153 ms at p99, with a maximum of 4.127 ms. Clock offsets cancel in this
  duration comparison; it is not a one-way latency measurement.
* The home-timeline service sent 11,009 retransmitted segments and received 11,008
  DSACK indications during that trial. Its Redis interface observed 10,975
  duplicate data segments, typically about 32 ms after the originals. There were
  no loss-probe recoveries or retransmission timeouts in those two pod namespaces.
  These counters primarily describe redundant probes, not packets that never
  reached Redis. [RFC 8985](https://www.rfc-editor.org/rfc/rfc8985.pdf) explains why
  a duplicate acknowledgment can show that both the original and probe arrived.
* Redis's main thread used about 0.91 CPU in the slow trial and 0.71 CPU in its
  fast repeat, for essentially the same command count. Its used memory grew from
  approximately 854 MiB to 1.64 GiB during each two-minute trial. This is a growing
  workload even when each trial starts from a fresh deployment.
* The slow run had up to five HTTP requests outstanding on one connection.
  About 14.8% of requests in the steady interval waited for an earlier response;
  the p99 of that waiting-time estimate was 185 ms. This is an observation at the
  connection, not an application tracing measurement of service start.

Host-network SYN retries from other host processes are separate from the measured
application/storage socket counters. The claim above is not that every TCP counter
on every host was zero.

## Controls and interpretation

The fixed-rate generator starts each thread's connections 1 ms apart. A 2,000
requests/s run can therefore have 10 ms intervals containing zero to 69 requests,
despite averaging 20. An optional experiment spreads initial connection timers
across each thread's request period. It changes arrival shape; it is not smoothing
of the measured results.

The first spread-start run had a 45.06 ms p99, but the original configuration's
repeat was also fast at 40.10 ms. The spread-start repeat produced the 910.34 ms
NUMA episode. With Redis pinned before seeding, original and spread starts gave
38.08 and 37.89 ms respectively. The generator change is **not a standalone fix**.

| Trial | Starts / connections | Redis placement | p99 (ms) | Main-thread CPU cores | NUMA migration (GiB) |
|---|---|---|---:|---:|---:|
| `fresh2000-r1` | Original / 200 | Unrestricted | 284.93 | 0.906 | not collected |
| `fresh2000-r2` | Original / 200 | Unrestricted | 40.10 | 0.712 | 0.389 |
| `fresh2000-short-r3` | Original / 200 | Unrestricted | 395.77 | 0.895 | 5.745 |
| `fresh2000-stagger-r1` | Spread / 200 | Unrestricted | 45.06 | 0.741 | 0.401 |
| `fresh2000-stagger-r2` | Spread / 200 | Unrestricted | 910.34 | 0.796 | 3.884 |
| `fresh2000-c800-r1` | Original / 800 | Unrestricted | 88.64 | 0.623 | not collected |
| `fresh2000-pin-r1` | Original / 200 | CPU 8 | 38.08 | 0.568 | 0.000 |
| `fresh2000-pin-short-r2` | Original / 200 | CPU 8 | 25.33 | 0.563 | 0.000 |
| `fresh2000-pin-stagger-r1` | Spread / 200 | CPU 8 | 37.89 | 0.573 | 0.000 |

![Fresh deployment comparisons](2026-12-10-social-network-latency/controlled-comparison.png)

All fresh trials use 2,000 offered requests/s for 120 seconds after a 30-second
target-rate warmup. They completed approximately 1,993–1,999 requests/s, without
reported HTTP or socket errors. These are individual observations, not confidence
intervals. The raw summaries include capture settings, CPU use, migration counters
and hardware counters where collected. No outliers were removed or smoothed.
HTTP/Redis capture snapshots were 192 bytes in `fresh2000-r1` and the two trials
with `short` in their names; the other fresh trials used full snapshots. Only the
two `short` trials recorded the migration tracepoint. This is an evolving diagnostic
campaign, not nine identically instrumented repetitions.

## Practical change before producing paper graphs

Set stable placement before initializing data, and keep it consistent across all
tracing variants. Redis 8.6.10 in the pinned experiment image supports the native
startup option:

```sh
redis-server --server-cpulist 8
```

We verified this option in an isolated container using the same image digest:
`CONFIG GET server-cpulist` and `/proc/1/status` both reported CPU 8. The measured
controls used `taskset -pc 8 PID` before seeding; the native option itself has had a
startup smoke test, not another full performance campaign. Preserve any existing
Redis startup options when adding it to deployment arguments. Select the CPU from
the actual node's topology and allowed CPU set; CPU 8 is specific to this cluster.

The subsequent [default-placement implementation and validation](2026-12-10-redis-numa-default.md)
applies affinity before Redis itself starts, covering loading of an existing
database as well as application seeding. Redis's native option alone is applied
after that database-loading step.

For this machine, NUMA node 0 contains CPUs `0-9,20-29` and node 1 contains
`10-19,30-39`. Affinity alone does not exclude other processes from those cores.
Before comparing tracing configurations, record placement and memory locality,
restart and seed the same fixture for each run, use a fixed measurement duration,
and repeat configurations in a balanced order. Keep the original arrival policy
unless deliberately studying a changed one. Record completed throughput, errors,
NUMA migrations, CPU throttling, network counters and latency alongside each point.

The next campaign still needs repetitions across the offered-load range and all
tracing modes. Hotel Reservation needs its own realistic fixture and workload
validation; the Social Network controls here are not Hotel Reservation results.

## Protocol and provenance

* Repository revision before this investigation: `c1ecd22ba9368731909dacac5d042e0ae4d25e6f`.
* Ten CloudLab nodes, each with two Xeon Silver 4114 sockets, 20 physical cores /
  40 logical CPUs, approximately 192 GiB RAM, and a 10 Gb/s i40e interface.
  This is the hardware class described in the supplied paper, but the software
  versions and diagnostic deployment are explicitly recorded separately.
* Generated application images use Go 1.27.5. Redis is 8.6.10. All experiment
  manifests use image digests, saved under the raw-data root.
* Twelve application services, five MongoDB instances, three Redis instances and
  two memcached instances. Application CPU quota and `GOMAXPROCS` are 8;
  `GOGC=off`, `GOMEMLIMIT=1GiB`, `GC_INTERVAL_SEC=0`, `GODEBUG=gctrace=1`.
  Database quotas are 8 or 16 CPUs; cache quotas are 4. No CPU bursting change
  or host NIC tuning was applied.
* Namespace `dsb-spikediag`, variant `nt-es-bddiag1210`; idle tracing services are
  omitted. Home-timeline service and Redis are colocated on node 2.
* Each fresh trial recreates all 22 pods, disables Redis snapshots, seeds the
  Reed98 graph (962 users and 37,624 follows), settles at 100 requests/s for 30 s,
  and prefills at 800 requests/s for 231 s. The existing harness verifies at least
  128 posts for each of the 961 posting users. It then warms at the target rate for
  30 s and measures for 120 s with workload seed 1001.
* `snbounded` is the historical directory name. The current upstream-matching
  workflow is uncapped; the prefill threshold is not a timeline size cap.
* Most 2,000 requests/s trials use 200 connections and 20 threads. The explicitly
  labeled 800-connection control uses 80 threads and therefore also changes the
  per-thread random sequences and request interleaving.
* Kernel/pod counters are sampled approximately every 0.5 s and cgroup counters
  approximately every 10 ms. Packet captures cover both HTTP endpoints, three
  MongoDB instances, and both ends of the home-timeline Redis connection. GC logs,
  Redis INFO/SLOWLOG, pod identities, counters and capture-drop reports are saved.
  Later trials also record main-thread CPU placement and hardware counters.

## Analysis correction

The legacy `spikediag_analyze.py` HTTP decoder assumed one outstanding request per
connection. This DeathStarBench wrk2 fork pipelines requests, so that assumption
understated the tail during queueing. The new
[`spikediag_http_fifo.py`](../../utils/spikediag_http_fifo.py) pairs requests FIFO,
handles duplicate/out-of-order segments, and rejects unsupported response framing
or unresolved capture gaps. It deliberately supports the tested ComposePost
response format rather than pretending to be a general HTTP parser.
The main analyzer now calls that FIFO decoder for port 2000, so its original
command also benefits from the correction. Explicitly selected other ports retain
the historical first-response approximation, labeled as such; Redis's approximate
first-response timings are not decoded Redis command latencies.
Requests observed at two interfaces are now matched by TCP sequence number rather
than timestamp proximity, which can mispair closely spaced pipelined requests.

For the first slow trial, the corrected packet-derived p99 was 284.84 ms, versus
wrk's 284.93 ms. The discarded decoder had reported approximately 113 ms. Legacy
derived files are retained under `analysis-legacy-INVALID`; raw captures and wrk
results are unchanged.

This wrk2 build measures actual-send-to-response latency. Its source is
`DeathStarBench/wrk2/src/wrk.c`, specifically `socket_writeable` and
`response_complete`. Calling its output coordinated-omission-corrected latency was
incorrect. Packet and benchmark percentiles use slightly different boundary and
calibration handling; the harness reports wrk's histogram as the primary result.
The latency-versus-throughput plotting script's description and output metadata
have also been corrected to remove the coordinated-omission claim.

Capture shutdown now allows the last packet-socket block to retire before stopping
tcpdump. Early captures reported no kernel drops but missed a small tail at
shutdown; those omissions are recorded rather than silently claiming complete
request coverage.

## Artifacts and reproduction

Raw data and experiment scripts on this machine:
`/storage/tomislav/spikediag-20261210T1348Z`.

* `state/controller.py`: fresh deployment, prefill, instrumented measurement and cleanup.
* `state/{analyze,http_fifo,http_path,redis_analyze,compare}.py`: saved-data analyses.
* `manifest/`, `state/images.json`, `state/provenance.json`: deployment and image provenance.
* Per-trial directories: commands, results, captures, logs, counters and derived data.
* `report/`: comparison CSV/JSON and unsmoothed PNG/PDF plots.
* `reproduction.tar.gz`: compact scripts, manifests, provenance, counters and results;
  read its `REPRODUCTION.txt` and extract into a new directory before rerunning.

The checked-in [trial CSV](2026-12-10-social-network-latency/trials.csv) and
[decoder validation](2026-12-10-social-network-latency/decoder-validation.json)
accompany the figures. The full raw experiment directory occupies about 26 GiB.

The optional arrival experiment and isolated-build instructions are in
[`utils/wrk2/README.md`](../../utils/wrk2/README.md). The installed generator is
identified separately by its hash in the experiment metadata.

The investigation installed kernel-matched Linux performance tools and `numactl`
on node 2. Attempting to pin every Redis thread with `taskset -a` failed on its
kernel `iou-sqp` helper; pinning only the main command-processing thread resolved
that diagnostic setup issue. No measured trial was accepted from the failed setup.

The first migration trace was copied after a fixed shutdown delay and its saved
stderr lacks the final capture-summary line. Its decoded events establish the
migration reason, but are not used as a complete event count. Migration volumes
come from the independent before/after process counters. The final pinned trace
completed normally. The saved controller now waits for attached perf processes to
exit before copying their data; this cleanup path was checked with an isolated
attached perf process.

The decoder has eight regression tests, including pipelining through the main
analyzer, retransmitted requests, continuation segments, reordered responses,
unsupported framing, capture gaps and matching across interfaces with a missing
capture prefix. Real-capture replay compares the first slow
run and the final pinned run with wrk's p99. The optional generator patch passes
`git apply --check` against the installed DeathStarBench source. The diagnostic
deployment is removed after collection; all raw data remain at the path above.
