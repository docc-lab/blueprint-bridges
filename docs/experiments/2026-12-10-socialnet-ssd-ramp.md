# Social Network load sweep: fixed-interval vs. Poisson arrivals

No-tracing Social Network (`docker_nt_es_bd`), measured on 10 December 2026 on the ten-node
c220g5 cluster. It uses the SSD storage and Redis NUMA defaults from
[the NUMA investigation](2026-12-10-redis-numa-default.md) and
[the SSD validation](2026-12-10-ssd-default.md).

**Result:** wrk2's default fixed-interval schedule clumps requests together in a pattern that
changes with the offered rate. With it, median latency followed how badly the clumps lined up,
not the load: 16 ms at 500 req/s, 23 ms at 2,000 and 18 ms at 2,400. With Poisson arrivals
(`wrk2 -D exp`) the same application gives a smooth curve. Latency is 6 ms at 2,000 req/s, the
knee is near 3,000–3,200 req/s and saturation is between 3,400 and 3,600 req/s, where the
home-timeline Redis main thread reaches one full core. **Use Poisson arrivals for load curves.**

## Protocol

Both sweeps use the same protocol. Each load point starts from a fresh deployment:

1. Deploy all 22 pods with fresh per-pod SSD directories. Verify readiness, the SSD backing of
   every data mount and the startup affinity of all three Redis instances.
2. Turn Redis snapshots off and seed the Reed98 graph (962 users, 37,624 follow edges).
3. Settle at 100 req/s for 30 s. Prefill at 800 req/s until each of the 961 posting users has
   at least 128 posts.
4. Warm up at the target rate for 30 s, then measure for 180 s. Load comes from the head node:
   200 connections, 20 threads, seed 1001.
5. Save application state, pod identities, logs, host counters (1 s), cgroup counters (100 ms),
   Redis CPU/NUMA counters and a full HTTP packet capture. Diagnostics go to tmpfs on every
   node, never to a database disk.

Application services: 8 CPUs, `GOMAXPROCS=8`, `GOGC=off`, `GOMEMLIMIT=1GiB`. All nodes are fixed
at 2.2 GHz. Placement is the anti-affinity layout.

The only difference between the sweeps is the arrival schedule during warmup and measurement:
wrk2's default fixed interval, or `-D exp` (exponential gaps per connection, so Poisson arrivals
overall). Seeding, settle and prefill are identical.

The write-heavy workload keeps growing during each point. At 2,000 req/s the average home
timeline grows from about 257 to 633 posts per user during the 180 s window. Before/after state
is recorded for every point.

## Fixed-interval schedule (wrk2 default)

| Offered req/s | Completed | Mean ms | Median ms | p99 ms | Max ms |
|---:|---:|---:|---:|---:|---:|
| 500 | 499 | 16.62 | 16.96 | 28.05 | 42 |
| 1,000 | 999 | 15.44 | 15.85 | 26.09 | 38 |
| 1,500 | 1,499 | 16.11 | 16.38 | 28.27 | 54 |
| 2,000 | 1,997 | 23.85 | 23.34 | 40.10 | 64 |
| 2,200 | 2,199 | 23.09 | 22.62 | 39.58 | 63 |
| 2,400 | 2,399 | 18.78 | 18.69 | 35.65 | 71 |
| 2,600 | 2,599 | 18.69 | 18.91 | 34.17 | 56 |
| 2,800 | 2,799 | 16.04 | 16.14 | 29.49 | 80 |
| 3,000 | 2,999 | 23.76 | 23.84 | 46.27 | 98 |
| 3,200 | 3,198 | 19.40 | 18.72 | 48.74 | 81 |

The sweep was stopped after 3,200 because its latency curve rises and falls with the rate.
Every point had zero errors.

**Why.** wrk2 gives each connection a fixed interval of `connections / rate`. Each thread opens
its connections in a tight loop at startup, about 1 ms apart, and all threads start together.
The send phases are then fixed for the whole run, so about 20 requests leave within one or two
milliseconds, followed by a gap. How these clumps line up depends on the interval, and so on the
rate.

Matching each captured request against the number of requests sent in the 2 ms before it:

| Offered req/s | Median, all | Median, sent alone (0–1 in 2 ms) | Median, clump of 13+ | Share of requests in 13+ clumps |
|---:|---:|---:|---:|---:|
| 500 | 16.8 | 9.0 | 17.3 | 42% |
| 1,000 | 15.7 | 8.2 | 17.0 | 53% |
| 2,000 | 23.2 | 8.9 | 26.8 | 79% |
| 2,200 | 22.4 | 8.7 | 26.5 | 72% |
| 2,400 | 18.5 | 9.5 | 18.2 | 47% |

Requests sent alone take about 9 ms at every rate. The median is set by the share of requests
that arrive in clumps. The 2,000–2,200 bump is a worse alignment of the schedule, not
application load: home-timeline Redis used only 0.55–0.61 cores there, with no throttling,
retransmission timeouts, NIC drops or NUMA migrations.

## Poisson schedule (`wrk2 -D exp`)

| Offered req/s | Completed | Mean ms | Median ms | p99 ms | Max ms | Home-timeline Redis, cores |
|---:|---:|---:|---:|---:|---:|---:|
| 2,000 | 2,007 | 6.09 | 5.75 | 11.83 | 47 | 0.59 |
| 2,200 | 2,206 | 6.24 | 5.84 | 12.47 | 37 | 0.65 |
| 2,400 | 2,404 | 6.48 | 6.01 | 13.40 | 50 | 0.70 |
| 2,600 | 2,603 | 6.90 | 6.30 | 15.41 | 66 | 0.76 |
| 2,800 | 2,804 | 7.68 | 6.78 | 20.72 | 88 | 0.82 |
| 3,000 | 3,002 | 9.33 | 7.47 | 38.30 | 281 | 0.88 |
| 3,200 | 3,200 | 14.24 | 10.02 | 69.82 | 310 | 0.94 |
| 3,400 | 3,403 | 74.32 | 35.58 | 605 | 1,630 | 0.98 |
| 3,600 | 3,577 | 378 | 192 | 2,360 | 5,090 | 1.00 |

![No-tracing latency vs. achieved throughput, Poisson arrivals](assets/2026-12-10-socialnet-nt-poisson-latency-throughput.png)

Every point had zero HTTP and socket errors, zero pod restarts, zero retransmission timeouts,
zero CPU throttling, zero NIC drops, zero Redis NUMA page migrations and no capture drops.
Packet-derived p99 matches wrk's (11.71 vs 11.83 ms at 2,000 req/s). The 3,600 point has no
packet-derived timeline, but its wrk result is complete.

The sweep was stopped by hand after 3,600, which is clearly saturated. The automatic rule
(completed below 85% of offered load) would have needed several more points with multi-second
latency. Later campaigns stop automatically at p99 > 1 s.

**Bottleneck.** The home-timeline Redis main thread grows linearly with load and reaches 1.00
cores where latency blows up. Redis runs commands on one thread, so this is a hard ceiling for
this deployment.

## Reproduction and artifacts

On the experiment head node:

* `/storage/tomislav/socialnet-ssd-ramp-20261210`: fixed-interval sweep.
  * `interrupted-fine-02800` is a point killed after its load finished but before its
    diagnostics were saved. It was re-measured from fresh state as `fine-02800`.
* `/storage/tomislav/socialnet-ssd-ramp-poisson-20261210`: Poisson sweep.
  * `WRK_GENERATOR` in `state/controller.py` is the only change.

Each directory holds `protocol.json`, image-pinned manifests, source hashes, `REPRODUCTION.txt`,
raw packet captures, counters and `report/`. To regenerate the tables and plots, run
`state/analyze_ramp.py`.

`utils/run_dsb_sn_e2e.py`'s `run_wrk` takes `generator={'dist': 'exp'}` to produce Poisson
arrivals (commit `ab7cbadd`).
