# wrk2 patch: bursty request rate

`pareto.patch` adds a `-D pareto` arrival mode to DeathStarBench's wrk2 (`wrk2/src/wrk.c`, against
DeathStarBench 6ecb097). The harness uses it for `--generator pareto` (`utils/derive_dsb_sn_nw.py`,
`run_wrk` in `utils/run_dsb_sn_e2e.py`).

Wall time is cut into epochs. Each epoch's rate is `-R` times a multiplier drawn from a Pareto
distribution truncated at the cap and normalised to a mean of 1, so the mean rate stays `-R`. The
multiplier is a function of the seed and the epoch number only, so every thread and connection uses
the same value without coordination and the bursts hit the whole fleet at once. The epoch is taken from
each connection's intended send time, so a connection that falls behind still follows the same schedule.

| Option | Default | Meaning |
|---|---|---|
| `--burst-alpha` | 1.5 | Tail exponent, must be > 1 |
| `--burst-cap` | 10 | Largest rate multiplier |
| `--burst-epoch` | 1s | Epoch length |
| `--burst-seed` | `RANDOM_SEED`, else 1 | Seed of the multiplier sequence |

`WRK_BURST_TRACE=1` prints each epoch's multiplier and rate to stderr.

The patch also changes one existing behaviour: `-D norm` was never implemented and made wrk send as
fast as it could; it now falls back to the fixed rate.

`utils/setup_environment.sh` applies the patch before it builds wrk2. By hand:

```
git -C ../DeathStarBench apply "$PWD/utils/wrk2/pareto.patch"
make -C ../DeathStarBench/wrk2
```

## Default arrival process: Poisson

`poisson-default.patch`, applied after `pareto.patch`, changes wrk2's default from `-D fixed` to
`-D exp`. With `-D exp`, each connection waits an exponentially distributed gap between sends, so
the aggregate arrivals are Poisson.

The fixed interval gives every connection a rigid timetable. Connection start offsets are bunched
about 1 ms apart, so requests leave in clumps of about 20, and how the clumps line up changes with
`-R`. On the December 2026 cluster this made the Social Network's median latency follow the
clump alignment rather than the load (16–24 ms vs. 6 ms with Poisson; see
`docs/experiments/2026-12-10-socialnet-ssd-ramp.md`).

Pass `-D fixed` to get the old behaviour. `run_wrk` (`utils/run_dsb_sn_e2e.py`) always passes the
mode explicitly: `exp` by default, or `BLUEPRINT_WRK_DIST=fixed`. A machine with an unpatched
binary therefore still gets the intended schedule. `utils/setup_environment.sh` applies both
patches. By hand:

```
git -C ../DeathStarBench apply "$PWD/utils/wrk2/poisson-default.patch"
make -C ../DeathStarBench/wrk2 && sudo cp ../DeathStarBench/wrk2/wrk /usr/local/bin/wrk
```

## Optional connection-start spacing experiment

This DeathStarBench fork starts a thread's connections 1 ms apart. Each connection
then follows its own fixed request period, so a constant aggregate rate can still
have substantial bursts over short intervals.

`stagger-starts.patch` adds an opt-in experiment: when
`WRK_STAGGER_CONNECTIONS` is present in the environment, each thread spreads its
connection starts across its request period. Apply it after the existing burst
patch and rebuild in a separate copy:

```sh
stagger_dir=$(mktemp -d /tmp/wrk2-stagger.XXXXXX)
cp -a ../DeathStarBench/wrk2/. "$stagger_dir/"
patch -d "$stagger_dir" -p2 < utils/wrk2/stagger-starts.patch
make -C "$stagger_dir"
RANDOM_SEED=1001 WRK_STAGGER_CONNECTIONS=1 "$stagger_dir/wrk" -t 20 -c 200 -d 120s -r -L \
  -s examples/dsb_sn/scripts/compose-post.lua http://10.10.1.1:23229 -R 2000
```

Unset the variable to use the original starts; any value, including `0`, enables
the experiment. This changes the arrival pattern, so record the choice along with
the binary hash, connections, threads, rate and workload seed. The December 2026
investigation did **not** establish this change as a standalone cure for latency
spikes: a repeat with the original starts was also fast, and a repeat with spread
starts was slow during Redis NUMA migration.

This fork pipelines HTTP requests and records latency from actual send to response
(`src/wrk.c`, `socket_writeable` and `response_complete`). Do not assume the
coordinated-omission semantics of a different wrk2 implementation. For the tested
Social Network ComposePost response framing, `utils/spikediag_http_fifo.py` pairs
pipelined requests correctly and rejects unsupported captures explicitly.
