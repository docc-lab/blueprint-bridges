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
