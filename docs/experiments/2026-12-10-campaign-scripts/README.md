# Campaign controllers, 10 December 2026

The scripts behind every December 2026 Social Network run: the load sweeps reported in the arXiv
paper, the earlier fixed-interval sweep, and the investigations before them.
**To rerun any of them, follow [Reproducing our results](../../manual/reproducing.md)**:

```sh
docs/experiments/2026-12-10-campaign-scripts/reproduce.sh <nt|v|pb|cgpb|sb> <new-results-dir>
```

| Path | Contents |
|---|---|
| `reproduce.sh` | One variant end to end: checks, `--paper` build, results directory, sweep |
| `variants/<kind>.json` | What `reproduce.sh` builds and deploys for each tracing variant |
| `nt-poisson/` | Controller for the no-tracing sweep (no collector or trace store) |
| `traced/` | Controller for the traced sweeps (`v`, `pb`, `cgpb`, `sb`); the variant comes from `state/variant.json` |
| `investigations/spikediag/` | Latency-spike diagnosis: controller, the trial sequences that ran, analyses |
| `investigations/numadefault/` | Redis NUMA default and storage stall: controller, trial sequences, analyses |
| `investigations/ssd-default/` | SSD storage lifecycle check and its smoke manifests |

Each controller directory holds:

* `controller.py`: prepare and deploy one point;
* `run.py`: the sweep and its stop rules;
* `analyze_ramp.py`: tables and figures;
* the diagnostics samplers;
* `protocol.json` and `REPRODUCTION.txt`: the protocol as recorded during the campaign.

The protocol: a fresh deployment at every load point with SSD and Redis NUMA checks, Redis
snapshots off, seeding, settle and prefill, then 30 s warmup and 180 s measurement with Poisson
arrivals (`wrk2 -D exp`). Diagnostics stay on tmpfs. The sweep stops on a throughput shortfall,
errors or a pod restart; the traced controller also stops at p99 > 1 s. The traced controller
also deploys the collector (on `node-1` to `node-8`), Jaeger and Elasticsearch, checks every SDK's
checkpoint configuration, and archives stale SSD data to `/storage` before each deploy.

Differences from the copies that ran:

* Paths are derived from the user, home directory and repository instead of being fixed.
* `nt-poisson/controller.py` reads its variant and build from `state/variant.json`. Without that
  file it uses the original build. Its `prepare` now sets the NodePort the campaign deployed with
  (23231); the original wrote 23229 and was not used.
* `traced/controller.py` applies `service_env` from `variant.json` (the reverse-truss settings), as
  the bridge runs did.
* Both sweep controllers read the arrival schedule from `variant.json` (`arrivals`: `exp`, the
  default, or `fixed` for the fixed-interval sweep).
* The investigation controllers read their variant and build from `state/variant.json`, and pass
  wrk2's fixed schedule explicitly, as they ran, because the runner now defaults to Poisson.

The campaign's raw results stayed on the experiment head node. The reports are in
[`../2026-12-10-socialnet-ssd-ramp.md`](../2026-12-10-socialnet-ssd-ramp.md).
