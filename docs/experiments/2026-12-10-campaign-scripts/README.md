# Campaign controllers, 10 December 2026

Snapshots of the cluster-specific controllers behind the December Social Network sweeps, so the
results can be reproduced from the repository. The live copies, with raw results, are on the
experiment head node under `/storage/tomislav/`.

| Directory | Campaign | Results |
|---|---|---|
| `nt-poisson/` | No-tracing sweep with Poisson arrivals | `socialnet-ssd-ramp-poisson-20261210` |
| `traced/` | Traced sweep: vanilla now, the bridges next. The variant comes from `variant.json`. | `socialnet-poisson-<kind>-20261210` |

Both controllers do the following:

* deploy fresh at every load point, verify SSD backing and Redis NUMA affinity, turn Redis
  snapshots off, then seed, settle and prefill;
* warm up for 30 s and measure for 180 s with `wrk2 -D exp` (`WRK_GENERATOR` in
  `controller.py`);
* keep diagnostics on tmpfs and stop on errors, a throughput shortfall or a pod restart.
  `traced/` also stops at p99 > 1 s.

`traced/` additionally:

* deploys the collector (node-1..8), Jaeger and Elasticsearch, and applies the real-work
  trace-store tuning;
* checks bridge SDK configuration and saves collector metrics on a best-effort basis;
* archives stale SSD data directories to HDD `/storage` before each deploy (`archive_ssd.py`
  moves them and never deletes anything).

They import helpers from `utils/` (`run_dsb_sn_e2e`, `run_dsb_sn_nw`, `benchmark_storage`,
`deployment_checks`). Node names, the namespace (`dsb-ssd-ramp`) and the NodePort (23231) are
hard-coded for the c220g5 cluster. To reuse them, copy one directory to a new results root as
`state/`, generate manifests with `controller.py prepare` and run `run.py`. See
`REPRODUCTION.txt` for details.
