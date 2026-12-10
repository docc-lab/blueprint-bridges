# Onboarding validation — 2026-12-10

The setup and deployment fixes were exercised on Ubuntu 22.04, Go 1.27.5,
Docker 26.1.2, and Kubernetes 1.29.10 with ten 40-CPU nodes. The existing cluster
provides `nfs-client` storage and an HTTP registry at `10.10.1.1:30000`.

## Changes verified

| Area | Check and result |
|---|---|
| Bootstrap | All eight stages of `utils/setup_environment.sh` completed, including registry rollout readiness and Python dependency validation. |
| Python dependencies | A fresh venv installed `utils/requirements.txt` successfully. The final utility suite passed all 56 tests in the bootstrapped environment. |
| Go minimum | `utils/check_go_compat.sh go1.23.6` passed workspace builds, compiler/tracing tests, and generated Greeter service builds. |
| Tool installation | Pinned goimports v0.26 cannot compile directly under Go 1.27 because its `go:debug gotypesalias=0` setting was removed. The installer and fallback now build code-generation tools with Go 1.23.6, matching the compatibility checker. Application generation/builds still used Go 1.27.5. |
| Image errors | Tests cover failed Docker build, pull, tag, and push operations; failures stop subsequent commands. A CLI test with Docker exiting 42 confirms a nonzero converter exit. |
| Image references | Manifest and push destinations share one mapping. Untagged upstream images use `latest` consistently, and each Social Network invocation preserves one application image tag. |
| Placement | Regression tests reject missing/unready/unschedulable nodes, untolerated taints, and excessive CPU/memory requests. Both live builds passed preflight before building images. |
| Readiness | A temporary deployment reached `Running` but remained unready because nothing listened on its probe port. The rollout check failed and printed diagnostics. The temporary namespace was removed. |
| Seeder | Failed social-graph operations now cause a nonzero exit rather than a success summary. Regression coverage verifies this behavior. |
| Documentation | Relative links in the changed guides resolve. Social Network, SockShop, converter, bootstrap, and getting-started instructions now describe the current commands and prerequisites. |

The collector was rebuilt from the patched sibling checkout and pushed to the
private cluster registry. Its image started successfully; the resulting digest
was `sha256:cb825f858b28b5eab358b4f108d1e9f8a3df94f3e693a71b138ef8eee18ceae3`.
Generated application Dockerfiles use BuildKit cache mounts for shared Go module
and compiler caches. The head node retained approximately 18 GiB free after both
benchmark image builds.

## Social Network

From the repository root with `.venv` active:

```bash
IMAGE_TAG=v20261210-130911 utils/build_deploy_dsb.sh \
  -s docker_pb_es -n onboarding20261210 --extra onboarding --cpd 2 \
  --gc natural --build-collector --apply --seed --wait-timeout 900
python utils/smoke_deployment.py --app social-network \
  --build-dir examples/dsb_sn/build_onboarding20261210
```

The full command exited successfully: 25 Deployments and two DaemonSets became
ready, and social-graph seeding completed with 37,624 successful follow operations.
The smoke check registered a separate user and successfully composed a post.
Jaeger returned a new trace with **23 spans across 12 services**:

`189ab4de268355d82f4dd431ef3b4484`

## Hotel Reservation

The collector image was already available from the Social Network build:

```bash
utils/build_deploy_hotel.sh -s docker_cgpb_es -n onboarding20261210 \
  --extra onboarding --image-tag onboarding20261210 --cpd 2 --gc natural \
  --frontend-deploy --apply --nodeport --wait-timeout 10m
python utils/smoke_deployment.py --app hotel \
  --build-dir examples/dsb_hotel/build_onboarding20261210
```

All 19 Deployments and the collector DaemonSet became ready. Login and hotel search
succeeded. Jaeger returned a new trace with **11 spans across six services**:

`44d1a5b1c7e14078c3114d14aa76e8b0`

Both smoke checks require a successful application response and a multi-service
trace whose requested operation started after the check began. Existing traces
cannot satisfy the check. Results are saved as `smoke-result.json` in each build
directory. The temporary benchmark deployments were removed after validation;
generated builds, images, and result files were retained on the test machine.

## Limits and evidence

These are functional onboarding checks, not throughput or durability tests.
Kubernetes, Docker, storage, and registry networking remain explicit prerequisites.
The preflight checks planned requests against allocatable capacity; existing
workloads, affinity, quotas, and changes during a build can still prevent a
rollout. Hotel and Social Network database storage in these examples is ephemeral.
The new GitHub workflow was added but has not run remotely before publication.

Local logs are under `~/blueprint-setup-logs/`: `onboarding-bootstrap-fixed.log`,
`onboarding-clean-venv.log`, `onboarding-python-tests.log`,
`onboarding-go1236.log`, `onboarding-readiness-negative.log`,
`onboarding-social-network-final.log`, `onboarding-hotel.log`,
`onboarding-social-network-smoke.log`, `onboarding-hotel-smoke.log`, and
`onboarding-cleanup.log`. Workload readiness snapshots are
`onboarding-default-workloads.json` and `onboarding-dsb-hotel-workloads.json`.
