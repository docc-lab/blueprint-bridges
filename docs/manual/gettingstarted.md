# Getting started with Blueprint Bridges

Start with the [requirements](requirements.md), then choose the path below.

## Run a traced benchmark on Kubernetes

1. Follow [Setting up a cluster](cluster_setup.md). The one-shot setup installs
   build tools and Python dependencies and clones the custom collector. Kubernetes,
   Docker, and registry storage must already be available as described there.
2. From the repository root, activate the environment and build Hotel Reservation:

   ```bash
   source .venv/bin/activate
   utils/build_deploy_hotel.sh -s docker_cgpb_es -n first_run \
     --build-collector --gc natural --frontend-deploy --apply --nodeport
   ```

   For the Social Network instead (seeding the social graph too):

   ```bash
   utils/build_deploy_dsb.sh -s docker_pb_es -n first_run --cpd 2 --build-collector --apply --seed
   ```

   Hotel seeds its own databases and does not require CloudLab node names.
   The collector build needs Go 1.24.4 or newer. Blueprint itself supports 1.23.6+.
3. Verify an HTTP request and its distributed trace:

   ```bash
   python utils/smoke_deployment.py --app hotel \
     --build-dir examples/dsb_hotel/build_first_run
   # Social Network: --app social-network --build-dir examples/dsb_sn/build_first_run
   ```

The smoke check logs in, searches for hotels, and waits for a new multi-service
trace in Jaeger. It uses temporary localhost port forwards and saves
`smoke-result.json` in the build directory. A failed request or missing trace
fails the command.

See [Deploying the benchmark applications](deploying.md) for bridge choices,
Social Network, custom placement, workload generation, and teardown. Both deploy
scripts validate placement and requested CPU/memory before building images and
fail on build, push, or readiness errors. `--skip-build` without `--apply` is
available for generating manifests without contacting a cluster (except when
requesting automatic node placement).

## Compile examples or use Docker Compose

The [Greeter](../../examples/greeter) is a smaller compiler example.
[SockShop](../../examples/sockshop) demonstrates Docker Compose; its tracing
configuration also needs the custom collector checkout and image. The updated
SockShop guide lists those prerequisites explicitly.

Application logic lives in `workflow/`; `wiring/` defines deployment and tracing.
Run an application's wiring command with `-h` to list the available specs before
modifying or selecting one.
