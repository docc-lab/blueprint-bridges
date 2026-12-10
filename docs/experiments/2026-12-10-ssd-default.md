# Default SSD storage: deployment validation, 2026-12-10

The [NUMA and storage investigation](2026-12-10-redis-numa-default.md) used
experiment-specific SSD mounts. The normal Social Network and Hotel Reservation
build/deploy scripts and shared campaign runners now prepare and verify SSD
storage for MongoDB, Redis and Elasticsearch. Redis's existing startup NUMA
policy remains in place. See the [operator guide](../manual/deploying.md#ssd-database-and-trace-storage)
for prerequisites, lifecycle, evidence files and cleanup.

## Cluster configuration

All nine schedulable workers passed host storage inspection and received
`blueprint.uservices/ssd-ready=true`:

| Workers | Managed data directory | Verified backing storage |
| --- | --- | --- |
| node-1 through node-7, node-9 | `/var/lib/blueprint/ssd` | SSD `/dev/sda`, root partition `/dev/sda3`, ext3 |
| node-8 | `/var/lib/blueprint/ssd` → `/storage/blueprint/ssd` | SSD `/dev/sdb`, LVM filesystem on `/storage`, ext4 |

At configuration time these filesystems had approximately 54 GiB and 332 GiB
free, respectively. Docker remains on its existing filesystem. The setup step
creates dedicated data directories on existing filesystems; it does not format
or repartition drives or move Docker's data.

## Validation

The storage setup helper was run directly, including its per-node labels and
evidence output. The entire environment installer was not rerun; existing Go,
Docker, registry and CPU-frequency configuration were already established.

Individual deployment checks covered MongoDB on both a root SSD partition and
node-8's LVM-backed SSD, Redis, and Elasticsearch. Every database init container
verified its actual mounted block-device ancestry and free capacity. MongoDB
retained a sentinel document across a container restart in the same pod; after
replacing the pod, its new UID received an empty database. A negative test
deliberately bypassed host preflight and supplied an HDD hostPath: the init
container reported `rotational device`, and MongoDB never started.

Both normal one-shot workflows were then exercised in isolated namespaces with
existing, previously built application images (`--skip-build`). Manifest
generation, preflight, deployment, readiness, initialization and HTTP/trace
checks ran normally:

| Application | Ready pods | SSD-verified database/trace-store pods | Request and trace check |
| --- | ---: | ---: | --- |
| Social Network | 35 | 11 | Seeded 962 users and 37,624 follow edges; ComposePost succeeded; fresh trace with 23 spans from 12 services |
| Hotel Reservation | 28 | 7 | Login and SearchHandler returned valid results; fresh search trace with 11 spans from 6 services |

Commands from the repository root, with the virtual environment activated:

```sh
# Use a temporary kubeconfig whose current namespace is ssd-social-smoke.
IMAGE_TAG=v20261210-130911 utils/build_deploy_dsb.sh \
  -s docker_pb_es -n ssdapply2_20261210 --extra onboarding \
  --cpd 2 --gc natural --collector passthrough --anti-affinity \
  --no-pin-requests --skip-build --apply --seed
python utils/smoke_deployment.py --app social-network \
  --build-dir examples/dsb_sn/build_ssdapply2_20261210 \
  --namespace ssd-social-smoke --timeout 120

utils/build_deploy_hotel.sh -s docker_cgpb_es -n ssdapply20261210 \
  --extra onboarding --cpd 3 --gc natural --collector passthrough \
  --one-per-node --no-pin-requests --image-tag onboarding20261210 \
  --skip-build --namespace ssd-hotel-smoke --nodeport --apply
python utils/smoke_deployment.py --app hotel \
  --build-dir examples/dsb_hotel/build_ssdapply20261210 \
  --namespace ssd-hotel-smoke --timeout 120
```

The first Social Network attempt specified the Hotel image tag by mistake and
could not pull its application images. Rerunning with the existing Social
Network tag succeeded. Reusing images still requires the correct tag; storage
preflight does not check image availability. These tags are local validation
artifacts, not portable quickstart defaults.

Focused Python tests cover manifest handling, preservation of existing data,
SSD/LVM/HDD identification, safe pruning, verification failures and preflight
before runner teardown. Existing build, onboarding and runner tests also pass.
Shell syntax, Python compilation and whitespace checks pass.

## Scope and remaining work

These checks validate deployment and storage lifecycle. They are not throughput
or latency measurements, and do not establish that all transient spikes have
been eliminated. Hotel used its normal quickstart fixture; the larger realistic
workload and paper-scale campaigns still need separate runs. Campaign runner
integration was checked with focused tests, not a complete campaign.

The default 10 GiB free-space requirement is checked at preflight and startup;
it is not a quota or reservation for future trace growth. Capacity planning and
pruning remain necessary between campaigns. The SSD policy also requires worker
SSH, passwordless sudo, hostPath access and root init containers; clusters with
an external storage policy must configure it explicitly and use `--storage off`.

Validation namespaces and the temporary kubeconfig were removed afterward.
Managed SSD roots and labels remain configured; retired pod data is retained
for the documented pruning workflow. The earlier experimental deployment is
scaled to zero, and its data and measurement artifacts are retained.

Raw manifests, logs and evidence are under
`/storage/tomislav/ssd-default-20261210` on the experiment head node. Selected
[verification evidence](assets/2026-12-10-ssd-default/validation.json) is checked
in with this report.
