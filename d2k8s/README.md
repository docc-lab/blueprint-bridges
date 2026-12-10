# d2k8s

Convert a Docker Compose application into Kubernetes manifests, with optional
image building and publishing. Requires Python 3.10+, PyYAML, Kompose, and Docker
with BuildKit for image builds. Run the repository's `utils/setup_environment.sh`
and activate `.venv`, or install `d2k8s/requirements.txt` in your own environment.

## Usage

From the repository root, generate manifests without building/pushing images:

```bash
python d2k8s/d2k8s.py path/to/docker-compose.yml path/to/k8s \
  --registry 10.10.1.1:30000 --skip-build
```

Both positional arguments and `--registry` are required. Output is written to
the directory; stdout contains progress messages, not a YAML stream.

**Omitting `--skip-build` builds and pushes images**, including pulling and
mirroring external images into the registry:

```bash
IMAGE_TAG=my-build python d2k8s/d2k8s.py path/to/docker-compose.yml path/to/k8s \
  --registry 10.10.1.1:30000
```

Build or push the same images later, preserving the existing manifests:

```bash
IMAGE_TAG=my-build python d2k8s/d2k8s.py path/to/docker-compose.yml path/to/k8s \
  --registry 10.10.1.1:30000 --build-only
```

Use the **same `IMAGE_TAG`** for separate generation and build invocations. Its
default is a timestamp; prebuilt upstream images preserve their tag (`latest`
when omitted). A failed build, pull, tag, or push aborts with a nonzero exit code.

Other options (`--help` lists all):

- `--services a,b`: build only those Compose services; underscores and hyphens
  are accepted. Unknown service names fail.
- `--daemon-services a,b`: convert those Deployments to DaemonSets.
- `--no-local-policy a,b`: omit `internalTrafficPolicy: Local` for selected
  DaemonSet Services.

The tool does not apply Kubernetes resources. For benchmarks, use the
[one-shot deployment scripts](../docs/manual/deploying.md), which also configure
collectors, placement, resources, readiness probes, and cluster preflight.
