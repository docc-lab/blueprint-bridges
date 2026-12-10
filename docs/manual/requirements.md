# Requirements

In order to compile a Blueprint application, the build machine must satisfy the pre-requisites listed here.  Note that these requirements apply to the machine on which you are compiling the application; they do not typically also apply to the machine(s) on which you run the application.

## Compiler Requirements

Blueprint requires Go **1.23.6 or higher**. The `go` directive is a minimum,
not a request to build everything with that exact release. OpenTelemetry, gRPC,
and other current dependencies require Go 1.23, so Go 1.22 is not supported
without backporting and downgrading dependencies. The separate custom collector bootstrap requires Go 1.24.4 or higher
(its build-tools module sets that minimum); the optional `utils/spanload` module
requires Go 1.24.0 or higher.

Use `utils/install_blueprint_deps.sh` to install the toolchain. It reuses an
installed supported Go release; set `GO_VERSION=1.25.2` (for example) to request a
specific release. Code-generation tools are pinned in `utils/go_tool_versions.sh`
so installing them does not silently raise the required Go version. The installer
compiles those tools with Go 1.23.6 (downloaded automatically if absent), matching
the compatibility checker. This also lets the pinned goimports build when the
machine uses Go 1.27, which removed a debug setting used by that tool version.
The tool-build compiler does not change the Go version used for applications.

Run `utils/check_go_compat.sh` from the repository root to check Go 1.23.6,
1.24.0, 1.25.2, 1.26.0 and 1.27.5, or pass explicit toolchain names. It builds
all workspace modules, tests the tracing runtime, generates a Docker example,
and compiles its service code. It disables automatic toolchain upgrades for each
check, so a successful run really used the requested compiler. The same matrix
runs in `.github/workflows/go-compat.yml`. These are tested releases, not a
promise about untested future compilers; extend the matrix when updating Go.

Generated modules inherit dependency version constraints from the copied source
modules; failures while resolving those dependencies stop generation with an
error. This avoids silently selecting newer dependencies requiring newer Go.

Generated artifacts currently target the Go version running the Blueprint
compiler (including their Docker base image). Generate with the oldest version
you want the output to support; output generated with a newer compiler is not
promised to build using an older one.

We **highly recommend** also installing the following in order to run the Blueprint examples.  Follow the instructions under the **Prerequisites** heading for the following plugins:
 * [gRPC](../../plugins/grpc)
 * [Docker](../../plugins/docker)
 * [Kubernetes conversion](../../d2k8s)

The above dependencies are sufficient for compiling most of the Blueprint example applications.  However, in addition to the above, some plugins might have further dependencies that you will need to install before you can use that plugin.  The plugin will document these dependencies.

Docker image builds require BuildKit (enabled by default on current Docker
Engine); generated Dockerfiles share Go module and compiler caches across services.
Benchmark deployment tools require Python 3.10+ and the packages in
[`utils/requirements.txt`](../../utils/requirements.txt), installed by
`utils/setup_environment.sh`. See [cluster setup](cluster_setup.md) for the custom
collector checkout/image, Kubernetes, Docker, and storage prerequisites. Compiler
tools alone do not provide those runtime prerequisites.
