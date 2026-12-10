# Shared, tested code-generation tool versions. Keep these compatible with Go 1.23.6.
# Compile these pinned tools with their tested compiler. In particular, goimports
# v0.26 uses a go:debug setting removed in Go 1.27. Applications still use the
# user's selected Go toolchain; this pin only builds the code-generation tools.
CODEGEN_TOOLCHAIN=go1.23.6
PROTOC_GEN_GO_VERSION=v1.36.6
PROTOC_GEN_GO_GRPC_VERSION=v1.5.1
GOIMPORTS_VERSION=v0.26.0
