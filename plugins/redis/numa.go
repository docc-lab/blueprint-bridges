package redis

import (
	_ "embed"
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
)

// RedisNUMANodeEnv selects startup CPU affinity within one NUMA node. Read at
// generation time and emitted into the container environment: auto (default),
// off (preserve the image's command), or a nonnegative NUMA node number.
const RedisNUMANodeEnv = "BLUEPRINT_REDIS_NUMA_NODE"

//go:embed numa_start.sh
var numaStartScript string

func redisNUMANode() (string, error) {
	mode := os.Getenv(RedisNUMANodeEnv)
	switch mode {
	case "", "auto":
		return "auto", nil
	case "off":
		return mode, nil
	}
	node, err := strconv.ParseUint(mode, 10, 32)
	if err != nil {
		return "", fmt.Errorf("%s=%q: expected auto, off, or a nonnegative NUMA node number", RedisNUMANodeEnv, mode)
	}
	return strconv.FormatUint(node, 10), nil
}

func redisNUMACommand() []string {
	// Kompose rewrites shell dollar expressions in Compose commands. Encoding the
	// script keeps runtime CPU discovery intact through both Compose and Kompose.
	// No image rebuild or mounted ConfigMap is required. The launcher execs Redis
	// as PID 1 through the official image entrypoint.
	encoded := base64.StdEncoding.EncodeToString([]byte(numaStartScript))
	return []string{"sh", "-ec", "umask 077; printf %s " + encoded +
		" | base64 -d > /tmp/blueprint-redis-numa.sh; exec sh /tmp/blueprint-redis-numa.sh"}
}
