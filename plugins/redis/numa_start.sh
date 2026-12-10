#!/bin/sh
# Constrain Redis before initialization, RDB loading, or application seeding.
# The official image entrypoint still handles permissions and privilege dropping.
set -eu

mode=${BLUEPRINT_REDIS_NUMA_NODE:-auto}
case "$mode" in
    off) exec docker-entrypoint.sh redis-server "$@" ;;
    auto) ;;
    ''|*[!0-9]*) echo "Invalid BLUEPRINT_REDIS_NUMA_NODE: $mode (expected auto, off, or a node number)" >&2; exit 1 ;;
esac

command -v taskset >/dev/null || {
    echo 'Redis NUMA placement requires taskset; use the supported Redis image or BLUEPRINT_REDIS_NUMA_NODE=off.' >&2
    exit 1
}
allowed=$(awk '/^Cpus_allowed_list:/ {print $2}' /proc/self/status)
mems=$(awk '/^Mems_allowed_list:/ {print $2}' /proc/self/status)

for path in /sys/devices/system/node/node[0-9]*/cpulist; do
    [ -r "$path" ] || continue
    node=${path%/cpulist}
    node=${node##*node}
    [ "$mode" = auto ] || [ "$mode" = "$node" ] || continue
    cpus=$(awk -v allowed="$allowed" -v mems="$mems" -v node="$node" '
        function expand(list, result, chunks, ranges, n, i, j, end) {
            n = split(list, chunks, ",")
            for (i = 1; i <= n; i++) {
                split(chunks[i], ranges, "-")
                end = ranges[2] == "" ? ranges[1] : ranges[2]
                for (j = ranges[1] + 0; j <= end; j++) result[j] = 1
            }
        }
        BEGIN { expand(allowed, permitted); expand(mems, memory) }
        {
            if (!((node + 0) in memory)) exit
            expand($1, local_cpus)
            max = 0
            for (cpu in local_cpus) if (cpu + 0 > max) max = cpu + 0
            separator = ""
            for (cpu = 0; cpu <= max; cpu++) {
                if ((cpu in local_cpus) && (cpu in permitted)) {
                    printf "%s%d", separator, cpu
                    separator = ","
                }
            }
        }
    ' "$path")
    [ -n "$cpus" ] || continue
    echo "Blueprint Redis NUMA placement: node=$node cpus=$cpus (allowed=$allowed memory_nodes=$mems)" >&2
    # Inherited affinity covers initialization and helper threads; Redis's own
    # option also makes the main-thread policy visible through CONFIG GET.
    exec taskset -c "$cpus" docker-entrypoint.sh redis-server --server-cpulist "$cpus" "$@"
done

echo "No usable NUMA node for Redis: requested=$mode allowed_cpus=$allowed allowed_memory_nodes=$mems. Check /sys/devices/system/node or explicitly opt out with BLUEPRINT_REDIS_NUMA_NODE=off." >&2
exit 1
