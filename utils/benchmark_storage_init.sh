#!/bin/sh
# Runs as root in the database image, before its ordinary entrypoint.
set -eu
root=/blueprint-storage
fail() { echo "Blueprint SSD check failed: $*" >&2; exit 1; }
test -f "$root/.blueprint-benchmark-storage-v1" || fail 'unconfigured storage root'

# The mounted hostPath exposes the host block device's major:minor. Walk sysfs,
# including partitions and stacked LVM/RAID devices; every leaf must report SSD.
check_device() (
    device=$(readlink -f "$1")
    test -d "$device" || fail "missing block device $1"
    if test -f "$device/partition"; then device=$(dirname "$device"); fi
    children=0
    for slave in "$device"/slaves/*; do
        test -e "$slave" || continue
        children=1
        check_device "$slave"
    done
    test "$children" = 0 || exit 0
    case "$device" in */virtual/*) fail "unverified virtual device $device";; esac
    test -r "$device/queue/rotational" || fail "unverifiable device $device"
    test "$(cat "$device/queue/rotational")" = 0 || fail "rotational device $device"
)
device=$(awk '$5 == "/blueprint-storage" {print $3}' /proc/self/mountinfo)
test -n "$device" || fail 'cannot identify storage mount'
check_device "/sys/dev/block/$device"
free_kib=$(df -Pk "$root" | awk 'END {print $4}')
test "$free_kib" -ge "$BLUEPRINT_STORAGE_MIN_KIB" || fail 'insufficient free SSD space'
case "$BLUEPRINT_STORAGE_POD_UID" in ''|*[!0-9a-f-]*) fail 'invalid pod UID';; esac
base="$root/$BLUEPRINT_STORAGE_POD_UID"
test ! -L "$base" || fail 'pod data directory is a symlink'
mkdir -p "$base"
printf '%s\n' "$BLUEPRINT_STORAGE_POD_UID" > "$base/.blueprint-pod"
owner=$1
shift
case "$owner" in
    *:*) uid=${owner%:*}; gid=${owner#*:} ;;
    *) uid=$(id -u "$owner"); gid=$(id -g "$owner") ;;
esac
for directory in "$@"; do
    test ! -L "$base/$directory" || fail 'data directory is a symlink'
    mkdir -p "$base/$directory"
    chown "$uid:$gid" "$base/$directory"
done
echo "Blueprint SSD storage verified: device=$device pod=$BLUEPRINT_STORAGE_POD_UID"
