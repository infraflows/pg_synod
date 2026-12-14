#!/usr/bin/env bash
# The primary's WAL file system fills up while the application writes, and a burst of WAL
# needs new segments. The primary can no longer commit; the cluster must move the primary role
# to a standby, and once space is free again the old primary rejoins as a standby, with
# nothing acknowledged lost.
source "$(dirname "$0")/lib.sh"

IMG=$WORK/wal.img
MNT=$WORK/walfs
truncate -s 192M "$IMG"
mkfs.ext4 -q -F "$IMG" || fail "mkfs"
mkdir -p "$MNT"
mount -o loop "$IMG" "$MNT" || fail "mount the WAL file system"
FAULT_CLEANUP="umount -l '$MNT'"
chown "$RUN_UID:$RUN_GID" "$MNT"
INITDB_ARGS="--waldir=$MNT/pg_wal"

cluster
# Little WAL kept around, so that the small file system holds the steady state.
q 1 "ALTER SYSTEM SET wal_keep_size = 0" >/dev/null
q 1 "ALTER SYSTEM SET max_wal_size = '64MB'" >/dev/null
q 1 "ALTER SYSTEM SET min_wal_size = '32MB'" >/dev/null
q 1 "SELECT pg_reload_conf()" >/dev/null
start_writer
waitfor "writes flow" 30 'writes_progress 2'
expect_eq "pg1 is the primary" "$(primary_id)" 1

dd if=/dev/zero of="$MNT/filler" bs=1M status=none 2>/dev/null
fault_log "pg1's WAL file system is full ($(df -h --output=avail "$MNT" | tail -1 | tr -d ' ') left)"
# The server reuses WAL segments it already has; a burst of WAL needs new ones.
for i in $(seq 1 12); do
    q 1 "SELECT pg_switch_wal()" >/dev/null
    q 1 "CREATE TABLE IF NOT EXISTS junk AS SELECT 1 AS x; INSERT INTO junk SELECT generate_series(1, 100000)" >/dev/null
    grep -q "No space left on device" "$WORK/n1.log" && break
done
waitfor "another member is promoted" 120 'new_primary_besides 1'
waitfor "writes flow through the new primary" 30 'writes_progress 3'
check "pg1 ran out of space" 'grep -q "No space left on device" "$WORK/n1.log"'

rm -f "$MNT/filler"
fault_log "space freed on pg1's WAL file system"
waitfor "pg1 rejoins as a standby" 180 '[ "$(q 1 "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
passed
