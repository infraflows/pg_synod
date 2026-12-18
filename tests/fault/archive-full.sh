#!/usr/bin/env bash
# The archive's file system fills up while the application writes, and then the primary is
# cut off. The standbys keep the WAL the primary could not archive, the new primary archives
# it once there is space again, and a base backup plus the archive restores every
# acknowledged write.
source "$(dirname "$0")/lib.sh"

IMG=$WORK/archive.img
MNT=$WORK/archfs
ARCHIVE=$MNT/archive
truncate -s 1G "$IMG"
mkfs.ext4 -q -F "$IMG" || fail "mkfs"
mkdir -p "$MNT"
mount -o loop "$IMG" "$MNT" || fail "mount the archive file system"
FAULT_CLEANUP="umount -l '$MNT'"
install -d -o "$RUN_UID" -g "$RUN_GID" "$ARCHIVE"
# Archives a segment; a file archived already counts as archived when its content is the same.
cat >"$WORK/archive.sh" <<EOF
#!/bin/sh
if [ -f "$ARCHIVE/\$2" ]; then cmp -s "\$1" "$ARCHIVE/\$2"; exit \$?; fi
cp "\$1" "$ARCHIVE/\$2.tmp" && mv "$ARCHIVE/\$2.tmp" "$ARCHIVE/\$2"
EOF
chmod 755 "$WORK/archive.sh"

cluster
# Little WAL kept around: a restartpoint on a standby removes what no slot keeps.
for setting in "archive_mode=on" "archive_command=$WORK/archive.sh %p %f" \
    "restore_command=cp $ARCHIVE/%f %p" "wal_keep_size=0" "max_wal_size=64MB" "min_wal_size=32MB"; do
    q 1 "SELECT synod.set_setting('${setting%%=*}', '${setting#*=}')" >/dev/null
done
# shellcheck disable=SC2086
# Every data member, not only those that already report archive_mode as pending.
in_ns c "$SYNOD" restart --all --address "$(raft_addr 1)" $CTL_ARGS --timeout 300 >>"$WORK/restart.log" 2>&1 ||
    fail "the rolling restart for archive_mode"
for n in $MEMBERS; do
    waitfor "pg$n runs with archive_mode = on" 60 '[ "$(q '"$n"' "SHOW archive_mode")" = on ]'
done
waitfor "the cluster is healthy" 90 healthy
P=$(primary_id)

as_pg "$P" "$BIN/pg_basebackup" -D "$WORK/backup" -h "$(ip_of "$P")" -U postgres \
    --wal-method=none --checkpoint=fast >>"$WORK/backup.log" 2>&1 || fail "base backup"
waitfor "the cluster knows the archiving progress" 60 'status_json | grep -q "\"archived\": \"[0-9A-F]"'
start_writer
waitfor "writes flow" 30 'writes_progress 2'

dd if=/dev/zero of="$MNT/filler" bs=1M status=none 2>/dev/null
fault_log "the archive file system is full ($(df -h --output=avail "$MNT" | tail -1 | tr -d ' ') left)"
q "$P" "CREATE TABLE junk(x int)" >/dev/null
for i in $(seq 1 16); do
    q "$P" "INSERT INTO junk SELECT generate_series(1, 100000); SELECT pg_switch_wal()" >/dev/null
done
q "$P" "CHECKPOINT" >/dev/null
for n in $MEMBERS; do [ "$n" != "$P" ] && q "$n" "CHECKPOINT" >/dev/null; done
check "pg$P cannot archive" 'grep -q "archive command failed" "$WORK/n$P.log"'

isolate "$P"
waitfor "another member is promoted" 60 'new_primary_besides '"$P"
waitfor "writes flow through the new primary" 30 'writes_progress 3'
N=$(primary_id)
waitfor "pg$N hands the old timeline's segments to its archiver" 30 \
    'grep -q "WAL segments of earlier timelines to the archiver" "$WORK/n$N.log"'
check "none of them is gone" '! grep -q "are gone from pg_wal" "$WORK/n$N.log"'

rm -f "$MNT/filler"
fault_log "space freed on the archive file system"
heal
waitfor "pg$P rejoins as a standby" 180 '[ "$(q "$P" "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
N=$(primary_id)
SEG=$(q "$N" "SELECT pg_walfile_name(pg_switch_wal())")
waitfor "pg$N archived everything" 240 '[ -f "$ARCHIVE/$SEG" ]'

say "the base backup and the archive restore every acknowledged write"
R=$WORK/restored
cp -a "$WORK/backup" "$R"
rm -rf "$R/pg_synod"
install -d -o "$RUN_UID" -g "$RUN_GID" "$WORK/sockr"
cat >>"$R/postgresql.auto.conf" <<EOF
shared_preload_libraries = ''
listen_addresses = ''
unix_socket_directories = '$WORK/sockr'
archive_mode = off
synchronous_standby_names = ''
restore_command = 'cp $ARCHIVE/%f %p'
recovery_target_timeline = 'latest'
EOF
touch "$R/recovery.signal"
chown -R "$RUN_UID:$RUN_GID" "$R"
restored() { as_pg c "$BIN/psql" -h "$WORK/sockr" -U postgres -X -At -c "$1" 2>&1; }
as_pg c "$BIN/pg_ctl" -D "$R" -l "$WORK/restored.log" -w -t 300 start >/dev/null ||
    fail "the restored copy does not start"
waitfor "it reaches the end of the archive" 300 '[ "$(restored "SELECT pg_is_in_recovery()")" = f ]'
restored "SELECT id FROM t" | sort >"$WORK/restored-ids"
comm -23 "$WORK/acked.sorted" "$WORK/restored-ids" >"$WORK/restored-lost"
check "it has every acknowledged write" '[ ! -s "$WORK/restored-lost" ]'
as_pg c "$BIN/pg_ctl" -D "$R" -m immediate -w stop >/dev/null 2>&1
passed
