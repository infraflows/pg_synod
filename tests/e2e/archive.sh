#!/usr/bin/env bash
# WAL archiving across a failover, and copies restored from a backup.
#
# While the archive is unreachable, the standbys keep the WAL the primary has not archived;
# when the primary dies, the new one archives what its predecessor could not, so a base
# backup plus the archive restore every committed row. Then a member is copied afresh from
# that backup (synod.clone_command) and a new one is cloned from it (synod clone
# --clone-command); both catch up from the archive.
source "$(dirname "$0")/lib.sh"

ARCHIVE=$WORK/archive
BACKUP=$WORK/backup
mkdir -p "$ARCHIVE"
# Archives a segment unless $WORK/archive.down exists. A file archived already counts as
# archived when its content is the same, as PostgreSQL recommends.
cat >"$WORK/archive.sh" <<EOF
#!/bin/sh
[ -f "$WORK/archive.down" ] && exit 1
if [ -f "$ARCHIVE/\$2" ]; then cmp -s "\$1" "$ARCHIVE/\$2"; exit \$?; fi
cp "\$1" "$ARCHIVE/\$2.tmp" && mv "$ARCHIVE/\$2.tmp" "$ARCHIVE/\$2"
EOF
chmod +x "$WORK/archive.sh"

# Small WAL limits, so that a restartpoint on a standby removes what nothing keeps.
# A short stall timeout, so that a stalled archiver shows within the test.
init_primary 1 "archive_mode = on" "max_wal_size = '32MB'" "min_wal_size = '32MB'" \
    "synod.archive_stall_timeout = '3s'"
q 1 "SELECT synod.set_setting('archive_command', '$WORK/archive.sh %p %f')" >/dev/null
q 1 "SELECT synod.set_setting('restore_command', 'cp $ARCHIVE/%f %p')" >/dev/null
waitfor "pg1 archives" 20 '[ "$(q 1 "SHOW archive_command")" = "$WORK/archive.sh %p %f" ]'
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy

# Segments the archiver has yet to do on member N.
unarchived() {
    q "$1" "SELECT count(*) FROM pg_ls_dir('pg_wal/archive_status') f WHERE f LIKE '%.ready'"
}

say "a base backup that needs the archive"
"$BIN/pg_basebackup" -D "$BACKUP" -h "$SOCK" -p "$(pg_port 1)" -U postgres \
    --wal-method=none --checkpoint=fast || fail "base backup"
q 1 "CREATE TABLE t(v int); INSERT INTO t SELECT generate_series(1, 1000)" >/dev/null
SEG=$(q 1 "SELECT pg_walfile_name(pg_switch_wal())")
waitfor "pg1 archived everything" 30 '[ -f "$ARCHIVE/$SEG" ]'
waitfor "the cluster knows the archiving progress" 30 'status_json | grep -q "\"archived\": \"[0-9A-F]"'
for n in 2 3; do
    waitfor "pg$n keeps the WAL not archived yet" 20 \
        '[ "$(q '"$n"' "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '"'synod_archive'"'")" = 1 ]'
done

say "the archive goes down; pg1 keeps writing"
touch "$WORK/archive.down"
for i in 1 2 3 4 5 6; do
    q 1 "INSERT INTO t SELECT generate_series(1, 1000); SELECT pg_switch_wal()" >/dev/null
done
q 1 "CHECKPOINT" >/dev/null
LSN=$(q 1 "SELECT pg_current_wal_flush_lsn()")
for n in 2 3; do
    waitfor "pg$n replayed it" 30 '[ "$(q '"$n"' "SELECT pg_last_wal_replay_lsn() >= '"'$LSN'"'")" = t ]'
    q "$n" "CHECKPOINT" >/dev/null
done
check "pg1 could not archive" '[ "$(unarchived 1)" -ge 6 ]'
metric() { curl -s "http://127.0.0.1:$(http_port "$1")/metrics" | sed -n "s/^$2 //p"; }
# The metrics follow the control loop, a round behind pg_wal.
waitfor "pg1's metrics count the waiting segments" 10 '[ "$(metric 1 synod_archive_waiting_segments)" -ge 6 ]'
waitfor "pg2's metrics show the WAL its slot keeps" 10 \
    '[ "$(metric 2 synod_archive_slot_retained_bytes | cut -d. -f1)" -ge $((5 * 16 * 1024 * 1024)) ]'
waitfor "synod status reports the stalled archiver" 30 \
    '"$SYNOD" status --address "$(raft_addr 2)" | grep -q "archiving on pg1 has made no progress"'
check "the cluster counts as degraded" '! "$SYNOD" status --address "$(raft_addr 2)" >/dev/null'

say "pg1 crashes"
hold 1
stop_pg 1 immediate
waitfor "another member is promoted" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
NEW=$(primary_name)
N=${NEW#pg}
waitfor "$NEW hands the old timeline's segments to its archiver" 30 \
    'grep -q "WAL segments of earlier timelines to the archiver" "$WORK/n$N.log"'
check "none of them is gone" '! grep -q "are gone from pg_wal" "$WORK/n$N.log"'
q "$N" "INSERT INTO t SELECT generate_series(1, 1000)" >/dev/null
ROWS=$(q "$N" "SELECT count(*) FROM t")
expect_eq "every committed row survived" "$ROWS" 8000

say "the archive is back"
rm -f "$WORK/archive.down"
SEG=$(q "$N" "SELECT pg_walfile_name(pg_switch_wal())")
waitfor "$NEW archived everything" 120 \
    '[ -f "$ARCHIVE/$SEG" ] && [ "$(unarchived '"$N"')" = 0 ]'

say "the backup and the archive restore every row"
P=$WORK/pitr
cp -R "$BACKUP" "$P"
chmod 700 "$P"
rm -rf "$P/pg_synod"
cat >>"$P/postgresql.auto.conf" <<EOF
shared_preload_libraries = ''
port = $((PORT_BASE + 60))
archive_mode = off
synchronous_standby_names = ''
restore_command = 'cp $ARCHIVE/%f %p'
recovery_target_timeline = 'latest'
EOF
touch "$P/recovery.signal"
"$BIN/pg_ctl" -D "$P" -l "$WORK/pitr.log" -w -t 120 start >/dev/null || fail "the restored copy does not start"
pitr() { "$BIN/psql" -h "$SOCK" -p $((PORT_BASE + 60)) -U postgres -X -At -c "$1" 2>&1; }
waitfor "the restored copy reaches the end of the archive" 120 '[ "$(pitr "SELECT pg_is_in_recovery()")" = f ]'
expect_eq "it has every row" "$(pitr "SELECT count(*) FROM t")" "$ROWS"
"$BIN/pg_ctl" -D "$P" -m immediate -w stop >/dev/null 2>&1

say "pg1 is copied afresh from the backup"
release 1
waitfor "pg1 rejoins as a replica" 120 '[ "$(http_code 1 /replica)" = 200 ]'
echo "synod.clone_command = 'cp -R $BACKUP/. %p'" >>"$(datadir 1)/postgresql.conf"
hold 1
stop_pg 1
echo "host=$SOCK port=$(pg_port "$N") user=postgres" >"$(datadir 1)/pg_synod/needs_reclone"
release 1
waitfor "pg1 is restored from the backup" 120 'grep -q "restored the data from a backup" "$WORK/supervisor.log"'
waitfor "pg1 catches up and streams" 120 '[ "$(http_code 1 /replica)" = 200 ]'
waitfor "pg1 has every row" 30 '[ "$(q 1 "SELECT count(*) FROM t")" = "$ROWS" ]'
expect_eq "pg1 keeps its identity" "$(q 1 "SELECT node_name FROM synod.local_status()")" pg1

say "a new member is cloned from the backup"
"$SYNOD" clone -D "$(datadir 4)" --target "$(raft_addr "$N")" \
    --clone-command "cp -R $BACKUP/. %p" \
    --node-id 4 --node-name pg4 --local-address "$(raft_addr 4)" \
    --replication-conninfo "host=$SOCK port=$(pg_port 4) user=postgres" \
    --set "port=$(pg_port 4)" --set "synod.http_address=127.0.0.1:$(http_port 4)" \
    >"$WORK/clone4.log" 2>&1 || { cat "$WORK/clone4.log"; fail "clone pg4"; }
check "the clone has the cluster's restore_command" 'grep -q "restore_command" "$(datadir 4)/pg_synod/managed.conf"'
start_pg 4
NODES="$NODES 4"
q 4 "SELECT synod.join()" | grep -q joined || fail "pg4 joins"
waitfor "pg4 streams" 120 '[ "$(http_code 4 /replica)" = 200 ]'
waitfor "pg4 has every row" 30 '[ "$(q 4 "SELECT count(*) FROM t")" = "$ROWS" ]'
waitfor "the cluster is healthy" 60 healthy
passed
