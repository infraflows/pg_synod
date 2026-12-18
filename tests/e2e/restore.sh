#!/usr/bin/env bash
# A new cluster from a backup, recovered to just before a table was dropped by mistake
# (synod restore), next to the old cluster, which keeps running untouched. The new cluster
# keeps the old one's settings but archives into its own archive, and grows a second member.
source "$(dirname "$0")/lib.sh"

ARCHIVE=$WORK/archive
NEW_ARCHIVE=$WORK/archive-new
BACKUP=$WORK/backup
mkdir -p "$ARCHIVE" "$NEW_ARCHIVE"

init_primary 1 "archive_mode = on"
q 1 "SELECT synod.set_setting('archive_command', 'test ! -f $ARCHIVE/%f && cp %p $ARCHIVE/%f')" >/dev/null
q 1 "SELECT synod.set_setting('restore_command', 'cp $ARCHIVE/%f %p')" >/dev/null
q 1 "SELECT synod.set_setting('work_mem', '12MB')" >/dev/null
waitfor "pg1 archives" 20 '[ "$(q 1 "SHOW work_mem")" = 12MB ]'
add_member 2
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy

"$BIN/pg_basebackup" -D "$BACKUP" -h "$SOCK" -p "$(pg_port 1)" -U postgres \
    --wal-method=none --checkpoint=fast || fail "base backup"
q 1 "CREATE TABLE t(v int); INSERT INTO t SELECT generate_series(1, 1000)" >/dev/null
TARGET=$(q 1 "SELECT now()")
sleep 1
say "the mistake: t is dropped"
q 1 "DROP TABLE t; CREATE TABLE later(v int)" >/dev/null
SEG=$(q 1 "SELECT pg_walfile_name(pg_switch_wal())")
waitfor "pg1 archived it" 30 '[ -f "$ARCHIVE/$SEG" ]'

say "a new cluster from the backup, as of $TARGET"
"$SYNOD" restore -D "$(datadir 5)" --clone-command "cp -R $BACKUP/. %p" --target-time "$TARGET" \
    --node-id 5 --node-name r5 --local-address "$(raft_addr 5)" \
    --replication-conninfo "host=$SOCK port=$(pg_port 5) user=postgres" \
    --set "port=$(pg_port 5)" --set "synod.http_address=127.0.0.1:$(http_port 5)" \
    --set "synod.group_name=restored" --set "synod.seeds=$(raft_addr 5)" \
    --cluster-set "archive_command=test ! -f $NEW_ARCHIVE/%f && cp %p $NEW_ARCHIVE/%f" \
    >"$WORK/restore.log" 2>&1 || { cat "$WORK/restore.log"; fail "synod restore"; }
check "no warning" '! grep -q warning "$WORK/restore.log"'
start_pg 5
NODES="$NODES 5"
waitfor "r5 reaches the target and leaves recovery" 60 '[ "$(q 5 "SELECT pg_is_in_recovery()")" = f ]'
expect_eq "t is back" "$(q 5 "SELECT count(*) FROM t")" 1000
check "what came after the target is not" '! q 5 "SELECT 1 FROM later" | grep -q "^1$"'
check "nothing joined the old cluster" '! status_json | grep -q r5'

q 5 "SELECT synod.bootstrap()" >"$WORK/bootstrap.out"
check "r5 bootstraps the new cluster with the old settings" \
    'grep -q "bootstrapped cluster \"restored\".*keeping 3 cluster setting" "$WORK/bootstrap.out"'
expect_eq "the new cluster archives into its own archive" \
    "$(q 5 "SELECT value FROM synod.settings() WHERE name = 'archive_command'")" \
    "test ! -f $NEW_ARCHIVE/%f && cp %p $NEW_ARCHIVE/%f"
waitfor "the recovery target is gone from managed.conf" 20 \
    '! grep -q recovery_target "$(datadir 5)/pg_synod/managed.conf"'
expect_eq "work_mem carried over" "$(q 5 "SHOW work_mem")" 12MB
SEG=$(q 5 "SELECT pg_walfile_name(pg_switch_wal())")
waitfor "r5 archives into the new archive" 30 '[ -f "$NEW_ARCHIVE/$SEG" ]'

say "the new cluster grows a second member"
CLONE_TARGET=$(raft_addr 5) add_member 6
waitfor "pg6 streams from r5" 60 '[ "$(http_code 6 /replica)" = 200 ]'
waitfor "pg6 has t" 30 '[ "$(q 6 "SELECT count(*) FROM t")" = 1000 ]'
waitfor "the new cluster is healthy" 60 \
    '"$SYNOD" status --address "$(raft_addr 5)" >/dev/null'
check "no member needs a restart" '! "$SYNOD" status --address "$(raft_addr 5)" | grep -q "needs a restart"'

expect_eq "the old cluster still has later" "$(q 1 "SELECT count(*) FROM later")" 0
waitfor "the old cluster is healthy" 30 '"$SYNOD" status --address "$(raft_addr 1)" >/dev/null'
passed
