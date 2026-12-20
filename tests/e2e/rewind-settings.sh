#!/usr/bin/env bash
# bootstrap and join refuse a server that pg_rewind could not rewind (neither data checksums
# nor wal_log_hints), and the worker warns about it; with wal_log_hints on both go ahead.
source "$(dirname "$0")/lib.sh"

# initdb of PostgreSQL 18 turns data checksums on unless told not to.
NO_CHECKSUMS=
[ "$PG_MAJOR" -ge 18 ] && NO_CHECKSUMS=--no-data-checksums

d=$(datadir 1)
"$BIN/initdb" -D "$d" -A trust -U postgres $NO_CHECKSUMS >/dev/null || fail "initdb pg1"
{ member_conf 1; echo "wal_log_hints = off"; } >>"$d/postgresql.conf"
start_pg 1
NODES="$NODES 1"
q 1 "CREATE EXTENSION pg_synod" >/dev/null
expect_eq "no data checksums" "$(q 1 "SHOW data_checksums")" off
waitfor "pg1 ready to bootstrap" 20 '[ "$(q 1 "SELECT raft_state FROM synod.local_status()")" = learner ]'
check "the worker warns" 'grep -q "WARNING:  pg_synod: pg_rewind needs data checksums or wal_log_hints" "$WORK/n1.log"'
check "bootstrap is refused" 'q 1 "SELECT synod.bootstrap()" | grep -q "cannot bootstrap: pg_rewind needs data checksums or wal_log_hints"'
expect_eq "nothing was bootstrapped" "$(q 1 "SELECT raft_state FROM synod.local_status()")" learner

say "wal_log_hints on"
echo "wal_log_hints = on" >>"$d/postgresql.conf"
stop_pg 1
start_pg 1
waitfor "pg1 ready to bootstrap" 20 '[ "$(q 1 "SELECT raft_state FROM synod.local_status()")" = learner ]'
check "bootstrap goes ahead" 'q 1 "SELECT synod.bootstrap()" | grep -q bootstrapped'

say "a member copied with wal_log_hints off"
"$SYNOD" clone -D "$(datadir 2)" --source "host=$SOCK port=$(pg_port 1) user=postgres" \
    --node-id 2 --node-name pg2 --local-address "$(raft_addr 2)" \
    --replication-conninfo "host=$SOCK port=$(pg_port 2) user=postgres" \
    --set "port=$(pg_port 2)" --set "synod.http_address=127.0.0.1:$(http_port 2)" \
    --set "wal_log_hints=off" --pg-basebackup "$BIN/pg_basebackup" >/dev/null || fail "clone pg2"
start_pg 2
NODES="$NODES 2"
check "join is refused" 'q 2 "SELECT synod.join()" | grep -q "cannot join: pg_rewind needs data checksums or wal_log_hints"'
expect_eq "pg1 has one member" "$(q 1 "SELECT count(*) FROM synod.members()")" 1
"$BIN/psql" -h "$SOCK" -p "$(pg_port 2)" -U postgres -X -q -c "ALTER SYSTEM SET wal_log_hints = on" ||
    fail "setting wal_log_hints on pg2"
stop_pg 2
start_pg 2
check "join goes ahead" 'q 2 "SELECT synod.join()" | grep -q joined'
waitfor "the cluster is healthy" 60 healthy
passed
