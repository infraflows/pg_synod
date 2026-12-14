#!/usr/bin/env bash
# Logical slot failover (synod.failover_slots). On PostgreSQL 17+ a failover slot survives a
# failover and the old primary's leftover copy is replaced when it rejoins; before 17 the
# setting only warns and writes nothing the server would not know.
source "$(dirname "$0")/lib.sh"

init_primary 1 "wal_level = logical" "synod.failover_slots = on"
add_member 2
start_witness
waitfor "the cluster is healthy" 60 healthy
q 1 "CREATE TABLE t(v int)" >/dev/null
slot() { q "$1" "SELECT format('%s %s', synced, confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name = 'app' AND NOT temporary"; }

if [ "$PG_MAJOR" -lt 17 ]; then
    check "it warns" 'grep -q "synod.failover_slots needs PostgreSQL 17" "$WORK/n1.log"'
    check "managed.conf has no slot settings" '! grep -q "sync_replication_slots\|synchronized_standby_slots\|hot_standby_feedback" "$(datadir 2)/pg_synod/managed.conf"'
    passed
    exit 0
fi

expect_eq "the primary holds logical walsenders for pg2" "$(q 1 "SHOW synchronized_standby_slots")" synod_pg_2
expect_eq "pg2 synchronizes slots" "$(q 2 "SHOW sync_replication_slots") $(q 2 "SHOW hot_standby_feedback")" "on on"
q 1 "SELECT pg_create_logical_replication_slot('app', 'test_decoding', false, false, true)" >/dev/null
consume() { q "$1" "SELECT count(*) FROM pg_logical_slot_get_changes('app', NULL, NULL)" >/dev/null; }
advance() { q "$1" "INSERT INTO t VALUES (0)" >/dev/null; consume "$1"; q "$1" "SELECT pg_log_standby_snapshot()" >/dev/null; }
waitfor "the slot is synchronized to pg2" 120 'advance 1; [ "$(slot 2)" = "t $(q 1 "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '"'app'"'")" ]'
q 1 "INSERT INTO t VALUES (42)" >/dev/null

say "pg1 crashes"
stop_pg 1 immediate
waitfor "pg2 is promoted" 60 '[ "$(q 2 "SELECT pg_is_in_recovery()")" = f ]'
check "the slot survives on pg2" '[ -n "$(slot 2)" ]'

say "pg1 rejoins"
preflight 1 >/dev/null
start_pg 1
waitfor "pg1 streams from pg2" 60 '[ "$(q 2 "SELECT count(*) FROM pg_stat_replication WHERE application_name = '"'pg1'"'")" = 1 ]'
expect_eq "the consumer gets the last commit before the failover" \
    "$(q 2 "SELECT string_agg(data, ' | ') FROM pg_logical_slot_get_changes('app', NULL, NULL) WHERE data LIKE 'table%'")" \
    "table public.t: INSERT: v[integer]:42"
waitfor "pg1 replaced its leftover slot" 30 'grep -q "dropping logical replication slot app" "$WORK/n1.log"'
waitfor "pg1 synchronizes the slot from pg2" 120 'advance 2; [ "$(slot 1)" = "t $(q 2 "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '"'app'"'")" ]'
passed
