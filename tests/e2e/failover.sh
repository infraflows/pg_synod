#!/usr/bin/env bash
# Failover, rejoin, switchover and a full restart: three members and a witness.
source "$(dirname "$0")/lib.sh"

init_primary 1
# The clone leaves its slot on pg1 with WAL reserved, before the member starts and joins.
before_start() {
    [ "$1" = 1 ] && return
    expect_eq "pg1 keeps WAL for the copy of pg$1" \
        "$(q 1 "SELECT restart_lsn IS NOT NULL FROM pg_replication_slots WHERE slot_name = 'synod_pg_$1'")" t
}
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy
expect_eq "/primary on pg1" "$(http_code 1 /primary)" 200
expect_eq "/replica on pg2" "$(http_code 2 /replica)" 200
check "the leader exports metrics" 'curl -s http://127.0.0.1:$(http_port 1)/metrics | grep -q "^synod_role{role=\"primary\"} 1$"'

CONNINFO=$("$SYNODCTL" conninfo --address "$(raft_addr 2)" --dbname postgres --user postgres)
q 1 "CREATE TABLE t(v int); INSERT INTO t SELECT generate_series(1, 100)" >/dev/null
expect_eq "the primary conninfo lands on pg1" "$("$BIN/psql" "$CONNINFO" -XAtc "SHOW synod.node_name")" pg1

say "pg1 crashes"
hold 1
stop_pg 1 immediate
waitfor "another member is promoted" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
NEW=$(primary_name)
waitfor "a write through the same conninfo succeeds" 30 '"$BIN/psql" "$CONNINFO" -XAtc "INSERT INTO t VALUES (101)" >/dev/null 2>&1'
expect_eq "it lands on the new primary" "$("$BIN/psql" "$CONNINFO" -XAtc "SHOW synod.node_name")" "$NEW"
expect_eq "no committed row is lost" "$("$BIN/psql" "$CONNINFO" -XAtc "SELECT count(*) FROM t")" 101

say "pg1 comes back"
release 1
waitfor "pg1 rejoins as a replica" 90 '[ "$(http_code 1 /replica)" = 200 ]'
waitfor "the cluster is healthy" 60 healthy
expect_eq "pg1 has every row" "$(q 1 "SELECT count(*) FROM t")" 101

say "switchover back to pg1"
q 2 "SELECT synod.switchover(1)" >/dev/null
waitfor "pg1 is the primary" 60 '[ "$(primary_name)" = pg1 ] && [ "$(http_code 1 /primary)" = 200 ]'
waitfor "the cluster is healthy" 90 healthy

say "the whole cluster restarts"
for n in 1 2 3; do hold "$n"; stop_pg "$n"; done
for n in 1 2 3; do release "$n"; done
waitfor "the cluster is healthy again" 120 healthy
check "it has a primary" '[ -n "$(primary_name)" ] && [ "$(primary_name)" != null ]'
P=$(primary_name)
expect_eq "every row survives" "$(q "${P#pg}" "SELECT count(*) FROM t")" 101
passed
