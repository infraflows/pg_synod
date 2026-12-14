#!/usr/bin/env bash
# Automatic reclone: a standby whose WAL the primary no longer keeps (its slot lost the WAL
# past max_slot_wal_keep_size) is copied afresh, keeping its identity.
source "$(dirname "$0")/lib.sh"

init_primary 1 "max_slot_wal_keep_size = '32MB'" "max_wal_size = '64MB'" "synod.reclone_after = '10s'"
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy

say "pg2 stops; the primary writes past max_slot_wal_keep_size"
hold 2
stop_pg 2
q 1 "CREATE TABLE big AS SELECT g, repeat('x', 100) AS pad FROM generate_series(1, 600000) g" >/dev/null
for i in 1 2 3; do q 1 "SELECT pg_switch_wal()" >/dev/null; q 1 "CHECKPOINT" >/dev/null; done
waitfor "the primary replaces the lost slot" 30 'grep -q "replication slot synod_pg_2 lost its WAL" "$WORK/n1.log"'

say "pg2 comes back"
release 2
waitfor "pg2 cannot stream" 30 'grep -q "has already been removed" "$WORK/n2.log"'
waitfor "pg2 is copied afresh" 120 'grep -q "copied the data afresh" "$WORK/supervisor.log"'
waitfor "pg2 streams again" 60 '[ "$(http_code 2 /replica)" = 200 ]'
expect_eq "pg2 has every row" "$(q 2 "SELECT count(*) FROM big")" 600000
expect_eq "pg2 keeps its identity" "$(q 2 "SELECT node_name FROM synod.local_status()")" pg2
waitfor "the cluster is healthy" 60 healthy
passed
