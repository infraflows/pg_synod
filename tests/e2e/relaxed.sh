#!/usr/bin/env bash
# Relaxed sync mode: with its only standby gone, the primary degrades to asynchronous
# replication and keeps accepting writes; synchronous replication returns with the standby.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
start_witness
waitfor "the cluster is healthy" 60 healthy
q 1 "SELECT synod.set_sync_mode('relaxed')" >/dev/null
q 1 "CREATE TABLE t(v int)" >/dev/null

say "pg1 crashes"
stop_pg 1 immediate
waitfor "pg2 is promoted" 60 '[ "$(q 2 "SELECT pg_is_in_recovery()")" = f ]'
waitfor "replication degrades to asynchronous" 30 'status_json | grep -q "\"degraded\": true"'
expect_eq "pg2 accepts writes on its own" "$(q 2 "INSERT INTO t VALUES (1)")" "INSERT 0 1"

say "pg1 comes back"
preflight 1 >/dev/null
start_pg 1
waitfor "synchronous replication returns" 60 'status_json | grep -q "\"degraded\": false"'
waitfor "the cluster is healthy" 60 healthy
expect_eq "pg1 has the write made while degraded" "$(q 1 "SELECT count(*) FROM t")" 1
passed
