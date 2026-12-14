#!/usr/bin/env bash
# Read consistency on a standby: read-your-writes with synod.wait_for_lsn() and BEFORE with
# synod.read_consistency, against a standby that applies commits two seconds late.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
start_witness
waitfor "the cluster is healthy" 60 healthy
q 1 "CREATE TABLE t(v int); INSERT INTO t VALUES (1)" >/dev/null

LSN=$(qq 1 -c "INSERT INTO t VALUES (2)" -c "SELECT synod.last_commit_lsn()" | tail -1)
expect_eq "read-your-writes" "$(q 2 "SELECT synod.wait_for_lsn('$LSN') || ' ' || count(*) FROM t")" "true 2"

q 2 "ALTER SYSTEM SET recovery_min_apply_delay = '2s'" >/dev/null
q 2 "SELECT pg_reload_conf()" >/dev/null
sleep 1
before() { qq 2 -c "SET synod.read_consistency = before" "$@" | tail -1; }

q 1 "INSERT INTO t VALUES (3)" >/dev/null
expect_eq "eventual reads what the standby has" "$(q 2 "SELECT count(*) FROM t")" 2
expect_eq "before waits for the commit" "$(before -c "SELECT count(*) FROM t")" 3
q 1 "INSERT INTO t VALUES (4)" >/dev/null
expect_eq "prepared statements wait too" "$(before -c "PREPARE c AS SELECT count(*) FROM t" -c "EXECUTE c")" 4
q 1 "INSERT INTO t VALUES (5)" >/dev/null
check "before fails at its timeout" \
    'before -c "SET synod.read_wait_timeout = 300" -c "SELECT count(*) FROM t" | grep -q "read consistency timeout"'
LSN=$(qq 1 -c "INSERT INTO t VALUES (6)" -c "SELECT synod.last_commit_lsn()" | tail -1)
expect_eq "wait_for_lsn gives up at its timeout" "$(q 2 "SELECT synod.wait_for_lsn('$LSN', 100)")" f
expect_eq "and succeeds with time" "$(q 2 "SELECT synod.wait_for_lsn('$LSN')")" t
q 1 "INSERT INTO t VALUES (7)" >/dev/null
expect_eq "wait_for_primary before a repeatable read transaction" \
    "$(qq 2 -c "SELECT synod.wait_for_primary() IS NOT NULL" -c "BEGIN ISOLATION LEVEL REPEATABLE READ" \
        -c "SELECT count(*) FROM t" -c "COMMIT" | sed -n 3p)" 7
passed
