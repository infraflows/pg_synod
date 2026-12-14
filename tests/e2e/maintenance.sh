#!/usr/bin/env bash
# Maintenance mode: with automatic failover paused, the primary restarts in place and stays
# the primary, and a primary that is down for longer than the failover timeout is not
# replaced. Once resumed, the cluster is healthy again and fails over as usual.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy
q 1 "CREATE TABLE t(v int); INSERT INTO t VALUES (1)" >/dev/null
# settled_on N: member N is the primary, out of recovery, and no primary transition is going on.
settled_on() {
    status_json >"$WORK/s.json" &&
        grep -q '^  "primary": "pg'"$1"'"' "$WORK/s.json" &&
        grep -q '^  "transition": null' "$WORK/s.json" &&
        [ "$(q "$1" "SELECT pg_is_in_recovery()")" = f ]
}

q 1 "SELECT synod.pause()" >/dev/null
waitfor "status reports maintenance mode" 10 'status_json | grep -q "\"failover_paused\": true"'
expect_eq "cluster_status() shows the pause" "$(q 2 "SELECT failover_paused FROM synod.cluster_status()")" t

say "pg1 restarts in place"
stop_pg 1 fast
waitfor "pg1 is the primary again" 60 'settled_on 1'
# A CTE, so that psql prints the value alone, without the INSERT command tag.
waitfor "it takes writes" 30 '[ "$(q 1 "WITH i AS (INSERT INTO t VALUES (2) RETURNING v) SELECT v FROM i")" = 2 ]'

say "pg1 is down for longer than the failover timeout"
hold 1
stop_pg 1 fast
sleep 12
expect_eq "no standby took over" "$(primary_name)" pg1
for n in 2 3; do expect_eq "pg$n is still a standby" "$(q "$n" "SELECT pg_is_in_recovery()")" t; done
release 1
waitfor "pg1 is back as the primary" 60 'settled_on 1'
check "no row is lost" '[ "$(q 1 "SELECT count(*) FROM t")" = 2 ]'

q 2 "SELECT synod.resume()" >/dev/null
waitfor "the cluster is healthy once resumed" 60 healthy

say "pg1 crashes after resuming"
hold 1
stop_pg 1 immediate
waitfor "another member is promoted" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
release 1
waitfor "the cluster is healthy" 90 healthy
passed
