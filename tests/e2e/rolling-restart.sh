#!/usr/bin/env bash
# Rolling restart: a cluster-wide setting that needs a restart shows as pending on every
# member; synod.restart() then restarts the standbys one at a time and finally the primary,
# after a switchover to a restarted standby. Afterwards every member runs with the setting,
# nothing is pending and no row is lost.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy
q 1 "CREATE TABLE t(v int); INSERT INTO t SELECT generate_series(1, 100)" >/dev/null

q 1 "SELECT synod.set_setting('max_connections', '150')" >/dev/null
waitfor "every member reports the pending restart" 30 \
    '[ "$(q 2 "SELECT count(*) FROM synod.members() WHERE '"'"'max_connections'"'"' = ANY(pending_restart)")" = 3 ]'
check "synod status lists it" \
    '"$SYNOD" status --address "$(raft_addr 2)" | grep -q "pg1 needs a restart for: max_connections"'

expect_eq "the standbys go first, the primary last" "$(q 1 "SELECT synod.restart()")" \
    "restarting pg2, then pg3, then pg1"
waitfor "the rolling restart finishes" 180 'status_json | grep -q "^  \"restart\": null"'
waitfor "the cluster is healthy" 60 healthy
for n in 1 2 3; do
    expect_eq "pg$n runs with the new setting" "$(q "$n" "SHOW max_connections")" 150
done
expect_eq "nothing is pending any more" \
    "$(q 2 "SELECT count(*) FROM synod.members() WHERE cardinality(pending_restart) > 0")" 0
P=$(primary_name)
check "the primary handed over once ($P)" '[ "$P" != pg1 ] && [ -n "$P" ]'
expect_eq "no row is lost" "$(q "${P#pg}" "SELECT count(*) FROM t")" 100
expect_eq "synod.restart() finds nothing more to do" "$(q 1 "SELECT synod.restart()")" \
    "no member needs a restart"
passed
