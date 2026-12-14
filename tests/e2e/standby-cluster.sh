#!/usr/bin/env bash
# A standby cluster: cluster B (pg4, pg5, witness 8) follows cluster A (pg1, pg2, witness 9).
# pg4 leads B as its standby leader, streaming from A through A's external slot synod_ext_dr;
# pg5 cascades from pg4 and reads with read consistency before. B moves its leader without a
# promotion when pg4 fails, follows A through A's own failover to a new timeline, on which
# pg2 already holds the slot, and becomes an ordinary, writable cluster with promote-cluster.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
start_witness
waitfor "cluster A is healthy" 60 healthy
q 1 "CREATE TABLE t(v int); INSERT INTO t SELECT generate_series(1, 10)" >/dev/null
expect_eq "A keeps a slot for B" "$(q 1 "SELECT synod.add_external_slot('dr')")" synod_ext_dr
waitfor "pg2 holds a copy of it" 30 \
    '[ "$(q 2 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '"'synod_ext_dr'"'")" = 1 ]'

# Cluster B: its own name and seeds, members copied from A.
UPSTREAM="host=$SOCK,$SOCK port=$(pg_port 1),$(pg_port 2) user=postgres"
clone_b() {
    local n=$1 source=$2
    "$SYNOD" clone -D "$(datadir "$n")" --source "host=$SOCK port=$(pg_port "$source") user=postgres" \
        --node-id "$n" --node-name "pg$n" --local-address "$(raft_addr "$n")" \
        --replication-conninfo "host=$SOCK port=$(pg_port "$n") user=postgres" \
        --set "port=$(pg_port "$n")" --set "synod.http_address=127.0.0.1:$(http_port "$n")" \
        --set "synod.group_name=dr" --set "synod.seeds=$(raft_addr 4),$(raft_addr 5)" \
        --pg-basebackup "$BIN/pg_basebackup" >/dev/null || fail "clone pg$n"
    start_pg "$n"
    NODES="$NODES $n"
}
# b_status [--json]: cluster B's status from the first of its members that answers.
b_status() {
    local h
    for h in 4 5 8; do
        # shellcheck disable=SC2086
        "$SYNOD" status --address "$(raft_addr "$h")" $CTL_ARGS "$@" 2>/dev/null && return 0
        [ $? -eq 1 ] && return 1
    done
    return 3
}
b_leader() { b_status --json | grep -m1 '^  "primary": ' | sed 's/.*"primary": "\{0,1\}\([^",]*\)"\{0,1\},*/\1/'; }
b_healthy() { b_status >/dev/null; }

clone_b 4 1
waitfor "pg4 ready to bootstrap" 20 '[ "$(q 4 "SELECT raft_state FROM synod.local_status()")" = learner ]'
expect_eq "bootstrap a standby cluster" \
    "$(q 4 "SELECT synod.bootstrap(upstream => '$UPSTREAM', upstream_slot => 'synod_ext_dr')")" \
    'bootstrapped standby cluster "dr" with this node as standby leader'
clone_b 5 4
q 5 "SELECT synod.join()" | grep -q joined || fail "pg5 joins B"
"$SYNOD" witness --node-id 8 --node-name witness8 --listen "$(raft_addr 8)" --data-dir "$WORK/w8" \
    --seed "$(raft_addr 4)" $CTL_ARGS >"$WORK/witness8.log" 2>&1 &
CHILD_PIDS="$CHILD_PIDS $!"
# Started once every member exists: it restarts the members it knew of when it started.
start_supervisor
waitfor "cluster B is healthy" 60 b_healthy
check "status shows the upstream and the standby leader" \
    'b_status | grep -q "upstream .*\[standby cluster\]" && b_status | grep -q "pg4 .*standby-leader"'
expect_eq "/standby-leader on pg4" "$(http_code 4 /standby-leader)" 200
expect_eq "/primary on pg4" "$(http_code 4 /primary)" 503

q 1 "INSERT INTO t SELECT generate_series(11, 20)" >/dev/null
for n in 4 5; do waitfor "pg$n receives A's writes" 30 '[ "$(q '"$n"' "SELECT count(*) FROM t")" = 20 ]'; done
q 1 "INSERT INTO t SELECT generate_series(21, 25)" >/dev/null
waitfor "the standby leader received them" 30 '[ "$(q 4 "SELECT count(*) FROM t")" = 25 ]'
expect_eq "a read with consistency before on pg5 sees what pg4 received" \
    "$(qq 5 -c "SET synod.read_consistency = before" -c "SELECT count(*) FROM t" | tail -1)" 25
expect_eq "the slot on A is in use" "$(q 1 "SELECT active FROM pg_replication_slots WHERE slot_name = 'synod_ext_dr'")" t
q 1 "DELETE FROM t WHERE v > 20" >/dev/null
waitfor "B follows the delete" 30 '[ "$(q 5 "SELECT count(*) FROM t")" = 20 ]'

say "pg4, B's standby leader, fails"
hold 4
stop_pg 4 immediate
waitfor "pg5 leads B" 60 '[ "$(b_leader)" = pg5 ]'
expect_eq "without a promotion" "$(q 5 "SELECT pg_is_in_recovery()")" t
q 1 "INSERT INTO t SELECT generate_series(21, 30)" >/dev/null
waitfor "pg5 streams from A" 30 '[ "$(q 5 "SELECT count(*) FROM t")" = 30 ]'
release 4
waitfor "pg4 follows pg5" 60 '[ "$(q 4 "SELECT count(*) FROM t")" = 30 ]'
waitfor "cluster B is healthy" 60 b_healthy

say "A's primary fails"
hold 1
stop_pg 1 immediate
waitfor "A promotes pg2" 60 '[ "$(primary_name)" = pg2 ]'
# A has two data members in strict mode: its commits wait for pg1 to rejoin as a standby.
release 1
waitfor "cluster A is healthy again" 90 healthy
q 2 "INSERT INTO t SELECT generate_series(31, 40)" >/dev/null
for n in 4 5; do waitfor "pg$n follows A's new timeline" 60 '[ "$(q '"$n"' "SELECT count(*) FROM t")" = 40 ]'; done
expect_eq "B streams through the slot on A's new primary" \
    "$(q 2 "SELECT active FROM pg_replication_slots WHERE slot_name = 'synod_ext_dr'")" t

say "disaster recovery: B becomes an ordinary cluster"
"$SYNOD" promote-cluster --address "$(raft_addr 5)" $CTL_ARGS >/dev/null || fail "promote-cluster"
waitfor "B elects a writable primary" 60 \
    'p=$(b_leader); [ -n "$p" ] && [ "$(q "${p#pg}" "SELECT pg_is_in_recovery()")" = f ]'
P=$(b_leader)
waitfor "it takes writes" 30 '[ "$(q "${P#pg}" "WITH i AS (INSERT INTO t VALUES (41) RETURNING v) SELECT v FROM i")" = 41 ]'
check "no row is lost" '[ "$(q "${P#pg}" "SELECT count(*) FROM t")" = 41 ]'
waitfor "cluster B is healthy as an ordinary cluster" 60 'b_healthy && ! b_status | grep -q upstream'
passed
