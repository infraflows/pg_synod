#!/usr/bin/env bash
# A standby's wall clock jumps ten minutes ahead, as a broken NTP step would. Its proofs of the
# cluster secret are then outside the accepted clock skew (2 min), so it drops out of group
# communication and shows as unreachable, while the primary goes on with the other standby.
# Once the clock is right again it is back without anyone stepping in.
source "$(dirname "$0")/lib.sh"

net_up
faketime 3 wall
write_secret
init_primary
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 90 healthy
start_writer
waitfor "writes flow" 30 'writes_progress 2'
P=$(primary_id)
[ "$P" != 3 ] || fail "pg3 must not be the primary here"
LEADER=$(raft_leader)

set_clock 3 "+600"
waitfor "pg3 drops out" 30 '! healthy'
waitfor "writes go on without pg3" 30 'writes_progress 3'
expect_eq "the primary stays in office" "$(primary_id)" "$P"
sleep 10

set_clock 3 "+0"
waitfor "pg3 is back once its clock is right" 60 healthy
stop_writer
expect_eq "no failover happened" "$(primary_id)" "$P"
expect_eq "pg3 coming back does not depose the Raft leader" "$(raft_leader)" "$LEADER"
check_consistency
passed
