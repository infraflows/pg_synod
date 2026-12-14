#!/usr/bin/env bash
# A synchronous standby is cut off. The other standby still makes the quorum, so writes go on
# without a failover; once the partition heals, the cut-off standby catches up, and having
# been unable to win an election meanwhile (pre-vote) it does not disturb the Raft leader.
source "$(dirname "$0")/lib.sh"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'
P=$(primary_id)
S=$(standby_of "$P")
LEADER=$(raft_leader)

isolate "$S"
sleep 8
waitfor "writes go on without pg$S" 20 'writes_progress 3'
expect_eq "the primary stays in office" "$(primary_id)" "$P"
sleep 10

heal
waitfor "pg$S streams again" 60 '[ "$(q "$S" "SELECT status FROM pg_stat_wal_receiver")" = streaming ]'
stop_writer
expect_eq "no failover happened" "$(primary_id)" "$P"
expect_eq "pg$S coming back does not depose the Raft leader" "$(raft_leader)" "$LEADER"
check_consistency
passed
