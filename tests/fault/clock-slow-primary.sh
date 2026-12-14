#!/usr/bin/env bash
# The primary's clocks, wall and monotonic, run 10% slow: within what leases allow for
# (synod.lease_time 3 s plus a 0.5 s margin is below synod.failover_timeout 5 s). Cut off from
# the rest, it must stop taking writes before the majority promotes a new primary, so there
# is never a moment with two primaries. FAULT_CLOCK_RATE tries another rate.
source "$(dirname "$0")/lib.sh"
needs_faked_monotonic

RATE=${FAULT_CLOCK_RATE:-0.9}
net_up
faketime 1
set_clock 1 "+0 x$RATE"
write_secret
init_primary
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy with a slow primary" 90 healthy
start_writer
waitfor "writes flow" 30 'writes_progress 2'
expect_eq "the slow member is the primary" "$(primary_id)" 1

watch_fence 1
isolate 1
waitfor "a new primary is promoted" 60 '[ -n "$(promoted_at 1)" ]'
waitfor "pg1 stops taking writes" 60 '[ -s "$WORK/fenced" ]'
fenced=$(cat "$WORK/fenced")
promoted=$(promoted_at 1)
say "pg1 stopped taking writes $(echo "$promoted - $fenced" | bc) s before the promotion"
check "the old primary stopped before the new one was promoted" '[ "$(echo "$fenced < $promoted" | bc)" = 1 ]'
waitfor "writes flow through the new primary" 30 'writes_progress 3'

heal
set_clock 1 "+0"
waitfor "pg1 rejoins as a standby" 180 '[ "$(q 1 "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
passed
