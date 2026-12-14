#!/usr/bin/env bash
# The primary's clocks run at 0.3 times real speed, far beyond what leases allow for: its
# 3 s lease lasts 10 s here, longer than the 5 s after which the majority fails over. So when
# it is cut off, it may still believe it is the primary after a new one took office; the
# test reports how long. Even then no acknowledged write is lost: a commit needs a
# synchronous standby, and those follow the new primary.
source "$(dirname "$0")/lib.sh"
needs_faked_monotonic

net_up
faketime 1
set_clock 1 "+0 x0.3"
write_secret
init_primary
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy with a very slow primary" 90 healthy
start_writer
waitfor "writes flow" 30 'writes_progress 2'
expect_eq "the slow member is the primary" "$(primary_id)" 1

watch_fence 1
isolate 1
waitfor "a new primary is promoted" 60 '[ -n "$(promoted_at 1)" ]'
waitfor "pg1 stops taking writes" 60 '[ -s "$WORK/fenced" ]'
say "pg1 stopped taking writes $(echo "$(cat "$WORK/fenced") - $(promoted_at 1)" | bc) s after the promotion (negative: before)"
waitfor "writes flow through the new primary" 30 'writes_progress 3'

heal
set_clock 1 "+0"
waitfor "pg1 rejoins as a standby" 180 '[ "$(q 1 "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
passed
