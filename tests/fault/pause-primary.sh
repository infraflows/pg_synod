#!/usr/bin/env bash
# The primary's whole server freezes (SIGSTOP), as in a long VM or I/O stall, for longer than
# the failover timeout, and then resumes. A new primary takes over meanwhile; the old one
# wakes up with an expired lease and must fence itself instead of serving as primary.
source "$(dirname "$0")/lib.sh"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'
P=$(primary_id)

pause "$P"
waitfor "another member is promoted while pg$P is frozen" 60 'new_primary_besides "$P"'
waitfor "writes flow through the new primary" 30 'writes_progress 3'
resume "$P"
waitfor "the old primary fences itself on waking" 30 \
    '[ "$(q "$P" "SELECT pg_is_in_recovery()")" != f ]'
waitfor "pg$P rejoins as a standby" 120 '[ "$(q "$P" "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
passed
