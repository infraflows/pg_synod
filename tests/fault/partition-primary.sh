#!/usr/bin/env bash
# The primary is cut off from every other member and the witness, while the application can
# still reach it. The majority elects a new primary; the old one cannot acknowledge a commit
# (its synchronous standbys are gone) and fences itself once its lease runs out; after the
# partition heals it rejoins as a standby and no acknowledged write is lost.
source "$(dirname "$0")/lib.sh"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'
P=$(primary_name)
P=${P#pg}

isolate "$P"
waitfor "another member is promoted" 60 \
    'p=$(primary_name); [ -n "$p" ] && [ "$p" != "pg$P" ] && [ "$p" != null ]'
waitfor "the isolated primary stops taking writes" 30 \
    '[ "$(q "$P" "SELECT pg_is_in_recovery()")" != f ]'
waitfor "writes flow through the new primary" 30 'writes_progress 3'
sleep 10

heal
waitfor "pg$P rejoins as a standby" 120 '[ "$(q "$P" "SELECT pg_is_in_recovery()")" = t ]'
stop_writer
check_consistency
passed
