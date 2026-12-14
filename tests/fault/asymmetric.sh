#!/usr/bin/env bash
# A non-transitive partition: the primary and one standby cannot reach each other, while
# both still reach the other standby and the witness. The cluster must keep, or quickly
# regain, a primary that accepts writes instead of flapping, and lose nothing.
source "$(dirname "$0")/lib.sh"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'
P=$(primary_id)
S=$(standby_of "$P")

sever "$P" "$S"
sleep 15
waitfor "writes flow while pg$P and pg$S cannot talk" 30 'writes_progress 5'
FIRST=$(primary_id)
sleep 20
waitfor "writes still flow" 30 'writes_progress 5'
expect_eq "the primary does not flap" "$(primary_id)" "$FIRST"

heal
stop_writer
check_consistency
passed
