#!/usr/bin/env bash
# Every member's link drops 10% of its packets and adds 30 ms +- 10 ms of delay for a minute.
# Writes slow down but go on, and nothing acknowledged is lost.
source "$(dirname "$0")/lib.sh"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'
for n in $MEMBERS 9; do netem "$n" delay 30ms 10ms loss 10%; done
for round in 1 2 3 4; do
    waitfor "writes flow over the lossy network ($round)" 30 'writes_progress 10'
done
heal
stop_writer
check_consistency
passed
