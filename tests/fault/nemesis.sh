#!/usr/bin/env bash
# Random faults for FAULT_DURATION seconds (default 300) while the application writes: a member
# or the witness cut off, two members unable to talk, a lossy and slow link, a frozen server,
# a crashed server. Each lasts 5 to 20 s, then everything heals for 5 to 15 s. At the end no
# acknowledged write may be lost and every member must converge. FAULT_SEED replays a run.
source "$(dirname "$0")/lib.sh"

DURATION=${FAULT_DURATION:-300}
SEED=${FAULT_SEED:-$((($(date +%s) % 30000) + 1))}
RANDOM=$SEED
say "seed $SEED, $DURATION s"

cluster
start_writer
waitfor "writes flow" 30 'writes_progress 2'

pick() { local options=("$@"); echo "${options[$((RANDOM % ${#options[@]}))]}"; }
end=$(($(date +%s) + DURATION))
rounds=0
while [ "$(date +%s)" -lt "$end" ]; do
    rounds=$((rounds + 1))
    paused=""
    case $(pick isolate isolate sever lossy pause crash) in
    isolate) isolate "$(pick 1 2 3 9)" ;;
    sever)
        a=$(pick 1 2 3 9)
        b=$(pick 1 2 3 9)
        [ "$a" = "$b" ] && b=$(( (a % 3) + 1 ))
        sever "$a" "$b"
        ;;
    lossy) netem "$(pick 1 2 3)" delay 100ms 50ms loss 20% ;;
    pause)
        paused=$(pick 1 2 3)
        pause "$paused" || paused=""
        ;;
    crash)
        n=$(pick 1 2 3)
        stop_pg "$n" immediate
        fault_log "crash pg$n"
        ;;
    esac
    sleep $((5 + RANDOM % 16))
    heal
    [ -n "$paused" ] && resume "$paused"
    sleep $((5 + RANDOM % 11))
done
say "$rounds rounds of faults"
stop_writer
check_consistency
passed
