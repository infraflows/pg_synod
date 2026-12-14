#!/usr/bin/env bash
# The synod administration commands, with no SQL: settings, member attributes, maintenance
# mode, a switch-over, a rolling restart; and their exit codes for bad usage and an
# unreachable member.
source "$(dirname "$0")/lib.sh"

init_primary 1
add_member 2
add_member 3
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy
# admin COMMAND ARGS...: through member 2.
admin() {
    local command=$1
    shift
    # shellcheck disable=SC2086
    "$SYNOD" "$command" --address "$(raft_addr 2)" $CTL_ARGS "$@" 2>&1
}

admin set work_mem 32MB >/dev/null
for n in 1 2 3; do waitfor "pg$n gets work_mem" 10 '[ "$(q '"$n"' "SHOW work_mem")" = 32MB ]'; done
admin set-zone pg2 dc2 >/dev/null
admin set-weight pg3 200 >/dev/null
expect_eq "zone and weight are recorded" \
    "$(q 1 "SELECT string_agg(format('%s:%s:%s', name, zone, weight), ',' ORDER BY id) FROM synod.members() WHERE id IN (2, 3)")" \
    "pg2:dc2:50,pg3::200"
admin set-role pg3 learner >/dev/null
expect_eq "pg3 is a learner" "$(q 1 "SELECT role FROM synod.members() WHERE id = 3")" learner
admin set-role pg3 voter >/dev/null
admin pause >/dev/null
expect_eq "maintenance mode is on" "$(q 1 "SELECT failover_paused FROM synod.cluster_status()")" t
admin resume >/dev/null
expect_eq "and off again" "$(q 1 "SELECT failover_paused FROM synod.cluster_status()")" f

waitfor "the cluster is healthy" 60 healthy
expect_eq "switch-over waits for the new primary" "$(admin switch-over --target pg2 | sed 's/ (term.*//')" \
    "pg2 is the primary"
expect_eq "status agrees" "$(primary_name)" pg2

admin set max_connections 150 >/dev/null
waitfor "the restart is pending everywhere" 30 \
    '[ "$(q 2 "SELECT count(*) FROM synod.members() WHERE cardinality(pending_restart) > 0")" = 3 ]'
check "restart waits until every member restarted" 'admin restart | grep -q "^restarted "'
expect_eq "pg1 runs with it" "$(q 1 "SHOW max_connections")" 150
expect_eq "nothing left to restart" "$(admin restart | head -1)" \
    "no member needs a restart; --all restarts every data member"
admin reset work_mem >/dev/null

admin switch-over --target pg9 >/dev/null
expect_eq "an unknown member is a usage error" "$?" 2
admin set-weight pg3 300 >/dev/null
expect_eq "a bad weight is a usage error" "$?" 2
"$SYNOD" pause --address 127.0.0.1:1 $CTL_ARGS >/dev/null 2>&1
expect_eq "an unreachable member" "$?" 3
admin remove-member pg2 >/dev/null
expect_eq "removing a voter is refused" "$?" 1
passed
