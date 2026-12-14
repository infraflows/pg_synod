#!/usr/bin/env bash
# Cluster-wide settings and zone priority: settings reach every member; an election prefers
# the better zone among the members with the most WAL; failback returns the primary there.
source "$(dirname "$0")/lib.sh"

init_primary 1 "synod.zone = 'dc1'"
add_member 2 --set synod.zone=dc2
add_member 3 --set synod.zone=dc1
start_witness
start_supervisor
waitfor "the cluster is healthy" 60 healthy

say "cluster-wide settings"
expect_eq "set_setting" "$(q 1 "SELECT synod.set_setting('work_mem', '16MB')")" "work_mem = '16MB' set cluster-wide; members reload it"
check "a setting needing a restart says so" 'q 1 "SELECT synod.set_setting('"'max_connections'"', '"'150'"')" | grep -q "when each member restarts"'
check "a bad value is refused by the server" 'q 1 "SELECT synod.set_setting('"'work_mem'"', '"'lots'"')" | grep -q "invalid value for parameter"'
waitfor "every member runs with it" 20 '[ "$(q 1 "SHOW work_mem")$(q 2 "SHOW work_mem")$(q 3 "SHOW work_mem")" = 16MB16MB16MB ]'
expect_eq "a standby lists the pending restart" \
    "$(q 2 "SELECT pending_restart FROM synod.settings() WHERE name = 'max_connections'")" t
q 1 "SELECT synod.set_setting('work_mem', NULL)" >/dev/null
q 1 "SELECT synod.set_setting('max_connections', NULL)" >/dev/null
waitfor "a removed setting goes back to the default" 20 '[ "$(q 3 "SHOW work_mem")" = 4MB ]'

say "zones: dc1 before dc2, failback after 5 s"
q 1 "SELECT synod.set_zone_priority(ARRAY['dc1', 'dc2'], 5000)" >/dev/null
hold 1
stop_pg 1 immediate
waitfor "a new primary" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
expect_eq "pg3 in dc1 wins over pg2 in dc2, though pg2's id is lower" "$(primary_name)" pg3
release 1
waitfor "the cluster is healthy" 90 healthy

say "switchover to pg2 in dc2"
q 3 "SELECT synod.switchover(2)" >/dev/null
waitfor "pg2 is the primary" 60 '[ "$(primary_name)" = pg2 ]'
waitfor "the primary fails back to dc1" 90 'p=$(primary_name); [ "$p" = pg1 ] || [ "$p" = pg3 ]'
waitfor "the cluster is healthy" 90 healthy
expect_eq "conninfo tries the client's zone first" \
    "$("$SYNODCTL" conninfo --address "$(raft_addr 1)" --target any --zone dc2 | sed 's/.*port=\([0-9]*\),.*/\1/')" "$(pg_port 2)"
passed
