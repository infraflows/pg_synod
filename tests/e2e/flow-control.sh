#!/usr/bin/env bash
# Flow control: writers slow down while the sync standby's replay lags, which keeps the lag
# bounded; without it the lag grows freely.
source "$(dirname "$0")/lib.sh"

init_primary 1 "synod.flow_control_lag = '256kB'" "synod.flow_control_max_delay = '50ms'"
add_member 2
start_witness
waitfor "the cluster is healthy" 60 healthy
q 1 "CREATE TABLE t(v int, pad text)" >/dev/null
echo "INSERT INTO t SELECT 1, repeat('x', 200) FROM generate_series(1, 5);" >"$WORK/write.sql"
tps() {
    "$BIN/pgbench" -h "$SOCK" -p "$(pg_port 1)" -U postgres -n -c 4 -T "$1" -f "$WORK/write.sql" postgres 2>&1 |
        sed -n 's/^tps = \([0-9]*\).*/\1/p'
}
delay() { q 1 "SELECT flow_control_delay_ms FROM synod.local_status()"; }
lag() { q 1 "SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), replay_lsn)::bigint FROM pg_stat_replication WHERE application_name = 'pg2'"; }

FREE=$(tps 4)
say "unthrottled: $FREE tps"
expect_eq "no delay while pg2 keeps up" "$(delay)" 0

q 2 "ALTER SYSTEM SET recovery_min_apply_delay = '3s'" >/dev/null
q 2 "SELECT pg_reload_conf()" >/dev/null
sleep 1
(sleep 4; delay >"$WORK/delay") &
PROBE=$!
THROTTLED=$(tps 8)
wait "$PROBE"
say "pg2 replays 3 s late: $THROTTLED tps, delay $(cat "$WORK/delay") ms, lag $(lag) bytes"
check "writers are delayed" '[ "$(cat "$WORK/delay" | cut -d. -f1)" -gt 0 ]'
check "throughput drops to a fraction" '[ "$THROTTLED" -lt $((FREE / 5)) ]'
check "the lag stays bounded" '[ "$(lag)" -lt $((4 * 1024 * 1024)) ]'

q 2 "ALTER SYSTEM RESET recovery_min_apply_delay" >/dev/null
q 2 "SELECT pg_reload_conf()" >/dev/null
waitfor "the delay goes back to 0 once pg2 catches up" 30 '[ "$(delay)" = 0 ]'
passed
