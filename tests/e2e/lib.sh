# Shared helpers for the end-to-end tests: real PostgreSQL members, a witness and synod,
# all on this machine. Sourced by every test; bash 3.2 compatible (macOS).
#
# A test builds a cluster with the helpers below and states what must hold with `check`,
# `expect_eq` or `waitfor`. The first failure prints the members' recent logs and exits
# non-zero, keeping the work directory for a look.
#
# Environment:
#   PG_CONFIG      pg_config of the PostgreSQL to test (required), with pg_synod installed
#   SYNOD       synod binary (default: target/debug/synod)
#   E2E_PORT_BASE  first port (default 25400): member N uses base+N for PostgreSQL,
#                  base+100+N for group communication and base+200+N for HTTP
#   E2E_KEEP       keep the work directory even when the test passes

set -u

E2E_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
: "${PG_CONFIG:?set PG_CONFIG to the pg_config of the PostgreSQL to test}"
BIN=$("$PG_CONFIG" --bindir)
PG_MAJOR=$("$PG_CONFIG" --version | sed 's/^PostgreSQL \([0-9]*\).*/\1/')
SYNOD=${SYNOD:-$E2E_ROOT/target/debug/synod}
PORT_BASE=${E2E_PORT_BASE:-25400}
TEST_NAME=$(basename "$0" .sh)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/synod-e2e.XXXXXX")
SOCK=$WORK/sock
mkdir -p "$SOCK"
export PGOPTIONS='-c statement_timeout=30s'
# Extra synod arguments for status and conninfo, e.g. TLS files.
CTL_ARGS=${CTL_ARGS:-}
# Members started so far, and background processes to stop at the end.
NODES=""
CHILD_PIDS=""
PASSED=""

[ -x "$SYNOD" ] || { echo "no synod at $SYNOD; run cargo build -p synod" >&2; exit 2; }
[ -f "$("$PG_CONFIG" --sharedir)/extension/pg_synod.control" ] ||
    { echo "pg_synod is not installed for $PG_CONFIG; run cargo pgrx install" >&2; exit 2; }

pg_port() { echo $((PORT_BASE + $1)); }
raft_port() { echo $((PORT_BASE + 100 + $1)); }
http_port() { echo $((PORT_BASE + 200 + $1)); }
raft_addr() { echo "127.0.0.1:$(raft_port "$1")"; }
datadir() { echo "$WORK/n$1"; }

say() { echo "[$TEST_NAME] $*"; }

# q N SQL: one statement on member N, unaligned output, errors on stdout too.
q() {
    local n=$1
    shift
    "$BIN/psql" -h "$SOCK" -p "$(pg_port "$n")" -U postgres -X -At -c "$*" 2>&1
}

# qq N PSQL-ARGS...: several -c or -f arguments in one session on member N.
qq() {
    local n=$1
    shift
    "$BIN/psql" -h "$SOCK" -p "$(pg_port "$n")" -U postgres -X -At "$@" 2>&1
}

dump_logs() {
    for n in $NODES; do
        echo "----- pg$n log (last 25 lines)"
        tail -25 "$WORK/n$n.log" 2>/dev/null
    done
    if [ -f "$WORK/witness.log" ]; then
        echo "----- witness log (last 10 lines)"
        tail -10 "$WORK/witness.log"
    fi
}

fail() {
    say "FAILED: $*"
    dump_logs
    # Again after the logs, which can be long.
    say "FAILED: $*"
    exit 1
}

# check DESCRIPTION CONDITION: the condition (a shell expression) must hold now.
check() {
    local what=$1
    shift
    if eval "$@"; then say "ok: $what"; else fail "$what"; fi
}

# expect_eq DESCRIPTION ACTUAL EXPECTED
expect_eq() {
    if [ "$2" = "$3" ]; then say "ok: $1"; else fail "$1: got [$2], expected [$3]"; fi
}

# waitfor DESCRIPTION SECONDS CONDITION: the condition must hold within the time.
waitfor() {
    local what=$1 limit=$2 start
    shift 2
    start=$(date +%s)
    until eval "$@"; do
        if [ $(($(date +%s) - start)) -ge "$limit" ]; then fail "$what (waited ${limit}s)"; fi
        sleep 0.3
    done
    say "ok: $what ($(($(date +%s) - start))s)"
}

# The settings every member shares; member-specific ones come from synod clone.
member_conf() {
    local n=$1
    cat <<EOF
port = $(pg_port "$n")
listen_addresses = ''
unix_socket_directories = '$SOCK'
shared_preload_libraries = 'pg_synod'
# pg_rewind needs it unless data checksums are on (initdb before PostgreSQL 18).
wal_log_hints = on
synod.node_id = $n
synod.node_name = 'pg$n'
synod.group_name = 'e2e'
synod.local_address = '$(raft_addr "$n")'
synod.http_address = '127.0.0.1:$(http_port "$n")'
synod.replication_conninfo = 'host=$SOCK port=$(pg_port "$n") user=postgres'
synod.seeds = '$(raft_addr 1),$(raft_addr 2),$(raft_addr 3)'
synod.tick_interval = 200
include_if_exists = 'pg_synod/managed.conf'
EOF
}

start_pg() {
    "$BIN/pg_ctl" -D "$(datadir "$1")" -l "$WORK/n$1.log" -w -t 60 start >/dev/null ||
        fail "pg$1 does not start"
}

# stop_pg N [MODE]: fast by default; immediate plays a crash.
stop_pg() {
    "$BIN/pg_ctl" -D "$(datadir "$1")" -m "${2:-fast}" -w -t 60 stop >/dev/null 2>&1
}

is_running() { "$BIN/pg_ctl" -D "$(datadir "$1")" status >/dev/null 2>&1; }

preflight() {
    "$SYNOD" preflight -D "$(datadir "$1")" --pg-rewind "$BIN/pg_rewind" \
        --pg-basebackup "$BIN/pg_basebackup"
}

# init_primary N [CONF-LINE...]: a new cluster with member N as its primary.
init_primary() {
    local n=$1 d
    shift
    d=$(datadir "$n")
    "$BIN/initdb" -D "$d" -A trust -U postgres >/dev/null || fail "initdb pg$n"
    {
        member_conf "$n"
        for line in "$@"; do echo "$line"; done
    } >>"$d/postgresql.conf"
    if declare -F before_start >/dev/null; then before_start "$n"; fi
    start_pg "$n"
    NODES="$NODES $n"
    q "$n" "CREATE EXTENSION pg_synod" >/dev/null
    # The worker needs a moment to start its Raft node.
    waitfor "pg$n ready to bootstrap" 20 '[ "$(q '"$n"' "SELECT raft_state FROM synod.local_status()")" = learner ]'
    q "$n" "SELECT synod.bootstrap()" | grep -q bootstrapped || fail "bootstrap pg$n"
}

# add_member N [SYNOD-CLONE-ARGS...]: clones member N from pg1 and joins it; with
# CLONE_TARGET set, from the primary that the member at that address names.
add_member() {
    local n=$1
    local from=(--source "host=$SOCK port=$(pg_port 1) user=postgres")
    shift
    # shellcheck disable=SC2206
    [ -n "${CLONE_TARGET:-}" ] && from=(--target "$CLONE_TARGET" $CTL_ARGS)
    "$SYNOD" clone -D "$(datadir "$n")" "${from[@]}" \
        --node-id "$n" --node-name "pg$n" --local-address "$(raft_addr "$n")" \
        --replication-conninfo "host=$SOCK port=$(pg_port "$n") user=postgres" \
        --set "port=$(pg_port "$n")" --set "synod.http_address=127.0.0.1:$(http_port "$n")" \
        --pg-basebackup "$BIN/pg_basebackup" "$@" >/dev/null || fail "clone pg$n"
    # A test may prepare the copy first, e.g. put the member's own certificate in place.
    if declare -F before_start >/dev/null; then before_start "$n"; fi
    start_pg "$n"
    NODES="$NODES $n"
    q "$n" "SELECT synod.join()" | grep -q joined || fail "pg$n joins"
}

# start_witness [SYNOD-WITNESS-ARGS...]: member 9, without PostgreSQL.
start_witness() {
    "$SYNOD" witness --node-id 9 --node-name witness --listen "$(raft_addr 9)" \
        --http "127.0.0.1:$(http_port 9)" --data-dir "$WORK/w" --seed "$(raft_addr 1)" "$@" \
        >"$WORK/witness.log" 2>&1 &
    WITNESS_PID=$!
    CHILD_PIDS="$CHILD_PIDS $!"
}

# A stand-in for systemd: restarts members that are down, preflight first, unless held.
start_supervisor() {
    (
        while true; do
            for n in $NODES; do
                if [ ! -f "$WORK/hold$n" ] && ! is_running "$n"; then
                    echo "$(date +%T) starting pg$n" >>"$WORK/supervisor.log"
                    # As systemd does with ExecStartPre: a failed preflight means no start, and
                    # another try on the next round.
                    preflight "$n" >>"$WORK/supervisor.log" 2>&1 &&
                        "$BIN/pg_ctl" -D "$(datadir "$n")" -l "$WORK/n$n.log" -w -t 60 start \
                            >/dev/null 2>&1
                fi
            done
            sleep 1
        done
    ) &
    CHILD_PIDS="$CHILD_PIDS $!"
}

hold() { touch "$WORK/hold$1"; }
release() { rm -f "$WORK/hold$1"; }

# Cluster status as JSON from the first member that answers.
status_json() {
    local n rc
    for n in $NODES 9; do
        # shellcheck disable=SC2086
        "$SYNOD" status --address "$(raft_addr "$n")" $CTL_ARGS --json >"$WORK/status.json" 2>/dev/null
        rc=$?
        # Exit code 1 still prints the status of a degraded cluster.
        if [ "$rc" -le 1 ] && [ -s "$WORK/status.json" ]; then
            cat "$WORK/status.json"
            return 0
        fi
    done
    return 1
}

primary_name() {
    status_json | grep -m1 '^  "primary": ' | sed 's/.*"primary": "\{0,1\}\([^",]*\)"\{0,1\},*/\1/'
}

healthy() {
    local n
    for n in $NODES; do
        # shellcheck disable=SC2086
        if "$SYNOD" status --address "$(raft_addr "$n")" $CTL_ARGS >/dev/null 2>&1; then return 0; fi
    done
    return 1
}

# http_code N PATH [CURL-ARGS...]: the status code member N's HTTP endpoint answers, 000 for none.
http_code() {
    local n=$1 path=$2 scheme=${HTTP_SCHEME:-http}
    shift 2
    curl -s -o /dev/null -w '%{http_code}' --max-time 3 "$@" "$scheme://127.0.0.1:$(http_port "$n")$path"
}

cleanup() {
    local status=$?
    for pid in $CHILD_PIDS; do kill "$pid" 2>/dev/null; done
    for pid in $CHILD_PIDS; do wait "$pid" 2>/dev/null; done
    for n in $NODES; do stop_pg "$n" immediate; done
    if [ -n "$PASSED" ] && [ -z "${E2E_KEEP:-}" ]; then
        rm -rf "$WORK"
    else
        echo "[$TEST_NAME] work directory kept: $WORK"
    fi
    exit $status
}
trap cleanup EXIT

# Marks the test passed; call last.
passed() {
    PASSED=1
    say "PASSED (PostgreSQL $PG_MAJOR)"
}
