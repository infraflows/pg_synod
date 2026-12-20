# Shared helpers for the fault injection tests: a cluster whose members each live in their
# own network namespace, with faults injected by iptables and tc netem inside those
# namespaces, process signals, libfaketime and small loop-mounted file systems. Linux only,
# run as root; sourced by every test.
#
# Layout: namespace synodf-hub holds a bridge; members 1..3, the witness (9) and a client
# (c, address .254) each get a namespace with one veth port on it, addressed 10.231.0.N. All
# firewall rules and qdiscs live inside those namespaces, so the host's own firewall,
# routes and interfaces are untouched. PostgreSQL runs as FAULT_USER (default nobody) from
# a copy under FAULT_ROOT that user can read; the witness and the client run as root.
#
# A test states what must hold with `check`, `expect_eq` and `waitfor`; the first failure
# prints the members' recent logs and exits non-zero, keeping the work directory.
#
# Environment:
#   FAULT_ROOT  PostgreSQL with pg_synod installed (FAULT_ROOT/pg) and synod
#               (FAULT_ROOT/bin/synod), as `make fault` prepares them
#   FAULT_USER  user PostgreSQL runs as (default nobody)
#   FAULT_KEEP  keep the work directory even when the test passes

set -u

FAULT_ROOT=${FAULT_ROOT:-/opt/synod-fault}
BIN=$FAULT_ROOT/pg/bin
# The copy's binaries carry the original install's library path, which FAULT_USER cannot read.
export LD_LIBRARY_PATH=$FAULT_ROOT/pg/lib
SYNOD=$FAULT_ROOT/bin/synod
FAULT_USER=${FAULT_USER:-nobody}
TEST_NAME=$(basename "$0" .sh)
NET=10.231.0
NS=synodf
# Data members and every namespace with an address.
MEMBERS="1 2 3"
HOSTS="1 2 3 9 c"
PASSED=""
CHILD_PIDS=""
NODES=""

[ "$(id -u)" = 0 ] || { echo "the fault tests need root (network namespaces)" >&2; exit 2; }
[ -x "$SYNOD" ] && [ -x "$BIN/postgres" ] ||
    { echo "no PostgreSQL or synod under $FAULT_ROOT; run make fault" >&2; exit 2; }

RUN_UID=$(id -u "$FAULT_USER")
RUN_GID=$(id -g "$FAULT_USER")
# Owned by the PostgreSQL user, which writes its server logs here.
WORK=$(mktemp -d /var/tmp/synod-fault.XXXXXX)
chown "$RUN_UID:$RUN_GID" "$WORK"
chmod 755 "$WORK"
SECRET=$WORK/cluster.secret
CTL_ARGS="--auth-secret-file $SECRET"
# Nothing from the caller's libpq environment: every member listens on 5432 in its namespace.
unset PGHOST PGHOSTADDR PGPORT PGUSER PGDATABASE PGDATA PGOPTIONS PGSERVICE PGPASSFILE
export PGPORT=5432 PGCONNECT_TIMEOUT=3

ip_of() { if [ "$1" = c ]; then echo "$NET.254"; else echo "$NET.$1"; fi; }
raft_addr() { echo "$(ip_of "$1"):7432"; }
datadir() { echo "$WORK/n$1"; }
say() { echo "[$TEST_NAME] $(date +%T) $*"; }

# in_ns HOST CMD...: run in that host's namespace, as root.
in_ns() {
    local h=$1
    shift
    ip netns exec "$NS-$h" "$@"
}

# as_pg N CMD...: run in member N's namespace as the PostgreSQL user, with the variables in
# $WORK/envN (NAME=value words), if that file exists, e.g. to run under libfaketime.
as_pg() {
    local n=$1 extra=()
    shift
    [ -f "$WORK/env$n" ] && read -ra extra <"$WORK/env$n"
    # From a directory that user can enter: PostgreSQL 15's tools warn on stderr otherwise.
    (cd "$WORK" && exec ip netns exec "$NS-$n" setpriv --reuid="$RUN_UID" --regid="$RUN_GID" \
        --clear-groups env HOME="$WORK" "${extra[@]}" "$@")
}

# faketime N [wall]: member N's clocks follow $WORK/faketimeN from its next start on, in
# libfaketime's syntax: "+0 x0.5" runs at half speed, "+600" is ten minutes ahead. The file
# is read again every second, so a change takes effect while the server runs. Both the wall
# clock and the monotonic clock (leases, failure detection) are affected, or with `wall`
# only the wall clock, as when NTP steps it.
LIBFAKETIME=${LIBFAKETIME:-/usr/lib64/libfaketimeMT.so.1}
faketime() {
    local file=$WORK/faketime$1 monotonic=0
    [ "${2:-}" = wall ] && monotonic=1
    echo "+0" >"$file"
    chmod 644 "$file"
    # No shared memory: it only coordinates start times between processes, and its
    # semaphore is not available to the server's user.
    echo "LD_PRELOAD=$LIBFAKETIME FAKETIME_TIMESTAMP_FILE=$file FAKETIME_CACHE_DURATION=1" \
        "FAKETIME_DONT_FAKE_MONOTONIC=$monotonic FAKETIME_DISABLE_SHM=1" >"$WORK/env$1"
}
set_clock() { echo "$2" >"$WORK/faketime$1" && fault_log "clock of pg$1: $2"; }

# needs_faked_monotonic: skip the test on PostgreSQL 15, where a server under libfaketime
# with a faked monotonic clock never fences itself when cut off, even at rate 1.0; the same
# runs pass on 16 to 18, and PostgreSQL 15 without libfaketime fences as it should.
needs_faked_monotonic() {
    if [ "$("$BIN/pg_config" --version | sed 's/^PostgreSQL \([0-9]*\).*/\1/')" -lt 16 ]; then
        say "skipped: libfaketime's monotonic clock misbehaves with PostgreSQL 15"
        PASSED=1
        exit 0
    fi
}

# q N SQL: one statement on member N over the network, from the client namespace.
q() {
    local n=$1
    shift
    in_ns c "$BIN/psql" -h "$(ip_of "$n")" -U postgres -X -At -c "$*" 2>&1
}

dump_logs() {
    for n in $NODES; do
        echo "----- pg$n log (last 30 lines)"
        tail -30 "$WORK/n$n.log" 2>/dev/null
    done
    [ -f "$WORK/witness.log" ] && { echo "----- witness log (last 10 lines)"; tail -10 "$WORK/witness.log"; }
    [ -f "$WORK/faults.log" ] && { echo "----- faults"; cat "$WORK/faults.log"; }
}

fail() {
    say "FAILED: $*"
    dump_logs
    say "FAILED: $*"
    exit 1
}

check() {
    local what=$1
    shift
    if eval "$@"; then say "ok: $what"; else fail "$what"; fi
}

expect_eq() {
    if [ "$2" = "$3" ]; then say "ok: $1"; else fail "$1: got [$2], expected [$3]"; fi
}

waitfor() {
    local what=$1 limit=$2 start
    shift 2
    start=$(date +%s)
    until eval "$@"; do
        if [ $(($(date +%s) - start)) -ge "$limit" ]; then fail "$what (waited ${limit}s)"; fi
        sleep 0.5
    done
    say "ok: $what ($(($(date +%s) - start))s)"
}

# ----- network

remove_namespaces() {
    local ns
    for ns in $(ip netns list | awk '{print $1}' | grep "^$NS-"); do
        ip netns pids "$ns" 2>/dev/null | xargs -r kill -9 2>/dev/null
        ip netns delete "$ns"
    done
}

net_up() {
    local h
    remove_namespaces
    ip netns add "$NS-hub"
    in_ns hub ip link add br0 type bridge
    in_ns hub ip link set br0 up
    in_ns hub ip link set lo up
    for h in $HOSTS; do
        ip netns add "$NS-$h"
        ip link add "$NS-$h-p" type veth peer name eth0 netns "$NS-$h"
        ip link set "$NS-$h-p" netns "$NS-hub"
        in_ns hub ip link set "$NS-$h-p" master br0 up
        in_ns "$h" ip addr add "$(ip_of "$h")/24" dev eth0
        in_ns "$h" ip link set eth0 up
        in_ns "$h" ip link set lo up
    done
}

# ----- faults: every one is logged, and heal undoes them all

fault_log() { echo "$(date +%T) $*" >>"$WORK/faults.log"; say "fault: $*"; }

# sever A B: no packet between A and B, either way. (Not `cut`, which the helpers need.)
sever() {
    in_ns "$1" iptables -I INPUT -s "$(ip_of "$2")" -j DROP
    in_ns "$1" iptables -I OUTPUT -d "$(ip_of "$2")" -j DROP
    fault_log "cut $1 <-> $2"
}

# sever_one A B: packets from A do not reach B; B's still reach A.
sever_one() {
    in_ns "$2" iptables -I INPUT -s "$(ip_of "$1")" -j DROP
    fault_log "cut $1 -> $2"
}

# isolate A: A loses every other member and the witness; the client still reaches it, as
# an application on the minority side of a partition would.
isolate() {
    local h
    for h in $MEMBERS 9; do [ "$h" = "$1" ] || sever "$1" "$h"; done
}

# netem A ARGS...: tc netem on A's port, e.g. `netem 1 delay 100ms 20ms loss 20%`.
netem() {
    local h=$1
    shift
    in_ns "$h" tc qdisc replace dev eth0 root netem "$@"
    fault_log "netem on $h: $*"
}

heal() {
    local h
    for h in $HOSTS; do
        in_ns "$h" iptables -F INPUT
        in_ns "$h" iptables -F OUTPUT
        in_ns "$h" tc qdisc del dev eth0 root 2>/dev/null
    done
    fault_log "heal"
}

# pause N / resume N: SIGSTOP and SIGCONT member N's whole server, as a long VM or I/O
# stall. Every PostgreSQL child runs in a process group of its own (setsid), so the
# postmaster and each child are signalled one by one; the postmaster first, so that it
# starts no new child meanwhile.
postmaster_pid() { head -1 "$(datadir "$1")/postmaster.pid" 2>/dev/null; }
signal_server() {
    local pm
    pm=$(postmaster_pid "$2")
    [ -n "$pm" ] || return 1
    kill "-$1" "$pm" && pkill "-$1" -P "$pm"
}
pause() { signal_server STOP "$1" && fault_log "pause pg$1"; }
resume() { signal_server CONT "$1" && fault_log "resume pg$1"; }

# ----- members

member_conf() {
    local n=$1
    cat <<EOF
listen_addresses = '$(ip_of "$n")'
port = 5432
unix_socket_directories = '$WORK/sock$n'
shared_preload_libraries = 'pg_synod'
# pg_rewind needs it unless data checksums are on (initdb before PostgreSQL 18).
wal_log_hints = on
synod.node_id = $n
synod.node_name = 'pg$n'
synod.group_name = 'fault'
synod.local_address = '$(raft_addr "$n")'
synod.replication_conninfo = 'host=$(ip_of "$n") port=5432 user=postgres'
synod.seeds = '$(raft_addr 1),$(raft_addr 2),$(raft_addr 3)'
synod.auth_secret_file = '$SECRET'
synod.tick_interval = 200
wal_keep_size = '256MB'
include_if_exists = 'pg_synod/managed.conf'
EOF
}

start_pg() {
    install -d -o "$RUN_UID" -g "$RUN_GID" "$WORK/sock$1"
    as_pg "$1" "$BIN/pg_ctl" -D "$(datadir "$1")" -l "$WORK/n$1.log" -w -t 60 start >/dev/null ||
        fail "pg$1 does not start"
}

stop_pg() { as_pg "$1" "$BIN/pg_ctl" -D "$(datadir "$1")" -m "${2:-fast}" -w -t 60 stop >/dev/null 2>&1; }
is_running() { as_pg "$1" "$BIN/pg_ctl" -D "$(datadir "$1")" status >/dev/null 2>&1; }

preflight() {
    as_pg "$1" "$SYNOD" preflight -D "$(datadir "$1")" --pg-rewind "$BIN/pg_rewind" \
        --pg-basebackup "$BIN/pg_basebackup"
}

write_secret() {
    printf '%s\n' "fault-test-secret-$RANDOM$RANDOM$RANDOM" >"$SECRET"
    chown "$RUN_UID:$RUN_GID" "$SECRET"
    chmod 600 "$SECRET"
}

hba_lines() {
    echo "host all all $NET.0/24 trust"
    echo "host replication all $NET.0/24 trust"
}

# INITDB_ARGS: extra initdb arguments for pg1, e.g. --waldir.
init_primary() {
    local d
    d=$(datadir 1)
    install -d -o "$RUN_UID" -g "$RUN_GID" -m 700 "$d"
    # shellcheck disable=SC2086
    as_pg 1 "$BIN/initdb" -D "$d" -A trust -U postgres ${INITDB_ARGS:-} >/dev/null || fail "initdb pg1"
    member_conf 1 >>"$d/postgresql.conf"
    hba_lines >>"$d/pg_hba.conf"
    start_pg 1
    NODES="$NODES 1"
    q 1 "CREATE EXTENSION pg_synod" >/dev/null
    waitfor "pg1 ready to bootstrap" 30 '[ "$(q 1 "SELECT raft_state FROM synod.local_status()")" = learner ]'
    q 1 "SELECT synod.bootstrap()" | grep -q bootstrapped || fail "bootstrap pg1"
}

add_member() {
    local n=$1
    install -d -o "$RUN_UID" -g "$RUN_GID" -m 700 "$(datadir "$n")"
    as_pg "$n" "$SYNOD" clone -D "$(datadir "$n")" --target "$(raft_addr 1)" $CTL_ARGS \
        --node-id "$n" --node-name "pg$n" --local-address "$(raft_addr "$n")" \
        --replication-conninfo "host=$(ip_of "$n") port=5432 user=postgres" \
        --set "listen_addresses=$(ip_of "$n")" --set "unix_socket_directories=$WORK/sock$n" \
        --pg-basebackup "$BIN/pg_basebackup" >>"$WORK/clone.log" 2>&1 || fail "clone pg$n"
    start_pg "$n"
    NODES="$NODES $n"
    q "$n" "SELECT synod.join()" | grep -q joined || fail "pg$n joins"
}

start_witness() {
    in_ns 9 "$SYNOD" witness --node-id 9 --node-name witness --listen "$(raft_addr 9)" \
        --data-dir "$WORK/w" --seed "$(raft_addr 1)" $CTL_ARGS >"$WORK/witness.log" 2>&1 &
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
                    preflight "$n" >>"$WORK/supervisor.log" 2>&1 || continue
                    install -d -o "$RUN_UID" -g "$RUN_GID" "$WORK/sock$n"
                    as_pg "$n" "$BIN/pg_ctl" -D "$(datadir "$n")" -l "$WORK/n$n.log" -w -t 60 start \
                        >/dev/null 2>&1
                fi
            done
            sleep 1
        done
    ) &
    CHILD_PIDS="$CHILD_PIDS $!"
}

# cluster: three members, the witness and the supervisor, healthy.
cluster() {
    net_up
    write_secret
    init_primary
    add_member 2
    add_member 3
    start_witness
    start_supervisor
    waitfor "the cluster is healthy" 90 healthy
}

status_json() {
    local h rc
    for h in $MEMBERS 9; do
        # shellcheck disable=SC2086
        in_ns c "$SYNOD" status --address "$(raft_addr "$h")" $CTL_ARGS --json >"$WORK/status.json" 2>/dev/null
        rc=$?
        # Exit code 1 still prints the status of a degraded cluster.
        if [ "$rc" -le 1 ] && [ -s "$WORK/status.json" ]; then
            cat "$WORK/status.json"
            return 0
        fi
    done
    return 1
}

raft_leader() { status_json | grep -m1 '"raft_leader": ' | sed 's/.*"raft_leader": "\{0,1\}\([^",]*\)"\{0,1\},*/\1/'; }

primary_name() {
    status_json | grep -m1 '^  "primary": ' | sed 's/.*"primary": "\{0,1\}\([^",]*\)"\{0,1\},*/\1/'
}

# primary_id: the current primary's member number, empty without one.
primary_id() {
    local p
    p=$(primary_name)
    case $p in pg[0-9]*) echo "${p#pg}" ;; esac
}

# standby_of P: some data member other than P.
standby_of() {
    local n
    for n in $MEMBERS; do [ "$n" != "$1" ] && { echo "$n"; return; }; done
}

# new_primary_besides P: a primary other than P is in office.
new_primary_besides() {
    local p
    p=$(primary_id)
    [ -n "$p" ] && [ "$p" != "$1" ]
}

healthy() {
    local h
    for h in $MEMBERS 9; do
        # shellcheck disable=SC2086
        in_ns c "$SYNOD" status --address "$(raft_addr "$h")" $CTL_ARGS >/dev/null 2>&1 && return 0
    done
    return 1
}

# ----- hand-over timing

# watch_fence N: from now on, a background probe writes to $WORK/fenced the time (seconds
# since the epoch, this host's clock) at which member N first stops taking writes.
watch_fence() {
    rm -f "$WORK/fenced"
    (
        while [ "$(q "$1" "SELECT pg_is_in_recovery()")" = f ]; do sleep 0.05; done
        date +%s.%N >"$WORK/fenced"
    ) &
    CHILD_PIDS="$CHILD_PIDS $!"
}

# promoted_at: when a member besides $1 logged its promotion, as seconds since the epoch.
# Members whose clocks are faked are not asked.
promoted_at() {
    local n line
    for n in $MEMBERS; do
        [ "$n" = "$1" ] || [ -f "$WORK/env$n" ] && continue
        line=$(grep -h "promoting this node to primary" "$WORK/n$n.log" 2>/dev/null | tail -1)
        [ -n "$line" ] && date -d "$(echo "$line" | cut -d' ' -f1-3)" +%s.%N && return
    done
}

# ----- workload and checks

# start_writer: inserts 1, 2, 3, ... through the multi-host conninfo, one transaction each.
# An id goes to acked only once its commit returned success, i.e. after the synchronous
# standbys confirmed it; a failed or timed-out commit goes to unknown: it may or may not
# have happened, so either outcome is allowed.
start_writer() {
    q "$(primary_id)" "CREATE TABLE IF NOT EXISTS t(id bigint PRIMARY KEY, at timestamptz DEFAULT now())" >/dev/null
    : >"$WORK/acked"
    : >"$WORK/unknown"
    local hosts conninfo
    hosts=$(for n in $MEMBERS; do printf '%s,' "$(ip_of "$n")"; done)
    conninfo="host=${hosts%,} port=5432 user=postgres dbname=postgres target_session_attrs=read-write connect_timeout=2 options='-c statement_timeout=5000'"
    (
        i=0
        while [ ! -f "$WORK/stop-writer" ]; do
            i=$((i + 1))
            if in_ns c "$BIN/psql" -X -q -d "$conninfo" -c "INSERT INTO t(id) VALUES ($i)" \
                >/dev/null 2>>"$WORK/writer.err"; then
                echo "$i" >>"$WORK/acked"
            else
                echo "$i" >>"$WORK/unknown"
                sleep 0.2
            fi
        done
    ) &
    WRITER_PID=$!
    CHILD_PIDS="$CHILD_PIDS $WRITER_PID"
}

stop_writer() {
    touch "$WORK/stop-writer"
    wait "$WRITER_PID" 2>/dev/null
    say "writer: $(wc -l <"$WORK/acked" 2>/dev/null || echo 0) acked, $(wc -l <"$WORK/unknown" 2>/dev/null || echo 0) unknown"
}

acked_count() { wc -l <"$WORK/acked" 2>/dev/null | tr -d ' ' || echo 0; }

# writes_progress SECONDS: the writer acknowledged something in that window.
writes_progress() {
    local before
    before=$(acked_count)
    sleep "$1"
    [ "$(acked_count)" -gt "$before" ]
}

# check_consistency: after healing, every acknowledged id is on the primary, nothing the
# writer never sent is there, and every member converges to the same rows.
check_consistency() {
    local p n sig
    heal
    waitfor "the cluster is healthy after the faults" 180 healthy
    p=$(primary_name)
    p=${p#pg}
    # comm needs its input in the collating order of sort, not numeric order.
    q "$p" "SELECT id FROM t" | sort >"$WORK/present"
    sort "$WORK/acked" 2>/dev/null >"$WORK/acked.sorted"
    comm -23 "$WORK/acked.sorted" "$WORK/present" >"$WORK/lost"
    check "no acknowledged write is lost ($(wc -l <"$WORK/acked.sorted") acked)" '[ ! -s "$WORK/lost" ]'
    sort "$WORK/acked" "$WORK/unknown" 2>/dev/null >"$WORK/sent"
    comm -13 "$WORK/sent" "$WORK/present" >"$WORK/phantom"
    check "no row appears that was never written" '[ ! -s "$WORK/phantom" ]'
    sig=$(q "$p" "SELECT count(*) || ':' || coalesce(sum(id), 0) FROM t")
    for n in $MEMBERS; do
        [ "$n" = "$p" ] && continue
        waitfor "pg$n converges to the primary's rows" 120 \
            '[ "$(q '"$n"' "SELECT count(*) || '"':'"' || coalesce(sum(id), 0) FROM t")" = "$sig" ]'
    done
}

# ----- cleanup

cleanup() {
    local n
    touch "$WORK/stop-writer" 2>/dev/null
    for n in $NODES; do touch "$WORK/hold$n"; done
    # shellcheck disable=SC2086
    [ -n "$CHILD_PIDS" ] && kill $CHILD_PIDS 2>/dev/null
    for n in $NODES; do
        signal_server CONT "$n" 2>/dev/null
        stop_pg "$n" immediate
    done
    [ -n "${FAULT_CLEANUP:-}" ] && eval "$FAULT_CLEANUP"
    remove_namespaces
    if [ -n "$PASSED" ] && [ -z "${FAULT_KEEP:-}" ]; then
        rm -rf "$WORK"
    else
        say "work directory kept: $WORK"
    fi
}
trap cleanup EXIT

passed() {
    PASSED=1
    say "PASSED"
}
