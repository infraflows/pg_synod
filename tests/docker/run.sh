#!/usr/bin/env bash
# Tests the pg_synod image with the example compose file (packaging/docker/compose.yaml):
# the first member initialized and bootstrapped, two members cloned and joined, a witness
# from the same image, then failover, a rewind after a partition (the server stops, the
# restart policy brings it back and synod preflight rewinds it), a crashed primary and a
# switch-over.
#
# Usage: IMAGE=<image> tests/docker/run.sh    (as root: the secret file goes to uid 999)
# KEEP=1 leaves the containers and volumes for a look.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
IMAGE=${IMAGE:?set IMAGE to the pg_synod image to test}
PROJECT=synod-test
NET=${PROJECT}_synod
WORK=$(mktemp -d "${TMPDIR:-/tmp}/synod-docker.XXXXXX")
declare -A IP=([pg1]=172.28.0.11 [pg2]=172.28.0.12 [pg3]=172.28.0.13 [witness]=172.28.0.19)

export SYNOD_IMAGE=$IMAGE
export POSTGRES_PASSWORD=postgres-$RANDOM$RANDOM
export REPLICATION_PASSWORD=replication-$RANDOM$RANDOM

say() { echo "[docker] $*"; }

dc() {
    docker compose -p "$PROJECT" --project-directory "$WORK" \
        -f "$ROOT/packaging/docker/compose.yaml" "$@"
}

container() { echo "$PROJECT-$1-1"; }

# q MEMBER SQL: one statement, unaligned output, errors on stdout too.
q() { docker exec "$(container "$1")" psql -U postgres -X -At -c "$2" 2>&1; }

synod() { docker exec -u postgres "$(container "$1")" synod "${@:2}"; }

cleanup() {
    if [ -n "${KEEP:-}" ]; then
        say "kept: docker compose -p $PROJECT, container $PROJECT-witness, $WORK"
        return
    fi
    docker rm -f "$PROJECT-witness" >/dev/null 2>&1
    dc down -v --timeout 5 >/dev/null 2>&1
    rm -rf "$WORK"
}
trap cleanup EXIT

fail() {
    say "FAILED: $*"
    dc logs --tail 30 2>&1
    docker logs --tail 10 "$PROJECT-witness" 2>&1
    say "FAILED: $*"
    exit 1
}

expect_eq() {
    if [ "$2" = "$3" ]; then say "ok: $1"; else fail "$1: got [$2], expected [$3]"; fi
}

# waitfor DESCRIPTION SECONDS CONDITION
waitfor() {
    local what=$1 limit=$2 start
    shift 2
    start=$(date +%s)
    until eval "$@" >/dev/null 2>&1; do
        if [ $(($(date +%s) - start)) -ge "$limit" ]; then fail "$what (waited ${limit}s)"; fi
        sleep 0.5
    done
    say "ok: $what ($(($(date +%s) - start))s)"
}

running() { [ "$(docker inspect -f '{{.State.Running}}' "$(container "$1")" 2>/dev/null)" = true ]; }

# The cluster as some running member sees it.
status_json() {
    local m
    for m in pg1 pg2 pg3; do
        running "$m" || continue
        if synod "$m" status --json 2>/dev/null; then return 0; fi
        [ $? -eq 1 ] && return 0
    done
    return 1
}

primary() {
    status_json | grep -m1 '^  "primary": ' | sed 's/.*"primary": "\{0,1\}\([^",]*\)"\{0,1\},*/\1/'
}

healthy() {
    local m
    for m in pg1 pg2 pg3; do
        running "$m" && synod "$m" status >/dev/null 2>&1 && return 0
    done
    return 1
}

# Healthy, and the primary takes writes: no transition under way.
settled() {
    local p
    healthy && p=$(primary) && [ -n "$p" ] && [ "$(q "$p" "SELECT pg_is_in_recovery()")" = f ]
}

# How often synod preflight rewound a member.
rewinds() { dc logs "$1" 2>&1 | grep -c "synod preflight: rewound from"; }

openssl rand -hex 32 >"$WORK/cluster.secret"
chown 999:999 "$WORK/cluster.secret"
chmod 600 "$WORK/cluster.secret"
dc down -v --timeout 5 >/dev/null 2>&1

say "first member"
dc up -d pg1 || fail "starting pg1"
waitfor "pg1 is bootstrapped" 120 '[ "$(q pg1 "SELECT synod.bootstrap()")" = "bootstrapped cluster \"demo\" with this node as primary" ]'
waitfor "pg1 is the primary" 30 '[ "$(primary)" = pg1 ]'

say "members cloned from the cluster"
dc up -d pg2 pg3 || fail "starting pg2 and pg3"
for m in pg2 pg3; do
    waitfor "$m joined" 180 'q '$m' "SELECT synod.join()" | grep -q "^joined the cluster"'
done
waitfor "the cluster is healthy" 60 healthy
expect_eq "three voters" "$(q pg1 "SELECT count(*) FROM synod.members() WHERE role = 'voter'")" 3
expect_eq "pg2 took its own identity" "$(q pg2 "SHOW synod.node_name")" pg2
expect_eq "pg3 took its own HTTP address" "$(q pg3 "SHOW synod.http_address")" "${IP[pg3]}:8008"

q pg1 "CREATE TABLE t (id int)" >/dev/null
q pg1 "INSERT INTO t SELECT generate_series(1, 100)" >/dev/null
for m in pg2 pg3; do
    waitfor "$m replicates" 30 '[ "$(q '$m' "SELECT count(*) FROM t")" = 100 ]'
done

say "a witness from the same image"
docker run -d --name "$PROJECT-witness" --network "$NET" --ip "${IP[witness]}" \
    -v "$WORK/cluster.secret:/etc/synod/cluster.secret:ro" "$IMAGE" \
    synod witness --node-id 9 --node-name witness --listen "${IP[witness]}:7432" \
    --data-dir /var/lib/synod-witness --seed "${IP[pg1]}:7432" \
    --auth-secret-file /etc/synod/cluster.secret >/dev/null || fail "starting the witness"
waitfor "the witness joined" 60 '[ "$(q pg1 "SELECT role FROM synod.members() WHERE name = '"'witness'"'")" = witness ]'
expect_eq "the witness runs as postgres" "$(docker exec "$PROJECT-witness" stat -c %U /proc/1)" postgres
waitfor "the cluster is healthy with the witness" 60 healthy

say "failover"
old=$(primary)
dc stop "$old" >/dev/null
waitfor "a new primary after $old stopped" 60 '[ -n "$(primary)" ] && [ "$(primary)" != '"$old"' ]'
new=$(primary)
waitfor "$new takes writes" 30 '[ "$(q '"$new"' "WITH i AS (INSERT INTO t VALUES (101) RETURNING id) SELECT id FROM i")" = 101 ]'
dc start "$old" >/dev/null
waitfor "$old is back as a standby" 90 settled
waitfor "$old replicates" 30 '[ "$(q '"$old"' "SELECT count(*) FROM t")" = 101 ]'

say "rewind after a partition"
old=$(primary)
rewinds=$(rewinds "$old")
docker network disconnect "$NET" "$(container "$old")" || fail "partitioning $old"
# Commits only on the cut-off primary: its WAL diverges from what the others elect.
q "$old" "SET synchronous_commit = local; INSERT INTO t SELECT generate_series(1001, 2000)" >/dev/null
waitfor "a new primary after $old was cut off" 60 '[ -n "$(primary)" ] && [ "$(primary)" != '"$old"' ]'
new=$(primary)
docker network connect --ip "${IP[$old]}" "$NET" "$(container "$old")" || fail "reconnecting $old"
# The worker stops the server, the restart policy starts the container again and synod
# preflight rewinds the data directory before the server starts.
waitfor "synod preflight rewound $old" 120 '[ "$(rewinds '"$old"')" -gt '"$rewinds"' ]'
waitfor "the cluster is healthy after the rewind" 120 settled
expect_eq "$old dropped what only it had" "$(q "$old" "SELECT count(*) FROM t WHERE id > 1000")" 0

say "crashed primary"
old=$(primary)
restarts=$(docker inspect -f '{{.RestartCount}}' "$(container "$old")")
kill -9 "$(docker inspect -f '{{.State.Pid}}' "$(container "$old")")"
waitfor "$old restarted" 60 \
    '[ "$(docker inspect -f "{{.RestartCount}}" '"$(container "$old")"')" -gt '"$restarts"' ] && running '"$old"
waitfor "$old accepts connections again" 60 'q '"$old"' "SELECT 1" | grep -qx 1'
waitfor "the cluster is healthy after the crash" 120 settled

say "switch-over"
target=pg1
[ "$(primary)" = pg1 ] && target=pg2
# Retried while the cluster still settles a transition.
waitfor "switch-over to $target" 60 'synod '"$target"' switch-over --target '"$target"
expect_eq "$target is the primary" "$(primary)" "$target"
waitfor "the cluster is healthy after the switch-over" 60 settled

say "passed"
