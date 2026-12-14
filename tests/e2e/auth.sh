#!/usr/bin/env bash
# The cluster secret: members and the witness prove it on every call, a copy made by
# synodctl clone brings it along, clients without it are refused, an unprotected witness off
# loopback refuses to start, and the secret rotates by reloading while the cluster fails over.
source "$(dirname "$0")/lib.sh"

KEY1=e2e-secret-one-0123456789
KEY2=e2e-secret-two-9876543210
# write_secret FILE KEY...: one key per line, readable by its owner only.
write_secret() {
    local file=$1
    shift
    printf '%s\n' "$@" >"$file"
    chmod 600 "$file"
}
write_secret "$WORK/admin.secret" "$KEY1"
write_secret "$WORK/witness.secret" "$KEY1"
CTL_ARGS="--auth-secret-file $WORK/admin.secret"
# pg1 gets the file; the others must have it from the copy of pg1's data directory.
before_start() {
    local file
    file="$(datadir "$1")/cluster.secret"
    if [ "$1" = 1 ]; then
        write_secret "$file" "$KEY1"
    else
        [ -f "$file" ] || fail "the copy of pg$1 lacks the secret file"
    fi
}

init_primary 1 "synod.auth_secret_file = 'cluster.secret'"
add_member 2
add_member 3
start_witness --auth-secret-file "$WORK/witness.secret"
waitfor "the cluster is healthy with the secret" 60 healthy
check "synodctl status -D reads the secret file" '"$SYNODCTL" status -D "$(datadir 2)" >/dev/null'
"$SYNODCTL" status --address "$(raft_addr 1)" >/dev/null 2>&1
expect_eq "a client without the secret is refused" "$?" 3
write_secret "$WORK/other.secret" "someone-else-0123456789"
"$SYNODCTL" status --address "$(raft_addr 1)" --auth-secret-file "$WORK/other.secret" >/dev/null 2>&1
expect_eq "a client with another secret is refused" "$?" 3

"$SYNODCTL" witness --node-id 8 --node-name w8 --listen "0.0.0.0:$(raft_port 8)" \
    --data-dir "$WORK/w8" --seed "$(raft_addr 1)" >"$WORK/w8.log" 2>&1 &
W8=$!
sleep 3
if kill -0 "$W8" 2>/dev/null; then
    kill "$W8"
    fail "an unprotected witness off loopback started"
fi
check "an unprotected witness off loopback refuses to start" 'grep -q refusing "$WORK/w8.log"'

say "rotation: accept both keys, sign with the new one"
for n in 1 2 3; do write_secret "$(datadir "$n")/cluster.secret" "$KEY2" "$KEY1"; done
write_secret "$WORK/witness.secret" "$KEY2" "$KEY1"
for n in 1 2 3; do q "$n" "SELECT pg_reload_conf()" >/dev/null; done
kill -HUP "$WITNESS_PID"
write_secret "$WORK/admin.secret" "$KEY2"
waitfor "the new key is accepted" 10 healthy
say "rotation: drop the old key"
for n in 1 2 3; do write_secret "$(datadir "$n")/cluster.secret" "$KEY2"; done
write_secret "$WORK/witness.secret" "$KEY2"
for n in 1 2 3; do q "$n" "SELECT pg_reload_conf()" >/dev/null; done
kill -HUP "$WITNESS_PID"
write_secret "$WORK/old.secret" "$KEY1"
waitfor "the old key is refused" 10 \
    '! "$SYNODCTL" status --address "$(raft_addr 1)" --auth-secret-file "$WORK/old.secret" >/dev/null 2>&1'
check "the witness reloaded its secret" 'grep -q "reloaded the cluster secret" "$WORK/witness.log"'
waitfor "the cluster is healthy with the new key" 30 healthy

say "pg1 crashes"
stop_pg 1 immediate
waitfor "another member is promoted with the new key" 60 \
    'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
passed
