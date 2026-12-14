#!/usr/bin/env bash
# Mutual TLS between members: the cluster forms and fails over over TLS, synodctl reads the
# TLS files from a data directory, and a plaintext client is refused.
source "$(dirname "$0")/lib.sh"

PKI=$WORK/pki
mkdir -p "$PKI"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj "/CN=e2e CA" -keyout "$PKI/ca.key" -out "$PKI/ca.pem" 2>/dev/null || fail "CA"
printf "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n" >"$PKI/ext.cnf"
for name in pg1 pg2 pg3 witness admin; do
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=$name" \
        -keyout "$PKI/$name.key" -out "$PKI/$name.csr" 2>/dev/null &&
        openssl x509 -req -in "$PKI/$name.csr" -CA "$PKI/ca.pem" -CAkey "$PKI/ca.key" \
            -CAcreateserial -days 2 -extfile "$PKI/ext.cnf" -out "$PKI/$name.pem" 2>/dev/null ||
        fail "certificate for $name"
done
# Every member keeps its files under the same names in its data directory.
place() { cp "$PKI/ca.pem" "$(datadir "$1")/ca.pem"; cp "$PKI/pg$1.pem" "$(datadir "$1")/node.pem"; cp "$PKI/pg$1.key" "$(datadir "$1")/node.key"; }
before_start() { place "$1"; }
CTL_ARGS="--tls-ca $PKI/ca.pem --tls-cert $PKI/admin.pem --tls-key $PKI/admin.key"

"$BIN/initdb" -D "$(datadir 1)" -A trust -U postgres >/dev/null
place 1
init_primary_tls() {
    local d
    d=$(datadir 1)
    {
        member_conf 1
        echo "synod.tls_ca_file = 'ca.pem'"
        echo "synod.tls_cert_file = 'node.pem'"
        echo "synod.tls_key_file = 'node.key'"
    } >>"$d/postgresql.conf"
    start_pg 1
    NODES="$NODES 1"
    q 1 "CREATE EXTENSION pg_synod" >/dev/null
    waitfor "pg1 ready to bootstrap" 20 '[ "$(q 1 "SELECT raft_state FROM synod.local_status()")" = learner ]'
    q 1 "SELECT synod.bootstrap()" | grep -q bootstrapped || fail "bootstrap pg1"
}
init_primary_tls
add_member 2
add_member 3
start_witness --tls-ca "$PKI/ca.pem" --tls-cert "$PKI/witness.pem" --tls-key "$PKI/witness.key"
waitfor "the cluster is healthy over TLS" 60 healthy
check "synodctl status -D reads the TLS files" '"$SYNODCTL" status -D "$(datadir 2)" >/dev/null'
"$SYNODCTL" status --address "$(raft_addr 1)" >/dev/null 2>&1
expect_eq "a plaintext client is refused" "$?" 3

say "pg1 crashes"
stop_pg 1 immediate
waitfor "another member is promoted over TLS" 60 'p=$(primary_name); [ -n "$p" ] && [ "$p" != pg1 ] && [ "$p" != null ]'
P=$(primary_name)
expect_eq "BEFORE reads work over TLS" \
    "$(qq "$([ "$P" = pg2 ] && echo 3 || echo 2)" -c "SET synod.read_consistency = before" -c "SELECT 1" | tail -1)" 1
passed
