#!/usr/bin/env bash
# The HTTP endpoints over HTTPS and limited to some client addresses, on members and on the
# witness; and synodctl clone --target copying from the primary although the target member
# is a standby.
source "$(dirname "$0")/lib.sh"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1" \
    -keyout "$WORK/http.key" -out "$WORK/http.pem" 2>/dev/null || fail "HTTP certificate"
# pg1 gets the certificate; its copies inherit it with the configuration.
before_start() {
    case $1 in
    1) cp "$WORK/http.pem" "$WORK/http.key" "$(datadir 1)/" ;;
    3)
        expect_eq "the copy for pg3 reserved WAL on the primary" \
            "$(q 1 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'synod_pg_3'")" 1
        expect_eq "and not on the standby named as target" \
            "$(q 2 "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'synod_pg_3'")" 0
        ;;
    esac
}

init_primary 1 "synod.http_cert_file = 'http.pem'" "synod.http_key_file = 'http.key'" \
    "synod.http_allow = '127.0.0.1, ::1'"
add_member 2 --set "synod.http_allow=10.0.0.0/8"
CLONE_TARGET=$(raft_addr 2) add_member 3
start_witness --http-cert "$WORK/http.pem" --http-key "$WORK/http.key"
waitfor "the cluster is healthy" 60 healthy

HTTP_SCHEME=https
expect_eq "/primary on pg1 over HTTPS" "$(http_code 1 /primary --cacert "$WORK/http.pem")" 200
expect_eq "/replica on pg3 over HTTPS, inherited from the copy" \
    "$(http_code 3 /replica --cacert "$WORK/http.pem")" 200
expect_eq "/health on the witness over HTTPS" "$(http_code 9 /health --cacert "$WORK/http.pem")" 200
expect_eq "pg2 does not answer a client outside its allow list" \
    "$(http_code 2 /replica --cacert "$WORK/http.pem")" 000
HTTP_SCHEME=http
expect_eq "plain HTTP gets no answer from pg1" "$(http_code 1 /primary)" 000
passed
