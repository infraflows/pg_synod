#!/usr/bin/env bash
# Entrypoint of the pg_synod image. It is the official postgres image's entrypoint, whose
# functions it reuses, with three additions:
#
# - A new member's data directory is copied from the cluster with `synod clone` when
#   SYNOD_CLONE_FROM names a member's group communication address, instead of initdb.
# - On the first member's initdb, the pg_synod settings from the SYNOD_* variables go into
#   postgresql.conf, and the extension, the replication role and its pg_hba line are created.
# - `synod preflight` runs before every start of the server, as systemd's ExecStartPre does:
#   it rewinds or recopies the data directory when the pg_synod worker asked for it.
#
# Variables, read when the data directory is created (later changes go through
# synod.set_setting, `synod set` or ALTER SYSTEM):
#   SYNOD_NODE_ID, SYNOD_NODE_NAME, SYNOD_LOCAL_ADDRESS, SYNOD_REPLICATION_CONNINFO
#                     required: this member's synod.node_id, synod.node_name,
#                     synod.local_address and synod.replication_conninfo
#   SYNOD_<NAME>      any other pg_synod setting synod.<name>, e.g. SYNOD_SEEDS,
#                     SYNOD_HTTP_ADDRESS, SYNOD_AUTH_SECRET_FILE, SYNOD_ZONE
#   SYNOD_CLONE_FROM  host:port of a member: copy the data directory from the cluster
#   SYNOD_REPLICATION_USER
#                     the role members replicate and rewind as (default replicator)
# Read on every start:
#   SYNOD_REPLICATION_PASSWORD, SYNOD_REPLICATION_PASSWORD_FILE
#                     its password: the first member creates the role with it, and every
#                     member connects with it through a password file
set -Eeo pipefail

# shellcheck source=/dev/null
source /usr/local/bin/docker-entrypoint.sh

# Variables of this script rather than pg_synod settings.
synod_own=(SYNOD_CLONE_FROM SYNOD_REPLICATION_USER SYNOD_REPLICATION_PASSWORD
    SYNOD_REPLICATION_PASSWORD_FILE)
# Settings that synod clone takes as options.
synod_identity=(SYNOD_NODE_ID SYNOD_NODE_NAME SYNOD_LOCAL_ADDRESS SYNOD_REPLICATION_CONNINFO)

synod_log() {
    printf 'synod-entrypoint: %s\n' "$*"
}

synod_die() {
    printf 'synod-entrypoint: %s\n' "$*" >&2
    exit 1
}

# Prints "name value" for every exported SYNOD_* variable that is a pg_synod setting, except
# the identity ones when $1 is "without-identity".
synod_settings() {
    local var skip own
    for var in $(compgen -e SYNOD_); do
        skip=
        for own in "${synod_own[@]}"; do [ "$var" = "$own" ] && skip=1; done
        if [ "${1:-}" = without-identity ]; then
            for own in "${synod_identity[@]}"; do [ "$var" = "$own" ] && skip=1; done
        fi
        [ -n "$skip" ] && continue
        local name=${var#SYNOD_}
        printf 'synod.%s %s\n' "${name,,}" "${!var}"
    done
}

# A value quoted for postgresql.conf.
synod_quote() {
    local v=${1//\\/\\\\}
    printf "'%s'" "${v//\'/\'\'}"
}

synod_require_identity() {
    local var
    for var in "${synod_identity[@]}"; do
        [ -n "${!var:-}" ] || synod_die "$var is not set; a new member needs ${synod_identity[*]}"
    done
}

# Members connect to each other as the replication role: walreceiver, pg_rewind and
# pg_basebackup all read this password file.
synod_setup_pgpass() {
    file_env SYNOD_REPLICATION_PASSWORD
    : "${SYNOD_REPLICATION_USER:=replicator}"
    [ -n "${SYNOD_REPLICATION_PASSWORD:-}" ] || return 0
    local pass=${SYNOD_REPLICATION_PASSWORD//\\/\\\\}
    pass=${pass//:/\\:}
    export PGPASSFILE=/var/run/postgresql/synod.pgpass
    (umask 077 && printf '*:*:*:%s:%s\n' "$SYNOD_REPLICATION_USER" "$pass" >"$PGPASSFILE")
}

# The first member: settings in postgresql.conf, the replication line in pg_hba.conf.
synod_configure() {
    {
        printf '\n# pg_synod, written by synod-entrypoint when the data directory was created.\n'
        printf "shared_preload_libraries = 'pg_synod'\n"
        # pg_rewind needs it unless data checksums are on (initdb before PostgreSQL 18 leaves
        # them off).
        printf "wal_log_hints = on\n"
        printf "include_if_exists = 'pg_synod/managed.conf'\n"
    } >>"$PGDATA/postgresql.conf"
    printf 'host replication %s all %s\n' "$SYNOD_REPLICATION_USER" "$POSTGRES_HOST_AUTH_METHOD" \
        >>"$PGDATA/pg_hba.conf"
}

# Written after the temporary server stopped: with synod.node_id set it would start a Raft
# node. managed.conf stays last, it overrides what is above.
synod_configure_node() {
    local conf=$PGDATA/postgresql.conf name value
    sed -i "/^include_if_exists = 'pg_synod\/managed.conf'$/d" "$conf"
    while read -r name value; do
        printf '%s = %s\n' "$name" "$(synod_quote "$value")"
    done < <(synod_settings) >>"$conf"
    printf "include_if_exists = 'pg_synod/managed.conf'\n" >>"$conf"
}

# The extension and the replication role, in the temporary server.
synod_setup_db() {
    local db=${SYNOD_DATABASE:-postgres}
    docker_process_sql --dbname "$db" -c 'CREATE EXTENSION IF NOT EXISTS pg_synod'
    [ -n "${SYNOD_REPLICATION_PASSWORD:-}" ] ||
        synod_die "SYNOD_REPLICATION_PASSWORD is not set; the members need it to replicate"
    docker_process_sql --dbname postgres --set role="$SYNOD_REPLICATION_USER" \
        --set password="$SYNOD_REPLICATION_PASSWORD" <<-'EOSQL'
		CREATE ROLE :"role" WITH REPLICATION LOGIN PASSWORD :'password';
		-- pg_rewind runs as this role against the primary.
		GRANT EXECUTE ON FUNCTION pg_ls_dir(text, boolean, boolean) TO :"role";
		GRANT EXECUTE ON FUNCTION pg_stat_file(text, boolean) TO :"role";
		GRANT EXECUTE ON FUNCTION pg_read_binary_file(text) TO :"role";
		GRANT EXECUTE ON FUNCTION pg_read_binary_file(text, bigint, bigint, boolean) TO :"role";
	EOSQL
}

synod_clone() {
    local args=(clone -D "$PGDATA" --target "$SYNOD_CLONE_FROM"
        --node-id "$SYNOD_NODE_ID" --node-name "$SYNOD_NODE_NAME"
        --local-address "$SYNOD_LOCAL_ADDRESS"
        --replication-conninfo "$SYNOD_REPLICATION_CONNINFO")
    # Group communication with the member the copy is asked from.
    [ -n "${SYNOD_AUTH_SECRET_FILE:-}" ] && args+=(--auth-secret-file "$SYNOD_AUTH_SECRET_FILE")
    [ -n "${SYNOD_TLS_CA_FILE:-}" ] && args+=(--tls-ca "$SYNOD_TLS_CA_FILE")
    [ -n "${SYNOD_TLS_CERT_FILE:-}" ] && args+=(--tls-cert "$SYNOD_TLS_CERT_FILE")
    [ -n "${SYNOD_TLS_KEY_FILE:-}" ] && args+=(--tls-key "$SYNOD_TLS_KEY_FILE")
    local name value
    while read -r name value; do
        args+=(--set "$name=$value")
    done < <(synod_settings without-identity)
    synod_log "copying the data directory from the cluster through $SYNOD_CLONE_FROM"
    if ! synod "${args[@]}"; then
        # synod clone takes only an empty directory: leave one for the next attempt.
        find "$PGDATA" -mindepth 1 -delete
        synod_die "synod clone failed; is the cluster bootstrapped and $SYNOD_CLONE_FROM reachable?"
    fi
    synod_log "data directory ready; run SELECT synod.join() once the server is up"
}

synod_main() {
    if [ "${1:0:1}" = '-' ]; then
        set -- postgres "$@"
    fi
    # synod itself (a witness, status) runs as postgres too.
    if [ "$1" = synod ] && [ "$(id -u)" = 0 ]; then
        exec gosu postgres "$@"
    fi
    if [ "$1" != postgres ] || _pg_want_help "$@"; then
        exec "$@"
    fi

    docker_setup_env
    docker_create_db_directories
    local parent
    parent=$(dirname "$PGDATA")
    if [ "$(id -u)" = 0 ]; then
        # synod preflight keeps this node's own files next to the data directory while it
        # rewinds or recopies it. The PostgreSQL 18 image creates the parent as root.
        if [ "$parent" = "/var/lib/postgresql/$PG_MAJOR" ]; then
            chown postgres:postgres "$parent"
        fi
        exec gosu postgres "$BASH_SOURCE" "$@"
    fi
    [ -w "$parent" ] ||
        synod_log "warning: $parent is not writable; synod preflight cannot rewind or recopy $PGDATA"
    synod_setup_pgpass

    if [ -z "$DATABASE_ALREADY_EXISTS" ]; then
        synod_require_identity
        if [ -n "${SYNOD_CLONE_FROM:-}" ]; then
            synod_clone
        else
            docker_verify_minimum_env
            docker_error_old_databases
            ls /docker-entrypoint-initdb.d/ >/dev/null
            docker_init_database_dir
            pg_setup_hba_conf "$@"
            synod_configure
            export PGPASSWORD="${PGPASSWORD:-$POSTGRES_PASSWORD}"
            docker_temp_server_start "$@"
            docker_setup_db
            synod_setup_db
            docker_process_init_files /docker-entrypoint-initdb.d/*
            docker_temp_server_stop
            unset PGPASSWORD
            synod_configure_node
            synod_log "data directory ready; run SELECT synod.bootstrap() once the server is up"
        fi
    fi

    synod preflight -D "$PGDATA"
    unset "${!POSTGRES_@}" SYNOD_REPLICATION_PASSWORD
    exec "$@"
}

if ! _is_sourced; then
    synod_main "$@"
fi
