#!/usr/bin/env bash
# Checks the pg_synod extension's SQL objects across versions.
#
# - The SQL pgrx generates for the current version must match its frozen copy in
#   crates/pg_synod/sql/frozen/: SQL changes need a new version, an upgrade script and a new
#   frozen copy (make schema-freeze).
# - Every older frozen version, updated with ALTER EXTENSION pg_synod UPDATE through the
#   upgrade scripts in crates/pg_synod/sql/, must end up exactly like a fresh install.
#
# Both compare database catalogs, not SQL text: functions with their signatures, results,
# defaults, volatility, strictness, parallel safety and privileges, the extension's member
# objects, and the schema's privileges.
#
# Usage: scripts/extension-check.sh <pg_config>
set -euo pipefail

PG_CONFIG=${1:?usage: $0 <pg_config>}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
CRATE=$ROOT/crates/pg_synod
FROZEN=$CRATE/sql/frozen
VERSION=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/Cargo.toml" | head -1)
BIN=$("$PG_CONFIG" --bindir)
EXTDIR=$("$PG_CONFIG" --sharedir)/extension

fail() {
    echo "extension-check: $*" >&2
    exit 1
}

[ -f "$FROZEN/pg_synod--$VERSION.sql" ] ||
    fail "no frozen SQL for version $VERSION; run make schema-freeze"

(cd "$CRATE" && cargo pgrx install --pg-config "$PG_CONFIG" >/dev/null)

TMP=$(mktemp -d "${TMPDIR:-/tmp}/synod-extension-check.XXXXXX")
COPIED=()
cleanup() {
    "$BIN/pg_ctl" -D "$TMP/data" -m immediate stop >/dev/null 2>&1 || true
    # Put the extension directory back as it was.
    for f in "${COPIED[@]}"; do
        rm -f "$f"
        if [ -f "$TMP/saved/${f##*/}" ]; then mv "$TMP/saved/${f##*/}" "$f"; fi
    done
    rm -rf "$TMP"
}
trap cleanup EXIT

# Frozen copies go next to the installed scripts: older versions under their own names, the
# current one under <version>-frozen so it does not replace the generated script.
OLDER=()
for f in "$FROZEN"/pg_synod--*.sql; do
    v=${f##*/pg_synod--}
    v=${v%.sql}
    if [ "$v" = "$VERSION" ]; then
        dest=$EXTDIR/pg_synod--$VERSION-frozen.sql
    else
        dest=$EXTDIR/pg_synod--$v.sql
        OLDER+=("$v")
    fi
    if [ -f "$dest" ]; then
        mkdir -p "$TMP/saved"
        cp "$dest" "$TMP/saved/"
    fi
    COPIED+=("$dest")
    cp "$f" "$dest"
done

"$BIN/initdb" -D "$TMP/data" -A trust -U postgres >/dev/null
cat >>"$TMP/data/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$TMP'
port = 5499
shared_preload_libraries = 'pg_synod'
EOF
"$BIN/pg_ctl" -D "$TMP/data" -l "$TMP/server.log" -w start >/dev/null

psql() { "$BIN/psql" -h "$TMP" -p 5499 -U postgres -X -q -v ON_ERROR_STOP=1 "$@"; }

fingerprint() {
    psql -d "$1" -At <<'SQL'
SELECT 'function ' || p.oid::regprocedure
       || ' (' || pg_get_function_arguments(p.oid) || ')'
       || ' returns ' || pg_get_function_result(p.oid)
       || ' volatility ' || p.provolatile::text || ' parallel ' || p.proparallel::text
       || CASE WHEN p.proisstrict THEN ' strict' ELSE '' END
       || CASE WHEN p.prosecdef THEN ' security definer' ELSE '' END
       || ' language ' || l.lanname || ' symbol ' || p.prosrc
       || ' acl ' || coalesce(p.proacl::text, 'default')
FROM pg_proc p
JOIN pg_namespace n ON n.oid = p.pronamespace
JOIN pg_language l ON l.oid = p.prolang
WHERE n.nspname = 'synod'
UNION ALL
SELECT 'member ' || pg_describe_object(d.classid, d.objid, d.objsubid)
FROM pg_depend d
JOIN pg_extension e ON d.refclassid = 'pg_extension'::regclass AND d.refobjid = e.oid
WHERE e.extname = 'pg_synod' AND d.deptype = 'e'
UNION ALL
SELECT 'schema acl ' || coalesce(nspacl::text, 'default') FROM pg_namespace WHERE nspname = 'synod'
ORDER BY 1;
SQL
}

# Fails with a diff when database $1 differs from the fresh install.
compare() {
    fingerprint "$1" >"$TMP/$1.txt"
    if ! diff -u "$TMP/fresh.txt" "$TMP/$1.txt" >"$TMP/$1.diff"; then
        sed 's/^/    /' "$TMP/$1.diff" >&2
        fail "$2"
    fi
}

psql -d postgres -c "CREATE DATABASE fresh"
psql -d fresh -c "CREATE EXTENSION pg_synod"
fingerprint fresh >"$TMP/fresh.txt"
echo "extension-check: version $VERSION installs $(grep -c '^function' "$TMP/fresh.txt") functions"

psql -d postgres -c "CREATE DATABASE frozen"
psql -d frozen -c "CREATE EXTENSION pg_synod VERSION '$VERSION-frozen'"
compare frozen "the SQL of version $VERSION changed (- generated now, + frozen): \
released versions are frozen. Raise the version in Cargo.toml, write \
crates/pg_synod/sql/pg_synod--$VERSION--<new>.sql and run make schema-freeze; while \
<new> is unreleased, run make schema-freeze again after each change."

i=0
while IFS= read -r v; do
    [ -n "$v" ] || continue
    i=$((i + 1))
    db=from_$i
    psql -d postgres -c "CREATE DATABASE $db"
    psql -d "$db" -c "CREATE EXTENSION pg_synod VERSION '$v'"
    psql -d "$db" -c "ALTER EXTENSION pg_synod UPDATE" ||
        fail "no upgrade path from $v to $VERSION: add crates/pg_synod/sql/pg_synod--$v--<next>.sql"
    compare "$db" "updating from $v does not give what a fresh install of $VERSION gives \
(- fresh, + updated): fix the upgrade scripts"
    echo "extension-check: $v updates to $VERSION exactly like a fresh install"
done < <(printf '%s\n' "${OLDER[@]:-}" | sort -V)

[ "$i" -gt 0 ] || echo "extension-check: no older versions to update from"
echo "extension-check: ok"
