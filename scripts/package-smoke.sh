#!/usr/bin/env bash
# Smoke test of a release tarball in the official postgres image of its major version: the
# binaries load on a distribution other than the build one, install.sh finds the right
# directories, and the extension installs and answers.
#
# Usage: scripts/package-smoke.sh <tarball>
set -euo pipefail

TARBALL=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
NAME=$(basename "$TARBALL" .tar.gz)
MAJOR=$(sed -n 's/^pg_synod-[^-]*-pg\([0-9]*\)-.*/\1/p' <<<"$NAME")
VERSION=$(sed -n 's/^pg_synod-\([^-]*\)-pg.*/\1/p' <<<"$NAME")
[ -n "$MAJOR" ] && [ -n "$VERSION" ] || { echo "package-smoke: unexpected name $NAME" >&2; exit 1; }

docker run --rm -v "$TARBALL:/tmp/$NAME.tar.gz:ro" -e NAME="$NAME" -e VERSION="$VERSION" \
    "postgres:$MAJOR" bash -euo pipefail -c '
    mkdir /tmp/pkg
    tar -xzf "/tmp/$NAME.tar.gz" -C /tmp/pkg --strip-components=1
    /tmp/pkg/install.sh
    [ "$(synod --version)" = "synod $VERSION" ]
    gosu postgres initdb -D /tmp/data >/dev/null
    echo "shared_preload_libraries = '"'pg_synod'"'" >>/tmp/data/postgresql.conf
    gosu postgres pg_ctl -D /tmp/data -l /tmp/log -w start >/dev/null
    trap "gosu postgres pg_ctl -D /tmp/data -m immediate stop >/dev/null; cat /tmp/log" ERR
    gosu postgres psql -X -q -c "CREATE EXTENSION pg_synod"
    got=$(gosu postgres psql -X -At -c "SELECT extversion FROM pg_extension WHERE extname = '"'pg_synod'"'")
    [ "$got" = "$VERSION" ]
    gosu postgres psql -X -At -c "SELECT raft_state FROM synod.local_status()"
    gosu postgres pg_ctl -D /tmp/data -m fast -w stop >/dev/null
'
echo "package-smoke: $NAME ok"
