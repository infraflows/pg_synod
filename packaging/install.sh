#!/bin/sh
# Installs pg_synod @VERSION@ for PostgreSQL @PG_MAJOR@: the extension into the PostgreSQL
# installation that pg_config describes, and synod into a directory on PATH.
#
# Usage: ./install.sh [--pg-config <path>] [--bindir <dir>] [--no-synod]
#   --pg-config  pg_config of the PostgreSQL @PG_MAJOR@ installation; by default $PG_CONFIG,
#                then the usual PGDG paths, then pg_config on PATH
#   --pkglibdir, --extension-dir
#                install there instead of where pg_config says (no pg_config needed when
#                both are given)
#   --bindir     where synod goes (default /usr/local/bin)
#   --no-synod   install only the extension
set -eu

MAJOR=@PG_MAJOR@
HERE=$(cd "$(dirname "$0")" && pwd)
PG_CONFIG=${PG_CONFIG:-}
PKGLIBDIR=
EXTDIR=
BINDIR=/usr/local/bin
SYNOD=yes

die() {
    echo "install.sh: $*" >&2
    exit 1
}

while [ $# -gt 0 ]; do
    case $1 in
    --pg-config) PG_CONFIG=${2:?}; shift 2 ;;
    --pkglibdir) PKGLIBDIR=${2:?}; shift 2 ;;
    --extension-dir) EXTDIR=${2:?}; shift 2 ;;
    --bindir) BINDIR=${2:?}; shift 2 ;;
    --no-synod) SYNOD=no; shift ;;
    -h | --help) sed -n '2,13s/^# \{0,1\}//p' "$0"; exit 0 ;;
    *) die "unknown option $1 (see --help)" ;;
    esac
done

if [ -z "$PKGLIBDIR" ] || [ -z "$EXTDIR" ]; then
    if [ -z "$PG_CONFIG" ]; then
        # pg_config on PATH may belong to another major version, or come with libpq only.
        for c in /usr/pgsql-$MAJOR/bin/pg_config /usr/lib/postgresql/$MAJOR/bin/pg_config; do
            if [ -x "$c" ]; then PG_CONFIG=$c; break; fi
        done
        [ -n "$PG_CONFIG" ] || PG_CONFIG=$(command -v pg_config || true)
    fi
    [ -n "$PG_CONFIG" ] && [ -x "$PG_CONFIG" ] ||
        die "pg_config of PostgreSQL $MAJOR not found; pass --pg-config"
    found=$("$PG_CONFIG" --version | sed -n 's/^PostgreSQL \([0-9][0-9]*\).*/\1/p')
    [ "$found" = "$MAJOR" ] ||
        die "$PG_CONFIG is PostgreSQL ${found:-of unknown version}; this package is for PostgreSQL $MAJOR"
    [ -n "$PKGLIBDIR" ] || PKGLIBDIR=$("$PG_CONFIG" --pkglibdir)
    [ -n "$EXTDIR" ] || EXTDIR=$("$PG_CONFIG" --sharedir)/extension
fi

[ -d "$PKGLIBDIR" ] || die "$PKGLIBDIR does not exist; is PostgreSQL $MAJOR installed?"
[ -d "$EXTDIR" ] || die "$EXTDIR does not exist; is PostgreSQL $MAJOR installed?"

install -m 755 "$HERE/lib/pg_synod.so" "$PKGLIBDIR/pg_synod.so"
echo "installed $PKGLIBDIR/pg_synod.so"
for f in "$HERE"/extension/*; do
    install -m 644 "$f" "$EXTDIR/"
done
echo "installed pg_synod.control and its SQL scripts in $EXTDIR"
if [ "$SYNOD" = yes ]; then
    mkdir -p "$BINDIR"
    install -m 755 "$HERE/bin/synod" "$BINDIR/synod"
    echo "installed $BINDIR/synod"
fi
