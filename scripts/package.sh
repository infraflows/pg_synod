#!/usr/bin/env bash
# Builds the binary release tarball of pg_synod for one PostgreSQL major version:
#
#   <out>/pg_synod-<version>-pg<major>-linux-<arch>.tar.gz
#
# holding the extension (pg_synod.so, the control file and every SQL script), the synod
# command-line tool, install.sh and the licenses. The binaries need the glibc of the build
# host or newer: release builds run in packaging/build.Dockerfile (see package-docker.sh).
#
# Usage: scripts/package.sh <pg_config> [<out dir>]    (default dist)
set -euo pipefail

PG_CONFIG=${1:?usage: $0 <pg_config> [<out dir>]}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=$(mkdir -p "${2:-$ROOT/dist}" && cd "${2:-$ROOT/dist}" && pwd)
VERSION=$(sed -n 's/^version = "\(.*\)"$/\1/p' "$ROOT/Cargo.toml" | head -1)
MAJOR=$("$PG_CONFIG" --version | sed -n 's/^PostgreSQL \([0-9][0-9]*\).*/\1/p')
[ -n "$MAJOR" ] || { echo "package: cannot read the version of $PG_CONFIG" >&2; exit 1; }
[ "$(uname -s)" = Linux ] || { echo "package: Linux only" >&2; exit 1; }
ARCH=$(uname -m)
NAME=pg_synod-$VERSION-pg$MAJOR-linux-$ARCH
TARGET_DIR=${CARGO_TARGET_DIR:-$ROOT/target}

WORK=$(mktemp -d "${TMPDIR:-/tmp}/synod-package.XXXXXX")
trap 'rm -rf "$WORK"' EXIT

cd "$ROOT"
cargo build --release --locked -p synod
(cd crates/pg_synod && cargo pgrx package --pg-config "$PG_CONFIG" --out-dir "$WORK/pgrx" \
    --cargo=--locked)

# cargo pgrx package lays the files out under the paths pg_config gives.
PKGLIBDIR=$WORK/pgrx$("$PG_CONFIG" --pkglibdir)
EXTDIR=$WORK/pgrx$("$PG_CONFIG" --sharedir)/extension

DIR=$WORK/$NAME
mkdir -p "$DIR/bin" "$DIR/lib" "$DIR/extension"
install -m 755 "$TARGET_DIR/release/synod" "$DIR/bin/synod"
install -m 755 "$PKGLIBDIR/pg_synod.so" "$DIR/lib/pg_synod.so"
install -m 644 "$EXTDIR"/pg_synod.control "$EXTDIR"/pg_synod--*.sql "$DIR/extension/"
sed -e "s/@VERSION@/$VERSION/g" -e "s/@PG_MAJOR@/$MAJOR/g" packaging/install.sh >"$DIR/install.sh"
chmod 755 "$DIR/install.sh"
sed -e "s/@VERSION@/$VERSION/g" -e "s/@PG_MAJOR@/$MAJOR/g" -e "s/@ARCH@/$ARCH/g" \
    packaging/README.md >"$DIR/README.md"
cp LICENSE-MIT LICENSE-APACHE "$DIR/"

# The same sources give the same archive: fixed order, owner and times.
EPOCH=${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct 2>/dev/null || date +%s)}
tar -C "$WORK" --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$EPOCH" \
    -cf - "$NAME" | gzip -9n >"$OUT/$NAME.tar.gz"
(cd "$OUT" && sha256sum "$NAME.tar.gz" >"$NAME.tar.gz.sha256")
echo "package: $OUT/$NAME.tar.gz"
tar -tzvf "$OUT/$NAME.tar.gz"
