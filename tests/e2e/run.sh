#!/usr/bin/env bash
# Runs the end-to-end tests one after another (they share ports): all of them, or the ones
# named. PG_CONFIG names the PostgreSQL to test; see lib.sh for the other settings.
#
# Usage: PG_CONFIG=... tests/e2e/run.sh [failover relaxed ...]
set -u
DIR=$(cd "$(dirname "$0")" && pwd)
if [ $# -eq 0 ]; then
    set -- $(cd "$DIR" && ls ./*.sh | sed 's|^\./||; s|\.sh$||' | grep -v -e '^lib$' -e '^run$')
fi
FAILED=""
for name in "$@"; do
    [ -f "$DIR/$name.sh" ] || { echo "no such test: $name" >&2; exit 2; }
    echo "=== $name"
    started=$(date +%s)
    if bash "$DIR/$name.sh"; then
        echo "=== $name passed in $(($(date +%s) - started)) s"
    else
        echo "=== $name FAILED after $(($(date +%s) - started)) s"
        FAILED="$FAILED $name"
    fi
done
if [ -n "$FAILED" ]; then
    echo "failed:$FAILED"
    exit 1
fi
echo "all passed: $*"
