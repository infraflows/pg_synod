#!/usr/bin/env bash
# Runs the fault injection tests one after another (they share the namespaces): all of them, or the ones
# named. See lib.sh for the settings.
#
# Usage: tests/fault/run.sh [partition-primary ...]   (as root, after make fault)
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
