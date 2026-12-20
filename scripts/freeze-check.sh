#!/usr/bin/env bash
# Checks that what a release froze is still exactly as released.
#
# For every release tag v<version>, the files the tag holds under the frozen paths must be
# byte-identical here (in the working tree): the extension SQL of each released version, the
# upgrade scripts between released versions, and the data fixtures of each released feature
# level. New files may be added; none of the released ones may change or disappear. A change
# there belongs in a new version: a new frozen SQL file and upgrade script, or a new fixture
# directory for a new feature level (see docs/design.md, section 10).
#
# Needs the release tags: in CI, check out with fetch-depth 0.
#
# Usage: scripts/freeze-check.sh
set -euo pipefail

cd "$(dirname "$0")/.."

FROZEN=(crates/pg_synod/sql crates/cluster/tests/fixtures)

if [ "$(git rev-parse --is-shallow-repository)" = true ]; then
    echo "freeze-check: shallow clone, the release tags may be missing; fetch the full history" >&2
    exit 1
fi

tags=$(git tag --list 'v[0-9]*' | sort -V)
if [ -z "$tags" ]; then
    echo "freeze-check: no releases yet"
    exit 0
fi

failed=0
for tag in $tags; do
    # Deleted, modified, renamed away or changed type since the tag.
    changed=$(git diff --name-only --no-renames --diff-filter=DMT "$tag" -- "${FROZEN[@]}")
    if [ -n "$changed" ]; then
        echo "freeze-check: released in $tag, changed since:" >&2
        sed 's/^/    /' <<<"$changed" >&2
        failed=1
    else
        echo "freeze-check: $tag ok"
    fi
done

if [ "$failed" -ne 0 ]; then
    echo "freeze-check: released files are frozen; put the change in a new version" >&2
    exit 1
fi
