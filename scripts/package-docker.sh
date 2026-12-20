#!/usr/bin/env bash
# Builds the release tarball for one PostgreSQL major version inside the build container
# (packaging/build.Dockerfile, EL8 with glibc 2.28) for the architecture of this host.
#
# Usage: scripts/package-docker.sh <pg major> [<out dir>]    (default dist)
# BASE overrides the base image of the build container (default almalinux:8).
set -euo pipefail

MAJOR=${1:?usage: $0 <pg major> [<out dir>]}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT=${2:-dist}
RUST_VERSION=$(sed -n 's/^channel = "\(.*\)"$/\1/p' "$ROOT/rust-toolchain.toml")
PGRX_VERSION=$(sed -n 's/^pgrx = "=\(.*\)"$/\1/p' "$ROOT/Cargo.toml")
IMAGE=pg_synod-build:pg$MAJOR

docker build -t "$IMAGE" -f "$ROOT/packaging/build.Dockerfile" \
    ${BASE:+--build-arg BASE="$BASE"} \
    --build-arg PG_MAJOR="$MAJOR" \
    --build-arg RUST_VERSION="$RUST_VERSION" \
    --build-arg PGRX_VERSION="$PGRX_VERSION" \
    "$ROOT/packaging"

# A target directory of its own: other PostgreSQL versions and the host's builds keep theirs.
# Downloaded crates stay in a volume between runs. The files written in the container are
# handed back to the caller.
docker run --rm -v "$ROOT:/src" -w /src -v pg_synod-build-cargo:/usr/local/cargo/registry \
    -e CARGO_TARGET_DIR="/src/target/package-pg$MAJOR" \
    -e SOURCE_DATE_EPOCH="$(git -C "$ROOT" log -1 --format=%ct)" \
    "$IMAGE" bash -c "scripts/package.sh /usr/pgsql-$MAJOR/bin/pg_config '$OUT'; rc=\$?; \
        chown -R $(id -u):$(id -g) '$OUT' target/package-pg$MAJOR; exit \$rc"
