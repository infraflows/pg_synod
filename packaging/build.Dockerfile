# Build environment for the release tarballs (scripts/package-docker.sh): EL8 with glibc
# 2.28, so the binaries also run on newer distributions, PGDG's PostgreSQL headers for one
# major version, the Rust toolchain from rust-toolchain.toml and cargo-pgrx.
ARG BASE=almalinux:8
FROM ${BASE}

ARG PG_MAJOR=18
ARG RUST_VERSION=1.96
ARG PGRX_VERSION=0.19.5

RUN dnf -y install "https://download.postgresql.org/pub/repos/yum/reporpms/EL-8-$(uname -m)/pgdg-redhat-repo-latest.noarch.rpm" \
    && dnf -qy module disable postgresql \
    && dnf -y install dnf-plugins-core \
    && dnf config-manager --set-enabled powertools \
    && dnf -y install "postgresql${PG_MAJOR}-devel" gcc gcc-c++ make clang git-core \
        openssl-devel pkgconf-pkg-config \
    && dnf clean all

ENV RUSTUP_HOME=/usr/local/rustup \
    CARGO_HOME=/usr/local/cargo \
    PGRX_HOME=/usr/local/pgrx \
    PATH=/usr/local/cargo/bin:/usr/pgsql-${PG_MAJOR}/bin:$PATH

RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --no-modify-path --profile minimal \
        --default-toolchain "${RUST_VERSION}" --component rustfmt,clippy \
    && cargo install --locked cargo-pgrx --version "${PGRX_VERSION}" \
    && rm -rf "$CARGO_HOME/registry" "$CARGO_HOME/git" \
    && cargo pgrx init "--pg${PG_MAJOR}" "/usr/pgsql-${PG_MAJOR}/bin/pg_config"

WORKDIR /src
