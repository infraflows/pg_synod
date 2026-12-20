# The pg_synod image: the official postgres image with the pg_synod extension and synod
# installed from a release tarball (scripts/package.sh) in dist/, and an entrypoint that
# copies new members from the cluster and runs synod preflight before every start (see
# synod-entrypoint.sh). Build from the repository root:
#
#   docker build -f packaging/docker/Dockerfile --build-arg PG_MAJOR=18 \
#       --build-arg VERSION=0.1.0 -t pg_synod:0.1.0-pg18 .
ARG PG_MAJOR=18
FROM postgres:${PG_MAJOR}

ARG PG_MAJOR
ARG VERSION
ARG TARGETARCH

LABEL org.opencontainers.image.title="pg_synod" \
      org.opencontainers.image.description="PostgreSQL with pg_synod: Raft-backed single-primary high availability" \
      org.opencontainers.image.source="https://github.com/infraflows/pg_synod" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

RUN --mount=type=bind,source=dist,target=/tmp/dist \
    set -eux; \
    case "${TARGETARCH:-amd64}" in \
        amd64) arch=x86_64 ;; \
        arm64) arch=aarch64 ;; \
        *) echo "unsupported architecture ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    mkdir /tmp/pg_synod; \
    tar -xzf "/tmp/dist/pg_synod-${VERSION}-pg${PG_MAJOR}-linux-${arch}.tar.gz" \
        -C /tmp/pg_synod --strip-components=1; \
    /tmp/pg_synod/install.sh --pkglibdir "/usr/lib/postgresql/${PG_MAJOR}/lib" \
        --extension-dir "/usr/share/postgresql/${PG_MAJOR}/extension"; \
    rm -rf /tmp/pg_synod; \
    synod --version; \
    # The data directory of a witness (synod witness --data-dir).
    install -d -o postgres -g postgres -m 700 /var/lib/synod-witness

COPY packaging/docker/synod-entrypoint.sh /usr/local/bin/

# A member's group communication and HTTP endpoints, by convention.
EXPOSE 7432 8008

ENTRYPOINT ["synod-entrypoint.sh"]
CMD ["postgres"]
