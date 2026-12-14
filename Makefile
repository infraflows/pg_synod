.PHONY: proto proto-lint fmt lint test pgtest schema-freeze extension-check pg-check matrix e2e fault check

# PostgreSQL major version used by the pg_synod targets; must be initialized with
# `cargo pgrx init`. Supported: pg15 pg16 pg17 pg18.
PG ?= pg18

# Every supported PostgreSQL major version, for `make matrix`.
PGS ?= pg15 pg16 pg17 pg18

# Regenerate crates/protocol from proto/ (buf remote plugins, needs network).
proto:
	cd proto && buf generate

proto-lint:
	buf lint
	buf format -d --exit-code proto

fmt:
	cargo fmt --all

lint:
	cargo clippy --workspace --all-targets --exclude pg_synod -- -D warnings
	cargo clippy -p pg_synod --all-targets --no-default-features --features $(PG),pg_test -- -D warnings

# Plain Rust tests; pg_synod's tests need a running server, see `pgtest`.
test:
	cargo test --workspace --exclude pg_synod

# pg_synod tests inside a temporary PostgreSQL started by pgrx.
pgtest:
	cd crates/pg_synod && cargo pgrx test $(PG)

# Release version of every crate, and of the extension's SQL.
VERSION := $(shell sed -n 's/^version = "\(.*\)"$$/\1/p' Cargo.toml | head -1)
PG_CONFIG = $(shell cargo pgrx info pg-config $(PG))

# Freezes the extension SQL of the current version (see docs/design.md, section 10). Run it
# when raising the version, and after each SQL change while that version is unreleased.
schema-freeze:
	cd crates/pg_synod && cargo pgrx schema $(PG) -o sql/frozen/pg_synod--$(VERSION).sql

# The SQL of the current version matches its frozen copy, and every older version updates
# to it exactly like a fresh install.
extension-check:
	scripts/extension-check.sh $(PG_CONFIG)

# The pg_synod checks on $(PG): lint, tests inside PostgreSQL and the extension SQL check.
pg-check:
	cargo clippy -p pg_synod --all-targets --no-default-features --features $(PG),pg_test -- -D warnings
	cd crates/pg_synod && cargo pgrx test $(PG)
	scripts/extension-check.sh $(PG_CONFIG)

# pg-check on every supported version; each must be initialized with `cargo pgrx init`.
matrix:
	@for pg in $(PGS); do echo "== $$pg"; $(MAKE) --no-print-directory pg-check PG=$$pg || exit 1; done

# End-to-end tests against real clusters on $(PG): all of them, or E2E="failover relaxed".
E2E ?=
e2e:
	cargo build -p synodctl
	cd crates/pg_synod && cargo pgrx install --pg-config $(PG_CONFIG)
	PG_CONFIG=$(PG_CONFIG) tests/e2e/run.sh $(E2E)

# Fault injection tests on $(PG) (Linux, as root): all of them, or FAULT="partition-primary".
# PostgreSQL with pg_synod, and synodctl, are copied to FAULT_ROOT, which the user the
# servers run as (FAULT_USER, default nobody) can read.
FAULT ?=
FAULT_ROOT ?= /opt/synod-fault
fault:
	cargo build -p synodctl
	mkdir -p $(FAULT_ROOT)/pg $(FAULT_ROOT)/bin
	rsync -a --delete "$$(dirname "$$(dirname "$(PG_CONFIG)")")/" $(FAULT_ROOT)/pg/
	cd crates/pg_synod && cargo pgrx install --pg-config $(FAULT_ROOT)/pg/bin/pg_config
	install -m 755 target/debug/synodctl $(FAULT_ROOT)/bin/synodctl
	FAULT_ROOT=$(FAULT_ROOT) tests/fault/run.sh $(FAULT)

# Full local gate.
check: proto-lint lint test pgtest extension-check
