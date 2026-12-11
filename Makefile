.PHONY: proto proto-lint fmt lint test pgtest schema-freeze extension-check check

# PostgreSQL major version used by the pg_synod targets; must be initialized with
# `cargo pgrx init`. Supported: pg15 pg16 pg17 pg18.
PG ?= pg18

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

# Full local gate.
check: proto-lint lint test pgtest extension-check
