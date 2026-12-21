# Tessera's complete checks. CI splits these across `checks` and `long`; CI and
# `scripts/validate.sh check` call these recipes rather than repeat them.

# The minimum supported Rust version, from `rust-version` in Cargo.toml.
msrv := `sed -n 's/^rust-version = "\(.*\)"$/\1.0/p' Cargo.toml`

default:
    @just --list

# Check formatting; `cargo fmt` fixes it.
fmt:
    cargo fmt --check

clippy:
    cargo clippy --locked --all-targets --all-features -- -D warnings

# Run new tests on both layouts unless they explicitly exercise the
# leveled implementation. The named modules drive its private jobs.
layout_filters := if env("TESSERA_KEYS_FIRST", "0") == "1" {
    "--skip ::leveled_ --skip engine::directory:: --skip engine::pieces:: " +
    "--skip engine::ballast_tests:: --skip engine::compaction_model_tests:: " +
    "--skip engine::flush_ticket_tests:: --skip engine::generation_planner_tests:: " +
    "--skip engine::level_invariants_tests:: --skip engine::staged_tests:: " +
    "--skip engine::sliced_flush_tests:: --skip engine::worker:: --skip engine::pacing::"
} else { "" }

# Default features, then the tests that need `diagnostics`: the library tests
# whose path contains `diagnostics` (each such test must be named so) and
# diagnostics integration tests.
test:
    cargo test --locked -- {{layout_filters}}
    cargo test --locked --features diagnostics --lib diagnostics -- {{layout_filters}}
    cargo test --locked --features diagnostics --test lookup_allocations --test retention --test ledger --test workspace

doc:
    RUSTDOCFLAGS="-D warnings -D missing_docs" cargo doc --locked --no-deps

# Run every example program; each checks its own results.
examples:
    cargo run --locked --example basic
    cargo run --locked --example keyspaces
    cargo run --locked --example hot_reads
    cargo run --locked --example materialized_view
    cargo run --locked --example stream_state

# The ignored long correctness campaigns, on two test threads.
long:
    cargo test --locked --lib long_ -- --ignored --test-threads=2 {{layout_filters}}

# Repeat selected library tests in fresh processes; --load adds CPU ballast.
repeat +args:
    python3 scripts/repeat.py {{args}}

build:
    cargo build --locked --release --lib

# Build and verify the .crate, then check it holds only what a consumer needs.
package:
    cargo package --locked
    python3 scripts/release.py check-package

# Type-check and Clippy every target on the minimum supported Rust version.
msrv:
    cargo +{{msrv}} check --locked --all-targets --all-features
    cargo +{{msrv}} clippy --locked --all-targets --all-features -- -D warnings

scripts-test:
    python3 -m unittest discover -s scripts/tests

all: fmt clippy test doc examples long package scripts-test

# The checks in a resource-limited Linux container; see docs/development.md.
validate *args:
    scripts/validate.sh {{args}}

# The macOS comparison with RocksDB; see tools/bench/README.md.
bench *args:
    tools/bench/run.sh {{args}}

# Bump the version, prepend the changelog and commit; prints the release steps.
release-prep version *args:
    python3 scripts/release.py release-prep {{version}} {{args}}
