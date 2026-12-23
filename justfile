# CI and scripts/validate.sh share these recipes.

# The minimum supported Rust version, from `rust-version` in Cargo.toml.
msrv := `sed -n 's/^rust-version = "\(.*\)"$/\1.0/p' Cargo.toml`

default:
    @just --list

# Check formatting; `cargo fmt` fixes it.
fmt:
    cargo fmt --check

clippy:
    cargo clippy --locked --all-targets -- -D warnings
    cargo clippy --locked --lib --example counters --features diagnostics -- -D warnings
    cargo clippy --locked --all-targets --all-features -- -D warnings

test: test-default test-diagnostics

# Test the guide separately because docs/ is outside the source package.
test-guide:
    cargo build --locked --lib
    rustdoc --edition 2024 --test docs/guide.md \
        -L "dependency=${CARGO_TARGET_DIR:-target}/debug/deps" \
        --extern "tessera=${CARGO_TARGET_DIR:-target}/debug/libtessera.rlib"

test-default: test-guide
    cargo test --locked

# Include `diagnostics` in the path of every library test that needs it.
test-diagnostics:
    cargo test --locked --features diagnostics --lib diagnostics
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
    cargo test --locked --lib long_ -- --ignored --test-threads=2

# Print catalog work counts and planner simulations, one at a time.
work-counts:
    cargo test --locked --lib -- --ignored --nocapture --test-threads=1 \
        catalog::tests::counts:: catalog::tests::start:: planner::simulation::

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

# Synthetic benchmarks on macOS and portable replay; see tools/bench/README.md.
bench *args:
    tools/bench/run.sh {{args}}

# Bump the version, prepend the changelog and commit; prints the release steps.
release-prep version *args:
    python3 scripts/release.py release-prep {{version}} {{args}}
