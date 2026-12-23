# Working in this repository

Tessera is a safe-Rust, RAM-first compressed LSM key–value library. This page
maps the repository and states the rules that apply to every change.

## Where things live

- `src/lib.rs` exports the library. `src/engine.rs` owns the shared engine
  state. In `src/engine/`, start at `handle.rs`, `keyspaces.rs`, `options.rs`
  and `error.rs` for the public contract.
- Writes enter `write_queue.rs`, `batch.rs`, `batch/{wide,each}.rs` or
  `ingest.rs`. See `commits.rs` for visibility and `cohorts.rs` for rotation.
- `planner.rs` schedules jobs. `waves.rs` and `waves/` run the pool and
  flush frozen tables. `worker.rs` defines pool status and failures.
  `catalog.rs` and `catalog/` cover file selection, interval cuts, builds,
  publication and reads.
- `read.rs`, `pins.rs`, `tables.rs`, `multi.rs` and `records.rs` cover readers,
  pinned sources, table scans, multi-get and the record cache.
  `checkpoint.rs` and `checkpoint/` write and recover a generation.
- `src/memtable.rs` and `src/memtable/` implement the tree and arena.
  `src/run/` holds packed runs, the block cache, filters, dictionaries
  and waiting keys with shared value pages. `src/block/` codes block records.
- `src/chunk.rs` pools chunks. `src/ledger.rs` tracks charges.
  `src/engine/resources.rs` controls admission and `src/engine/diagnostics.rs`
  exposes internal counters to tools and tests.
- `src/engine.rs` includes the suites in `tests/` that use private hooks
  from `src/engine/hooks.rs`. Start with `tests/model.rs` for the whole store.
  The standalone targets are `process` and four that require `diagnostics`
  (`lookup_allocations`, `retention`, `ledger`, `workspace`). Other unit tests
  live with the modules they exercise.
- `examples/`: runnable public API examples (`basic`, `keyspaces`,
  `hot_reads`, `materialized_view`, `stream_state`).
- [`tools/`](tools/README.md) contains counters and memory probes.
  [`tools/bench/`](tools/bench/README.md) contains the comparison and replay
  drivers.
- `scripts/`: `validate.sh` (Linux container runner), `repeat.py`,
  `release.py`, `coverage.py`.
- `docs/`: [guide](docs/guide.md), [options](docs/options.md),
  [performance](docs/performance.md), [releases](docs/releases.md),
  [development](docs/development.md); plus [ARCHITECTURE.md](ARCHITECTURE.md).

## Non-negotiable rules

- **Container-only tests.** Run tests, Clippy, doc tests, examples and fault
  injection through `scripts/validate.sh`, never directly on a macOS host.
  See [docs/development.md](docs/development.md#container-validation) for
  commands, limits and how to test a separate source checkout.
- **Safe Rust, no new dependencies.** Keep `#![forbid(unsafe_code)]`. Do not
  add crate dependencies beyond `crc32fast` and `zstd-safe` (bundled `zstd-sys`).
- **Check the library with and without diagnostics.** Check both `cargo check --lib` and
  `cargo check --lib --features diagnostics` (plus `cargo fmt --check`) before
  committing.
- **No machine details or absolute bench numbers** in tracked files. Describe
  performance changes as relative directions.
- **Regression checks.** Use `tools/bench/ab.py` and the `counters` example
  as described in [docs/development.md](docs/development.md#checking-for-regressions).
- **Keep docs in sync.** Update [docs/options.md](docs/options.md),
  [docs/guide.md](docs/guide.md) or [ARCHITECTURE.md](ARCHITECTURE.md) when
  behaviour or options change. State each fact once and link to it.
  [Guide and README examples run in validation](docs/development.md#recipes).

## Commits

Use the Conventional Commits form `type(scope): lower-case imperative summary`, at
most 72 characters, with no attribution trailers (`Co-Authored-By`,
`Signed-off-by`, etc.). See [docs/development.md](docs/development.md#commits)
for allowed types, scopes and changelog rules.
