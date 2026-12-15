# Working in this repository

Tessera is a safe-Rust, RAM-first compressed LSM key–value library. This page
maps the repository and states the rules that apply to every change.

## Where things live

- `src/lib.rs`: crate root and public re-exports.
- `src/engine.rs`, `src/engine/`: engine core, public handles (`handle.rs`),
  batches (`batch.rs`, `batch/`: `each.rs`, `wide.rs`), per-partition write
  queue (`write_queue.rs`), run directory (`directory.rs`), levels
  (`levels.rs`), compaction (`compaction.rs`, `pieces.rs`, `pieces/`), flusher
  (`flusher.rs`, `flush_job.rs`), bulk ingestion (`ingest.rs`), record cache
  (`records.rs`), reads (`read.rs`, `multi.rs`), admission (`resources.rs`),
  checkpoints (`checkpoint.rs`, `checkpoint/`), options (`options.rs`), errors
  (`error.rs`).
- `src/memtable.rs`, `src/memtable/`: copy-on-write B+ tree and chunk arena.
- `src/run/`: sorted runs, adaptive Zstandard blocks, dictionaries, filters.
- `src/block/`: prefix-compressed block encoder and reader.
- `src/chunk.rs`: pooled 1 MiB chunk allocator and counters.
- `tests/`: integration suites (`api`, `batch`, `checkpoint`, `compaction`,
  `engine`, `keyspaces`, `memory`, `process`, `snapshot`, plus `diagnostics`-gated
  `lookup_allocations`, `retention`, `ledger` and `workspace`). Most engine
  unit suites live in `src/engine/*_tests.rs`.
- `examples/`: runnable public API examples (`basic`, `keyspaces`,
  `hot_reads`, `materialized_view`, `stream_state`).
- `tools/`: `counters.rs` (`diagnostics` counters), `tools/bench/` (macOS
  RocksDB and A/B harness), `tools/entropy/`.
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
  add crate dependencies beyond `crc32fast` and `zstd-sys` (`zstd-safe`).
- **Build every feature set.** Check both `cargo check --lib` and
  `cargo check --lib --features diagnostics` (plus `cargo fmt --check`) before
  committing.
- **No machine details or absolute bench numbers** in tracked files. Describe
  performance changes as relative directions.
- **Regression checks.** Use `tools/bench/ab.py` and the `counters` example;
  see [docs/development.md](docs/development.md#checking-for-regressions).
- **Keep docs in sync.** Update [docs/options.md](docs/options.md),
  [docs/guide.md](docs/guide.md) or [ARCHITECTURE.md](ARCHITECTURE.md) when
  behaviour or options change; state each fact once and link to it.

## Commits

Use Conventional Commits: `type(scope): lower-case imperative summary`, at
most 72 characters, with no attribution trailers (`Co-Authored-By`,
`Signed-off-by`, etc.). See [docs/development.md](docs/development.md#commits)
for allowed types, scopes and changelog rules.
