# Tessera

[![ci](https://github.com/jo-cube/tessera/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jo-cube/tessera/actions/workflows/ci.yml)

Tessera is an in-memory state store for materialized views and stream
processing. It keeps sorted key–value data compressed in RAM, supports fast
point reads and bulk loading, and persists state through explicit checkpoints.
The engine is a log-structured merge tree written in safe Rust
(`#![forbid(unsafe_code)]`) with two dependencies (`crc32fast` and bundled
Zstandard).

- **Compressed storage.** Overlapping writes can merge by key first. Workers
  gather the surviving values into sorted runs. Runs in a keyspace can
  share a trained Zstandard dictionary.
- **Atomic updates.** One `WriteBatch` can change several named keyspaces
  together. Use `Engine::write_each` only for independent operations that
  may become visible separately.
- **Borrowed reads.** A `Reader` reuses its buffers. A `Snapshot` lets
  several reads share one view across keyspaces while writes continue.
- **Incremental checkpoints.** One call saves all keyspaces and optional
  metadata, reusing unchanged files. There is no write-ahead log. Replay
  changes since the last checkpoint after a restart.

## Install

```toml
[dependencies]
tessera = { git = "https://github.com/jo-cube/tessera.git", tag = "v0.7.0" }
```

Requires Rust 1.89+ and a C compiler for bundled Zstandard. See the
[MIT license](LICENSE) and [supported platforms](docs/releases.md#supported-platforms).
Before upgrading an existing store, check the
[checkpoint migration procedure](docs/releases.md#moving-to-a-new-format).

## Quick start

```rust
use tessera::{Engine, Options, WriteBatch};

fn main() -> tessera::Result<()> {
    let engine = Engine::in_memory(Options::default())?;
    let users = engine.keyspace("users")?;
    let emails = engine.keyspace("emails")?;
    users.put(b"user/1", b"ada")?;
    assert_eq!(users.get(b"user/1")?.as_deref(), Some(&b"ada"[..]));

    let mut batch = WriteBatch::new();
    batch.put(&users, b"user/2", b"grace");
    batch.put(&emails, b"grace@example.com", b"user/2");
    engine.write(&batch)?;

    let mut reader = engine.reader();
    let mut scan = reader.prefix(&users, b"user/");
    while let Some((key, value)) = scan.next()? {
        println!("{} = {}", String::from_utf8_lossy(key), String::from_utf8_lossy(value));
    }
    Ok(())
}
```

For persistence, use `Engine::open` with a directory and take checkpoints.
[Basic](examples/basic.rs) shows how to close and reopen a store.
[Stream state](examples/stream_state.rs) saves offsets alongside the data.
See also [materialized views](examples/materialized_view.rs),
[keyspaces](examples/keyspaces.rs) and [hot reads](examples/hot_reads.rs).
[Run the examples in the validation container](docs/development.md#container-validation).

## When to use it, and when not

**Use Tessera** when the compressed dataset fits in RAM and you can replay
changes since the last checkpoint. A stream processor can checkpoint its
input offsets together with its state.

**Look elsewhere** for per-write durability, datasets larger than RAM,
replication, read/write transactions, write-CPU-minimized random updates over
incompressible data, or Windows.

## Where to go next

- **Building an application:** start with recipes and behaviour rules in
  [docs/guide.md](docs/guide.md), configure the engine with
  [docs/options.md](docs/options.md), and generate API docs with
  `cargo doc --open`.
- **Tuning and sizing:** [docs/performance.md](docs/performance.md) explains
  where memory and CPU go, option trade-offs, Linux allocator tuning and
  workload measurement.
- **Deploying and upgrading:** [docs/releases.md](docs/releases.md) covers
  semver policy, checkpoint format compatibility, supported platforms and
  limitations.
- **Contributing or modifying Tessera:** read [AGENTS.md](AGENTS.md) for the
  repository map and rules, [docs/development.md](docs/development.md) for
  container validation, regression checks and commits, and
  [ARCHITECTURE.md](ARCHITECTURE.md) for internals and design decisions.
