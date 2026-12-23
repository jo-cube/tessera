# Tessera

[![ci](https://github.com/jo-cube/tessera/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jo-cube/tessera/actions/workflows/ci.yml)

Tessera stores sorted byte keys and values in RAM. It suits materialized
views and stream processors that can replay their input. **Only a checkpoint
saves state to disk.** Closing the engine takes no checkpoint. There is no
write-ahead log.

- Update rows, indexes and input offsets together with one `Engine::write`.
- Share a `Snapshot` across threads and use one `Reader` per thread to scan
  and look up values from the same point in time.
- Keep sorted runs compressed with Zstandard. Checkpoints reuse unchanged
  files and can include application metadata.

The engine is a log-structured merge tree written in safe Rust
(`#![forbid(unsafe_code)]`). Its direct dependencies are `crc32fast` and
`zstd-safe` with bundled Zstandard.

## Install

```toml
[dependencies]
tessera = { git = "https://github.com/jo-cube/tessera.git", tag = "v0.8.0" }
```

Requires Rust 1.89+ and a C compiler for bundled Zstandard. See the
[MIT license](LICENSE) and [supported platforms](docs/releases.md#supported-platforms).
**Upgrading to 0.8.0 from 0.7.0 or earlier requires a fresh directory.**
Follow the [migration procedure](docs/releases.md#moving-to-a-new-format)
before switching versions.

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

## Planning a deployment

Allow RAM for writes, readers and background builds alongside the compressed
data. Use the [sizing procedure](docs/performance.md) to estimate peak use.
For recovery, keep a replayable input or a separate backup. See
[checkpoint outcomes](docs/guide.md#durability-checkpoints-and-recovery)
and [platform and storage limits](docs/releases.md#limitations).

## Where to go next

- **Building an application** — start with recipes and behaviour rules in
  [docs/guide.md](docs/guide.md), configure the engine with
  [docs/options.md](docs/options.md), and generate API docs with
  `cargo doc --open`.
- **Tuning and sizing** — [docs/performance.md](docs/performance.md) explains
  where memory and CPU go, option trade-offs and
  workload measurement.
- **Deploying and upgrading** — [docs/releases.md](docs/releases.md) covers
  semver policy, checkpoint format compatibility, supported platforms and
  limitations.
- **Contributing or modifying Tessera** — read [AGENTS.md](AGENTS.md) for the
  repository map and rules, [docs/development.md](docs/development.md) for
  container validation, regression checks and commits, and
  [ARCHITECTURE.md](ARCHITECTURE.md) for internals and design decisions.
