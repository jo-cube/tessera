//! Tessera is a safe-Rust, RAM-first compressed LSM key–value engine with
//! named keyspaces, atomic batches, lock-free snapshots and explicit
//! checkpoints.
//!
//! Data stays in memory as Zstandard-compressed sorted runs and is written to
//! disk only on [`Engine::checkpoint`] or [`Engine::checkpoint_with`]. There is
//! no write-ahead log: writes since the latest checkpoint are lost when the
//! engine closes or the process exits.
//!
//! For task recipes, option trade-offs and internals see `README.md`,
//! `docs/guide.md`, `docs/options.md`, `docs/performance.md` and
//! `ARCHITECTURE.md` in the repository.
//!
//! ```
//! use tessera::{Engine, Options, WriteBatch};
//!
//! # let dir = std::env::temp_dir().join(format!("tessera-doc-{}", std::process::id()));
//! # let _ = std::fs::remove_dir_all(&dir);
//! let engine = Engine::open(&dir, Options::default())?; // recovers or starts empty
//! let users = engine.keyspace("users")?;
//! users.put(b"user/1", b"ada")?;
//! assert_eq!(users.get(b"user/1")?.as_deref(), Some(&b"ada"[..]));
//!
//! let mut batch = WriteBatch::new(); // atomic across keyspaces
//! batch.put(&users, b"user/2", b"grace");
//! batch.delete(&users, b"user/1");
//! engine.write(&batch)?;
//!
//! let snapshot = engine.snapshot(); // consistent, lock-free
//! let mut reader = snapshot.reader(); // pooled buffers; one per thread
//! let mut scan = reader.prefix(&users, b"user/");
//! while let Some((key, value)) = scan.next()? {
//!     assert_eq!((key, value), (&b"user/2"[..], &b"grace"[..]));
//! }
//! drop(scan);
//! let values = reader.multi_get(&users, &[&b"user/1"[..], b"user/2"])?;
//! assert_eq!(values[..], [None, Some(&b"grace"[..])]);
//! drop(values);
//! drop(reader);
//!
//! engine.checkpoint_with(b"offset=42")?;
//! engine.close()?;
//! let engine = Engine::open(&dir, Options::default())?;
//! assert_eq!(engine.metadata().as_deref(), Some(&b"offset=42"[..]));
//! # engine.close()?;
//! # std::fs::remove_dir_all(&dir).unwrap();
//! # Ok::<(), tessera::Error>(())
//! ```
//!
//! # Engines, keyspaces and reads
//!
//! [`Engine::open`] recovers a directory and holds `LOCK` until close;
//! [`Engine::in_memory`] has no directory. `Engine`, [`Keyspace`] and
//! [`Snapshot`] are cheap `Clone + Send + Sync` handles; dropping the last
//! `Engine` and `Keyspace` handle (or calling [`Engine::close`]) stops workers
//! and releases `LOCK` without writing. Writes spread across memtable
//! partitions by [`Options::partition_key`]; if the application scans or
//! batches by an entity prefix, set it to split there.
//! Keep one [`Reader`] per thread: [`Reader::get`], [`Reader::multi_get`] and
//! [`Scan`] return values borrowing the reader's pooled buffers.
//!
//! # Caches
//!
//! Two opt-in caches serve point reads that miss the memtables. The record
//! cache ([`Options::record_cache_size`]) keeps the results of exact keys,
//! tagged with the keyspace's run-directory generation, which every
//! publication that changes the runs replaces, so stale entries are never
//! served; snapshots skip it. The block cache
//! ([`Options::block_cache_size`]) shares decompressed blocks between reader
//! threads and snapshots, for threads reading keys stored near each other.
//! Both are off by default; see `docs/guide.md` for which fits a workload,
//! sizing and charges.
//!
//! # Snapshots
//!
//! [`Engine::snapshot`] captures every keyspace at one moment without holding a
//! lock and stays readable after [`Engine::close`]. It keeps alive the
//! memtables and runs it sees ([`Stats::snapshot_bytes`]), so drop it once
//! read.
//!
//! # Memory
//!
//! [`Options::memory_limit`] is the most memory the engine charges (at least
//! 2 MiB; `None` is unlimited), apart from small stated steps; it is not a cap
//! on process RSS. Part of it is kept for background build workspace and a
//! delete reserve. Writers stop below the rest: they evict cache
//! entries, flush and ask compaction to reclaim, failing with
//! [`ErrorKind::MemoryLimit`] only when nothing can be reclaimed. Reads,
//! snapshots, checkpoints and maintenance never wait on the limit. See
//! `docs/guide.md` and `docs/options.md`.
//!
//! # Checkpoints
//!
//! [`Engine::checkpoint`] and [`Engine::checkpoint_with`] persist every
//! keyspace incrementally while writes continue, flushing nothing: they reuse
//! unchanged run files, write the memtable records changed since the previous
//! checkpoint and commit atomically by renaming `CURRENT`. Recovery validates every
//! checksum, frame, dictionary, record, filter and cross-run copy before
//! returning. Durability assumes a local POSIX filesystem with working `fsync`.
//!
//! # Panics
//!
//! A panic while an internal state lock is held poisons that lock, causing
//! later operations on it to panic. A panicking background worker stops; the
//! engine falls back to synchronous work where needed and [`Engine::close`]
//! returns [`ErrorKind::Background`].

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(unnameable_types)]

mod block;
mod chunk;
#[cfg(test)]
extern crate self as tessera;

mod engine;
mod ledger;
mod memtable;
mod run;

pub use engine::{
    Compression, Engine, Error, ErrorKind, KeyRange, Keyspace, KeyspaceStats, MAX_KEY_LEN,
    MAX_KEYSPACE_NAME_LEN, MAX_METADATA_LEN, MAX_VALUE_LEN, MultiGet, Options, PartitionKey,
    Reader, Result, Scan, Snapshot, Stats, WriteBatch,
};

#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub use engine::diagnostics;

#[cfg(test)]
mod limits_tests;

#[cfg(test)]
mod test_support;

/// The README's Rust examples, compiled and run as documentation tests so
/// that they keep matching the API.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;
