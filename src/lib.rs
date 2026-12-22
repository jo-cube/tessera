//! Tessera is an in-memory state store for materialized views and stream
//! processing, written in safe Rust. It supports atomic batches across named
//! keyspaces, consistent snapshots and explicit checkpoints.
//!
//! By default, sorted runs use Zstandard compression. Data is persisted to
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
//! let dir = std::env::temp_dir().join(format!("tessera-doc-{}", std::process::id()));
//! # std::fs::create_dir(&dir).unwrap();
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
//! {
//!     let snapshot = engine.snapshot();
//!     let mut reader = snapshot.reader();
//!     {
//!         let mut scan = reader.prefix(&users, b"user/");
//!         assert_eq!(scan.next()?, Some((&b"user/2"[..], &b"grace"[..])));
//!         assert_eq!(scan.next()?, None);
//!     }
//!     let values = reader.multi_get(&users, &[&b"user/1"[..], b"user/2"])?;
//!     assert_eq!(values[..], [None, Some(&b"grace"[..])]);
//! }
//! drop(users);
//!
//! engine.checkpoint_with(b"offset=42")?;
//! engine.close()?;
//! let engine = Engine::open(&dir, Options::default())?;
//! assert_eq!(engine.metadata().as_deref(), Some(&b"offset=42"[..]));
//! let users = engine.existing_keyspace("users")?.expect("checkpointed users");
//! assert_eq!(users.get(b"user/2")?.as_deref(), Some(&b"grace"[..]));
//! # drop(users);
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
//! partitions by [`Options::partition_key`]. [`Engine::keyspace_with`] sets
//! a keyspace's [`KeyspaceOptions`], such as a [`PrefixFilter`] that lets
//! prefix scans skip runs that lack the prefix; checkpoints save them.
//! Keep one [`Reader`] per thread: [`Reader::get`], [`Reader::multi_get`] and
//! [`Scan`] return values borrowing the reader's pooled buffers.
//!
//! # Caches
//!
//! Two opt-in caches serve point reads that miss the memtables. The record
//! cache ([`Options::record_cache_size`]) keeps the results of exact keys,
//! tagged with the keyspace's publication generation. Rewriting files keeps
//! that generation. Snapshots skip this cache. The block cache
//! ([`Options::block_cache_size`]) shares decompressed blocks between reader
//! threads and snapshots, for threads reading keys stored near each other.
//! Both are off by default; see `docs/guide.md` for which fits a workload,
//! sizing and charges.
//!
//! # Snapshots
//!
//! [`Engine::snapshot`] pins the published files and any tables needed to
//! read all keyspaces at one moment. It holds no locks and remains
//! readable after [`Engine::close`]. It keeps alive the
//! memtables and runs it sees ([`Stats::snapshot_bytes`]), so drop it once
//! read.
//!
//! # Memory
//!
//! [`Options::memory_limit`] sets a writer admission budget across keyspaces
//! (at least 2 MiB, unlimited by default). Charged memory can exceed it,
//! and it does not cap process RSS. Writers can evict cache entries and
//! wait for reclamation. If relief cannot make room, the write fails with
//! [`ErrorKind::MemoryLimit`]. See `docs/guide.md` for accounting and limits.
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
//! A panic while holding an internal state lock can poison it. Later calls
//! that need the poisoned lock may panic. A worker can retry a failed build
//! when the next writer arrives. A panic in scheduling stops background work.
//! Reads continue, writes fail with [`ErrorKind::Background`] and checkpoints
//! fail with [`ErrorKind::Io`]. The first [`Engine::close`] reports worker
//! panics even if a retry succeeded.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![warn(unnameable_types)]

// Keep work counters out of normal operations, including debug builds.
const COUNT_WORK: bool = cfg!(any(test, feature = "diagnostics"));

mod block;
mod chunk;
#[cfg(test)]
extern crate self as tessera;

mod engine;
mod ledger;
mod memtable;
mod persist;
mod run;
mod seqlock;

pub use engine::{
    Compression, Engine, Error, ErrorKind, KeyRange, Keyspace, KeyspaceOptions, KeyspaceStats,
    MAX_KEY_LEN, MAX_KEYSPACE_NAME_LEN, MAX_METADATA_LEN, MAX_VALUE_LEN, MultiGet, Options,
    PartitionKey, PrefixFilter, Reader, Result, Scan, Snapshot, Stats, WriteBatch,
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
