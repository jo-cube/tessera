//! Tessera is an in-memory state store for materialized views and stream
//! processing, written in safe Rust. It supports atomic batches across named
//! keyspaces, consistent snapshots and explicit checkpoints.
//!
//! Only [checkpoints](#checkpoints) save state to disk. There is no
//! write-ahead log. Keep enough input to replay changes since the saved
//! state, including writes that raced the checkpoint.
//!
//! See the [guide](https://github.com/jo-cube/tessera/blob/main/docs/guide.md)
//! and [options reference](https://github.com/jo-cube/tessera/blob/main/docs/options.md).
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
//! [`Engine::open`] holds a directory lock. [`Engine::in_memory`] has no
//! directory. Use [`Engine::keyspace`] to open or create a keyspace and
//! [`Engine::existing_keyspace`] when a missing name matters.
//!
//! [`Engine::write`] makes a whole batch visible together. For independent
//! updates [`Engine::write_each`] can succeed in part. On error inspect
//! [`Error::unapplied_indices`] before retrying.
//!
//! Keep one [`Reader`] per thread. [`Reader::get`] and [`Reader::multi_get`]
//! borrow the reader. A [`Scan`] lends one record at a time. For an owned
//! value use [`Keyspace::get`].
//!
//! # Caches
//!
//! After a memtable miss, [`Options::record_cache_size`] enables reuse
//! of exact answers, including misses, for latest gets and multi-gets.
//! [`Options::block_cache_size`] shares decoded packed blocks across
//! single-key gets, including through snapshots. Both default to zero.
//! Scans bypass both.
//!
//! # Snapshots
//!
//! Share an [`Engine::snapshot`] across readers for one view of all
//! keyspaces, even after [`Engine::close`]. Keep the original keyspace
//! handles for lookups. Drop the snapshot when finished so retired tables
//! and files can be released. See [`Stats::snapshot_bytes`].
//!
//! # Memory
//!
//! [`Options::memory_limit`] controls writer admission and recovery across
//! keyspaces. The engine can exceed this budget. Measure process memory
//! separately from [`Stats::memory_used`]. A write can wait for background
//! work or fail with [`ErrorKind::MemoryLimit`] even when stored files fit.
//!
//! # Checkpoints
//!
//! [`Engine::checkpoint`] and [`Engine::checkpoint_with`] save one view of
//! all keyspaces without forcing a flush. The engine reuses unchanged files,
//! replaces `CURRENT` by atomic rename and syncs the directory. On error
//! check [`Error::checkpoint_committed`]. Use a local POSIX filesystem
//! with working advisory locks and file and directory sync.
//!
//! Closing takes no checkpoint. On reopen, a missing `CURRENT` starts an
//! empty store. An unsupported checkpoint returns [`ErrorKind::Corruption`].
//! See [migration](https://github.com/jo-cube/tessera/blob/main/docs/releases.md#moving-to-a-new-format)
//! before upgrading a 0.7.0 store.
//!
//! # Panics
//!
//! A panic while holding an internal state lock can poison it. Later calls
//! that need the poisoned lock may panic. A worker can retry a failed build
//! when the next writer arrives. A panic in scheduling stops background work.
//! Reads continue. Writes and checkpoints fail with [`ErrorKind::Background`].
//! The first [`Engine::close`] reports worker panics even if a retry
//! succeeded.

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
