//! Incremental checkpoints of immutable runs and unflushed memtables, with no
//! re-encoding, recompression or flush.
//!
//! In one section under every partition lock and the shared state lock, a
//! checkpoint pins the runs, the frozen cohorts not yet published and a
//! snapshot of each active table at one sequence ceiling. Later writes,
//! flushes and compactions proceed while checkpoint files
//! are written, outside those locks.
//!
//! Each cohort carries an ID from the run-ID space, taken when its tables
//! start as the active ones. A cohort's records go to table files
//! (`tables/<32-hex-digit file ID>`, format in the `tables` module): a checkpoint lists the
//! previous commit's files for each cohort still unflushed, if all are
//! present at their lengths, and adds one file with the cohort's records
//! whose sequence numbers lie above them, if any; otherwise it writes the
//! cohort in full. A cohort published since is in the runs, so its files are
//! no longer listed. Recovery loads every listed file, in manifest order, into
//! one table per partition and freezes them as one cohort, which the flush
//! worker publishes once it starts; records of keyspaces dropped before the
//! ceiling are left out.
//!
//! Layout: `runs/<32-hex-digit RunId>` holds the exact run chunks, followed
//! by the little-endian Bloom words of the key filter, then of the prefix filter, the
//! prefix filter rule's tag (`u64`, 0 for none),
//! the key filter's length in bytes (`u32`) and a CRC-32 of everything after the run;
//! `dicts/<16-hex-digit DictionaryId>`
//! holds each referenced trained dictionary (format 1) with its CRC-32. The manifest records both
//! lengths and a CRC-32 of the entire file. Filters use the fixed hash defined
//! in `run/filter.rs`; recovery validates runs and filter membership (validating each
//! persisted prefix filter against the rule decoded from its own tag), then
//! restores the saved order. The catalog also names key streams and value backings in
//! `runs/`. Key files include the encoded keys, restart index, filter
//! tags and references to the value pages. Recovery validates each key
//! and its page reference before installing any catalog.
//! `ckpt-<20-digit generation>/MANIFEST` (manifest format 6; see [`Manifest`])
//! records keyspaces, dictionary and filter rules, packed and waiting files,
//! catalog order, unfinished work, tables, sequence ceiling and application metadata.
//!
//! Publication uses the LOCK/CURRENT protocol: sync every new run and table
//! file, their directories, the manifest, its directory and the parent; write
//! and sync CURRENT.tmp, rename over CURRENT (the commit point), then sync the
//! parent. Only after that sync does GC remove files outside the union of the
//! new and previous manifests. Before rename an error leaves the old commit intact;
//! after rename a sync error retains both generations. A rename that reports
//! an error is judged by reading CURRENT back: if it names the new
//! generation, the commit stands and both generations are retained; if it
//! cannot be read, the new generation is kept but reported as not committed,
//! and the next commit reclaims it unless CURRENT names it. Atomic
//! temporary run and table files prevent an interrupted write from becoming a
//! reusable final file. A reused run file of the wrong length is rewritten from memory
//! the same way; damage that keeps the length is found only by recovery.
//!
//! LOCK is an advisory exclusive file lock, released on close or process exit.
//! Recovery reads exactly CURRENT, with no fallback, and leaves checkpoint data
//! unchanged. It may create LOCK when the lock file is absent.
//! Durability assumes local POSIX rename and working file/directory fsync
//! (Linux ext4/XFS); network filesystems and external writers are unsupported.
//! Checksums detect damage rather than repairing it. CURRENT visibility after
//! process death is tested; power-loss durability depends on the filesystem.
//!
//! Run IDs combine a random process namespace and a monotonic counter. The
//! counter is persisted and advanced on recovery; a fresh namespace after a
//! restart also prevents collisions with abandoned or forked recovery branches.
//! File names remain unchanged for recovered runs. A checkpoint retains one
//! structural snapshot, but builds no additional copy of an existing run.
//! Recovered memtables may exceed their budget: they hold what was unflushed
//! at the ceiling, under the partition count of the opening engine.
//! Each validator reads one packed file at a time. A memory limit selects
//! a single validator and disables the waiting page cache during recovery.
//! Application metadata is bounded at 16 MiB.

use crate::chunk::{ChunkPool, free_reserve};

use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use crc32fast::Hasher;

use crate::run::{CorruptRun, Run};
use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};

use super::keyspaces::{KeyspaceState, MAX_KEYSPACES};
use super::{Core, MAX_KEYSPACE_NAME_LEN, MAX_METADATA_LEN, Options, catalog};

mod errors;
mod manifest;
mod recover;
mod tables;
mod write;

pub(super) use errors::{CheckpointError, Damage, OpenError};
use manifest::*;
pub(super) use recover::recover;
use recover::*;
use tables::*;
pub(super) use write::Metadata;
#[cfg(test)]
use write::*;

pub(super) const LOCK: &str = "LOCK";
const CURRENT: &str = "CURRENT";
const CURRENT_TMP: &str = "CURRENT.tmp";
const MANIFEST: &str = "MANIFEST";
const PREFIX: &str = "ckpt-";

const CURRENT_MAGIC: [u8; 8] = *b"TSRCUR\0\x01";
const CURRENT_LEN: usize = 20;
const MANIFEST_MAGIC: [u8; 8] = *b"TSRCKPT\x01";
const MANIFEST_VERSION: u32 = 6;
/// The manifest flag for application metadata, which may be empty.
const MANIFEST_METADATA: u32 = 1;
const MANIFEST_HEADER_LEN: usize = 96;
const MANIFEST_ENTRY_LEN: usize = 80;
const TABLE_ENTRY_LEN: usize = 68;
const RUNS: &str = "runs";
const DICTS: &str = "dicts";
const TABLES: &str = "tables";
// Keep namespace and counter together, including when recovery advances the
// counter to the end of its range. Rollover starts a fresh namespace.
static RUN_IDS: Mutex<(Option<u64>, u64)> = Mutex::new((None, 1));

pub(super) fn new_run_id() -> u128 {
    let mut ids = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner);
    if ids.1 == u64::MAX {
        ids.0 = None;
        ids.1 = 1;
    }
    let namespace = *ids
        .0
        .get_or_insert_with(|| RandomState::new().hash_one(std::process::id()));
    let number = ids.1;
    ids.1 += 1;
    (u128::from(namespace) << 64) | u128::from(number)
}

/// What a committed checkpoint holds and the I/O performed for it.
/// In a wave checkpoint the run counts and largest file include waiting
/// key and value files separately. Records count their keys once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckpointReport {
    /// Its generation, named by CURRENT.
    pub generation: u64,
    /// Every update through this sequence ceiling is included; later
    /// updates are excluded.
    pub last_seq: u64,
    /// Physical records in runs and table files, including retained
    /// versions and tombstones.
    pub records: u64,
    /// Total referenced run files.
    pub runs: usize,
    /// New data-file, dictionary-file and manifest bytes,
    /// excluding CURRENT.
    pub bytes_written: u64,
    /// Existing run-file, table-file and dictionary-file bytes skipped,
    /// including filters.
    pub bytes_reused: u64,
    /// New run files written.
    pub runs_written: usize,
    /// Existing run files skipped.
    pub runs_reused: usize,
    /// Obsolete run, table and dictionary files (including temporary files)
    /// deleted.
    pub files_deleted: usize,
    /// Largest referenced run file, including its filter.
    pub largest_run_bytes: usize,
    /// Obsolete generation directories removed.
    pub reclaimed: usize,
    /// File or directory removals that failed; retried after the next commit.
    pub unreclaimed: usize,
}

fn checkpoint_dir(dir: &Path, generation: u64) -> PathBuf {
    dir.join(format!("{PREFIX}{generation:020}"))
}

fn run_name(id: u128) -> String {
    format!("{id:032x}")
}

fn crc(parts: &[&[u8]]) -> u32 {
    let mut hasher = Hasher::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize()
}

fn dictionary_file(dictionary: &crate::run::SharedDictionary) -> Vec<u8> {
    let mut out = Vec::with_capacity(dictionary.bytes.len() + 24);
    out.extend_from_slice(b"TSRDICT1");
    out.extend_from_slice(&dictionary.id.to_le_bytes());
    out.extend_from_slice(&(dictionary.bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&dictionary.bytes);
    let sum = crc(&[&out]);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

fn recover_dictionary(
    bytes: &[u8],
    id: u64,
    ledger: Arc<crate::ledger::Ledger>,
) -> Option<Arc<crate::run::SharedDictionary>> {
    if bytes.len() < 24
        || &bytes[..8] != b"TSRDICT1"
        || u64::from_le_bytes(bytes[8..16].try_into().ok()?) != id
        || u32::from_le_bytes(bytes[16..20].try_into().ok()?) as usize != bytes.len() - 24
        || crc(&[&bytes[..bytes.len() - 4]]).to_le_bytes() != bytes[bytes.len() - 4..]
    {
        return None;
    }
    crate::run::SharedDictionary::new(id, bytes[20..bytes.len() - 4].to_vec(), ledger)
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

#[cfg(test)]
thread_local! {
    /// The parents [`create_dir`] synced on this thread.
    static SYNCED_PARENTS: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Creates `dir` and every missing folder above it, then syncs the folder
/// that holds each of them, so that the whole path survives a power loss
/// along with the first commit inside it.
pub(super) fn create_dir(dir: &Path) -> io::Result<()> {
    let missing: Vec<_> = dir
        .ancestors()
        .take_while(|path| !path.as_os_str().is_empty() && !path.is_dir())
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(dir)?;
    for path in missing {
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        #[cfg(test)]
        SYNCED_PARENTS.with(|synced| synced.borrow_mut().push(parent.to_owned()));
        sync_dir(parent)?;
    }
    Ok(())
}

/// Opens and locks `LOCK`, which is released when the file is dropped.
pub(super) fn lock(dir: &Path) -> io::Result<Result<File, ()>> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(LOCK))?;
    match file.try_lock() {
        Ok(()) => Ok(Ok(file)),
        Err(TryLockError::WouldBlock) => Ok(Err(())),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

#[cfg(test)]
mod robustness;
#[cfg(test)]
mod table_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod waiting_tests;
