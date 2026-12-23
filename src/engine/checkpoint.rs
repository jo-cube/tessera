//! A checkpoint saves the state at one sequence ceiling. The writer pins views
//! under the partition and metadata locks, then releases them before file I/O.
//! Each `ckpt-<20-digit generation>` contains a [`Manifest`] referring to
//! shared files in `data/`.
//!
//! Sync new data and its directory before the manifest. Sync the manifest
//! and its directories before renaming the synced `CURRENT.tmp` to `CURRENT`.
//! A crash before the rename leaves the previous selection in place. After
//! the rename the choice is uncertain until the store directory sync succeeds.
//! Only then try to remove files outside the last two generations.
//!
//! Commit checks the manifest and schedule, but may reuse data by length.
//! Recovery follows `CURRENT` and checks the referenced files. Checksums can
//! detect damage, not repair it. These operations rely on local file and
//! directory sync, atomic rename and exclusive use of the directory.

use crate::chunk::{ChunkPool, free_reserve};

use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use crc32fast::Hasher;

use crate::persist::{Decoder, Encoder};
use crate::run::{CorruptRun, Run, SharedDictionary};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, RandomState};

use super::keyspaces::{KeyspaceState, MAX_KEYSPACES};
use super::{Core, Error, ErrorKind, MAX_METADATA_LEN, Options, Result, catalog};

mod errors;
mod files;
mod manifest;
mod recover;
mod tables;
mod write;

use errors::*;
use files::*;
use manifest::*;
pub(super) use recover::recover;
use recover::*;
use tables::*;
pub(super) use write::Metadata;
#[cfg(test)]
use write::*;
use write::{Step, reached};

pub(super) const LOCK: &str = "LOCK";
const CURRENT: &str = "CURRENT";
const CURRENT_TMP: &str = "CURRENT.tmp";
const MANIFEST: &str = "MANIFEST";
const PREFIX: &str = "ckpt-";

/// The namespace and the counter of new file IDs. The namespace is random and
/// the counter is saved with each checkpoint, so that an ID is not given twice
/// even if a copy of a directory goes its own way. A counter that runs out
/// starts a fresh namespace.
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
/// Run files are packed runs and the key files and value files of flushed
/// records that are not packed yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckpointReport {
    /// Its generation, named by CURRENT.
    pub generation: u64,
    /// Every update through this sequence ceiling is included; later
    /// updates are excluded.
    pub last_seq: u64,
    /// Physical records in run and table files, including retained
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

/// Generations of the `ckpt-*` directories present.
fn generations(dir: &Path) -> Result<Vec<u64>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).map_err(write_error(dir))? {
        let entry = entry.map_err(write_error(dir))?;
        let name = entry.file_name();
        let Some(digits) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
            continue;
        };
        if digits.len() == 20
            && digits.bytes().all(|b| b.is_ascii_digit())
            && let Ok(generation) = digits.parse()
        {
            found.push(generation);
        }
    }
    Ok(found)
}

fn crc(parts: &[&[u8]]) -> u32 {
    let mut hasher = Hasher::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize()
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
pub(super) mod tests;
#[cfg(test)]
mod waiting_tests;
