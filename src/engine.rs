//! The engine: memtables, runs in levels, flushes, compaction, checkpoints
//! and the public handles over them.
//!
//! Per-partition memtable state (`Partition`) and cross-partition metadata and
//! runs (`SharedState`) sit behind separate locks, acquired strictly in the
//! global order:
//! `checkpointing → flushing → compacting → partition → shared`.
//!
//! Writes take the partition lock; sequence order is visibility order. A read
//! probes the partition's memtables under its shared lock and decodes runs
//! outside every lock. Writers have priority over new readers on a partition.
//!
//! Writers rotate full memtables; a flush worker and a compaction worker
//! choose and publish work, built outside the locks in key ranges on a pool
//! of `background_threads` builders. At most two frozen tables await flush.
//! Level 0 holds overlapping flushes; deeper levels have disjoint key ranges,
//! with targets from [`Options::level_ratio`]. Each publication of runs also
//! publishes a directory: level 0's interval index and per-flush lists, and
//! one disjoint group per deeper level.

mod backings;
mod batch;
mod builders;
#[cfg_attr(not(test), allow(dead_code))]
mod catalog;
mod checkpoint;
mod cohorts;
mod commits;
mod compaction;
#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub mod diagnostics;
mod dictionaries;
mod directory;
mod error;
mod errors;
mod flush_job;
mod flusher;
mod handle;
mod ingest;
mod keyspaces;
mod level0;
mod levels;
mod live;
mod multi;
mod options;
mod pacing;
mod write_queue;
use batch::{each, wide};
use pacing::Hold;
mod pages;
mod pieces;
mod pins;
mod planner;
mod read;
mod records;
mod resources;
pub(crate) mod shared_writes;
mod stats;
mod tables;
mod waves;
mod worker;

#[cfg(test)]
// Schedule CPU-heavy ballast before the concurrency suites in repeat runs.
#[path = "engine/copy_forward_tests.rs"]
mod ballast_tests;
#[cfg(test)]
mod block_cache_tests;
#[cfg(test)]
mod builders_tests;
#[cfg(test)]
mod compaction_model_tests;
#[cfg(test)]
mod drop_tests;
#[cfg(test)]
mod flush_ticket_tests;
#[cfg(test)]
mod generation_planner_tests;
#[cfg(test)]
mod level_invariants_tests;
#[cfg(test)]
mod partition_tests;
#[cfg(test)]
mod pins_tests;
#[cfg(test)]
mod record_cache_tests;
#[cfg(test)]
mod retirement_tests;
#[cfg(test)]
mod sliced_flush_tests;
#[cfg(test)]
mod staged_tests;

#[cfg(test)]
mod stress_tests;

pub use batch::WriteBatch;
#[cfg(feature = "diagnostics")]
use checkpoint::CheckpointReport;
use checkpoint::{CheckpointError, OpenError};
#[cfg(test)]
pub(crate) use compaction::CompactionKind;
use compaction::{Begun, BuiltCompaction, CompactionError, CompactionJob};
pub(crate) use compaction::{CompactionPolicy, CompactionReport};
pub use error::{Error, ErrorKind, Result};
use errors::{UpdateError, WriteError};
#[cfg(test)]
use flush_job::BuiltFlush;
use flush_job::FlushJob;
pub use handle::{Engine, Keyspace, KeyspaceStats, MAX_KEYSPACE_NAME_LEN, MAX_METADATA_LEN, Stats};
use options::ConfigError;
pub use options::{Compression, Options};
use read::View;
pub use read::{KeyRange, MultiGet, Reader, Scan, Snapshot};
use shared_writes::Scope;
pub(crate) use stats::{EngineStats, FlushReport, KeyspaceDetail};
use worker::BackgroundError;
#[cfg(test)]
use worker::BackgroundStatus;

pub use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN};
pub(crate) use crate::chunk::BuildCounters;
pub(crate) use crate::memtable::{ENTRY_OVERHEAD, MemoryUsage};
#[cfg(test)]
use crate::run::CompactStats;
pub(crate) use crate::run::MergeWorkspace;
use crate::run::{ConflictingCopies, LiveRecord, LiveValue, ReadError};

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use crate::block::{Record, Value, Version};
use crate::chunk::{ChunkPool, free_reserve};
use crate::memtable::{
    FlushCuts, FlushSpace, FrozenMemtable, Key, Memtable, TableView, flush_merged,
};
use crate::run::{
    BlockCache, Codec, CompactLimits, Encoding, LogicalCursor, LogicalWorkspace, MAX_BLOCK_SIZE,
    OutputCuts, Run, RunView, SeqFloor, TARGET_BLOCK_COMPRESSED, latest_from,
};

use directory::RunDirectory;
#[cfg(test)]
pub(crate) use keyspaces::segments_slice;
use keyspaces::{Directories, KeyPrefix, KeyspaceState, MAX_PREFIX_LEN};
pub use keyspaces::{KeyspaceOptions, PartitionKey, PrefixFilter};
use levels::{Dest, Fit, Levels, Plan};

type SharedRun = Arc<Published>;

/// A published run.
#[derive(Debug)]
struct Published {
    id: u128,
    checkpoint_crc: std::sync::OnceLock<u32>,
    run: Run<Vec<u8>>,
    /// The decoded length of its largest block, for sizing a compaction's
    /// workspace before reading anything.
    largest_block: usize,
}

/// Physical storage is counted once even when disjoint views share it.
fn physical_runs<'a>(
    runs: impl IntoIterator<Item = &'a SharedRun>,
) -> impl Iterator<Item = &'a SharedRun> {
    let runs = runs.into_iter();
    let mut seen = HashSet::with_capacity(runs.size_hint().0);
    runs.filter(move |run| seen.insert(run.run.storage_id()))
}

/// Wraps the runs of one flush or compaction, in key order, for publication.
fn published(runs: Vec<Run<Vec<u8>>>) -> impl Iterator<Item = SharedRun> {
    runs.into_iter().map(|run| {
        let largest_block = run.largest_block();
        Arc::new(Published {
            id: checkpoint::new_run_id(),
            checkpoint_crc: std::sync::OnceLock::new(),
            run,
            largest_block,
        })
    })
}

// Internal scheduling defaults. None is an admission/refusal limit.
const TARGET_RUN_LEN: usize = crate::memtable::TARGET_RUN_LEN; // 64 MiB logical input per run.
// Light pacing leaves room for the active generation; double-cost grants
// drain the backlog before the hard stop bounds read amplification.
const LEVEL0_PACE_START: usize = COMPACTION_TRIGGER + 4;
const LEVEL0_PACE_DRAIN: usize = 2 * COMPACTION_TRIGGER;
const LEVEL0_STOP: usize = 2 * COMPACTION_TRIGGER + 4;
const _: () = assert!(
    LEVEL0_STOP == 20,
    "EngineStats::level0_flushes documents the stop"
);
const BULK_INGEST_DIVISOR: usize = 2; // Sorted ingestion at half a memtable.
const MAX_FROZEN_MEMTABLES: usize = 2; // Bound the flush backlog.
const MAX_COMPACTION_INPUTS: usize = 32; // Optional level-0 fan-in.
const COMPACTION_INPUT_BYTES: usize = 256 << 20; // Optional level-0 source bytes.
const COMPACTION_WORKSPACE_BYTES: usize = 64 << 20; // Parallel builder allowance.
const COMPACTION_TRIGGER: usize = 8; // Flush tickets per level-0 generation.
/// Fraction of the memtable budget the active table must reach before a quiet
/// period flushes it. Below one eighth, the saving is under an eighth of one
/// memtable while promoting the flushed run can rewrite a full bottom run, so
/// a trickle of small writes never causes a rewrite every quiet period.
const QUIET_TAIL_DIVISOR: usize = 8;
/// Coarse step for rolling per-partition active memtable charges into the
/// shared rotation trigger, avoiding a shared atomic update per record.
const ACTIVE_CHARGE_STEP: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WriteActivity {
    sequence: u64,
    flushes: u64,
}

const LOCK_CHECKPOINTING: u16 = 1;
const LOCK_FLUSHING: u16 = 2;
const LOCK_COMPACTING: u16 = 3;
const LOCK_PARTITION_BASE: u16 = 4;
const LOCK_SHARED: u16 = u16::MAX;

fn lock_partition_level(slot: usize) -> u16 {
    LOCK_PARTITION_BASE + u16::try_from(slot).expect("partition index fits in u16")
}

/// Enforces `checkpointing → flushing → compacting → part[0] → … → part[K-1] → shared`
/// in test and debug builds; zero-sized in release builds.
#[cfg(any(test, debug_assertions))]
mod lock_order {
    use std::cell::RefCell;

    thread_local! {
        static HELD: RefCell<Vec<(usize, u16)>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) struct Token(usize, u16);

    pub(super) fn enter(core: &super::Core, level: u16) -> Token {
        let addr = std::ptr::from_ref(core).addr();
        HELD.with(|held| {
            let mut held = held.borrow_mut();
            if let Some(&(_, max)) = held
                .iter()
                .filter(|&&(c, _)| c == addr)
                .max_by_key(|&&(_, l)| l)
            {
                assert!(
                    level > max,
                    "lock order violated: acquiring level {level} while holding level {max}"
                );
            }
            held.push((addr, level));
        });
        Token(addr, level)
    }

    impl Drop for Token {
        fn drop(&mut self) {
            HELD.with(|held| {
                let mut held = held.borrow_mut();
                let at = held
                    .iter()
                    .rposition(|&(c, l)| c == self.0 && l == self.1)
                    .expect("lock order token balanced");
                held.swap_remove(at);
            });
        }
    }
}

pub(super) struct LockGuard<G> {
    guard: G,
    #[cfg(any(test, debug_assertions))]
    _order: Option<lock_order::Token>,
}

impl<G> LockGuard<G> {
    #[cfg(test)]
    fn detach_order(&mut self) {
        self._order = None;
    }
}

impl<G: std::ops::Deref> std::ops::Deref for LockGuard<G> {
    type Target = G::Target;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}

impl<G: std::ops::DerefMut> std::ops::DerefMut for LockGuard<G> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}

// Only a wide group can temporarily move the state to a helper. The
// coordinator retains the exclusive guard until the state is back.
struct LockedPart<G>(G);

impl<G: std::ops::Deref<Target = Option<PartState>>> std::ops::Deref for LockedPart<G> {
    type Target = PartState;
    fn deref(&self) -> &PartState {
        self.0.as_ref().expect("partition state installed")
    }
}

impl<G: std::ops::DerefMut<Target = Option<PartState>>> std::ops::DerefMut for LockedPart<G> {
    fn deref_mut(&mut self) -> &mut PartState {
        self.0.as_mut().expect("partition state installed")
    }
}

type PartReadGuard<'a> = LockGuard<LockedPart<RwLockReadGuard<'a, Option<PartState>>>>;
type PartWriteGuard<'a> = LockGuard<LockedPart<RwLockWriteGuard<'a, Option<PartState>>>>;
type SharedReadGuard<'a> = LockGuard<RwLockReadGuard<'a, SharedState>>;
type SharedWriteGuard<'a> = LockGuard<RwLockWriteGuard<'a, SharedState>>;

struct PartState {
    last_seq: u64,
    active: Memtable,
    /// Bytes of `active` already folded into `Core::active_charged`.
    reported_active: usize,
    accepted: BTreeMap<u32, usize>,
    /// Input since the last pacing grant; protected by the partition lock.
    pace_pending: usize,
    /// Keys of bulk ingests that hold their writers in this partition back
    /// until they publish; see [`Core::wait_for_ingest_gate`]. Nearly always
    /// empty.
    ingest_gates: Vec<Arc<ingest::BatchKeys>>,
}

fn accepted_bytes(keyspace: u32, key: &[u8], value: Value<'_>) -> usize {
    let value_len = match value {
        Value::Bytes(bytes) => bytes.len(),
        Value::Tombstone => 0,
    };
    KeyPrefix::new(keyspace).as_bytes().len() + key.len() + value_len + ENTRY_OVERHEAD
}

impl PartState {
    fn accept(&mut self, keyspace: u32, key: &[u8], value: Value<'_>) {
        let bytes = accepted_bytes(keyspace, key, value);
        *self.accepted.entry(keyspace).or_default() += bytes;
        self.pace_pending = self
            .pace_pending
            .saturating_add(crate::run::input_len(key, value));
    }

    /// Whether an ingest's gate holds writes of `key` back. With no gate
    /// closed, this is one length test.
    fn gated(&self, keyspace: u32, key: &[u8]) -> bool {
        self.ingest_gates
            .iter()
            .any(|keys| keys.contains(keyspace, key))
    }

    /// Whether an ingest's gate holds back any of `batch`'s writes in this
    /// partition.
    fn gated_batch(&self, batch: &WriteBatch) -> bool {
        !self.ingest_gates.is_empty()
            && batch
                .records()
                .any(|(keyspace, key, _)| self.gated(keyspace, key))
    }
}

#[repr(align(128))]
struct Partition {
    state: RwLock<Option<PartState>>,
    /// Gives writers priority: a writer holds it while waiting for `state`,
    /// and a reader passes through it only while a writer is waiting.
    gate: Mutex<()>,
    waiting_writers: AtomicUsize,
    write_queue: write_queue::WriteQueue,
    /// What readers may see of the tables.
    commits: commits::Log,
}

impl Partition {
    fn new(last_seq: u64, active: Memtable) -> Self {
        let commits = commits::Log::default();
        commits.start_at(last_seq);
        Self {
            state: RwLock::new(Some(PartState {
                last_seq,
                active,
                reported_active: 0,
                accepted: BTreeMap::new(),
                pace_pending: 0,
                ingest_gates: Vec::new(),
            })),
            gate: Mutex::new(()),
            waiting_writers: AtomicUsize::new(0),
            write_queue: write_queue::WriteQueue::default(),
            commits,
        }
    }

    fn pass_gate(&self) -> MutexGuard<'_, ()> {
        // The gate guards no data, so a panic elsewhere leaves nothing wrong.
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Aligned so that its lock word, written by every scan, snapshot and
/// publication, shares no line with fields that are only read.
#[repr(align(128))]
struct SharedState {
    /// The live keyspaces by ID. Created and dropped under this lock, so
    /// every write, read and snapshot agrees on them.
    keyspaces: BTreeMap<u32, KeyspaceState>,
    /// The live keyspaces' IDs by name.
    names: BTreeMap<Arc<str>, u32>,
    /// The ID the next keyspace created gets. IDs are never reused.
    next_keyspace: u32,
    /// Every live keyspace's directory, rebuilt with any of them, so that a
    /// snapshot takes them all with one reference count.
    directories: Directories,
    /// Stored and held bytes of every keyspace's runs.
    run_bytes: usize,
    held_bytes: usize,
    /// The most flushes any keyspace's level 0 holds runs of.
    level0_flushes: usize,
    /// Peak `level0_flushes` observed since creation or last diagnostic reset.
    max_level0_flushes: usize,
    /// The keyspace compaction served last, where ties resume after.
    compaction_cursor: u32,
    /// Whether flushes are split at level 1's boundaries; tests turn it off
    /// to compare.
    #[cfg(test)]
    split_flushes: bool,
    /// Sources removed from the state, kept track of until no snapshot holds
    /// them. A bounded sweep advances whenever a source is retired.
    retired: BTreeMap<(bool, u64), Retired>,
    retirement_next: u64,
    retirement_cursor: (bool, u64),
    /// Flushes published, and their stored bytes.
    flushes: u64,
    flushed_bytes: u64,
    flush_totals: FlushReport,
}

/// A source the engine released, with the bytes it accounts for.
enum Retired {
    Run {
        source: Weak<dyn Send + Sync>,
        bytes: usize,
        held_bytes: usize,
    },
    Memtable(crate::memtable::credit::RetainedCredit),
}

impl Retired {
    fn is_alive(&self) -> bool {
        match self {
            Self::Run { source, .. } => source.strong_count() > 0,
            Self::Memtable(credit) => credit.is_alive(),
        }
    }
}

/// What snapshots alone keep.
#[derive(Clone, Copy, Default)]
struct Retained {
    sources: usize,
    bytes: usize,
    run_bytes: usize,
    held_bytes: usize,
}

impl SharedState {
    fn retire(&mut self, retired: Retired) {
        // The cursor owns pruning progress. An insertion never walks all
        // snapshot-pinned sources, nor reallocates a flat retirement vector.
        if self
            .retired
            .range(self.retirement_cursor..)
            .next()
            .is_none()
        {
            self.retirement_cursor = (false, 0);
        }
        let mut checked = [None; 8];
        for (slot, (&id, retired)) in checked
            .iter_mut()
            .zip(self.retired.range(self.retirement_cursor..))
        {
            *slot = Some((id, !retired.is_alive()));
        }
        for (id, dead) in checked.into_iter().flatten() {
            self.retirement_cursor = (id.0, id.1 + 1);
            if dead {
                self.retired.remove(&id);
            }
        }
        if retired.is_alive() {
            let id = self.retirement_next;
            self.retirement_next = id
                .checked_add(1)
                .expect("retirement ordinals are exhausted");
            self.retired
                .insert((matches!(retired, Retired::Run { .. }), id), retired);
        }
    }

    /// Released sources still held, each counted once however many snapshots
    /// hold it.
    fn retained(&self) -> Retained {
        self.retired
            .values()
            .filter(|retired| retired.is_alive())
            .fold(Retained::default(), |sum, retired| {
                let (bytes, run, filter) = match retired {
                    Retired::Run {
                        bytes, held_bytes, ..
                    } => (bytes + held_bytes, *bytes, *held_bytes),
                    Retired::Memtable(credit) => (credit.bytes(), 0, 0),
                };
                Retained {
                    sources: sum.sources + 1,
                    bytes: sum.bytes + bytes,
                    run_bytes: sum.run_bytes + run,
                    held_bytes: sum.held_bytes + filter,
                }
            })
    }
}

#[cfg(test)]
type PieceHook = Arc<dyn Fn(usize) + Send + Sync>;
#[cfg(test)]
type SliceHook = Arc<dyn Fn(usize) -> Box<dyn std::any::Any> + Send + Sync>;
#[cfg(test)]
pub(super) type RunIdentity = (usize, Option<u64>, Vec<u8>, Vec<u8>);
#[cfg(test)]
struct CompactionStepTrace {
    keyspace: u32,
    level: usize,
    kind: CompactionKind,
    inputs: Vec<RunIdentity>,
    outputs: Vec<SharedRun>,
    output_bytes: usize,
    /// Keys at which the step cut its inputs into pieces.
    cuts: Vec<Vec<u8>>,
}
#[cfg(test)]
type StepHook = Arc<dyn Fn(CompactionStepTrace) + Send + Sync>;

/// Per-reader cached run directories, invalidated when runs are retired so
/// idle readers never keep replaced runs alive.
#[repr(align(128))]
pub(super) struct ReaderCache {
    cached: Mutex<Option<(u64, Directories)>>,
    pins: Mutex<Option<pins::Pins>>,
    /// Private admission stripe for catalog reads. Only close waits on it.
    reading: Mutex<()>,
}

impl ReaderCache {
    #[cfg(test)]
    pub(super) fn is_populated(&self) -> bool {
        self.cached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }
}

/// A reader's directories, moved out of its [`ReaderCache`] for one read so
/// that eviction never waits for a decode. Dropping it puts them back unless
/// a publication replaced them meanwhile: one that evicted while they were
/// out found the cache empty, and the version check, under the same lock,
/// catches it.
pub(in crate::engine) struct TakenDirectories<'a> {
    core: &'a Core,
    cache: &'a ReaderCache,
    entry: Option<(u64, Directories)>,
}

impl TakenDirectories<'_> {
    pub(in crate::engine) fn directories(&self) -> &Directories {
        &self.entry.as_ref().expect("taken until dropped").1
    }
}

impl Drop for TakenDirectories<'_> {
    fn drop(&mut self) {
        let mut guard = self
            .cache
            .cached
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self
            .entry
            .as_ref()
            .is_some_and(|(version, _)| *version == self.core.dir_version())
        {
            *guard = self.entry.take();
        }
        // Stale directories, and the runs only they hold, drop after the lock.
    }
}

/// The engine-wide counters every write changes. 128 bytes covers the
/// 64-byte cache lines of most cores and the 128-byte lines (or adjacent-line
/// prefetch) of others. Each write moves this line
/// to its core; keeping it apart from [`Gates`] and the settings means that
/// move does not also take lines that other cores only read.
#[repr(align(128))]
struct WriteCounters {
    /// Global sequence counter; allocated under partition write locks.
    last_seq: AtomicU64,
    /// Coarse sum of active memtable charges across partitions, folded in
    /// once a partition's charge moves by `active_charge_step`.
    active_charged: AtomicUsize,
    /// The `write_each` calls in flight on batches small enough to slice.
    /// Each slice allocates sequences on this line anyway.
    each_callers: AtomicUsize,
}

/// What every write checks before it proceeds (level-0 limits) and every
/// latest-state read checks (`dir_version`). Each changes about once per
/// memtable's worth of writes, at a flush or publication, so the line stays
/// shared in every core's cache between those, and one line serves all the
/// checks.
#[repr(align(128))]
struct Gates {
    /// Mirrors `SharedState::level0_flushes` for lock-free admission checks.
    level0_flushes: AtomicUsize,
    /// Level-0 writer stop; deterministic tests may change it.
    level0_stop: AtomicUsize,
    /// Bumped under `shared.write()` whenever `SharedState::directories`
    /// changes, and by a freeze while readers take no partition lock.
    dir_version: AtomicU64,
}

/// Everything an engine shares with its background worker.
///
/// Fields are grouped by who writes them and how often, because Rust lays out
/// fields in any order and a line written by one core is lost from every
/// other core's cache. [`WriteCounters`] are written by every write and
/// [`Gates`] read by every operation, each on lines of its own. The state
/// lock ([`SharedState`]), the flush and compaction signals and the resource
/// progress are written by scans, waits or background work, so their types
/// are aligned to sit on lines of their own too. The rest is set at open and read by every operation, or written only
/// by rare events (a reader's creation, a background job's start, pressure);
/// these may share lines.
struct Core {
    /// Cancels writer admission and waits before close drains open stripes.
    closing: AtomicBool,
    #[cfg(test)]
    before_dictionary: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    chunks: ChunkPool,
    /// Per-partition memtable state, lock, writer-priority gate and write queue.
    partitions: Box<[Partition]>,
    wide: wide::Queue,
    /// Written by every write.
    writes: WriteCounters,
    /// Counts the commits of an engine whose readers take no partition lock.
    commits: commits::Counter,
    /// The active table of each partition, for such readers. Replaced by a
    /// freeze, after the frozen tables joined the cohorts and before the
    /// directory version moves, which comes before any write to the new ones.
    actives: Mutex<Arc<[TableView]>>,
    /// Read by every operation, written once per memtable's worth of writes.
    gates: Gates,
    pacing: pacing::Credits,
    /// Its lock word is written by every scan, snapshot and publication.
    shared: RwLock<SharedState>,
    /// Per-partition delta before updating `active_charged`.
    active_charge_step: usize,
    /// Active readers' directory caches, cleared after runs are retired.
    reader_caches: Mutex<Vec<Weak<ReaderCache>>>,
    /// Held by a flush from start to end, so that flushes run one at a time.
    flushing: Mutex<()>,
    /// Held by a compaction from selection to publication, so that runs are
    /// removed by one compaction at a time.
    compacting: Mutex<()>,
    background_threads: usize,
    /// Builds the tasks of flushes and compactions; see [`builders`].
    builders: Arc<builders::Pool>,
    level_ratio: usize,
    /// Routes keys to partitions; see [`Options::partition_key`].
    partition_key: PartitionKey,
    /// Held by a checkpoint, so that checkpoints run one at a time.
    checkpointing: Mutex<()>,
    memtable_budget: usize,
    waves: Option<Box<waves::Pool>>,
    cohorts: cohorts::CohortQueue,
    ingest_gate: ingest::GateSignal,
    bulk_ingest_min: usize,
    target_run_len: usize,
    /// How the runs this engine builds encode their blocks.
    encoding: Encoding,
    /// The estimated compressed block target of the runs this engine builds.
    target_block_compressed: usize,
    /// Cloned by every snapshot, so that its count is the live snapshots.
    snapshots: Arc<()>,
    memory_limit: Option<usize>,
    /// Latest values read from the runs; `None` when the option is 0.
    records: Option<records::RecordCache>,
    /// Decoded blocks shared by readers, also of snapshots; `None` when the
    /// option is 0.
    blocks: Option<Arc<BlockCache>>,
    policy: CompactionPolicy,
    resources: resources::Progress,
    /// Test fixtures can suspend the compaction worker.
    background: Option<Arc<worker::Signal>>,
    /// Makes the worker panic at the start of its next pass.
    #[cfg(test)]
    panic_worker: std::sync::atomic::AtomicBool,
    /// Makes the next compaction panic once it holds the compaction lock,
    /// before it takes the state lock.
    #[cfg(test)]
    panic_step: std::sync::atomic::AtomicBool,
    /// Makes every compaction fail as stale while set.
    #[cfg(test)]
    fail_compaction: std::sync::atomic::AtomicBool,
    /// Flushes that have waited for level 0, so that tests can tell when a
    /// writer is blocked.
    #[cfg(test)]
    level0_waits: std::sync::atomic::AtomicUsize,
    /// Writers that have waited at an ingest's gate.
    #[cfg(test)]
    ingest_gate_waits: std::sync::atomic::AtomicUsize,
    /// Runs between building a compaction and returning it.
    #[cfg(test)]
    after_build: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_piece_publish: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs before a get records what it read in the record cache.
    #[cfg(test)]
    before_record: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Cleared by equivalence tests to rewrite every block.
    #[cfg(test)]
    copy_forward: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    piece_budget: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    fail_piece: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    before_piece: Mutex<Option<PieceHook>>,
    /// Runs as each piece of a single job's parallel build starts, with its index.
    #[cfg(test)]
    before_parallel_piece: Mutex<Option<PieceHook>>,
    /// Runs as each flush slice starts, with its index; the slice holds
    /// what it returns until it ends.
    #[cfg(test)]
    before_flush_slice: Mutex<Option<SliceHook>>,
    #[cfg(test)]
    piece_output_budget: std::sync::atomic::AtomicUsize,
    /// Replaces each concurrent piece's first request, if nonzero.
    #[cfg(test)]
    piece_request: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    before_flush_build: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_flush_select: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs once after a flush releases the state lock, while its job
    /// still holds the flushed tables.
    #[cfg(test)]
    after_flush_publish: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs at each step of pinning the latest state, holding no lock.
    #[cfg(test)]
    during_pin: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_ingest_build: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs after each wait of an ingest's drain, holding no lock.
    #[cfg(test)]
    after_ingest_drain: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_queue_drain: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_queue_apply: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs before each write-queue request is written, under its partition's
    /// lock.
    #[cfg(test)]
    before_queue_write: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_queue_enqueue: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_queue_handoff: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs when a writer over its ceiling has sampled usage.
    #[cfg(test)]
    after_admit_sample: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs on the worker when relief is asked for, before it takes the
    /// rounds asked for so far.
    #[cfg(test)]
    before_relief: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_relief_freeze: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    after_multi_batch_partition: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    before_compaction_begin: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    on_compaction_step: Mutex<Option<StepHook>>,
    #[cfg(test)]
    shared_waiters: std::sync::atomic::AtomicUsize,
    /// Leaves dictionary training to the test, which trains on its own
    /// thread when it chooses.
    #[cfg(test)]
    manual_training: std::sync::atomic::AtomicBool,
    /// The fewest bytes encoded between a keyspace's dictionary attempts,
    /// lowered by tests that need several attempts.
    #[cfg(test)]
    dictionary_window_min: std::sync::atomic::AtomicU64,
}

impl Core {
    fn new(options: &Options) -> Self {
        // Slots 0..K belong to partitions 0..K; slot K serves run builders and bulk ingest.
        Self::with_pool(
            options,
            ChunkPool::with_slots(
                free_reserve(options.memory_limit),
                options.partition_count() + 1,
            ),
        )
    }

    fn with_pool(options: &Options, chunks: ChunkPool) -> Self {
        let policy =
            CompactionPolicy::for_threads(options.memory_limit, options.background_threads);
        #[cfg(test)]
        let (last_seq, target_run_len, max_frozen_memtables, bulk_ingest_min, policy, background) = (
            options.last_seq,
            options.target_run_len,
            options.max_frozen_memtables,
            options
                .bulk_ingest_min
                .unwrap_or(options.memtable_size / BULK_INGEST_DIVISOR),
            options
                .background_compaction
                .map_or(policy, |test| policy.with_test_policy(test)),
            options
                .background_compaction
                .map(|_| Arc::new(worker::Signal::new())),
        );
        #[cfg(not(test))]
        let (last_seq, target_run_len, max_frozen_memtables, bulk_ingest_min, background) = (
            0,
            TARGET_RUN_LEN,
            MAX_FROZEN_MEMTABLES,
            options.memtable_size / BULK_INGEST_DIVISOR,
            Some(Arc::new(worker::Signal::new())),
        );
        let partitions: Box<[Partition]> = (0..options.partition_count())
            .map(|slot| {
                let active =
                    Memtable::in_pool_slot(options.memtable_size, Some(last_seq), &chunks, slot);
                Partition::new(last_seq, active)
            })
            .collect();
        let level0_stop = if background.is_some() {
            LEVEL0_STOP
        } else {
            usize::MAX
        };
        let ledger = Arc::clone(chunks.ledger());
        let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
        let delete_reserve = options.memory_limit.map_or(0, |limit| {
            Self::delete_reserve_for(options.memtable_size, limit)
        });
        ledger.configure_limits(
            policy.max_workspace_bytes,
            flush_reserve,
            options.memory_limit,
            delete_reserve,
            free_reserve(options.memory_limit),
        );
        let active_charge_step =
            ACTIVE_CHARGE_STEP.min((options.memtable_size / (partitions.len() * 16)).max(1));
        Self {
            chunks,
            closing: AtomicBool::new(false),
            #[cfg(test)]
            before_dictionary: Mutex::new(None),
            partitions,
            wide: wide::Queue::default(),
            writes: WriteCounters {
                last_seq: AtomicU64::new(last_seq),
                active_charged: AtomicUsize::new(0),
                each_callers: AtomicUsize::new(0),
            },
            commits: commits::Counter::default(),
            actives: Mutex::new(Arc::new([])),
            gates: Gates {
                level0_flushes: AtomicUsize::new(0),
                level0_stop: AtomicUsize::new(level0_stop),
                dir_version: AtomicU64::new(0),
            },
            pacing: pacing::Credits::new(options.memtable_size),
            active_charge_step,
            shared: RwLock::new(SharedState {
                keyspaces: BTreeMap::new(),
                names: BTreeMap::new(),
                next_keyspace: 0,
                directories: Arc::new([]),
                run_bytes: 0,
                held_bytes: 0,
                level0_flushes: 0,
                max_level0_flushes: 0,
                compaction_cursor: 0,
                #[cfg(test)]
                split_flushes: true,
                retired: BTreeMap::new(),
                retirement_next: 0,
                retirement_cursor: (false, 0),
                flushes: 0,
                flushed_bytes: 0,
                flush_totals: FlushReport::default(),
            }),
            reader_caches: Mutex::new(Vec::new()),
            flushing: Mutex::new(()),
            compacting: Mutex::new(()),
            background_threads: options.background_threads,
            builders: Arc::default(),
            level_ratio: options.level_ratio,
            partition_key: options.partition_key,
            checkpointing: Mutex::new(()),
            memtable_budget: options.memtable_size,
            waves: None,
            cohorts: cohorts::CohortQueue::new(max_frozen_memtables),
            ingest_gate: ingest::GateSignal::new(),
            bulk_ingest_min,
            target_run_len,
            encoding: options.compression.encoding(),
            target_block_compressed: options.block_size,
            snapshots: Arc::new(()),
            background,
            memory_limit: options.memory_limit,
            records: options
                .record_cache_bytes()
                .map(|bytes| records::RecordCache::new(bytes, &ledger)),
            blocks: options.block_cache_bytes().map(|bytes| {
                let max_block = crate::run::raw_block_cap(options.block_size);
                Arc::new(BlockCache::new(bytes, max_block, &ledger))
            }),
            policy,
            resources: resources::Progress::new(ledger),
            #[cfg(test)]
            panic_worker: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            panic_step: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_compaction: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            level0_waits: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            ingest_gate_waits: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            after_build: Mutex::new(None),
            #[cfg(test)]
            after_piece_publish: Mutex::new(None),
            #[cfg(test)]
            before_record: Mutex::new(None),
            #[cfg(test)]
            copy_forward: std::sync::atomic::AtomicBool::new(true),
            #[cfg(test)]
            piece_budget: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            fail_piece: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            before_piece: Mutex::new(None),
            #[cfg(test)]
            before_parallel_piece: Mutex::new(None),
            #[cfg(test)]
            before_flush_slice: Mutex::new(None),
            #[cfg(test)]
            piece_output_budget: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            piece_request: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            before_flush_build: Mutex::new(None),
            #[cfg(test)]
            before_flush_select: Mutex::new(None),
            #[cfg(test)]
            after_flush_publish: Mutex::new(None),
            #[cfg(test)]
            during_pin: Mutex::new(None),
            #[cfg(test)]
            after_ingest_build: Mutex::new(None),
            #[cfg(test)]
            after_ingest_drain: Mutex::new(None),
            #[cfg(test)]
            before_queue_drain: Mutex::new(None),
            #[cfg(test)]
            before_queue_apply: Mutex::new(None),
            #[cfg(test)]
            before_queue_write: Mutex::new(None),
            #[cfg(test)]
            after_queue_enqueue: Mutex::new(None),
            #[cfg(test)]
            before_queue_handoff: Mutex::new(None),
            #[cfg(test)]
            after_admit_sample: Mutex::new(None),
            #[cfg(test)]
            before_relief: Mutex::new(None),
            #[cfg(test)]
            before_relief_freeze: Mutex::new(None),
            #[cfg(test)]
            after_multi_batch_partition: Mutex::new(None),
            #[cfg(test)]
            before_compaction_begin: Mutex::new(None),
            #[cfg(test)]
            on_compaction_step: Mutex::new(None),
            #[cfg(test)]
            shared_waiters: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            manual_training: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            dictionary_window_min: std::sync::atomic::AtomicU64::new(dictionaries::WINDOW_MIN),
        }
    }

    fn partition_at(&self, slot: usize) -> &Partition {
        &self.partitions[slot]
    }

    /// The partition `key` routes to.
    fn partition_of(&self, key: &[u8]) -> usize {
        self.partition_key.partition_of(key, self.partitions.len())
    }

    /// The one partition a scan of `prefix` reads, or `None` for all.
    fn scan_partition(&self, prefix: Option<&[u8]>) -> Option<usize> {
        self.partition_key
            .scan_partition(prefix, self.partitions.len())
    }

    #[cfg(test)]
    fn partition(&self) -> &Partition {
        &self.partitions[0]
    }

    fn alloc_seqs(&self, count: u64) -> u64 {
        debug_assert!(count > 0);
        if self.writes.last_seq.load(Ordering::Relaxed) > u64::MAX - count {
            panic!("{SEQUENCES}");
        }
        shared_writes::note(Scope::Global, 1);
        let prev = self.writes.last_seq.fetch_add(count, Ordering::AcqRel);
        assert!(prev <= u64::MAX - count, "{SEQUENCES}");
        prev + 1
    }

    fn current_seq(&self) -> u64 {
        self.writes.last_seq.load(Ordering::Acquire)
    }

    fn add_unreported(base: usize, part: &PartState) -> usize {
        let active = part.active.memory().charged;
        if active >= part.reported_active {
            base.saturating_add(active - part.reported_active)
        } else {
            base.saturating_sub(part.reported_active - active)
        }
    }

    fn est_active_charged(&self, part: &PartState) -> usize {
        if self.partitions.len() == 1 {
            return part.active.memory().charged;
        }
        Self::add_unreported(self.writes.active_charged.load(Ordering::Relaxed), part)
    }

    fn est_active_charged_multi(&self, guards: &[PartWriteGuard<'_>]) -> usize {
        if self.partitions.len() == 1 {
            return guards[0].active.memory().charged;
        }
        guards.iter().fold(
            self.writes.active_charged.load(Ordering::Relaxed),
            |est, g| Self::add_unreported(est, g),
        )
    }

    /// Folds coarse active deltas
    /// into `Core::active_charged`, returning the estimated global active total.
    fn note_active_charged(&self, part: &mut PartState) -> usize {
        let active = part.active.memory().charged;
        if self.partitions.len() == 1 {
            return active;
        }
        let step = self.active_charge_step;
        if active >= part.reported_active.saturating_add(step) {
            let delta = active - part.reported_active;
            part.reported_active = active;
            shared_writes::note(Scope::Global, 1);
            return self
                .writes
                .active_charged
                .fetch_add(delta, Ordering::AcqRel)
                + delta;
        }
        if part.reported_active > active && (active == 0 || part.reported_active - active >= step) {
            let delta = part.reported_active - active;
            part.reported_active = active;
            shared_writes::note(Scope::Global, 1);
            return self
                .writes
                .active_charged
                .fetch_sub(delta, Ordering::AcqRel)
                .saturating_sub(delta);
        }
        self.est_active_charged(part)
    }

    fn sync_all_active_charged(&self, parts: &mut [PartWriteGuard<'_>]) -> usize {
        let mut total = 0usize;
        for part in parts.iter_mut() {
            let active = part.active.memory().charged;
            part.reported_active = active;
            total = total.saturating_add(active);
        }
        shared_writes::note(Scope::Global, 1);
        self.writes.active_charged.store(total, Ordering::Release);
        total
    }

    fn is_closing(&self) -> bool {
        self.closing.load(Ordering::Acquire)
    }

    fn check_writing(&self) -> Result<(), UpdateError> {
        if self.is_closing() {
            Err(UpdateError::Stopped)
        } else if let Some(pool) = &self.waves {
            pool.check_writing(self)
        } else {
            Ok(())
        }
    }

    fn stop_writers(&self) {
        self.closing.store(true, Ordering::Release);
        self.wide.stop();
        for partition in &self.partitions {
            partition.write_queue.close();
        }
        self.resources.changed();
        self.ingest_gate.notify();
        self.cohorts.wake_writers();
        if let Some(pool) = &self.waves {
            pool.wake_writers();
        }
    }

    fn level0_stop(&self) -> usize {
        self.gates.level0_stop.load(Ordering::Relaxed)
    }

    fn level0_full(&self) -> bool {
        self.gates.level0_flushes.load(Ordering::Acquire) >= self.level0_stop()
    }

    pub(super) fn dir_version(&self) -> u64 {
        self.gates.dir_version.load(Ordering::Acquire)
    }

    pub(super) fn reader_cache<'c>(
        &self,
        slot: &'c mut Option<Arc<ReaderCache>>,
    ) -> &'c Arc<ReaderCache> {
        slot.get_or_insert_with(|| {
            let cache = Arc::new(ReaderCache {
                cached: Mutex::new(None),
                pins: Mutex::new(None),
                reading: Mutex::new(()),
            });
            shared_writes::note(Scope::Global, 1);
            let mut caches = self
                .reader_caches
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            caches.retain(|weak| weak.strong_count() > 0);
            caches.push(Arc::downgrade(&cache));
            cache
        })
    }

    /// Clears stale directory caches on live readers so retired runs are freed
    /// promptly without waiting for idle readers to make another call. Must be
    /// called outside engine state locks.
    pub(super) fn evict_reader_caches(&self) {
        let current = self.dir_version();
        for cache in self.live_readers() {
            if self.waves.is_some() {
                let mut slot = cache.pins.lock().unwrap_or_else(PoisonError::into_inner);
                // A slower publisher can reach this cache after a newer
                // one. Leave newer pins in place.
                if slot.as_ref().is_some_and(|p| p.version < current) {
                    let retired = slot.take();
                    drop(slot);
                    drop(retired);
                }
                continue;
            }
            let mut guard = cache.cached.lock().unwrap_or_else(PoisonError::into_inner);
            if guard
                .as_ref()
                .is_some_and(|(version, _)| *version != current)
            {
                *guard = None;
            }
        }
    }

    fn live_readers(&self) -> Vec<Arc<ReaderCache>> {
        let mut caches = self
            .reader_caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut live = Vec::with_capacity(caches.len());
        caches.retain(|weak| match weak.upgrade() {
            Some(cache) => {
                live.push(cache);
                true
            }
            None => false,
        });
        live
    }

    /// The current directories, taken out of `cache` for one read.
    pub(in crate::engine) fn take_directories<'a>(
        &'a self,
        cache: &'a ReaderCache,
    ) -> TakenDirectories<'a> {
        let mut entry = cache
            .cached
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.cached_directories(&mut entry);
        TakenDirectories {
            core: self,
            cache,
            entry,
        }
    }

    pub(super) fn cached_directories<'c>(
        &self,
        cache: &'c mut Option<(u64, Directories)>,
    ) -> &'c Directories {
        let version = self.dir_version();
        if cache.as_ref().is_none_or(|(cached, _)| *cached != version) {
            let shared = self.read_shared();
            let version = self.dir_version();
            *cache = Some((version, Arc::clone(&shared.directories)));
        }
        &cache.as_ref().unwrap().1
    }

    fn write_activity(&self, shared: &SharedState) -> WriteActivity {
        WriteActivity {
            sequence: self.current_seq(),
            flushes: shared.flushes,
        }
    }

    fn lock<G>(&self, level: u16, acquire: impl FnOnce() -> G) -> LockGuard<G> {
        let per_partition = (LOCK_PARTITION_BASE..LOCK_SHARED).contains(&level);
        shared_writes::note(
            if per_partition {
                Scope::Partition
            } else {
                Scope::Global
            },
            1,
        );
        #[cfg(any(test, debug_assertions))]
        let _order = Some(lock_order::enter(self, level));
        let _ = level;
        LockGuard {
            guard: acquire(),
            #[cfg(any(test, debug_assertions))]
            _order,
        }
    }

    /// Writes to keyspace "test", creating it if needed: for tests of the
    /// core alone.
    #[cfg(test)]
    fn put(&self, key: &[u8], value: &[u8]) -> Result<u64, UpdateError> {
        let (id, live) = self.test_keyspace();
        self.update(self.partition_of(key), id, &live, key, Value::Bytes(value))
    }

    #[cfg(test)]
    fn delete(&self, key: &[u8]) -> Result<u64, UpdateError> {
        let (id, live) = self.test_keyspace();
        self.update(self.partition_of(key), id, &live, key, Value::Tombstone)
    }

    /// Keyspace "test"'s ID and live flag, creating it if needed.
    #[cfg(test)]
    fn test_keyspace(&self) -> (u32, Arc<AtomicBool>) {
        let mut shared = self.write_shared();
        let id = match shared.names.get("test") {
            Some(&id) => id,
            None => shared
                .create_keyspace(
                    "test",
                    self.level_ratio,
                    PrefixFilter::None,
                    &self.gates.dir_version,
                )
                .unwrap(),
        };
        (id, Arc::clone(&shared.keyspaces[&id].live))
    }

    /// Applies one update to keyspace `keyspace` in partition `p` and returns
    /// its sequence number.
    fn update(
        &self,
        p: usize,
        keyspace: u32,
        live: &Arc<AtomicBool>,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<u64, UpdateError> {
        self.validate_record(KeyPrefix::new(keyspace), key, value)?;
        self.write_single(p, keyspace, live, key, value)
    }

    fn delete_reserve_for(memtable_size: usize, limit: usize) -> usize {
        (memtable_size / QUIET_TAIL_DIVISOR).min(limit / 16)
    }

    #[cfg(test)]
    pub(crate) fn configure_ledger(&self) {
        let delete_reserve = self.memory_limit.map_or(0, |limit| {
            Self::delete_reserve_for(self.memtable_budget, limit)
        });
        self.chunks.ledger().configure_limits(
            self.policy.max_workspace_bytes,
            crate::run::workspace_estimate_for([], self.target_block_compressed),
            self.memory_limit,
            delete_reserve,
            free_reserve(self.memory_limit),
        );
    }

    /// Keep complete cohort output small beside a limited store. The
    /// configured table budget still applies to an individual request.
    fn rotation_budget(&self) -> usize {
        if let Some(limit) = self.memory_limit
            && self.waves.is_some()
        {
            self.memtable_budget.min(limit / 24)
        } else {
            self.memtable_budget
        }
    }

    /// Freezes every non-empty active table together as one cohort, respecting
    /// level-0 and frozen-cohort backpressure.
    fn rotate_all(&self, seen: Option<u64>, need: usize, force: bool) {
        loop {
            if seen.is_some_and(|epoch| self.cohorts.current_epoch() != epoch) {
                return;
            }
            // The caller's next admission reports shutdown or a failed wait.
            if self.wait_for_progress(Hold::Stop).is_err() {
                return;
            }
            let mut parts = self.write_all_partitions();
            if seen.is_some_and(|epoch| self.cohorts.current_epoch() != epoch) {
                return;
            }
            let total_active = self.sync_all_active_charged(&mut parts);
            if total_active == 0 {
                return;
            }
            if !force && total_active.saturating_add(need) <= self.rotation_budget() {
                return;
            }
            if !self.cohorts.has_room() {
                drop(parts);
                #[cfg(feature = "diagnostics")]
                let _waiting = self.resources.waiting();
                #[cfg(feature = "diagnostics")]
                let _flush = self.resources.flush_waiting();
                if !self.cohorts.wait_room(seen, || self.is_closing()) {
                    if self.waves.is_some() {
                        return;
                    }
                    self.flush_synchronously_up_to(u64::MAX);
                }
                continue;
            }
            self.freeze_cohort(&mut parts, seen.is_none(), false);
            return;
        }
    }

    /// Freezes every non-empty active table together as one cohort if
    /// `worth` holds for their charge. Returns `None` if it does not, else
    /// whether the frozen-cohort queue had room. Never waits.
    fn freeze_if(&self, worth: impl FnOnce(usize) -> bool) -> Option<bool> {
        let mut parts = self.write_all_partitions();
        let active = self.sync_all_active_charged(&mut parts);
        if active == 0 || !worth(active) {
            return None;
        }
        let room = self.cohorts.has_room();
        if room {
            self.freeze_cohort(&mut parts, true, false);
        }
        Some(room)
    }

    /// Releases `guards`, among them a partition whose ingest gate holds one
    /// of the caller's keys, and waits until an ingest opens its gate or a
    /// keyspace is dropped, returning `Stopped` on shutdown. The caller checks
    /// the gate again before it takes a sequence number.
    fn wait_for_ingest_gate<G>(&self, guards: G) -> Result<(), UpdateError> {
        // Taken before the partition locks are released so that the ingest's
        // release cannot slip in before the wait.
        let gate = self.ingest_gate.lock();
        drop(guards);
        #[cfg(test)]
        self.ingest_gate_waits.fetch_add(1, Ordering::SeqCst);
        self.ingest_gate.wait(gate, &self.closing);
        self.check_writing()
    }

    /// Waits until an ingest opens its gate or a keyspace is dropped after
    /// `seen`, the gate generation observed while holding the partition lock,
    /// or returns `Stopped` on shutdown.
    fn wait_for_ingest_gate_since(&self, seen: u64) -> Result<(), UpdateError> {
        self.ingest_gate.wait_since(seen, &self.closing, || {
            #[cfg(test)]
            self.ingest_gate_waits.fetch_add(1, Ordering::SeqCst);
        });
        self.check_writing()
    }

    fn flush_synchronously_up_to(&self, max_epoch: u64) -> bool {
        let serial = self.serialize_flush();
        let Some(claim) = self.cohorts.claim(max_epoch, false) else {
            return false;
        };
        let shared = self.read_shared();
        let job = FlushJob::new(self, serial, claim, &shared, false);
        drop(shared);
        job.build().publish();
        true
    }

    /// Waits until every cohort `<= target` is published and its tables dropped,
    /// running synchronous flushes if the background flusher panicked. Shutdown
    /// cancels this writer's wait before publication.
    pub(super) fn wait_for_cohort(&self, target: u64) -> Result<(), UpdateError> {
        while !self
            .cohorts
            .wait_released_until(target, || self.is_closing())
        {
            self.check_writing()?;
            if self.waves.is_none() {
                while !self.is_closing() && self.flush_synchronously_up_to(target) {}
            }
        }
        self.check_writing()
    }

    /// Waits for any flush in progress and holds off others until the guard
    /// is dropped. The mutex guards no data, so a panic elsewhere leaves
    /// nothing to distrust, and the flush stays retryable.
    fn serialize_flush(&self) -> LockGuard<MutexGuard<'_, ()>> {
        self.lock(LOCK_FLUSHING, || {
            self.flushing.lock().unwrap_or_else(PoisonError::into_inner)
        })
    }

    fn lock_compacting(&self) -> LockGuard<MutexGuard<'_, ()>> {
        self.lock(LOCK_COMPACTING, || {
            self.compacting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        })
    }

    fn lock_checkpointing(&self) -> LockGuard<MutexGuard<'_, ()>> {
        self.lock(LOCK_CHECKPOINTING, || {
            self.checkpointing
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        })
    }

    /// Freezes every non-empty partition together into one cohort and enqueues
    /// it in [`CohortQueue`], consuming any reserved checkpoint `slot`.
    /// Returns the new cohort's epoch, or `None` if every partition is empty.
    fn freeze_cohort(
        &self,
        parts: &mut [PartWriteGuard<'_>],
        timing: bool,
        claim_now: bool,
    ) -> Option<(u64, Option<cohorts::FlushClaim<'_>>)> {
        let mut tables: Vec<Option<Arc<FrozenMemtable>>> = Vec::with_capacity(parts.len());
        let mut accepted: BTreeMap<u32, usize> = BTreeMap::new();
        let mut any = false;
        for (p, part) in parts.iter_mut().enumerate() {
            if part.active.is_empty() {
                tables.push(None);
                continue;
            }
            let successor =
                Memtable::in_pool_slot(self.memtable_budget, Some(part.last_seq), &self.chunks, p);
            let table = std::mem::replace(&mut part.active, successor).freeze();
            part.reported_active = 0;
            for (keyspace, mass) in std::mem::take(&mut part.accepted) {
                *accepted.entry(keyspace).or_default() += mass;
            }
            tables.push(Some(Arc::new(table)));
            any = true;
        }
        if !any {
            return None;
        }
        let frozen = self
            .cohorts
            .freeze(tables.into_boxed_slice(), accepted, timing, claim_now);
        shared_writes::note(Scope::Global, 1);
        self.writes.active_charged.store(0, Ordering::Release);
        if let Some(pool) = &self.waves {
            self.show_actives(parts);
            pool.enqueue(self, self.cohorts.visible().last().unwrap().clone());
        }
        Some(frozen)
    }

    /// Hands the active tables to readers that take no partition lock. The
    /// caller holds every partition.
    fn show_actives(&self, parts: &[PartWriteGuard<'_>]) {
        let actives = parts.iter().map(|part| part.active.latest()).collect();
        *self.actives.lock().unwrap_or_else(PoisonError::into_inner) = actives;
        self.gates.dir_version.fetch_add(1, Ordering::Release);
    }

    /// Makes what was written to `parts`, up to the sequence number given for
    /// each, visible at once. The caller holds their write locks and has not
    /// yet answered for any of the writes.
    fn commit(&self, parts: impl Iterator<Item = (usize, u64)> + Clone) {
        if self.waves.is_some() {
            shared_writes::note(Scope::Global, 1);
            self.commits
                .commit(parts.map(|(p, seq)| (&self.partitions[p].commits, seq)));
        }
    }

    /// [`commit`](Self::commit) for all that was written to `parts`.
    fn commit_parts(&self, parts: &[usize], guards: &[PartWriteGuard<'_>]) {
        self.commit(
            parts
                .iter()
                .zip(guards)
                .map(|(&p, part)| (p, part.last_seq)),
        );
    }

    /// The latest value of `key` in keyspace `keyspace`, copied into `value`.
    fn get<'w>(
        &self,
        shared: &handle::Shared,
        partition: usize,
        space: &Keyspace,
        key: &[u8],
        buffers: &'w mut read::Buffers,
    ) -> Result<Option<&'w [u8]>> {
        let keyspace = space.id();
        let live = space.live();
        let read::Buffers {
            logical,
            value,
            dir_cache: cache_slot,
            point,
            ..
        } = buffers;
        let stored = KeyPrefix::new(keyspace);
        let stored = stored.key(key);
        let mut copy = |v: Version<'_>| match v.value {
            Value::Bytes(bytes) => {
                value.clear();
                value.extend_from_slice(bytes);
                true
            }
            Value::Tombstone => false,
        };
        if let Some(pool) = &self.waves {
            let cache = self.reader_cache(cache_slot);
            let _open = cache.enter(shared)?;
            let pins = pins::Pins::take(self, pool, cache, keyspace, partition..partition + 1);
            if !live.load(Ordering::Acquire) {
                return Err(UpdateError::KeyspaceDropped.into());
            }
            let in_memory = (pins.tables(Some(partition)).iter())
                .find_map(|table| table.read(stored, &mut copy));
            let result = match (in_memory, pins.picture(keyspace)) {
                (Some(present), _) => Ok(present),
                (None, Some(picture)) => {
                    if let Some(records) = &self.records {
                        value.clear();
                        value.extend_from_slice(KeyPrefix::new(keyspace).as_bytes());
                        value.extend_from_slice(key);
                        if let Some(present) = records.get(value, 0, picture.generation) {
                            pins.put(self, cache);
                            return Ok(present.then_some(&value[..]));
                        }
                    }
                    point
                        .get_or_insert_default()
                        .lookup(picture, key, self.blocks.as_deref())
                        .map(|found| {
                            let bytes = found.and_then(|v| match v.value {
                                Value::Bytes(bytes) => Some(bytes),
                                Value::Tombstone => None,
                            });
                            if let Some(records) = &self.records {
                                #[cfg(test)]
                                self.run_before_record();
                                records.insert(value, picture.generation, bytes);
                            }
                            if let Some(bytes) = bytes {
                                value.clear();
                                value.extend_from_slice(bytes);
                            }
                            bytes.is_some()
                        })
                }
                (None, None) => Ok(false),
            };
            pins.put(self, cache);
            return Ok(result.map_err(ReadError::from)?.then_some(&value[..]));
        }
        let _open = shared.enter()?;
        let in_memory = match self.read_partition_or(partition, || {
            self.wide
                .try_get(partition, live, stored, &mut copy)
                .filter(Option::is_some)
        }) {
            ControlFlow::Break(hit) => hit,
            ControlFlow::Continue(part) => {
                if !live.load(Ordering::Acquire) {
                    return Err(UpdateError::KeyspaceDropped.into());
                }
                part.active.read(stored, &mut copy)
            }
        }
        .or_else(|| {
            self.cohorts.has_frozen().then(|| {
                self.cohorts
                    .visible()
                    .iter()
                    .rev()
                    .filter_map(|c| c.table(partition))
                    .find_map(|t| t.get_in(stored))
                    .map(&mut copy)
            })?
        });
        if let Some(present) = in_memory {
            return Ok(present.then_some(&value[..]));
        }
        // The runs are immutable and shared, so they are read after the lock
        // is released: a writer or publication waits only for the memtable
        // lookup, not for decoding.
        let taken = self.take_directories(self.reader_cache(cache_slot));
        let Some(directory) = keyspaces::directory_of(taken.directories(), keyspace) else {
            return Err(UpdateError::KeyspaceDropped.into());
        };
        // The cache key, the keyspace prefix and `key`, stays in `value`
        // until a miss is recorded.
        if let Some(records) = &self.records {
            value.clear();
            value.extend_from_slice(KeyPrefix::new(keyspace).as_bytes());
            value.extend_from_slice(key);
            if let Some(present) = records.get(value, 0, directory.generation()) {
                return Ok(present.then_some(&value[..]));
            }
        }
        let found = latest_from(directory.lookup(), key, logical, self.blocks.as_deref())?;
        if let Some(records) = &self.records {
            #[cfg(test)]
            self.run_before_record();
            let read = found.as_ref().map(|found| found.value);
            records.insert(value, directory.generation(), read);
        }
        Ok(found.map(|found| {
            value.clear();
            value.extend_from_slice(found.value);
            &value[..]
        }))
    }

    /// A consistent view of a single partition `p`, for scans that one
    /// partition serves alone.
    fn snapshot_partition(&self, p: usize) -> View {
        self.snapshot_range(p..p + 1, false)
    }

    /// A consistent view of every partition now, sharing every source.
    fn snapshot(&self) -> View {
        self.snapshot_range(0..self.partitions.len(), true)
    }

    /// Takes the locks of the partitions for reading, so scans wait for the
    /// writes under way in them.
    fn snapshot_range(&self, slots: std::ops::Range<usize>, track_ranges: bool) -> View {
        if let Some(pool) = &self.waves {
            return pins::Pins::snapshot(self, pool);
        }
        let len = slots.len();
        let guards: Vec<PartReadGuard<'_>> = slots
            .clone()
            .map(|slot| self.read_partition_at(slot))
            .collect();
        let actives: Vec<Option<TableView>> = guards
            .iter()
            .map(|part| (!part.active.is_empty()).then(|| part.active.view()))
            .collect();
        let shared = self.read_shared();
        // Clone frozen table Arcs while holding `shared.read()` so every
        // snapshot sees a consistent cut with `shared.directories` and
        // publication sees accurate `Arc::strong_count` on retired tables.
        let frozen = self.cohorts.visible();
        let mut tables = Vec::new();
        let mut ranges = track_ranges.then(|| Vec::with_capacity(len));
        for (idx, active) in actives.into_iter().enumerate() {
            let slot = slots.start + idx;
            let start = tables.len();
            if let Some(active) = active {
                tables.push(active);
            }
            for cohort in frozen.iter().rev() {
                if let Some(table) = cohort.table(slot) {
                    tables.push(table.view());
                }
            }
            if let Some(r) = &mut ranges {
                r.push(start..tables.len());
            }
        }
        // Each table's reference count, and the directories' and live
        // snapshots' counts.
        shared_writes::note(Scope::Partition, tables.len() as u64);
        shared_writes::note(Scope::Global, 2);
        View {
            tables,
            part_ranges: ranges.map(Vec::into_boxed_slice),
            pictures: None,
            directories: Arc::clone(&shared.directories),
            #[cfg(test)]
            last_seq: self.current_seq(),
            next_keyspace: shared.next_keyspace,
            _live: Arc::clone(&self.snapshots),
        }
    }

    /// Drops keyspace `name` and retires its runs, and returns whether it
    /// was live. Snapshots keep what they hold. Its memtable records stay
    /// charged until the next flush leaves them out.
    ///
    /// Holding every partition lock and the state lock keeps any in-flight
    /// write from reading or publishing after this; a batch built outside the
    /// lock checks its keyspaces when it publishes. It does not wait for a
    /// flush or compaction in progress: each checks the keyspace under the
    /// state lock when it publishes, and publishes no runs for it if gone.
    fn drop_keyspace(&self, name: &str) -> bool {
        if !self.read_shared().names.contains_key(name) {
            return false;
        }
        let _parts = self.write_all_partitions();
        let mut shared = self.write_shared();
        let Some(&id) = shared.names.get(name) else {
            return false;
        };
        if !shared.remove_keyspace(name, &self.gates.level0_flushes, &self.gates.dir_version) {
            return false;
        }
        let retired = self.waves.as_ref().and_then(|pool| pool.remove(id));
        drop(shared);
        drop(_parts);
        drop(retired);
        if let Some(records) = &self.records {
            records.forget_prefix(KeyPrefix::new(id).as_bytes());
        }
        self.evict_reader_caches();
        self.ingest_gate.notify();
        self.resources.changed();
        self.notify_worker();
        true
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn flush(&self) -> Result<FlushReport, BackgroundError> {
        let before = self.read_shared().flush_totals;
        let target = loop {
            if let Some(error) = self.cohorts.failure() {
                return Err(error);
            }
            let mut parts = self.write_all_partitions();
            let has_active = parts.iter().any(|p| !p.active.is_empty());
            if has_active && !self.cohorts.has_room() {
                drop(parts);
                // Recheck at the top. A writer can restart a failed job
                // between the wakeup and observing the failure.
                self.cohorts.wait_room(None, || false);
                continue;
            }
            break if has_active {
                self.freeze_cohort(&mut parts, false, false).unwrap().0
            } else {
                self.cohorts.current_epoch()
            };
        };
        while !self.cohorts.wait_released(target) {
            if let Some(error) = self.cohorts.failure() {
                return Err(error);
            }
        }
        if let Some(error) = self.cohorts.failure() {
            return Err(error);
        }
        Ok(self.read_shared().flush_totals.since(before))
    }

    /// Freezes every non-empty active table and starts its oldest frozen cohort. Returns `None` if there is nothing to flush.
    #[cfg(test)]
    fn begin_flush(&self) -> Option<FlushJob<'_>> {
        if self.waves.is_some() {
            return None;
        }
        let serial = self.serialize_flush();
        self.wait_for_progress(Hold::Stop).unwrap();
        let mut parts = self.write_all_partitions();
        let claim = self
            .freeze_cohort(&mut parts, false, true)
            .and_then(|(_, claim)| claim)
            .or_else(|| self.cohorts.claim(u64::MAX, false))?;
        let shared = self.read_shared();
        let job = FlushJob::new(self, serial, claim, &shared, false);
        drop(shared);
        drop(parts);
        Some(job)
    }

    fn compact(
        &self,
        options: CompactionPolicy,
        workspace: &mut MergeWorkspace,
    ) -> Result<Option<CompactionReport>, CompactionError> {
        self.compact_before(options, workspace, None, || Ok(()))
    }

    fn quiet_tail_min(&self) -> usize {
        self.memtable_budget.div_ceil(QUIET_TAIL_DIVISOR)
    }

    /// Approximate active memtable charge across all partitions, plus its
    /// maximum unreported slack. Must be called without holding partition or
    /// pool locks.
    pub(super) fn active_charged_approx(&self) -> (usize, usize) {
        if self.partitions.len() == 1 {
            (self.read_partition_at(0).active.memory().charged, 0)
        } else {
            (
                self.writes.active_charged.load(Ordering::Acquire),
                self.active_charge_step
                    .saturating_mul(self.partitions.len()),
            )
        }
    }

    fn quiet_tail_ready_parts<G: std::ops::Deref<Target = PartState>>(&self, parts: &[G]) -> bool {
        let total: usize = parts.iter().fold(0usize, |sum, p| {
            sum.saturating_add(p.active.memory().charged)
        });
        total >= self.quiet_tail_min()
    }

    fn crossed_quiet_tail(&self, before: usize, after: usize) {
        let min = self.quiet_tail_min();
        if let Some(pool) = &self.waves {
            if after >= min && !pool.tail_armed() && !self.cohorts.has_frozen() {
                pool.arm_tail(self.current_seq(), after);
            }
            return;
        }
        if before < min
            && after >= min
            && !self.cohorts.has_frozen()
            && let Some(signal) = &self.background
        {
            signal.arm_quiet_if_idle(self.write_activity(&self.read_shared()));
        }
    }

    fn idle_activity(&self) -> Option<WriteActivity> {
        let parts = self.read_all_partitions();
        let shared = self.read_shared();
        (!self.cohorts.has_frozen()
            && (shared.level0_flushes != 0 || self.quiet_tail_ready_parts(&parts)))
        .then(|| self.write_activity(&shared))
    }

    /// Freezes and flushes a large active-memtable tail before a quiet settle,
    /// using the normal flush path and serialization outside the locks.
    /// Returns the activity for the settle that follows, or `None` if writes
    /// or frozen tables intervened.
    fn flush_quiet_tail(&self, activity: WriteActivity) -> Option<WriteActivity> {
        let ready = |parts: &[&PartState], shared: &SharedState| {
            if self.cohorts.has_frozen() || activity != self.write_activity(shared) {
                Err(None)
            } else if !self.quiet_tail_ready_parts(parts)
                || shared.level0_flushes >= self.level0_stop()
            {
                Err(Some(activity))
            } else {
                Ok(())
            }
        };
        {
            let parts = self.read_all_partitions();
            let refs: Vec<&PartState> = parts.iter().map(|p| &**p).collect();
            if let Err(early) = ready(&refs, &self.read_shared()) {
                return early;
            }
        }
        let serial = self.serialize_flush();
        let mut parts = self.write_all_partitions();
        let shared = self.read_shared();
        let refs: Vec<&PartState> = parts.iter().map(|p| &**p).collect();
        if let Err(early) = ready(&refs, &shared) {
            return early;
        }
        if !self.cohorts.has_room() {
            return None;
        }
        let (_, claim) = self.freeze_cohort(&mut parts, true, true)?;
        let claim = claim.expect("just froze quiet tail");
        let job = FlushJob::new(self, serial, claim, &shared, true);
        drop((shared, parts));
        #[cfg(test)]
        if let Some(hook) = { self.before_flush_build.lock().unwrap().take() } {
            hook();
        }
        job.build().publish_quiet();
        Some(WriteActivity {
            flushes: activity.flushes + 1,
            ..activity
        })
    }

    #[cfg(any(test, feature = "diagnostics"))]
    fn compact_when(
        &self,
        options: CompactionPolicy,
        workspace: &mut MergeWorkspace,
        quiet: Option<WriteActivity>,
    ) -> Result<Option<CompactionReport>, CompactionError> {
        self.compact_before(options, workspace, quiet, || Ok(()))
    }

    /// Compacts, calling `before` once a step that builds runs
    /// is chosen, before it builds them. The step runs whatever `before`
    /// returns; an error it returns is reported after the step.
    fn compact_before(
        &self,
        options: CompactionPolicy,
        workspace: &mut MergeWorkspace,
        quiet: Option<WriteActivity>,
        before: impl FnOnce() -> Result<(), CompactionError>,
    ) -> Result<Option<CompactionReport>, CompactionError> {
        #[cfg(test)]
        if self.fail_compaction.load(Ordering::SeqCst) {
            return Err(CompactionError::Stale);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        let forced = options.reclaim || quiet.is_some();
        let begun = self.begin_compaction(options, quiet)?;
        #[cfg(any(test, feature = "diagnostics"))]
        let (tail, neighbours) = match &begun {
            Some(Begun::Job(job)) => (job.tail, job.cuts.single),
            _ => (false, false),
        };
        let report = match begun {
            Some(Begun::Job(job)) => {
                let waited = before();
                let report = job.execute(workspace)?;
                waited?;
                Some(report)
            }
            Some(Begun::Done(report)) => Some(report),
            None => None,
        };
        #[cfg(any(test, feature = "diagnostics"))]
        if let Some(report) = &report {
            let p = &self.resources;
            let bytes = report.output_bytes as u64;
            if forced {
                p.forced_compaction_bytes
                    .fetch_add(bytes, Ordering::Relaxed);
            } else if tail {
                p.tail_compaction_bytes.fetch_add(bytes, Ordering::Relaxed);
            }
            p.neighbour_merges
                .fetch_add(u64::from(neighbours), Ordering::Relaxed);
        }
        Ok(report)
    }

    /// The keyspace compaction serves next, after adding the levels each
    /// keyspace's size calls for: the highest [`levels::Score`], or under
    /// reclaim the most reclaimable bytes among keyspaces with work. When
    /// quiet, keyspaces with any level-0 runs are eligible below every
    /// ordinary score. Ties rotate in keyspace ID order.
    fn choose_keyspace(
        state: &mut SharedState,
        fit: &Fit,
        reclaim: bool,
        quiet: bool,
    ) -> Option<(u32, bool)> {
        let cursor = state.compaction_cursor;
        // IDs after the cursor first, then the rest: a key that wraps.
        let mut best = None;
        for (&id, space) in &mut state.keyspaces {
            let turn = (id <= cursor, id);
            let rank = if reclaim {
                space.levels.commit_flush_bytes(None);
                space.levels.insert_levels(fit, None);
                if matches!(space.levels.plan_reclaim(fit), Plan::Idle) {
                    continue;
                }
                (
                    Some(levels::Score::default()),
                    space.levels.reclaimable_bytes(),
                )
            } else {
                space.levels.prepare_cascade(fit);
                let score = space.levels.score(fit);
                if score.is_none() && !(quiet && space.levels.has_level0()) {
                    continue;
                }
                (score, 0)
            };
            let better = best
                .as_ref()
                .is_none_or(|(first, top)| rank > *top || rank == *top && turn < *first);
            if better {
                best = Some((turn, rank));
            }
        }
        let ((_, id), (score, _)) = best?;
        state.compaction_cursor = id;
        Some((id, score.is_none()))
    }

    /// Chooses the next step from the levels, under the exclusive lock
    /// briefly, so that level insertions and moves, which change only
    /// levels, are done in the same section. Selection reads metadata only:
    /// level sizes, key ranges by binary search and the runs of level 0.
    fn begin_compaction(
        &self,
        options: CompactionPolicy,
        quiet: Option<WriteActivity>,
    ) -> Result<Option<Begun<'_>>, CompactionError> {
        #[cfg(test)]
        {
            let hook = self.before_compaction_begin.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        // As for flushing, this mutex guards no data.
        let serial = self.lock_compacting();
        #[cfg(test)]
        if self
            .panic_step
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            panic!("injected compaction failure");
        }
        let mut state = if let Some(activity) = quiet {
            let shared = self.write_shared();
            // Pending flushes can join the same ranges when they publish.
            if self.cohorts.has_frozen() || activity != self.write_activity(&shared) {
                return Ok(None);
            }
            shared
        } else {
            self.write_shared()
        };
        let fit = options.fit(self.target_run_len, self.level0_stop());
        let Some((keyspace, residue)) =
            Self::choose_keyspace(&mut state, &fit, options.reclaim, quiet.is_some())
        else {
            return Ok(None);
        };
        let space = state.space_mut(keyspace);
        if residue {
            // A quiet period promotes the remaining tickets as one generation.
            space.levels.request_tail(levels::Tail::Promote);
            space.levels.prepare_cascade(&fit);
        }
        let plan = if options.reclaim {
            space.levels.abandon_cascade();
            space.levels.plan_reclaim(&fit)
        } else {
            space.levels.plan(&fit)
        };
        // A reclaim step has no cascade, so it merges every level-0 flush.
        let cutoff = space.levels.cascade_end();
        #[cfg(any(test, feature = "diagnostics"))]
        let tail = space.levels.cascade_tail().is_some();
        let mut source_count = 0;
        let mut copy_forward_dests = false;
        #[cfg(test)]
        let kind = match &plan {
            Plan::Neighbours { .. } => CompactionKind::Neighbours,
            _ => CompactionKind::Merge,
        };
        let (level, inputs, dest, mut cuts, cursor) = match plan {
            Plan::Idle => return Ok(None),
            Plan::Move { level, run } => {
                #[cfg(test)]
                let trace_input = space.levels.run_identities(std::slice::from_ref(&run));
                if space.levels.move_down(level, &run).is_err() {
                    return Err(CompactionError::Stale);
                }
                if cfg!(any(test, debug_assertions)) {
                    space.levels.check(&space.runs);
                }
                state.relabeled(
                    keyspace,
                    &self.gates.level0_flushes,
                    &self.gates.dir_version,
                );
                drop(state);
                #[cfg(test)]
                if let Some(hook) = self.on_compaction_step.lock().unwrap().clone() {
                    hook(CompactionStepTrace {
                        keyspace,
                        level,
                        kind: CompactionKind::Move,
                        inputs: trace_input,
                        outputs: vec![run],
                        output_bytes: 0,
                        cuts: Vec::new(),
                    });
                }
                return Ok(Some(Begun::Done(CompactionReport {
                    #[cfg(test)]
                    kind: CompactionKind::Move,
                    #[cfg(test)]
                    level,
                    ..CompactionReport::default()
                })));
            }
            Plan::Merge {
                level,
                sources,
                dests,
                below,
            } => {
                let cursor =
                    (level > 0).then(|| sources[0].run.key_range().expect(NOT_EMPTY).max.to_vec());
                let cuts = OutputCuts {
                    overlapped: below,
                    // A run reaching `level_ratio` runs below has crossed the
                    // starts of all but the first.
                    max_overlapped: self.level_ratio - 1,
                    ..OutputCuts::default()
                };
                if level == 0 {
                    source_count = sources.len();
                }
                let overlaps = sources.iter().any(|s| {
                    let sr = s.run.key_range().expect(NOT_EMPTY);
                    dests.iter().any(|d| {
                        let dr = d.run.key_range().expect(NOT_EMPTY);
                        sr.min <= dr.max && dr.min <= sr.max
                    })
                });
                copy_forward_dests = overlaps
                    || dests
                        .iter()
                        .any(|d| d.run.logical_len() >= crate::run::SEGMENT_RAW_LEN);
                let inputs = sources.into_iter().chain(dests).collect();
                let dest = Dest::Level(level + 1);
                (level, inputs, dest, cuts, cursor)
            }
            Plan::Tail { sources } => (0, sources, Dest::Level(0), OutputCuts::default(), None),
            Plan::Clean { level, run } => (
                level,
                vec![run],
                Dest::Level(level),
                OutputCuts::default(),
                None,
            ),
            Plan::Neighbours { level, runs } => {
                let cuts = OutputCuts {
                    single: true,
                    ..OutputCuts::default()
                };
                (level, runs, Dest::Level(level), cuts, None)
            }
        };
        let space = state.space_mut(keyspace);
        let live = Arc::clone(&space.live);
        cuts.omit_filter = matches!(dest, Dest::Level(level) if level == space.levels.depth());
        cuts.prefix_filter = space.prefix_filter();
        cuts.dictionaries = Some(space.dictionaries.clone());
        let others = Self::others(space, &inputs);
        // Output into the bottom level erases the sequences no unselected
        // run can contest; `build` decides record by record. Snapshots and
        // checkpoints keep the directories, and so the runs, they started from.
        let zero_seq = matches!(dest, Dest::Level(level) if level == space.levels.depth());
        let estimated_run_bytes = match dest {
            Dest::Level(level) => space.levels.level_segment(level, &fit, cutoff),
            #[cfg(test)]
            _ => space.levels.segment(&fit, cutoff),
        };
        #[cfg(test)]
        let trace_inputs = space.levels.run_identities(&inputs);
        drop(state);
        Ok(Some(Begun::Job(Box::new(CompactionJob {
            engine: self,
            _serial: serial,
            keyspace,
            live,
            inputs,
            others,
            options,
            #[cfg(test)]
            kind,
            level,
            dest,
            zero_seq,
            cuts,
            cursor,
            estimated_run_bytes,
            source_count,
            #[cfg(feature = "diagnostics")]
            activity: Arc::default(),
            copy_forward_dests,
            #[cfg(any(test, feature = "diagnostics"))]
            tail,
            #[cfg(test)]
            trace_inputs,
            #[cfg(test)]
            trace_outputs: Mutex::new(Vec::new()),
            #[cfg(test)]
            trace_cuts: Mutex::new(Vec::new()),
        }))))
    }

    /// Begins the next compaction that reads and writes, taking any moves
    /// before it: for tests that stage one merge.
    #[cfg(test)]
    fn begin_job(
        &self,
        options: CompactionPolicy,
    ) -> Result<Option<CompactionJob<'_>>, CompactionError> {
        loop {
            match self.begin_compaction(options, None)? {
                Some(Begun::Job(mut job)) => {
                    job._serial.detach_order();
                    return Ok(Some(*job));
                }
                Some(Begun::Done(_)) => {}
                None => return Ok(None),
            }
        }
    }

    /// The runs of `space` outside `inputs` that overlap their span and may
    /// hold records as old as any input's, for the tombstone and erasure rules.
    fn others(space: &KeyspaceState, inputs: &[SharedRun]) -> Vec<SharedRun> {
        let ranges = inputs
            .iter()
            .map(|run| run.run.key_range().expect(NOT_EMPTY));
        let min = ranges.clone().map(|range| range.min).min();
        let max = ranges.map(|range| range.max).max();
        let newest = inputs.iter().map(|run| run.run.max_seq()).max();
        match (min, max) {
            (Some(min), Some(max)) => space.levels.others(inputs, min, max, newest),
            _ => Vec::new(),
        }
    }

    /// Begins a compaction of the runs `picks` names, by index into the run
    /// list of the one live keyspace, whatever their levels: the tests'
    /// arbitrary merges. The output goes into the deepest level of the
    /// inputs if it fits there, and otherwise into level 0 as a flush of its own.
    #[cfg(test)]
    fn begin_picked(
        &self,
        options: CompactionPolicy,
        picks: Vec<usize>,
    ) -> Result<CompactionJob<'_>, CompactionError> {
        let mut serial = self.lock_compacting();
        let state = self.write_shared();
        let keyspace = state.only_id();
        let space = state.only();
        let live = Arc::clone(&space.live);
        let inputs: Vec<SharedRun> = picks
            .iter()
            .map(|&index| Arc::clone(&space.runs[index]))
            .collect();
        let deepest = inputs
            .iter()
            .filter_map(|run| space.levels.level_of(run))
            .max()
            .unwrap_or(0);
        let others = Self::others(space, &inputs);
        let estimated_run_bytes = space
            .levels
            .segment(&options.fit(self.target_run_len, self.level0_stop()), None);
        drop(state);
        serial.detach_order();
        Ok(CompactionJob {
            engine: self,
            _serial: serial,
            keyspace,
            live,
            inputs,
            others,
            options,
            kind: CompactionKind::Merge,
            level: deepest,
            dest: Dest::Anywhere(deepest),
            zero_seq: false,
            cuts: OutputCuts::default(),
            cursor: None,
            estimated_run_bytes,
            source_count: 0,
            #[cfg(feature = "diagnostics")]
            activity: Arc::default(),
            copy_forward_dests: false,
            tail: false,
            trace_inputs: Vec::new(),
            trace_outputs: Mutex::new(Vec::new()),
            trace_cuts: Mutex::new(Vec::new()),
        })
    }

    /// Requests a complete compaction pass and waits for it: each keyspace's
    /// full generations of the level-0 tickets published so far are merged
    /// and cascaded, then the remaining tickets merge with each other only
    /// into one level-0 tail run. A training attempt may still be in
    /// flight.
    #[cfg(any(test, feature = "diagnostics"))]
    fn complete_compaction(&self) -> Result<(), BackgroundError> {
        if let Some(pool) = &self.waves {
            return pool.settle(self);
        }
        let Some(signal) = &self.background else {
            return Ok(());
        };
        // A poisoned state lock is the worker's to report.
        if !self.shared.is_poisoned() {
            for space in self.write_shared().keyspaces.values_mut() {
                space.levels.request_tail(levels::Tail::Level0);
            }
        }
        signal.wait()
    }

    /// Asks the worker, if any, to look for eligible compactions.
    fn notify_worker(&self) {
        if let Some(signal) = &self.background {
            signal.request();
        }
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn stats(&self) -> EngineStats {
        let parts = self.read_all_partitions();
        let shared = self.read_shared();
        let mut retained = shared.retained();
        // Catalog backings remain charged in Runs until final drop.
        // Classify pins for reporting without charging the ledger twice.
        let pins = self
            .waves
            .as_ref()
            .map_or_else(Retained::default, |pool| pool.retained());
        retained.sources += pins.sources;
        retained.run_bytes += pins.run_bytes;
        retained.held_bytes += pins.held_bytes;
        let usage = self.usage_stats(&shared);
        let (spaces, dictionaries) = self.keyspace_stats_in(&shared);
        let sum = |field: fn(&KeyspaceDetail) -> usize| spaces.iter().map(field).sum::<usize>();
        let most =
            |field: fn(&KeyspaceDetail) -> usize| spaces.iter().map(field).max().unwrap_or(0);
        let sum_usage = |a: MemoryUsage, b: MemoryUsage| MemoryUsage {
            payload: a.payload + b.payload,
            arena_bytes: a.arena_bytes + b.arena_bytes,
            charged: a.charged + b.charged,
            budget: a.budget + b.budget,
        };
        let active = parts.iter().fold(
            MemoryUsage {
                budget: self.memtable_budget,
                ..MemoryUsage::default()
            },
            |acc, part| MemoryUsage {
                budget: acc.budget,
                ..sum_usage(acc, part.active.memory())
            },
        );
        let visible = self.cohorts.visible();
        let mut frozen_tables = 0usize;
        let frozen = visible
            .iter()
            .flat_map(|c| c.tables())
            .map(|t| {
                frozen_tables += 1;
                t.memory()
            })
            .reduce(sum_usage);

        EngineStats {
            build: self.chunks.counters(),
            filter_bytes: sum(|space| space.filter_bytes),
            index_bytes: sum(|space| space.index_bytes),
            chunk_bytes_held: sum(|space| space.chunk_bytes_held),
            block_bytes_live: sum(|space| space.block_bytes_live),
            used: usage.used,
            memory_limit: self.memory_limit,
            memtable_bytes: usage.memtables,
            snapshot_bytes: usage.snapshots + pins.bytes,
            pool_unaccounted_bytes: usage.pool_unaccounted,
            build_output_bytes: usage.build_output,
            build_workspace_bytes: usage.build_workspace,
            directory_bytes: usage.directory,
            reader_bytes: usage.readers,
            pool_reserve_bytes: usage.pool_reserve,
            pool_in_use_bytes: usage.pool_in_use,
            pool_reserve_limit: usage.pool_cap,
            last_seq: self.current_seq(),
            active,
            frozen,
            frozen_tables,
            runs: sum(|space| space.runs),
            run_bytes: if self.waves.is_some() {
                sum(|space| space.run_bytes)
            } else {
                shared.run_bytes + dictionaries
            },
            held_bytes: if self.waves.is_some() {
                sum(|s| s.held_bytes)
            } else {
                shared.held_bytes
            } + usage.dictionaries.saturating_sub(dictionaries),
            max_overlap: most(|space| space.max_overlap),
            snapshots: Arc::strong_count(&self.snapshots) - 1,
            retained_sources: retained.sources,
            retained_bytes: usage.snapshots + pins.bytes,
            retained_run_bytes: retained.run_bytes,
            retained_held_bytes: retained.held_bytes,
            level0_flushes: if self.waves.is_some() {
                most(|space| space.level0_flushes)
            } else {
                shared.level0_flushes
            },
            level0_runs: sum(|space| space.level0_runs),
            levels: most(|space| space.levels),
            partitions: self.partitions.len(),
            flushes: shared.flushes,
            flushed_bytes: shared.flushed_bytes,
            keyspaces: spaces.len(),
        }
    }

    /// Each live keyspace's runs and levels, in name order.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn keyspace_stats(&self) -> Vec<KeyspaceDetail> {
        self.keyspace_stats_in(&self.read_shared()).0
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn keyspace_stats_in(&self, state: &SharedState) -> (Vec<KeyspaceDetail>, usize) {
        // Stored dictionary bytes already occur in run_bytes. Subtract the
        // same set from the ledger, including older dictionaries retained
        // by a published file after training replaces the active one.
        let mut dictionaries = 0;
        let spaces = state
            .names
            .values()
            .map(|id| {
                let space = &state.keyspaces[id];
                if let Some(pic) = self.waves.as_ref().and_then(|p| p.picture(*id)) {
                    let bytes = pic.dictionary_storage(space);
                    dictionaries += bytes;
                    return pic.detail(space, bytes);
                }
                let physical: Vec<_> = physical_runs(&space.runs).collect();
                let bytes = space.dictionary_storage();
                dictionaries += bytes;
                KeyspaceDetail {
                    name: space.name.to_string(),
                    runs: space.runs.len(),
                    run_bytes: space.run_bytes + bytes,
                    held_bytes: space.held_bytes,
                    filter_bytes: (physical.iter())
                        .map(|run| run.run.filter_bytes() + run.run.prefix_filter_bytes())
                        .sum(),
                    index_bytes: physical.iter().map(|run| run.run.index_bytes()).sum(),
                    chunk_bytes_held: physical.iter().map(|run| run.run.chunk_capacity()).sum(),
                    block_bytes_live: physical.iter().map(|run| run.run.frame_bytes()).sum(),
                    max_overlap: deepest_overlap(&space.runs),
                    level0_flushes: space.levels.level0_flushes(),
                    level0_runs: space.levels.shape()[0].0,
                    levels: space.levels.depth(),
                }
            })
            .collect();
        (spaces, dictionaries)
    }

    fn storage(&self, id: u32, space: &KeyspaceState) -> (usize, usize, usize) {
        if let Some(pic) = self.waves.as_ref().and_then(|p| p.picture(id)) {
            let (runs, bytes, logical) = pic.storage();
            return (runs, bytes + pic.dictionary_storage(space), logical);
        }
        (
            space.runs.len(),
            space.run_bytes + space.dictionary_storage(),
            space.runs.backings.logical,
        )
    }

    fn read_partition_at(&self, slot: usize) -> PartReadGuard<'_> {
        self.read_partition_or(slot, || None::<()>)
            .continue_value()
            .unwrap()
    }

    fn read_partition_or<T>(
        &self,
        slot: usize,
        alternate: impl FnOnce() -> Option<T>,
    ) -> ControlFlow<T, PartReadGuard<'_>> {
        let locked = self.lock(lock_partition_level(slot), || {
            let part = self.partition_at(slot);
            // A free lock costs one addition to the thread's own stripe; the
            // clock and the shared wait total are for acquisitions that wait.
            #[cfg(any(test, feature = "diagnostics"))]
            self.resources.note_read_lock();
            #[cfg(any(test, feature = "diagnostics"))]
            let mut waiting = None;
            if part.waiting_writers.load(Ordering::Acquire) != 0 {
                #[cfg(any(test, feature = "diagnostics"))]
                {
                    waiting = Some(std::time::Instant::now());
                    self.resources.gate_waits.fetch_add(1, Ordering::Release);
                }
                drop(part.pass_gate());
            }
            let guard = match part.state.try_read() {
                Err(std::sync::TryLockError::WouldBlock) => {
                    #[cfg(any(test, feature = "diagnostics"))]
                    waiting.get_or_insert_with(std::time::Instant::now);
                    if let Some(answer) = alternate() {
                        #[cfg(any(test, feature = "diagnostics"))]
                        self.resources.note_read_wait(waiting);
                        return ControlFlow::Break(answer);
                    }
                    #[cfg(test)]
                    self.wide.notify(wide::Event::ReadBlocked);
                    self.wide
                        .with_waiting_reader(|| part.state.read())
                        .expect(LOCK)
                }
                result => result.expect(LOCK),
            };
            #[cfg(any(test, feature = "diagnostics"))]
            self.resources.note_read_wait(waiting);
            ControlFlow::Continue(LockedPart(guard))
        });
        ControlFlow::Continue(LockGuard {
            guard: locked.guard?,
            #[cfg(any(test, debug_assertions))]
            _order: locked._order,
        })
    }

    fn write_partition_at(&self, slot: usize) -> PartWriteGuard<'_> {
        struct WaitingWriter<'a>(&'a AtomicUsize);
        impl Drop for WaitingWriter<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Release);
            }
        }
        self.lock(lock_partition_level(slot), || {
            let part = self.partition_at(slot);
            #[cfg(any(test, feature = "diagnostics"))]
            let start = std::time::Instant::now();
            shared_writes::note(Scope::Partition, 2);
            part.waiting_writers.fetch_add(1, Ordering::AcqRel);
            let _waiting = WaitingWriter(&part.waiting_writers);
            let _gate = part.pass_gate();
            let guard = part.state.write().expect(LOCK);
            #[cfg(any(test, feature = "diagnostics"))]
            self.resources.note_write_lock(start);
            LockedPart(guard)
        })
    }

    fn read_partitions(&self, slots: &[usize]) -> Vec<PartReadGuard<'_>> {
        slots
            .iter()
            .map(|&slot| self.read_partition_at(slot))
            .collect()
    }

    fn write_partitions(&self, slots: &[usize]) -> Vec<PartWriteGuard<'_>> {
        slots
            .iter()
            .map(|&slot| self.write_partition_at(slot))
            .collect()
    }

    fn read_all_partitions(&self) -> Vec<PartReadGuard<'_>> {
        (0..self.partitions.len())
            .map(|slot| self.read_partition_at(slot))
            .collect()
    }

    fn write_all_partitions(&self) -> Vec<PartWriteGuard<'_>> {
        (0..self.partitions.len())
            .map(|slot| self.write_partition_at(slot))
            .collect()
    }

    #[cfg(test)]
    fn read_partition(&self) -> PartReadGuard<'_> {
        self.read_partition_at(0)
    }

    fn read_shared(&self) -> SharedReadGuard<'_> {
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources
            .catalog_read_locks
            .fetch_add(1, Ordering::Relaxed);
        self.lock(LOCK_SHARED, || self.shared.read().expect(LOCK))
    }

    fn write_shared(&self) -> SharedWriteGuard<'_> {
        self.lock(LOCK_SHARED, || {
            #[cfg(test)]
            struct SharedWaiter<'a>(&'a AtomicUsize);
            #[cfg(test)]
            impl Drop for SharedWaiter<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::Release);
                }
            }
            #[cfg(test)]
            let _waiter = {
                self.shared_waiters.fetch_add(1, Ordering::AcqRel);
                SharedWaiter(&self.shared_waiters)
            };
            self.shared.write().expect(LOCK)
        })
    }

    #[cfg(test)]
    fn read_state(&self) -> SharedReadGuard<'_> {
        self.read_shared()
    }

    #[cfg(test)]
    fn write_state(&self) -> SharedWriteGuard<'_> {
        self.write_shared()
    }
}

/// The exact maximum overlap, computed only for statistics and test oracles.
fn deepest_overlap<'a>(runs: impl IntoIterator<Item = &'a SharedRun>) -> usize {
    let bounds: Vec<(&[u8], bool)> = runs
        .into_iter()
        .flat_map(|run| {
            let range = run.run.key_range().expect(NOT_EMPTY);
            [(range.min, false), (range.max, true)]
        })
        .collect();
    overlap(bounds)
}

fn overlap(mut bounds: Vec<(&[u8], bool)>) -> usize {
    // At one key, starts sort before ends, since ranges include both bounds.
    bounds.sort_unstable();
    let (mut depth, mut deepest) = (0usize, 0);
    for (_, end) in bounds {
        if end {
            depth -= 1;
        } else {
            depth += 1;
            deepest = deepest.max(depth);
        }
    }
    deepest
}

const LOCK: &str = "a write section holding the state lock panicked";
/// At one update per nanosecond, 2^64 sequence numbers last 584 years.
const SEQUENCES: &str = "sequence numbers are exhausted";
/// Flushes publish only non-empty tables, and compaction builds a run only
/// once it has a record.
const NOT_EMPTY: &str = "published runs are not empty";

const WORKER: &str = "an engine with a worker has its signal";

/// Helpers for compaction correctness tests. Picks are indices into the
/// published runs, valid while nothing else changes them.
#[cfg(any(test, feature = "diagnostics"))]
impl Core {
    /// Performs one eager compaction step with the caller's workspace, or
    /// returns `None` if none is eligible.
    fn compact_step(
        &self,
        workspace: &mut MergeWorkspace,
    ) -> Result<Option<CompactionReport>, CompactionError> {
        self.compact_when(
            CompactionPolicy {
                max_overlap: 1,
                ..self.policy
            },
            workspace,
            None,
        )
    }
}

#[cfg(test)]
impl Engine {
    /// As [`Core::compact_step`].
    pub(crate) fn compact(
        &self,
        workspace: &mut MergeWorkspace,
    ) -> Result<Option<CompactionReport>, CompactionError> {
        self.core.compact_step(workspace)
    }

    /// Compacts `picks` through the engine job: the same tombstone
    /// rule, build and publication, with the output placed as
    /// [`Core::begin_picked`] says.
    pub(crate) fn compact_picked(
        &self,
        options: CompactionPolicy,
        picks: Vec<usize>,
        workspace: &mut MergeWorkspace,
    ) -> Result<CompactionReport, CompactionError> {
        self.core
            .begin_picked(options, picks)?
            .build(workspace)?
            .publish()
    }

    /// Changes the level-0 stop for backpressure correctness tests.
    pub(crate) fn set_level0_stop(&self, stop: usize) {
        self.core
            .gates
            .level0_stop
            .store(stop, std::sync::atomic::Ordering::Release);
    }

    /// Turns flush splitting on or off for correctness comparisons.
    pub(crate) fn set_split_flushes(&self, split: bool) {
        self.core.write_shared().split_flushes = split;
    }

    /// Replaces the largest run below level 0 of `keyspace` with a copy whose
    /// stored byte at half its length is inverted, as memory damaged after
    /// publication would read.
    pub(crate) fn damage_largest_run(&self, keyspace: &Keyspace) {
        if let Some(pool) = &self.core.waves {
            self.wait_for_compaction().unwrap();
            pool.damage_largest_run(keyspace.id());
            self.core.gates.dir_version.fetch_add(1, Ordering::Release);
            return;
        }
        let mut state = self.core.write_state();
        let space = state.space_mut(keyspace.id());
        let (level, clean) = space
            .levels
            .runs()
            .iter()
            .enumerate()
            .skip(1)
            .flat_map(|(level, runs)| runs.iter().map(move |run| (level, run.clone())))
            .max_by_key(|(_, run)| run.run.stored_len())
            .expect("a run below level 0");
        let damaged = clean.run.damaged_at(clean.run.stored_len() / 2);
        let damaged = published(vec![damaged]).next().unwrap();
        space
            .levels
            .replace(
                std::slice::from_ref(&clean),
                std::slice::from_ref(&damaged),
                levels::Dest::Level(level),
            )
            .unwrap();
        space.runs.remove_named(std::slice::from_ref(&clean));
        space.runs.extend([damaged]);
        state.published(
            [keyspace.id()],
            &self.core.gates.level0_flushes,
            &self.core.gates.dir_version,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic while holding the state lock poisons it. Closing takes no
    /// state lock, so it still stops the worker, reports the worker's own
    /// panic if the poison reached it, and releases the core.
    #[test]
    fn closing_with_a_poisoned_state_lock_still_releases_the_core() {
        for worker in [false, true] {
            let options = if worker { Options::default() } else { manual() };
            let engine = Engine::in_memory(options).unwrap();
            engine.ks().put(b"k", b"v").unwrap();
            std::thread::scope(|scope| {
                let poisoned = scope.spawn(|| {
                    let _state = engine.core.write_shared();
                    panic!("poison the state lock");
                });
                assert!(poisoned.join().is_err());
            });
            assert!(engine.core.shared.is_poisoned());
            let core = Arc::clone(&engine.core);
            if worker && core.waves.is_none() {
                // The worker's next compaction meets the poisoned lock and
                // panics; that panic is what closing reports.
                let error = engine.wait_for_compaction().unwrap_err();
                let crate::engine::BackgroundError::Panicked(message) = &error else {
                    panic!("{error:?}");
                };
                assert!(message.starts_with(crate::engine::LOCK), "{message}");
                let closed = engine.close().unwrap_err();
                assert_eq!(closed.kind(), ErrorKind::Background);
                assert!(closed.to_string().contains(message.as_str()), "{closed}");
            } else {
                engine.close().unwrap();
            }
            assert_eq!(Arc::strong_count(&core), 1);
            drop(core);
        }
    }

    /// The defaults without the background worker: these tests flush and
    /// compact by hand and count what each step leaves.
    /// One partition, so every key meets the partition these tests lock.
    fn manual() -> Options {
        Options {
            background_compaction: None,
            partitions: Some(1),
            ..Options::default()
        }
    }

    fn frozen_handle(engine: &Engine) -> Arc<FrozenMemtable> {
        let visible = engine.core.cohorts.visible();
        assert_eq!(visible.len(), 1);
        Arc::clone(visible[0].table(0).unwrap())
    }

    #[test]
    fn scans_reuse_reader_cursor_capacity_after_early_drop_and_source_release() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        ks.put(b"a", b"old").unwrap();
        ks.put(b"b", b"deleted").unwrap();
        let pause = engine.core.cohorts.pause_worker();
        assert_eq!(engine.core.freeze_if(|_| true), Some(true));
        ks.put(b"a", b"new").unwrap();
        ks.delete(b"b").unwrap();
        ks.put(b"c", b"live").unwrap();
        let snapshot = engine.snapshot();
        let mut reader = snapshot.reader();
        let mut scan = reader.range(&ks, ..);
        assert_eq!(scan.tables.len(), 2);
        assert_eq!(scan.next().unwrap().unwrap().1, b"new");
        drop(scan); // Leave another live key unread.
        let allocation = reader.buffers.scan_tables.allocation();
        for _ in 0..3 {
            let mut scan = reader.prefix(&ks, b"c");
            assert_eq!(scan.tables.len(), 1);
            assert_eq!(scan.next().unwrap().unwrap().1, b"live");
            assert!(scan.next().unwrap().is_none());
            assert_eq!(scan.tables.len(), 0);
        }
        let mut empty = reader.prefix(&ks, b"z");
        assert_eq!(empty.tables.len(), 0);
        assert!(empty.next().unwrap().is_none());
        drop(empty);
        drop(reader);
        drop(snapshot);
        drop(pause);
        engine.flush().unwrap();
        // No cursor or borrowed source survives in the pooled buffers.
        let mut reader = engine.reader();
        let mut scan = reader.range(&ks, ..);
        assert!(scan.next().unwrap().is_some());
        drop(scan);
        assert_eq!(reader.buffers.scan_tables.allocation(), allocation);
    }

    /// The writer-priority rule: from the moment a writer waits for the
    /// partition lock until it has it, the gate every reader must pass is closed.
    #[test]
    fn leveled_a_waiting_writer_holds_the_gate_until_it_has_the_lock() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        ks.put(b"k", b"old").unwrap();
        let held = engine.core.read_partition();
        let part = engine.core.partition();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| ks.put(b"k", b"new").unwrap());
            // The read lock keeps the writer waiting, so once it has the gate it
            // keeps it until the guard is dropped.
            crate::test_support::wait_until(|| {
                part.waiting_writers.load(Ordering::Acquire) == 1 && part.gate.try_lock().is_err()
            });
            let reader = scope.spawn(|| ks.get(b"k").unwrap());
            crate::test_support::wait_until(|| {
                engine.core.resources.gate_waits.load(Ordering::Acquire) == 1
            });
            assert!(part.gate.try_lock().is_err());
            assert!(!writer.is_finished());
            assert!(!reader.is_finished());
            drop(held);
            writer.join().unwrap();
            assert_eq!(reader.join().unwrap().as_deref(), Some(&b"new"[..]));
        });
        assert!(part.gate.try_lock().is_ok());
        assert_eq!(ks.get(b"k").unwrap().unwrap(), b"new");
    }

    /// A wait starts before the gate and ends when the lock is held: a writer
    /// kept out by a read guard and a reader kept at the gate behind it both
    /// wait at least as long as the guard is held after both are known to be
    /// waiting. A shared lock that is free at once adds no wait.
    #[test]
    fn leveled_lock_waits_are_timed_from_the_gate_until_the_lock_is_held() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        ks.put(b"k", b"old").unwrap();
        let p = &engine.core.resources;
        let load = |a: &std::sync::atomic::AtomicU64| a.load(Ordering::Acquire);
        let before = [&p.write_locks, &p.write_lock_wait_ns, &p.read_lock_wait_ns].map(load);
        let read_locks = p.read_locks();
        let held = engine.core.read_partition();
        assert_eq!(load(&p.read_lock_wait_ns), before[2]);
        let part = engine.core.partition();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| ks.put(b"k", b"new").unwrap());
            crate::test_support::wait_until(|| {
                part.waiting_writers.load(Ordering::Acquire) == 1 && part.gate.try_lock().is_err()
            });
            let gate_waits = load(&p.gate_waits);
            let reader = scope.spawn(|| ks.get(b"k").unwrap());
            crate::test_support::wait_until(|| load(&p.gate_waits) == gate_waits + 1);
            let waiting = std::time::Instant::now();
            let floor = std::time::Duration::from_millis(1);
            crate::test_support::wait_until(|| waiting.elapsed() >= floor);
            let held_for = waiting.elapsed();
            drop(held);
            writer.join().unwrap();
            assert_eq!(reader.join().unwrap().as_deref(), Some(&b"new"[..]));
            let at_least = u64::try_from(held_for.as_nanos()).unwrap();
            assert!(load(&p.write_lock_wait_ns) - before[1] >= at_least);
            assert!(load(&p.read_lock_wait_ns) - before[2] >= at_least);
        });
        assert!(load(&p.write_locks) > before[0]);
        // The guard held here is one shared acquisition, the reader another.
        assert!(p.read_locks() >= read_locks + 2);
    }

    #[test]
    fn snapshots_take_no_exclusive_lock_and_share_an_unchanged_table() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let extra = engine.keyspace("extra").unwrap();
        let write_locks = || engine.core.resources.write_locks.load(Ordering::Relaxed);
        let active = |snapshot: &Snapshot| snapshot.view.tables[0].clone();

        let before = write_locks();
        let empty = engine.snapshot();
        assert_eq!(write_locks(), before);
        drop(empty);

        ks.put(b"k1", b"v1").unwrap();
        extra.put(b"e1", b"ev1").unwrap();

        // Snapshots after a write take only the shared lock, also while
        // another shared holder is present, and share the unchanged table.
        let before = write_locks();
        let snap1 = engine.snapshot();
        let snap2 = engine.snapshot();
        let held_read = engine.core.partition().state.read().unwrap();
        let snap3 = engine.snapshot();
        drop(held_read);
        assert_eq!(write_locks(), before);
        assert!(active(&snap1).same(&active(&snap2)));
        assert!(active(&snap1).same(&active(&snap3)));
        assert_eq!(snap2.reader().get(&ks, b"k1").unwrap(), Some(&b"v1"[..]));
        assert_eq!(
            snap3.reader().get(&extra, b"e1").unwrap(),
            Some(&b"ev1"[..])
        );

        // Dropping a keyspace leaves the active table unchanged, so a shared
        // view of it still observes the updated directory.
        assert!(engine.drop_keyspace("extra").unwrap());
        // Hold `flushing` so the flush worker woken by `drop_keyspace` cannot
        // rotate the active table during the checks below.
        let _flushing = engine.core.serialize_flush();
        let snap_after_drop = engine.snapshot();
        assert!(active(&snap1).same(&active(&snap_after_drop)));
        assert_eq!(
            snap1.reader().get(&extra, b"e1").unwrap(),
            Some(&b"ev1"[..])
        );
        assert_eq!(
            snap_after_drop
                .reader()
                .get(&extra, b"e1")
                .unwrap_err()
                .kind(),
            ErrorKind::KeyspaceDropped
        );
        assert_eq!(
            snap_after_drop.reader().get(&ks, b"k1").unwrap(),
            Some(&b"v1"[..])
        );

        let snap4 = engine.snapshot();

        // A write makes the next snapshot a new view, shared until the next.
        ks.put(b"k2", b"v2").unwrap();
        let before = write_locks();
        let snap5 = engine.snapshot();
        let snap6 = engine.snapshot();
        assert_eq!(write_locks(), before);
        assert!(!active(&snap4).same(&active(&snap5)));
        assert!(active(&snap5).same(&active(&snap6)));
        assert_eq!(snap4.reader().get(&ks, b"k2").unwrap(), None);
        assert_eq!(snap5.reader().get(&ks, b"k2").unwrap(), Some(&b"v2"[..]));
        assert_eq!(snap6.reader().get(&ks, b"k2").unwrap(), Some(&b"v2"[..]));
        drop(_flushing);
    }

    #[test]
    fn leveled_publication_releases_every_engine_reference_to_the_frozen_table() {
        let engine = Engine::in_memory(manual()).unwrap();
        engine.ks().put(b"k", b"v").unwrap();
        let job = engine.core.begin_flush().unwrap();
        let held = frozen_handle(&engine);
        assert_eq!(Arc::strong_count(&held), 2);
        job.build().publish();
        assert_eq!(Arc::strong_count(&held), 1);
    }

    #[test]
    fn leveled_an_abandoned_flush_releases_only_its_own_reference() {
        let engine = Engine::in_memory(manual()).unwrap();
        let _pause = engine.core.cohorts.pause_worker();
        engine.ks().put(b"k", b"v").unwrap();
        let job = engine.core.begin_flush().unwrap();
        let cohort = Arc::clone(job.claim.cohort());
        let held = frozen_handle(&engine);
        assert_eq!(Arc::strong_count(&cohort), 4); // queue, visible snapshot, claim, this
        drop(job);
        assert_eq!(Arc::strong_count(&cohort), 3); // queue, visible snapshot, this
        assert_eq!(Arc::strong_count(&held), 2);
    }

    fn options(max_inputs: usize, max_input_bytes: usize) -> CompactionPolicy {
        CompactionPolicy {
            max_inputs,
            max_input_bytes,
            max_overlap: 1,
            ..CompactionPolicy::default()
        }
    }

    fn overlapping_runs(engine: &Engine) {
        for value in [&b"1"[..], b"2", b"3"] {
            engine.ks().put(b"a", value).unwrap();
            engine.ks().put(b"z", value).unwrap();
            engine.flush().unwrap();
        }
    }

    /// A lookup's value and the run blocks it decoded, through each read
    /// path that reaches the runs.
    fn read_counting(engine: &Engine, key: &[u8]) -> [(Option<Vec<u8>>, u64); 2] {
        let ks = engine.ks();
        let mut reader = engine.reader().unpooled();
        let got = reader.get(&ks, key).unwrap().map(<[u8]>::to_vec);
        let latest = (got, reader.counters().blocks_loaded);
        let snapshot = engine.snapshot();
        let mut reader = snapshot.reader().unpooled();
        let got = reader.get(&ks, key).unwrap().map(<[u8]>::to_vec);
        [latest, (got, reader.counters().blocks_loaded)]
    }

    #[test]
    fn leveled_a_lookup_decodes_only_the_newest_run_holding_the_key() {
        let engine = Engine::in_memory(manual()).unwrap();
        overlapping_runs(&engine);
        engine.ks().put(b"m", b"live").unwrap();
        engine.ks().delete(b"z").unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.engine_stats().max_overlap, 4);
        // "a" is in three runs, the newest decides; "z" is deleted in a
        // fourth; "m" is in one.
        for (key, expected) in [
            (&b"a"[..], Some(&b"3"[..])),
            (b"z", None),
            (b"m", Some(b"live")),
        ] {
            for (value, blocks) in read_counting(&engine, key) {
                assert_eq!(value.as_deref(), expected);
                assert_eq!(blocks, 1, "{key:?}");
            }
        }
        // A snapshot keeps the runs it saw, and still reads one block.
        let snapshot = engine.snapshot();
        engine.ks().put(b"a", b"4").unwrap();
        engine.flush().unwrap();
        let mut reader = snapshot.reader();
        let seen = reader.get(&engine.ks(), b"a").unwrap().unwrap().to_vec();
        assert_eq!((seen, reader.counters().blocks_loaded), (b"3".to_vec(), 1));
        assert_eq!(value(&engine, b"a").as_deref(), Some(&b"4"[..]));
    }

    /// A merge that leaves a newer level-0 run out leaves it over the
    /// output's range: here the output holds "j" and an older "k", and the
    /// run left out holds the newest "k", and reads decide by sequence.
    #[test]
    fn leveled_a_partial_compaction_leaves_interleaved_runs_that_read_correctly() {
        let engine = Engine::in_memory(manual()).unwrap();
        engine.ks().put(b"j", b"j1").unwrap();
        engine.ks().put(b"k", b"k1").unwrap();
        engine.flush().unwrap();
        engine.ks().put(b"j", b"j2").unwrap();
        engine.ks().put(b"k", b"k2").unwrap();
        for i in 0..200u32 {
            engine
                .ks()
                .put(format!("x{i:04}").as_bytes(), &[7; 64])
                .unwrap();
        }
        engine.flush().unwrap();
        engine.ks().put(b"k", b"k3").unwrap();
        engine.flush().unwrap();
        let before = engine.snapshot();

        let options = CompactionPolicy {
            max_overlap: 2,
            max_inputs: 2,
            ..CompactionPolicy::default()
        };
        let mut workspace = MergeWorkspace::new();
        // The oldest two overlapping tickets merge together into level 1,
        // leaving the newest ticket untouched in level 0.
        let report = engine
            .core
            .compact(options, &mut workspace)
            .unwrap()
            .unwrap();
        assert_eq!(report.kind, CompactionKind::Merge);
        assert_eq!((report.inputs, report.outputs), (2, 1));
        assert_eq!(engine.engine_stats().runs, 2);
        // "k": the newer run decides, before the output's older version.
        // "j": only the output's range holds it.
        for (value, blocks) in read_counting(&engine, b"k") {
            assert_eq!((value.as_deref(), blocks), (Some(&b"k3"[..]), 1));
        }
        for (value, blocks) in read_counting(&engine, b"j") {
            assert_eq!((value.as_deref(), blocks), (Some(&b"j2"[..]), 1));
        }
        for (key, expected) in [(&b"j"[..], &b"j2"[..]), (b"k", b"k3")] {
            assert_eq!(before.value(key).unwrap(), expected);
        }
    }

    /// Compactions are serialized, so in the engine nothing else removes a
    /// run. Publication still checks rather than resurrect a removed run's
    /// records.
    #[test]
    #[should_panic(expected = "compactions are serialized")]
    fn leveled_publication_checks_that_its_inputs_are_published() {
        let engine = Engine::in_memory(manual()).unwrap();
        overlapping_runs(&engine);
        let built = engine
            .core
            .begin_job(options(8, usize::MAX))
            .unwrap()
            .unwrap()
            .build(&mut MergeWorkspace::new())
            .unwrap();
        engine.core.write_state().only_mut().runs.remove(0);
        let _ = built.publish();
    }

    /// Building takes no lock: it completes while a waiting writer holds the
    /// gate that every reader must pass, which would block it forever if it
    /// tried to read the state. A failure shows as a hang, which the
    /// validation timeout stops.
    #[test]
    fn leveled_building_a_compaction_takes_no_lock() {
        let engine = Engine::in_memory(manual()).unwrap();
        overlapping_runs(&engine);
        let job = engine
            .core
            .begin_job(CompactionPolicy {
                max_overlap: 3,
                ..options(8, usize::MAX)
            })
            .unwrap()
            .unwrap();
        let ks = engine.ks();
        let (held, release) = (std::sync::Barrier::new(2), std::sync::Barrier::new(2));
        std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let guard = engine.core.read_partition();
                held.wait();
                release.wait();
                drop(guard);
            });
            held.wait();
            let writer = scope.spawn(|| ks.put(b"m", b"new").unwrap());
            while engine.core.partition().gate.try_lock().is_ok() {
                std::thread::yield_now();
            }
            let built = job.build(&mut MergeWorkspace::new()).unwrap();
            assert!(!writer.is_finished());
            release.wait();
            reader.join().unwrap();
            writer.join().unwrap();
            let report = built.publish().unwrap();
            assert_eq!((report.inputs, report.outputs), (3, 1));
        });
        assert_eq!(engine.engine_stats().runs, 1);
    }

    #[test]
    fn leveled_publication_frees_the_inputs_once_nothing_holds_them() {
        let engine = Engine::in_memory(manual()).unwrap();
        overlapping_runs(&engine);
        let inputs: Vec<SharedRun> = engine.core.read_state().only().runs.to_vec();
        let mut workspace = MergeWorkspace::new();
        while engine
            .core
            .compact(options(8, usize::MAX), &mut workspace)
            .unwrap()
            .is_some()
        {}
        assert_eq!(engine.engine_stats().runs, 1);
        crate::test_support::wait_until(|| inputs.iter().all(|run| Arc::strong_count(run) == 1));
        assert!(inputs.iter().all(|run| Arc::strong_count(run) == 1));
    }

    // Background compaction.

    use std::sync::Barrier;
    use std::sync::atomic::Ordering;

    fn background(max_overlap: usize) -> Options {
        Options {
            background_compaction: Some(CompactionPolicy {
                max_overlap,
                ..CompactionPolicy::default()
            }),
            ..manual()
        }
    }

    fn value(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
        engine.ks().get(key).unwrap()
    }

    /// Pauses the next compaction build after merging, until released.
    fn pause_after_build(engine: &Engine) -> (Arc<Barrier>, Arc<Barrier>) {
        let (built, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
        let (b, r) = (Arc::clone(&built), Arc::clone(&release));
        *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
            b.wait();
            r.wait();
        }));
        (built, release)
    }

    fn stop_requested(engine: &Core) -> bool {
        engine.background.as_ref().unwrap().stop_requested()
    }

    #[test]
    fn leveled_a_flush_wakes_the_worker_which_compacts_and_goes_idle() {
        let engine = Engine::in_memory(background(1)).unwrap();
        assert_eq!(engine.background_status().unwrap().passes, 0);
        overlapping_runs(&engine);
        engine.wait_for_compaction().unwrap();
        let status = engine.background_status().unwrap();
        assert!(status.running && !status.busy);
        assert!(status.compactions >= 1);
        assert!(status.passes <= 4, "{status:?}");
        assert_eq!(engine.engine_stats().runs, 1);
        assert_eq!(engine.engine_stats().max_overlap, 1);
        assert_eq!(value(&engine, b"a").unwrap(), b"3");
        // With nothing requested, the worker parks idle and runs no more passes.
        let core = Arc::clone(&engine.core);
        crate::test_support::wait_until(|| core.background.as_ref().unwrap().is_idle_parked());
        assert_eq!(engine.background_status().unwrap(), status);
        engine.close().unwrap();
        let stopped = core.background.as_ref().unwrap().status();
        assert!(!stopped.running && !stopped.busy);
        assert_eq!(stopped.passes, status.passes);
        assert_eq!(stopped.compactions, status.compactions);
    }

    /// Requests made while the worker cannot run count as one more pass.
    #[test]
    fn leveled_requests_coalesce_while_the_worker_is_busy() {
        let engine = Engine::in_memory(background(1)).unwrap();
        let slot = engine.core.compacting.lock().unwrap();
        for round in 0..10 {
            engine.ks().put(b"a", &[round]).unwrap();
            engine.ks().put(b"z", &[round]).unwrap();
            engine.flush().unwrap();
        }
        drop(slot);
        engine.wait_for_compaction().unwrap();
        let status = engine.background_status().unwrap();
        // Eleven requests: at most the pass held up by the slot, one for the
        // flushes after it started, and one for the wait. A worker that wakes
        // late serves them all in one.
        assert!((1..=3).contains(&status.passes), "{status:?}");
        assert_eq!(engine.engine_stats().runs, 1);
    }

    /// While the worker holds a built compaction, reads see the inputs and a
    /// flush publishes beside them; publication keeps the flushed run.
    #[test]
    fn leveled_reads_and_flushes_proceed_while_the_worker_compacts() {
        let engine = Engine::in_memory(background(2)).unwrap();
        let (built, release) = pause_after_build(&engine);
        overlapping_runs(&engine);
        built.wait();
        assert_eq!(engine.engine_stats().runs, 3);
        assert_eq!(value(&engine, b"z").unwrap(), b"3");
        engine.ks().delete(b"a").unwrap();
        engine.ks().put(b"m", b"new").unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.engine_stats().runs, 4);
        *engine.core.after_build.lock().unwrap() = None;
        release.wait();
        engine.wait_for_compaction().unwrap();

        assert_eq!(value(&engine, b"a"), None);
        assert_eq!(value(&engine, b"m").unwrap(), b"new");
        assert_eq!(value(&engine, b"z").unwrap(), b"3");
        assert!(engine.engine_stats().max_overlap <= 2);
    }

    #[test]
    fn dropping_an_idle_engine_joins_the_worker_and_frees_the_core() {
        let engine = Engine::in_memory(background(1)).unwrap();
        overlapping_runs(&engine);
        engine.wait_for_compaction().unwrap();
        // Engine, shared state, workers and this test.
        let core = Arc::clone(&engine.core);
        let workers = if core.waves.is_some() {
            core.background_threads
        } else {
            2
        };
        assert_eq!(Arc::strong_count(&core), 3 + workers);
        drop(engine);
        assert_eq!(Arc::strong_count(&core), 1);
        let status = core.waves.as_ref().map_or_else(
            || core.background.as_ref().unwrap().status(),
            |pool| pool.status(),
        );
        assert!(!status.running && status.panic.is_none());
    }

    /// Dropping the engine mid-compaction waits for that compaction, which is
    /// published, and starts no other.
    #[test]
    fn leveled_dropping_during_a_compaction_publishes_it_and_then_stops() {
        let engine = Engine::in_memory(background(3)).unwrap();
        let (built, release) = pause_after_build(&engine);
        // Held while the runs are flushed, so that one generation takes all.
        let slot = engine.core.compacting.lock().unwrap();
        overlapping_runs(&engine);
        drop(slot);
        built.wait();
        let core = Arc::clone(&engine.core);
        std::thread::scope(|scope| {
            let dropper = scope.spawn(move || drop(engine));
            while !stop_requested(&core) {
                std::thread::yield_now();
            }
            release.wait();
            dropper.join().unwrap();
        });
        assert_eq!(Arc::strong_count(&core), 1);
        let status = core.background.as_ref().unwrap().status();
        assert_eq!((status.running, status.compactions), (false, 1));
        assert_eq!(core.stats().runs, 1);
    }

    /// Closing waits for the compaction in progress, which is published,
    /// starts no other, reports success and releases the core; a snapshot
    /// taken before stays readable.
    #[test]
    fn leveled_closing_during_a_compaction_publishes_it_and_succeeds() {
        let engine = Engine::in_memory(background(3)).unwrap();
        let (built, release) = pause_after_build(&engine);
        let slot = engine.core.compacting.lock().unwrap();
        overlapping_runs(&engine);
        let snapshot = engine.snapshot();
        drop(slot);
        built.wait();
        let core = Arc::clone(&engine.core);
        std::thread::scope(|scope| {
            let closer = scope.spawn(move || engine.close());
            while !stop_requested(&core) {
                std::thread::yield_now();
            }
            assert!(!closer.is_finished());
            release.wait();
            closer.join().unwrap().unwrap();
        });
        assert_eq!(Arc::strong_count(&core), 1);
        let status = core.background.as_ref().unwrap().status();
        assert_eq!((status.running, status.compactions), (false, 1));
        assert_eq!(core.stats().runs, 1);
        assert_eq!(snapshot.value(b"a").unwrap(), b"3");
    }

    /// A worker that panicked is reported by `close` with its message, and
    /// the engine is released all the same; dropping one does not panic.
    #[test]
    fn leveled_closing_after_a_worker_panic_reports_it_and_releases_the_engine() {
        for close in [true, false] {
            let engine = Engine::in_memory(background(1)).unwrap();
            engine.core.panic_worker.store(true, Ordering::Relaxed);
            overlapping_runs(&engine);
            let panicked = Err(BackgroundError::Panicked("injected worker failure".into()));
            assert_eq!(engine.wait_for_compaction(), panicked);
            let core = Arc::clone(&engine.core);
            if close {
                let error = engine.close().unwrap_err();
                assert_eq!(error.kind(), ErrorKind::Background);
                assert!(
                    error.to_string().contains("injected worker failure"),
                    "{error}"
                );
            } else {
                drop(engine);
            }
            assert_eq!(Arc::strong_count(&core), 1);
        }
    }

    /// A worker that cannot start fails construction with the operating
    /// system's error and leaves nothing running; an engine without a worker
    /// never starts one, so it is unaffected.
    #[test]
    fn a_worker_that_cannot_start_fails_construction() {
        worker::tests::FAIL_SPAWN.with(|fail| fail.set(true));
        if !waves::enabled() {
            let engine = Engine::in_memory(manual()).unwrap();
            assert_eq!(engine.background_status(), None);
            drop(engine);
        }
        let refused = Engine::in_memory(Options {
            background_threads: 2,
            ..Options::default()
        })
        .map(drop);
        let Err(error) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(error.kind(), ErrorKind::Io);
        let source = std::error::Error::source(&error).unwrap();
        assert!(
            source.to_string().contains("injected spawn failure"),
            "{error}: {source}"
        );
        // The failure was injected once; the next engine starts its worker.
        let engine = Engine::in_memory(Options::default()).unwrap();
        assert!(engine.background_status().unwrap().running);
        engine.close().unwrap();
    }

    /// A panic stops the worker for good and is reported; the engine keeps
    /// working without it and is still dropped cleanly.
    #[test]
    fn leveled_a_panicked_worker_is_reported_and_the_engine_stays_usable() {
        let engine = Engine::in_memory(background(1)).unwrap();
        engine.core.panic_worker.store(true, Ordering::Relaxed);
        overlapping_runs(&engine);
        assert_eq!(
            engine.wait_for_compaction(),
            Err(BackgroundError::Panicked("injected worker failure".into()))
        );
        let status = engine.background_status().unwrap();
        assert!(!status.running);
        assert_eq!(status.panic.as_deref(), Some("injected worker failure"));

        engine.ks().put(b"k", b"v").unwrap();
        engine.flush().unwrap();
        assert_eq!(
            engine.wait_for_compaction(),
            Err(BackgroundError::Panicked("injected worker failure".into()))
        );
        engine
            .core
            .compact(options(8, usize::MAX), &mut MergeWorkspace::new())
            .unwrap()
            .unwrap();
        assert_eq!(value(&engine, b"k").unwrap(), b"v");
        let core = Arc::clone(&engine.core);
        drop(engine);
        assert_eq!(Arc::strong_count(&core), 1);
    }

    /// With the worker stopped by a panic, a writer at the level-0 stop
    /// compacts level 0 itself. If that fails too, the write returns the
    /// error, uses no sequence number, and a later write succeeds.
    #[test]
    fn leveled_a_failed_level0_compaction_after_a_worker_panic_fails_the_write() {
        let engine = Engine::in_memory(background(1)).unwrap();
        engine.core.panic_worker.store(true, Ordering::Relaxed);
        overlapping_runs(&engine);
        assert!(matches!(
            engine.wait_for_compaction(),
            Err(BackgroundError::Panicked(_))
        ));
        let stats = engine.engine_stats();
        assert!(stats.level0_flushes > 0);
        engine
            .core
            .gates
            .level0_stop
            .store(stats.level0_flushes, Ordering::Release);
        engine.core.fail_compaction.store(true, Ordering::SeqCst);
        let error = engine.ks().put(b"k", b"v").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption);
        assert_eq!(engine.engine_stats().last_seq, stats.last_seq);
        assert_eq!(value(&engine, b"k"), None);
        engine.core.fail_compaction.store(false, Ordering::SeqCst);
        engine.ks().put(b"k", b"v").unwrap();
        assert_eq!(value(&engine, b"k").as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn pooled_readers_trim_large_decoding_and_result_buffers() {
        let engine = Engine::in_memory(Options {
            memtable_size: 4 << 20,
            compression: Compression::Zstd,
            ..manual()
        })
        .unwrap();
        let ks = engine.ks();
        // A >1 MiB compressible value produces a >1 MiB decoded block.
        let big = vec![b'x'; (1 << 20) + 4096];
        ks.put(b"big", &big).unwrap();
        ks.put(b"small", b"tiny").unwrap();
        engine.flush().unwrap();

        {
            let mut reader = engine.reader();
            assert_eq!(reader.get(&ks, b"big").unwrap(), Some(big.as_slice()));
            assert!(reader.counters().capacity > (1 << 20));
            assert!(reader.value_buffer().1 > (1 << 20));

            let got = reader.multi_get(&ks, &[b"big"]).unwrap();
            assert_eq!(got[0], Some(big.as_slice()));
            drop(got);
            assert!(reader.buffers.multi.capacity() > (1 << 20));

            let mut scan = reader.range(&ks, ..);
            assert_eq!(scan.next().unwrap(), Some((&b"big"[..], big.as_slice())));
            drop(scan);
        }

        // The returned buffers must have trimmed every >1 MiB allocation.
        let mut reused = engine.reader();
        assert_eq!(reused.counters().capacity, 0);
        assert_eq!(reused.buffers.multi.capacity(), 0);
        assert_eq!(reused.value_buffer().1, 0);

        // Normal-sized buffers stay pooled across readers.
        assert_eq!(reused.get(&ks, b"small").unwrap(), Some(&b"tiny"[..]));
        let warm_cap = reused.counters().capacity;
        assert!(warm_cap > 0);
        drop(reused);
        let reused_again = engine.reader();
        assert_eq!(reused_again.counters().capacity, warm_cap);
    }

    #[test]
    fn debug_format_engine_does_not_block_or_double_panic() {
        let engine = Engine::in_memory(manual()).unwrap();
        let _ks = engine.ks();
        assert!(format!("{engine:?}").contains("test"));

        let guard = engine.core.write_state();
        assert!(format!("{engine:?}").contains("<locked>"));
        drop(guard);

        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = engine.core.write_state();
            panic!("poison state lock");
        }));
        assert!(format!("{engine:?}").contains("<poisoned>"));
    }

    #[test]
    fn concurrent_operations_obey_global_lock_order() {
        let dir = std::env::temp_dir().join(format!(
            "tessera-lock-order-{}-{:032x}",
            std::process::id(),
            checkpoint::new_run_id()
        ));
        let engine = Engine::open(
            &dir,
            Options {
                background_threads: 2,
                memtable_size: 4 << 10,
                target_run_len: 4 << 10,
                background_compaction: None,
                ..Options::default()
            },
        )
        .unwrap();
        let ks = engine.keyspace("main").unwrap();
        for round in 0..4u32 {
            let scratch = engine.keyspace(&format!("tmp-{round}")).unwrap();
            scratch.put(b"s", b"v").unwrap();
            for i in 0..3u32 {
                ks.put(format!("r{round}-{i}").as_bytes(), &[round as u8; 128])
                    .unwrap();
                ks.put(b"hot", format!("v{round}-{i}").as_bytes()).unwrap();
                engine.flush().unwrap();
            }
            ks.put(b"mem", format!("m{round}").as_bytes()).unwrap();

            let flush_paused = Arc::new(Barrier::new(2));
            let flush_release = Arc::new(Barrier::new(2));
            let (fp, fr) = (Arc::clone(&flush_paused), Arc::clone(&flush_release));
            *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
                fp.wait();
                fr.wait();
            }));

            let comp_paused = Arc::new(Barrier::new(2));
            let comp_release = Arc::new(Barrier::new(2));
            let (cp, cr) = (Arc::clone(&comp_paused), Arc::clone(&comp_release));
            let comp_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
                if !comp_fired.swap(true, Ordering::SeqCst) {
                    cp.wait();
                    cr.wait();
                }
            }));

            // Hold both `flushing` and `compacting` before releasing writers,
            // readers, scanners, snapshots, checkpoint and drop_keyspace together.
            let go = Arc::new(Barrier::new(7));
            std::thread::scope(|scope| {
                let e = &engine;
                let k = &ks;
                let flusher = scope.spawn(move || {
                    e.flush().unwrap();
                });
                let compactor = scope.spawn(move || {
                    if e.core.waves.is_some() {
                        e.wait_for_compaction().unwrap();
                        return;
                    }
                    let mut ws = MergeWorkspace::new();
                    while e.compact(&mut ws).unwrap().is_some() {}
                });
                flush_paused.wait();
                comp_paused.wait();

                let g = Arc::clone(&go);
                let checkpointer = scope.spawn(move || {
                    g.wait();
                    e.checkpoint().unwrap();
                });
                let g = Arc::clone(&go);
                let writer = scope.spawn(move || {
                    g.wait();
                    for i in 0..16u32 {
                        let key = format!("w{round}-{i}");
                        k.put(key.as_bytes(), b"written").unwrap();
                    }
                });
                let g = Arc::clone(&go);
                let getter = scope.spawn(move || {
                    g.wait();
                    let mut reader = e.reader();
                    for i in 0..16u32 {
                        let _ = reader.get(k, b"mem").unwrap();
                        let _ = reader.get(k, b"hot").unwrap();
                        let _ = reader
                            .get(k, format!("r{round}-{}", i % 3).as_bytes())
                            .unwrap();
                    }
                });
                let g = Arc::clone(&go);
                let scanner = scope.spawn(move || {
                    g.wait();
                    let mut reader = e.reader();
                    for _ in 0..4 {
                        let mut scan = reader.range(k, ..);
                        while scan.next().unwrap().is_some() {}
                    }
                });
                let g = Arc::clone(&go);
                let snapshotter = scope.spawn(move || {
                    g.wait();
                    for _ in 0..4 {
                        let snap = e.snapshot();
                        let mut reader = snap.reader();
                        assert!(reader.get(k, b"hot").unwrap().is_some());
                    }
                });
                let g = Arc::clone(&go);
                let dropper = scope.spawn(move || {
                    g.wait();
                    assert!(e.drop_keyspace(&format!("tmp-{round}")).unwrap());
                });

                go.wait();
                flush_release.wait();
                comp_release.wait();

                flusher.join().unwrap();
                compactor.join().unwrap();
                checkpointer.join().unwrap();
                writer.join().unwrap();
                getter.join().unwrap();
                scanner.join().unwrap();
                snapshotter.join().unwrap();
                dropper.join().unwrap();
            });
            *engine.core.after_build.lock().unwrap() = None;
            assert_eq!(ks.get(b"w0-0").unwrap().as_deref(), Some(&b"written"[..]));
        }
        drop(ks);
        engine.close().unwrap();
        let reopened = Engine::open(&dir, manual()).unwrap();
        assert!(
            reopened
                .keyspace("main")
                .unwrap()
                .get(b"hot")
                .unwrap()
                .is_some()
        );
        reopened.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn reader_created_before_flush_sees_flushed_data_after_frozen_is_gone() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.keyspace("ks").unwrap();
        ks.put(b"old", b"v0").unwrap();
        engine.flush().unwrap();

        // Warm the reader's directory cache before the second flush.
        let mut reader = engine.reader();
        assert_eq!(reader.get(&ks, b"old").unwrap(), Some(&b"v0"[..]));
        if engine.core.waves.is_none() {
            assert!(reader.has_cached_dirs());
        }

        ks.put(b"new", b"v1").unwrap();
        let published = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let (p, r) = (Arc::clone(&published), Arc::clone(&release));
        *engine.core.after_flush_publish.lock().unwrap() = Some(Arc::new(move || {
            p.wait();
            r.wait();
        }));
        std::thread::scope(|scope| {
            let flusher = scope.spawn(|| engine.flush().unwrap());
            published.wait();
            // Frozen tables are already removed, and the flusher has released
            // both locks; the pre-existing reader must refresh and see "new".
            assert!(!engine.core.cohorts.has_frozen());
            assert_eq!(reader.get(&ks, b"new").unwrap(), Some(&b"v1"[..]));
            assert_eq!(reader.get(&ks, b"old").unwrap(), Some(&b"v0"[..]));
            release.wait();
            flusher.join().unwrap();
        });
    }

    #[test]
    fn concurrent_gets_across_flush_compaction_and_drop_keyspace() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.keyspace("live").unwrap();
        let temp = engine.keyspace("dropme").unwrap();
        for i in 0..32u32 {
            let key = format!("k{i:02}");
            ks.put(key.as_bytes(), b"v1").unwrap();
            temp.put(key.as_bytes(), b"t1").unwrap();
        }
        engine.flush().unwrap();
        for i in 0..32u32 {
            let key = format!("k{i:02}");
            ks.put(key.as_bytes(), b"v2").unwrap();
        }

        // Pre-warm readers so each holds a cached pre-flush directory.
        let mut r1 = engine.reader();
        let mut r2 = engine.reader();
        assert_eq!(r1.get(&temp, b"k00").unwrap(), Some(&b"t1"[..]));
        assert_eq!(r2.get(&temp, b"k00").unwrap(), Some(&b"t1"[..]));

        // 1) Concurrent gets across flush publish.
        let paused = Arc::new(Barrier::new(2));
        let go = Arc::new(Barrier::new(3));
        let (p, g) = (Arc::clone(&paused), Arc::clone(&go));
        *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
            p.wait();
            g.wait();
        }));
        std::thread::scope(|scope| {
            let flusher = scope.spawn(|| engine.flush().unwrap());
            paused.wait();
            let reader_thread = scope.spawn(|| {
                go.wait();
                for _ in 0..8 {
                    for i in 0..32u32 {
                        let key = format!("k{i:02}");
                        assert_eq!(r1.get(&ks, key.as_bytes()).unwrap(), Some(&b"v2"[..]));
                    }
                }
            });
            go.wait();
            flusher.join().unwrap();
            reader_thread.join().unwrap();
        });

        // 2) Concurrent gets across compaction publish.
        let paused = Arc::new(Barrier::new(2));
        let go = Arc::new(Barrier::new(3));
        let (p, g) = (Arc::clone(&paused), Arc::clone(&go));
        let fired = Arc::new(AtomicBool::new(false));
        *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
            if !fired.swap(true, Ordering::SeqCst) {
                p.wait();
                g.wait();
            }
        }));
        std::thread::scope(|scope| {
            let compactor = scope.spawn(|| {
                if engine.core.waves.is_some() {
                    ks.put(b"k00", b"v2").unwrap();
                    engine.flush().unwrap();
                    engine.wait_for_compaction().unwrap();
                    return;
                }
                let mut ws = MergeWorkspace::new();
                while engine.compact(&mut ws).unwrap().is_some() {}
            });
            paused.wait();
            let reader_thread = scope.spawn(|| {
                go.wait();
                for _ in 0..8 {
                    for i in 0..32u32 {
                        let key = format!("k{i:02}");
                        assert_eq!(r1.get(&ks, key.as_bytes()).unwrap(), Some(&b"v2"[..]));
                    }
                }
            });
            go.wait();
            compactor.join().unwrap();
            reader_thread.join().unwrap();
        });
        *engine.core.after_build.lock().unwrap() = None;

        // 3) Concurrent gets across drop_keyspace and immediate KeyspaceDropped.
        let start = Arc::new(Barrier::new(2));
        std::thread::scope(|scope| {
            let reader_thread = scope.spawn(|| {
                start.wait();
                loop {
                    match r2.get(&temp, b"k00") {
                        Ok(Some(v)) => assert_eq!(v, b"t1"),
                        Ok(None) => panic!("live key must not vanish before KeyspaceDropped"),
                        Err(err) => {
                            assert_eq!(err.kind(), ErrorKind::KeyspaceDropped);
                            break;
                        }
                    }
                }
            });
            start.wait();
            assert!(engine.drop_keyspace("dropme").unwrap());
            reader_thread.join().unwrap();
        });
        // A reader holding the pre-drop cache sees KeyspaceDropped immediately.
        assert_eq!(
            r1.get(&temp, b"k00").unwrap_err().kind(),
            ErrorKind::KeyspaceDropped
        );
    }

    #[test]
    fn leveled_cached_reader_directories_release_retired_runs_on_refresh_or_drop() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.keyspace("ks").unwrap();
        for round in 0..3u8 {
            for i in 0..16u32 {
                ks.put(&i.to_be_bytes(), &[round; 64]).unwrap();
            }
            engine.flush().unwrap();
        }
        let mut r_refresh = engine.reader();
        let mut r_drop = engine.reader();
        assert_eq!(
            r_refresh.get(&ks, &0u32.to_be_bytes()).unwrap(),
            Some(&[2u8; 64][..])
        );
        assert_eq!(
            r_drop.get(&ks, &0u32.to_be_bytes()).unwrap(),
            Some(&[2u8; 64][..])
        );

        let mut ws = MergeWorkspace::new();
        while engine.compact(&mut ws).unwrap().is_some() {}

        // Compaction evicts stale cached directories from idle readers so
        // retired runs return to zero immediately without waiting for them.
        assert!(!r_refresh.has_cached_dirs());
        assert!(!r_drop.has_cached_dirs());
        assert_eq!(engine.engine_stats().retained_run_bytes, 0);
        assert_eq!(engine.engine_stats().retained_sources, 0);
        assert_eq!(engine.engine_stats().snapshot_bytes, 0);

        // Refreshing repopulates the cache with current runs; idle buffers keep
        // that registration and directory until the next retirement.
        assert_eq!(
            r_refresh.get(&ks, &0u32.to_be_bytes()).unwrap(),
            Some(&[2u8; 64][..])
        );
        assert!(r_refresh.has_cached_dirs());
        drop(r_drop);
        drop(r_refresh);
        let reused = engine.reader();
        assert!(reused.has_cached_dirs());
        assert_eq!(engine.engine_stats().retained_run_bytes, 0);
    }
}

#[cfg(test)]
mod subcompaction_tests;

#[cfg(test)]
#[path = "../tests/batch.rs"]
mod api_batch_tests;
#[cfg(test)]
#[path = "../tests/checkpoint.rs"]
mod api_checkpoint_tests;
#[cfg(test)]
#[path = "../tests/compaction.rs"]
mod api_compaction_tests;
#[cfg(test)]
#[path = "../tests/engine.rs"]
mod api_engine_tests;
#[cfg(test)]
#[path = "../tests/keyspaces.rs"]
mod api_keyspaces_tests;
#[cfg(test)]
#[path = "../tests/memory.rs"]
mod api_memory_tests;
#[cfg(test)]
#[path = "../tests/snapshot.rs"]
mod api_snapshot_tests;
#[cfg(test)]
#[path = "../tests/api.rs"]
mod api_tests;
