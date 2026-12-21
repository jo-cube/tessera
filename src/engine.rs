//! Partitioned writes, consistent reader pins and catalog publication.
//! Workers share the planner and build intervals outside engine locks.

mod batch;
mod catalog;
mod checkpoint;
mod cohorts;
mod commits;
mod compaction;
#[cfg(feature = "diagnostics")]
#[doc(hidden)]
pub mod diagnostics;
mod dictionaries;
mod error;
mod errors;
mod handle;
mod ingest;
mod keyspaces;
mod multi;
mod options;
mod write_queue;
use batch::{each, wide};
mod pages;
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
mod block_cache_tests;
#[cfg(test)]
mod drop_tests;
#[cfg(test)]
mod flush_ticket_tests;
#[cfg(test)]
mod partition_tests;
#[cfg(test)]
mod pins_tests;
#[cfg(test)]
mod record_cache_tests;
#[cfg(test)]
mod retirement_tests;

#[cfg(test)]
mod stress_tests;

pub use batch::WriteBatch;
#[cfg(feature = "diagnostics")]
use checkpoint::CheckpointReport;
use checkpoint::{CheckpointError, OpenError};
use compaction::CompactionError;
pub use error::{Error, ErrorKind, Result};
use errors::{UpdateError, WriteError};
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
use crate::run::{LiveRecord, LiveValue, ReadError};

use std::collections::BTreeMap;
use std::fmt;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use crate::block::{Record, Value, Version};
use crate::chunk::{ChunkPool, free_reserve};
use crate::memtable::{FrozenMemtable, Key, Memtable, TableView};
use crate::run::{
    BlockCache, Codec, Encoding, LogicalWorkspace, MAX_BLOCK_SIZE, Run, TARGET_BLOCK_COMPRESSED,
};

#[cfg(test)]
pub(crate) use keyspaces::segments_slice;
use keyspaces::{KeyPrefix, KeyspaceState, MAX_PREFIX_LEN};
pub use keyspaces::{KeyspaceOptions, PartitionKey, PrefixFilter};

type SharedRun = Arc<Published>;

/// A published run.
#[derive(Debug)]
struct Published {
    id: u128,
    checkpoint_crc: std::sync::OnceLock<u32>,
    run: Run<Vec<u8>>,
}

// Internal scheduling defaults. None is an admission/refusal limit.
const TARGET_RUN_LEN: usize = crate::memtable::TARGET_RUN_LEN; // 64 MiB logical input per run.
const BULK_INGEST_DIVISOR: usize = 2; // Sorted ingestion at half a memtable.
const COMPACTION_WORKSPACE_BYTES: usize = 64 << 20; // Parallel builder allowance.
/// Fraction of the memtable budget the active table must reach before a quiet
/// period flushes it. Below one eighth, the saving is under an eighth of one
/// memtable while promoting the flushed run can rewrite a full bottom run, so
/// a trickle of small writes never causes a rewrite every quiet period.
const QUIET_TAIL_DIVISOR: usize = 8;
/// Coarse step for rolling per-partition active memtable charges into the
/// shared rotation trigger, avoiding a shared atomic update per record.
const ACTIVE_CHARGE_STEP: usize = 64 << 10;

const LOCK_CHECKPOINTING: u16 = 1;
const LOCK_PARTITION_BASE: u16 = 4;
const LOCK_SHARED: u16 = u16::MAX;

fn lock_partition_level(slot: usize) -> u16 {
    LOCK_PARTITION_BASE + u16::try_from(slot).expect("partition index fits in u16")
}

/// Enforces `checkpointing → part[0] → … → part[K-1] → shared`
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

impl<G> LockGuard<G> {}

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
    live_ids: Arc<[u32]>,
    /// Sources removed from the state, kept track of until no snapshot holds
    /// them. A bounded sweep advances whenever a source is retired.
    retired: BTreeMap<u64, RetainedCredit>,
    retirement_next: u64,
    retirement_cursor: u64,
    /// Flushes published, and their stored bytes.
    flushes: u64,
    flushed_bytes: u64,
    flush_totals: FlushReport,
}

use crate::memtable::credit::RetainedCredit;

/// What snapshots alone keep.
#[derive(Clone, Copy, Default)]
struct Retained {
    sources: usize,
    bytes: usize,
    run_bytes: usize,
    held_bytes: usize,
}

impl SharedState {
    fn retire(&mut self, retired: RetainedCredit) {
        // The cursor owns pruning progress. An insertion never walks all
        // snapshot-pinned sources, nor reallocates a flat retirement vector.
        if self
            .retired
            .range(self.retirement_cursor..)
            .next()
            .is_none()
        {
            self.retirement_cursor = 0;
        }
        let mut checked = [None; 8];
        for (slot, (&id, retired)) in checked
            .iter_mut()
            .zip(self.retired.range(self.retirement_cursor..))
        {
            *slot = Some((id, !retired.is_alive()));
        }
        for (id, dead) in checked.into_iter().flatten() {
            self.retirement_cursor = id + 1;
            if dead {
                self.retired.remove(&id);
            }
        }
        if retired.is_alive() {
            let id = self.retirement_next;
            self.retirement_next = id
                .checked_add(1)
                .expect("retirement ordinals are exhausted");
            self.retired.insert(id, retired);
        }
    }

    /// Released sources still held, each counted once however many snapshots
    /// hold it.
    fn retained(&self) -> Retained {
        self.retired
            .values()
            .filter(|retired| retired.is_alive())
            .fold(Retained::default(), |sum, retired| Retained {
                sources: sum.sources + 1,
                bytes: sum.bytes + retired.bytes(),
                ..sum
            })
    }
}

/// A reader lends its cached pins to each read. Publication evicts idle pins.
#[repr(align(128))]
pub(super) struct ReaderCache {
    pins: Mutex<Option<pins::Pins>>,
    /// Private admission stripe for catalog reads. Only close waits on it.
    reading: Mutex<()>,
}

impl ReaderCache {
    #[cfg(test)]
    pub(super) fn is_populated(&self) -> bool {
        self.pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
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

/// Invalidates cached reader pins after a change of tables or files.
#[repr(align(128))]
struct Gates {
    dir_version: AtomicU64,
}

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
    /// Its lock word is written by every scan, snapshot and publication.
    shared: RwLock<SharedState>,
    /// Per-partition delta before updating `active_charged`.
    active_charge_step: usize,
    /// Active readers' directory caches, cleared after runs are retired.
    reader_caches: Mutex<Vec<Weak<ReaderCache>>>,
    background_threads: usize,
    /// Routes keys to partitions; see [`Options::partition_key`].
    partition_key: PartitionKey,
    /// Held by a checkpoint, so that checkpoints run one at a time.
    checkpointing: Mutex<()>,
    memtable_budget: usize,
    waves: Box<waves::Pool>,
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
    #[cfg(any(test, feature = "diagnostics"))]
    resources: resources::Progress,
    /// Writers that have waited at an ingest's gate.
    #[cfg(test)]
    ingest_gate_waits: std::sync::atomic::AtomicUsize,
    /// Runs between building a compaction and returning it.
    #[cfg(test)]
    after_build: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Runs before a get records what it read in the record cache.
    #[cfg(test)]
    before_record: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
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
    #[cfg(test)]
    after_multi_batch_partition: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    shared_waiters: std::sync::atomic::AtomicUsize,
    /// Leaves dictionary training to the test, which trains on its own
    /// thread when it chooses.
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
        #[cfg(test)]
        let (last_seq, target_run_len, bulk_ingest_min) = (
            options.last_seq,
            options.target_run_len,
            options
                .bulk_ingest_min
                .unwrap_or(options.memtable_size / BULK_INGEST_DIVISOR),
        );
        #[cfg(not(test))]
        let (last_seq, target_run_len, bulk_ingest_min) = (
            0,
            TARGET_RUN_LEN,
            options.memtable_size / BULK_INGEST_DIVISOR,
        );
        let partitions: Box<[Partition]> = (0..options.partition_count())
            .map(|slot| {
                let active =
                    Memtable::in_pool_slot(options.memtable_size, Some(last_seq), &chunks, slot);
                Partition::new(last_seq, active)
            })
            .collect();
        let ledger = Arc::clone(chunks.ledger());
        let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
        if options.memory_limit.is_none() {
            ledger.configure_limits(
                COMPACTION_WORKSPACE_BYTES.saturating_mul(options.background_threads),
                flush_reserve,
                None,
                0,
                free_reserve(None),
            );
        }
        let mut active_charge_step =
            ACTIVE_CHARGE_STEP.min((options.memtable_size / (partitions.len() * 16)).max(1));
        let (waves, tables) =
            waves::Pool::new(options, &chunks, partitions.len(), &mut active_charge_step);
        let core = Self {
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
                dir_version: AtomicU64::new(0),
            },
            active_charge_step,
            shared: RwLock::new(SharedState {
                keyspaces: BTreeMap::new(),
                names: BTreeMap::new(),
                next_keyspace: 0,
                live_ids: Arc::new([]),
                retired: BTreeMap::new(),
                retirement_next: 0,
                retirement_cursor: 0,
                flushes: 0,
                flushed_bytes: 0,
                flush_totals: FlushReport::default(),
            }),
            reader_caches: Mutex::new(Vec::new()),
            background_threads: options.background_threads,
            partition_key: options.partition_key,
            checkpointing: Mutex::new(()),
            memtable_budget: options.memtable_size,
            ingest_gate: ingest::GateSignal::new(),
            waves,
            cohorts: cohorts::CohortQueue::new(tables),
            bulk_ingest_min,
            target_run_len,
            encoding: options.compression.encoding(),
            target_block_compressed: options.block_size,
            snapshots: Arc::new(()),
            memory_limit: options.memory_limit,
            records: options
                .record_cache_bytes()
                .map(|bytes| records::RecordCache::new(bytes, &ledger)),
            blocks: options.block_cache_bytes().map(|bytes| {
                let max_block = crate::run::raw_block_cap(options.block_size);
                Arc::new(BlockCache::new(bytes, max_block, &ledger))
            }),
            #[cfg(any(test, feature = "diagnostics"))]
            resources: resources::Progress::default(),
            #[cfg(test)]
            ingest_gate_waits: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            after_build: Mutex::new(None),
            #[cfg(test)]
            before_record: Mutex::new(None),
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
            after_multi_batch_partition: Mutex::new(None),
            #[cfg(test)]
            shared_waiters: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            dictionary_window_min: std::sync::atomic::AtomicU64::new(dictionaries::WINDOW_MIN),
        };
        core.show_actives(&core.write_all_partitions());
        core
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
        } else {
            self.waves.check_writing(self)
        }
    }

    fn stop_writers(&self) {
        self.closing.store(true, Ordering::Release);
        self.wide.stop();
        for partition in &self.partitions {
            partition.write_queue.close();
        }
        self.ingest_gate.notify();
        self.cohorts.wake_writers();
        self.waves.wake_writers();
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
            let mut slot = cache.pins.lock().unwrap_or_else(PoisonError::into_inner);
            // A slower publisher can reach this cache after a newer
            // one. Leave newer pins in place.
            if slot.as_ref().is_some_and(|p| p.version < current) {
                let retired = slot.take();
                drop(slot);
                drop(retired);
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

    /// Keyspace "test"'s ID and live flag, creating it if needed.
    #[cfg(test)]
    fn test_keyspace(&self) -> (u32, Arc<AtomicBool>) {
        let mut shared = self.write_shared();
        let id = match shared.names.get("test") {
            Some(&id) => id,
            None => shared
                .create_keyspace("test", PrefixFilter::None, &self.gates.dir_version)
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

    fn rotation_budget(&self) -> usize {
        if let Some(limit) = self.memory_limit {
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
            if self.check_writing().is_err() {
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
                    return;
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

    pub(super) fn wait_for_cohort(&self, target: u64) -> Result<(), UpdateError> {
        while !self
            .cohorts
            .wait_released_until(target, || self.is_closing())
        {
            self.check_writing()?;
        }
        self.check_writing()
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
        let pool = &self.waves;
        self.show_actives(parts);
        pool.enqueue(self, self.cohorts.visible().last().unwrap().clone());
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
        shared_writes::note(Scope::Global, 1);
        self.commits
            .commit(parts.map(|(p, seq)| (&self.partitions[p].commits, seq)));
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
        let pool = &self.waves;
        let cache = self.reader_cache(cache_slot);
        let _open = cache.enter(shared)?;
        let pins = pins::Pins::take(self, pool, cache, keyspace, partition..partition + 1);
        if !live.load(Ordering::Acquire) {
            return Err(UpdateError::KeyspaceDropped.into());
        }
        let in_memory =
            (pins.tables(Some(partition)).iter()).find_map(|table| table.read(stored, &mut copy));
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
        Ok(result.map_err(ReadError::from)?.then_some(&value[..]))
    }

    fn snapshot(&self) -> View {
        pins::Pins::snapshot(self, &self.waves)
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
        if !shared.remove_keyspace(name, &self.gates.dir_version) {
            return false;
        }
        let retired = self.waves.remove(id);
        drop(shared);
        drop(_parts);
        drop(retired);
        if let Some(records) = &self.records {
            records.forget_prefix(KeyPrefix::new(id).as_bytes());
        }
        self.evict_reader_caches();
        self.ingest_gate.notify();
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

    fn crossed_quiet_tail(&self, _before: usize, after: usize) {
        let min = self.quiet_tail_min();
        let pool = &self.waves;
        if after >= min && !pool.tail_armed() && !self.cohorts.has_frozen() {
            pool.arm_tail(self.current_seq(), after);
        }
    }

    #[cfg(any(test, feature = "diagnostics"))]
    fn complete_compaction(&self) -> Result<(), BackgroundError> {
        self.waves.settle(self)
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn stats(&self) -> EngineStats {
        let parts = self.read_all_partitions();
        let shared = self.read_shared();
        let mut retained = shared.retained();
        // Catalog backings remain charged in Runs until final drop.
        // Classify pins for reporting without charging the ledger twice.
        let pins = self.waves.retained();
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
            run_bytes: sum(|s| s.run_bytes),
            held_bytes: sum(|s| s.held_bytes) + usage.dictionaries.saturating_sub(dictionaries),
            max_overlap: most(|space| space.max_overlap),
            snapshots: Arc::strong_count(&self.snapshots) - 1,
            retained_sources: retained.sources,
            retained_bytes: usage.snapshots + pins.bytes,
            retained_run_bytes: retained.run_bytes,
            retained_held_bytes: retained.held_bytes,
            level0_flushes: most(|s| s.level0_flushes),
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
                if let Some(pic) = self.waves.picture(*id) {
                    let bytes = pic.dictionary_storage(space);
                    dictionaries += bytes;
                    return pic.detail(space, bytes);
                }
                let bytes = space.dictionary_storage();
                dictionaries += bytes;
                KeyspaceDetail {
                    name: space.name.to_string(),
                    run_bytes: bytes,
                    levels: 1,
                    ..Default::default()
                }
            })
            .collect();
        (spaces, dictionaries)
    }

    fn storage(&self, id: u32, space: &KeyspaceState) -> (usize, usize, usize) {
        if let Some(pic) = self.waves.picture(id) {
            let (runs, bytes, logical) = pic.storage();
            return (runs, bytes + pic.dictionary_storage(space), logical);
        }
        (0, space.dictionary_storage(), 0)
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

#[cfg(test)]
impl Engine {
    pub(crate) fn damage_largest_run(&self, keyspace: &Keyspace) {
        let pool = &self.core.waves;
        self.wait_for_compaction().unwrap();
        pool.damage_largest_run(keyspace.id());
        self.core.gates.dir_version.fetch_add(1, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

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
            engine.close().unwrap();
            assert_eq!(Arc::strong_count(&core), 1);
            drop(core);
        }
    }

    /// One partition, so every key meets the partition these tests lock.
    fn manual() -> Options {
        Options {
            partitions: Some(1),
            ..Options::default()
        }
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
    }

    fn overlapping_runs(engine: &Engine) {
        for value in [&b"1"[..], b"2", b"3"] {
            engine.ks().put(b"a", value).unwrap();
            engine.ks().put(b"z", value).unwrap();
            engine.flush().unwrap();
        }
    }

    #[test]
    fn dropping_an_idle_engine_joins_the_worker_and_frees_the_core() {
        let engine = Engine::in_memory(manual()).unwrap();
        overlapping_runs(&engine);
        engine.wait_for_compaction().unwrap();
        // Engine, shared state, workers and this test.
        let core = Arc::clone(&engine.core);
        let workers = core.background_threads;
        assert_eq!(Arc::strong_count(&core), 3 + workers);
        drop(engine);
        assert_eq!(Arc::strong_count(&core), 1);
        let status = core.waves.status();
        assert!(!status.running && status.panic.is_none());
    }

    #[test]
    fn a_worker_that_cannot_start_fails_construction() {
        worker::tests::FAIL_SPAWN.with(|fail| fail.set(true));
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
                    e.wait_for_compaction().unwrap();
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
                ks.put(b"k00", b"v2").unwrap();
                engine.flush().unwrap();
                engine.wait_for_compaction().unwrap();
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
}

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
