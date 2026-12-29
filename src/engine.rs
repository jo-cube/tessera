//! Shared writes, consistent reader pins and catalog publication.
//! Workers share the planner and build intervals outside engine locks.

mod batch;
mod catalog;
mod checkpoint;
mod cohorts;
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
mod hooks;
#[cfg(test)]
mod pins_tests;
#[cfg(test)]
mod record_cache_tests;
#[cfg(test)]
mod retirement_tests;
#[cfg(test)]
mod table_tests;

#[cfg(test)]
mod stress_tests;

pub use batch::WriteBatch;
#[cfg(feature = "diagnostics")]
use checkpoint::CheckpointReport;
use compaction::CompactionError;
pub use error::{Error, ErrorKind, Result};
use errors::{UpdateError, WriteError};
pub use handle::{Engine, Keyspace, KeyspaceStats, MAX_KEYSPACE_NAME_LEN, MAX_METADATA_LEN, Stats};
pub use options::{Compression, Options};
use read::View;
pub use read::{KeyRange, MultiGet, Reader, Scan, Snapshot};
use shared_writes::Scope;
#[cfg(test)]
pub(crate) use stats::EngineStats;
pub(crate) use stats::{FlushReport, KeyspaceDetail};
use worker::BackgroundError;
#[cfg(test)]
use worker::BackgroundStatus;

pub use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN};
pub(crate) use crate::chunk::BuildCounters;
pub(crate) use crate::memtable::{ENTRY_OVERHEAD, MemoryUsage};
use crate::run::{CorruptRun, Run};

use std::collections::BTreeMap;
use std::fmt;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

use crate::block::Value;
use crate::chunk::{ChunkPool, free_reserve};
use crate::memtable::{FrozenMemtable, Key, Memtable, TableView};
use crate::memtable::{Record, Version};
use crate::run::{
    BlockCache, Codec, Encoding, MAX_BLOCK_SIZE, MergeWorkspace, TARGET_BLOCK_COMPRESSED,
};

#[cfg(test)]
pub(crate) use keyspaces::segments_slice;
use keyspaces::{KeyPrefix, KeyspaceState, MAX_PREFIX_LEN};
pub use keyspaces::{KeyspaceOptions, PrefixFilter};

// Internal scheduling defaults. None is an admission/refusal limit.
const TARGET_RUN_LEN: usize = crate::memtable::TARGET_RUN_LEN; // 64 MiB logical input per run.
const BULK_INGEST_DIVISOR: usize = 2; // Sorted ingestion at half a memtable.
const COMPACTION_WORKSPACE_BYTES: usize = 64 << 20; // Parallel builder allowance.
/// Fraction of the memtable budget the active table must reach before a quiet
/// period flushes it. Below one eighth, the saving is under an eighth of one
/// memtable while folding the resulting stripe can rewrite older data, so
/// a trickle of small writes never causes a rewrite every quiet period.
const QUIET_TAIL_DIVISOR: usize = 8;
use crate::memtable::shared::{
    Clock,
    arena::{STRIPE, STRIPES},
};
const LOCK_CHECKPOINTING: u16 = 1;
const LOCK_WRITER_BASE: u16 = 4;
const LOCK_SHARED: u16 = u16::MAX;

fn writer_level(slot: usize) -> u16 {
    LOCK_WRITER_BASE + u16::try_from(slot).expect("writer stripe fits in u16")
}

/// Enforces `checkpointing → writer stripes in order → shared`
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
    _order: lock_order::Token,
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

type WriterGuard<'a> = LockGuard<MutexGuard<'a, Writer>>;
type SharedReadGuard<'a> = LockGuard<RwLockReadGuard<'a, SharedState>>;
type SharedWriteGuard<'a> = LockGuard<RwLockWriteGuard<'a, SharedState>>;

/// All stripes point at the same table. Only the accounting of bytes
/// accepted per keyspace is local to a stripe.
struct Writer {
    has_deletes: bool,
    active: Arc<Memtable>,
    accepted: BTreeMap<u32, usize>,
}
#[repr(align(128))]
struct Stripe(Mutex<Writer>);

fn accepted_bytes(keyspace: u32, key: &[u8], value: Value<'_>) -> usize {
    let value_len = match value {
        Value::Bytes(bytes) => bytes.len(),
        Value::Tombstone => 0,
    };
    KeyPrefix::new(keyspace).as_bytes().len() + key.len() + value_len + ENTRY_OVERHEAD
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
    directory: crate::ledger::Charge,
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

/// Invalidates cached reader pins after a change of tables or files.
#[repr(align(128))]
struct Gates {
    dir_version: AtomicU64,
}

struct Core {
    /// Cancels writer admission and waits before close drains open stripes.
    closing: AtomicBool,
    chunks: ChunkPool,
    writers: Box<[Stripe; STRIPES]>,
    clock: Arc<Clock>,
    active: Mutex<TableView>,
    ingesting: AtomicBool,
    overlaps: Mutex<Vec<Arc<ingest::BatchKeys>>>,
    /// Read by every operation, written once per memtable's worth of writes.
    gates: Gates,
    /// Its lock word is written by every scan, snapshot and publication.
    shared: RwLock<SharedState>,
    /// Active readers' directory caches, cleared after runs are retired.
    reader_caches: Mutex<Vec<Weak<ReaderCache>>>,
    /// Idle buffers the engine can reclaim under memory pressure.
    reader_pool: Arc<read::Pool>,
    background_threads: usize,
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
    resources: stats::Progress,
    #[cfg(test)]
    hooks: hooks::Hooks,
}

impl Core {
    fn new(options: &Options) -> Self {
        // The last slot serves run builders and bulk ingest.
        Self::with_pool(
            options,
            ChunkPool::with_slots(free_reserve(options.memory_limit), STRIPES + 1),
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
        let clock = Arc::new(Clock::default());
        clock.issued.store(last_seq, Ordering::Relaxed);
        let table = Arc::new(Memtable::active(options.memtable_size, &chunks, &clock));
        let writers = Box::new(std::array::from_fn(|_| {
            Stripe(Mutex::new(Writer {
                has_deletes: false,
                active: table.clone(),
                accepted: BTreeMap::new(),
            }))
        }));
        let ledger = Arc::clone(chunks.ledger());
        let flush_reserve = crate::run::builder_workspace(options.block_size);
        if options.memory_limit.is_none() {
            ledger.configure_limits(
                COMPACTION_WORKSPACE_BYTES.saturating_mul(options.background_threads),
                flush_reserve,
                None,
                0,
                free_reserve(None),
            );
        }
        let (waves, tables) = waves::Pool::new(options, &chunks);
        Self {
            chunks,
            closing: AtomicBool::new(false),
            writers,
            clock,
            active: Mutex::new(table.view()),
            ingesting: AtomicBool::new(false),
            overlaps: Mutex::default(),
            gates: Gates {
                dir_version: AtomicU64::new(0),
            },
            shared: RwLock::new(SharedState {
                keyspaces: BTreeMap::new(),
                names: BTreeMap::new(),
                next_keyspace: 0,
                live_ids: Arc::new([]),
                directory: ledger.charge(crate::ledger::Account::Directory, 0),
                retired: BTreeMap::new(),
                retirement_next: 0,
                retirement_cursor: 0,
                flushes: 0,
                flushed_bytes: 0,
                flush_totals: FlushReport::default(),
            }),
            reader_caches: Mutex::new(Vec::new()),
            reader_pool: Arc::new(read::Pool::new(&ledger)),
            background_threads: options.background_threads,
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
            resources: stats::Progress::default(),
            #[cfg(test)]
            hooks: Default::default(),
        }
    }

    fn current_seq(&self) -> u64 {
        self.clock.current()
    }

    fn writer(&self, i: usize) -> WriterGuard<'_> {
        self.lock(writer_level(i), || self.writers[i].0.lock().expect(LOCK))
    }
    fn lock_writers(&self) -> Vec<WriterGuard<'_>> {
        (0..STRIPES).map(|i| self.writer(i)).collect()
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
        self.ingest_gate.notify();
        self.cohorts.wake_writers();
        self.waves.wake_writers();
    }

    pub(super) fn dir_version(&self) -> u64 {
        self.gates.dir_version.load(Ordering::Acquire)
    }

    fn lock<G>(&self, level: u16, acquire: impl FnOnce() -> G) -> LockGuard<G> {
        let striped = (LOCK_WRITER_BASE..LOCK_SHARED).contains(&level);
        shared_writes::note(
            if striped {
                Scope::Striped
            } else {
                Scope::Global
            },
            1,
        );
        #[cfg(any(test, debug_assertions))]
        let _order = lock_order::enter(self, level);
        LockGuard {
            guard: acquire(),
            #[cfg(any(test, debug_assertions))]
            _order,
        }
    }

    fn rotation_budget(&self) -> usize {
        if let Some(limit) = self.memory_limit {
            self.memtable_budget.min(limit / 24)
        } else {
            self.memtable_budget
        }
    }

    /// Freezes the active table, respecting
    /// the frozen queue capacity.
    fn rotate_all(&self, seen: Option<u64>, need: usize, force: bool) {
        loop {
            if seen.is_some_and(|epoch| self.cohorts.current_epoch() != epoch) {
                return;
            }
            // Leave the failure for the caller's next admission or cohort
            // wait. Restarting here would discard the writer's error.
            if self.is_closing() || self.cohorts.failed() {
                return;
            }
            let mut parts = self.lock_writers();
            if seen.is_some_and(|epoch| self.cohorts.current_epoch() != epoch) {
                return;
            }
            let total_active = parts[0].active.used();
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
            self.freeze_cohort(&mut parts, seen.is_none());
            return;
        }
    }

    /// Freezes the active table if
    /// `worth` holds for their charge. Otherwise return unused credit and
    /// leave the tables active. Returns whether the queue had room for a
    /// requested freeze, or `None` if none was needed. Never waits for room.
    fn freeze_if(&self, worth: impl FnOnce(usize) -> bool) -> Option<bool> {
        let mut parts = self.lock_writers();
        let active = parts[0].active.used();
        if active == 0 {
            return None;
        }
        // A small group of tombstones can release large values. Flush
        // them under pressure even below the ordinary active floor.
        if !worth(active) && !parts.iter().any(|writer| writer.has_deletes) {
            parts[0].active.return_unused_credit();
            return None;
        }
        let room = self.cohorts.has_room();
        if room {
            self.freeze_cohort(&mut parts, true);
        }
        Some(room)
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

    /// Writers are excluded. Seal the payload pages before exposing
    /// the frozen table and publish its successor before admitting writes.
    fn freeze_cohort(&self, parts: &mut [WriterGuard<'_>], timing: bool) -> Option<u64> {
        if parts[0].active.is_empty() {
            return None;
        }
        let next = Arc::new(Memtable::active(
            self.memtable_budget,
            &self.chunks,
            &self.clock,
        ));
        let table = parts[0].active.freeze();
        let mut accepted = BTreeMap::new();
        for part in parts {
            part.active = next.clone();
            part.has_deletes = false;
            for (id, bytes) in std::mem::take(&mut part.accepted) {
                *accepted.entry(id).or_default() += bytes;
            }
        }
        let epoch = self.cohorts.freeze(table, accepted, timing);
        *self.active.lock().expect(LOCK) = next.view();
        self.gates.dir_version.fetch_add(1, Ordering::Release);
        self.waves
            .enqueue(self, self.cohorts.visible().last().unwrap().clone());
        Some(epoch)
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn flush(&self) -> Result<FlushReport, BackgroundError> {
        let before = self.read_shared().flush_totals;
        let target = loop {
            if let Some(error) = self.waves.failure() {
                return Err(error);
            }
            let mut parts = self.lock_writers();
            let has_active = !parts[0].active.is_empty();
            if has_active && !self.cohorts.has_room() {
                drop(parts);
                // Recheck at the top. A writer can restart a failed job
                // between the wakeup and observing the failure.
                self.cohorts.wait_room(None, || false);
                continue;
            }
            break if has_active {
                self.freeze_cohort(&mut parts, false).unwrap()
            } else {
                self.cohorts.current_epoch()
            };
        };
        while !self.cohorts.wait_released(target) {
            if let Some(error) = self.waves.failure() {
                return Err(error);
            }
        }
        if let Some(error) = self.waves.failure() {
            return Err(error);
        }
        Ok(self.read_shared().flush_totals.since(before))
    }

    fn quiet_tail_min(&self) -> usize {
        self.memtable_budget.div_ceil(QUIET_TAIL_DIVISOR)
    }

    pub(super) fn active_charged_approx(&self) -> (usize, usize) {
        (self.writer(0).active.used(), 0)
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

    fn read_shared(&self) -> SharedReadGuard<'_> {
        #[cfg(test)]
        self.resources
            .catalog_read_locks
            .fetch_add(1, Ordering::Relaxed);
        self.lock(LOCK_SHARED, || self.shared.read().expect(LOCK))
    }

    fn write_shared(&self) -> SharedWriteGuard<'_> {
        self.lock(LOCK_SHARED, || self.shared.write().expect(LOCK))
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
mod tests;

#[cfg(test)]
#[path = "../tests/batch.rs"]
mod api_batch_tests;
#[cfg(test)]
#[path = "../tests/checkpoint.rs"]
mod api_checkpoint_tests;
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
#[path = "../tests/model.rs"]
mod api_model_tests;
#[cfg(test)]
#[path = "../tests/snapshot.rs"]
mod api_snapshot_tests;
#[cfg(test)]
#[path = "../tests/api.rs"]
mod api_tests;
