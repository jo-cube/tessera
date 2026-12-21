//! Writer admission and accounting of temporary maintenance allocations.
//! Shared sources are charged once; workspace bounds reserve transient room.
//! Maintenance can finish above the budget so it can reclaim writer space.

use super::worker::{Relief, Signal};
use super::*;
use crate::ledger::{Account, Admitted, BuildClass, Ledger};
#[cfg(any(test, feature = "diagnostics"))]
use std::sync::atomic::Ordering;

/// With nothing to reclaim, relief rotates active tables only while their
/// entries hold at least this fraction of the writer ceiling (or, if smaller,
/// a quiet tail); a smaller table would net too little to be worth a flush.
const MIN_TABLE_DIVISOR: usize = 32;

/// What a writer asks admission for. Deletes whose keyspace holds data may use
/// the engine-wide delete reserve above the writer ceiling.
#[derive(Clone, Copy)]
pub(super) enum WriteKind<'a> {
    /// Put or mixed batch: admitted only below the writer ceiling `W`.
    Put,
    /// Single delete: may use the delete reserve `D` if `keyspace` holds data.
    DeleteOne(u32),
    /// Delete-only batch: may use `D` if every referenced keyspace holds data.
    DeleteBatch(&'a WriteBatch),
    /// Multiple delete-only requests grouped together.
    DeleteKeyspaces(&'a [u32]),
}

impl<'a> WriteKind<'a> {
    pub(super) fn for_single(keyspace: u32, value: Value<'_>) -> Self {
        match value {
            Value::Bytes(_) => Self::Put,
            Value::Tombstone => Self::DeleteOne(keyspace),
        }
    }

    pub(super) fn for_batch(batch: &'a WriteBatch) -> Self {
        if batch.is_all_deletes() {
            Self::DeleteBatch(batch)
        } else {
            Self::Put
        }
    }

    pub(super) fn is_delete(self) -> bool {
        !matches!(self, Self::Put)
    }
}

/// Shared partition-lock acquisitions by the threads of one stripe, on a cache
/// line of their own so that counting them adds no sharing between readers.
#[cfg(any(test, feature = "diagnostics"))]
#[derive(Default)]
#[repr(align(128))]
struct ReadLocks(std::sync::atomic::AtomicU64);

/// Aligned so that waits and background builds, which write it, share no
/// line with the engine's read-only settings.
#[derive(Default)]
#[repr(align(128))]
pub(super) struct Progress {
    /// The engine's ledger, which build workspace is admitted and charged to.
    ledger: Arc<Ledger>,
    pub(super) outputs: Arc<crate::run::OutputCounters>,
    #[cfg(feature = "diagnostics")]
    pub(super) writer_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) level0_waits: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) level0_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) flush_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) flush_busy_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) merge_busy_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) merge_thread_busy_ns: std::sync::atomic::AtomicU64,
    #[cfg(feature = "diagnostics")]
    pub(super) memory_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) gate_waits: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_locks: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_lock_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    read_locks: [ReadLocks; super::handle::OPEN_STRIPES],
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) catalog_read_locks: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) read_lock_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_groups: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) grouped_writes: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_group_sizes: [std::sync::atomic::AtomicU64; write_queue::GROUP_SIZE_BUCKETS],
    #[cfg(feature = "diagnostics")]
    pub(super) output_limit: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) peak_reserved: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) peak_active: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(super) peak_workspace: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) piece_retries: std::sync::atomic::AtomicUsize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) forced_compaction_bytes: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) tail_compaction_bytes: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) neighbour_merges: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) dictionary_trainings: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) dictionary_adoptions: std::sync::atomic::AtomicU64,
}

#[cfg(feature = "diagnostics")]
pub(super) struct Level0Charge<'a> {
    progress: &'a Progress,
    started: std::time::Instant,
}
#[cfg(feature = "diagnostics")]
impl Drop for Level0Charge<'_> {
    fn drop(&mut self) {
        let nanos = self.started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.progress.level0_waits.fetch_add(1, Ordering::Relaxed);
        self.progress
            .level0_wait_ns
            .fetch_add(nanos, Ordering::Relaxed);
    }
}

#[cfg(feature = "diagnostics")]
pub(super) struct AtomicWaitCharge<'a> {
    counter: &'a std::sync::atomic::AtomicU64,
    started: std::time::Instant,
}
#[cfg(feature = "diagnostics")]
impl Drop for AtomicWaitCharge<'_> {
    fn drop(&mut self) {
        let nanos = self.started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        self.counter.fetch_add(nanos, Ordering::Relaxed);
    }
}

impl Progress {
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn record_write_group(&self, size: usize) {
        self.write_groups.fetch_add(1, Ordering::Relaxed);
        self.grouped_writes
            .fetch_add(size as u64, Ordering::Relaxed);
        self.write_group_sizes[write_queue::group_size_bucket(size)]
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one exclusive state-lock acquisition and the time from `start`
    /// until it held the lock, the writer-priority gate included.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn note_write_lock(&self, start: std::time::Instant) {
        let ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.write_locks.fetch_add(1, Ordering::Relaxed);
        self.write_lock_wait_ns.fetch_add(ns, Ordering::Relaxed);
    }

    /// Counts one shared state-lock acquisition on the thread's stripe.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn note_read_lock(&self) {
        self.read_locks[super::handle::open_stripe()]
            .0
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Adds the time since `waiting`, if the shared acquisition had to wait.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn note_read_wait(&self, waiting: Option<std::time::Instant>) {
        if let Some(start) = waiting {
            let ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.read_lock_wait_ns.fetch_add(ns, Ordering::Relaxed);
        }
    }

    /// Shared state-lock acquisitions so far, over all stripes.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn read_locks(&self) -> u64 {
        self.read_locks
            .iter()
            .map(|stripe| stripe.0.load(Ordering::Relaxed))
            .sum()
    }

    /// Charges one writer wait at the level-0 stop, counted and timed.
    #[cfg(feature = "diagnostics")]
    pub(super) fn level0_waiting(&self) -> Level0Charge<'_> {
        Level0Charge {
            progress: self,
            started: std::time::Instant::now(),
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(super) fn flush_waiting(&self) -> AtomicWaitCharge<'_> {
        AtomicWaitCharge {
            counter: &self.flush_wait_ns,
            started: std::time::Instant::now(),
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(super) fn memory_waiting(&self) -> AtomicWaitCharge<'_> {
        AtomicWaitCharge {
            counter: &self.memory_wait_ns,
            started: std::time::Instant::now(),
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(super) fn waiting(&self) -> AtomicWaitCharge<'_> {
        AtomicWaitCharge {
            counter: &self.writer_wait_ns,
            started: std::time::Instant::now(),
        }
    }
    /// Wakes writers waiting for memory after a change that freed some.
    pub(super) fn changed(&self) {
        self.ledger.notify();
    }

    pub(super) fn new(ledger: Arc<Ledger>) -> Self {
        Self {
            ledger,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) fn workspace_bound(&self) -> usize {
        self.ledger.workspace_bound()
    }

    pub(super) fn piece_bound(&self) -> usize {
        self.ledger.piece_bound()
    }

    /// Admits a background build, waiting on the ledger until the rules allow it.
    pub(super) fn admit_build(&self, class: BuildClass, workspace: usize) -> BuildCharge {
        let admitted = self.ledger.admit(class, workspace);
        self.recorded(admitted)
    }

    /// Admits a background build without waiting if the rules allow it now.
    pub(super) fn try_admit_build(
        &self,
        class: BuildClass,
        workspace: usize,
    ) -> Option<BuildCharge> {
        let admitted = self.ledger.try_admit(class, workspace)?;
        Some(self.recorded(admitted))
    }

    fn recorded(&self, admitted: Admitted) -> BuildCharge {
        #[cfg(test)]
        self.peak_workspace
            .fetch_max(self.ledger.parallel_workspace(), Ordering::Relaxed);
        admitted
    }
}

/// An admitted background build's workspace, returned when it ends.
pub(super) type BuildCharge = Admitted;

#[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
#[derive(Default)]
pub(super) struct Usage {
    pub used: usize,
    pub dictionaries: usize,
    pub memtables: usize,
    pub snapshots: usize,
    pub pool_unaccounted: usize,
    pub pool_reserve: usize,
    pub pool_in_use: usize,
    pub pool_cap: usize,
    pub build_output: usize,
    pub build_workspace: usize,
    pub directory: usize,
    pub readers: usize,
}

impl Core {
    /// Samples accounting without partition, catalog, or pool locks.
    pub(super) fn usage_all(&self) -> Usage {
        let ledger = self.chunks.ledger().totals();
        Usage {
            used: ledger.used(),
            dictionaries: ledger.held(Account::Dictionaries),
            memtables: ledger.held(Account::Memtables),
            snapshots: ledger.held(Account::Retained),
            pool_unaccounted: ledger.held(Account::PoolSlack),
            build_output: ledger.held(Account::BuildOutput),
            build_workspace: ledger.held(Account::BuildWorkspace),
            directory: ledger.held(Account::Directory),
            readers: ledger.held(Account::Readers),
            ..Usage::default()
        }
    }

    pub(super) fn usage_stats(&self, shared: &SharedState) -> Usage {
        let mut usage = self.usage_all();
        let (free, in_use, cap, _) = self.chunks.accounting();
        usage.pool_reserve = free;
        usage.pool_in_use = in_use;
        usage.pool_cap = cap;
        // Only the directory path includes finished but unpublished runs
        // by subtracting its live inventory. Wave files already moved into
        // Runs at sealing and never enter that inventory.
        if self.waves.is_some() {
            return usage;
        }
        usage.build_output += self
            .chunks
            .ledger()
            .held(Account::Runs)
            .saturating_sub(shared.run_bytes + shared.held_bytes);
        usage
    }

    pub(super) fn validate_record(
        &self,
        prefix: KeyPrefix,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<(), UpdateError> {
        let len = match value {
            Value::Bytes(bytes) => bytes.len(),
            Value::Tombstone => 0,
        };
        let error = if key.len() > MAX_KEY_LEN {
            Some(WriteError::KeyTooLong { len: key.len() })
        } else if len > MAX_VALUE_LEN {
            Some(WriteError::ValueTooLong { len })
        } else {
            let charge = prefix.as_bytes().len() + key.len() + len + ENTRY_OVERHEAD;
            (charge > self.memtable_budget).then_some(WriteError::RecordExceedsBudget {
                charge,
                budget: self.memtable_budget,
            })
        };
        error.map_or(Ok(()), |error| Err(UpdateError::Rejected(error)))
    }

    /// Waits on the ledger until `ready` holds: woken by returned charges,
    /// publications and worker state changes. A writer's wait is timed as a
    /// memory wait; the worker's is not.
    fn wait_for_memory(&self, writer: bool, ready: impl Fn(&Ledger) -> bool) {
        let ledger = self.chunks.ledger();
        let ready = |ledger: &Ledger| self.is_closing() || ready(ledger);
        while !ready(ledger) {
            #[cfg(feature = "diagnostics")]
            let waiting =
                || writer.then(|| (self.resources.waiting(), self.resources.memory_waiting()));
            #[cfg(not(feature = "diagnostics"))]
            let waiting = || {
                let _ = writer;
            };
            ledger.wait(ready, None, waiting);
        }
    }

    /// Whether every keyspace referenced by a delete `kind` holds data in the
    /// given active partition(s), frozen cohorts, or published runs.
    fn delete_keyspaces_have_data<G: std::ops::Deref<Target = PartState>>(
        &self,
        kind: WriteKind<'_>,
        parts: &[G],
    ) -> bool {
        let check_all = |mut ids: Box<dyn Iterator<Item = u32> + '_>| {
            let mut missing = Vec::new();
            for ks in &mut ids {
                if !parts.iter().any(|part| part.accepted.contains_key(&ks)) {
                    missing.push(ks);
                }
            }
            if missing.is_empty() {
                return true;
            }
            if self.cohorts.has_frozen() {
                let frozen = self.cohorts.visible();
                missing.retain(|ks| !frozen.iter().any(|c| c.accepted.contains_key(ks)));
                if missing.is_empty() {
                    return true;
                }
            }
            if let Some(pool) = &self.waves {
                return missing.into_iter().all(|id| {
                    pool.picture(id)
                        .is_some_and(|pic| pic.newest().any(|row| row.at_or_after(&[]).is_some()))
                });
            }
            let shared = self.read_shared();
            missing
                .into_iter()
                .all(|ks| shared.keyspaces.get(&ks).is_some_and(|s| s.run_bytes > 0))
        };
        match kind {
            WriteKind::Put => false,
            WriteKind::DeleteOne(ks) => check_all(Box::new(std::iter::once(ks))),
            WriteKind::DeleteBatch(batch) => check_all(Box::new(batch.keyspace_ids())),
            WriteKind::DeleteKeyspaces(ids) => check_all(Box::new(ids.iter().copied())),
        }
    }

    /// Admits a writer to partition `p`: the one place a write waits before
    /// it takes a sequence number. Under the partition lock it checks the
    /// level-0 stop, the partition's pacing debt and memory, in that order;
    /// a wait for any of them releases the lock, and all three are checked
    /// again once it is retaken. The caller checks ingest gates for its own
    /// keys under the returned lock.
    pub(super) fn admit_at<'s>(
        &'s self,
        mut part: PartWriteGuard<'s>,
        p: usize,
        kind: WriteKind<'_>,
        need: usize,
    ) -> Result<PartWriteGuard<'s>, UpdateError> {
        let mut ceiling = None;
        loop {
            self.check_writing()?;
            let hold = if self.level0_full() {
                Some(Hold::Stop)
            } else {
                self.pacing_due(&mut part).map(Hold::Credit)
            };
            if let Some(hold) = hold {
                drop(part);
                self.wait_for_progress(hold)?;
            } else if !self.memory_admits(std::slice::from_ref(&part), kind, ceiling, need) {
                drop(part);
                ceiling = Some(self.admit_sized(kind, need)?);
            } else {
                return Ok(part);
            }
            part = self.write_partition_at(p);
        }
    }

    /// Whether memory admits a write to the locked `parts`: under the ceiling
    /// `admit_unlocked` granted, or without one under `W`, or `W + D` for a
    /// delete of data held in `parts`, frozen cohorts or runs.
    pub(super) fn memory_admits<G: std::ops::Deref<Target = PartState>>(
        &self,
        parts: &[G],
        kind: WriteKind<'_>,
        ceiling: Option<usize>,
        need: usize,
    ) -> bool {
        if self.memory_limit.is_none() {
            return true;
        }
        let ledger = self.chunks.ledger();
        let used = ledger.totals().used();
        if let Some(ceiling) = ceiling {
            return used < ceiling;
        }
        let (writer_ceiling, delete_reserve) = ledger.writer_limits();
        let used = used.saturating_add(self.request_bytes(need));
        used < writer_ceiling
            || kind.is_delete()
                && used < writer_ceiling.saturating_add(delete_reserve)
                && self.delete_keyspaces_have_data(kind, parts)
    }

    /// Evicts cached records and blocks worth the usage above `ceiling`, the
    /// first memory a writer at its ceiling takes back, from each cache in
    /// proportion to its charge; returns the bytes freed.
    pub(super) fn shed_caches(&self, used: usize, ceiling: usize) -> usize {
        let Some(excess) = used.checked_sub(ceiling) else {
            return 0;
        };
        let records = self.records.as_ref().map_or(0, |cache| cache.charged());
        let blocks = self.blocks.as_ref().map_or(0, |cache| cache.stats().bytes);
        let total = records + blocks;
        if total == 0 {
            return 0;
        }
        let from_records = ((excess as u128 * records as u128) / total as u128) as usize;
        let mut freed = 0;
        if let Some(cache) = &self.records
            && records != 0
        {
            freed += cache.shed(from_records);
        }
        if let Some(cache) = &self.blocks
            && blocks != 0
        {
            freed += cache.shed(excess - from_records);
        }
        freed
    }

    /// Admits a writer for memory outside partition locks, returning the
    /// ceiling to check again under the partition lock: `W`, or `W + D` for
    /// a delete of data the engine holds, or `usize::MAX` without a limit.
    ///
    /// A writer over its ceiling sheds caches, then waits once: until usage
    /// falls below its ceiling or relief answers its round. The worker runs
    /// relief; without a running worker the writer runs it itself. It is
    /// refused only when relief finds nothing more to free.
    pub(super) fn admit_unlocked(&self, kind: WriteKind<'_>) -> Result<usize, UpdateError> {
        self.admit_sized(kind, 0)
    }

    fn request_bytes(&self, need: usize) -> usize {
        if self.waves.is_some() {
            // The last credit step may already cover a small write.
            // An atomic request can exceed a rotation on its own. Leave
            // room for a flush and an oversized compression buffer.
            need.saturating_sub(crate::memtable::credit::STEP)
                .saturating_add(
                    need.saturating_sub(self.rotation_budget())
                        .saturating_mul(2),
                )
        } else {
            0
        }
    }

    pub(super) fn admit_sized(
        &self,
        kind: WriteKind<'_>,
        need: usize,
    ) -> Result<usize, UpdateError> {
        self.check_writing()?;
        let Some(limit) = self.memory_limit else {
            return Ok(usize::MAX);
        };
        let ledger = self.chunks.ledger();
        let (writer_ceiling, delete_reserve) = ledger.writer_limits();
        loop {
            self.check_writing()?;
            let (used, reserve_eligible) = {
                let parts = self.read_all_partitions();
                let eligible = kind.is_delete() && self.delete_keyspaces_have_data(kind, &parts);
                (ledger.totals().used(), eligible)
            };
            #[cfg(test)]
            {
                let hook = self.after_admit_sample.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let ceiling = if reserve_eligible {
                writer_ceiling.saturating_add(delete_reserve)
            } else {
                writer_ceiling
            };
            let ceiling = ceiling.saturating_sub(self.request_bytes(need));
            // Cache charges can grow between the sample and eviction. A
            // drain can return more than we sampled, so check current usage.
            if used < ceiling
                || self.shed_caches(used, ceiling) != 0 && ledger.totals().used() < ceiling
            {
                return Ok(ceiling);
            }
            if let Some(pool) = &self.waves {
                #[cfg(feature = "diagnostics")]
                let _wait = (self.resources.waiting(), self.resources.memory_waiting());
                if pool.relieve(self, ceiling, reserve_eligible)? {
                    return Ok(ceiling);
                }
                let used = ledger.totals().used();
                if used >= ceiling {
                    return Err(UpdateError::MemoryLimit { used, limit });
                }
                return Ok(ceiling);
            }
            let relief = match self.background.as_deref() {
                Some(signal) if signal.is_running() => {
                    let round = signal.press(reserve_eligible);
                    self.wait_for_memory(true, |ledger| {
                        ledger.totals().used() < ceiling
                            || signal.relief(round).is_some()
                            || !signal.is_running()
                    });
                    // A stopped worker answers nothing: the next turn relieves.
                    signal.relief(round).unwrap_or(Relief::Retry)
                }
                _ => self.relieve(reserve_eligible, None),
            };
            self.check_writing()?;
            let used = ledger.totals().used();
            match relief {
                _ if used < ceiling => return Ok(ceiling),
                Relief::Retry => {}
                Relief::Refused => return Err(UpdateError::MemoryLimit { used, limit }),
                Relief::Failed(error) => return Err(UpdateError::Compaction(error)),
            }
        }
    }

    /// Frees writer memory until usage is below the writer ceiling `W`, or
    /// decides that nothing more can be freed: the one place a writer's
    /// refusal is decided. Run by the worker (`worker`, whose stop cuts it
    /// short) or, without a running worker, by the writer.
    ///
    /// Each turn takes the first step that applies: a step that lowers level
    /// 0 at its stop; the wait for a cohort's flush and builds in flight; a
    /// rotation of active tables worth a flush (any non-empty
    /// table if `any_table`, for a delete that may use the delete reserve);
    /// a compaction that reclaims memory. Only compaction lowers level 0, so
    /// it never rotates at the stop while a step can, and every wait ends
    /// when level 0 reaches it.
    pub(super) fn relieve(&self, any_table: bool, worker: Option<&Signal>) -> Relief {
        let ledger = self.chunks.ledger();
        let (writer_ceiling, _) = ledger.writer_limits();
        let room = |ledger: &Ledger| ledger.totals().used() < writer_ceiling;
        let stopping = || self.is_closing() || worker.is_some_and(Signal::stop_requested);
        // A frozen or unreleased cohort, and flushes, compactions, dictionary
        // training and ingestions with their output, free writer memory when
        // they end; a cohort left by a failed flusher does not.
        let failed = |target| self.cohorts.has_unpublished_failure(target);
        let in_flight = |ledger: &Ledger| {
            self.cohorts.pending().is_some_and(|target| !failed(target))
                || ledger.held(Account::BuildOutput) != 0
                || ledger.held(Account::BuildWorkspace) != 0
        };
        let options = CompactionPolicy {
            reclaim: true,
            max_overlap: 1,
            ..self.policy
        };
        let fit = options
            .fit(self.target_run_len, self.level0_stop())
            .with_block_size(self.target_block_compressed);
        let worth_flushing = (writer_ceiling / MIN_TABLE_DIVISOR).min(self.quiet_tail_min());
        let stepped = |report: CompactionReport| {
            if let Some(signal) = worker {
                signal.stepped(&report);
            }
            self.resources.changed();
        };
        loop {
            if room(ledger) || stopping() {
                return Relief::Retry;
            }
            let epoch = self.cohorts.current_epoch();
            let mut stuck = false;
            if self.level0_full() {
                match self.compact(self.policy, &mut MergeWorkspace::new()) {
                    Ok(Some(report)) => {
                        stepped(report);
                        continue;
                    }
                    Ok(None) => stuck = true,
                    Err(error) => return Relief::Failed(error),
                }
            }
            let level0 = || !stuck && self.level0_full();
            if let Some(target) = self.cohorts.pending().filter(|&target| failed(target)) {
                while self.flush_synchronously_up_to(target) {}
                continue;
            }
            if in_flight(ledger) {
                self.wait_for_memory(worker.is_none(), |ledger| {
                    room(ledger) || !in_flight(ledger) || level0() || stopping()
                });
                continue;
            }
            let reclaim_idle = self
                .read_shared()
                .keyspaces
                .values()
                .all(|space| matches!(space.levels.plan_reclaim(&fit), Plan::Idle));
            // Rotation returns the tables' credit and unused chunk capacity
            // too, but the next writes take a fresh chunk and credit straight
            // back, so it nets at most the entries' bytes. A table smaller
            // than worth flushing would flush every few writes and merge each
            // into the bottom level, never filling the store, so it is not
            // rotated once nothing is reclaimable.
            let worth = |active| {
                active >= self.quiet_tail_min()
                    || reclaim_idle && (any_table || active >= worth_flushing)
            };
            #[cfg(test)]
            {
                let hook = self.before_relief_freeze.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            match self.freeze_if(worth) {
                Some(true) => continue,
                Some(false) => {
                    // Another rotation took the last slot. If the flusher
                    // failed, loop back to publish its cohorts ourselves.
                    self.wait_for_memory(worker.is_none(), |ledger| {
                        room(ledger)
                            || self.cohorts.has_room()
                            || self.cohorts.pending().is_some_and(failed)
                            || level0()
                            || stopping()
                    });
                    continue;
                }
                None => {}
            }
            if !reclaim_idle {
                match self.compact(options, &mut MergeWorkspace::new()) {
                    Ok(Some(report)) => {
                        stepped(report);
                        continue;
                    }
                    Ok(None) => {}
                    Err(error) => return Relief::Failed(error),
                }
            }
            if room(ledger) {
                return Relief::Retry;
            }
            // A rotation by another writer during this turn left a cohort
            // or a run this turn's checks did not see.
            if self.cohorts.current_epoch() != epoch {
                continue;
            }
            return Relief::Refused;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Barrier, mpsc};

    fn estimates(progress: &Progress) -> (usize, usize) {
        (
            progress.ledger.held(Account::BuildOutput),
            progress.ledger.held(Account::BuildWorkspace),
        )
    }

    #[test]
    fn leveled_admission_at_capacity_takes_over_a_full_queue_after_flusher_failure() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let core = &engine.core;
        let ks = engine.ks();
        let ledger = core.chunks.ledger();
        let ceiling = ledger.writer_limits().0;
        let fill = || ledger.charge(Account::Runs, ceiling - ledger.used());
        let initial = fill();
        let (ready, paused) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let go = Mutex::new(go);
        *core.before_relief_freeze.lock().unwrap() = Some(Arc::new(move || {
            ready.send(()).unwrap();
            go.lock().unwrap().recv().unwrap();
        }));
        *core.before_flush_build.lock().unwrap() =
            Some(Arc::new(|| panic!("injected flusher panic")));
        std::thread::scope(|scope| {
            let relief = scope.spawn(|| core.relieve(true, None));
            paused.recv().unwrap();
            drop(initial);
            // Other writers fill the queue after relief checks for builds.
            while core.cohorts.has_room() {
                ks.put(b"frozen", &[0; 4096]).unwrap();
                assert_eq!(core.freeze_if(|_| true), Some(true));
            }
            ks.put(b"active", b"v").unwrap();
            crate::test_support::wait_until(|| core.cohorts.failure().is_some());
            let pin = fill();
            let waits = ledger.wait_count();
            resume.send(()).unwrap();
            crate::test_support::wait_until(|| relief.is_finished() || ledger.wait_count() > waits);
            let parked = ledger.wait_count() > waits;
            drop(pin);
            assert!(matches!(relief.join().unwrap(), Relief::Retry));
            assert!(!parked, "relief waited for a failed flusher");
            assert!(core.cohorts.has_room());
        });
    }

    /// Pauses relief before its rotation while another writer freezes every
    /// active table, leaving empty successors. With `flush_paused`, the
    /// flusher holds the cohort unpublished until relief answers; otherwise
    /// it publishes first. Usage stays at the writer ceiling throughout.
    /// Returns relief's answer and whether it parked.
    fn relief_after_a_lost_rotation(flush_paused: bool) -> (Engine, Relief, bool) {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let core = &engine.core;
        let ledger = core.chunks.ledger();
        let ceiling = ledger.writer_limits().0;
        let fill = || ledger.charge(Account::Runs, ceiling.saturating_sub(ledger.used()));
        engine.ks().put(b"active", &[0; 4096]).unwrap();
        let initial = fill();
        let (ready, paused) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let go = Mutex::new(go);
        *core.before_relief_freeze.lock().unwrap() = Some(Arc::new(move || {
            ready.send(()).unwrap();
            go.lock().unwrap().recv().unwrap();
        }));
        let (building, built) = mpsc::channel();
        let (publish, published) = mpsc::channel::<()>();
        let published = Mutex::new(published);
        if flush_paused {
            *core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
                building.send(()).unwrap();
                // Released when the sender drops.
                let _ = published.lock().unwrap().recv();
            }));
        }
        let (relief, parked) = std::thread::scope(|scope| {
            let relief = scope.spawn(|| core.relieve(true, None));
            paused.recv().unwrap();
            assert_eq!(core.freeze_if(|_| true), Some(true));
            if flush_paused {
                built.recv().unwrap();
            } else {
                crate::test_support::wait_until(|| core.cohorts.pending().is_none());
            }
            let pin = fill();
            assert!(ledger.used() >= ceiling);
            let waits = ledger.wait_count();
            resume.send(()).unwrap();
            crate::test_support::wait_until(|| relief.is_finished() || ledger.wait_count() > waits);
            let parked = ledger.wait_count() > waits;
            drop((initial, pin));
            drop(publish);
            (relief.join().unwrap(), parked)
        });
        (engine, relief, parked)
    }

    /// A rotation that another writer wins after relief's checks leaves a
    /// pending cohort: relief waits for its flush instead of refusing.
    #[test]
    fn leveled_admission_at_capacity_waits_for_a_rotation_it_lost() {
        let (_engine, relief, parked) = relief_after_a_lost_rotation(true);
        assert!(parked, "relief answered {relief:?} with a cohort pending");
        assert!(matches!(relief, Relief::Retry));
    }

    /// A lost rotation whose flush publishes before relief resumes leaves a
    /// level-0 run to reclaim: relief moves it before refusing.
    #[test]
    fn admission_at_capacity_reclaims_a_flush_it_did_not_see() {
        let (engine, relief, _) = relief_after_a_lost_rotation(false);
        let level0 = engine.core.read_shared().level0_flushes;
        assert_eq!(level0, 0, "relief answered {relief:?} without reclaiming");
        assert!(!matches!(relief, Relief::Failed(_)), "{relief:?}");
    }

    #[test]
    fn admission_at_capacity_handles_cache_growth_after_sampling() {
        let core = Core::new(&Options {
            memory_limit: Some(16 << 20),
            block_cache_size: 1 << 20,
            background_compaction: None,
            ..Options::default()
        });
        // A single rounded cache step exceeds this small writer ceiling.
        let ledger = core.chunks.ledger();
        let ceiling = 16 << 10;
        ledger.configure_limits(0, 0, Some(ceiling), 0, 0);
        let pin = Mutex::new(Some(
            ledger.charge(Account::Runs, ceiling + 1 - ledger.used()),
        ));
        let cache = core.blocks.clone().unwrap();
        let limits = Arc::clone(ledger);
        *core.after_admit_sample.lock().unwrap() = Some(Arc::new(move || {
            drop(pin.lock().unwrap().take());
            // Lifting the ceiling stands for concurrent inserts into other
            // shards that each saw the same headroom.
            limits.configure_limits(0, 0, None, 0, 0);
            cache.admit(1, 0, b"block");
            limits.configure_limits(0, 0, Some(ceiling), 0, 0);
            assert!(cache.stats().bytes > ceiling + 1);
        }));
        assert_eq!(core.admit_unlocked(WriteKind::Put).unwrap(), ceiling);
        assert!(ledger.used() < ceiling);
    }

    /// Workspace allowances as large as an unlimited bound saturate instead of
    /// overflowing, and release or resize back to zero.
    #[test]
    fn workspace_allowances_saturate() {
        let progress = Progress::default();
        let large = progress.ledger.charge(Account::BuildWorkspace, usize::MAX);
        let small = progress.ledger.charge(Account::BuildWorkspace, 1);
        assert_eq!(estimates(&progress), (0, usize::MAX));
        drop(large);
        assert_eq!(estimates(&progress), (0, 0));
        drop(small);
        assert_eq!(estimates(&progress), (0, 0));

        let large = progress.ledger.charge(Account::BuildWorkspace, usize::MAX);
        let mut small = progress.ledger.charge(Account::BuildWorkspace, 1);
        drop(large);
        small.resize(0);
        assert_eq!(estimates(&progress), (0, 0));
    }

    fn fixture(rounds: u8) -> Core {
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        for value in 0..rounds {
            core.put(b"key", &[value; 4096]).unwrap();
            core.begin_flush().unwrap().build().publish();
        }
        core.chunks.trim();
        core
    }

    fn limited(mut core: Core, limit: usize) -> Core {
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.configure_ledger();
        core
    }

    fn start(core: Core, limit: usize) -> Engine {
        Engine::start(limited(core, limit), &Options::default(), None, None).unwrap()
    }

    /// Compacts until nothing is due, keeping key filters.
    fn compact_all(core: &Core, reclaim: bool) {
        let policy = CompactionPolicy {
            max_overlap: 1,
            reclaim,
            ..core.policy
        };
        while core
            .compact(policy, &mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
        core.chunks.trim();
    }

    /// Compacts until pressure could reclaim nothing more: only live data
    /// remains, without key filters in the bottom level.
    fn settle(core: &Core) {
        compact_all(core, false);
        compact_all(core, true);
    }

    fn assert_formula(stats: EngineStats) {
        assert_eq!(
            stats.used,
            stats.memtable_bytes
                + stats.run_bytes
                + stats.held_bytes
                + stats.pool_unaccounted_bytes
                + stats.snapshot_bytes
                + stats.build_output_bytes
                + stats.build_workspace_bytes
                + stats.directory_bytes
                + stats.reader_bytes
        );
    }

    /// Reconstruct the former sum without using the ledger's memtable figure.
    fn assert_memtable_ledger(core: &Core, credit_bound: usize) {
        let stats = core.stats();
        let old_sum = stats.active.charged
            + stats.frozen.map_or(0, |frozen| frozen.charged)
            + stats.run_bytes
            + stats.held_bytes
            + stats.pool_unaccounted_bytes
            + core.read_shared().retained().bytes
            + stats.build_output_bytes
            + stats.build_workspace_bytes
            + stats.directory_bytes
            + stats.reader_bytes;
        let ledger = core.chunks.ledger().used();
        assert!(ledger >= old_sum, "ledger {ledger} < former sum {old_sum}");
        assert!(
            ledger - old_sum <= credit_bound,
            "unused credit {}",
            ledger - old_sum
        );
    }

    #[test]
    fn memtable_ledger_follows_writes_freeze_views_and_final_drop() {
        // One partition: one partition's unused credit.
        let core = Core::new(&Options {
            memtable_size: 1 << 20,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            partitions: Some(1),
            ..Options::default()
        });
        let ledger = Arc::clone(core.chunks.ledger());
        for key in 0u32..1024 {
            core.put(&key.to_be_bytes(), &[1; 64]).unwrap();
            assert_memtable_ledger(&core, (64 << 10) - 1);
        }
        let discarded = core.snapshot();
        core.put(b"overwritten", &[4; 4096]).unwrap();
        drop(discarded);
        assert_memtable_ledger(&core, (64 << 10) - 1);
        let before = core.snapshot();
        core.put(b"later", &[2; 4096]).unwrap();
        assert_memtable_ledger(&core, (64 << 10) - 1);
        let job = core.begin_flush().unwrap();
        assert_memtable_ledger(&core, 0);
        job.build().publish();
        assert_memtable_ledger(&core, 0);
        drop(before);
        assert_memtable_ledger(&core, 0);

        core.put(b"whole", &[3; 4096]).unwrap();
        let job = core.begin_flush().unwrap();
        let after = core.snapshot();
        job.build().publish();
        assert_memtable_ledger(&core, 0);
        drop(after);
        assert_memtable_ledger(&core, 0);

        core.put(b"last", b"value").unwrap();
        let survivor = core.snapshot();
        drop(core);
        assert!(ledger.used() > 0);
        drop(survivor);
        assert_eq!(ledger.used(), 0);
    }

    #[cfg(feature = "diagnostics")]
    #[test]
    fn diagnostics_limited_writes_with_room_take_no_catalog_read_lock() {
        let core = Core::new(&Options {
            memory_limit: Some(16 << 20),
            ..Options::default()
        });
        let before = core.resources.catalog_read_locks.load(Ordering::Relaxed);
        for key in 0u32..128 {
            core.put(&key.to_be_bytes(), b"value").unwrap();
        }
        assert_eq!(
            core.resources.catalog_read_locks.load(Ordering::Relaxed),
            before
        );
    }

    /// Below the writer ceiling `W` (including inside the old 90% band), a
    /// writer proceeds without ever waiting on memory, even while compaction
    /// is blocked.
    #[test]
    fn writer_below_ceiling_never_waits_on_memory() {
        let mut core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        let limit = 10 << 20;
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy {
            max_workspace_bytes: 256 << 10,
            ..CompactionPolicy::for_memory(Some(limit))
        };
        core.configure_ledger();
        let (writer_ceiling, _) = core.chunks.ledger().writer_limits();
        let ninety_percent = limit - limit / 10;
        assert!(
            writer_ceiling > ninety_percent + (256 << 10),
            "test requires W ({writer_ceiling}) above 90% ({ninety_percent})"
        );
        // Place accounted usage inside [90% * L, W) without allocating RAM.
        let target_used = ninety_percent + (128 << 10);
        let _pinned = core
            .chunks
            .ledger()
            .charge(Account::Runs, target_used - core.usage_all().used);
        assert!(core.usage_all().used >= ninety_percent);
        assert!(core.usage_all().used < writer_ceiling);
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
        let held = engine.core.compacting.lock().unwrap();
        let waits_before = engine.core.chunks.ledger().wait_count();
        engine.ks().put(b"new", b"value").unwrap();
        assert_eq!(
            engine.core.chunks.ledger().wait_count(),
            waits_before,
            "writer below the ceiling must never wait on memory"
        );
        drop(held);
    }

    #[test]
    fn admitted_charge_respects_ceiling_reserve_and_credit_step_bound() {
        let limit = 8 << 20;
        let engine = Engine::in_memory(Options {
            memory_limit: Some(limit),
            memtable_size: 4 << 20,
            target_run_len: 1 << 20,
            compression: Compression::Uncompressed,
            partitions: Some(2),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("bounded").unwrap();
        // Pre-warm both partitions so each already holds a checked-out 1 MiB
        // chunk (no fresh chunk checkout from an empty reserve during the race).
        for i in 0..32u32 {
            ks.put(&i.to_be_bytes(), b"seed").unwrap();
        }
        engine.core.chunks.trim();
        let base = engine.core.usage_all().used;
        let (writer_ceiling, reserve) = engine.core.chunks.ledger().writer_limits();
        // Pin runs so usage sits just below `W`.
        let pin_bytes = writer_ceiling.saturating_sub(base).saturating_sub(1024);
        let _pin = engine.core.chunks.ledger().charge(Account::Runs, pin_bytes);
        let step = crate::memtable::credit::STEP;
        let parts = engine.core.partitions.len();
        let max_puts = writer_ceiling + parts * step;
        let max_with_reserve = writer_ceiling + reserve + parts * step;

        let barrier = Barrier::new(2);
        let peak_put = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for t in 0..2u32 {
                let (ks, barrier, peak_put, ledger) =
                    (&ks, &barrier, &peak_put, engine.core.chunks.ledger());
                scope.spawn(move || {
                    barrier.wait();
                    for i in 0..64u32 {
                        let key = (t * 1000 + i).to_be_bytes();
                        if ks.put(&key, &[1u8; 512]).is_ok() {
                            peak_put.fetch_max(ledger.used(), Ordering::SeqCst);
                        }
                    }
                });
            }
        });
        let seen_put = peak_put.load(Ordering::SeqCst);
        assert!(
            seen_put <= max_puts,
            "put peak {seen_put} exceeded W ({writer_ceiling}) + {parts} * STEP ({step}) = {max_puts}"
        );

        // Now deletes in the populated keyspace may enter the reserve, staying
        // within W + D + K * STEP.
        let peak_del = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for t in 0..2u32 {
                let (ks, barrier, peak_del, ledger) =
                    (&ks, &barrier, &peak_del, engine.core.chunks.ledger());
                scope.spawn(move || {
                    barrier.wait();
                    for i in 0..64u32 {
                        let key = (t * 1000 + i).to_be_bytes();
                        if ks.delete(&key).is_ok() {
                            peak_del.fetch_max(ledger.used(), Ordering::SeqCst);
                        }
                    }
                });
            }
        });
        let seen_del = peak_del.load(Ordering::SeqCst);
        assert!(
            seen_del <= max_with_reserve,
            "delete peak {seen_del} exceeded W + D + {parts} * STEP = {max_with_reserve}"
        );
    }

    /// Writers hold memory up to `W`; dictionary training is a build and
    /// fits the build share above it, so it still trains a dictionary.
    #[test]
    fn leveled_a_keyspace_trains_a_dictionary_with_writers_at_the_ceiling() {
        let limit = 256 << 20;
        let engine = Engine::in_memory(Options {
            memory_limit: Some(limit),
            compression: Compression::Zstd,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("train").unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..6_000u32 {
            let mut out = format!("{{\"schema\":1,\"id\":{i},");
            for field in 0..24 {
                out.push_str(&format!(
                    "\"field-{field}\":\"vocabulary-1-{:04}-shared-content\",",
                    (i.wrapping_mul(2654435761) ^ field) % 2048
                ));
            }
            out.push('}');
            batch.put(&ks, &i.to_be_bytes(), out.as_bytes());
        }
        engine.write(&batch).unwrap();
        engine.flush().unwrap();
        engine.core.chunks.trim();
        assert!(engine.engine_stats().run_bytes >= crate::run::MIN_STORED);

        let ledger = engine.core.chunks.ledger();
        let (writer_ceiling, _) = ledger.writer_limits();
        let _writers = ledger.charge(Account::Runs, writer_ceiling - ledger.used());
        let job = engine
            .core
            .claim_training()
            .expect("training claims with writers at the ceiling");
        assert!(ledger.held(Account::BuildWorkspace) <= engine.core.resources.piece_bound());
        assert!(
            ledger.used() <= limit,
            "training pushed usage over the limit"
        );
        engine.core.train(job).unwrap();
        let context = engine.core.read_shared().keyspaces[&ks.id()]
            .dictionaries
            .clone();
        assert!(context.active().is_some(), "no dictionary was adopted");
    }

    /// Dictionary training is a build: its end returns its charge, so a
    /// writer it holds at the ceiling waits for it, rather than rotating a
    /// table or being refused, and resumes when it ends.
    #[test]
    fn leveled_a_full_writer_waits_for_dictionary_training_and_resumes() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            memtable_size: 4 << 20,
            compression: Compression::Zstd,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("train").unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..6_000u32 {
            let mut out = format!("{{\"schema\":1,\"id\":{i},");
            for field in 0..24 {
                out.push_str(&format!(
                    "\"field-{field}\":\"vocabulary-1-{:04}-shared-content\",",
                    (i.wrapping_mul(2654435761) ^ field) % 2048
                ));
            }
            out.push('}');
            batch.put(&ks, &i.to_be_bytes(), out.as_bytes());
        }
        engine.write(&batch).unwrap();
        engine.flush().unwrap();
        engine.core.chunks.trim();
        let training = engine
            .core
            .claim_training()
            .expect("the keyspace is eligible for training");
        let ledger = engine.core.chunks.ledger();
        assert!(ledger.held(Account::BuildWorkspace) > 0);
        // A table worth rotating: about 1 MiB of compressible input, above
        // the quiet-tail minimum.
        for i in 0..256u32 {
            ks.put(&(100_000 + i).to_be_bytes(), &[7; 4096]).unwrap();
        }
        let (writer_ceiling, _) = ledger.writer_limits();
        let _pin = ledger.charge(Account::Runs, writer_ceiling + (64 << 10) - ledger.used());
        let epoch = engine.core.cohorts.current_epoch();
        let waits = ledger.wait_count();
        let (rotated, done) = std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let ks = &ks;
            let writer = scope.spawn(move || done_tx.send(ks.put(b"after", b"v")).unwrap());
            let mut done = None;
            crate::test_support::wait_until(|| {
                done = done_rx.try_recv().ok();
                done.is_some() || ledger.wait_count() > waits
            });
            assert!(done.is_none(), "the writer passed the ceiling: {done:?}");
            drop(training);
            let done = done_rx.recv().unwrap();
            writer.join().unwrap();
            (engine.core.cohorts.current_epoch() != epoch, done)
        });
        assert!(done.is_ok(), "{done:?}");
        assert!(!rotated, "the writer rotated rather than wait for training");
    }

    #[test]
    fn a_writer_at_the_limit_waits_for_stale_versions_and_resumes() {
        let core = fixture(3);
        let limit = core.stats().used;
        let (built_tx, built_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let resume_rx = Mutex::new(resume_rx);
        let paused = std::sync::atomic::AtomicBool::new(false);
        *core.after_build.lock().unwrap() = Some(Arc::new(move || {
            if paused.swap(true, Ordering::SeqCst) {
                return;
            }
            built_tx.send(()).unwrap();
            resume_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }));
        let engine = start(core, limit);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let engine = &engine;
            scope.spawn(move || tx.send(engine.ks().put_seq(b"key", b"latest")).unwrap());
            built_rx.recv_timeout(HANG_GUARD).unwrap();
            let stats = engine.engine_stats();
            assert_eq!(stats.last_seq, 3);
            assert!(stats.used >= limit);
            assert!(stats.build_output_bytes > 0 && stats.build_workspace_bytes > 0);
            assert!(engine.background_status().unwrap().busy);
            assert!(rx.try_recv().is_err());
            assert_formula(stats);
            // The one pressure merge consumes every overlapping version.
            resume_tx.send(()).unwrap();
            assert_eq!(rx.recv_timeout(HANG_GUARD).unwrap(), Ok(4));
        });
        assert_eq!(engine.ks().get(b"key").unwrap().unwrap(), b"latest");
    }

    /// Chunks returned to the free reserve while a writer is over the limit
    /// do not send it round its admission loop without waiting.
    #[test]
    fn chunks_returned_during_admission_do_not_restart_it() {
        const BOUND: usize = 64;
        let core = fixture(1);
        settle(&core);
        let limit = core.stats().used;
        let pool = core.chunks.clone();
        let passes = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&passes);
        // Each pass returns one chunk after sampling, as a concurrent cleanup
        // would. Past the bound it stops, so a restarting loop ends and fails.
        *core.after_admit_sample.lock().unwrap() = Some(Arc::new(move || {
            if counted.fetch_add(1, Ordering::SeqCst) < BOUND {
                drop(pool.take());
            }
        }));
        let engine = start(core, limit);
        let error = engine.ks().put(b"new", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        let passes = passes.load(Ordering::SeqCst);
        assert!(passes <= 2, "admission restarted {passes} times");
    }

    /// When everything but the active table fills the writer ceiling and
    /// nothing is reclaimable, a full writer is refused rather than flush a
    /// table too small to matter. Overwriting one key otherwise flushes every
    /// few writes forever: each flush frees the overwritten versions, so the
    /// store never fills and the writer is never refused.
    #[test]
    fn a_full_writer_with_only_a_small_table_to_flush_is_refused() {
        let mut core = Core::new(&Options {
            memtable_size: 4 << 20,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        let limit = 16 << 20;
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.configure_ledger();
        let (writer_ceiling, _) = core.chunks.ledger().writer_limits();
        let worth_flushing = (writer_ceiling / MIN_TABLE_DIVISOR).min(core.quiet_tail_min());
        let room = worth_flushing / 2;
        // Stands in for runs with nothing to reclaim, leaving the table
        // `room` below the ceiling, without allocating it.
        let _runs = core
            .chunks
            .ledger()
            .charge(Account::Runs, writer_ceiling - room - core.usage_all().used);
        let options = Options {
            background_compaction: None,
            ..Options::default()
        };
        let engine = Engine::start(core, &options, None, None).unwrap();
        let ks = engine.ks();
        // Far more writes than `room` holds; without the refusal all succeed.
        let mut admitted = 0;
        let last = loop {
            match ks.put_seq(b"key", &[7; 4096]) {
                Ok(_) if admitted < 1_000 => admitted += 1,
                last => break last,
            }
        };
        assert!(admitted > 0, "the writer is open below the ceiling");
        assert!(
            matches!(last, Err(UpdateError::MemoryLimit { .. })),
            "a full writer with only a small table to flush is refused: {last:?}"
        );
        let stats = engine.engine_stats();
        assert_eq!(stats.run_bytes, 0, "no table was flushed");
        assert!(stats.memtable_bytes < worth_flushing);
    }

    /// A writer at the ceiling while level 0 is at its stop is relieved
    /// first by a compaction that lowers level 0. Here the stop is lowered
    /// to level 0's depth after the writer passed it, and the step frees the
    /// memory that held the writer back, so the write lands.
    #[test]
    fn relief_compacts_first_while_level_0_is_at_its_stop() {
        let mut core = Core::new(&Options::default());
        let limit = 64 << 20;
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.configure_ledger();
        let options = Options {
            background_compaction: None,
            ..Options::default()
        };
        let engine = Engine::start(core, &options, None, None).unwrap();
        let ks = engine.ks();
        for round in 0..2u8 {
            ks.put(b"key", &[round; 64]).unwrap();
            engine.flush().unwrap();
        }
        assert_eq!(engine.engine_stats().level0_flushes, 2);
        let ledger = engine.core.chunks.ledger();
        let (writer_ceiling, _) = ledger.writer_limits();
        // Stands in for memory a compaction step frees.
        let full = Arc::new(Mutex::new(Some(
            ledger.charge(Account::Runs, writer_ceiling - ledger.used()),
        )));
        let freed = Arc::clone(&full);
        *engine.core.on_compaction_step.lock().unwrap() = Some(Arc::new(move |_| {
            freed.lock().unwrap().take();
        }));
        let weak = Arc::downgrade(&engine.core);
        let once = AtomicBool::new(true);
        *engine.core.after_admit_sample.lock().unwrap() = Some(Arc::new(move || {
            if once.swap(false, Ordering::SeqCst) {
                weak.upgrade()
                    .unwrap()
                    .gates
                    .level0_stop
                    .store(2, Ordering::Release);
            }
        }));
        ks.put(b"key", b"after relief").unwrap();
        assert!(full.lock().unwrap().is_none(), "relief compacted level 0");
        assert!(engine.engine_stats().level0_flushes < 2);
        assert_eq!(ks.get(b"key").unwrap().unwrap(), b"after relief");
    }

    /// A core with four partitions, each writer in the tests below one of
    /// them, so that no writer joins another's write group.
    fn four_partitions() -> Core {
        Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            partitions: Some(4),
            ..Options::default()
        })
    }

    /// Holds the worker before it takes relief rounds until four puts, one
    /// per partition and each over its ceiling, have asked for relief, then
    /// lets it run and calls `then`. Returns the puts' results, the relief
    /// rounds asked for and reliefs finished, and the last sequence number.
    fn writers_at_the_ceiling(
        core: Core,
        then: impl FnOnce(),
    ) -> (Vec<Result<u64, UpdateError>>, (u64, u64), u64) {
        let (open_tx, open_rx) = mpsc::channel::<()>();
        let gate = Mutex::new(Some(open_rx));
        *core.before_relief.lock().unwrap() = Some(Arc::new(move || {
            if let Some(open) = gate.lock().unwrap().take() {
                open.recv().unwrap();
            }
        }));
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
        let partitions = engine.core.partitions.len();
        let mut keys: Vec<Option<[u8; 4]>> = vec![None; partitions];
        for key in (0u32..).map(u32::to_be_bytes) {
            keys[engine.core.partition_of(&key)].get_or_insert(key);
            if keys.iter().all(Option::is_some) {
                break;
            }
        }
        let signal = Arc::clone(engine.core.background.as_ref().unwrap());
        let results = std::thread::scope(|scope| {
            let threads: Vec<_> = keys
                .iter()
                .flatten()
                .map(|key| {
                    let engine = &engine;
                    scope.spawn(move || engine.ks().put_seq(key, b"v"))
                })
                .collect();
            crate::test_support::wait_until(|| signal.relief_counts().0 == partitions as u64);
            open_tx.send(()).unwrap();
            then();
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect()
        });
        (
            results,
            signal.relief_counts(),
            engine.engine_stats().last_seq,
        )
    }

    /// One relief answers every writer waiting at the ceiling. With nothing
    /// left to free, all are refused together, without a sequence number;
    /// waiting for a build, all are admitted once it ends, none asking twice.
    #[test]
    fn one_relief_answers_every_writer_waiting_at_the_ceiling() {
        let core = four_partitions();
        core.put(b"key", &[1; 4096]).unwrap();
        core.begin_flush().unwrap().build().publish();
        settle(&core);
        let limit = core.stats().used;
        let before = core.stats().last_seq;
        let (results, counts, after) = writers_at_the_ceiling(limited(core, limit), || {});
        assert_eq!(results.len(), 4);
        for result in &results {
            assert!(
                matches!(result, Err(UpdateError::MemoryLimit { .. })),
                "{result:?}"
            );
        }
        assert_eq!(counts, (4, 1), "one relief answers every waiting writer");
        assert_eq!(after, before);

        let core = limited(four_partitions(), 64 << 20);
        let ledger = Arc::clone(core.chunks.ledger());
        let (writer_ceiling, _) = ledger.writer_limits();
        // A build in flight, holding usage 1 MiB over the ceiling.
        let build = ledger.charge(
            Account::BuildWorkspace,
            writer_ceiling + (1 << 20) - ledger.used(),
        );
        let (results, (asked, _), _) = writers_at_the_ceiling(core, || drop(build));
        assert_eq!(results.len(), 4);
        for result in &results {
            assert!(result.is_ok(), "{result:?}");
        }
        assert_eq!(asked, 4, "no writer asked twice");
    }

    /// A writer over its ceiling when it samples usage is admitted once that
    /// memory is freed, though a finished build meanwhile returned a chunk to
    /// the pool: free chunks are not charged.
    #[test]
    fn a_chunk_returned_after_sampling_does_not_refuse_a_writer_that_fits() {
        let mut core = fixture(1);
        let snapshot = core.snapshot();
        core.put(b"key", &[9; 4096]).unwrap();
        core.begin_flush().unwrap().build().publish();
        settle(&core);
        let held = core.stats();
        assert!(held.snapshot_bytes > 0);
        let limit = held.used - held.snapshot_bytes / 2;
        let pool = core.chunks.clone();
        let snapshot = Mutex::new(Some(snapshot));
        // Once, after the writer sampled usage over its ceiling: the
        // snapshot that held it there goes, and a chunk enters the reserve.
        *core.after_admit_sample.lock().unwrap() = Some(Arc::new(move || {
            if let Some(snapshot) = snapshot.lock().unwrap().take() {
                drop(snapshot);
                drop(pool.take());
            }
        }));
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.configure_ledger();
        // No worker, so no pass can end the writer's loop differently.
        let options = Options {
            background_compaction: None,
            ..Options::default()
        };
        let engine = Engine::start(core, &options, None, None).unwrap();
        assert_eq!(engine.ks().put_seq(b"new", b"value"), Ok(3));
        let stats = engine.engine_stats();
        assert_eq!(stats.snapshot_bytes, 0);
    }

    /// The publisher stops after releasing the state lock, while its job
    /// still holds the flushed table.
    #[test]
    fn a_published_flush_counts_its_tables_until_they_are_freed() {
        let core = fixture(0);
        core.put(b"key", &[1; 4096]).unwrap();
        let charged = core.read_partition().active.memory().charged;
        let (parked, park) = mpsc::channel();
        let (resume, resumed) = mpsc::channel::<()>();
        let resumed = std::sync::Mutex::new(resumed);
        *core.after_flush_publish.lock().unwrap() = Some(Arc::new(move || {
            parked.send(()).unwrap();
            resumed.lock().unwrap().recv().unwrap();
        }));
        let during = std::thread::scope(|scope| {
            let publisher = scope.spawn(|| core.begin_flush().unwrap().build().publish());
            park.recv().unwrap();
            let usage = core.usage_all();
            resume.send(()).unwrap();
            publisher.join().unwrap();
            usage
        });
        assert_eq!(
            during.snapshots, charged,
            "a live flushed table is counted whole: memtables {} + snapshots {} vs charged {charged}",
            during.memtables, during.snapshots,
        );
        assert_eq!(core.stats().snapshot_bytes, 0, "the freed table is not");
    }

    /// A snapshot holds a flushed table whole, whether it was taken before
    /// the table's last writes or after it froze.
    #[test]
    fn a_snapshot_of_any_moment_holds_a_flushed_table_whole() {
        let core = fixture(0);
        core.put(b"key", &[1; 4096]).unwrap();
        let first = core.snapshot();
        let reused = core.snapshot();
        assert!(first.tables[0].same(&reused.tables[0]));
        core.put(b"other", &[2; 4096]).unwrap();
        let job = core.begin_flush().unwrap();
        let table = Arc::clone(job.claim.cohort().table(0).unwrap());
        assert_eq!(Arc::strong_count(&table), 2, "the cohort and this");
        let charged = table.memory().charged;
        drop(table);
        job.build().publish();
        assert_eq!(core.stats().snapshot_bytes, charged);
        drop((first, reused));
        assert_eq!(core.stats().snapshot_bytes, 0);

        core.put(b"key", &[3; 4096]).unwrap();
        let job = core.begin_flush().unwrap();
        let whole = core.snapshot();
        let charged = job.claim.cohort().table(0).unwrap().memory().charged;
        job.build().publish();
        assert_eq!(core.stats().snapshot_bytes, charged);
        drop(whole);
        assert_eq!(core.stats().snapshot_bytes, 0);
    }

    /// Views of one table share one retirement charge until the last of them
    /// is released, whichever that is.
    #[test]
    fn retired_memtables_follow_the_surviving_views() {
        for whole_first in [false, true] {
            let core = fixture(0);
            core.put(b"key", &[1; 4096]).unwrap();
            let before = core.snapshot();
            core.put(b"key", &[2; 4096]).unwrap();
            let job = core.begin_flush().unwrap();
            let whole = core.snapshot();
            job.build().publish();
            assert_memtable_ledger(&core, 0);
            let survivor = if whole_first {
                drop(whole);
                before
            } else {
                drop(before);
                whole
            };
            assert_memtable_ledger(&core, 0);
            assert_eq!(core.read_shared().retained().sources, 1);
            drop(survivor);
            assert_memtable_ledger(&core, 0);
            assert_eq!(core.read_shared().retained().bytes, 0);
        }
    }

    /// A merge workspace's decode buffers and contexts are charged with its
    /// build, so they are released with it, before publication.
    #[test]
    fn a_merge_workspace_holds_nothing_past_its_charged_build() {
        // Compressed blocks are decoded into the workspace's buffers.
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Zstd,
            ..Options::default()
        });
        for round in 0..3u32 {
            for key in 0..64u32 {
                core.put(
                    &key.to_be_bytes(),
                    format!("{round}-{key}-{}", "v".repeat(64)).as_bytes(),
                )
                .unwrap();
            }
            core.begin_flush().unwrap().build().publish();
        }
        let policy = CompactionPolicy {
            max_overlap: 1,
            ..core.policy
        };
        let job = core.begin_job(policy).unwrap().unwrap();
        let mut workspace = MergeWorkspace::new();
        let built = job.build_with_threads(&mut workspace, Some(1)).unwrap();
        assert!(built.output.workspace_bytes > 0, "the merge decoded blocks");
        let held = workspace.capacity() + workspace.context_bytes();
        let charged = core.stats().build_workspace_bytes;
        built.publish().unwrap();
        let after = core.stats().build_workspace_bytes;
        assert!(
            held <= charged && held <= after,
            "workspace holds {held} bytes; charged {charged} before and {after} after publication"
        );
        assert_eq!(held, 0);
    }

    #[test]
    fn replaced_values_are_counted_once_and_build_charges_unwind() {
        let core = fixture(0);
        core.put(b"key", b"old").unwrap();
        let snapshot = core.snapshot();
        core.put(b"key", b"new").unwrap();
        let stats = core.stats();
        assert!(stats.memtable_bytes >= stats.active.charged);
        assert!(stats.memtable_bytes - stats.active.charged < crate::memtable::credit::STEP);
        assert_eq!(stats.snapshot_bytes, 0);
        let before = stats.used;
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _charge = core.resources.admit_build(BuildClass::Piece, 2048);
            assert_eq!(core.stats().used, before + 2048);
            panic!("abandoned build");
        }));
        assert_eq!(core.stats().used, before);
        assert_eq!(core.stats().build_workspace_bytes, 0);
        assert_formula(core.stats());
        drop(snapshot);
    }

    #[test]
    fn pressure_reclaims_isolated_tombstones_below_normal_targets() {
        let core = fixture(0);
        core.delete(b"deleted").unwrap();
        core.begin_flush().unwrap().build().publish();
        core.chunks.trim();
        assert_eq!(core.stats().runs, 1);
        let tombstone = core.read_shared().only().runs[0].id;
        let limit = core.stats().used;
        let engine = start(core, limit);
        assert_eq!(engine.ks().put_seq(b"live", b"value"), Ok(2));
        // Relief may still be running when `put_seq` wakes and allocates a
        // memtable chunk over the small limit, flushing `"live"` into a new
        // run; the isolated tombstone run itself must have been reclaimed.
        assert!(
            engine
                .core
                .read_shared()
                .only()
                .runs
                .iter()
                .all(|run| run.id != tombstone && !run.run.reclaimable())
        );
        engine.wait_for_compaction().unwrap();
        assert!(engine.background_status().unwrap().compactions >= 1);
        assert_eq!(
            engine.ks().get(b"live").unwrap().as_deref(),
            Some(&b"value"[..])
        );
    }

    /// When the worker has panicked, a writer's own reclaiming compaction
    /// that meets damaged input fails the write as corruption, not as a
    /// memory limit, and uses no sequence number.
    #[test]
    fn a_failed_reclaim_after_a_worker_panic_reports_corruption() {
        let core = fixture(0);
        core.delete(b"deleted").unwrap();
        core.begin_flush().unwrap().build().publish();
        core.chunks.trim();
        let limit = core.stats().used;
        core.panic_worker.store(true, Ordering::Relaxed);
        core.fail_compaction.store(true, Ordering::SeqCst);
        let engine = start(core, limit);
        let last_seq = engine.engine_stats().last_seq;
        let error = engine.ks().put(b"live", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
        assert_eq!(engine.engine_stats().last_seq, last_seq);
    }

    /// A bottom run carrying a key filter (for example from a recovered
    /// checkpoint) is rewritten without it under pressure before refusing a
    /// write.
    #[test]
    fn pressure_drops_key_filters_of_runs_moved_to_the_bottom() {
        let core = fixture(0);
        for key in 0u32..2048 {
            core.put(&key.to_be_bytes(), b"v").unwrap();
        }
        while let Some(flush) = core.begin_flush() {
            flush.build().publish();
        }
        core.chunks.trim();
        {
            let mut state = core.write_shared();
            let id = state.only_id();
            let space = state.only_mut();
            let bottom: Vec<_> = space.runs.iter().map(|r| (1, 0, Arc::clone(r))).collect();
            space.levels = Levels::recovered(&bottom, 1, 10);
            state.published([id], &core.gates.level0_flushes, &core.gates.dir_version);
        }
        let stats = core.stats();
        assert!(stats.filter_bytes > 0);
        // Only the filters leave room for the write.
        let limit = stats.used - stats.filter_bytes / 2;
        let engine = start(core, limit);
        engine.ks().put(b"live", b"value").unwrap();
        // Admission can resume before the worker finishes dropping every filter.
        crate::test_support::wait_until(|| engine.engine_stats().filter_bytes == 0);
    }

    #[test]
    fn remaining_options_validate_their_ranges() {
        let cases = [
            (
                Options {
                    memory_limit: Some(options::MIN_MEMORY_LIMIT - 1),
                    ..Options::default()
                },
                "Options::memory_limit",
            ),
            (
                Options {
                    memtable_size: ENTRY_OVERHEAD + MAX_PREFIX_LEN - 1,
                    ..Options::default()
                },
                "Options::memtable_size",
            ),
            (
                Options {
                    memtable_size: usize::MAX,
                    ..Options::default()
                },
                "Options::memtable_size",
            ),
            (
                Options {
                    background_threads: 0,
                    ..Options::default()
                },
                "Options::background_threads",
            ),
            (
                Options {
                    level_ratio: 1,
                    ..Options::default()
                },
                "Options::level_ratio",
            ),
            (
                Options {
                    block_size: 0,
                    ..Options::default()
                },
                "Options::block_size",
            ),
            (
                Options {
                    block_size: MAX_BLOCK_SIZE + 1,
                    ..Options::default()
                },
                "Options::block_size",
            ),
        ];
        for (options, setting) in cases {
            let error = Engine::in_memory(options).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Config, "{error}");
            assert!(error.to_string().contains(setting), "{error}");
        }
        assert_eq!(Options::default().memory_limit, None);
        Engine::in_memory(Options {
            memory_limit: Some(options::MIN_MEMORY_LIMIT),
            ..Options::default()
        })
        .unwrap();
        // Below the minimum only through the core: nothing fits, so even an
        // empty engine refuses a write and an empty batch uses no sequence.
        let engine = start(Core::new(&Options::default()), 0);
        assert_eq!(engine.write_seq(&WriteBatch::new()), Ok(0));
        let ks = engine.keyspace("limited").unwrap();
        assert_eq!(
            ks.put_seq(b"a", b"v"),
            Err(UpdateError::MemoryLimit { used: 0, limit: 0 })
        );
        assert_eq!(
            ks.put(b"a", b"v").unwrap_err().kind(),
            ErrorKind::MemoryLimit
        );
    }

    #[test]
    fn recovered_live_data_needs_no_speculative_rewrite_to_refuse_a_write() {
        let core = fixture(1);
        settle(&core);
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
        let directory = std::env::temp_dir().join(format!(
            "tessera-resources-live-recovery-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&directory);
        engine.checkpoint_to(&directory).unwrap();
        engine.close().unwrap();
        // Recovered as `Engine::open` does, under a limit below the minimum
        // option, so that the live data alone exceeds it.
        let (core, _) = checkpoint::recover(&directory, &Options::default())
            .unwrap()
            .unwrap();
        let recovered = start(core, 1);
        assert!(!recovered.core.read_state().only().runs[0].run.reclaimable());
        let error = recovered.ks().put(b"new", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        assert_eq!(recovered.background_status().unwrap().compactions, 0);
        recovered.close().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn writers_readers_snapshots_and_checkpoints_finish_at_the_limit() {
        let (tx, rx) = mpsc::channel();
        let supervisor = std::thread::spawn(move || {
            let engine = Arc::new(if waves::enabled() {
                let e = Engine::in_memory(Options {
                    memory_limit: Some(32 << 20),
                    memtable_size: 64 << 10,
                    compression: Compression::Uncompressed,
                    ..Options::default()
                })
                .unwrap();
                for value in 0..3 {
                    e.ks().put(b"key", &[value; 4096]).unwrap();
                    e.flush().unwrap();
                }
                e.wait_for_compaction().unwrap();
                e
            } else {
                let core = fixture(3);
                let limit = core.stats().used;
                start(core, limit)
            });
            let pressure = engine.core.waves.as_ref().map(|_| {
                let ledger = engine.core.chunks.ledger();
                ledger.charge(
                    crate::ledger::Account::Retained,
                    ledger.writer_limits().0 - ledger.used(),
                )
            });
            let barrier = Barrier::new(5);
            let directory = std::env::temp_dir().join(format!(
                "tessera-resources-concurrent-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&directory);
            let rejected = AtomicUsize::new(0);
            std::thread::scope(|scope| {
                for writer in 0..2u32 {
                    let (engine, barrier, rejected) = (&engine, &barrier, &rejected);
                    scope.spawn(move || {
                        barrier.wait();
                        for value in 0..80u32 {
                            match engine.ks().put(&writer.to_be_bytes(), &value.to_be_bytes()) {
                                Ok(()) => {}
                                Err(error) if error.kind() == ErrorKind::MemoryLimit => {
                                    rejected.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(error) => panic!("{error}"),
                            }
                        }
                    });
                }
                let (engine, barrier, directory) = (&engine, &barrier, &directory);
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..8 {
                        engine.checkpoint_to(directory).unwrap();
                        let recovered = Engine::open(directory, Options::default()).unwrap();
                        recovered.close().unwrap();
                    }
                });
                scope.spawn(|| {
                    barrier.wait();
                    let ks = engine.ks();
                    for _ in 0..160 {
                        ks.get(b"key").unwrap();
                        let snapshot = engine.snapshot();
                        let mut reader = snapshot.reader();
                        let mut scan = reader.range(&ks, ..);
                        let mut previous = None::<Vec<u8>>;
                        while let Some((key, _)) = scan.next().unwrap() {
                            if let Some(previous) = &previous {
                                assert!(previous.as_slice() < key);
                            }
                            previous = Some(key.to_vec());
                        }
                    }
                });
                barrier.wait();
            });
            drop(pressure);
            if engine.core.waves.is_some() {
                assert!(rejected.load(Ordering::Relaxed) > 0);
                engine.wait_for_compaction().unwrap();
            }
            assert_formula(engine.engine_stats());
            drop(engine);
            std::fs::remove_dir_all(directory).unwrap();
            tx.send(()).unwrap();
        });
        rx.recv_timeout(HANG_GUARD)
            .expect("resource-pressure operations must not deadlock");
        supervisor.join().unwrap();
    }

    #[test]
    fn admit_waits_for_published_flush_to_release_tables() {
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Zstd,
            ..Options::default()
        });
        core.put(b"compressible", &[0u8; 32 << 10]).unwrap();
        core.chunks.trim();
        // Freezing returns unused active credit; pressure here must come
        // from the table storage, which remains until publication cleanup.
        let stats = core.stats();
        let limit = stats.used - (stats.memtable_bytes - stats.active.charged);
        let (published_tx, published_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        *core.after_flush_publish.lock().unwrap() = Some(Arc::new(move || {
            published_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
        }));
        let engine = start(core, limit);
        std::thread::scope(|scope| {
            // Disconnect the hook on an assertion failure before joining threads.
            let release = release_tx;
            let flusher = scope.spawn(|| engine.flush().unwrap());
            published_rx.recv().unwrap();
            let stats = engine.engine_stats();
            assert_eq!(stats.frozen_tables, 0);
            assert!(stats.retained_bytes > 0 && stats.used >= limit);
            let before = engine.core.chunks.ledger().wait_count();
            let (tx, rx) = mpsc::channel();
            let engine_ref = &engine;
            let writer = scope.spawn(move || {
                tx.send(engine_ref.ks().put_seq(b"after-flush", b"x"))
                    .unwrap();
            });
            let mut returned = None;
            crate::test_support::wait_until(|| {
                returned = rx.try_recv().ok();
                returned.is_some() || engine.core.chunks.ledger().wait_count() > before
            });
            let waited = returned.is_none();
            release.send(()).unwrap();
            flusher.join().unwrap();
            let result = returned.unwrap_or_else(|| rx.recv().unwrap());
            assert_eq!(result, Ok(2));
            assert!(waited, "writer returned before flush cleanup");
            writer.join().unwrap();
        });
        assert_eq!(
            engine.ks().get(b"after-flush").unwrap().as_deref(),
            Some(&b"x"[..])
        );
    }

    #[test]
    fn admit_rechecks_level0_stop_after_wait_for_flush() {
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Zstd,
            ..Options::default()
        });
        for i in 0..3u8 {
            core.put(&[i], b"v").unwrap();
            core.begin_flush().unwrap().build().publish();
        }
        // Leave compressible data in `active`: flushing it pushes level 0 to
        // `level0_stop` (4) while compression drops `used` below `limit`.
        core.put(b"compressible", &[0u8; 32 << 10]).unwrap();
        core.chunks.trim();
        // Freezing returns unused active credit; pressure here must come
        // from the table storage, which remains until publication cleanup.
        let stats = core.stats();
        let limit = stats.used - (stats.memtable_bytes - stats.active.charged);
        core.gates.level0_stop.store(4, Ordering::Release);
        let (build_tx, build_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let resume_rx = Mutex::new(resume_rx);
        *core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
            build_tx.send(()).unwrap();
            resume_rx.lock().unwrap().recv().unwrap();
        }));
        let engine = start(core, limit);
        let ks = engine.ks();

        std::thread::scope(|scope| {
            let resume = resume_tx;
            let (tx, rx) = mpsc::channel();
            let ks = &ks;
            let writer = scope.spawn(move || {
                tx.send(ks.put_seq(b"past-stop", b"x")).unwrap();
            });
            // Relief rotated the table; hold compaction from here, so that
            // level 0 stays at its stop once the flush publishes.
            build_rx.recv().unwrap();
            let compact_hold = engine.core.compacting.lock().unwrap();
            crate::test_support::wait_until(|| engine.core.chunks.ledger().wait_count() > 0);
            resume.send(()).unwrap();
            crate::test_support::wait_until(|| {
                assert!(
                    rx.try_recv().is_err(),
                    "writer slipped past level0_stop without waiting"
                );
                engine.core.level0_waits.load(Ordering::SeqCst) > 0
            });
            assert_eq!(engine.engine_stats().level0_flushes, 4);
            assert!(rx.try_recv().is_err());
            drop(compact_hold);
            assert_eq!(rx.recv().unwrap(), Ok(5));
            writer.join().unwrap();
        });
        assert_eq!(ks.get(b"past-stop").unwrap().as_deref(), Some(&b"x"[..]));
    }

    #[test]
    fn admission_waits_for_published_tables_to_drop_after_flusher_panic() {
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Zstd,
            ..Options::default()
        });
        core.put(b"p", b"1").unwrap();
        drop(core.begin_flush().unwrap());
        core.put(b"big", &[0u8; 48 << 10]).unwrap();
        core.chunks.trim();
        let limit = 512 << 10;
        *core.before_flush_build.lock().unwrap() =
            Some(Arc::new(|| panic!("injected flusher panic")));
        let engine = start(core, limit);
        crate::test_support::wait_until(|| engine.core.cohorts.failure().is_some());
        engine.core.flush_synchronously_up_to(u64::MAX);
        engine.core.chunks.trim();

        let (published_tx, published_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        *engine.core.after_flush_publish.lock().unwrap() = Some(Arc::new(move || {
            published_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }));

        let ks = engine.ks();
        let result = std::thread::scope(|scope| {
            let engine_ref = &engine;
            let publisher = scope.spawn(move || {
                engine_ref.core.begin_flush().unwrap().build().publish();
            });
            published_rx.recv_timeout(HANG_GUARD).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let ks_ref = &ks;
            let waits_before = engine.core.chunks.ledger().wait_count();
            let writer = scope.spawn(move || {
                done_tx.send(ks_ref.put(b"after", b"ok")).unwrap();
            });
            let mut early = None;
            crate::test_support::wait_until(|| {
                if let Ok(res) = done_rx.try_recv() {
                    early = Some(res);
                    return true;
                }
                engine.core.chunks.ledger().wait_count() > waits_before
            });
            release_tx.send(()).unwrap();
            publisher.join().unwrap();
            let res = early.unwrap_or_else(|| done_rx.recv_timeout(HANG_GUARD).unwrap());
            writer.join().unwrap();
            res
        });
        assert!(
            result.is_ok(),
            "writer failed instead of waiting for published tables to drop: {result:?}"
        );
        assert_eq!(ks.get(b"after").unwrap().as_deref(), Some(&b"ok"[..]));
        let _ = engine.close();
    }

    #[test]
    fn admission_does_not_force_tiny_rotation_while_flush_in_flight() {
        let core = Core::new(&Options {
            memtable_size: 64 << 10,
            max_frozen_memtables: 2,
            target_run_len: 8 << 10,
            compression: Compression::Zstd,
            ..Options::default()
        });
        core.put(b"big", &[0u8; 48 << 10]).unwrap();
        drop(core.begin_flush().unwrap());
        core.put(b"tiny", b"1").unwrap();
        core.chunks.trim();
        let used_now = core.usage_all().used;
        let limit = used_now - 1024;
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        *core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
            started_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }));
        let engine = start(core, limit);
        started_rx.recv_timeout(HANG_GUARD).unwrap();

        let ks = engine.ks();
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let ks_ref = &ks;
            let writer = scope.spawn(move || {
                ks_ref.put(b"next", b"2").unwrap();
                done_tx.send(()).unwrap();
            });
            crate::test_support::wait_until(|| engine.core.chunks.ledger().wait_count() > 0);
            release_tx.send(()).unwrap();
            done_rx.recv_timeout(HANG_GUARD).unwrap();
            writer.join().unwrap();
        });
        assert_eq!(
            engine.core.cohorts.current_epoch(),
            1,
            "admission waiter forced a tiny rotation while a flush was already in flight"
        );
        assert_eq!(ks.get(b"tiny").unwrap().as_deref(), Some(&b"1"[..]));
        assert_eq!(ks.get(b"next").unwrap().as_deref(), Some(&b"2"[..]));
        engine.close().unwrap();
    }

    #[test]
    fn admission_reclaims_runs_before_rotating_a_tiny_active_table() {
        let core = fixture(3);
        core.put(b"tiny", b"1").unwrap();
        core.chunks.trim();
        // Choose `limit` so the writer ceiling `W = limit - B - D` sits 1 KiB
        // below current usage, so reclaiming the two stale 4 KiB runs drops
        // usage below `W` without rotating the tiny active table.
        let used = core.usage_all().used;
        let limit = (used - 1024) * 8 / 7 + (core.memtable_budget / 8) * 8 / 7;
        let rotations_before = core.cohorts.current_epoch();
        let engine = start(core, limit);
        let (writer_ceiling, _) = engine.core.chunks.ledger().writer_limits();
        assert!(
            used > writer_ceiling && used - writer_ceiling < 4096,
            "used {used}, writer_ceiling {writer_ceiling}"
        );
        engine.ks().put(b"after", b"2").unwrap();
        assert_eq!(
            engine.core.cohorts.current_epoch(),
            rotations_before,
            "reclaimable runs should free space without rotating a tiny active table"
        );
        assert_eq!(
            engine.ks().get(b"tiny").unwrap().as_deref(),
            Some(&b"1"[..])
        );
        assert_eq!(
            engine.ks().get(b"after").unwrap().as_deref(),
            Some(&b"2"[..])
        );
        engine.close().unwrap();
    }
}
