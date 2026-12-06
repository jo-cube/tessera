//! Writer admission and accounting of temporary maintenance allocations.
//! Shared sources are charged once; workspace bounds reserve transient room.
//! Maintenance can finish above the budget so it can reclaim writer space.

use super::*;
use crate::ledger::{Account, Admitted, BuildClass, Ledger};
use std::sync::atomic::Ordering;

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
    pub(super) read_locks: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) catalog_read_locks: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) read_lock_wait_ns: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_groups: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) grouped_writes: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) write_group_sizes: [std::sync::atomic::AtomicU64; combiner::GROUP_SIZE_BUCKETS],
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
        self.write_group_sizes[combiner::group_size_bucket(size)].fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one state-lock acquisition and the time from `start` until it
    /// held the lock, the writer-priority gate included.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn note_lock(&self, exclusive: bool, start: std::time::Instant) {
        let ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let (count, wait) = if exclusive {
            (&self.write_locks, &self.write_lock_wait_ns)
        } else {
            (&self.read_locks, &self.read_lock_wait_ns)
        };
        count.fetch_add(1, Ordering::Relaxed);
        wait.fetch_add(ns, Ordering::Relaxed);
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
            pool_reserve: ledger.held(Account::PoolReserve),
            build_output: ledger.held(Account::BuildOutput),
            build_workspace: ledger.held(Account::BuildWorkspace),
            directory: ledger.held(Account::Directory),
            readers: ledger.held(Account::Readers),
            ..Usage::default()
        }
    }

    pub(super) fn usage_stats(&self, shared: &SharedState) -> Usage {
        let mut usage = self.usage_all();
        let (_, in_use, cap, _) = self.chunks.accounting();
        usage.pool_in_use = in_use;
        usage.pool_cap = cap;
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

    /// Waits for memory to be freed: `briefly`, or until a build returns its
    /// estimates if any is charged.
    fn wait_for_publication_unlocked(&self, briefly: bool) {
        let builds_idle = |ledger: &Ledger| {
            !briefly
                && ledger.held(Account::BuildOutput) == 0
                && ledger.held(Account::BuildWorkspace) == 0
        };
        #[cfg(feature = "diagnostics")]
        let waiting = || (self.resources.waiting(), self.resources.memory_waiting());
        #[cfg(not(feature = "diagnostics"))]
        let waiting = || ();
        self.chunks
            .ledger()
            .wait(builds_idle, briefly.then_some(SOFT_WAIT), waiting);
    }

    /// Admits a writer to partition `p` for memory and level 0. The caller
    /// checks ingest gates for its own keys under the returned lock.
    pub(super) fn admit_at<'s>(
        &'s self,
        part: PartWriteGuard<'s>,
        p: usize,
    ) -> Result<PartWriteGuard<'s>, UpdateError> {
        if !self.level0_full() {
            let Some(limit) = self.memory_limit else {
                return Ok(part);
            };
            let soft = limit - limit / 10;
            if self.chunks.ledger().totals().used() < soft {
                return Ok(part);
            }
        }
        drop(part);
        loop {
            self.admit_unlocked()?;
            let part = self.write_partition_at(p);
            if !self.level0_full() {
                return Ok(part);
            }
            drop(part);
        }
    }

    /// Evicts cached records worth the usage above `soft`, the first memory
    /// a waiting writer takes back; returns the bytes freed.
    fn shed_records(&self, used: usize, soft: usize) -> usize {
        match &self.records {
            Some(records) if used >= soft => records.shed(used - soft),
            _ => 0,
        }
    }

    pub(super) fn admit_unlocked(&self) -> Result<(), UpdateError> {
        self.wait_for_level0_unlocked()
            .map_err(UpdateError::Compaction)?;
        let Some(limit) = self.memory_limit else {
            return Ok(());
        };
        let soft = limit - limit / 10;
        let used = self.usage_all().used;
        let used = used - self.shed_records(used, soft);
        if used < soft {
            return Ok(());
        }
        if used < limit {
            if let Some(signal) = &self.background {
                signal.request();
            }
            self.wait_for_publication_unlocked(true);
        }
        loop {
            self.wait_for_level0_unlocked()
                .map_err(UpdateError::Compaction)?;
            // Free reserve is immediately reclaimable and must never cause refusal.
            self.chunks.trim();
            #[cfg(test)]
            {
                let hook = self.after_admit_trim.lock().unwrap().clone();
                if let Some(hook) = hook {
                    hook();
                }
            }
            let (usage, active_charged, epoch, pending_cohort) = {
                let parts = self.read_all_partitions();
                // Sample cohort state before usage: cleanup can release tables
                // and their charges without taking partition locks.
                let (epoch, pending_cohort) = self.cohorts.admission_state();
                let active_charged = parts.iter().fold(0usize, |sum, part| {
                    sum.saturating_add(part.active.memory().charged)
                });
                (self.usage_all(), active_charged, epoch, pending_cohort)
            };
            // Cleanup can return chunks to the free reserve after the trim
            // above. That reserve is freed on demand, so it never counts
            // against the writer, and every pass below either returns,
            // rotates, or waits on a signal.
            let held = usage.used.saturating_sub(usage.pool_reserve);
            if held - self.shed_records(held, soft) < limit {
                if usage.used >= limit {
                    self.chunks.trim();
                }
                return Ok(());
            }
            if let Some(target) = pending_cohort {
                #[cfg(feature = "diagnostics")]
                let (_waiting, _flush) = (self.resources.waiting(), self.resources.flush_waiting());
                self.wait_for_cohort(target);
                continue;
            }
            if usage.build_output != 0 || usage.build_workspace != 0 {
                self.wait_for_publication_unlocked(false);
                continue;
            }
            let options = CompactionPolicy {
                reclaim: true,
                max_overlap: 1,
                ..self.policy
            };
            let fit = options
                .fit(self.target_run_len, self.level0_stop())
                .with_block_size(self.target_block_compressed);
            let reclaim_idle = self
                .read_shared()
                .keyspaces
                .values()
                .all(|space| matches!(space.levels.plan_reclaim(&fit), Plan::Idle));
            if active_charged > 0 && (active_charged >= self.quiet_tail_min() || reclaim_idle) {
                self.rotate_all(Some(epoch), 0, true, true);
                continue;
            }
            if reclaim_idle {
                return Err(UpdateError::MemoryLimit {
                    used: usage.used,
                    limit,
                });
            }
            #[cfg(feature = "diagnostics")]
            let waiting = self.resources.waiting();
            #[cfg(feature = "diagnostics")]
            let memory_waiting = self.resources.memory_waiting();
            self.reclaim.store(true, Ordering::SeqCst);
            let waited = self
                .background
                .as_ref()
                .map(|signal| signal.wait_for(|| self.usage_all().used < limit));
            if waited.is_none() || waited.is_some_and(|result| result.is_err()) {
                // Maintenance can still run after a worker panic. A corrupt
                // input cannot reclaim memory and must not leave a writer
                // waiting; the writer learns what failed.
                self.compact(options, &mut MergeWorkspace::new())
                    .map_err(UpdateError::Compaction)?;
            }
            #[cfg(feature = "diagnostics")]
            drop((memory_waiting, waiting));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Barrier, mpsc};
    use std::time::{Duration, Instant};

    fn estimates(progress: &Progress) -> (usize, usize) {
        (
            progress.ledger.held(Account::BuildOutput),
            progress.ledger.held(Account::BuildWorkspace),
        )
    }

    /// Workspace allowances as large as an unlimited bound saturate instead of
    /// overflowing, and release back to zero.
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
    }

    #[test]
    fn workspace_resize_saturates_after_saturated_build() {
        let progress = Progress::default();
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

    fn start(mut core: Core, limit: usize) -> Engine {
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.chunks.ledger().configure_background(
            core.policy.max_workspace_bytes,
            crate::run::workspace_estimate_for([], core.target_block_compressed),
            Some(limit),
        );
        Engine::start(core, &Options::default(), None, None).unwrap()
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
                + stats.pool_reserve_bytes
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
            + stats.pool_reserve_bytes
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
        let core = Core::new(&Options {
            memtable_size: 1 << 20,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        let ledger = Arc::clone(core.chunks.ledger());
        for key in 0u32..1024 {
            core.put(&key.to_be_bytes(), &[1; 64]).unwrap();
            assert_memtable_ledger(&core, (64 << 10) - 1);
        }
        let discarded = core.snapshot();
        core.put(b"overwritten", &[4; 4096]).unwrap();
        assert!(core.read_partition().active.memory().pinned > 0);
        drop(discarded);
        assert_eq!(core.read_partition().active.memory().pinned, 0);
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
    fn limited_writes_with_room_take_no_catalog_read_lock() {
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

    #[test]
    fn writes_below_the_limit_proceed_and_account_for_pool_padding() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(16 << 20),
            ..Options::default()
        })
        .unwrap();
        for value in 0..100u32 {
            engine.ks().put(b"key", &value.to_be_bytes()).unwrap();
        }
        let stats = engine.engine_stats();
        assert!(stats.used < 16 << 20);
        assert!(stats.pool_unaccounted_bytes > stats.active.charged);
        assert!(stats.memtable_bytes >= stats.active.charged);
        assert!(stats.memtable_bytes - stats.active.charged < crate::memtable::credit::STEP);
        assert_formula(stats);
    }

    #[test]
    fn soft_pressure_wait_is_bounded_even_while_compaction_is_blocked() {
        let core = fixture(1);
        settle(&core);
        let used = core.stats().used;
        let engine = start(core, used + used / 10);
        let held = engine.core.compacting.lock().unwrap();
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let engine = &engine;
            scope.spawn(move || tx.send(engine.ks().put(b"new", b"value")).unwrap());
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap().is_ok());
        });
        drop(held);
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
            resume_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }));
        let engine = start(core, limit);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let engine = &engine;
            scope.spawn(move || tx.send(engine.ks().put_seq(b"key", b"latest")).unwrap());
            built_rx.recv_timeout(Duration::from_secs(2)).unwrap();
            let stats = engine.engine_stats();
            assert_eq!(stats.last_seq, 3);
            assert!(stats.used >= limit);
            assert!(stats.build_output_bytes > 0 && stats.build_workspace_bytes > 0);
            assert!(engine.background_status().unwrap().busy);
            assert!(rx.try_recv().is_err());
            assert_formula(stats);
            // The one pressure merge consumes every overlapping version.
            resume_tx.send(()).unwrap();
            assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), Ok(4));
        });
        assert_eq!(engine.ks().get(b"key").unwrap().unwrap(), b"latest");
    }

    #[test]
    fn live_data_at_the_limit_returns_promptly_without_a_sequence() {
        let core = fixture(1);
        settle(&core);
        let limit = core.stats().used;
        let engine = start(core, limit);
        let before = engine.engine_stats().last_seq;
        let began = Instant::now();
        assert!(
            matches!(engine.ks().put_seq(b"new", b"value"), Err(UpdateError::MemoryLimit { used, limit: found }) if used >= limit && found == limit)
        );
        let error = engine.ks().put(b"new", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        assert!(began.elapsed() < Duration::from_secs(1));
        assert_eq!(engine.engine_stats().last_seq, before);
        assert_eq!(engine.write_seq(&WriteBatch::new()), Ok(before));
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
        // Each pass returns one chunk after the trim, as a concurrent cleanup
        // would. Past the bound it stops, so a restarting loop ends and fails.
        *core.after_admit_trim.lock().unwrap() = Some(Arc::new(move || {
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

    #[test]
    fn snapshot_sources_raise_used_and_release_relaxes_writer_pressure() {
        let core = fixture(1);
        let snapshot = core.snapshot();
        core.put(b"key", &[9; 4096]).unwrap();
        core.begin_flush().unwrap().build().publish();
        settle(&core);
        let held = core.stats();
        assert!(held.snapshot_bytes > 0);
        assert_eq!(held.snapshot_bytes, held.retained_bytes);
        let limit = held.used - held.snapshot_bytes / 2;
        let engine = start(core, limit);
        let error = engine.ks().put(b"new", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        assert_formula(engine.engine_stats());
        let mut logical = crate::run::LogicalWorkspace::default();
        let found = snapshot
            .get(snapshot.only().unwrap(), b"key", &mut logical)
            .unwrap()
            .unwrap();
        assert_eq!(found.value, [0; 4096]);
        drop(snapshot);
        let released = engine.engine_stats();
        assert_eq!(released.snapshot_bytes, 0);
        assert!(released.used < held.used);
        assert_eq!(engine.ks().put_seq(b"new", b"value"), Ok(3));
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

    /// Snapshots of the active table are views that share its family and
    /// never reference the frozen table, so only a snapshot taken after the
    /// table froze holds it whole.
    #[test]
    fn only_a_snapshot_taken_after_freezing_holds_a_flushed_table_whole() {
        let core = fixture(0);
        core.put(b"key", &[1; 4096]).unwrap();
        let first = core.snapshot();
        let reused = core.snapshot();
        assert!(Arc::ptr_eq(&first.tables[0], &reused.tables[0]));
        core.put(b"other", &[2; 4096]).unwrap();
        let job = core.begin_flush().unwrap();
        let table = Arc::clone(job.claim.cohort().table(0).unwrap());
        assert_eq!(Arc::strong_count(&table), 2, "the cohort and this");
        let (held, charged) = (table.held_by_snapshots(), table.memory().charged);
        assert!(0 < held && held < charged, "held {held} of {charged}");
        drop(table);
        job.build().publish();
        assert_eq!(core.stats().snapshot_bytes, held);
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
    fn pinned_history_is_counted_once_and_build_charges_unwind() {
        let core = fixture(0);
        core.put(b"key", b"old").unwrap();
        let snapshot = core.snapshot();
        core.put(b"key", b"new").unwrap();
        let stats = core.stats();
        assert!(stats.active.pinned > 0);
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
        let limit = core.stats().used;
        let engine = start(core, limit);
        assert_eq!(engine.ks().put_seq(b"live", b"value"), Ok(2));
        assert_eq!(engine.engine_stats().runs, 0);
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
            let core = fixture(3);
            let limit = core.stats().used;
            let engine = Arc::new(start(core, limit));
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
            assert_formula(engine.engine_stats());
            drop(engine);
            std::fs::remove_dir_all(directory).unwrap();
            tx.send(()).unwrap();
        });
        rx.recv_timeout(Duration::from_secs(15))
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
            let before = engine.core.cohorts.waits.load(Ordering::SeqCst);
            let (tx, rx) = mpsc::channel();
            let engine_ref = &engine;
            let writer = scope.spawn(move || {
                tx.send(engine_ref.ks().put_seq(b"after-flush", b"x"))
                    .unwrap();
            });
            let mut returned = None;
            crate::test_support::wait_until(|| {
                returned = rx.try_recv().ok();
                returned.is_some() || engine.core.cohorts.waits.load(Ordering::SeqCst) > before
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
        let compact_hold = engine.core.compacting.lock().unwrap();

        std::thread::scope(|scope| {
            let resume = resume_tx;
            let (tx, rx) = mpsc::channel();
            let ks = &ks;
            let writer = scope.spawn(move || {
                tx.send(ks.put_seq(b"past-stop", b"x")).unwrap();
            });
            build_rx.recv().unwrap();
            crate::test_support::wait_until(|| {
                engine.core.cohorts.waits.load(Ordering::SeqCst) > 0
            });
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
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }));

        let ks = engine.ks();
        let result = std::thread::scope(|scope| {
            let engine_ref = &engine;
            let publisher = scope.spawn(move || {
                engine_ref.core.begin_flush().unwrap().build().publish();
            });
            published_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let (done_tx, done_rx) = mpsc::channel();
            let ks_ref = &ks;
            let waits_before = engine.core.cohorts.waits.load(Ordering::SeqCst);
            let writer = scope.spawn(move || {
                done_tx.send(ks_ref.put(b"after", b"ok")).unwrap();
            });
            let mut early = None;
            crate::test_support::wait_until(|| {
                if let Ok(res) = done_rx.try_recv() {
                    early = Some(res);
                    return true;
                }
                engine.core.cohorts.waits.load(Ordering::SeqCst) > waits_before
            });
            release_tx.send(()).unwrap();
            publisher.join().unwrap();
            let res =
                early.unwrap_or_else(|| done_rx.recv_timeout(Duration::from_secs(5)).unwrap());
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
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }));
        let engine = start(core, limit);
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let ks = engine.ks();
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let ks_ref = &ks;
            let writer = scope.spawn(move || {
                ks_ref.put(b"next", b"2").unwrap();
                done_tx.send(()).unwrap();
            });
            crate::test_support::wait_until(|| {
                engine.core.cohorts.waits.load(Ordering::SeqCst) > 0
            });
            release_tx.send(()).unwrap();
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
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
        let limit = core.usage_all().used - 1024;
        let rotations_before = core.cohorts.current_epoch();
        let engine = start(core, limit);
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
