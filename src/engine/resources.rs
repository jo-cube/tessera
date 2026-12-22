//! Writer admission and accounting of temporary maintenance allocations.
//! Shared sources are charged once; workspace bounds reserve transient room.
//! Maintenance can finish above the budget so it can reclaim writer space.

use super::*;
use crate::ledger::Account;
#[cfg(test)]
use crate::ledger::Ledger;
#[cfg(any(test, feature = "diagnostics"))]
use std::sync::atomic::Ordering;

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
#[cfg(any(test, feature = "diagnostics"))]
pub(super) struct Progress {
    #[cfg(feature = "diagnostics")]
    pub(super) writer_wait_ns: std::sync::atomic::AtomicU64,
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
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) dictionary_trainings: std::sync::atomic::AtomicU64,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) dictionary_adoptions: std::sync::atomic::AtomicU64,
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

#[cfg(any(test, feature = "diagnostics"))]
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
    #[cfg(feature = "diagnostics")]
    pub(super) fn read_locks(&self) -> u64 {
        self.read_locks
            .iter()
            .map(|stripe| stripe.0.load(Ordering::Relaxed))
            .sum()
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
}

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

    pub(super) fn usage_stats(&self, _shared: &SharedState) -> Usage {
        let mut usage = self.usage_all();
        let (free, in_use, cap, _) = self.chunks.accounting();
        usage.pool_reserve = free;
        usage.pool_in_use = in_use;
        usage.pool_cap = cap;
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
            let pool = &self.waves;
            missing.into_iter().all(|id| {
                pool.picture(id)
                    .is_some_and(|pic| pic.newest().any(|row| row.at_or_after(&[]).is_some()))
            })
        };
        match kind {
            WriteKind::Put => false,
            WriteKind::DeleteOne(ks) => check_all(Box::new(std::iter::once(ks))),
            WriteKind::DeleteBatch(batch) => check_all(Box::new(batch.keyspace_ids())),
            WriteKind::DeleteKeyspaces(ids) => check_all(Box::new(ids.iter().copied())),
        }
    }

    /// A group may spend only ordinary writer headroom. If it would
    /// need the large-write turn or the delete reserve, try its members
    /// separately, each with its own charge and keyspaces.
    pub(super) fn admits_group(&self, parts: &[PartWriteGuard<'_>], charge: usize) -> bool {
        !self.needs_large_turn(charge) && self.memory_admits(parts, WriteKind::Put, None, charge)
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
        if let Some(ceiling) = ceiling {
            return ledger.admission_used(ceiling) < ceiling;
        }
        let (writer_ceiling, delete_reserve) = ledger.writer_limits();
        let extra = self.request_bytes(need);
        let used = ledger
            .admission_used(writer_ceiling.saturating_sub(extra))
            .saturating_add(extra);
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
        // Admission requires usage strictly below the ceiling.
        let excess = excess.saturating_add(1);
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

    /// Proportional eviction can leave a partially occupied shard charged
    /// for a whole step. Recover the remaining optional buffers before the
    /// last attempt to dispatch work that may have parked for lack of room.
    pub(super) fn reclaim_buffers(&self, ceiling: usize) {
        let ledger = self.chunks.ledger();
        let totals = ledger.totals();
        if totals.used() >= ceiling && totals.held(Account::Cache) != 0 {
            if let Some(cache) = &self.records {
                cache.shed(usize::MAX);
            }
            if let Some(cache) = &self.blocks {
                cache.shed(usize::MAX);
            }
        }
        if totals.held(Account::Readers) != 0 && ledger.totals().used() >= ceiling {
            self.reader_pool.reclaim_idle(ceiling);
        }
    }

    /// Admits a writer for memory outside partition locks, returning the
    /// ceiling to check again under the partition lock: `W`, or `W + D` for
    /// a delete of data the engine holds, or `usize::MAX` without a limit.
    ///
    /// A writer over its ceiling sheds caches, then asks the pool to
    /// reclaim memory. Check current usage again before refusing it.
    pub(super) fn admit_unlocked(&self, kind: WriteKind<'_>) -> Result<usize, UpdateError> {
        self.admit_sized(kind, 0)
    }

    fn request_bytes(&self, need: usize) -> usize {
        // The last credit step may already cover a small write.
        // An atomic request can exceed a rotation on its own. Leave
        // room for a flush and an oversized compression buffer.
        need.saturating_sub(crate::memtable::credit::STEP)
            .saturating_add(
                need.saturating_sub(self.rotation_budget())
                    .saturating_mul(2),
            )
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
        self.admit_below(used, ceiling, limit, reserve_eligible)?;
        Ok(ceiling)
    }

    /// A caller without partition locks can ask for room below a
    /// request-specific ceiling, including the next step of a bulk build.
    pub(super) fn admit_below(
        &self,
        used: usize,
        ceiling: usize,
        limit: usize,
        reserve_eligible: bool,
    ) -> Result<(), UpdateError> {
        let ledger = self.chunks.ledger();
        // Nothing, even an empty engine, can get below zero.
        if ceiling == 0 {
            return Err(UpdateError::MemoryLimit { used, limit });
        }
        // Cache charges can grow between the sample and eviction. A
        // drain can return more than we sampled, so check current usage.
        if used < ceiling
            || self.shed_caches(used, ceiling) != 0 && ledger.totals().used() < ceiling
        {
            return Ok(());
        }
        let pool = &self.waves;
        #[cfg(feature = "diagnostics")]
        let _wait = (self.resources.waiting(), self.resources.memory_waiting());
        if let Some(used) = pool.relieve(self, ceiling, reserve_eligible)? {
            return Err(UpdateError::MemoryLimit { used, limit });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Barrier, mpsc};

    fn estimates(progress: &Ledger) -> (usize, usize) {
        (
            progress.held(Account::BuildOutput),
            progress.held(Account::BuildWorkspace),
        )
    }

    #[test]
    fn an_impossible_request_does_not_flush_unrelated_data() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(8 << 20),
            partitions: Some(1),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        ks.put(b"old", &[1; 32 << 10]).unwrap();
        let before = engine.engine_stats();
        let result = ks.put(b"huge", &vec![2; 4 << 20]);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::MemoryLimit);
        let after = engine.engine_stats();
        assert_eq!(after.last_seq, before.last_seq);
        assert_eq!(after.active, before.active);
        assert_eq!(after.flushes, before.flushes);
        assert_eq!(ks.get(b"huge").unwrap(), None);
    }

    #[test]
    fn admission_at_capacity_handles_cache_growth_after_sampling() {
        let core = Core::new(&Options {
            memory_limit: Some(16 << 20),
            block_cache_size: 1 << 20,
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
        let progress = Ledger::new();
        let large = progress.charge(Account::BuildWorkspace, usize::MAX);
        let small = progress.charge(Account::BuildWorkspace, 1);
        assert_eq!(estimates(&progress), (0, usize::MAX));
        drop(large);
        assert_eq!(estimates(&progress), (0, 0));
        drop(small);
        assert_eq!(estimates(&progress), (0, 0));

        let large = progress.charge(Account::BuildWorkspace, usize::MAX);
        let mut small = progress.charge(Account::BuildWorkspace, 1);
        drop(large);
        small.resize(0);
        assert_eq!(estimates(&progress), (0, 0));
    }

    fn fixture(rounds: u8) -> Engine {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(32 << 20),
            partitions: Some(1),
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            ..Options::default()
        })
        .unwrap();
        for value in 0..rounds {
            engine.core.put(b"key", &[value; 4096]).unwrap();
            engine.flush().unwrap();
        }
        engine.core.waves.tidy(&engine.core);
        engine.core.chunks.trim();
        engine
    }
    fn limited(mut core: Core, limit: usize) -> Core {
        core.memory_limit = Some(limit);
        core.chunks
            .ledger()
            .configure_limits(0, 0, Some(limit), 0, 0);
        core
    }

    fn start(core: Core, limit: usize) -> Engine {
        Engine::start(limited(core, limit), &Options::default(), None, None).unwrap()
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
        let old_sum = stats.active.charged + stats.frozen.map_or(0, |frozen| frozen.charged);
        let ledger = core.chunks.ledger().held(Account::Memtables);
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
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
        let core = &engine.core;
        let ledger = Arc::clone(core.chunks.ledger());
        for key in 0u32..1024 {
            core.put(&key.to_be_bytes(), &[1; 64]).unwrap();
            assert_memtable_ledger(core, (64 << 10) - 1);
        }
        let discarded = core.snapshot();
        core.put(b"overwritten", &[4; 4096]).unwrap();
        drop(discarded);
        assert_memtable_ledger(core, (64 << 10) - 1);
        let before = core.snapshot();
        core.put(b"later", &[2; 4096]).unwrap();
        assert_memtable_ledger(core, (64 << 10) - 1);
        let pause = core.cohorts.pause_worker();
        assert_eq!(core.freeze_if(|_| true), Some(true));
        assert_memtable_ledger(core, 0);
        drop(pause);
        core.flush().unwrap();
        assert_memtable_ledger(core, 0);
        drop(before);
        assert_memtable_ledger(core, 0);

        core.put(b"whole", &[3; 4096]).unwrap();
        let pause = core.cohorts.pause_worker();
        assert_eq!(core.freeze_if(|_| true), Some(true));
        let after = core.snapshot();
        drop(pause);
        core.flush().unwrap();
        assert_memtable_ledger(core, 0);
        drop(after);
        assert_memtable_ledger(core, 0);

        core.put(b"last", b"value").unwrap();
        let survivor = core.snapshot();
        drop(engine);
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
        let core = Core::new(&Options {
            memory_limit: Some(32 << 20),
            memtable_size: 64 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        let (writer_ceiling, _) = core.chunks.ledger().writer_limits();
        let target_used = writer_ceiling - (128 << 10);
        let _pinned = core
            .chunks
            .ledger()
            .charge(Account::Runs, target_used - core.usage_all().used);
        assert!(core.usage_all().used < writer_ceiling);
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
        *engine.core.after_admit_sample.lock().unwrap() = Some(Arc::new(|| {
            panic!("writer with room entered slow admission")
        }));
        engine.ks().put(b"new", b"value").unwrap();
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

    /// Chunks returned to the free reserve while a writer is over the limit
    /// do not send it round its admission loop without waiting.
    #[test]
    fn chunks_returned_during_admission_do_not_restart_it() {
        const BOUND: usize = 64;
        let engine = fixture(1);
        let core = &engine.core;
        let ledger = core.chunks.ledger();
        let _pin = ledger.charge(Account::Retained, ledger.writer_limits().0 - ledger.used());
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
        let core = Core::new(&Options {
            memory_limit: Some(32 << 20),
            partitions: Some(1),
            memtable_size: 4 << 20,
            compression: Compression::Uncompressed,
            ..Options::default()
        });
        let (writer_ceiling, _) = core.chunks.ledger().writer_limits();
        let worth_flushing = core.rotation_budget().div_ceil(16);
        let room = worth_flushing / 2;
        // Stands in for runs with nothing to reclaim, leaving the table
        // `room` below the ceiling, without allocating it.
        let _runs = core
            .chunks
            .ledger()
            .charge(Account::Runs, writer_ceiling - room - core.usage_all().used);
        let engine = Engine::start(core, &Options::default(), None, None).unwrap();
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

    /// A writer retries admission if snapshot memory is released during sampling.
    #[test]
    fn a_chunk_returned_after_sampling_does_not_refuse_a_writer_that_fits() {
        let engine = fixture(1);
        let core = &engine.core;
        let snapshot = core.snapshot();
        core.put(b"key", &[9; 4096]).unwrap();
        engine.flush().unwrap();
        core.waves.tidy(core);
        let held = core.stats();
        assert!(held.snapshot_bytes > 0);
        let ledger = core.chunks.ledger();
        let _pin = ledger.charge(
            Account::Retained,
            ledger.writer_limits().0 - ledger.used() + held.snapshot_bytes / 2,
        );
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
        assert_eq!(engine.ks().put_seq(b"new", b"value"), Ok(3));
        drop(_pin);
        let stats = engine.engine_stats();
        assert_eq!(stats.snapshot_bytes, 0);
    }

    /// The publisher stops after releasing the state lock, while its job
    /// still holds the flushed table.
    #[test]
    fn a_published_flush_counts_its_tables_until_they_are_freed() {
        write_during_cleanup(0, |engine| engine.core.put(b"next", b"value"));
    }

    #[test]
    fn a_bulk_builder_waits_for_published_flush_workspace() {
        // Initial admission fits. The private builder is short by one byte.
        let workspace = crate::run::builder_workspace(crate::run::TARGET_BLOCK_COMPRESSED);
        write_during_cleanup(workspace - 1, |engine| {
            let mut batch = WriteBatch::new();
            batch.put(&engine.ks(), b"next", b"value");
            engine.ingest_sorted(&batch)
        });
    }

    fn write_during_cleanup(room: usize, write: impl FnOnce(&Engine) -> Result<u64, UpdateError>) {
        let engine = fixture(0);
        let core = &engine.core;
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
            let publisher = scope.spawn(|| core.flush().unwrap());
            park.recv().unwrap();
            let usage = core.usage_all();
            // The table has left the queue but the publisher still owns it.
            // Release it only once a writer waits on that last reservation.
            let ledger = core.chunks.ledger();
            let _pin = ledger.charge(
                Account::Retained,
                ledger.writer_limits().0 - usage.used - room,
            );
            *core.waves.on_memory_wait.lock().unwrap() = Some(resume.clone());
            let waits = Ledger::thread_waits();
            let result = write(&engine);
            let _ = resume.send(()); // also unblock cleanup on a premature return
            publisher.join().unwrap();
            assert_eq!(result, Ok(2));
            assert!(Ledger::thread_waits() > waits);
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
        let engine = fixture(0);
        let core = &engine.core;
        core.put(b"key", &[1; 4096]).unwrap();
        let first = core.snapshot();
        let reused = core.snapshot();
        assert!(first.tables[0].same(&reused.tables[0]));
        core.put(b"other", &[2; 4096]).unwrap();
        let pause = core.cohorts.pause_worker();
        assert_eq!(core.freeze_if(|_| true), Some(true));
        let table = Arc::clone(core.cohorts.visible().last().unwrap().table(0).unwrap());
        assert_eq!(Arc::strong_count(&table), 2, "the cohort and this");
        let charged = table.memory().charged;
        drop(table);
        drop(pause);
        core.flush().unwrap();
        assert_eq!(core.stats().snapshot_bytes, charged);
        drop((first, reused));
        assert_eq!(core.stats().snapshot_bytes, 0);

        core.put(b"key", &[3; 4096]).unwrap();
        let pause = core.cohorts.pause_worker();
        assert_eq!(core.freeze_if(|_| true), Some(true));
        let whole = core.snapshot();
        let charged = core
            .cohorts
            .visible()
            .last()
            .unwrap()
            .table(0)
            .unwrap()
            .memory()
            .charged;
        drop(pause);
        core.flush().unwrap();
        assert_eq!(core.stats().snapshot_bytes, charged);
        drop(whole);
        assert_eq!(core.stats().snapshot_bytes, 0);
    }

    /// Views of one table share one retirement charge until the last of them
    /// is released, whichever that is.
    #[test]
    fn retired_memtables_follow_the_surviving_views() {
        for whole_first in [false, true] {
            let engine = fixture(0);
            let core = &engine.core;
            core.put(b"key", &[1; 4096]).unwrap();
            let before = core.snapshot();
            core.put(b"key", &[2; 4096]).unwrap();
            let pause = core.cohorts.pause_worker();
            assert_eq!(core.freeze_if(|_| true), Some(true));
            let whole = core.snapshot();
            drop(pause);
            core.flush().unwrap();
            assert_memtable_ledger(core, 0);
            let survivor = if whole_first {
                drop(whole);
                before
            } else {
                drop(before);
                whole
            };
            assert_memtable_ledger(core, 0);
            assert_eq!(core.read_shared().retained().sources, 1);
            drop(survivor);
            assert_memtable_ledger(core, 0);
            assert_eq!(core.read_shared().retained().bytes, 0);
        }
    }

    /// A merge workspace's decode buffers and contexts are charged with its
    /// build, so they are released with it, before publication.
    #[test]
    fn replaced_values_are_counted_once_and_build_charges_unwind() {
        let engine = fixture(0);
        let core = &engine.core;
        core.put(b"key", b"old").unwrap();
        let snapshot = core.snapshot();
        core.put(b"key", b"new").unwrap();
        let stats = core.stats();
        assert!(stats.memtable_bytes >= stats.active.charged);
        assert!(stats.memtable_bytes - stats.active.charged < crate::memtable::credit::STEP);
        assert_eq!(stats.snapshot_bytes, 0);
        let before = stats.used;
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _charge = core.chunks.ledger().charge(Account::BuildWorkspace, 2048);
            assert_eq!(core.stats().used, before + 2048);
            panic!("abandoned build");
        }));
        assert_eq!(core.stats().used, before);
        assert_eq!(core.stats().build_workspace_bytes, 0);
        assert_formula(core.stats());
        drop(snapshot);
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
        let engine = fixture(1);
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
        let error = recovered.ks().put(b"new", b"value").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        assert_eq!(recovered.background_status().compactions, 0);
        recovered.close().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn writers_readers_snapshots_and_checkpoints_finish_at_the_limit() {
        let (tx, rx) = mpsc::channel();
        let supervisor = std::thread::spawn(move || {
            let engine = Arc::new({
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
            });
            let pressure = {
                let ledger = engine.core.chunks.ledger();
                ledger.charge(
                    crate::ledger::Account::Retained,
                    ledger.writer_limits().0 - ledger.used(),
                )
            };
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
            assert!(rejected.load(Ordering::Relaxed) > 0);
            engine.wait_for_compaction().unwrap();
            assert_formula(engine.engine_stats());
            drop(engine);
            std::fs::remove_dir_all(directory).unwrap();
            tx.send(()).unwrap();
        });
        rx.recv_timeout(HANG_GUARD)
            .expect("resource-pressure operations must not deadlock");
        supervisor.join().unwrap();
    }
}
