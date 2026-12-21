//! Engine-owned bulk allocations. Only the bounded free reserve is pooled;
//! checked-out chunks belong to their run or memtable, including snapshots.
//! The free reserve is not charged: its bound is a fixed share of the memory
//! limit, which the writer ceiling leaves out.
//! Shared ownership returns an allocation only after its last user releases it,
//! bounding idle capacity without constraining live data.
use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use crate::ledger::Ledger;

pub(crate) const CHUNK_BYTES: usize = 1 << 20;
const MAX_RESERVE_BYTES: usize = 32 << 20;

/// The free reserve's bound `R`: `min(32 MiB, limit / 32)` in whole chunks,
/// or 32 MiB without a limit.
pub(crate) fn free_reserve(memory_limit: Option<usize>) -> usize {
    let bytes = memory_limit.map_or(MAX_RESERVE_BYTES, |limit| {
        (limit / 32).min(MAX_RESERVE_BYTES)
    });
    bytes / CHUNK_BYTES * CHUNK_BYTES
}

#[derive(Debug)]
struct State {
    free: Vec<Box<[u8]>>,
    /// Bytes checked out, including short arena pages.
    in_use: usize,
    limit: usize,
}

/// Per-partition usage counters, cache-line isolated so writers in different
/// partitions do not share a write cache line on every record.
#[repr(align(128))]
#[derive(Default, Debug)]
pub(crate) struct UsageSlot {
    /// Checked-out chunk capacity assigned to this slot; changes per chunk.
    capacity: AtomicUsize,
    /// Logically charged bytes across checked-out chunks assigned to this slot.
    used: AtomicUsize,
    /// Admitted key and value bytes ingested through this slot.
    ingested: AtomicU64,
}

impl UsageSlot {
    pub(crate) fn slack(&self) -> usize {
        self.capacity
            .load(Ordering::Relaxed)
            .saturating_sub(self.used.load(Ordering::Relaxed))
    }

    pub(crate) fn returned(&self, used: usize, capacity: usize) {
        self.used.fetch_sub(used, Ordering::Relaxed);
        self.capacity.fetch_sub(capacity, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct Pool {
    state: Mutex<State>,
    arena_bytes: AtomicUsize,
    /// Partitioned `used` and `raw_bytes_ingested` counters, summed on read.
    slots: Arc<[UsageSlot]>,
    counters: Counters,
    /// The memory ledger of the engine this pool belongs to.
    ledger: Arc<Ledger>,
}

/// Cumulative work performed by this engine, including abandoned builds.
#[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BuildCounters {
    /// Settled blocks a merge into the bottom level copied forward without
    /// encoding them again.
    pub blocks_reused: u64,
    /// Their frame bytes, including headers.
    pub bytes_reused: u64,
    /// Newly encoded output blocks (including uncompressed output).
    pub blocks_compressed: u64,
    /// Newly encoded frame bytes, including headers.
    pub bytes_compressed: u64,
    /// Encoded raw block bytes passed to Zstandard, excluding ratio probes.
    pub raw_bytes_compressed: u64,
    /// Admitted key and value bytes; deletes count their keys.
    pub raw_bytes_ingested: u64,
}
#[derive(Default, Debug)]
struct Counters {
    blocks_reused: AtomicU64,
    bytes_reused: AtomicU64,
    blocks_compressed: AtomicU64,
    bytes_compressed: AtomicU64,
    raw_bytes_compressed: AtomicU64,
    /// Raw input, raw output and stored output bytes by [`work_slot`].
    #[cfg(feature = "diagnostics")]
    work: [[AtomicU64; 3]; WORK_SLOTS],
    /// Records written into the bottom level, by [`Erasure`] field.
    #[cfg(feature = "diagnostics")]
    erasure: [AtomicU64; 5],
    /// Copying forward, by [`CopyForward`] field.
    #[cfg(feature = "diagnostics")]
    copied: [AtomicU64; 8],
}

/// What merges into the bottom level copied forward.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyForward {
    /// Input blocks copied.
    pub blocks: u64,
    /// Their raw bytes.
    pub raw: u64,
    /// Their stored frame bytes.
    pub stored: u64,
    /// Input segments reached and judged.
    pub segments: u64,
    /// Judged segments given an output segment with their dictionary.
    pub inherited: u64,
    /// Blocks of the bottom-level inputs of merges from level 0.
    pub input_blocks: u64,
    /// Their raw bytes.
    pub input_raw: u64,
    /// Their segments.
    pub input_segments: u64,
}

/// What sequence erasure did to the records of jobs into the bottom level.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Erasure {
    /// Records written.
    pub records: u64,
    /// Records written with sequence 0.
    pub erased: u64,
    /// Filter probes of unselected runs that cover a record's key.
    pub probes: u64,
    /// Records kept because a covering run without a filter may hold the key.
    pub kept_unfiltered: u64,
    /// Records kept because a covering run's filter may hold the key.
    pub kept_filtered: u64,
}

#[cfg(feature = "diagnostics")]
pub(crate) const WORK_SLOTS: usize = 16;

/// Slot 0 is flush and ingestion; compaction into level `n` is slot `n`,
/// or `n + 8` if it is the bottom level.
#[cfg(feature = "diagnostics")]
pub(crate) fn work_slot(level: Option<usize>, bottom: bool) -> usize {
    level.map_or(0, |n| n.min(7) + if bottom { 8 } else { 0 })
}
impl Counters {
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    fn snapshot(&self, raw_bytes_ingested: u64) -> BuildCounters {
        BuildCounters {
            blocks_reused: self.blocks_reused.load(Ordering::Relaxed),
            bytes_reused: self.bytes_reused.load(Ordering::Relaxed),
            blocks_compressed: self.blocks_compressed.load(Ordering::Relaxed),
            bytes_compressed: self.bytes_compressed.load(Ordering::Relaxed),
            raw_bytes_compressed: self.raw_bytes_compressed.load(Ordering::Relaxed),
            raw_bytes_ingested,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ChunkPool(Arc<Pool>);

impl ChunkPool {
    pub(crate) fn new(reserve_bytes: usize) -> Self {
        Self::with_slots(reserve_bytes, 1)
    }

    pub(crate) fn with_slots(reserve_bytes: usize, slots: usize) -> Self {
        let count = slots.max(1);
        let ledger = Ledger::new();
        let slots = (0..count).map(|_| UsageSlot::default()).collect();
        ledger.track_pool(Arc::clone(&slots));
        Self(Arc::new(Pool {
            arena_bytes: AtomicUsize::new(CHUNK_BYTES),
            state: Mutex::new(State {
                free: Vec::new(),
                in_use: 0,
                limit: reserve_bytes / CHUNK_BYTES,
            }),
            slots,
            counters: Counters::default(),
            ledger,
        }))
    }

    /// The memory ledger of the engine this pool belongs to.
    pub(crate) fn ledger(&self) -> &Arc<Ledger> {
        &self.0.ledger
    }

    fn default_slot(&self) -> usize {
        self.0.slots.len() - 1
    }

    fn slot_index(&self, slot: usize) -> usize {
        slot % self.0.slots.len()
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn counters(&self) -> BuildCounters {
        let ingested: u64 = self
            .0
            .slots
            .iter()
            .map(|slot| slot.ingested.load(Ordering::Relaxed))
            .sum();
        self.0.counters.snapshot(ingested)
    }

    pub(crate) fn ingested(&self, bytes: usize) {
        self.ingested_in(self.default_slot(), bytes);
    }

    pub(crate) fn ingested_in(&self, slot: usize, bytes: usize) {
        self.0.slots[self.slot_index(slot)]
            .ingested
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }
    pub(crate) fn reused(&self, stored: usize) {
        self.0
            .counters
            .blocks_reused
            .fetch_add(1, Ordering::Relaxed);
        self.0
            .counters
            .bytes_reused
            .fetch_add(stored as u64, Ordering::Relaxed);
    }
    pub(crate) fn compressed(&self, raw: usize, stored: usize, compressed: bool) {
        self.compressed_many(1, if compressed { raw } else { 0 }, stored);
    }

    pub(crate) fn compressed_many(&self, blocks: u64, raw: usize, stored: usize) {
        let counters = &self.0.counters;
        counters
            .blocks_compressed
            .fetch_add(blocks, Ordering::Relaxed);
        counters
            .bytes_compressed
            .fetch_add(stored as u64, Ordering::Relaxed);
        if raw != 0 {
            counters
                .raw_bytes_compressed
                .fetch_add(raw as u64, Ordering::Relaxed);
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn work(&self, slot: usize, raw_in: usize, raw_out: usize, stored: usize) {
        for (counter, bytes) in self.0.counters.work[slot]
            .iter()
            .zip([raw_in, raw_out, stored])
        {
            counter.fetch_add(bytes as u64, Ordering::Relaxed);
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn erasure(&self, add: Erasure) {
        let fields = [
            add.records,
            add.erased,
            add.probes,
            add.kept_unfiltered,
            add.kept_filtered,
        ];
        for (counter, n) in self.0.counters.erasure.iter().zip(fields) {
            counter.fetch_add(n, Ordering::Relaxed);
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn copied(&self, add: crate::run::CopyStats) {
        let fields = [add.blocks, add.raw, add.stored, add.segments, add.inherited];
        for (counter, n) in self.0.counters.copied.iter().zip(fields) {
            counter.fetch_add(n, Ordering::Relaxed);
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn bottom_inputs(&self, blocks: u64, raw: u64, segments: u64) {
        for (counter, n) in self.0.counters.copied[5..]
            .iter()
            .zip([blocks, raw, segments])
        {
            counter.fetch_add(n, Ordering::Relaxed);
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn copy_counters(&self) -> CopyForward {
        let [
            blocks,
            raw,
            stored,
            segments,
            inherited,
            input_blocks,
            input_raw,
            input_segments,
        ] = self
            .0
            .counters
            .copied
            .each_ref()
            .map(|n| n.load(Ordering::Relaxed));
        CopyForward {
            blocks,
            raw,
            stored,
            segments,
            inherited,
            input_blocks,
            input_raw,
            input_segments,
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn erasure_counters(&self) -> Erasure {
        let [records, erased, probes, kept_unfiltered, kept_filtered] = self
            .0
            .counters
            .erasure
            .each_ref()
            .map(|n| n.load(Ordering::Relaxed));
        Erasure {
            records,
            erased,
            probes,
            kept_unfiltered,
            kept_filtered,
        }
    }
    #[cfg(feature = "diagnostics")]
    pub(crate) fn work_counters(&self) -> [[u64; 3]; WORK_SLOTS] {
        self.0
            .counters
            .work
            .each_ref()
            .map(|slot| slot.each_ref().map(|n| n.load(Ordering::Relaxed)))
    }
    /// Set once before the first write. A sparse table can otherwise
    /// leave one full chunk per partition pinned by every snapshot.
    pub(crate) fn limit_arena(&self, limit: usize, partitions: usize) -> usize {
        let size = (limit / (256 * partitions)).clamp(32 << 10, CHUNK_BYTES);
        self.0.arena_bytes.store(size, Ordering::Relaxed);
        let mut state = self.0.state.lock().unwrap();
        state.limit = state.limit.min(limit / 128 / CHUNK_BYTES);
        state.limit * CHUNK_BYTES
    }

    pub(crate) fn arena_bytes(&self) -> usize {
        self.0.arena_bytes.load(Ordering::Relaxed)
    }

    pub(crate) fn take(&self) -> Chunk {
        self.take_in(self.default_slot())
    }

    pub(crate) fn take_in(&self, slot: usize) -> Chunk {
        let slot = self.slot_index(slot);
        let capacity = if slot == self.default_slot() {
            CHUNK_BYTES
        } else {
            self.arena_bytes()
        };
        let bytes = {
            let mut state = self
                .0
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            state.in_use += capacity;
            self.0.slots[slot]
                .capacity
                .fetch_add(capacity, Ordering::Relaxed);
            (capacity == CHUNK_BYTES)
                .then(|| state.free.pop())
                .flatten()
        }
        .unwrap_or_else(|| vec![0; capacity].into_boxed_slice());
        Chunk {
            bytes,
            used: 0,
            slot,
            pool: Arc::downgrade(&self.0),
            ledger: Some(Arc::clone(&self.0.ledger)),
        }
    }

    /// (free reserve bytes, checked-out bytes, reserve cap bytes).
    #[cfg(test)]
    pub(crate) fn stats(&self) -> (usize, usize, usize) {
        let (reserve, in_use, cap, _) = self.accounting();
        (reserve, in_use, cap)
    }
    /// A coherent snapshot, including capacity beyond logically charged bytes.
    pub(crate) fn accounting(&self) -> (usize, usize, usize, usize) {
        let state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let used: usize = self
            .0
            .slots
            .iter()
            .map(|slot| slot.used.load(Ordering::Relaxed))
            .sum();
        (
            state.free.len() * CHUNK_BYTES,
            state.in_use,
            state.limit * CHUNK_BYTES,
            state.in_use.saturating_sub(used),
        )
    }
    #[cfg(test)]
    pub(crate) fn trim(&self) {
        let dropped = {
            let mut state = self
                .0
                .state
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut state.free)
        };
        drop(dropped);
    }
}

pub(crate) struct Chunk {
    bytes: Box<[u8]>,
    pool: Weak<Pool>,
    used: usize,
    slot: usize,
    /// Keeps the partition counters alive through final drop, even without
    /// the pool. Exact allocations are charged by their holder instead.
    ledger: Option<Arc<Ledger>>,
}

impl Chunk {
    pub(crate) fn exact(bytes: impl Into<Box<[u8]>>) -> Self {
        Self {
            bytes: bytes.into(),
            pool: Weak::new(),
            used: 0,
            slot: 0,
            ledger: None,
        }
    }

    pub(crate) fn exact_parts(parts: &[&[u8]]) -> Self {
        let bytes = parts.concat().into_boxed_slice();
        Self {
            bytes,
            pool: Weak::new(),
            used: 0,
            slot: 0,
            ledger: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_used(&mut self, used: usize) {
        if used == self.used {
            return;
        }
        if let Some(pool) = self.pool.upgrade() {
            Self::update_pool_used(&pool, self.slot, self.used, used);
        }
        self.used = used;
    }

    /// Updates used bytes using the caller's strong handle to this chunk's
    /// pool, avoiding a `Weak::upgrade` and `Arc::drop` on every write.
    pub(crate) fn set_used_in(&mut self, pool: &ChunkPool, used: usize) {
        if used == self.used {
            return;
        }
        debug_assert!(self.pool.ptr_eq(&Arc::downgrade(&pool.0)));
        Self::update_pool_used(&pool.0, self.slot, self.used, used);
        self.used = used;
    }

    fn update_pool_used(pool: &Pool, slot: usize, old: usize, new: usize) {
        let counter = &pool.slots[slot].used;
        if new > old {
            counter.fetch_add(new - old, Ordering::Relaxed);
        } else {
            counter.fetch_sub(old - new, Ordering::Relaxed);
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

impl Clone for Chunk {
    fn clone(&self) -> Self {
        if let Some(pool) = self.pool.upgrade() {
            let pool = ChunkPool(pool);
            let mut copy = pool.take_in(self.slot);
            copy.bytes[..self.used].copy_from_slice(&self.bytes[..self.used]);
            copy.set_used_in(&pool, self.used);
            copy
        } else {
            Self::exact(self.bytes.clone())
        }
    }
}

impl Drop for Chunk {
    fn drop(&mut self) {
        if let Some(pool) = self.pool.upgrade() {
            let mut state = pool.state.lock().unwrap_or_else(|error| error.into_inner());
            pool.ledger
                .return_chunk(self.slot, self.used, self.bytes.len());
            state.in_use -= self.bytes.len();
            if self.bytes.len() == CHUNK_BYTES && state.free.len() < state.limit {
                state.free.push(std::mem::take(&mut self.bytes));
            }
        } else if let Some(ledger) = &self.ledger {
            ledger.return_chunk(self.slot, self.used, self.bytes.len());
        }
        if let Some(ledger) = &self.ledger {
            ledger.notify();
        }
    }
}

impl fmt::Debug for Chunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chunk")
            .field("bytes", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_ledger_counts_slack_through_reuse_clone_and_trim() {
        let pool = ChunkPool::with_slots(CHUNK_BYTES, 3);
        let check = || {
            let (_, _, _, slack) = pool.accounting();
            assert_eq!(pool.ledger().used(), slack);
        };
        check();
        let mut first = pool.take_in(0);
        let mut second = pool.take_in(2);
        check();
        first.set_used_in(&pool, 1000);
        second.set_used_in(&pool, 3000);
        check();
        let copy = first.clone();
        check();
        first.set_used_in(&pool, 400);
        check();
        drop(second);
        check();
        let reused = pool.take_in(1);
        check();
        drop((first, copy, reused));
        check();
        pool.trim();
        check();
        assert_eq!(pool.ledger().used(), 0);
    }

    #[test]
    fn pool_ledger_counts_slack_until_the_chunk_outliving_its_pool_drops() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let ledger = Arc::clone(pool.ledger());
        let mut chunk = pool.take();
        chunk.set_used_in(&pool, 123);
        drop(pool);
        assert_eq!(ledger.used(), CHUNK_BYTES - 123);
        drop(chunk);
        assert_eq!(ledger.used(), 0);
    }

    #[test]
    fn reuse_returns_the_same_allocation_and_only_keeps_the_reserve() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let mut first = pool.take();
        first.bytes_mut()[7] = 91;
        let address = first.bytes().as_ptr();
        let second = pool.take();
        assert_eq!(pool.stats(), (0, 2 * CHUNK_BYTES, CHUNK_BYTES));
        drop(first);
        drop(second);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
        // Free chunks are not charged.
        assert_eq!(pool.ledger().used(), 0);
        let reused = pool.take();
        assert_eq!(reused.bytes().as_ptr(), address);
        assert_eq!(reused.bytes()[7], 91);
        assert_eq!(pool.stats(), (0, CHUNK_BYTES, CHUNK_BYTES));
    }

    #[test]
    fn exact_allocations_do_not_raise_or_fill_the_reserve() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let chunks = [pool.take(), pool.take(), pool.take()];
        let oversized = Chunk::exact(vec![4; CHUNK_BYTES + 1]);
        drop(chunks);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
        drop(oversized);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
    }

    #[test]
    fn the_last_owner_can_outlive_the_engine_pool() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let mut chunk = pool.take();
        chunk.bytes_mut()[0] = 42;
        drop(pool);
        assert_eq!(chunk.bytes()[0], 42);
        drop(chunk);
    }

    #[test]
    fn accounting_tracks_used_bytes_across_updates_and_drops() {
        let pool = ChunkPool::new(2 * CHUNK_BYTES);
        let mut first = pool.take();
        let mut second = pool.take();
        assert_eq!(
            pool.accounting(),
            (0, 2 * CHUNK_BYTES, 2 * CHUNK_BYTES, 2 * CHUNK_BYTES)
        );
        first.set_used(1000);
        second.set_used(3000);
        assert_eq!(pool.accounting().3, 2 * CHUNK_BYTES - 4000);
        first.set_used(400);
        assert_eq!(pool.accounting().3, 2 * CHUNK_BYTES - 3400);
        drop(first);
        assert_eq!(pool.accounting().3, CHUNK_BYTES - 3000);
        drop(second);
        assert_eq!(pool.accounting(), (2 * CHUNK_BYTES, 0, 2 * CHUNK_BYTES, 0));
        pool.trim();
        assert_eq!(pool.accounting(), (0, 0, 2 * CHUNK_BYTES, 0));
    }

    #[test]
    fn multithreaded_take_clone_update_and_cross_thread_drop_keep_exact_totals() {
        use std::sync::{Barrier, mpsc};

        const SLOTS: usize = 4;
        const CHUNKS_PER_SLOT: usize = 6;
        let pool = ChunkPool::with_slots(SLOTS * CHUNK_BYTES, SLOTS);
        let mid_barrier = Arc::new(Barrier::new(SLOTS + 1));
        let release_barrier = Arc::new(Barrier::new(SLOTS + 1));

        let (txs, rxs): (Vec<_>, Vec<_>) = (0..SLOTS).map(|_| mpsc::channel::<Chunk>()).unzip();
        let expected_used_per_slot: usize = (0..CHUNKS_PER_SLOT)
            .map(|i| {
                // Each chunk grows, is cloned once, and shrinks slightly on the original.
                let base = (i + 1) * 4_096;
                let shrunk = base - 512;
                shrunk + base
            })
            .sum();
        let expected_chunks = SLOTS * CHUNKS_PER_SLOT * 2;
        let expected_ingested: u64 = (0..SLOTS).map(|slot| (slot as u64 + 1) * 10_000).sum();

        std::thread::scope(|scope| {
            // Consumers drop chunks produced on a different thread and slot.
            let droppers: Vec<_> = rxs
                .into_iter()
                .map(|rx| {
                    scope.spawn(move || {
                        let mut count = 0;
                        while let Ok(chunk) = rx.recv() {
                            drop(chunk);
                            count += 1;
                        }
                        count
                    })
                })
                .collect();

            let mut producers = Vec::with_capacity(SLOTS);
            for slot in 0..SLOTS {
                let pool = pool.clone();
                let mid = Arc::clone(&mid_barrier);
                let rel = Arc::clone(&release_barrier);
                // Route every chunk to a different thread for dropping.
                let tx = txs[(slot + 1) % SLOTS].clone();
                producers.push(scope.spawn(move || {
                    let mut held = Vec::with_capacity(CHUNKS_PER_SLOT * 2);
                    for i in 0..CHUNKS_PER_SLOT {
                        let mut chunk = pool.take_in(slot);
                        let base = (i + 1) * 4_096;
                        chunk.set_used_in(&pool, base);
                        let copy = chunk.clone();
                        chunk.set_used_in(&pool, base - 512);
                        held.push(chunk);
                        held.push(copy);
                    }
                    pool.ingested_in(slot, (slot + 1) * 10_000);
                    mid.wait();
                    rel.wait();
                    for chunk in held {
                        tx.send(chunk).unwrap();
                    }
                }));
            }
            drop(txs);

            mid_barrier.wait();
            let (reserve, in_use, cap, unaccounted) = pool.accounting();
            assert_eq!(reserve, 0);
            assert_eq!(in_use, expected_chunks * CHUNK_BYTES);
            assert_eq!(cap, SLOTS * CHUNK_BYTES);
            assert_eq!(
                unaccounted,
                expected_chunks * CHUNK_BYTES - SLOTS * expected_used_per_slot
            );
            assert_eq!(pool.counters().raw_bytes_ingested, expected_ingested);
            assert_eq!(pool.ledger().used(), unaccounted);
            release_barrier.wait();

            for producer in producers {
                producer.join().unwrap();
            }
            let dropped: usize = droppers.into_iter().map(|d| d.join().unwrap()).sum();
            assert_eq!(dropped, expected_chunks);
        });

        assert_eq!(
            pool.accounting(),
            (SLOTS * CHUNK_BYTES, 0, SLOTS * CHUNK_BYTES, 0)
        );
        assert_eq!(pool.counters().raw_bytes_ingested, expected_ingested);
        assert_eq!(pool.ledger().used(), 0);
    }

    #[test]
    fn the_free_reserve_is_a_thirty_second_of_the_limit_up_to_32_mib() {
        assert_eq!(free_reserve(None), 32 << 20);
        assert_eq!(free_reserve(Some(20 << 30)), 32 << 20);
        assert_eq!(free_reserve(Some(256 << 20)), 8 << 20);
        assert_eq!(free_reserve(Some(100 << 20)), 3 << 20);
        assert_eq!(free_reserve(Some(2 << 20)), 0);
    }
}
