//! Engine and flush statistics.

use super::*;

/// What a flush published.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FlushReport {
    /// Memtables flushed.
    pub tables: usize,
    /// Records written, including tombstones. Waves count the input
    /// records, including any discarded during the flush.
    pub records: usize,
    /// Runs published. A waiting key file with its value pages counts once.
    pub runs: usize,
    /// Stored bytes published.
    pub run_bytes: usize,
    /// Key and partition filters and physical segment metadata held beside
    /// stored bytes. Shared dictionary storage is counted at engine scope.
    pub held_bytes: usize,
    /// High-water bytes one flush run's filter construction held for key and
    /// partition-key hashes, freed when that run finished. Aggregated flush
    /// reports retain the engine's high-water mark; an empty report returns
    /// zero.
    pub filter_build_bytes: usize,
}

/// A summary of the engine. Diagnostics index waiting rows at zero
/// and packed stripes in order from newest to oldest. File
/// counts include waiting key files, and their encoded keys, restart
/// index and shared value pages enter stored bytes once. The value
/// frames contribute their byte length to chunk and frame counts.
#[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct EngineStats {
    /// Cumulative encoding, copy-forward and admitted input.
    pub build: BuildCounters,
    /// Physical chunk capacity held by published runs.
    pub chunk_bytes_held: usize,
    /// Frame bytes referenced by published runs.
    pub block_bytes_live: usize,
    /// Bloom filter payload bytes of published runs: key and partition filters.
    pub filter_bytes: usize,
    /// Block index bytes (entries, keys and rebuilt restart heads) of published runs.
    pub index_bytes: usize,
    /// The last sequence number used.
    pub last_seq: u64,
    /// Total memory charged to writer admission by the ledger. Published
    /// file totals and retained catalog pins are a separate inventory
    /// and can race with publication and the release of worker scratch.
    pub used: usize,
    /// Configured writer admission budget, or unlimited.
    pub memory_limit: Option<usize>,
    /// Charged active and frozen memtables, including replaced values and
    /// unused active credit.
    pub memtable_bytes: usize,
    /// Retired sources held by snapshots/readers.
    pub snapshot_bytes: usize,
    /// Checked-out chunk capacity not already counted in sources or builder output.
    pub pool_unaccounted_bytes: usize,
    /// Real output bytes held by builders and finished unpublished runs.
    pub build_output_bytes: usize,
    /// Estimated in-flight build workspace, including private ingestion staging.
    pub build_workspace_bytes: usize,
    /// Shared catalog page allocations, including their vector capacity.
    pub directory_bytes: usize,
    /// Rust buffer capacity retained in idle reader slots.
    pub reader_bytes: usize,
    /// The active memtable's accounting.
    pub active: MemoryUsage,
    /// The frozen memtables' accounting, summed, if any await flush.
    pub frozen: Option<MemoryUsage>,
    /// Frozen memtables awaiting flush.
    pub frozen_tables: usize,
    /// Published runs.
    pub runs: usize,
    /// Published run bytes and distinct live keyspace dictionary bytes.
    pub run_bytes: usize,
    /// Key and partition filters, restart heads and physical segment
    /// metadata beside `run_bytes`, plus prepared tables and dictionaries
    /// pinned only by snapshots.
    pub held_bytes: usize,
    /// Unused 1 MiB chunks available for reuse by this engine. Not charged:
    /// `memory_limit` sets aside `pool_reserve_limit` for them.
    pub pool_reserve_bytes: usize,
    /// Capacity of checked-out pool chunks, including padding and chunks held
    /// by builders, memtables or snapshots. Exact run tails and oversized
    /// allocations are excluded.
    pub pool_in_use_bytes: usize,
    /// Maximum capacity of free chunks kept for reuse.
    pub pool_reserve_limit: usize,
    /// Maximum overlap of published file ranges at any one key.
    pub max_overlap: usize,
    /// Live snapshots.
    pub snapshots: usize,
    /// Released memtables and runs still held by snapshots, readers or
    /// temporary references during publication cleanup.
    pub retained_sources: usize,
    /// Bytes of retained sources, including run filters and segment metadata.
    /// Sources may be held by snapshots, readers or publication cleanup.
    pub retained_bytes: usize,
    /// The part of `retained_bytes` that is runs: stored bytes of runs that
    /// compaction replaced and snapshots, readers or publication cleanup still hold.
    pub retained_run_bytes: usize,
    /// The part of `retained_bytes` that is runs' filters and segment metadata.
    pub retained_held_bytes: usize,
    /// Maximum number of waiting rows across keyspaces.
    pub max_waiting_rows: usize,
    /// Waiting files across all keyspaces.
    pub waiting_files: usize,
    /// Maximum packed stripe count across keyspaces.
    pub max_stripes: usize,
    /// Memtable partitions, fixed at open.
    pub partitions: usize,
    /// Flushes published since the engine started, whether a write or the
    /// caller started them.
    pub flushes: u64,
    /// Stored bytes those flushes published.
    pub flushed_bytes: u64,
    /// Live keyspaces. The file, byte and stripe figures above are totals,
    /// or for `max_overlap`, `max_waiting_rows` and `max_stripes` the most, over
    /// them; [`KeyspaceDetail`] gives each one's.
    pub keyspaces: usize,
}

/// One keyspace's files and stripes, with the same interpretation of
/// waiting files and stripes as [`EngineStats`].
#[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyspaceDetail {
    /// Its name.
    pub name: String,
    /// Published runs.
    pub runs: usize,
    /// Stored run bytes and distinct live dictionary bytes of this keyspace.
    pub run_bytes: usize,
    /// Key and partition filters, restart heads and physical segment
    /// metadata beside `run_bytes`. Prepared dictionary tables are charged
    /// at engine scope.
    pub held_bytes: usize,
    /// Bloom filter payload bytes of its runs: key and partition filters.
    pub filter_bytes: usize,
    /// Block index bytes of its runs.
    pub index_bytes: usize,
    /// Physical chunk capacity held by its runs.
    pub chunk_bytes_held: usize,
    /// Frame bytes referenced by its runs.
    pub block_bytes_live: usize,
    /// The most of its runs whose key ranges share one key.
    pub max_overlap: usize,
    /// Waiting rows in this keyspace.
    pub waiting_rows: usize,
    /// Waiting files in this keyspace.
    pub waiting_files: usize,
    /// Packed stripes in this keyspace.
    pub stripes: usize,
}

impl FlushReport {
    // Lifetime counters can roll over. Differences still give the exact
    // work between two samples as long as that work fits in a counter.
    pub(super) fn add(&mut self, report: Self) {
        self.tables = self.tables.wrapping_add(report.tables);
        self.records = self.records.wrapping_add(report.records);
        self.runs = self.runs.wrapping_add(report.runs);
        self.run_bytes = self.run_bytes.wrapping_add(report.run_bytes);
        self.held_bytes = self.held_bytes.wrapping_add(report.held_bytes);
        self.filter_build_bytes = self.filter_build_bytes.max(report.filter_build_bytes);
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn since(self, before: Self) -> Self {
        Self {
            tables: self.tables.wrapping_sub(before.tables),
            records: self.records.wrapping_sub(before.records),
            runs: self.runs.wrapping_sub(before.runs),
            run_bytes: self.run_bytes.wrapping_sub(before.run_bytes),
            held_bytes: self.held_bytes.wrapping_sub(before.held_bytes),
            filter_build_bytes: if self.tables == before.tables {
                0
            } else {
                self.filter_build_bytes
            },
        }
    }
}

#[test]
fn flush_reports_keep_exact_deltas_across_counter_rollover() {
    let mut totals = FlushReport {
        tables: usize::MAX,
        records: usize::MAX,
        runs: usize::MAX,
        run_bytes: usize::MAX - 1,
        held_bytes: usize::MAX - 2,
        filter_build_bytes: 9,
    };
    let before = totals;
    let flush = FlushReport {
        tables: 1,
        records: 12,
        runs: 2,
        run_bytes: 512,
        held_bytes: 64,
        filter_build_bytes: 16,
    };
    totals.add(flush);
    assert_eq!(totals.since(before), flush);
    assert_eq!(totals.since(totals), FlushReport::default());
}

#[test]
fn publishing_a_flush_at_the_counter_limit_keeps_the_data_readable() {
    let e = Engine::in_memory(Options::default()).unwrap();
    let ks = e.ks();
    ks.put(b"key", b"value").unwrap();
    {
        let mut shared = e.core.write_shared();
        shared.flushed_bytes = u64::MAX;
        shared.flushes = u64::MAX;
    }
    let report = e.flush().unwrap();
    let stats = e.engine_stats();
    assert_eq!(stats.flushes, 0);
    assert_eq!(stats.flushed_bytes, report.run_bytes as u64 - 1);
    assert_eq!(e.reader().get(&ks, b"key").unwrap(), Some(&b"value"[..]));
}

impl Core {
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn stats(&self) -> EngineStats {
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
            max_waiting_rows: most(|s| s.waiting_rows),
            waiting_files: sum(|space| space.waiting_files),
            max_stripes: most(|space| space.stripes),
            partitions: self.partitions.len(),
            flushes: shared.flushes,
            flushed_bytes: shared.flushed_bytes,
            keyspaces: spaces.len(),
        }
    }

    /// Stored bytes for each live keyspace, in name order.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn keyspace_stats(&self) -> Vec<KeyspaceDetail> {
        self.keyspace_stats_in(&self.read_shared()).0
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn keyspace_stats_in(&self, state: &SharedState) -> (Vec<KeyspaceDetail>, usize) {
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
                    stripes: 1,
                    ..Default::default()
                }
            })
            .collect();
        (spaces, dictionaries)
    }

    pub(super) fn storage(&self, id: u32, space: &KeyspaceState) -> (usize, usize, usize) {
        if let Some(pic) = self.waves.picture(id) {
            let (runs, bytes, logical) = pic.storage();
            return (runs, bytes + pic.dictionary_storage(space), logical);
        }
        (0, space.dictionary_storage(), 0)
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
