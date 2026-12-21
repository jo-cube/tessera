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
