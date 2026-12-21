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

/// A summary of an engine's state. With wave catalogs, level 0 means
/// waiting rows. Each packed stripe counts as one deeper level. Run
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
    /// Total memory charged to writer admission. For a quiescent leveled
    /// engine this is the sum of `memtable_bytes`,
    /// `run_bytes`, `held_bytes`, `snapshot_bytes`,
    /// `pool_unaccounted_bytes`, `build_output_bytes`, `build_workspace_bytes`,
    /// `directory_bytes`, `reader_bytes` and the record and block caches (if
    /// enabled). Wave admission uses the allocation ledger. Published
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
    /// Shared directory page allocations, including their vector capacity.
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
    /// Maximum free reserve: `min(32 MiB, memory_limit / 32)` in whole
    /// chunks, or 32 MiB without a limit. The pool does not preallocate this
    /// amount. Reserve bytes are resident engine memory.
    pub pool_reserve_limit: usize,
    /// The most published runs whose key ranges share one key: the most
    /// blocks a point read of a key absent from the memtables may decode
    /// on the leveled path. A waiting row can answer from its keys alone.
    /// Scans may have one additional lazy input per deeper level.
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
    /// Flushes whose runs level 0 holds, a tail run counting as the flushes
    /// merged into it. Writers pace above 12 and stop at 20; pending flushes
    /// can still publish while they wait. For wave catalogs this is the
    /// largest waiting row count of any keyspace, without those stops.
    pub level0_flushes: usize,
    /// Runs in level 0.
    pub level0_runs: usize,
    /// Levels below level 0, including empty ones, which compaction adds
    /// as the data grows.
    pub levels: usize,
    /// Memtable partitions, fixed at open.
    pub partitions: usize,
    /// Flushes published since the engine started, whether a write or the
    /// caller started them.
    pub flushes: u64,
    /// Stored bytes those flushes published.
    pub flushed_bytes: u64,
    /// Live keyspaces. The run, byte and level figures above are totals,
    /// or for `max_overlap`, `level0_flushes` and `levels` the most, over
    /// them; [`KeyspaceDetail`] gives each one's.
    pub keyspaces: usize,
}

/// One keyspace's runs and levels, with the same interpretation of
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
    /// Flushes whose runs its level 0 holds, its tail run counting as the
    /// flushes merged into it.
    pub level0_flushes: usize,
    /// Runs in its level 0.
    pub level0_runs: usize,
    /// Its levels below level 0.
    pub levels: usize,
}

impl FlushReport {
    pub(super) fn add(&mut self, report: Self) {
        self.tables += report.tables;
        self.records += report.records;
        self.runs += report.runs;
        self.run_bytes += report.run_bytes;
        self.held_bytes += report.held_bytes;
        self.filter_build_bytes = self.filter_build_bytes.max(report.filter_build_bytes);
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn since(self, before: Self) -> Self {
        Self {
            tables: self.tables - before.tables,
            records: self.records - before.records,
            runs: self.runs - before.runs,
            run_bytes: self.run_bytes - before.run_bytes,
            held_bytes: self.held_bytes - before.held_bytes,
            filter_build_bytes: if self.tables == before.tables {
                0
            } else {
                self.filter_build_bytes
            },
        }
    }
}
