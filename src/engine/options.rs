//! Engine options, their validation and compression.

use super::*;

/// Engine configuration, fixed when the engine opens. Start from
/// [`Options::default`] and assign the fields to change; fields may be added.
///
/// ```
/// let mut options = tessera::Options::default();
/// options.memory_limit = Some(256 << 20);
/// options.memtable_size = 32 << 20;
/// let engine = tessera::Engine::in_memory(options)?;
/// # Ok::<(), tessera::Error>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Options {
    /// Writer admission budget in bytes, at least 2 MiB. `None`
    /// (the default) is unlimited. See [Memory](crate#memory).
    pub memory_limit: Option<usize>,
    /// Combined charge across partitions that triggers memtable rotation
    /// (default 64 MiB). A record is charged its key, its value, a 1–5 byte
    /// keyspace prefix and 80 bytes, so this also bounds the largest record.
    pub memtable_size: usize,
    /// The size ratio between adjacent levels, at least 2 (default 10).
    /// Validated but unused with `TESSERA_KEYS_FIRST=1`.
    pub level_ratio: usize,
    /// Builder threads, started with the engine, building flush slices,
    /// compaction pieces and dictionary training attempts in parallel, at
    /// least 1 (default half the CPUs, at least 1); see `docs/options.md`.
    /// Checkpoint recovery uses the greater of this value and the CPU count
    /// capped at 4, or one thread when [`Self::memory_limit`] is set.
    pub background_threads: usize,
    /// How new runs store their blocks (default [`Compression::Zstd`]).
    pub compression: Compression,
    /// The target **stored** bytes of a block, after compression, from 1
    /// byte to 4 KiB (default 1 KiB). Smaller blocks decode less per point
    /// read and compress worse. The raw cap is 64 times the target.
    /// A record exceeding the cap occupies a block of its own.
    /// [`Compression::Uncompressed`] ignores the target and uses
    /// 16 KiB raw blocks.
    pub block_size: usize,
    /// Bytes of decoded latest values kept for point reads that miss the
    /// memtables (default 0, no cache). Publishing new data in a keyspace
    /// invalidates its older entries.
    /// Each entry charges allocator-rounded key and value buffers plus 128
    /// bytes toward [`Self::memory_limit`], which caps the cache at a
    /// sixteenth of the limit; writers waiting for memory evict
    /// entries first. Worth it when readers' hot keys are not the ones being
    /// written; see the [guide](crate#caches).
    pub record_cache_size: usize,
    /// Bytes of decoded blocks shared by every reader thread (default 0: no
    /// cache). A point read that misses its thread's last decoded blocks
    /// looks here before decompressing; a block enters on its second request.
    /// Entries hold raw blocks (see [`Self::block_size`]) and are
    /// charged toward [`Self::memory_limit`], which caps this cache at a
    /// sixteenth of the limit, separately from the record cache; writers
    /// waiting for memory evict entries first. Worth it when threads read
    /// keys stored near each other; see the [guide](crate#caches).
    pub block_cache_size: usize,
    /// Which bytes of a key pick its memtable partition, in every keyspace
    /// (default [`PartitionKey::WholeKey`]). See [`PartitionKey`] for
    /// routing rules and `docs/guide.md` for workload guidance.
    pub partition_key: PartitionKey,
    // Deterministic scheduling and small run fixtures, absent from the public build.
    #[cfg(test)]
    pub(crate) target_run_len: usize,
    #[cfg(test)]
    pub(crate) last_seq: u64,
    #[cfg(test)]
    pub(crate) max_frozen_memtables: usize,
    #[cfg(test)]
    pub(crate) bulk_ingest_min: Option<usize>,
    #[cfg(test)]
    pub(crate) background_compaction: Option<CompactionPolicy>,
    #[cfg(test)]
    pub(crate) partitions: Option<usize>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memory_limit: None,
            memtable_size: 64 << 20,
            level_ratio: 10,
            background_threads: std::thread::available_parallelism()
                .map_or(1, |cpus| (cpus.get() / 2).max(1)),
            compression: Compression::default(),
            block_size: TARGET_BLOCK_COMPRESSED,
            record_cache_size: 0,
            block_cache_size: 0,
            partition_key: PartitionKey::WholeKey,
            #[cfg(test)]
            target_run_len: TARGET_RUN_LEN,
            #[cfg(test)]
            last_seq: 0,
            #[cfg(test)]
            max_frozen_memtables: MAX_FROZEN_MEMTABLES,
            #[cfg(test)]
            bulk_ingest_min: None,
            #[cfg(test)]
            background_compaction: Some(CompactionPolicy::default()),
            #[cfg(test)]
            partitions: None,
        }
    }
}

/// Upper bound on automatic memtable partitions.
pub(super) const MAX_PARTITIONS: usize = 32;
/// `memtable_size` per partition: each active partition may hold a partly
/// filled 1 MiB chunk, so chunk slack stays within half the memtable.
const MEMTABLE_BYTES_PER_PARTITION: usize = 2 * crate::chunk::CHUNK_BYTES;
/// `memory_limit` per partition: chunk slack stays within an eighth of it.
const LIMIT_BYTES_PER_PARTITION: usize = 8 * crate::chunk::CHUNK_BYTES;

/// One partition per CPU, up to [`MAX_PARTITIONS`], and no more than the
/// memtable and the memory limit each leave room for; at least one.
fn partitions_for(cpus: usize, memtable_size: usize, memory_limit: Option<usize>) -> usize {
    let limit = memory_limit.map_or(MAX_PARTITIONS, |l| l / LIMIT_BYTES_PER_PARTITION);
    cpus.clamp(1, MAX_PARTITIONS)
        .min(memtable_size / MEMTABLE_BYTES_PER_PARTITION)
        .min(limit)
        .max(1)
}

/// The largest share of `memory_limit` the record cache, and separately the
/// block cache, takes.
const CACHE_SHARE: usize = 16;

/// The least `memory_limit`. The active memtable takes memory in 1 MiB pool
/// chunks, each counted in full when taken, so a smaller limit leaves no
/// room to fill one and makes nearly every write flush or fail.
pub(super) const MIN_MEMORY_LIMIT: usize = 2 * crate::chunk::CHUNK_BYTES;

impl Options {
    /// Fixed memtable partition count chosen at open.
    pub(super) fn partition_count(&self) -> usize {
        #[cfg(test)]
        if let Some(count) = self.partitions {
            return count.max(1);
        }
        #[cfg(test)]
        if let Ok(raw) = std::env::var("TESSERA_TEST_PARTITIONS")
            && let Ok(count) = raw.parse::<usize>()
        {
            return count.max(1);
        }
        let cpus = std::thread::available_parallelism().map_or(1, |cpus| cpus.get());
        partitions_for(cpus, self.memtable_size, self.memory_limit)
    }
    /// The record cache's capacity, or `None` for no cache.
    pub(super) fn record_cache_bytes(&self) -> Option<usize> {
        self.cache_bytes(self.record_cache_size)
    }

    /// The block cache's capacity, or `None` for no cache.
    pub(super) fn block_cache_bytes(&self) -> Option<usize> {
        self.cache_bytes(self.block_cache_size)
    }

    fn cache_bytes(&self, size: usize) -> Option<usize> {
        let cap = self.memory_limit.map_or(usize::MAX, |l| l / CACHE_SHARE);
        Some(size.min(cap)).filter(|&bytes| bytes > 0)
    }

    /// The one check of these options, made before an engine starts a
    /// worker, allocates or touches a file. See [`ConfigError`].
    pub(super) fn validate(&self) -> Result<(), ConfigError> {
        if let Some(limit) = self.memory_limit {
            ConfigError::check(
                "Options::memory_limit",
                limit as u64,
                MIN_MEMORY_LIMIT as u64,
                usize::MAX as u64,
                "the active memtable takes memory in 1 MiB chunks, so the limit must leave room to fill one",
            )?;
        }
        ConfigError::check(
            "Options::memtable_size",
            self.memtable_size as u64,
            (ENTRY_OVERHEAD + MAX_PREFIX_LEN) as u64,
            (usize::MAX / 2) as u64,
            "it must admit the smallest record in any keyspace, and twice it must not overflow",
        )?;
        ConfigError::check(
            "Options::background_threads",
            self.background_threads as u64,
            1,
            usize::MAX as u64,
            "at least one builder is required",
        )?;
        ConfigError::check(
            "Options::level_ratio",
            self.level_ratio as u64,
            2,
            usize::MAX as u64,
            "level sizes must grow by at least two",
        )?;
        ConfigError::check(
            "Options::block_size",
            self.block_size as u64,
            1,
            MAX_BLOCK_SIZE as u64,
            "stored targets are from 1 byte to 4 KiB, bounding the raw cap at 256 KiB",
        )?;
        ConfigError::check(
            "Options::record_cache_size",
            self.record_cache_size as u64,
            0,
            (usize::MAX / 2) as u64,
            "the cache's charges must not overflow the memory usage",
        )?;
        ConfigError::check(
            "Options::block_cache_size",
            self.block_cache_size as u64,
            0,
            (usize::MAX / 2) as u64,
            "the cache's charges must not overflow the memory usage",
        )?;
        if let PartitionKey::Segments { count, .. } = self.partition_key {
            ConfigError::check(
                "Options::partition_key",
                count as u64,
                1,
                usize::MAX as u64,
                "segment count must be at least one",
            )?;
        }
        Ok(())
    }
}

/// An option lies outside its supported range. Nothing was started or written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConfigError {
    /// The setting, as `Type::field`.
    pub setting: &'static str,
    /// Its value.
    pub value: u64,
    /// The least value accepted, given the other settings.
    pub min: u64,
    /// The greatest value accepted.
    pub max: u64,
    /// Why the range is what it is.
    pub reason: &'static str,
}

impl ConfigError {
    /// Refuses `value` outside `min..=max`. Callers widen `usize` settings,
    /// which fit in `u64` on every target.
    fn check(
        setting: &'static str,
        value: u64,
        min: u64,
        max: u64,
        reason: &'static str,
    ) -> Result<(), Self> {
        if (min..=max).contains(&value) {
            return Ok(());
        }
        Err(Self {
            setting,
            value,
            min,
            max,
            reason,
        })
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            setting,
            value,
            min,
            max,
            reason,
        } = self;
        if *max == u64::MAX {
            write!(
                f,
                "{setting} is {value} but must be at least {min}: {reason}"
            )
        } else {
            write!(
                f,
                "{setting} is {value} but must be from {min} to {max}: {reason}"
            )
        }
    }
}

impl std::error::Error for ConfigError {}

/// How new runs store their blocks. Zstandard trains a shared dictionary per
/// keyspace (16–256 KiB, kept within one sixteenth of stored bytes) once
/// enough data accumulates, with independently decoded blocks sized to
/// [`Options::block_size`]. Every decode borrows the run's shared prepared
/// decompression tables without copying them into the reader's context.
///
/// Every block records how it is stored, so an engine reads runs built with
/// any setting. A change applies to newly encoded blocks: blocks that
/// compaction copies forward keep the setting they were built with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Compression {
    /// Zstandard level 3, with per-keyspace trained dictionaries and adaptive
    /// blocks.
    #[default]
    Zstd,
    /// Raw 16 KiB blocks, read in place.
    Uncompressed,
    /// Zstandard level 3 with literals stored uncompressed: faster gets,
    /// larger runs. Weakly compressible data comes out larger than with
    /// [`Uncompressed`](Self::Uncompressed), the better choice there.
    ZstdFastDecode,
}
impl Compression {
    pub(super) fn encoding(self) -> Encoding {
        match self {
            Self::Zstd => Codec::Zstd.into(),
            Self::Uncompressed => Codec::None.into(),
            Self::ZstdFastDecode => Encoding {
                codec: Codec::Zstd,
                raw_literals: true,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    #[test]
    fn partitions_follow_cpus_memtable_and_limit() {
        // CPUs alone, capped.
        assert_eq!(partitions_for(0, 64 * MIB, None), 1);
        assert_eq!(partitions_for(1, 64 * MIB, None), 1);
        assert_eq!(partitions_for(6, 64 * MIB, None), 6);
        assert_eq!(partitions_for(96, 64 * MIB, None), 32);
        // One per 2 MiB of memtable, at least one.
        assert_eq!(partitions_for(32, 16 * MIB, None), 8);
        assert_eq!(partitions_for(32, 4 * MIB, None), 2);
        assert_eq!(partitions_for(32, 2 * MIB, None), 1);
        assert_eq!(partitions_for(32, 4 << 10, None), 1);
        // One per 8 MiB of limit, stepping by one, at least one.
        assert_eq!(partitions_for(32, 64 * MIB, Some(2 * MIB)), 1);
        assert_eq!(partitions_for(32, 64 * MIB, Some(16 * MIB)), 2);
        assert_eq!(partitions_for(32, 64 * MIB, Some(24 * MIB)), 3);
        assert_eq!(partitions_for(32, 64 * MIB, Some(128 * MIB)), 16);
        assert_eq!(partitions_for(32, 64 * MIB, Some(1 << 40)), 32);
        // Background threads play no part.
        let options = Options {
            background_threads: 1,
            memtable_size: 64 * MIB,
            ..Options::default()
        };
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
        if std::env::var_os("TESSERA_TEST_PARTITIONS").is_none() {
            assert_eq!(options.partition_count(), cpus.clamp(1, 32));
        }
    }
}
