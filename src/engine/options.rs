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
    /// Writer admission and recovery budget in bytes, at least 2 MiB. `None`
    /// (the default) is unlimited. Less room can cause earlier rotations and
    /// longer writer waits. See [Memory](crate#memory).
    pub memory_limit: Option<usize>,
    /// Target charge across partitions for memtable rotation
    /// (default 64 MiB, range `85..=usize::MAX / 2`). Each record must
    /// fit with its key, value, 1–5 byte keyspace prefix and 80 bytes of
    /// overhead, even on replacement. A [`MAX_VALUE_LEN`] value therefore
    /// needs a larger setting. A memory limit lowers the rotation target
    /// to at most one twenty-fourth of that limit.
    pub memtable_size: usize,
    /// Workers shared by flushes, key merges, gathers, folds and dictionary
    /// training. At least one, defaulting to half the CPUs rounded down
    /// with a minimum of one.
    /// Recovery uses one thread with [`Self::memory_limit`]. Otherwise its
    /// thread budget is `max(background_threads, min(available_cpus, 4))`.
    pub background_threads: usize,
    /// How new packed blocks and waiting value pages are stored (default [`Compression::Zstd`]).
    pub compression: Compression,
    /// The target **stored** bytes of a block, after compression, from 1
    /// byte to 4 KiB (default 1 KiB). Compressed blocks normally hold at
    /// most 64 times the target in raw bytes. An oversized record can
    /// occupy its own block. [`Compression::Uncompressed`] targets 16 KiB
    /// of raw data per block. The option also affects workspace estimates.
    pub block_size: usize,
    /// Budget for latest values and misses from gets and multi-gets
    /// that miss the memtables. Publishing new data in a keyspace
    /// invalidates its older entries. Snapshot reads bypass this cache.
    ///
    /// The default is zero (off). The maximum setting is `usize::MAX / 2`.
    /// Each cache's effective capacity is separately limited to one
    /// sixteenth of [`Self::memory_limit`] when set. See [Caches](crate#caches).
    pub record_cache_size: usize,
    /// Budget for sharing decoded packed blocks between single-key
    /// lookups. Waiting pages, multi-gets and scans bypass this cache.
    /// A repeated request can admit a block if there is room.
    /// The default and limits match [`Self::record_cache_size`].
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
    pub(crate) bulk_ingest_min: Option<usize>,
    #[cfg(test)]
    pub(crate) partitions: Option<usize>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memory_limit: None,
            memtable_size: 64 << 20,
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
            bulk_ingest_min: None,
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
    /// worker or touches a file.
    pub(super) fn validate(&self) -> Result<()> {
        if let Some(limit) = self.memory_limit {
            check(
                "Options::memory_limit",
                limit,
                MIN_MEMORY_LIMIT,
                usize::MAX,
                "the active memtable needs room to fill a 1 MiB chunk",
            )?;
        }
        check(
            "Options::memtable_size",
            self.memtable_size,
            ENTRY_OVERHEAD + MAX_PREFIX_LEN,
            usize::MAX / 2,
            "it must fit an empty record in any keyspace and be safe to double",
        )?;
        check(
            "Options::background_threads",
            self.background_threads,
            1,
            usize::MAX,
            "at least one background worker is required",
        )?;
        check(
            "Options::block_size",
            self.block_size,
            1,
            MAX_BLOCK_SIZE,
            "the raw block cap is 64 times the target and cannot exceed 256 KiB",
        )?;
        for (setting, bytes) in [
            ("Options::record_cache_size", self.record_cache_size),
            ("Options::block_cache_size", self.block_cache_size),
        ] {
            check(
                setting,
                bytes,
                0,
                usize::MAX / 2,
                "the cache's charges must not overflow the memory usage",
            )?;
        }
        if let PartitionKey::Segments { count, .. } = self.partition_key {
            check(
                "Options::partition_key segment count",
                count,
                1,
                usize::MAX,
                "a routing prefix needs at least one segment",
            )?;
        }
        Ok(())
    }
}

fn check(setting: &str, value: usize, min: usize, max: usize, reason: &str) -> Result<()> {
    if (min..=max).contains(&value) {
        return Ok(());
    }
    let message = if max == usize::MAX {
        format!("{setting} is {value} but must be at least {min} because {reason}")
    } else {
        format!("{setting} is {value} but must be from {min} to {max} because {reason}")
    };
    Err(Error::new(ErrorKind::Config, message))
}

/// How new packed blocks and waiting value pages are stored. Zstandard
/// can use a trained dictionary shared by runs in one keyspace. Blocks
/// decode independently with the run's prepared dictionary tables.
///
/// Every block records how it is stored, so an engine reads runs built with
/// any setting. A change applies to newly encoded blocks: blocks that
/// compaction copies forward keep the setting they were built with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Compression {
    /// Zstandard with adaptive packed blocks and optional dictionaries.
    #[default]
    Zstd,
    /// Raw packed blocks targeting 16 KiB and uncompressed waiting pages.
    Uncompressed,
    /// Zstandard with literal compression disabled.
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
    fn a_small_limit_caps_both_caches_but_a_record_can_still_exceed_it() {
        let options = Options {
            memory_limit: Some(MIN_MEMORY_LIMIT),
            memtable_size: 64 * MIB,
            record_cache_size: usize::MAX / 2,
            block_cache_size: usize::MAX / 2,
            ..Options::default()
        };
        let cap = Some(MIN_MEMORY_LIMIT / 16);
        assert_eq!(options.record_cache_bytes(), cap);
        assert_eq!(options.block_cache_bytes(), cap);
        let engine = Engine::in_memory(options).unwrap();
        assert_eq!(engine.core.rotation_budget(), MIN_MEMORY_LIMIT / 24);
        let space = engine.ks();
        space.put(b"k", b"small").unwrap();
        let error = space.put(b"k", &vec![0; MIN_MEMORY_LIMIT]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        assert_eq!(space.get(b"k").unwrap().as_deref(), Some(&b"small"[..]));
    }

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
