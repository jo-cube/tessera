//! Keyspaces inside the engine: each one's runs, levels and directory, and
//! the prefix that keeps its records apart in the shared memtables.
//!
//! Memtable keys are the keyspace ID as an LEB128 varint followed by the
//! caller's key. The varint is prefix-free, so each keyspace's records are
//! contiguous and keep their own order. A flush cuts at every keyspace
//! boundary and strips the prefix, so runs hold one keyspace's keys as the
//! caller wrote them, and the keyspace of a run is known only from the
//! keyspace that holds it, in memory and in the manifest.

use super::*;

pub(crate) fn segments_slice(bytes: &[u8], delim: u8, count: usize) -> Option<&[u8]> {
    if count == 0 {
        return None;
    }
    let mut seen = 0;
    for (at, &byte) in bytes.iter().enumerate() {
        if byte == delim {
            seen += 1;
            if seen == count {
                return Some(&bytes[..at]);
            }
        }
    }
    None
}

/// Which bytes of a key route it to a memtable partition: the engine-wide
/// rule set by [`Options::partition_key`].
///
/// The engine hashes the routing bytes, never the keyspace name or ID, so
/// keys sharing them land in one partition across all keyspaces. A key the
/// rule does not fit (shorter than [`Prefix`](Self::Prefix), with fewer than
/// `count` occurrences of `delim` in [`Segments`](Self::Segments), or where
/// [`Custom`](Self::Custom) returns `None` or a length past the key) is routed
/// by its whole key instead.
///
/// The rule governs memtable partitioning only; it does not affect persisted
/// runs or run-level filters (see [`PrefixFilter`]). It decides what one
/// partition can serve alone:
///
/// - A [`WriteBatch`] whose keys share routing bytes locks one partition.
/// - [`Reader::prefix`] reads one partition when its prefix contains a
///   complete partition key, and [`Reader::range`] when the longest common
///   prefix of its two bounds does. Other scans, and every scan under
///   [`WholeKey`](Self::WholeKey), read all partitions.
///
/// # Examples
///
/// ```
/// use tessera::{Engine, Options, PartitionKey};
///
/// // Keys look like `user42/orders/17`: route by the part before the first `/`.
/// let mut options = Options::default();
/// options.partition_key = PartitionKey::Segments { delim: b'/', count: 1 };
/// let engine = Engine::in_memory(options)?;
/// let orders = engine.keyspace("orders")?;
/// orders.put(b"user42/orders/17", b"open")?;
/// // No `/`: routed by the whole key.
/// orders.put(b"version", b"1")?;
///
/// // A scan of `user42/` reads one partition.
/// let mut reader = engine.reader();
/// let mut scan = reader.prefix(&orders, b"user42/");
/// assert_eq!(scan.next()?.map(|(key, _)| key.to_vec()), Some(b"user42/orders/17".to_vec()));
/// # Ok::<(), tessera::Error>(())
/// ```
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub enum PartitionKey {
    /// The whole key (the default). Point writes and lookups spread across
    /// partitions; prefix and range scans read all partitions.
    #[default]
    WholeKey,
    /// The first `n` bytes of the key.
    Prefix(usize),
    /// The bytes before the `count`-th occurrence of `delim` (`count >= 1`).
    Segments {
        /// The delimiter byte separating segments.
        delim: u8,
        /// How many leading segments form the partition key (at least 1).
        count: usize,
    },
    /// A pure function of the key returning the length of its partition key
    /// (the engine hashes the key's first `n` bytes), or `None` if the key has
    /// none. If it returns `n` for a scan prefix, it must return `n` for every
    /// key starting with that prefix, or scans may miss keys.
    ///
    /// Rules compare equal by function identity ([`std::ptr::fn_addr_eq`]).
    Custom(fn(&[u8]) -> Option<usize>),
}

impl PartialEq for PartitionKey {
    fn eq(&self, other: &Self) -> bool {
        match (*self, *other) {
            (Self::Prefix(a), Self::Prefix(b)) => a == b,
            (
                Self::Segments {
                    delim: da,
                    count: ca,
                },
                Self::Segments {
                    delim: db,
                    count: cb,
                },
            ) => da == db && ca == cb,
            (Self::WholeKey, Self::WholeKey) => true,
            (Self::Custom(a), Self::Custom(b)) => std::ptr::fn_addr_eq(a, b),
            _ => false,
        }
    }
}
impl Eq for PartitionKey {}

impl PartitionKey {
    /// The routing bytes the rule finds in `bytes`, or `None` if it finds none.
    pub(crate) fn slice(self, bytes: &[u8]) -> Option<&[u8]> {
        match self {
            Self::WholeKey => None,
            Self::Prefix(n) => bytes.get(..n),
            Self::Segments { delim, count } => segments_slice(bytes, delim, count),
            Self::Custom(f) => f(bytes).and_then(|n| bytes.get(..n)),
        }
    }

    /// The partition of `key` among `count`: its routing bytes hashed, or the
    /// whole key hashed when the rule finds none.
    pub(super) fn partition_of(self, key: &[u8], count: usize) -> usize {
        if count <= 1 {
            return 0;
        }
        let routed = self.slice(key).unwrap_or(key);
        (crate::run::key_hash(routed) as usize) % count
    }

    /// The one partition holding every key that starts with `prefix`, or
    /// `None` if they may lie in any. A key the rule does not fit cannot start
    /// with a prefix it fits, so whole-key routing never hides one.
    pub(super) fn scan_partition(self, prefix: Option<&[u8]>, count: usize) -> Option<usize> {
        if count <= 1 {
            return Some(0);
        }
        prefix
            .and_then(|prefix| self.slice(prefix))
            .map(|s| (crate::run::key_hash(s) as usize) % count)
    }
}

/// Which prefix of a key a keyspace indexes in its runs' prefix Bloom filters:
/// the per-keyspace rule set through [`KeyspaceOptions`].
///
/// When enabled, runs built for that keyspace carry a blocked Bloom filter
/// over the distinct prefixes the rule finds in their keys (always on
/// non-bottom runs, and on bottom runs when at least 16 records share each
/// distinct prefix). A [`Reader::prefix`] whose prefix contains a complete
/// filter prefix, or a [`Reader::range`] whose two bounds share one, skips
/// any run whose filter rules that prefix out without decoding a block. Keys
/// the rule does not fit add nothing to the filter; such a key never starts
/// with a scan prefix the rule fits.
///
/// The rule is saved with the keyspace in checkpoints. Reopening with
/// [`Engine::keyspace`] or [`Engine::existing_keyspace`] keeps the saved rule,
/// and background compaction uses it before any handle is taken. Passing a
/// different rule to [`Engine::keyspace_with`] replaces it for later builds
/// and scans; runs built under an earlier rule keep their filters, ignored
/// under the new rule, until compaction rewrites them.
///
/// # Examples
///
/// ```
/// use tessera::{Engine, KeyspaceOptions, Options, PrefixFilter};
///
/// // Keys look like `item/<id>/<location>`: filter by `item/<id>`.
/// let engine = Engine::in_memory(Options::default())?;
/// let items = engine.keyspace_with(
///     "items",
///     KeyspaceOptions::default()
///         .prefix_filter(PrefixFilter::Segments { delim: b'/', count: 2 }),
/// )?;
/// items.put(b"item/0042/us-east", b"12")?;
/// let mut reader = engine.reader();
/// let mut scan = reader.prefix(&items, b"item/0042/");
/// assert_eq!(scan.next()?.map(|(key, _)| key.to_vec()), Some(b"item/0042/us-east".to_vec()));
/// # Ok::<(), tessera::Error>(())
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PrefixFilter {
    /// No prefix filter (the default).
    #[default]
    None,
    /// The first `n` bytes of the key.
    Prefix(usize),
    /// The bytes before the `count`-th occurrence of `delim` (`count >= 1`).
    Segments {
        /// The delimiter byte separating segments.
        delim: u8,
        /// How many leading segments form the prefix (at least 1).
        count: usize,
    },
    /// Every leading segment prefix from 1 through `count` occurrences of
    /// `delim` (`count >= 1`; levels past 64 are not indexed), indexed
    /// together in one filter per run.
    ///
    /// A scan at any indexed level skips runs that cannot hold its prefix. On
    /// bottom runs each level faces the 16-record density gate on its own, so
    /// a run keeps whichever levels are dense enough and a finer scan falls
    /// back to the deepest kept coarser level.
    SegmentsUpTo {
        /// The delimiter byte separating segments.
        delim: u8,
        /// Deepest leading segment level to index (at least 1).
        count: usize,
    },
}

impl PrefixFilter {
    pub(super) fn validate(self) -> Result<(), Error> {
        match self {
            Self::Segments { count: 0, .. } => Err(Error::new(
                ErrorKind::InvalidInput,
                "PrefixFilter::Segments count must be at least 1",
            )),
            Self::SegmentsUpTo { count: 0, .. } => Err(Error::new(
                ErrorKind::InvalidInput,
                "PrefixFilter::SegmentsUpTo count must be at least 1",
            )),
            _ => Ok(()),
        }
    }

    /// The prefix bytes a single-level rule finds in `bytes`, or `None` if it
    /// finds none (or for [`SegmentsUpTo`](Self::SegmentsUpTo), which indexes
    /// multiple levels).
    pub(crate) fn slice(self, bytes: &[u8]) -> Option<&[u8]> {
        match self {
            Self::None | Self::SegmentsUpTo { .. } => None,
            Self::Prefix(n) => bytes.get(..n),
            Self::Segments { delim, count } => segments_slice(bytes, delim, count),
        }
    }

    /// The hash of the prefix a single-level rule finds in `bytes`, as a run's
    /// prefix filter holds it, or `None` if it finds none.
    pub(crate) fn hash_of(self, bytes: &[u8]) -> Option<u64> {
        self.slice(bytes).map(crate::run::key_hash)
    }

    /// The tagged probe for `bytes` under this rule, or `None` if the rule is
    /// disabled or does not fit `bytes`.
    pub(crate) fn probe(self, bytes: &[u8]) -> Option<crate::run::PrefixProbe> {
        let tag = self.tag();
        if tag == 0 {
            return None;
        }
        match self {
            Self::None => None,
            Self::Prefix(_) | Self::Segments { .. } => {
                Some(crate::run::PrefixProbe::single(tag, self.hash_of(bytes)?))
            }
            Self::SegmentsUpTo { delim, count } => {
                crate::run::PrefixProbe::segments_up_to(tag, bytes, delim, count)
            }
        }
    }

    /// Canonical tag persisted in manifests and beside each run's prefix
    /// filter: 0 for [`None`](Self::None), bijective over all valid rules.
    pub(crate) fn tag(self) -> u64 {
        match self {
            Self::None => 0,
            // No key is longer than `u32::MAX` bytes, so longer prefixes
            // find nothing alike.
            Self::Prefix(n) => 1 | ((n.min(u32::MAX as usize) as u64) << 8),
            Self::Segments { delim, count } if count > 0 => {
                2 | (u64::from(delim) << 8) | ((count.min(u32::MAX as usize) as u64) << 16)
            }
            Self::SegmentsUpTo { delim, count } if count > 0 => {
                3 | (u64::from(delim) << 8) | ((count.min(u32::MAX as usize) as u64) << 16)
            }
            Self::Segments { .. } | Self::SegmentsUpTo { .. } => 0,
        }
    }

    /// Decodes a canonical tag from [`Self::tag`], rejecting unknown kinds,
    /// non-zero reserved bits and zero segment counts.
    pub(crate) fn from_tag(tag: u64) -> Option<Self> {
        match tag & 0xff {
            0 if tag == 0 => Some(Self::None),
            1 if tag >> 40 == 0 => Some(Self::Prefix(((tag >> 8) & 0xffff_ffff) as usize)),
            2 if tag >> 48 == 0 => {
                let delim = ((tag >> 8) & 0xff) as u8;
                let count = ((tag >> 16) & 0xffff_ffff) as usize;
                (count > 0).then_some(Self::Segments { delim, count })
            }
            3 if tag >> 48 == 0 => {
                let delim = ((tag >> 8) & 0xff) as u8;
                let count = ((tag >> 16) & 0xffff_ffff) as usize;
                (count > 0).then_some(Self::SegmentsUpTo { delim, count })
            }
            _ => None,
        }
    }
}

/// Configuration for one keyspace, passed to [`Engine::keyspace_with`].
/// Start from [`KeyspaceOptions::default`] and set the fields to change;
/// fields may be added.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyspaceOptions {
    /// Run-level prefix Bloom filter rule (default [`PrefixFilter::None`]).
    pub prefix_filter: PrefixFilter,
}

impl KeyspaceOptions {
    /// Sets [`Self::prefix_filter`] and returns `self`.
    pub fn prefix_filter(mut self, filter: PrefixFilter) -> Self {
        self.prefix_filter = filter;
        self
    }
}

/// The most live keyspaces an engine holds.
pub(super) const MAX_KEYSPACES: usize = 4096;

/// The longest prefix: a `u32` in LEB128.
pub(super) const MAX_PREFIX_LEN: usize = 5;

/// A keyspace ID as the prefix of its memtable keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeyPrefix {
    bytes: [u8; MAX_PREFIX_LEN],
    len: u8,
}

impl KeyPrefix {
    pub(super) fn new(id: u32) -> Self {
        let (mut bytes, mut len, mut rest) = ([0; MAX_PREFIX_LEN], 0, id);
        loop {
            let low = (rest & 0x7f) as u8;
            rest >>= 7;
            if rest == 0 {
                bytes[len] = low;
                len += 1;
                return Self {
                    bytes,
                    len: len as u8,
                };
            }
            bytes[len] = low | 0x80;
            len += 1;
        }
    }

    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.bytes[..usize::from(self.len)]
    }

    /// The keyspace ID and the caller's key of a key as the memtables store
    /// it, or `None` if it does not start with a prefix [`Self::new`] makes.
    #[inline]
    pub(super) fn split(stored: &[u8]) -> Option<(u32, &[u8])> {
        let (&first, rest) = stored.split_first()?;
        if first < 0x80 {
            return Some((u32::from(first), rest));
        }
        Self::split_multi(stored)
    }

    #[cold]
    fn split_multi(stored: &[u8]) -> Option<(u32, &[u8])> {
        let mut id = 0u64;
        for (at, &byte) in stored.iter().take(MAX_PREFIX_LEN).enumerate() {
            id |= u64::from(byte & 0x7f) << (7 * at);
            if byte & 0x80 == 0 {
                let id = u32::try_from(id).ok()?;
                let len = at + 1;
                return (Self::new(id).as_bytes() == &stored[..len]).then(|| (id, &stored[len..]));
            }
        }
        None
    }

    /// `key` in this keyspace, as the memtables store it.
    pub(super) fn key<'a>(&'a self, key: &'a [u8]) -> Key<'a> {
        Key {
            prefix: self.as_bytes(),
            key,
        }
    }
}

/// One keyspace's published runs and what is kept beside them.
pub(super) struct KeyspaceState {
    pub(super) dictionaries: Arc<crate::run::DictionaryContext>,
    pub(super) name: Arc<str>,
    pub(super) prefix: KeyPrefix,
    /// Cleared when the keyspace is dropped; read lock-free under a partition lock.
    pub(super) live: Arc<std::sync::atomic::AtomicBool>,
    /// Canonical [`PrefixFilter::tag`] for this keyspace; shared with its
    /// handles so scans read the current rule lock-free.
    pub(super) prefix_filter: Arc<AtomicU64>,
    /// Shared so that a compaction can read its inputs without the lock while
    /// flushes publish beside them.
    pub(super) runs: super::live::LiveRuns,
    /// The same runs indexed for reading, installed with live membership
    /// at publication or recovery. Readers and snapshots share this immutable
    /// directory; the live owner preserves publication order for enumeration.
    pub(super) directory: Arc<RunDirectory>,
    pub(super) run_bytes: usize,
    pub(super) held_bytes: usize,
    /// The same runs as compaction sees them, in levels. Changed in the same
    /// write section as `runs`, and never read by lookups or scans.
    pub(super) levels: Levels,
}

impl KeyspaceState {
    pub(super) fn dictionary_storage(&self) -> usize {
        let active = self.dictionaries.active();
        let mut seen = HashSet::new();
        active
            .iter()
            .chain(physical_runs(&self.runs).filter_map(|r| r.run.dictionary()))
            .filter(|d| seen.insert(d.id))
            .map(|d| d.bytes.len())
            .sum()
    }

    pub(super) fn prefix_filter(&self) -> PrefixFilter {
        PrefixFilter::from_tag(self.prefix_filter.load(Ordering::Acquire))
            .expect("valid keyspace prefix filter tag")
    }

    pub(super) fn new(
        id: u32,
        name: Arc<str>,
        level_ratio: usize,
        prefix_filter: PrefixFilter,
    ) -> Self {
        Self {
            dictionaries: Arc::default(),
            name,
            prefix: KeyPrefix::new(id),
            live: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            prefix_filter: Arc::new(AtomicU64::new(prefix_filter.tag())),
            runs: super::live::LiveRuns::default(),
            directory: Arc::new(RunDirectory::empty()),
            run_bytes: 0,
            held_bytes: 0,
            levels: Levels::new(level_ratio),
        }
    }

    /// Where a flush beginning now splits this keyspace's runs. Ordinary flushes
    /// cut only at `target_run_len` so flush output is independent of compaction
    /// timing; quiet tail flushes still align to pending level-0 slices.
    pub(super) fn flush_cuts(&self, split: bool, target_run_len: usize, quiet: bool) -> FlushCuts {
        if split && quiet {
            self.levels.quiet_flush_cuts(target_run_len)
        } else {
            FlushCuts::default()
        }
    }
}

/// A keyspace's ID, prefix, flush cuts, dictionaries and prefix filter, as a
/// flush uses them.
pub(super) type FlushSpaceOf = (
    u32,
    KeyPrefix,
    FlushCuts,
    crate::run::CapturedDictionary,
    PrefixFilter,
);

/// Every live keyspace's directory, by ID: what a view reads its runs from.
pub(super) type Directories = Arc<[(u32, Arc<RunDirectory>)]>;

/// The directory of keyspace `id` in `directories`, if it is there.
pub(super) fn directory_of(directories: &Directories, id: u32) -> Option<&Arc<RunDirectory>> {
    directories
        .binary_search_by_key(&id, |(id, _)| *id)
        .ok()
        .map(|at| &directories[at].1)
}

impl SharedState {
    /// The live keyspace `id`, or [`UpdateError::KeyspaceDropped`].
    pub(super) fn keyspace(&self, id: u32) -> Result<&KeyspaceState, UpdateError> {
        self.keyspaces.get(&id).ok_or(UpdateError::KeyspaceDropped)
    }

    /// The live keyspace `id`, which the caller knows is live.
    pub(super) fn space_mut(&mut self, id: u32) -> &mut KeyspaceState {
        self.keyspaces.get_mut(&id).expect("a live keyspace")
    }

    /// Creates keyspace `name` with the next ID.
    pub(super) fn create_keyspace(
        &mut self,
        name: &str,
        level_ratio: usize,
        prefix_filter: PrefixFilter,
        dir_version: &AtomicU64,
    ) -> Result<u32, UpdateError> {
        if self.keyspaces.len() >= MAX_KEYSPACES {
            return Err(UpdateError::Keyspaces);
        }
        let id = self.next_keyspace;
        self.next_keyspace = id.checked_add(1).ok_or(UpdateError::Keyspaces)?;
        let name: Arc<str> = Arc::from(name);
        self.names.insert(Arc::clone(&name), id);
        self.keyspaces
            .insert(id, KeyspaceState::new(id, name, level_ratio, prefix_filter));
        self.refresh_directories(dir_version);
        Ok(id)
    }

    /// Publishes changed roots and cached byte deltas, then the catalog and
    /// level-0 mirror once.
    pub(super) fn published(
        &mut self,
        ids: impl IntoIterator<Item = u32>,
        level0: &AtomicUsize,
        dir_version: &AtomicU64,
    ) {
        for id in ids {
            let space = self.space_mut(id);
            let directory = Arc::new(RunDirectory::from_levels(&space.levels));
            #[cfg(feature = "diagnostics")]
            super::diagnostics::observe_publication(id, &space.directory, &directory);
            space.directory = directory;
            self.account_runs(id);
        }
        self.refresh_directories(dir_version);
        self.levels_changed(level0);
    }

    /// A level-only move keeps cached values valid for the unchanged run set.
    pub(super) fn relabeled(&mut self, id: u32, level0: &AtomicUsize, dir_version: &AtomicU64) {
        let space = self.space_mut(id);
        space.directory = Arc::new(RunDirectory::relabeled(&space.levels, &space.directory));
        self.refresh_directories(dir_version);
        self.levels_changed(level0);
    }

    /// Updates the byte counts after changing a keyspace's runs.
    pub(super) fn account_runs(&mut self, id: u32) {
        let space = self.space_mut(id);
        if cfg!(debug_assertions) {
            space.levels.check(&space.runs);
        }
        let (run_bytes, held_bytes) = (space.run_bytes, space.held_bytes);
        let (stored, held) = (space.runs.backings.stored, space.runs.backings.held);
        space.run_bytes = stored;
        space.held_bytes = held;
        self.run_bytes = self.run_bytes - run_bytes + stored;
        self.held_bytes = self.held_bytes - held_bytes + held;
    }

    /// Recomputes the deepest level 0 after levels changed.
    pub(super) fn levels_changed(&mut self, mirror: &AtomicUsize) {
        self.level0_flushes = self
            .keyspaces
            .values()
            .map(|space| space.levels.level0_flushes())
            .max()
            .unwrap_or(0);
        self.max_level0_flushes = self.max_level0_flushes.max(self.level0_flushes);
        super::shared_writes::note(super::Scope::Global, 1);
        mirror.store(self.level0_flushes, Ordering::Release);
    }

    pub(super) fn refresh_directories(&mut self, dir_version: &AtomicU64) {
        self.directories = self
            .keyspaces
            .iter()
            .map(|(&id, space)| (id, Arc::clone(&space.directory)))
            .collect();
        super::shared_writes::note(super::Scope::Global, 1);
        dir_version.fetch_add(1, Ordering::Release);
    }

    /// Retires those of `inputs` that keyspace `id` does not hold.
    pub(super) fn retire_runs(&mut self, id: u32, inputs: &[SharedRun]) {
        for input in physical_runs(inputs) {
            if self
                .keyspaces
                .get(&id)
                .is_some_and(|space| space.runs.backings.contains(input.run.storage_id()))
            {
                continue;
            }
            input.run.retire();
            self.retire(super::Retired::Run {
                source: input.run.retirement(),
                bytes: input.run.stored_len(),
                held_bytes: input.run.held_bytes(),
            });
        }
    }

    /// Removes keyspace `name` and retires its runs; returns whether it
    /// was live. Its memtable records stay until a flush leaves them out.
    pub(super) fn remove_keyspace(
        &mut self,
        name: &str,
        level0: &AtomicUsize,
        dir_version: &AtomicU64,
    ) -> bool {
        let Some(id) = self.names.remove(name) else {
            return false;
        };
        let space = self
            .keyspaces
            .remove(&id)
            .expect("named keyspaces are live");
        space.live.store(false, Ordering::Release);
        self.run_bytes -= space.run_bytes;
        self.held_bytes -= space.held_bytes;
        self.retire_runs(id, &space.runs.iter().cloned().collect::<Vec<_>>());
        self.refresh_directories(dir_version);
        self.levels_changed(level0);
        true
    }

    /// The live keyspaces' prefixes, flush cuts and dictionaries, sorted by
    /// prefix, as a flush beginning now uses them.
    pub(super) fn flush_spaces(&self, target_run_len: usize, quiet: bool) -> Vec<FlushSpaceOf> {
        #[cfg(test)]
        let split = self.split_flushes;
        #[cfg(not(test))]
        let split = true;
        let mut spaces: Vec<_> = self
            .keyspaces
            .iter()
            .map(|(&id, space)| {
                (
                    id,
                    space.prefix,
                    space.flush_cuts(split, target_run_len, quiet),
                    space.dictionaries.capture(),
                    space.prefix_filter(),
                )
            })
            .collect();
        spaces.sort_by(|a, b| a.1.as_bytes().cmp(b.1.as_bytes()));
        spaces
    }

    /// The single live keyspace, for tests of one keyspace.
    #[cfg(test)]
    pub(super) fn only(&self) -> &KeyspaceState {
        assert_eq!(self.keyspaces.len(), 1, "one live keyspace");
        self.keyspaces.values().next().unwrap()
    }

    #[cfg(test)]
    pub(super) fn only_mut(&mut self) -> &mut KeyspaceState {
        assert_eq!(self.keyspaces.len(), 1, "one live keyspace");
        self.keyspaces.values_mut().next().unwrap()
    }

    /// The single live keyspace's ID.
    #[cfg(test)]
    pub(super) fn only_id(&self) -> u32 {
        assert_eq!(self.keyspaces.len(), 1, "one live keyspace");
        *self.keyspaces.keys().next().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_are_leb128_and_prefix_free() {
        assert_eq!(KeyPrefix::new(0).as_bytes(), [0]);
        assert_eq!(KeyPrefix::new(127).as_bytes(), [0x7f]);
        assert_eq!(KeyPrefix::new(128).as_bytes(), [0x80, 0x01]);
        assert_eq!(KeyPrefix::new(16_383).as_bytes(), [0xff, 0x7f]);
        assert_eq!(KeyPrefix::new(16_384).as_bytes(), [0x80, 0x80, 0x01]);
        assert_eq!(
            KeyPrefix::new(u32::MAX).as_bytes(),
            [0xff, 0xff, 0xff, 0xff, 0x0f]
        );
        for (id, key) in [
            (0, &b""[..]),
            (127, b"k"),
            (128, b"key"),
            (u32::MAX, b"\x80"),
        ] {
            let mut stored = KeyPrefix::new(id).as_bytes().to_vec();
            stored.extend_from_slice(key);
            assert_eq!(KeyPrefix::split(&stored), Some((id, key)));
        }
        // Empty, unterminated, over-long, above `u32::MAX` and non-canonical.
        for stored in [
            &b""[..],
            &[0x80],
            &[0xff; 6],
            &[0xff, 0xff, 0xff, 0xff, 0x1f],
            &[0x80, 0x00],
        ] {
            assert_eq!(KeyPrefix::split(stored), None, "{stored:?}");
        }
        let prefixes: Vec<_> = (0..300u32)
            .chain([16_383, 16_384, 1 << 21, 1 << 28, u32::MAX])
            .map(KeyPrefix::new)
            .collect();
        for a in &prefixes {
            for b in &prefixes {
                if a != b {
                    assert!(!b.as_bytes().starts_with(a.as_bytes()), "{a:?} {b:?}");
                }
            }
        }
    }
}
