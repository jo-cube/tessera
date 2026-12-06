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

/// How a keyspace extracts the bytes that route keys across memtable
/// partitions, passed to [`Engine::keyspace_with`].
///
/// The engine hashes only the extracted slice, never the keyspace name or ID,
/// so keys sharing a partition key co-locate in one partition across keyspaces
/// and single-entity [`WriteBatch`] writes lock only that partition. Keys too
/// short for the rule (or where [`Custom`](Self::Custom) returns `None` or a
/// length past the key) route to partition 0, as do unpartitioned keyspaces.
///
/// # Scans
///
/// - Unpartitioned keyspaces ([`Engine::keyspace`]) keep every scan on
///   partition 0.
/// - [`Reader::prefix`] stays on one partition whenever the scan prefix itself
///   contains a complete partition key (for [`Prefix`](Self::Prefix),
///   [`Until`](Self::Until), or a prefix-stable [`Custom`](Self::Custom)
///   function).
/// - Shorter prefixes, [`WholeKey`](Self::WholeKey), and [`Reader::range`]
///   read across all partitions.
///
/// # Examples
///
/// ```
/// use tessera::{Engine, Options, PartitionKey};
///
/// let engine = Engine::in_memory(Options::default())?;
///
/// // Default: unpartitioned, all keys and scans stay on partition 0.
/// let meta = engine.keyspace("meta")?;
/// meta.put(b"version", b"1")?;
///
/// // Delimited key: `user42:orders:17` routes by `user42`.
/// // Prefix scans for `user42:` stay on one partition.
/// let orders = engine.keyspace_with("orders", PartitionKey::Until(b':'))?;
/// orders.put(b"user42:orders:17", b"open")?;
///
/// // Fixed 8-byte group ID: prefix scans of at least 8 bytes stay on one partition.
/// let events = engine.keyspace_with("events", PartitionKey::Prefix(8))?;
/// let mut key = [0u8; 12];
/// key[..8].copy_from_slice(&42u64.to_be_bytes());
/// key[8..].copy_from_slice(&1u32.to_be_bytes());
/// events.put(&key, b"payload")?;
/// # Ok::<(), tessera::Error>(())
/// ```
#[derive(Clone, Copy, Debug)]
pub enum PartitionKey {
    /// The first `n` bytes of the key.
    Prefix(usize),
    /// The bytes before the first occurrence of this delimiter byte.
    Until(u8),
    /// The whole key. Point writes and lookups spread across partitions;
    /// prefix and range scans merge all partitions.
    WholeKey,
    /// A pure function of the key returning the partition key's prefix length
    /// (the engine hashes the key's first `n` bytes), or `None` if the key is
    /// too short. Return the same length for any prefix containing a complete
    /// partition key so [`Reader::prefix`] stays on one partition.
    ///
    /// Rules compare equal by function identity ([`std::ptr::fn_addr_eq`]).
    /// Pass the same non-generic function each time a keyspace is opened in a
    /// session; a different function is refused with
    /// [`ErrorKind::InvalidInput`].
    Custom(fn(&[u8]) -> Option<usize>),
}

impl PartialEq for PartitionKey {
    fn eq(&self, other: &Self) -> bool {
        match (*self, *other) {
            (Self::Prefix(a), Self::Prefix(b)) => a == b,
            (Self::Until(a), Self::Until(b)) => a == b,
            (Self::WholeKey, Self::WholeKey) => true,
            (Self::Custom(a), Self::Custom(b)) => std::ptr::fn_addr_eq(a, b),
            _ => false,
        }
    }
}
impl Eq for PartitionKey {}

impl PartitionKey {
    fn slice<'a>(&self, bytes: &'a [u8], prefix_scan: bool) -> Option<&'a [u8]> {
        match *self {
            Self::Prefix(n) => bytes.get(..n),
            Self::Until(delim) => bytes.iter().position(|&b| b == delim).map(|i| &bytes[..i]),
            Self::WholeKey => (!prefix_scan).then_some(bytes),
            Self::Custom(f) => f(bytes).and_then(|n| bytes.get(..n)),
        }
    }

    pub(super) fn partition_of(&self, key: &[u8], count: usize) -> usize {
        if count <= 1 {
            return 0;
        }
        self.slice(key, false)
            .map_or(0, |s| (crate::run::key_hash(s) as usize) % count)
    }

    pub(super) fn prefix_partition(&self, prefix: &[u8], count: usize) -> Option<usize> {
        if count <= 1 {
            return Some(0);
        }
        self.slice(prefix, true)
            .map(|s| (crate::run::key_hash(s) as usize) % count)
    }
}

/// A keyspace's partition rule for the current open session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SessionRule {
    Unset,
    Plain,
    Key(PartitionKey),
}

impl SessionRule {
    pub(super) fn partition_key(self) -> Option<PartitionKey> {
        match self {
            Self::Key(key) => Some(key),
            Self::Unset | Self::Plain => None,
        }
    }

    /// Resolves `requested` against this fixed rule, or `None` if still `Unset`.
    pub(super) fn match_existing(self, requested: Option<PartitionKey>) -> Option<Result<(), ()>> {
        match (self, requested) {
            (Self::Unset, _) => None,
            (Self::Plain | Self::Key(_), None) => Some(Ok(())),
            (Self::Key(existing), Some(rule)) if existing == rule => Some(Ok(())),
            (_, Some(_)) => Some(Err(())),
        }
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
    /// Partition rule fixed for this session (not persisted).
    pub(super) rule: SessionRule,
    /// Cleared when the keyspace is dropped; read lock-free under a partition lock.
    pub(super) live: Arc<std::sync::atomic::AtomicBool>,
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

    pub(super) fn new(id: u32, name: Arc<str>, level_ratio: usize, rule: SessionRule) -> Self {
        Self {
            dictionaries: Arc::default(),
            name,
            prefix: KeyPrefix::new(id),
            rule,
            live: Arc::new(std::sync::atomic::AtomicBool::new(true)),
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

/// A keyspace's ID, prefix, flush cuts and dictionaries, as a flush uses them.
pub(super) type FlushSpaceOf = (u32, KeyPrefix, FlushCuts, crate::run::CapturedDictionary);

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
        rule: SessionRule,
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
            .insert(id, KeyspaceState::new(id, name, level_ratio, rule));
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
            self.retire(
                input.run.retirement(),
                input.run.stored_len(),
                Some(input.run.held_bytes()),
            );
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
