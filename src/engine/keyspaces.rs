//! Keyspace options and the prefix that separates records in shared memtables.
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

/// Which prefix of a key a keyspace indexes in its runs' prefix Bloom filters:
/// the per-keyspace rule set through [`KeyspaceOptions`].
///
/// Builders can omit filters that exceed their budget. On the oldest runs
/// each depth also needs at least 16 records per distinct prefix on average.
/// A [`Reader::prefix`] whose prefix contains a complete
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
    /// A negative probe can rule out a file before decoding a block. On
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
    /// filter. Zero means [`None`](Self::None). Lengths and counts saturate
    /// at `u32::MAX`, beyond the length of any key.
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

    /// Cleared when the keyspace is dropped; read lock-free under a writer stripe.
    pub(super) live: Arc<std::sync::atomic::AtomicBool>,
    /// Canonical [`PrefixFilter::tag`] for this keyspace; shared with its
    /// handles so scans read the current rule lock-free.
    pub(super) prefix_filter: Arc<AtomicU64>,
}

impl KeyspaceState {
    pub(super) fn dictionary_storage(&self) -> usize {
        self.dictionaries
            .current()
            .iter()
            .map(|d| d.stored_len())
            .sum()
    }

    pub(super) fn prefix_filter(&self) -> PrefixFilter {
        PrefixFilter::from_tag(self.prefix_filter.load(Ordering::Acquire))
            .expect("valid keyspace prefix filter tag")
    }

    pub(super) fn new(name: Arc<str>, prefix_filter: PrefixFilter) -> Self {
        Self {
            dictionaries: Arc::default(),
            name,

            live: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            prefix_filter: Arc::new(AtomicU64::new(prefix_filter.tag())),
        }
    }
}
impl SharedState {
    /// The live keyspace `id`, or [`UpdateError::KeyspaceDropped`].
    pub(super) fn keyspace(&self, id: u32) -> Result<&KeyspaceState, UpdateError> {
        self.keyspaces.get(&id).ok_or(UpdateError::KeyspaceDropped)
    }

    /// Charge the two map entries, live ID and shared allocations for each
    /// live keyspace. The maps do not expose their unused node capacity.
    pub(super) fn refresh_directory(&mut self) {
        self.live_ids = self.keyspaces.keys().copied().collect();
        let entry = size_of::<(u32, KeyspaceState)>()
            + size_of::<(Arc<str>, u32)>()
            + size_of::<u32>()
            + size_of::<crate::run::DictionaryContext>()
            + size_of::<AtomicBool>()
            + size_of::<AtomicU64>()
            + 4 * 2 * size_of::<usize>(); // Arc counts for name, context and two flags.
        let names = self.names.keys().map(|name| name.len()).sum::<usize>();
        self.directory.resize(self.keyspaces.len() * entry + names);
    }

    /// Creates keyspace `name` with the next ID.
    pub(super) fn create_keyspace(
        &mut self,
        name: &str,
        prefix_filter: PrefixFilter,
        dir_version: &AtomicU64,
    ) -> Result<u32> {
        if self.keyspaces.len() >= MAX_KEYSPACES {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "cannot create {name:?} with {MAX_KEYSPACES} live keyspaces. Reuse a keyspace or drop an unused one"
                ),
            ));
        }
        let id = self.next_keyspace;
        self.next_keyspace = id.checked_add(1).ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "cannot create {name:?} because all keyspace IDs have been used. \
                     Move the data to a new store"
                ),
            )
        })?;
        let name: Arc<str> = Arc::from(name);
        self.names.insert(Arc::clone(&name), id);
        self.keyspaces
            .insert(id, KeyspaceState::new(name, prefix_filter));
        self.refresh_directory();
        dir_version.fetch_add(1, Ordering::Release);
        Ok(id)
    }

    pub(super) fn remove_keyspace(&mut self, name: &str, dir_version: &AtomicU64) -> bool {
        let Some(id) = self.names.remove(name) else {
            return false;
        };
        let space = self
            .keyspaces
            .remove(&id)
            .expect("named keyspaces are live");
        space.live.store(false, Ordering::Release);
        self.refresh_directory();
        dir_version.fetch_add(1, Ordering::Release);
        true
    }
}

impl Core {
    /// Drops keyspace `name` and retires its runs, and returns whether it
    /// was live. Snapshots keep what they hold. Its memtable records stay
    /// charged until the next flush leaves them out.
    ///
    /// Holding every writer stripe and the state lock keeps any in-flight
    /// write from reading or publishing after this; a batch built outside the
    /// lock checks its keyspaces when it publishes. It does not wait for a
    /// flush or compaction in progress: each checks the keyspace under the
    /// state lock when it publishes, and publishes no runs for it if gone.
    pub(super) fn drop_keyspace(&self, name: &str) -> bool {
        if !self.read_shared().names.contains_key(name) {
            return false;
        }
        let _parts = self.lock_writers();
        let mut shared = self.write_shared();
        let Some(&id) = shared.names.get(name) else {
            return false;
        };
        if !shared.remove_keyspace(name, &self.gates.dir_version) {
            return false;
        }
        let retired = self.waves.remove(self, id);
        drop(shared);
        drop(_parts);
        drop(retired);
        if let Some(records) = &self.records {
            records.forget_prefix(KeyPrefix::new(id).as_bytes());
        }
        self.evict_reader_caches();
        self.ingest_gate.notify();
        true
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
