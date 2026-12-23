//! Run-local Bloom filters over user keys, and over the key prefixes
//! [`PrefixFilter`] finds in them.
//!
//! Filters accompany checkpoint run bytes with their own checksum. Hashing
//! is fixed: FNV-1a followed by the MurmurHash3 finalizer. The checkpoint
//! format fixes the blocked layout and probe sequence below. Every version
//! and tombstone contributes its key and its extracted prefix; a negative is
//! exact.

use crate::PrefixFilter;
use std::fmt;

/// Ten bits per distinct key in 512-bit blocks. With Poisson block occupancy,
/// six probes give about 0.96% false positives, almost identical to seven.
const BITS_PER_KEY: usize = 10;
const PROBES: usize = 6;
const BLOCK_BITS: usize = 512;

/// Distinct keys beyond which a run gets no filter, so that the hashes held
/// while building (8 bytes each) and the filter stay bounded. A flush or
/// compaction run of the default length holds far fewer.
pub(crate) const MAX_FILTER_KEYS: usize = 1 << 24;

pub(crate) const MAX_FILTER_BYTES: usize =
    (MAX_FILTER_KEYS * BITS_PER_KEY).div_ceil(BLOCK_BITS) * 64;

/// Maximum encoded size of a persisted prefix filter: a [`KeyFilter`] plus the
/// 8-byte kept-levels header carried by [`PrefixFilter::SegmentsUpTo`].
pub(crate) const MAX_PREFIX_FILTER_BYTES: usize = MAX_FILTER_BYTES + size_of::<u64>();

/// Deepest segment level tracked in a run's kept-levels mask (`1..=64`).
pub(crate) const MAX_SEGMENT_LEVELS: usize = 64;

/// Bitmask of every valid level bit `0..min(count, 64)` for `SegmentsUpTo`.
pub(crate) fn allowed_levels_mask(count: usize) -> u64 {
    let capped = count.min(MAX_SEGMENT_LEVELS);
    if capped == 0 {
        0
    } else {
        u64::MAX >> (MAX_SEGMENT_LEVELS - capped)
    }
}

/// Hashes first reserved, after which the buffer doubles up to its limit.
const FIRST_RESERVE: usize = 1024;
/// Smaller initial reserve per level in multi-level prefix builders.
const MULTI_FIRST_RESERVE: usize = 64;
/// Number of segment-level probe hashes stored inline without heap allocation.
const INLINE_PROBE_LEVELS: usize = 8;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x100_0000_01b3;

#[inline]
fn fnv_byte(h: u64, byte: u8) -> u64 {
    (h ^ u64::from(byte)).wrapping_mul(FNV_PRIME)
}

#[inline]
fn finalize(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

pub(crate) fn hash(key: &[u8]) -> u64 {
    let mut h = FNV_OFFSET;
    for &byte in key {
        h = fnv_byte(h, byte);
    }
    finalize(h)
}

#[cfg(feature = "diagnostics")]
static PREFIX_HASHES_BUILT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(feature = "diagnostics")]
static PREFIX_RECORDS_BUILT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Returns and resets `(prefix_hashes, records_visited)` computed while
/// building runs (excluding checkpoint validation).
#[cfg(feature = "diagnostics")]
pub(crate) fn take_prefix_hashes_built() -> (u64, u64) {
    let hashes = PREFIX_HASHES_BUILT.swap(0, std::sync::atomic::Ordering::AcqRel);
    let records = PREFIX_RECORDS_BUILT.swap(0, std::sync::atomic::Ordering::AcqRel);
    (hashes, records)
}

/// Block selection and local probes use separate halves of the mixed hash.
fn block(hash: u64, count: usize) -> usize {
    ((u64::from(hash as u32) * count as u64) >> 32) as usize
}

fn probes(hash: u64) -> impl Iterator<Item = usize> {
    let mut local = (hash >> 32) as u32;
    (0..PROBES).map(move |_| {
        let bit = (local >> 23) as usize;
        local = local.wrapping_mul(0x9e37_79b9);
        bit
    })
}

/// Safe allocation alignment ensures that a block never straddles cache lines.
#[repr(align(64))]
#[derive(Clone, Debug, PartialEq, Eq)]
struct FilterBlock([u64; 8]);

/// A run's Bloom filter.
#[derive(Clone)]
pub(crate) struct KeyFilter {
    blocks: Box<[FilterBlock]>,
    /// The bytes the builder held for hashes while building it.
    build_bytes: usize,
}

impl KeyFilter {
    /// Whether a key with this hash may be in the run. Never false for a key
    /// that is.
    pub(crate) fn may_contain(&self, hash: u64) -> bool {
        let words = &self.blocks[block(hash, self.blocks.len())].0;
        probes(hash).all(|bit| words[bit / 64] & (1 << (bit % 64)) != 0)
    }

    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&*self.blocks)
    }

    pub(crate) fn encoded(&self) -> impl Iterator<Item = [u8; 8]> + '_ {
        self.blocks
            .iter()
            .flat_map(|block| block.0.iter().map(|word| word.to_le_bytes()))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() || !bytes.len().is_multiple_of(64) || bytes.len() > MAX_FILTER_BYTES {
            return None;
        }
        Some(Self {
            blocks: bytes
                .as_chunks::<64>()
                .0
                .iter()
                .map(|block| {
                    FilterBlock(std::array::from_fn(|i| {
                        u64::from_le_bytes(block[i * 8..i * 8 + 8].try_into().unwrap())
                    }))
                })
                .collect(),
            build_bytes: 0,
        })
    }

    pub(crate) fn build_bytes(&self) -> usize {
        self.build_bytes
    }

    fn from_hashes(
        hashes: impl Iterator<Item = u64>,
        count: usize,
        build_bytes: usize,
    ) -> Option<Self> {
        if count == 0 {
            return None;
        }
        // The limit keeps this far from overflow; checked regardless.
        let bits = count.checked_mul(BITS_PER_KEY)?;
        let mut blocks = vec![FilterBlock([0; 8]); bits.div_ceil(BLOCK_BITS)].into_boxed_slice();
        for hash in hashes {
            let words = &mut blocks[block(hash, blocks.len())].0;
            for bit in probes(hash) {
                words[bit / 64] |= 1 << (bit % 64);
            }
        }
        Some(Self {
            blocks,
            build_bytes,
        })
    }
}

impl fmt::Debug for KeyFilter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyFilter")
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

/// Grow only when full, within the remaining budget. Only a capacity
/// change can increase a multi-level builder's high-water mark.
fn push_hash(hashes: &mut Vec<u64>, hash: u64, first: usize, remaining: usize) -> bool {
    let len = hashes.len();
    let full = len == hashes.capacity();
    if full {
        let grown = (len * 2).max(first).min(len + remaining);
        hashes.reserve_exact(grown - len);
    }
    hashes.push(hash);
    full
}

/// The hashes of a run's distinct user keys, collected while it is built.
///
/// The buffer grows by explicit doubling and never past `limit` hashes, so
/// after the initial reserve its capacity stays below twice the keys seen. A run
/// with more distinct keys than `limit` gets no filter.
#[derive(Debug)]
pub(crate) struct KeyHashes {
    hashes: Vec<u64>,
    limit: usize,
}

impl KeyHashes {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_FILTER_KEYS)
    }

    pub(crate) fn with_limit(limit: usize) -> Self {
        Self {
            hashes: Vec::new(),
            limit: limit.min(MAX_FILTER_KEYS),
        }
    }

    /// Lowers the limit; a run already past it gets no filter.
    pub(crate) fn limit_to(&mut self, limit: usize) {
        self.limit = self.limit.min(limit);
        if self.hashes.len() > self.limit {
            self.give_up();
        }
    }

    /// Whether no filter can be built, so keys need not be noted.
    pub(crate) fn disabled(&self) -> bool {
        self.limit == 0
    }

    /// The bytes held for hashes now.
    pub(crate) fn held_bytes(&self) -> usize {
        self.hashes.capacity() * size_of::<u64>()
    }

    fn give_up(&mut self) {
        self.limit = 0;
        self.hashes = Vec::new();
    }

    /// Notes a record's key. Keys arrive in order, so versions of one key are
    /// adjacent and hash alike. Two adjacent distinct keys with one hash are
    /// also kept once, which sets the same bits.
    pub(crate) fn add(&mut self, key: &[u8]) {
        if !self.disabled() {
            self.add_hash(hash(key));
        }
    }

    /// Notes a key by its hash, as [`add`](Self::add) does.
    fn add_hash(&mut self, hash: u64) {
        if self.hashes.last() == Some(&hash) {
            return;
        }
        let len = self.hashes.len();
        if len == self.limit {
            self.give_up();
            return;
        }
        push_hash(&mut self.hashes, hash, FIRST_RESERVE, self.limit - len);
    }

    /// The filter, or `None` for no keys or too many.
    pub(crate) fn finish(self) -> Option<KeyFilter> {
        let build_bytes = self.held_bytes();
        let count = self.hashes.len();
        KeyFilter::from_hashes(self.hashes.into_iter(), count, build_bytes)
    }
}

/// A bottom run keeps a prefix filter only if it holds at least this many
/// records per distinct prefix at a level, before rounding to whole blocks.
const BOTTOM_RECORDS_PER_PREFIX: usize = 16;

fn keep_level(bottom: bool, records: usize, distinct: usize) -> bool {
    !bottom || distinct <= records / BOTTOM_RECORDS_PER_PREFIX
}

/// One prefix hash emitted by [`PrefixChanges`], tagged with its 0-based level
/// (`0` for single-level rules, `0..64` for [`PrefixFilter::SegmentsUpTo`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PrefixEntry {
    level: u8,
    hash: u64,
}

impl PrefixEntry {
    pub(crate) fn level(self) -> usize {
        usize::from(self.level)
    }

    pub(crate) fn hash(self) -> u64 {
        self.hash
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ProbeHashes {
    /// Single-level rule (`Prefix`, `Segments`), or `SegmentsUpTo` with 1 complete level.
    One(u64),
    /// `SegmentsUpTo` with 2..=8 complete levels (no heap allocation).
    Inline {
        len: u8,
        hashes: [u64; INLINE_PROBE_LEVELS],
    },
    /// `SegmentsUpTo` with 9..=64 complete levels.
    Many(Box<[u64]>),
}

/// A tagged prefix probe tested against a run's [`RunPrefixFilter`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PrefixProbe {
    pub(crate) tag: u64,
    hashes: ProbeHashes,
}

impl PrefixProbe {
    pub(crate) fn single(tag: u64, hash: u64) -> Self {
        Self {
            tag,
            hashes: ProbeHashes::One(hash),
        }
    }

    /// Computes hashes for every complete segment level `1..=min(count, 64)`
    /// present in `bytes` in a single incremental pass, or `None` if `bytes`
    /// has no occurrence of `delim` (or `tag == 0`).
    pub(crate) fn segments_up_to(tag: u64, bytes: &[u8], delim: u8, count: usize) -> Option<Self> {
        let max_levels = count.min(MAX_SEGMENT_LEVELS);
        if tag == 0 || max_levels == 0 {
            return None;
        }
        let mut inline = [0u64; INLINE_PROBE_LEVELS];
        let mut many = Vec::new();
        let mut len = 0usize;
        let mut h = FNV_OFFSET;
        for &byte in bytes {
            if byte == delim {
                let digest = finalize(h);
                if len < INLINE_PROBE_LEVELS {
                    inline[len] = digest;
                } else {
                    if len == INLINE_PROBE_LEVELS {
                        many.reserve(max_levels.min(bytes.len()));
                        many.extend_from_slice(&inline);
                    }
                    many.push(digest);
                }
                len += 1;
                if len == max_levels {
                    break;
                }
            }
            h = fnv_byte(h, byte);
        }
        let hashes = match len {
            0 => return None,
            1 => ProbeHashes::One(inline[0]),
            2..=INLINE_PROBE_LEVELS => ProbeHashes::Inline {
                len: len as u8,
                hashes: inline,
            },
            _ => ProbeHashes::Many(many.into_boxed_slice()),
        };
        Some(Self { tag, hashes })
    }

    fn len(&self) -> usize {
        match &self.hashes {
            ProbeHashes::One(_) => 1,
            ProbeHashes::Inline { len, .. } => usize::from(*len),
            ProbeHashes::Many(hashes) => hashes.len(),
        }
    }

    fn hash_at(&self, index: usize) -> u64 {
        match &self.hashes {
            ProbeHashes::One(h) => {
                debug_assert_eq!(index, 0);
                *h
            }
            ProbeHashes::Inline { hashes, .. } => hashes[index],
            ProbeHashes::Many(hashes) => hashes[index],
        }
    }

    /// Selects the hash to probe against a run carrying `levels` (`0` for a
    /// single-level filter, or a non-zero kept-level bitmask for `SegmentsUpTo`).
    fn hash_for(&self, levels: u64) -> Option<u64> {
        if levels == 0 {
            return Some(self.hash_at(0));
        }
        let avail = self.len();
        debug_assert!((1..=MAX_SEGMENT_LEVELS).contains(&avail));
        let avail_mask = u64::MAX >> (MAX_SEGMENT_LEVELS - avail);
        let usable = levels & avail_mask;
        if usable == 0 {
            return None;
        }
        let deepest = (63 - usable.leading_zeros()) as usize;
        Some(self.hash_at(deepest))
    }
}

/// A run's Bloom filter over the prefixes of its records found by the
/// [`PrefixFilter`] rule that `tag` names. A scan whose bounds share one
/// prefix under that rule skips a run whose filter rules that prefix out.
#[derive(Clone, Debug)]
pub(crate) struct RunPrefixFilter {
    filter: KeyFilter,
    /// [`PrefixFilter::tag`] of the rule that built the filter.
    tag: u64,
    /// For [`PrefixFilter::SegmentsUpTo`], bit `j - 1` (`0..64`) is set iff
    /// segment level `j` is indexed in `filter`. Zero for single-level rules.
    levels: u64,
}

impl RunPrefixFilter {
    pub(crate) fn new(filter: KeyFilter, tag: u64) -> Self {
        Self {
            filter,
            tag,
            levels: 0,
        }
    }

    pub(crate) fn with_levels(filter: KeyFilter, tag: u64, levels: u64) -> Self {
        debug_assert_ne!(levels, 0);
        Self {
            filter,
            tag,
            levels,
        }
    }

    /// Whether this filter was built under `probe.tag` and rules out the
    /// probe's deepest kept level. Never consults a filter under a rule other
    /// than the one that built it.
    pub(crate) fn excludes(&self, probe: &PrefixProbe) -> bool {
        if self.tag != probe.tag {
            return false;
        }
        let Some(hash) = probe.hash_for(self.levels) else {
            return false;
        };
        !self.filter.may_contain(hash)
    }

    pub(crate) fn filter(&self) -> &KeyFilter {
        &self.filter
    }

    pub(crate) fn tag(&self) -> u64 {
        self.tag
    }

    pub(crate) fn levels(&self) -> u64 {
        self.levels
    }

    /// Words persisted in a checkpoint run file: for `SegmentsUpTo`, the
    /// little-endian kept-levels mask followed by the filter's words; for
    /// single-level rules, the filter's words alone.
    pub(crate) fn encoded(&self) -> impl Iterator<Item = [u8; 8]> + '_ {
        let header = (self.levels != 0).then(|| self.levels.to_le_bytes());
        header.into_iter().chain(self.filter.encoded())
    }

    /// Exact byte length emitted by [`encoded`](Self::encoded).
    pub(crate) fn encoded_bytes(&self) -> usize {
        self.filter.bytes()
            + if self.levels != 0 {
                size_of::<u64>()
            } else {
                0
            }
    }
}

/// Per-level prefix hashes collected while building a run under
/// [`PrefixFilter::SegmentsUpTo`].
#[derive(Debug)]
struct MultiPrefixHashes {
    max_levels: usize,
    levels: Vec<Vec<u64>>,
    /// Bit `j` set once level `j` was dropped for exceeding `limit`.
    over: u64,
    total: usize,
    limit: usize,
    peak_bytes: usize,
}

impl MultiPrefixHashes {
    fn new(count: usize) -> Self {
        Self {
            max_levels: count.min(MAX_SEGMENT_LEVELS),
            levels: Vec::new(),
            over: 0,
            total: 0,
            limit: MAX_FILTER_KEYS,
            peak_bytes: 0,
        }
    }

    fn all_over(&self) -> bool {
        let allowed = allowed_levels_mask(self.max_levels);
        self.limit == 0 || (self.over & allowed) == allowed
    }

    fn held_bytes(&self) -> usize {
        self.levels
            .iter()
            .map(|hashes| hashes.capacity() * size_of::<u64>())
            .sum()
    }

    fn drop_largest(&mut self) {
        // Dropped levels are empty. Break ties in favour of keeping
        // the shallower level.
        let (idx, hashes) = self
            .levels
            .iter_mut()
            .enumerate()
            .max_by_key(|(_, h)| h.len())
            .expect("full hash budget");
        self.over |= 1u64 << idx;
        self.total -= hashes.len();
        *hashes = Vec::new();
    }

    fn add_entry(&mut self, entry: PrefixEntry) {
        let idx = entry.level();
        if idx >= self.max_levels || self.limit == 0 || (self.over & (1u64 << idx)) != 0 {
            return;
        }
        if idx < self.levels.len() && self.levels[idx].last() == Some(&entry.hash) {
            return;
        }
        if self.total == self.limit {
            self.drop_largest();
            if (self.over & (1u64 << idx)) != 0 {
                return;
            }
        }
        if self.levels.len() <= idx {
            self.levels.resize_with(idx + 1, Vec::new);
        }
        if push_hash(
            &mut self.levels[idx],
            entry.hash,
            MULTI_FIRST_RESERVE,
            self.limit - self.total,
        ) {
            self.peak_bytes = self.peak_bytes.max(self.held_bytes());
        }
        self.total += 1;
    }

    fn finish(self, records: usize, bottom: bool, tag: u64) -> Option<RunPrefixFilter> {
        let mut kept = 0u64;
        let mut total_kept = 0usize;
        for idx in 0..self.max_levels {
            if (self.over & (1u64 << idx)) != 0 {
                continue;
            }
            let distinct = self.levels.get(idx).map_or(0, Vec::len);
            if keep_level(bottom, records, distinct) {
                kept |= 1u64 << idx;
                total_kept += distinct;
            }
        }
        if total_kept == 0 {
            return None;
        }
        let build_bytes = self.peak_bytes;
        let all = self
            .levels
            .into_iter()
            .enumerate()
            .filter(|(idx, _)| (kept & (1u64 << idx)) != 0)
            .flat_map(|(_, hashes)| hashes);
        let filter = KeyFilter::from_hashes(all, total_kept, build_bytes)?;
        Some(RunPrefixFilter::with_levels(filter, tag, kept))
    }
}

#[derive(Debug)]
enum PrefixHashesKind {
    Single(KeyHashes),
    Multi(MultiPrefixHashes),
}

/// The hashes of a run's distinct prefixes under `rule`, collected while it
/// is built. Keys the rule does not fit add nothing: no scan the filter
/// serves can match them.
#[derive(Debug)]
pub(crate) struct PrefixHashes {
    changes: PrefixChanges,
    kind: PrefixHashesKind,
    bottom: bool,
}

impl PrefixHashes {
    /// Hashes for `rule`, or `None` for [`PrefixFilter::None`] (or an invalid rule).
    pub(crate) fn new(rule: PrefixFilter, bottom: bool) -> Option<Self> {
        let changes = PrefixChanges::new(rule)?;
        let kind = match rule {
            PrefixFilter::SegmentsUpTo { count, .. } => {
                PrefixHashesKind::Multi(MultiPrefixHashes::new(count))
            }
            _ => PrefixHashesKind::Single(KeyHashes::new()),
        };
        Some(Self {
            changes,
            kind,
            bottom,
        })
    }

    pub(crate) fn add(&mut self, key: &[u8]) {
        match &mut self.kind {
            PrefixHashesKind::Single(hashes) => {
                if !hashes.disabled() {
                    self.changes
                        .for_each_new(key, |entry| hashes.add_hash(entry.hash));
                }
            }
            PrefixHashesKind::Multi(multi) => {
                if !multi.all_over() {
                    self.changes
                        .for_each_new(key, |entry| multi.add_entry(entry));
                }
            }
        }
    }

    /// Returns no filter if no prefixes survive the hash limit or the
    /// bottom run's density requirement.
    pub(crate) fn finish(self, records: usize) -> Option<RunPrefixFilter> {
        let tag = self.changes.rule.tag();
        match self.kind {
            PrefixHashesKind::Single(hashes) => {
                let distinct = hashes.hashes.len();
                if !keep_level(self.bottom, records, distinct) {
                    return None;
                }
                let filter = hashes.finish()?;
                Some(RunPrefixFilter::new(filter, tag))
            }
            PrefixHashesKind::Multi(multi) => multi.finish(records, self.bottom, tag),
        }
    }
}

#[derive(Debug)]
enum ChangesState {
    Single {
        last: Vec<u8>,
        seen: bool,
    },
    Multi {
        delim: u8,
        max_levels: usize,
        /// Bytes of the previous key through its deepest matched `delim`.
        last: Vec<u8>,
        /// Delimiter offsets in `last` and FNV state just after each delimiter.
        levels: Vec<(usize, u64)>,
    },
}

/// The prefixes `rule` finds in keys seen in order, hashed only where one
/// differs from the previous key's: in sorted keys a prefix usually spans
/// many records.
#[derive(Debug)]
pub(crate) struct PrefixChanges {
    rule: PrefixFilter,
    state: ChangesState,
    #[cfg(feature = "diagnostics")]
    count_built: bool,
    #[cfg(feature = "diagnostics")]
    hashes_built: u64,
    #[cfg(feature = "diagnostics")]
    records_built: u64,
}

impl PrefixChanges {
    /// Changes under `rule`, or `None` for a rule that builds no filter.
    pub(crate) fn new(rule: PrefixFilter) -> Option<Self> {
        Self::with_counting(rule, true)
    }

    /// Like [`new`](Self::new), for checkpoint validation (excluded from
    /// build-path hash counters).
    pub(crate) fn for_validation(rule: PrefixFilter) -> Option<Self> {
        Self::with_counting(rule, false)
    }

    fn with_counting(rule: PrefixFilter, _count_built: bool) -> Option<Self> {
        if rule.tag() == 0 {
            return None;
        }
        let state = match rule {
            PrefixFilter::SegmentsUpTo { delim, count } => ChangesState::Multi {
                delim,
                max_levels: count.min(MAX_SEGMENT_LEVELS),
                last: Vec::new(),
                levels: Vec::new(),
            },
            _ => ChangesState::Single {
                last: Vec::new(),
                seen: false,
            },
        };
        Some(Self {
            rule,
            state,
            #[cfg(feature = "diagnostics")]
            count_built: _count_built,
            #[cfg(feature = "diagnostics")]
            hashes_built: 0,
            #[cfg(feature = "diagnostics")]
            records_built: 0,
        })
    }

    /// Forgets the previous prefixes so the next key is always hashed.
    pub(crate) fn reset(&mut self) {
        match &mut self.state {
            ChangesState::Single { seen, .. } => *seen = false,
            ChangesState::Multi { last, levels, .. } => {
                last.clear();
                levels.clear();
            }
        }
    }

    /// Calls `emit` for every prefix of `key` under this rule that differs
    /// from the previous key's.
    pub(crate) fn for_each_new(&mut self, key: &[u8], mut emit: impl FnMut(PrefixEntry)) {
        #[cfg(feature = "diagnostics")]
        if self.count_built {
            self.records_built += 1;
        }
        match &mut self.state {
            ChangesState::Single { last, seen } => {
                let Some(slice) = self.rule.slice(key) else {
                    return;
                };
                if *seen && last.as_slice() == slice {
                    return;
                }
                *seen = true;
                last.clear();
                last.extend_from_slice(slice);
                #[cfg(feature = "diagnostics")]
                if self.count_built {
                    self.hashes_built += 1;
                }
                emit(PrefixEntry {
                    level: 0,
                    hash: hash(slice),
                });
            }
            ChangesState::Multi {
                delim,
                max_levels,
                last,
                levels,
            } => {
                if levels.len() == *max_levels && key.starts_with(last) {
                    return;
                }
                let matched = if levels.is_empty() {
                    0
                } else {
                    let shared = crate::block::common_prefix_len(last, key);
                    levels.partition_point(|&(end, _)| end < shared)
                };
                levels.truncate(matched);
                let (start, mut h) = levels
                    .last()
                    .map_or((0, FNV_OFFSET), |&(end, h)| (end + 1, h));
                let delim = *delim;
                let max_levels = *max_levels;
                for (offset, &byte) in key[start..].iter().enumerate() {
                    if byte == delim {
                        let level = levels.len() as u8;
                        let digest = finalize(h);
                        #[cfg(feature = "diagnostics")]
                        if self.count_built {
                            self.hashes_built += 1;
                        }
                        emit(PrefixEntry {
                            level,
                            hash: digest,
                        });
                        h = fnv_byte(h, byte);
                        levels.push((start + offset, h));
                        if levels.len() == max_levels {
                            break;
                        }
                    } else {
                        h = fnv_byte(h, byte);
                    }
                }
                if let Some(&(end, _)) = levels.last() {
                    if levels.len() == matched {
                        last.truncate(end + 1);
                    } else {
                        last.truncate(start);
                        last.extend_from_slice(&key[start..=end]);
                    }
                } else {
                    last.clear();
                }
            }
        }
    }
}

#[cfg(feature = "diagnostics")]
impl Drop for PrefixChanges {
    fn drop(&mut self) {
        if self.count_built {
            if self.hashes_built != 0 {
                PREFIX_HASHES_BUILT
                    .fetch_add(self.hashes_built, std::sync::atomic::Ordering::Relaxed);
            }
            if self.records_built != 0 {
                PREFIX_RECORDS_BUILT
                    .fetch_add(self.records_built, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests;
