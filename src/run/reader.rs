//! Immutable run ownership, validation and sparse-index reads. Recovery
//! establishes format invariants once; checked reads decode only touched
//! frames and lend values through caller-owned reusable workspaces.

use std::fmt;
use std::ops::{Bound, Range};
use std::sync::{Arc, Weak};

use crate::block::{
    BlockLayout, BlockPosition, BlockView, Head, LocatedValue, MAX_KEY_LEN, PlaneBuffer,
    RESTART_INTERVAL, Record, RecordWalk, Value, Version, common_prefix_len,
};

use super::cache::{BlockCache, CachedBlock, Probe, Residency};
use super::codec::{Codec, Decompressor, plausible_decoded_len};
use super::dictionary::SharedDictionary;
#[cfg(test)]
use super::filter::KeyHashes;
use super::filter::{
    self as key_filter, KeyFilter, PrefixChanges, PrefixProbe, RunPrefixFilter, allowed_levels_mask,
};
use super::frame::{self, Frame};
use super::index::{IndexKey, head};
use super::settled::SettledCounts;
use super::storage::{Packing, Region, RunData, Segmented};
use super::{
    CorruptRun, FOOTER_LEN, FORMAT_VERSION, MAGIC, RunCorruption, TABLE_ENTRY_LEN, read_u32,
    read_u64,
};
use crate::chunk::ChunkPool;

/// Called with each key of a block the copy path walks.
pub(super) type KeyVisitor<'a> = &'a mut dyn FnMut(&[u8]);

#[cfg(test)]
#[path = "tests/memo.rs"]
mod memo_tests;

#[cfg(test)]
#[path = "tests/split.rs"]
mod split_tests;

/// One block decoded by a reader lookup, multi-get or scan.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockDecode {
    /// Physical storage identity of the run holding the block.
    pub run_id: usize,
    /// Zero-based block index within the run.
    pub block: usize,
    /// Decoded raw block length in bytes.
    pub decoded_bytes: usize,
    /// Stored frame payload bytes (excluding the frame header).
    pub stored_bytes: usize,
    /// Whether the frame was compressed (and CRC-checked on decode).
    pub compressed: bool,
}

/// One point-lookup block probe, including probes served by the local memo.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug)]
pub struct LookupBlock {
    /// Immutable backing identity, shared by bounded aliases and never reused.
    pub cache_id: u64,
    /// Zero-based physical block index.
    pub block: usize,
    /// Raw frame length.
    pub decoded_bytes: usize,
    /// Whether this frame needs decompression.
    pub compressed: bool,
    /// The lookup buffer selected by latest-version resolution.
    pub buffer: usize,
    /// Whether this probe reused the buffer without loading the frame.
    pub memo_hit: bool,
}

#[cfg(feature = "diagnostics")]
type LookupSink = Box<dyn FnMut(LookupBlock)>;

#[cfg(feature = "diagnostics")]
thread_local! {
    static LOOKUP_SINK: std::cell::RefCell<Option<LookupSink>> =
        std::cell::RefCell::new(None);
}

/// Delivers every point block probe on this thread, restoring any outer observer.
#[cfg(feature = "diagnostics")]
pub fn with_lookup_observer<R>(sink: LookupSink, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<LookupSink>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LOOKUP_SINK.with(|s| *s.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(LOOKUP_SINK.with(|s| s.borrow_mut().replace(sink)));
    f()
}

#[cfg(feature = "diagnostics")]
mod observer {
    use super::BlockDecode;
    use std::cell::{Cell, RefCell};

    type Sink = Box<dyn FnMut(BlockDecode)>;

    thread_local! {
        static ACTIVE: Cell<bool> = const { Cell::new(false) };
        static SINK: RefCell<Option<Sink>> = RefCell::new(None);
    }

    struct Guard {
        previous: Option<Sink>,
        was_active: bool,
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            SINK.with(|slot| *slot.borrow_mut() = self.previous.take());
            ACTIVE.with(|flag| flag.set(self.was_active));
        }
    }

    /// Runs `f` on the current thread while delivering each decoded block's
    /// identity and size to `observer`.
    pub fn with_block_observer<R>(observer: Sink, f: impl FnOnce() -> R) -> R {
        let was_active = ACTIVE.with(|flag| flag.replace(true));
        let previous = SINK.with(|slot| slot.borrow_mut().replace(observer));
        let _guard = Guard {
            previous,
            was_active,
        };
        f()
    }

    #[inline]
    pub(super) fn record(
        run_id: usize,
        block: usize,
        decoded_bytes: usize,
        stored_bytes: usize,
        compressed: bool,
    ) {
        if ACTIVE.with(Cell::get) {
            SINK.with(|slot| {
                if let Some(sink) = slot.borrow_mut().as_mut() {
                    sink(BlockDecode {
                        run_id,
                        block,
                        decoded_bytes,
                        stored_bytes,
                        compressed,
                    });
                }
            });
        }
    }
}

#[cfg(feature = "diagnostics")]
pub use observer::with_block_observer;

/// A valid run over any byte storage, such as `Vec<u8>`, `Arc<[u8]>` or
/// `&[u8]`. Built and recovered runs own pooled chunks plus an exact
/// index/footer buffer; the serialized format is the same.
///
/// Holding a `Run` is proof of validity: it comes from
/// [`RunBuilder::finish`](super::RunBuilder::finish) or from a full check by
/// [`recover_with_dictionary`](Self::recover_with_dictionary). Reads never repeat
/// that check. They still return errors, because a checksum mismatch in
/// memory is a detectable event and not a programming error. The storage must
/// keep returning the same bytes from `as_ref`.
///
/// A run is immutable and has no interior mutability, so it can be shared
/// between threads whenever its storage can. Each thread needs its own
/// [`ReadWorkspace`].
///
/// A run its builder made also carries a Bloom filter over its user keys,
/// kept in memory beside the bytes and not part of them, so that a lookup of
/// a key the run does not hold usually decodes nothing. Runs without a filter
/// use their key bounds and sparse index directly.
#[derive(Clone, Debug)]
pub struct Run<B> {
    backing: Arc<RunBacking<B>>,
    /// Exact inclusive keys visible through this view, if restricted.
    slice: Option<Box<(Vec<u8>, Vec<u8>)>>,
    seqs: Seqs,
    seq_override: Option<u64>,
    reclaimable: bool,
}

#[derive(Debug)]
struct RunBacking<B> {
    /// All catalog views of this physical file share one disk identity.
    checkpoint: std::sync::OnceLock<(u128, std::sync::OnceLock<u32>)>,
    #[cfg(test)]
    originals: std::collections::BTreeMap<Vec<u8>, u64>,
    cache_id: u64,
    residency: Residency,
    dictionary: Option<Arc<SharedDictionary>>,
    data: RunData<B>,
    /// Pre-parsed region boundaries from the validated footer so `Run::view()`
    /// avoids re-parsing and re-validating the footer and first index key.
    layout: RunLayout,
    /// One contiguous search head per index restart, rebuilt from stored keys.
    restart_heads: Box<[u64]>,
    /// Boxed so that a run without one costs no more than a pointer.
    filter: Option<Box<KeyFilter>>,
    /// The filter over the run's prefixes, boxed likewise.
    prefix_filter: Option<Box<RunPrefixFilter>>,
    /// Where the smallest and largest user keys lie in `data`, or `None` for
    /// an empty run, found once so that a lookup can rule the run out
    /// without opening it.
    bounds: Option<KeyBounds>,
    /// The decoded length of the largest block, recorded when the run was
    /// built or validated.
    largest_block: usize,
    /// Sum of bounded sample chunks, rebuilt during recovery.
    sample_weight: u64,
    raw_block_bytes: u64,
    /// Logical record bytes (keys, values and per-record input overhead),
    /// matching the metric run builders cut against `target_run_len`.
    logical_len: usize,
    /// Uncompressed key and value bytes of the physical run's records
    /// (tombstones count their key).
    payload_bytes: usize,
    /// Which blocks are settled, recorded when the run was built or
    /// validated; `None` if none is.
    settled: Option<SettledCounts>,
    // Last so backing allocations free before the charge wakes writers.
    charge: Option<crate::ledger::Charge>,
}

/// Validated byte boundaries within a run's immutable storage.
#[derive(Clone, Copy, Debug)]
struct RunLayout {
    dictionary_id: u64,
    frames_len: usize,
    table_len: usize,
    min_key_len: usize,
    record_count: usize,
}

impl RunLayout {
    fn from_view(view: RunView<'_>) -> Self {
        Self {
            dictionary_id: view.dictionary_id,
            frames_len: view.frames.len(),
            table_len: size_of_val(view.table),
            min_key_len: view.min_key.len(),
            record_count: view.record_count,
        }
    }

    fn view<'a, B: AsRef<[u8]>>(self, data: &'a RunData<B>) -> RunView<'a> {
        let (frames, index) = match data {
            RunData::Segmented(segmented) => (
                Region::Frames(segmented),
                &segmented.tail[..segmented.tail.len() - FOOTER_LEN],
            ),
            RunData::Contiguous(bytes) => {
                let bytes = bytes.as_ref();
                (
                    Region::Contiguous(&bytes[..self.frames_len]),
                    &bytes[self.frames_len..bytes.len() - FOOTER_LEN],
                )
            }
        };
        let (table, keys) = index.split_at(self.table_len);
        RunView {
            cache_id: 0,
            residency: None,
            filtered: false,
            dictionary_id: self.dictionary_id,
            dictionary: None,
            frames,
            table: table.as_chunks().0,
            keys,
            min_key: &keys[..self.min_key_len],
            record_count: self.record_count,
            seq_override: None,
            restart_heads: None,
            largest_block: None,
            settled: None,
            slice: None,
            #[cfg(feature = "diagnostics")]
            storage_id: 0,
        }
    }
}

/// What a builder or a validation pass found in a run's blocks.
#[derive(Clone, Debug, Default)]
pub(super) struct BlockSizes {
    pub logical_len: usize,
    pub payload_bytes: usize,
    pub largest_block: usize,
    pub sample_weight: u64,
    pub raw_block_bytes: u64,
    pub settled: Option<SettledCounts>,
}

/// The smallest and largest sequence numbers of a run's records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seqs {
    pub(crate) min: u64,
    pub(crate) max: u64,
}

#[derive(Clone, Debug)]
struct KeyBounds {
    min: Range<usize>,
    max: Range<usize>,
}

impl KeyBounds {
    /// The bounds of the valid run `data`.
    fn from_view(data: &RunData<impl AsRef<[u8]>>, view: RunView<'_>) -> Option<Self> {
        let range = view.key_range().expect(VALIDATED)?;
        let within = |key| subslice(data.key_data(), key).expect("a run's keys lie in its bytes");
        Some(Self {
            min: within(range.min),
            max: within(range.max),
        })
    }
}

/// Where `inner` lies within `outer`, if it is a subslice of it, found from
/// their addresses: the offset that `<[T]>::subslice_range` (unstable)
/// computes. An empty `inner` at either end of `outer` lies within it.
fn subslice(outer: &[u8], inner: &[u8]) -> Option<Range<usize>> {
    let start = inner.as_ptr().addr().checked_sub(outer.as_ptr().addr())?;
    let end = start.checked_add(inner.len())?;
    (end <= outer.len()).then_some(start..end)
}

const VALIDATED: &str = "run bytes were validated or built by this crate";

/// Never reused, even after the backing is freed or in a different engine.
fn next_cache_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .expect("run identity space exhausted")
}

impl<B: AsRef<[u8]>> Run<B> {
    /// Validates `data` in full and wraps it.
    ///
    /// This costs O(run length) and reports the first problem found. Temporary
    /// memory is one decoded block, at most
    /// [`MAX_BLOCK_LEN`](crate::block::MAX_BLOCK_LEN).
    #[cfg(test)]
    pub fn new(data: B) -> Result<Self, CorruptRun> {
        let (seqs, reclaimable, sizes) = validate(data.as_ref(), None, None, None)?;
        let data = RunData::Contiguous(data);
        let view = data.view().expect(VALIDATED);
        let layout = RunLayout::from_view(view);
        let bounds = KeyBounds::from_view(&data, view);
        let restart_heads = Self::restart_heads_from(view);
        Ok(Self {
            backing: Arc::new(RunBacking {
                checkpoint: Default::default(),
                #[cfg(test)]
                originals: Default::default(),
                charge: None,
                cache_id: next_cache_id(),
                residency: Residency::default(),
                data,
                dictionary: None,
                layout,
                restart_heads,
                filter: None,
                prefix_filter: None,
                bounds,
                largest_block: sizes.largest_block,
                sample_weight: sizes.sample_weight,
                raw_block_bytes: sizes.raw_block_bytes,
                logical_len: sizes.logical_len,
                payload_bytes: sizes.payload_bytes,
                settled: sizes.settled,
            }),
            slice: None,
            seqs,
            seq_override: None,
            reclaimable,
        })
    }

    pub(super) fn from_builder(
        data: RunData<B>,
        mut charge: crate::ledger::Charge,
        dictionary: Option<Arc<SharedDictionary>>,
        (filter, prefix_filter): (Option<KeyFilter>, Option<RunPrefixFilter>),
        seqs: Seqs,
        reclaimable: bool,
        sizes: BlockSizes,
    ) -> Self {
        let view = data.view().expect(VALIDATED);
        let layout = RunLayout::from_view(view);
        let bounds = KeyBounds::from_view(&data, view);
        let restart_heads = Self::restart_heads_from(view);
        let mut run = Self {
            backing: Arc::new(RunBacking {
                checkpoint: Default::default(),
                #[cfg(test)]
                originals: Default::default(),
                charge: None,
                cache_id: next_cache_id(),
                residency: Residency::default(),
                data,
                dictionary,
                layout,
                restart_heads,
                filter: filter.map(Box::new),
                prefix_filter: prefix_filter.map(Box::new),
                bounds,
                largest_block: sizes.largest_block,
                sample_weight: sizes.sample_weight,
                raw_block_bytes: sizes.raw_block_bytes,
                logical_len: sizes.logical_len,
                payload_bytes: sizes.payload_bytes,
                settled: sizes.settled,
            }),
            slice: None,
            seqs,
            seq_override: None,
            reclaimable,
        };
        charge.resize(run.stored_len() + run.held_bytes());
        charge.move_to(crate::ledger::Account::Runs);
        Arc::get_mut(&mut run.backing).expect("new backing").charge = Some(charge);
        run
    }

    fn restart_heads_from(view: RunView<'_>) -> Box<[u64]> {
        (0..view.block_count())
            .step_by(RESTART_INTERVAL)
            .map(|block| head(view.unshared_key(block).expect(VALIDATED)))
            .collect()
    }

    /// Returns the decoded length of the largest block, which is the most a
    /// reader of this run must hold for one block. Reads nothing.
    pub(crate) fn largest_block(&self) -> usize {
        self.backing.largest_block
    }

    pub(crate) fn sample_weight(&self) -> u64 {
        self.backing.sample_weight
    }

    pub(crate) fn raw_block_bytes(&self) -> u64 {
        self.backing.raw_block_bytes
    }

    /// Logical record bytes of the physical run (keys, values and per-record
    /// input overhead), matching the length runs are cut against.
    pub(crate) fn logical_len(&self) -> usize {
        self.backing.logical_len
    }

    /// Uncompressed key and value bytes of the physical run's records
    /// (tombstones count their key).
    pub(crate) fn payload_bytes(&self) -> usize {
        self.backing.payload_bytes
    }

    /// Independent count of uncompressed key and value bytes decoded from
    /// every block of the physical run, ignoring any slice bounds.
    #[cfg(test)]
    pub(crate) fn decoded_payload_bytes(&self) -> usize {
        let view = self.view();
        let mut workspace = ReadWorkspace::new();
        let mut total = 0usize;
        for block in 0..view.block_count() {
            let frame = view.frame(block).expect(VALIDATED);
            let bytes = workspace.load(&frame).expect(VALIDATED);
            let block_view = BlockView::open(bytes).expect(VALIDATED);
            let mut pos = BlockPosition::new();
            while let Some(record) = pos.next_record(block_view).expect(VALIDATED) {
                total += super::payload_len(record.key, record.value);
            }
        }
        total
    }

    pub(crate) fn reclaimable(&self) -> bool {
        self.reclaimable
    }

    /// Returns the largest sequence number of any record in the run, or 0
    /// if it has none. No record in the run is newer.
    pub fn max_seq(&self) -> u64 {
        self.seq_override.unwrap_or(self.seqs.max)
    }

    /// Returns the smallest sequence number of any record in the run, or 0
    /// if it has none. No record in the run is older.
    pub(crate) fn min_seq(&self) -> u64 {
        self.seq_override.unwrap_or(self.seqs.min)
    }

    /// Assigns the effective sequence once, before a placeholder run is shared.
    /// A valid run whose stored sequences are all zero has unique user keys.
    pub(crate) fn set_seq_override(&mut self, seq: u64) {
        assert!(self.seq_override.is_none() && self.seqs.max == 0);
        self.seq_override = Some(seq);
    }

    /// Returns the bytes of the run's key filter, held beside the stored
    /// bytes: about 1.25 per distinct user key, or 0 without a filter.
    pub fn filter_bytes(&self) -> usize {
        self.backing.filter.as_deref().map_or(0, KeyFilter::bytes)
    }

    /// The bytes the builder held for key and partition-key hashes while
    /// building the filters.
    pub(crate) fn filter_build_bytes(&self) -> usize {
        self.backing
            .filter
            .as_deref()
            .map_or(0, KeyFilter::build_bytes)
            + self
                .prefix_filter()
                .map_or(0, |pf| pf.filter().build_bytes())
    }

    pub(crate) fn filter(&self) -> Option<&KeyFilter> {
        self.backing.filter.as_deref()
    }

    /// The run's prefix filter, as a checkpoint keeps it.
    pub(crate) fn prefix_filter(&self) -> Option<&RunPrefixFilter> {
        self.backing.prefix_filter.as_deref()
    }

    /// Returns the bytes of the run's prefix filter, held beside the
    /// stored bytes: about 1.25 per distinct prefix, or 0 without one.
    pub fn prefix_filter_bytes(&self) -> usize {
        self.prefix_filter().map_or(0, |pf| pf.filter().bytes())
    }

    /// Exact byte length of [`prefix_filter_words`](Self::prefix_filter_words),
    /// including any persisted levels header for `SegmentsUpTo`.
    pub(crate) fn prefix_filter_encoded_bytes(&self) -> usize {
        self.prefix_filter()
            .map_or(0, RunPrefixFilter::encoded_bytes)
    }

    /// Whether the run provably holds no key matching `probe` under the rule
    /// that built its prefix filter. Opens nothing.
    pub(crate) fn excludes_prefix(&self, probe: &PrefixProbe) -> bool {
        self.prefix_filter()
            .is_some_and(|filter| filter.excludes(probe))
    }

    #[cfg(test)]
    pub(super) fn with_originals(
        mut self,
        originals: std::collections::BTreeMap<Vec<u8>, u64>,
    ) -> Self {
        Arc::get_mut(&mut self.backing)
            .expect("new backing")
            .originals = originals;
        self
    }

    #[cfg(test)]
    pub(crate) fn original(&self, key: &[u8]) -> u64 {
        self.backing.originals.get(key).copied().unwrap_or(0)
    }

    /// The run with one stored byte inverted and everything found at
    /// validation kept, as memory damaged after a run was published would
    /// read.
    #[cfg(test)]
    pub(crate) fn damaged_at(&self, offset: usize) -> Run<Vec<u8>> {
        let mut data: RunData<Vec<u8>> = match &self.backing.data {
            RunData::Contiguous(bytes) => RunData::Contiguous(bytes.as_ref().to_vec()),
            RunData::Segmented(parts) => RunData::Segmented(parts.clone()),
        };
        match &mut data {
            RunData::Contiguous(bytes) => bytes[offset] ^= 0xFF,
            RunData::Segmented(parts) => {
                let mut remaining = offset;
                let mut changed = false;
                for piece in parts.frames.iter() {
                    let bytes =
                        &mut parts.allocations[piece.allocation].bytes_mut()[piece.range.clone()];
                    if remaining < bytes.len() {
                        bytes[remaining] ^= 0xFF;
                        changed = true;
                        break;
                    }
                    remaining -= bytes.len();
                }
                if !changed {
                    parts.tail[remaining] ^= 0xFF;
                }
            }
        }
        Run {
            backing: Arc::new(RunBacking {
                checkpoint: Default::default(),
                #[cfg(test)]
                originals: Default::default(),
                charge: None,
                cache_id: next_cache_id(),
                residency: Residency::default(),
                data,
                dictionary: self.backing.dictionary.clone(),
                layout: self.backing.layout,
                restart_heads: self.backing.restart_heads.clone(),
                filter: self.backing.filter.clone(),
                prefix_filter: self.backing.prefix_filter.clone(),
                bounds: self.backing.bounds.clone(),
                largest_block: self.backing.largest_block,
                sample_weight: self.backing.sample_weight,
                raw_block_bytes: self.backing.raw_block_bytes,
                logical_len: self.backing.logical_len,
                payload_bytes: self.backing.payload_bytes,
                settled: self.backing.settled.clone(),
            }),
            slice: self.slice.clone(),
            seqs: self.seqs,
            seq_override: self.seq_override,
            reclaimable: self.reclaimable,
        }
    }

    /// Key and partition filters, restart heads, settled block counts and
    /// physical segment metadata, charged beside stored bytes.
    pub fn held_bytes(&self) -> usize {
        self.filter_bytes()
            + self.prefix_filter_bytes()
            + size_of_val(&*self.backing.restart_heads)
            + self
                .backing
                .settled
                .as_ref()
                .map_or(0, SettledCounts::held_bytes)
            + self.backing.data.held_bytes()
            + size_of_val(&self.backing.sample_weight)
            + size_of_val(&self.backing.raw_block_bytes)
            + size_of_val(&self.backing.cache_id)
    }

    /// Returns the number of stored records, counting every version.
    pub fn len(&self) -> usize {
        self.backing.layout.record_count
    }

    /// Returns whether the run stores no records.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the number of blocks.
    #[cfg(test)]
    pub fn block_count(&self) -> usize {
        self.view().block_count()
    }

    /// Returns the smallest and largest user keys, or `None` for an empty run.
    /// They were found when the run was built or validated, so this reads
    /// only the two keys.
    pub fn key_range(&self) -> Option<KeyRange<'_>> {
        if let Some(slice) = &self.slice {
            return Some(KeyRange {
                min: &slice.0,
                max: &slice.1,
            });
        }
        let bounds = self.backing.bounds.as_ref()?;
        let data = self.backing.data.key_data();
        Some(KeyRange {
            min: &data[bounds.min.clone()],
            max: &data[bounds.max.clone()],
        })
    }

    /// Whether the run provably holds no version of `key`: the key is outside
    /// its range, or its filter rules the key out. This opens nothing, and
    /// `hash` caches the key's hash across runs.
    pub(crate) fn excludes(&self, key: &[u8], hash: &mut Option<u64>) -> bool {
        let Some(range) = self.key_range() else {
            return true;
        };
        if key < range.min || key > range.max {
            return true;
        }
        self.filter().is_some_and(|filter| {
            !filter.may_contain(*hash.get_or_insert_with(|| key_filter::hash(key)))
        })
    }

    /// Returns the newest version of `user_key`, which may be a tombstone, or
    /// `None` if the run has no record for that key.
    ///
    /// Decodes at most one block, and none for a key outside the run's range
    /// or one its filter excludes. Once the workspace has grown to the largest
    /// block read, this performs no heap allocation.
    #[cfg(test)]
    pub fn get<'r>(
        &'r self,
        user_key: &[u8],
        workspace: &'r mut ReadWorkspace,
    ) -> Result<Option<Version<'r>>, CorruptRun> {
        if self.excludes(user_key, &mut None) {
            return Ok(None);
        }
        self.view().get(user_key, workspace)
    }

    /// Returns a cursor positioned before the first record, which holds the
    /// workspace for as long as it lives. Use [`RunCursor::seek`] or
    /// [`RunCursor::seek_prefix`] to start elsewhere.
    #[cfg(test)]
    pub fn cursor<'r>(&'r self, workspace: &'r mut ReadWorkspace) -> RunCursor<'r> {
        self.view().cursor(workspace)
    }

    pub(crate) fn dictionary(&self) -> Option<&Arc<SharedDictionary>> {
        self.backing.dictionary.as_ref()
    }

    pub(crate) fn sample_block<'a>(
        &'a self,
        block: usize,
        workspace: &'a mut ReadWorkspace,
    ) -> Result<&'a [u8], CorruptRun> {
        workspace.load(&self.view().frame(block)?)
    }

    /// Returns a view with this run's effective sequences.
    pub fn view(&self) -> RunView<'_> {
        RunView {
            cache_id: self.backing.cache_id,
            residency: Some(&self.backing.residency),
            filtered: self.backing.filter.is_some(),
            dictionary: self.backing.dictionary.as_deref(),
            seq_override: self.seq_override,
            restart_heads: Some(&self.backing.restart_heads),
            largest_block: Some(self.backing.largest_block),
            settled: self.backing.settled.as_ref(),
            slice: self.slice.as_ref().map(|r| KeyRange {
                min: &r.0,
                max: &r.1,
            }),
            #[cfg(feature = "diagnostics")]
            storage_id: self.storage_id(),
            ..self.backing.layout.view(&self.backing.data)
        }
    }

    /// A view of the same immutable bytes within [lo, hi). Empty views are omitted.
    pub(crate) fn bounded(
        &self,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        workspace: &mut ReadWorkspace,
    ) -> Result<Option<Self>, CorruptRun>
    where
        B: Clone,
    {
        let Some(range) = self.key_range() else {
            return Ok(None);
        };
        let lo = lo.map_or(range.min, |lo| lo.max(range.min));
        if lo > range.max || hi.is_some_and(|hi| lo >= hi) {
            return Ok(None);
        }
        let view = self.view();
        let first = {
            let mut cursor = view.cursor(workspace);
            cursor.seek(lo)?;
            cursor.fill_head()?;
            let Some((first, _)) = cursor.head_key() else {
                return Ok(None);
            };
            if hi.is_some_and(|hi| first >= hi) {
                return Ok(None);
            }
            first.to_vec()
        };
        let mut last = range.max.to_vec();
        if let Some(hi) = hi.filter(|hi| *hi <= range.max) {
            // Index entries are separators, not keys, so the last key below
            // `hi` is found by walking from the block before `hi`'s.
            let block = view.locate(hi)?.expect("hi lies within the run");
            let mut cursor = view.cursor(workspace);
            cursor.load_block(block.saturating_sub(1))?;
            last.clone_from(&first);
            loop {
                cursor.fill_head()?;
                let Some((key, _)) = cursor.head_key() else {
                    break;
                };
                if key >= hi {
                    break;
                }
                if key > first.as_slice() {
                    last.clear();
                    last.extend_from_slice(key);
                }
                cursor.head = None;
            }
        }
        last = last.min(range.max.to_vec());
        Ok(Some(self.within(first, last)))
    }

    /// A view of the same immutable bytes between two of its keys.
    pub(crate) fn within(&self, first: Vec<u8>, last: Vec<u8>) -> Self
    where
        B: Clone,
    {
        let mut view = self.clone();
        view.slice = Some(Box::new((first, last)));
        view
    }

    pub(crate) fn slice(&self) -> Option<(&[u8], &[u8])> {
        self.slice
            .as_ref()
            .map(|r| (r.0.as_slice(), r.1.as_slice()))
    }

    /// Restore checked inclusive bounds without changing physical bytes.
    pub(crate) fn restore_slice(&mut self, min: Vec<u8>, max: Vec<u8>) -> Result<(), CorruptRun> {
        let range = self
            .key_range()
            .ok_or(corrupt(0, RunCorruption::InvalidIndex))?;
        if min.as_slice() < range.min || max.as_slice() > range.max || min > max {
            return Err(corrupt(0, RunCorruption::InvalidIndex));
        }
        let mut workspace = ReadWorkspace::new();
        let mut cursor = self.view().cursor(&mut workspace);
        for edge in [&min, &max] {
            cursor.seek(edge)?;
            cursor.fill_head()?;
            if cursor.head_key().is_none_or(|(key, _)| key != edge) {
                return Err(corrupt(0, RunCorruption::InvalidIndex));
            }
        }
        self.slice = Some(Box::new((min, max)));
        Ok(())
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn cache_identity(&self) -> u64 {
        self.backing.cache_id
    }

    pub(crate) fn checkpoint(
        &self,
        id: impl FnOnce() -> u128,
    ) -> &(u128, std::sync::OnceLock<u32>) {
        self.backing
            .checkpoint
            .get_or_init(|| (id(), Default::default()))
    }

    pub(crate) fn storage_id(&self) -> usize {
        Arc::as_ptr(&self.backing).addr()
    }

    /// Compressed input touching the visible range, plus the physical index
    /// and dictionaries, and the number of blocks touching it. This
    /// estimates output reservations, not admission.
    pub(crate) fn range_estimate(&self) -> (usize, usize) {
        let view = self.view();
        let whole = (self.stored_len(), view.block_count());
        let Some((min, max)) = self.slice() else {
            return whole;
        };
        let bounds = (|| {
            let start = view.locate(min)?.unwrap_or(view.block_count());
            let mut after = max.to_vec();
            after.push(0);
            let end = view.locate(&after)?.map_or(view.block_count(), |b| b + 1);
            let bytes = (start..end).map(|b| view.block_bytes(b)).sum::<usize>();
            Ok::<_, CorruptRun>((bytes, end.saturating_sub(start)))
        })();
        bounds.map_or(whole, |(bytes, blocks)| {
            (bytes + self.stored_len() - self.frame_bytes(), blocks)
        })
    }

    /// Raw bytes of the physical run up to the end of `block`, placed by its
    /// share of the stored bytes.
    pub(crate) fn raw_through(&self, block: usize) -> u64 {
        let view = self.view();
        let stored = view.frames.len();
        let end = view
            .table
            .get(block + 1)
            .map_or(stored, |entry| frame_offset(*entry));
        (u128::from(self.raw_block_bytes()) * end as u128 / stored.max(1) as u128) as u64
    }

    /// The index key of `block`: no key in it is larger, every later one is.
    pub(crate) fn separator(&self, block: usize) -> Result<Vec<u8>, CorruptRun> {
        Ok(self.view().last_key(block)?.to_vec())
    }

    /// Stored block weights at index fence keys, clipped to this run's view.
    pub(crate) fn block_weights(&self) -> impl Iterator<Item = (Vec<u8>, usize)> + '_ {
        let view = self.view();
        (0..view.block_count()).filter_map(move |block| {
            let range = self.key_range()?;
            let key = view.last_key(block).expect(VALIDATED);
            let previous = view.last_key(block.saturating_sub(1)).expect(VALIDATED);
            let before_end = block == 0 || previous.cmp(range.max).is_le();
            let admitted = key.cmp(range.min).is_ge() && before_end;
            let key = key.to_vec().min(range.max.to_vec());
            admitted.then_some((key, view.block_bytes(block)))
        })
    }

    /// Visits each visible block's index fence key (clipped to this run's
    /// view) and compressed frame bytes without allocating per block.
    pub(crate) fn visit_block_weights(&self, mut visit: impl FnMut(&[u8], usize)) {
        let Some(range) = self.key_range() else {
            return;
        };
        let view = self.view();
        let mut key = IndexKey::new();
        let mut scratch = Vec::new();
        let mut prev_le_max = true;
        for block in 0..view.block_count() {
            view.append_index_key(block, &mut key).expect(VALIDATED);
            let cur_le_max = key.cmp(range.max).is_le();
            if prev_le_max && key.cmp(range.min).is_ge() {
                let bytes = view.block_bytes(block);
                if cur_le_max {
                    scratch.clear();
                    key.extend_into(&mut scratch);
                    visit(&scratch, bytes);
                } else {
                    visit(range.max, bytes);
                }
            }
            if !cur_le_max {
                break;
            }
            prev_le_max = true;
        }
    }

    /// The ledger that owns this run backing.
    pub(crate) fn ledger(&self) -> Option<&Arc<crate::ledger::Ledger>> {
        self.backing
            .charge
            .as_ref()
            .map(crate::ledger::Charge::ledger)
    }

    /// Moves the backing's charge when its last live alias is removed.
    pub(crate) fn retire(&self) {
        if let Some(charge) = &self.backing.charge {
            charge.move_to(crate::ledger::Account::Retained);
        }
    }

    /// The lifetime of physical storage, shared by all its bounded views.
    pub(crate) fn retirement(&self) -> Weak<dyn Send + Sync>
    where
        B: Send + Sync + 'static,
    {
        Arc::downgrade(&self.backing) as Weak<dyn Send + Sync>
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn chunk_capacity(&self) -> usize {
        self.backing.data.chunk_capacity()
    }
    pub(crate) fn frame_bytes(&self) -> usize {
        self.view().frame_bytes()
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn index_bytes(&self) -> usize {
        let view = self.view();
        view.index_len() + size_of_val(&*self.backing.restart_heads)
    }
    /// Serialized byte count, excluding filters and physical segment metadata.
    pub fn stored_len(&self) -> usize {
        self.backing.data.stored_len()
    }

    /// Regions in checkpoint file order, without materializing a whole run.
    pub(crate) fn chunks(&self) -> impl Iterator<Item = &[u8]> {
        self.backing.data.chunks()
    }

    pub(crate) fn seq_override(&self) -> Option<u64> {
        self.seq_override
    }

    pub(crate) fn filter_words(&self) -> impl Iterator<Item = [u8; 8]> + '_ {
        self.backing
            .filter
            .iter()
            .flat_map(|filter| filter.encoded())
    }

    pub(crate) fn prefix_filter_words(&self) -> impl Iterator<Item = [u8; 8]> + '_ {
        self.prefix_filter()
            .into_iter()
            .flat_map(RunPrefixFilter::encoded)
    }

    /// Contiguous serialization only for tests of the on-disk format.
    #[cfg(test)]
    pub fn as_bytes(&self) -> std::borrow::Cow<'_, [u8]> {
        match &self.backing.data {
            RunData::Contiguous(bytes) => std::borrow::Cow::Borrowed(bytes.as_ref()),
            RunData::Segmented(_) => {
                std::borrow::Cow::Owned(self.chunks().flatten().copied().collect())
            }
        }
    }
}

impl Run<Vec<u8>> {
    /// Checks `data` as [`new`](Self::new) does, then walks its records once
    /// more to rebuild the key filter a builder would have made, returning
    /// the run and its largest sequence number (0 if empty). For runs read
    /// back from storage.
    #[cfg(test)]
    pub(crate) fn recover(data: Vec<u8>) -> Result<(Self, u64), CorruptRun> {
        Self::recover_in(data, &ChunkPool::new(0))
    }

    #[cfg(test)]
    pub(crate) fn recover_in(data: Vec<u8>, pool: &ChunkPool) -> Result<(Self, u64), CorruptRun> {
        let (seqs, reclaimable, sizes) = validate(&data, None, None, None)?;
        let mut hashes = KeyHashes::new();
        {
            let mut workspace = ReadWorkspace::new();
            let view = RunView::open(&data)?;
            let mut cursor = view.cursor(&mut workspace);
            while let Some(record) = cursor.next_record()? {
                hashes.add(record.key);
            }
        }
        let filters = (hashes.finish(), None);
        Self::pack_recovered(data, pool, None, filters, seqs, reclaimable, sizes)
    }

    #[cfg(test)]
    pub(crate) fn recover_checkpoint_in(
        data: Vec<u8>,
        filter: &[u8],
        pool: &ChunkPool,
    ) -> Result<(Self, u64), CorruptRun> {
        Self::recover_with_dictionary(data, filter, pool, None)
    }

    #[cfg(test)]
    pub(crate) fn recover_with_dictionary(
        data: Vec<u8>,
        filter: &[u8],
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<(Self, u64), CorruptRun> {
        let filters = PersistedFilters {
            keys: filter,
            prefix: &[],
            tag: 0,
        };
        Self::recover_persisted(data, filters, pool, dictionary)
    }

    /// Checks `data` and its persisted filters as [`new`](Self::new) does,
    /// and verifies every key against the key filter and every record's prefix
    /// against the prefix filter under the rule decoded from `filters.tag`.
    pub(crate) fn recover_persisted(
        data: Vec<u8>,
        filters: PersistedFilters<'_>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<(Self, u64), CorruptRun> {
        let (filter, prefix_filter, rule) = filters.decode(data.len())?;
        let checked = prefix_filter
            .as_ref()
            .zip(rule)
            .map(|(pf, rule)| (pf.filter(), rule, pf.levels()));
        let (seqs, reclaimable, sizes) =
            validate(&data, filter.as_ref(), checked, dictionary.as_deref())?;
        let filters = (filter, prefix_filter);
        Self::pack_recovered(data, pool, dictionary, filters, seqs, reclaimable, sizes)
    }

    fn pack_recovered(
        data: Vec<u8>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
        filter: (Option<KeyFilter>, Option<RunPrefixFilter>),
        seqs: Seqs,
        reclaimable: bool,
        sizes: BlockSizes,
    ) -> Result<(Self, u64), CorruptRun> {
        let view = RunView::open(&data)?;
        let mut packing = Packing::new(pool);
        for block in 0..view.block_count() {
            let start = frame_offset(view.table[block]);
            let end = view
                .table
                .get(block + 1)
                .map_or(view.frames.len(), |&e| frame_offset(e));
            packing.frame(&data[start..end]);
        }
        let tail_start = view.frames.len();
        let (parts, charge) = packing.finish(data[tail_start..].into());
        let run = Self::from_builder(
            RunData::Segmented(parts),
            charge,
            dictionary,
            filter,
            seqs,
            reclaimable,
            sizes,
        );
        Ok((run, seqs.max))
    }
}

/// A run's filters as a checkpoint stores them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PersistedFilters<'a> {
    /// The key filter's words, empty for none.
    pub(crate) keys: &'a [u8],
    /// The prefix filter's words, empty for none.
    pub(crate) prefix: &'a [u8],
    /// [`PrefixFilter::tag`](crate::PrefixFilter) of the rule that built the
    /// prefix filter (0 when `prefix` is empty).
    pub(crate) tag: u64,
}
type DecodedFilters = (
    Option<KeyFilter>,
    Option<RunPrefixFilter>,
    Option<crate::PrefixFilter>,
);
impl PersistedFilters<'_> {
    pub(super) fn decode(self, offset: usize) -> Result<DecodedFilters, CorruptRun> {
        let filters = self;
        let decode = |bytes: &[u8]| {
            if bytes.is_empty() {
                return Ok(None);
            }
            KeyFilter::decode(bytes)
                .map(Some)
                .ok_or(corrupt(offset, RunCorruption::InvalidFilter))
        };
        let filter = decode(filters.keys)?;
        let (prefix_filter, rule) = if filters.prefix.is_empty() {
            if filters.tag != 0 {
                return Err(corrupt(offset, RunCorruption::InvalidFilter));
            }
            (None, None)
        } else {
            let Some(rule) = crate::PrefixFilter::from_tag(filters.tag)
                .filter(|&rule| rule != crate::PrefixFilter::None)
            else {
                return Err(corrupt(offset, RunCorruption::InvalidFilter));
            };
            let pf = match rule {
                crate::PrefixFilter::SegmentsUpTo { count, .. } => {
                    let Some((head, body)) = filters.prefix.split_first_chunk::<8>() else {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    };
                    let levels = u64::from_le_bytes(*head);
                    if levels == 0 || (levels & !allowed_levels_mask(count)) != 0 {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    }
                    let Some(decoded) = decode(body)? else {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    };
                    RunPrefixFilter::with_levels(decoded, filters.tag, levels)
                }
                _ => {
                    let decoded = decode(filters.prefix)?.expect("non-empty prefix filter bytes");
                    RunPrefixFilter::new(decoded, filters.tag)
                }
            };
            (Some(pf), Some(rule))
        };

        Ok((filter, prefix_filter, rule))
    }
}

/// A run's smallest and largest user keys, bytewise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyRange<'a> {
    /// The user key of the run's first record.
    pub min: &'a [u8],
    /// The user key of the run's last record.
    pub max: &'a [u8],
}

/// Reusable storage for reading runs, created once per reader.
///
/// One workspace serves any number of runs and codecs, and its results are
/// borrowed from it, so the borrow checker prevents overwriting a value that
/// is still in use. It retains the capacity of the largest block it has
/// decoded, the longest key and prefix a cursor has held, and a Zstandard
/// context once it has read a Zstandard frame. Keys and prefixes are limited
/// to [`MAX_KEY_LEN`], so a warm workspace serves a new cursor per query with
/// no heap allocation.
#[derive(Default)]
pub struct ReadWorkspace {
    scratch: Vec<u8>,
    decompressor: Decompressor,
    position: BlockPosition,
    #[cfg(test)]
    gathered: PlaneBuffer,
    prefix: Vec<u8>,
    /// The key a cursor's range ends at, and whether that key is included.
    end: Vec<u8>,
    end_bound: EndBound,
    /// Consecutive empty blocks in unfiltered runs; see [`ABSENT_STREAK`].
    absent_streak: u8,
    blocks_loaded: u64,
    values_loaded: u64,
    decoded_bytes: u64,
    #[cfg(feature = "diagnostics")]
    crc_bytes: u64,
}

impl ReadWorkspace {
    /// Rust allocations retained beside the native decoding context.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.scratch.capacity()
            + self.position.retained_bytes()
            + self.prefix.capacity()
            + self.end.capacity()
    }

    /// Creates an empty workspace, which allocates nothing until it decodes a
    /// compressed block.
    pub fn new() -> Self {
        Self::default()
    }

    /// An upper estimate of what a workspace retains once it has read runs
    /// whose largest decoded block is `largest_block`: that block, a
    /// decompression context, its retained frame buffer and a cursor's keys.
    pub(crate) fn estimate(largest_block: usize) -> usize {
        largest_block
            + super::compact::CONTEXT_ALLOWANCE
            + super::codec::BLOCK_SIZE_MAX
            + 2 * MAX_KEY_LEN
    }

    /// Returns the bytes retained for decoded blocks.
    pub fn capacity(&self) -> usize {
        self.scratch.capacity()
    }

    /// Returns the bytes held by a decompression context, which Zstandard
    /// allocates outside the Rust heap. It is zero until a Zstandard frame has
    /// been read.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn context_bytes(&self) -> usize {
        self.decompressor.context_bytes()
    }

    /// Returns how many blocks reads through this workspace have loaded, each
    /// of which is a decompression for a compressed run.
    ///
    /// A lookup or a seek that needs no block does not count.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn blocks_loaded(&self) -> u64 {
        self.blocks_loaded
    }

    /// Returns how many of those blocks had their values decoded too, or
    /// were stored uncompressed.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn values_loaded(&self) -> u64 {
        self.values_loaded
    }

    /// Raw bytes decoded by loads through this workspace.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    /// Bytes verified by CRC-32 across compressed frames loaded through this workspace.
    #[cfg(feature = "diagnostics")]
    pub fn crc_bytes(&self) -> u64 {
        self.crc_bytes
    }

    /// Returns a frame's block, decoding and verifying it if it is compressed.
    pub(super) fn load<'r>(&'r mut self, frame: &Frame<'r>) -> Result<&'r [u8], CorruptRun> {
        self.blocks_loaded += 1;
        self.decode(frame, false, false)?;
        Ok(loaded_bytes(&self.scratch, frame))
    }

    /// Opens a frame's block, decoding its lengths and keys alone if
    /// `keys_only`, which needs a split frame. Its values must then not be
    /// read before [`load_values`](Self::load_values).
    fn open<'r>(
        &'r mut self,
        frame: &Frame<'r>,
        keys_only: bool,
    ) -> Result<BlockView<'r>, CorruptRun> {
        self.blocks_loaded += 1;
        let decoded = self.decode(frame, keys_only, false)?;
        open_decoded(frame, loaded_bytes(&self.scratch, frame), decoded)
    }

    /// Decodes the whole of a block [`open`](Self::open) decoded the keys of,
    /// whose checksum has already been verified.
    fn load_values(&mut self, frame: &Frame<'_>) -> Result<(), CorruptRun> {
        self.decode(frame, false, true).map(|_| ())
    }

    /// Verifies (unless `verified`) and decodes a frame, returning the bytes
    /// decoded.
    fn decode(
        &mut self,
        frame: &Frame<'_>,
        keys_only: bool,
        verified: bool,
    ) -> Result<usize, CorruptRun> {
        if frame.codec != Codec::None && !verified {
            #[cfg(feature = "diagnostics")]
            {
                self.crc_bytes += 8 + frame.stored.len() as u64;
            }
            frame.verify_checksum()?;
        }
        let decoded = decode(frame, keys_only, &mut self.scratch, &mut self.decompressor)?;
        self.decoded_bytes += decoded as u64;
        self.values_loaded += u64::from(!keys_only);
        Ok(decoded)
    }

    /// Releases a decoding buffer larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        if self.scratch.capacity() > bytes {
            self.scratch = Vec::new();
        }
    }
}

/// Where a cursor's range ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum EndBound {
    #[default]
    Unbounded,
    /// Below the end key.
    Below,
    /// Up to and including the end key.
    Through,
}

/// Whether `key` starts with `prefix` and is within the end bound.
fn admits(prefix: &[u8], end: &[u8], bound: EndBound, key: &[u8]) -> bool {
    key.starts_with(prefix)
        && match bound {
            EndBound::Unbounded => true,
            EndBound::Below => key < end,
            EndBound::Through => key <= end,
        }
}

impl ReadWorkspace {
    /// Whether `key` has the cursor's prefix and is within its end.
    fn admits(&self, key: &[u8]) -> bool {
        admits(&self.prefix, &self.end, self.end_bound, key)
    }

    fn clear_bounds(&mut self) {
        self.prefix.clear();
        self.end.clear();
        self.end_bound = EndBound::Unbounded;
    }
}

/// Decodes a frame whose checksum has been verified into the front of
/// `scratch`, which grows to the block's length, and returns the bytes
/// decoded: the whole block, or with `keys_only`, for a split frame, its
/// lengths and keys. An uncompressed block is read in place.
fn decode(
    frame: &Frame<'_>,
    keys_only: bool,
    scratch: &mut Vec<u8>,
    decompressor: &mut Decompressor,
) -> Result<usize, CorruptRun> {
    let len = frame.decoded_len;
    if frame.codec == Codec::None {
        return Ok(len);
    }
    // This check precedes sizing the buffer from a declared length.
    if !plausible_decoded_len(frame.codec, frame.layout, frame.stored, len) {
        return Err(frame.error(RunCorruption::InvalidFrame));
    }
    // Only growth needs initializing, and stale bytes are never exposed:
    // those past `len` are cut off, and a block's values are read only once
    // it is decoded whole.
    if scratch.len() < len {
        scratch.reserve_exact(len - scratch.len());
        scratch.resize(len, 0);
    }
    decompressor
        .decompress(
            frame.layout,
            keys_only,
            frame.stored,
            &mut scratch[..len],
            frame.dictionary,
        )
        .filter(|&written| keys_only || written == len)
        .ok_or_else(|| frame.error(RunCorruption::CorruptPayload))
}

/// Opens a block of which the first `decoded` bytes have been decoded into
/// `bytes`: all of it, or its lengths and keys, which must then end where its
/// values start, so that no stale byte is read as a length or key.
fn open_decoded<'r>(
    frame: &Frame<'_>,
    bytes: &'r [u8],
    decoded: usize,
) -> Result<BlockView<'r>, CorruptRun> {
    let view = BlockView::open(bytes).map_err(|error| frame.block_error(error))?;
    if decoded < bytes.len() && view.values_start() != decoded {
        return Err(frame.error(RunCorruption::CorruptPayload));
    }
    Ok(view)
}

/// Returns a block already decoded into `scratch` by [`ReadWorkspace::load`].
fn loaded_bytes<'r>(scratch: &'r [u8], frame: &Frame<'r>) -> &'r [u8] {
    if frame.codec == Codec::None {
        frame.stored
    } else {
        &scratch[..frame.decoded_len]
    }
}

impl fmt::Debug for ReadWorkspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadWorkspace")
            .field("capacity", &self.capacity())
            .finish_non_exhaustive()
    }
}

/// Consecutive misses in unfiltered runs before a reader starts decoding split
/// blocks' keys alone. One or two stray misses in a hit-mostly workload keep
/// whole-block reads instead of paying double decodes.
const ABSENT_STREAK: u8 = 3;

/// Reusable storage for point lookups across any number of runs, created
/// once per reader: two decoded-block buffers and one decompression context.
///
/// A lookup keeps the newest version found so far in one buffer and decodes
/// the next run it reads into the other, so two suffice however many runs
/// there are. The context serves both buffers and every codec and
/// dictionary, since each call names its dictionary.
#[derive(Default)]
pub(crate) struct LookupWorkspace {
    /// Reused directory traversal scratch, storing ranks rather than sources.
    pub(super) candidates: super::logical::LookupQueue,
    buffers: [DecodeSlot; 2],
    gathered: [PlaneBuffer; 2],
    /// The common point get loads one block; the second buffer preserves a
    /// winner while checking another run. Neither entry owns its source.
    memo: [Option<Memo>; 2],
    /// Consecutive keys absent from unfiltered runs. Once this reaches
    /// [`ABSENT_STREAK`], the next lookup starts with a split block's keys
    /// alone; a present key resets it, as whole-block decode is cheaper then.
    absent_streak: u8,
    decompressor: Decompressor,
    blocks_loaded: u64,
    values_loaded: u64,
    decoded_bytes: u64,
    #[cfg(feature = "diagnostics")]
    crc_bytes: u64,
}

/// The block a lookup buffer holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Memo {
    cache_id: u64,
    block: usize,
    /// Whether only its lengths and keys have been decoded.
    keys_only: bool,
}

/// Decoded bytes borrowed by a point lookup: a block the slot decoded into
/// its own scratch, or a block shared with the block cache. Shared bytes are
/// immutable; decoding into the slot releases them and reuses the scratch.
#[derive(Default)]
struct DecodeSlot {
    owned: Vec<u8>,
    shared: Option<Arc<CachedBlock>>,
}

impl DecodeSlot {
    fn bytes(&self) -> &[u8] {
        match &self.shared {
            Some(block) => block,
            None => &self.owned,
        }
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        self.shared = None;
        &mut self.owned
    }

    fn share(&mut self, block: Arc<CachedBlock>) {
        self.shared = Some(block);
    }

    /// Only owned capacity belongs to the reader's memory account.
    fn capacity(&self) -> usize {
        self.owned.capacity()
    }

    /// Retains shared bytes only while the cache still owns them. A later
    /// eviction may leave up to two uncharged blocks pinned per idle thread
    /// and engine, until that thread reads again or exits.
    fn trim(&mut self, limit: usize) -> bool {
        let shared = self
            .shared
            .as_ref()
            .is_some_and(|block| !block.is_resident());
        if shared {
            self.shared = None;
        }
        let oversized = self.owned.capacity() > limit;
        if oversized {
            self.owned = Vec::new();
        }
        shared || (oversized && self.shared.is_none())
    }
}

/// A version [`LookupWorkspace::get`] found, located rather than borrowed so
/// that the workspace can decode into its other buffer while this is held.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Found<'a> {
    /// The buffer the block was read into, whether or not it was decoded.
    pub(crate) buffer: usize,
    value: Located<'a>,
}

#[derive(Clone, Copy, Debug)]
enum Located<'a> {
    Tombstone,
    /// In a stored block, so in the run itself.
    Stored(&'a [u8]),
    /// At these offsets in the buffer.
    Decoded(usize, usize),
    /// Gathered into the slot's inline plane buffer.
    Gathered(u8),
}

impl LookupWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.capacity() + self.candidates.capacity() * size_of::<(u64, usize, usize)>()
    }

    /// Returns owned decoding capacity; shared block bytes are excluded.
    pub(crate) fn capacity(&self) -> usize {
        self.buffers.iter().map(DecodeSlot::capacity).sum()
    }

    /// Returns the bytes held by the decompression context, outside the Rust
    /// heap.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn context_bytes(&self) -> usize {
        self.decompressor.context_bytes()
    }

    /// Returns how many blocks lookups through this workspace have loaded.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn blocks_loaded(&self) -> u64 {
        self.blocks_loaded
    }

    /// Returns how many times they decoded a block's values.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn values_loaded(&self) -> u64 {
        self.values_loaded
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn crc_bytes(&self) -> u64 {
        self.crc_bytes
    }

    /// Returns the sequence number and location of the newest version of
    /// `target` in `view`, decoding into `buffer`
    /// (0 or 1) and leaving the other buffer as it was. A block not
    /// memoized is looked up in `cache`, if given, before it is decoded.
    pub(crate) fn get<'a>(
        &mut self,
        view: RunView<'a>,
        target: &[u8],
        buffer: usize,
        cache: Option<&BlockCache>,
    ) -> Result<Option<(u64, Found<'a>)>, CorruptRun> {
        let scratch = &mut self.buffers[buffer];
        let gathered = &mut self.gathered[buffer];
        let found = view.find_located(
            target,
            scratch,
            gathered,
            &mut self.memo[buffer],
            self.absent_streak >= ABSENT_STREAK,
            cache,
            &mut self.decompressor,
            &mut self.blocks_loaded,
            &mut self.values_loaded,
            &mut self.decoded_bytes,
            #[cfg(feature = "diagnostics")]
            buffer,
            #[cfg(feature = "diagnostics")]
            &mut self.crc_bytes,
        )?;
        if !view.filtered {
            if found.is_none() {
                self.absent_streak = self.absent_streak.saturating_add(1);
            } else {
                self.absent_streak = 0;
            }
        }
        Ok(found.map(|(seq, value)| (seq, Found { buffer, value })))
    }

    /// Returns the value of a version [`get`](Self::get) found. Its buffer
    /// must not have been decoded into since.
    pub(crate) fn value<'s, 'a: 's>(&'s self, found: Found<'a>) -> Value<'s> {
        match found.value {
            Located::Tombstone => Value::Tombstone,
            Located::Stored(value) => Value::Bytes(value),
            Located::Decoded(start, end) => {
                Value::Bytes(&self.buffers[found.buffer].bytes()[start..end])
            }
            Located::Gathered(len) => {
                Value::Bytes(self.gathered[found.buffer].as_slice(usize::from(len)))
            }
        }
    }

    /// Releases evicted shared blocks and owned scratch larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        self.candidates.clear();
        if self.candidates.capacity() * size_of::<(u64, usize, usize)>() > bytes {
            self.candidates = super::logical::LookupQueue::new();
        }
        for (buffer, memo) in self.buffers.iter_mut().zip(&mut self.memo) {
            if buffer.trim(bytes) {
                *memo = None;
            }
        }
    }
}

impl fmt::Debug for LookupWorkspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupWorkspace")
            .field("capacity", &self.capacity())
            .finish_non_exhaustive()
    }
}

/// Ordered traversal of every record in a run, across block boundaries.
///
/// This is a lending cursor rather than an [`Iterator`]: each [`Record`]
/// borrows the key rebuilt in the cursor's single reusable buffer, and its
/// value from the run or the workspace. Each compressed block is decoded once.
/// Because the cursor holds the workspace exclusively, its decoded block
/// cannot be replaced between steps; a concurrent lookup uses a second
/// workspace.
///
/// [`seek`](Self::seek) and [`seek_prefix`](Self::seek_prefix) reposition a
/// cursor any number of times, forward or backward. All stored versions and
/// tombstones are yielded in internal order; a cursor applies no visibility.
#[derive(Debug)]
pub struct RunCursor<'a> {
    view: RunView<'a>,
    workspace: &'a mut ReadWorkspace,
    next_block: usize,
    loaded: Option<LoadedBlock<'a>>,
    failure: Option<CorruptRun>,
    /// The next record, already decoded by a peek. Its key is in the position's
    /// buffer and its value ends at the position's offset, so holding it
    /// borrows and copies nothing.
    head: Option<Head>,
    /// Whether the next block is decoded whole at once rather than its keys
    /// first, because its values are probably wanted: the last block gave up
    /// one, or the reader said so.
    expects_values: bool,
}

/// The block a cursor is walking.
#[derive(Clone, Copy, Debug)]
struct LoadedBlock<'a> {
    frame: Frame<'a>,
    /// The decoded block's sections, found once when it was loaded.
    layout: BlockLayout,
    entries_len: usize,
    /// Whether only its lengths and keys have been decoded.
    keys_only: bool,
}

impl<'a> RunCursor<'a> {
    /// Moves before the first record whose user key is at or above `target`,
    /// which is the newest version of that key, and iterates without a bound.
    ///
    /// Uses the sparse index and decodes at most one block, or none if the
    /// target is already in the block being walked or above every key. If this
    /// fails, subsequent reads report the same error until a
    /// later seek succeeds.
    pub fn seek(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        self.workspace.clear_bounds();
        self.reposition(target)
    }

    /// Moves before the first record whose user key is at or above
    /// `target`, as [`seek`](Self::seek) does, and iterates only while keys
    /// are within `end`. An end key longer than [`MAX_KEY_LEN`] is cut to
    /// that length and included, which admits the same keys.
    ///
    /// A run whose first key is past `end` decodes nothing.
    pub fn seek_range(&mut self, target: &[u8], end: Bound<&[u8]>) -> Result<(), CorruptRun> {
        let workspace = &mut *self.workspace;
        workspace.clear_bounds();
        let (key, bound) = match end {
            Bound::Unbounded => (&[][..], EndBound::Unbounded),
            Bound::Included(key) | Bound::Excluded(key) if key.len() > MAX_KEY_LEN => {
                (&key[..MAX_KEY_LEN], EndBound::Through)
            }
            Bound::Included(key) => (key, EndBound::Through),
            Bound::Excluded(key) => (key, EndBound::Below),
        };
        workspace.end.extend_from_slice(key);
        workspace.end_bound = bound;
        let start = target.max(self.view.slice.map_or(self.view.min_key, |r| r.min));
        if !self.workspace.admits(start) {
            self.failure = None;
            self.finish();
            return Ok(());
        }
        self.reposition(target)
    }

    /// Moves to the first record whose user key starts with `prefix` and
    /// iterates only while keys do.
    ///
    /// An empty prefix selects the whole run. Keys are treated as raw bytes.
    /// The range ends at the first key without the prefix, so a prefix of
    /// `0xFF` bytes needs no special handling. That key must be read to be
    /// seen, so a prefix whose last match ends a block loads the next block.
    /// A seek clears any bound set earlier.
    ///
    /// A run whose keys all sort below or above the prefix's interval decodes
    /// nothing, so damage in that run is not noticed by this scan.
    pub fn seek_prefix(&mut self, prefix: &[u8]) -> Result<(), CorruptRun> {
        self.workspace.clear_bounds();
        if prefix.len() > MAX_KEY_LEN || self.view.min_above_prefix(prefix) {
            // No key in this run can match. An oversized prefix is refused
            // here so the buffer stays bounded.
            self.failure = None;
            self.finish();
            return Ok(());
        }
        self.workspace.prefix.extend_from_slice(prefix);
        self.reposition(prefix)
    }

    fn reposition(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        self.failure = None;
        self.head = None;
        let result = self.position_at(target);
        if let Err(error) = result {
            self.failure = Some(error);
        }
        result
    }

    fn position_at(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        let target = if let Some(range) = self.view.slice {
            if target > range.max {
                self.finish();
                return Ok(());
            }
            target.max(range.min)
        } else {
            target
        };
        let first_block_held = self.loaded.is_some() && self.next_block == 1;
        if !self.view.table.is_empty() && target <= self.view.min_key && !first_block_held {
            // The whole run is at or above the target, so its first record is
            // the answer and no block has to be decoded to find that out.
            self.head = None;
            self.loaded = None;
            self.next_block = 0;
            self.workspace.position.reset();
            return Ok(());
        }
        let Some(index) = self.view.locate(target)? else {
            self.finish();
            return Ok(());
        };
        let block = match self.loaded {
            Some(block) if self.next_block == index + 1 => block,
            _ => self.load_block(index)?,
        };
        let workspace = &mut *self.workspace;
        let view = block
            .layout
            .view(loaded_bytes(&workspace.scratch, &block.frame));
        workspace
            .position
            .seek(view, target)
            .map_err(|error| block.frame.block_error(error))
    }

    /// Moves to before the first record of `view`, reusing the workspace and
    /// keeping the prefix bound, for a group cursor that has finished one run
    /// and continues into the next in key order. Decodes nothing.
    pub(super) fn continue_into(&mut self, view: RunView<'a>) {
        self.view = view;
        self.next_block = 0;
        self.loaded = None;
        self.failure = None;
        self.head = None;
        self.workspace.position.reset();
    }

    /// Returns the prefix the cursor iterates within, empty for none.
    pub(super) fn prefix(&self) -> &[u8] {
        &self.workspace.prefix
    }

    /// Whether `key` is within the cursor's prefix and end.
    pub(super) fn admits(&self, key: &[u8]) -> bool {
        self.workspace.admits(key)
    }

    /// Moves past the last record with no bound, as a seek that finds no
    /// key in bounds does. Decodes nothing.
    pub(super) fn exhaust(&mut self) {
        self.workspace.clear_bounds();
        self.failure = None;
        self.finish();
    }

    /// Moves past the last record of the run.
    fn finish(&mut self) {
        self.head = None;
        self.loaded = None;
        self.next_block = self.view.table.len();
    }

    /// Advances to the next record, or returns `None` at the end of the run or
    /// of the prefix. After `None`, it keeps returning `None` until a seek.
    pub fn next_record(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        self.fill_head()?;
        self.load_value()?;
        let head = self.head.take();
        Ok(head.map(|head| self.record_of(head)))
    }

    /// Returns the record [`next_record`](Self::next_record) would return,
    /// without advancing. Repeated peeks decode nothing further.
    #[cfg(test)]
    pub fn peek(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        self.fill_head()?;
        self.load_value()?;
        Ok(self.head.map(|head| self.record_of(head)))
    }

    /// Decodes the next record into the head, unless one is already held.
    pub(super) fn fill_head(&mut self) -> Result<(), CorruptRun> {
        if self.head.is_some() {
            return Ok(());
        }
        if let Some(error) = self.failure {
            return Err(error);
        }
        let Some(block) = self.block_with_records()? else {
            return Ok(());
        };
        let workspace = &mut *self.workspace;
        let view = block
            .layout
            .view(loaded_bytes(&workspace.scratch, &block.frame));
        let Some(head) = workspace
            .position
            .next_head(view)
            .map_err(|error| block.frame.block_error(error))?
        else {
            return Ok(());
        };
        if !block.keys_only {
            workspace.position.fetch_value(view);
        }
        let key = workspace.position.key();
        if admits(&workspace.prefix, &workspace.end, workspace.end_bound, key)
            && self.view.slice.is_none_or(|range| key <= range.max)
        {
            self.head = Some(Head {
                seq: self.view.seq_override.unwrap_or(head.seq),
                ..head
            });
        } else {
            self.finish();
        }
        Ok(())
    }

    /// Consumes the head and decodes the record after it.
    pub(super) fn advance_head(&mut self) -> Result<(), CorruptRun> {
        self.head = None;
        self.fill_head()
    }

    /// Returns the head's user key and sequence number, if a head is held.
    pub(super) fn head_key(&self) -> Option<(&[u8], u64)> {
        self.head
            .map(|head| (self.workspace.position.key(), head.seq))
    }

    /// Whether the head, if one is held, is a tombstone.
    pub(super) fn head_is_tombstone(&self) -> bool {
        self.head.is_some_and(|head| head.tombstone)
    }

    /// Sets whether the next block is expected to give up a value.
    pub(super) fn expect_values(&mut self, expected: bool) {
        self.expects_values = expected;
    }

    /// Decodes the head's value if only its block's keys have been decoded.
    /// Must precede [`head_record`](Self::head_record).
    pub(super) fn load_value(&mut self) -> Result<(), CorruptRun> {
        if self.head.is_none_or(|head| head.tombstone) {
            return Ok(());
        }
        self.expects_values = true;
        let Some(block) = self.loaded.as_mut().filter(|block| block.keys_only) else {
            return Ok(());
        };
        let workspace = &mut *self.workspace;
        if let Err(error) = workspace.load_values(&block.frame) {
            self.failure = Some(error);
            return Err(error);
        }
        block.keys_only = false;
        let bytes = loaded_bytes(&workspace.scratch, &block.frame);
        workspace.position.fetch_value(block.layout.view(bytes));
        Ok(())
    }

    /// Returns the next record's user key without advancing, decoding at most
    /// one block if no head is held.
    pub(crate) fn peek_key(&mut self) -> Result<Option<&[u8]>, CorruptRun> {
        self.fill_head()?;
        Ok(self.head.map(|_| self.workspace.position.key()))
    }

    /// Returns the run's first key if nothing has been decoded since the
    /// cursor stood before its first record, so that decoding can wait until
    /// the merge reaches that key.
    pub(super) fn deferred_key(&self) -> Option<&'a [u8]> {
        // Loading any block advances `next_block`, so zero means none has been.
        (self.next_block == 0).then_some(self.view.slice.map_or(self.view.min_key, |r| r.min))
    }

    /// The held record must occupy the entire physical block. A seek
    /// into the last record of a larger block does not suffice.
    pub(super) fn oversized_singleton(&self, cap: usize) -> Option<(Frame<'a>, usize)> {
        let frame = self.loaded?.frame;
        if frame.decoded_len <= cap || !self.view.copies_forward() {
            return None;
        }
        let (1, payload) = self.view.settled_block(self.next_block - 1)? else {
            return None;
        };
        Some((frame, payload))
    }

    /// Whether the head is the last record of the loaded block and another
    /// block follows it.
    pub(super) fn head_ends_block(&self) -> bool {
        self.head.is_some()
            && self.next_block < self.view.table.len()
            && self
                .loaded
                .is_some_and(|block| self.workspace.position.offset() >= block.entries_len)
    }

    /// Consumes the head without decoding further, so that the next block
    /// stays undecoded until [`fill_head`](Self::fill_head) or
    /// [`skip_block`](Self::skip_block).
    pub(super) fn consume_head(&mut self) {
        self.head = None;
    }

    /// The block the cursor reads next, once the loaded one is consumed.
    pub(super) fn next_block(&self) -> usize {
        self.next_block
    }

    /// Passes over the next block without decoding it. The cursor must hold
    /// no head and have consumed its loaded block.
    pub(super) fn skip_block(&mut self) {
        debug_assert!(self.head.is_none());
        self.loaded = None;
        self.workspace.position.reset();
        self.next_block += 1;
    }

    pub(super) fn block_max(
        &mut self,
        out: &mut Vec<u8>,
        keys: Option<KeyVisitor<'_>>,
    ) -> Result<(), CorruptRun> {
        // Loading the next frame overwrites the previous frame's scratch.
        // A declined copy must resume by loading the next frame again.
        self.loaded = None;
        self.workspace.position.reset();
        self.view
            .exact_block_max(self.next_block, self.workspace, out, keys)
    }

    pub(super) fn view(&self) -> RunView<'a> {
        self.view
    }

    /// Returns the held head, if any, once its value is
    /// [loaded](Self::load_value).
    pub(super) fn head_record(&self) -> Option<Record<'_>> {
        self.head.map(|head| self.record_of(head))
    }

    /// Rebuilds a head as a record. A head belongs to the loaded block.
    fn record_of(&self, head: Head) -> Record<'_> {
        let block = self
            .loaded
            .expect("a head is decoded from the loaded block");
        let workspace = &*self.workspace;
        let bytes = loaded_bytes(&workspace.scratch, &block.frame);
        let value = if head.tombstone {
            Value::Tombstone
        } else {
            assert!(!block.keys_only, "a value is loaded before it is read");
            Value::Bytes(workspace.position.value_bytes(bytes))
        };
        Record {
            key: workspace.position.key(),
            seq: head.seq,
            value,
        }
    }

    /// Returns the block holding the next record, decoding blocks as needed.
    fn block_with_records(&mut self) -> Result<Option<LoadedBlock<'a>>, CorruptRun> {
        if self.next_block == 0
            && let Some(range) = self.view.slice.filter(|r| r.min > self.view.min_key)
        {
            self.position_at(range.min)?;
        }
        loop {
            if let Some(block) = self.loaded {
                if self.workspace.position.offset() < block.entries_len {
                    return Ok(Some(block));
                }
                self.loaded = None;
                self.workspace.position.reset();
            }
            if self.next_block >= self.view.table.len() {
                return Ok(None);
            }
            self.load_block(self.next_block)?;
        }
    }

    /// Decodes block `index`, or its keys alone for a filtered run unless a
    /// value is expected of it, and makes it the one being walked. The
    /// previous block is forgotten first, because decoding overwrites it.
    fn load_block(&mut self, index: usize) -> Result<LoadedBlock<'a>, CorruptRun> {
        self.loaded = None;
        let frame = self.view.frame(index)?;
        #[cfg(feature = "diagnostics")]
        observer::record(
            self.view.storage_id,
            index,
            frame.decoded_len,
            frame.stored.len(),
            frame.codec != Codec::None,
        );
        let keys_only = frame.layout.is_split() && !self.expects_values && self.view.filtered;
        let view = self.workspace.open(&frame, keys_only)?;
        let block = LoadedBlock {
            frame,
            layout: view.layout(),
            entries_len: view.entries_len(),
            keys_only,
        };
        self.expects_values = false;
        self.next_block = index + 1;
        self.loaded = Some(block);
        Ok(block)
    }
}

/// Constant-time access to run bytes whose validity is already established.
///
/// [`open`](Self::open) checks only the footer and the ends of the index.
///
/// # Trust contract
///
/// Reads are memory safe, panic free and bounded by the run length and
/// [`MAX_BLOCK_LEN`](crate::block::MAX_BLOCK_LEN) on every input, and report
/// any malformed footer, table entry, frame or record they touch as
/// [`CorruptRun`]. Compressed frames are checksummed before they are decoded.
///
/// Reads cannot see what they do not touch: on invalid bytes, such as an index
/// key that disagrees with its block or blocks in the wrong order, a read may
/// return a wrong answer instead of an error.
///
/// A correct answer therefore requires bytes known to be a valid run: built by
/// [`RunBuilder`](super::RunBuilder), or accepted once by recovery, and
/// unchanged since. A checksum can show bytes are unchanged. It cannot show
/// that whoever wrote them produced a valid run.
///
/// Views borrow the run's immutable prepared dictionary for each decode.
#[derive(Clone, Copy, Debug)]
pub struct RunView<'a> {
    /// Zero for borrowed validation views, which cannot populate a memo.
    cache_id: u64,
    residency: Option<&'a Residency>,
    /// Whether a key filter has let through the keys looked up here, so that
    /// nearly all of them are present.
    filtered: bool,
    pub(crate) dictionary_id: u64,
    pub(crate) dictionary: Option<&'a SharedDictionary>,
    frames: Region<'a>,
    table: &'a [[u8; TABLE_ENTRY_LEN]],
    keys: &'a [u8],
    min_key: &'a [u8],
    record_count: usize,
    seq_override: Option<u64>,
    // Raw borrowed views used during validation allocate nothing. Owned runs
    // attach their once-built heads to every view used for reads.
    restart_heads: Option<&'a [u64]>,
    // Owned runs attach the largest block length found when they were built
    // or validated.
    largest_block: Option<usize>,
    // Owned runs attach their settled block counts.
    settled: Option<&'a SettledCounts>,
    slice: Option<KeyRange<'a>>,
    #[cfg(feature = "diagnostics")]
    storage_id: usize,
}

impl<'a> RunView<'a> {
    /// Checks the footer and the index ends without allocating or decoding.
    pub fn open(bytes: &'a [u8]) -> Result<Self, CorruptRun> {
        Self::open_parts(bytes, None)
    }

    pub(super) fn open_segmented(data: &'a Segmented) -> Result<Self, CorruptRun> {
        Self::open_parts(&data.tail, Some(data))
    }

    fn open_parts(bytes: &'a [u8], physical: Option<&'a Segmented>) -> Result<Self, CorruptRun> {
        let Some((body, footer)) = bytes.split_last_chunk::<FOOTER_LEN>() else {
            return Err(corrupt(0, RunCorruption::Truncated));
        };
        let offset = body.len() + physical.map_or(0, |p| p.frames_len);
        if read_u32(footer, 44) != MAGIC {
            return Err(corrupt(offset, RunCorruption::InvalidMagic));
        }
        if read_u32(footer, 40) != FORMAT_VERSION {
            return Err(corrupt(offset, RunCorruption::UnsupportedVersion));
        }
        let invalid = corrupt(offset, RunCorruption::InvalidFooter);
        if offset.saturating_add(FOOTER_LEN) > u32::MAX as usize {
            return Err(invalid);
        }
        let record_count = usize::try_from(read_u64(footer, 8)).map_err(|_| invalid)?;
        let index_offset = usize::try_from(read_u64(footer, 0)).map_err(|_| invalid)?;
        let dictionary_id = read_u64(footer, 24);
        if read_u32(footer, 32) != 0 {
            return Err(invalid);
        }
        let (frames, index) = if let Some(data) = physical {
            if index_offset != data.frames_len {
                return Err(invalid);
            }
            (Region::Frames(data), body)
        } else {
            let (frames, index) = body.split_at_checked(index_offset).ok_or(invalid)?;
            (Region::Contiguous(frames), index)
        };
        let table_len = (read_u32(footer, 16) as usize)
            .checked_mul(TABLE_ENTRY_LEN)
            .ok_or(invalid)?;
        let (table, keys) = index.split_at_checked(table_len).ok_or(invalid)?;
        let min_key = Some(read_u32(footer, 20) as usize)
            .filter(|&n| n <= MAX_KEY_LEN)
            .and_then(|n| keys.get(..n))
            .ok_or(invalid)?;
        let view = Self {
            cache_id: 0,
            residency: None,
            filtered: false,
            dictionary_id,
            dictionary: None,
            frames,
            table: table.as_chunks().0,
            keys,
            min_key,
            record_count,
            seq_override: None,
            restart_heads: None,
            largest_block: None,
            settled: None,
            slice: None,
            #[cfg(feature = "diagnostics")]
            storage_id: 0,
        };
        match (view.table.first(), view.table.last()) {
            (Some(&first), Some(&last)) => {
                if frame_offset(first) != 0 {
                    return Err(view.invalid_index(0));
                }
                if key_end(last) != keys.len() {
                    return Err(view.invalid_index(view.table.len() - 1));
                }
                if view.last_key(0)?.cmp(min_key).is_lt() {
                    return Err(view.invalid_key_range());
                }
            }
            _ if frames.is_empty() && keys.is_empty() && record_count == 0 => {}
            _ => return Err(invalid),
        }
        Ok(view)
    }

    /// Decodes a block's keys and walks its final restart interval to recover
    /// its exact maximum, or every record if `keys` is given, which sees each
    /// key in order.
    pub(super) fn exact_block_max(
        self,
        block: usize,
        workspace: &mut ReadWorkspace,
        out: &mut Vec<u8>,
        mut keys: Option<KeyVisitor<'_>>,
    ) -> Result<(), CorruptRun> {
        let mut position = std::mem::take(&mut workspace.position);
        let result = (|| {
            let frame = self.frame(block)?;
            let view = workspace.open(&frame, frame.layout.is_split())?;
            let count = view.entries_len();
            if count == 0 {
                return Err(frame.error(RunCorruption::EmptyBlock));
            }
            let restart = if keys.is_some() {
                0
            } else {
                (count - 1) / RESTART_INTERVAL
            };
            position
                .seek_restart(view, restart)
                .map_err(|e| frame.block_error(e))?;
            while let Some(key) = position.next_key(view).map_err(|e| frame.block_error(e))? {
                if let Some(keys) = keys.as_mut() {
                    keys(key);
                }
                out.clear();
                out.extend_from_slice(key);
            }
            Ok(())
        })();
        position.reset();
        workspace.position = position;
        result
    }

    /// Returns the number of stored records, as declared by the footer.
    #[cfg_attr(not(feature = "diagnostics"), allow(dead_code))]
    pub fn len(self) -> usize {
        self.record_count
    }

    /// Compressed frame bytes, excluding dictionaries and the index.
    pub(super) fn frame_bytes(self) -> usize {
        self.frames.len()
    }

    pub(super) fn block_bytes(self, block: usize) -> usize {
        let end = self
            .table
            .get(block + 1)
            .map_or(self.frames.len(), |entry| frame_offset(*entry));
        end.saturating_sub(frame_offset(self.table[block]))
    }

    /// Returns the number of blocks.
    pub fn block_count(self) -> usize {
        self.table.len()
    }

    /// Returns the number of segments.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn segment_count(self) -> usize {
        0
    }

    /// The `(records, payload_bytes)` of `block` if every record has
    /// sequence 0 and a value, or `None`. Views of borrowed bytes report
    /// `None` for every block.
    pub(super) fn settled_block(self, block: usize) -> Option<(usize, usize)> {
        self.settled.and_then(|counts| counts.block(block))
    }

    /// Whether whole blocks of this view may be copied into a merge's
    /// output: it shows the whole run with its stored sequences, and some
    /// block is settled.
    pub(super) fn copies_forward(self) -> bool {
        self.settled.is_some() && self.slice.is_none() && self.seq_override.is_none_or(|s| s == 0)
    }

    /// The user key of the first record, or empty for an empty run.
    pub(super) fn min_key(self) -> &'a [u8] {
        self.min_key
    }

    /// Returns the decoded length of the largest block, which is the most a
    /// reader of this run must hold for one block. A view of a [`Run`] reads
    /// the length recorded when the run was built or validated; a view of
    /// borrowed bytes checks every frame header without decoding.
    pub fn largest_block_len(self) -> Result<usize, CorruptRun> {
        if let Some(largest) = self.largest_block {
            return Ok(largest);
        }
        (0..self.table.len()).try_fold(0, |largest, block| {
            Ok(largest.max(self.frame(block)?.decoded_len))
        })
    }

    /// Returns the bytes used by the table and key area.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn index_len(self) -> usize {
        size_of_val(self.table) + self.keys.len()
    }

    /// Returns the smallest and largest user keys, or `None` for an empty run.
    /// Decodes nothing.
    pub fn key_range(self) -> Result<Option<KeyRange<'a>>, CorruptRun> {
        if let Some(range) = self.slice {
            return Ok(Some(range));
        }
        let Some(last) = self.table.len().checked_sub(1) else {
            return Ok(None);
        };
        Ok(Some(KeyRange {
            min: self.min_key,
            max: self.unshared_key(last)?,
        }))
    }

    /// Returns whether every key sorts above all keys with `prefix`.
    ///
    /// Keys with a prefix are contiguous. A key above the prefix that does not
    /// start with it is above that whole interval, which needs no successor
    /// of the prefix, so a prefix of `0xFF` bytes needs no special case.
    fn min_above_prefix(self, prefix: &[u8]) -> bool {
        let min = self.slice.map_or(self.min_key, |r| r.min);
        !self.table.is_empty() && min > prefix && !min.starts_with(prefix)
    }

    /// Returns the index of the only block that can contain `target`, or
    /// `None` if `target` sorts after every key in the run.
    ///
    /// This is the first block whose upper separator is at or above `target`.
    /// An earlier block ends below `target`, so it cannot hold the key, and
    /// any later block holds only older versions.
    pub fn locate(self, target: &[u8]) -> Result<Option<usize>, CorruptRun> {
        // Find the first restart key >= target. Its preceding interval may
        // already hold the key, including versions spanning restart points.
        let restarts = self.table.len().div_ceil(RESTART_INTERVAL);
        let target_head = head(target);
        let (mut low, mut high) = (0, restarts);
        while low < high {
            let middle = low + (high - low) / 2;
            let before = match self.restart_heads {
                Some(heads) if heads[middle] != target_head => heads[middle] < target_head,
                _ => self.unshared_key(middle * RESTART_INTERVAL)? < target,
            };
            if before {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let start = low.saturating_sub(1) * RESTART_INTERVAL;
        let end = (low * RESTART_INTERVAL).min(self.table.len());
        // Track the common prefix length with `target` while keys stay below
        // it, just as `BlockView::get` does: any entry sharing more bytes than
        // `matched` keeps the earlier byte that was already below `target`.
        let mut prev_len = 0usize;
        let mut matched = 0usize;
        for block in start..end {
            let (shared, suffix) = self.index_entry(block)?;
            let len = shared
                .checked_add(suffix.len())
                .ok_or(self.invalid_index(block))?;
            if shared > prev_len || len > MAX_KEY_LEN {
                return Err(self.invalid_index(block));
            }
            prev_len = len;
            if shared > matched {
                continue;
            }
            let target_rest = &target[shared..];
            let common = common_prefix_len(suffix, target_rest);
            matched = shared + common;
            if suffix.get(common) >= target_rest.get(common) {
                return Ok(Some(block));
            }
        }
        Ok((low < restarts).then_some(low * RESTART_INTERVAL))
    }

    /// Returns the newest version of `target`, which may be a tombstone, or
    /// `None` if the run has no record for that key.
    ///
    /// Decodes at most one block and never walks it, and none for a key
    /// outside the run's range, so damage in such a run is not noticed by this
    /// lookup. Once the workspace has grown to the largest block read, this
    /// performs no heap allocation.
    #[cfg(test)]
    pub fn get<'r>(
        self,
        target: &[u8],
        workspace: &'r mut ReadWorkspace,
    ) -> Result<Option<Version<'r>>, CorruptRun>
    where
        'a: 'r,
    {
        let ReadWorkspace {
            scratch,
            gathered,
            decompressor,
            blocks_loaded,
            values_loaded,
            decoded_bytes,
            #[cfg(feature = "diagnostics")]
            crc_bytes,
            ..
        } = workspace;
        let mut slot = DecodeSlot {
            owned: std::mem::take(scratch),
            shared: None,
        };
        let result = self.find_located(
            target,
            &mut slot,
            gathered,
            &mut None,
            false,
            None,
            decompressor,
            blocks_loaded,
            values_loaded,
            decoded_bytes,
            #[cfg(feature = "diagnostics")]
            0,
            #[cfg(feature = "diagnostics")]
            crc_bytes,
        );
        *scratch = std::mem::take(slot.scratch());
        let Some((seq, located)) = result? else {
            return Ok(None);
        };
        let value = match located {
            Located::Tombstone => Value::Tombstone,
            Located::Stored(bytes) => Value::Bytes(bytes),
            Located::Decoded(start, end) => Value::Bytes(&scratch[start..end]),
            Located::Gathered(len) => Value::Bytes(gathered.as_slice(usize::from(len))),
        };
        Ok(Some(Version { seq, value }))
    }

    /// Probes sorted indices, loading each candidate block once. Callbacks
    /// borrow a block only until the next callback or decode.
    pub(crate) fn get_many<K: AsRef<[u8]>>(
        self,
        keys: &[K],
        indices: &[usize],
        workspace: &mut ReadWorkspace,
        mut found: impl FnMut(usize, Option<Version<'_>>),
    ) -> Result<(), CorruptRun> {
        let mut next = 0;
        while next < indices.len() {
            let key = keys[indices[next]].as_ref();
            if key < self.min_key || self.slice.is_some_and(|r| key < r.min || key > r.max) {
                found(indices[next], None);
                next += 1;
                continue;
            }
            let Some(block) = self.locate(key)? else {
                break;
            };
            let last = self.last_key(block)?;
            let start = next;
            while next < indices.len() && !last.cmp(keys[indices[next]].as_ref()).is_lt() {
                next += 1;
            }
            let frame = self.frame(block)?;
            #[cfg(feature = "diagnostics")]
            observer::record(
                self.storage_id,
                block,
                frame.decoded_len,
                frame.stored.len(),
                frame.codec != Codec::None,
            );
            let keys_only = workspace.absent_streak >= ABSENT_STREAK
                && !self.filtered
                && frame.layout.is_split();
            let mut gathered = PlaneBuffer::default();
            let mut absent = true;
            if !keys_only {
                let view = workspace.open(&frame, false)?;
                for &index in &indices[start..next] {
                    let key = keys[index].as_ref();
                    if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                        found(index, None);
                        continue;
                    }
                    let version = view
                        .get(key, &mut gathered)
                        .map_err(|error| frame.block_error(error))?;
                    absent &= version.is_none();
                    found(index, version.map(|version| self.effective(version)));
                }
            } else {
                let layout = workspace.open(&frame, true)?.layout();
                let bytes = loaded_bytes(&workspace.scratch, &frame);
                let view = layout.view(bytes);
                let probes = &indices[start..next];
                let mut upgrade = None;
                for (offset, &index) in probes.iter().enumerate() {
                    let key = keys[index].as_ref();
                    if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                        found(index, None);
                        continue;
                    }
                    match view.locate(key).map_err(|error| frame.block_error(error))? {
                        None => found(index, None),
                        Some((seq, LocatedValue::Tombstone)) => {
                            absent = false;
                            found(
                                index,
                                Some(self.effective(Version {
                                    seq,
                                    value: Value::Tombstone,
                                })),
                            );
                        }
                        Some((seq, value)) => {
                            absent = false;
                            let located = match value {
                                LocatedValue::Bytes(value) => {
                                    let range =
                                        subslice(bytes, value).expect("a value lies in its block");
                                    Ok(range)
                                }
                                LocatedValue::Planed(at) => Err(at),
                                LocatedValue::Tombstone => unreachable!(),
                            };
                            upgrade = Some((offset, index, seq, located));
                            break;
                        }
                    }
                }
                if let Some((offset, index, seq, located)) = upgrade {
                    workspace.load_values(&frame)?;
                    let bytes = loaded_bytes(&workspace.scratch, &frame);
                    let view = layout.view(bytes);
                    let value = match located {
                        Ok(range) => Value::Bytes(&bytes[range]),
                        Err(at) => {
                            let len = view.gather_plane(at, &mut gathered);
                            Value::Bytes(gathered.as_slice(len))
                        }
                    };
                    found(index, Some(self.effective(Version { seq, value })));
                    for &index in &probes[offset + 1..] {
                        let key = keys[index].as_ref();
                        if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                            found(index, None);
                            continue;
                        }
                        let version = view
                            .get(key, &mut gathered)
                            .map_err(|error| frame.block_error(error))?;
                        found(index, version.map(|version| self.effective(version)));
                    }
                }
            }
            if !self.filtered {
                if absent {
                    workspace.absent_streak = workspace.absent_streak.saturating_add(1);
                } else {
                    workspace.absent_streak = 0;
                }
            }
        }
        Ok(())
    }

    /// Point lookup returning a value located directly in the run (for
    /// uncompressed frames) or at an offset inside `scratch` (for compressed
    /// frames), without scanning physical pieces.
    #[allow(clippy::too_many_arguments)]
    fn find_located(
        self,
        target: &[u8],
        scratch: &mut DecodeSlot,
        gathered: &mut PlaneBuffer,
        memo: &mut Option<Memo>,
        expects_absent: bool,
        cache: Option<&BlockCache>,
        decompressor: &mut Decompressor,
        blocks_loaded: &mut u64,
        values_loaded: &mut u64,
        decoded_bytes: &mut u64,
        #[cfg(feature = "diagnostics")] buffer: usize,
        #[cfg(feature = "diagnostics")] crc_bytes: &mut u64,
    ) -> Result<Option<(u64, Located<'a>)>, CorruptRun> {
        if target < self.min_key || self.slice.is_some_and(|r| target < r.min || target > r.max) {
            return Ok(None);
        }
        let Some(block) = self.locate(target)? else {
            return Ok(None);
        };
        let frame = self.frame(block)?;
        let whole = Memo {
            cache_id: self.cache_id,
            block,
            keys_only: false,
        };
        let mut held = memo.filter(|memo| {
            self.cache_id != 0 && (memo.cache_id, memo.block) == (self.cache_id, block)
        });
        // Uncompressed values borrow from the run, so only decoded blocks
        // are shared.
        let cache = cache.filter(|cache| {
            self.cache_id != 0 && frame.codec != Codec::None && cache.admits(frame.decoded_len)
        });
        let mut admit = None;
        if held.is_none() {
            // A failed decode must never leave an identity for overwritten bytes.
            *memo = None;
            match cache.map(|cache| (cache, cache.get(self.cache_id, block))) {
                Some((_, Probe::Hit(shared))) => {
                    scratch.share(shared);
                    *memo = Some(whole);
                    held = Some(whole);
                }
                Some((cache, Probe::Admit)) => admit = Some(cache),
                Some((_, Probe::Miss)) | None => {}
            }
        }
        #[cfg(feature = "diagnostics")]
        LOOKUP_SINK.with(|s| {
            if let Some(sink) = &mut *s.borrow_mut() {
                sink(LookupBlock {
                    cache_id: self.cache_id,
                    block,
                    decoded_bytes: frame.decoded_len,
                    compressed: frame.codec != Codec::None,
                    buffer,
                    memo_hit: held.is_some(),
                });
            }
        });
        if held.is_none() {
            *blocks_loaded += 1;
            #[cfg(feature = "diagnostics")]
            observer::record(
                self.storage_id,
                block,
                frame.decoded_len,
                frame.stored.len(),
                frame.codec != Codec::None,
            );
        }
        if frame.codec == Codec::None {
            *decoded_bytes += frame.decoded_len as u64;
            *values_loaded += 1;
            let view = BlockView::open(frame.stored).map_err(|error| frame.block_error(error))?;
            let found = view
                .locate(target)
                .map_err(|error| frame.block_error(error))?;
            return Ok(found.map(|(seq, value)| {
                let seq = self.seq_override.unwrap_or(seq);
                let located = match value {
                    LocatedValue::Tombstone => Located::Tombstone,
                    LocatedValue::Bytes(bytes) => Located::Stored(bytes),
                    LocatedValue::Planed(index) => {
                        let len = view.gather_plane(index, gathered);
                        Located::Gathered(len as u8)
                    }
                };
                (seq, located)
            }));
        }
        let mut load = |scratch: &mut DecodeSlot, keys_only: bool, verified: bool| {
            // A shared block is let go before anything can fail.
            let bytes = scratch.scratch();
            if !verified {
                #[cfg(feature = "diagnostics")]
                {
                    *crc_bytes += 8 + frame.stored.len() as u64;
                }
                frame.verify_checksum()?;
            }
            let decoded = decode(&frame, keys_only, bytes, decompressor)?;
            *decoded_bytes += decoded as u64;
            *values_loaded += u64::from(!keys_only);
            Ok::<_, CorruptRun>(decoded)
        };
        let retained = self.cache_id != 0 && frame.decoded_len <= super::RETAINED_BUFFER_BYTES;
        let mut decoded = frame.decoded_len;
        let keys_only = match held {
            Some(memo) => memo.keys_only,
            None => {
                // A filter's answer is nearly always right, and the cache
                // takes whole blocks.
                let keys_only =
                    expects_absent && !self.filtered && admit.is_none() && frame.layout.is_split();
                decoded = load(scratch, keys_only, false)?;
                if let Some(cache) = admit {
                    cache.admit_run(
                        self.cache_id,
                        block,
                        &scratch.bytes()[..frame.decoded_len],
                        self.residency.expect("an owned view has residency"),
                        self.block_count(),
                    );
                }
                keys_only
            }
        };
        let bytes = &scratch.bytes()[..frame.decoded_len];
        let view = open_decoded(&frame, bytes, decoded)?;
        // Only now is it known that the keys decoded are all of them.
        if held.is_none() {
            *memo = retained.then_some(Memo { keys_only, ..whole });
        }
        let Some((seq, value)) = view
            .locate(target)
            .map_err(|error| frame.block_error(error))?
        else {
            return Ok(None);
        };
        let seq = self.seq_override.unwrap_or(seq);
        if !keys_only {
            let located = match value {
                LocatedValue::Tombstone => Located::Tombstone,
                LocatedValue::Bytes(value) => {
                    let range = subslice(bytes, value).expect("a value lies in its block");
                    Located::Decoded(range.start, range.end)
                }
                LocatedValue::Planed(index) => {
                    let len = view.gather_plane(index, gathered);
                    Located::Gathered(len as u8)
                }
            };
            return Ok(Some((seq, located)));
        }
        // Where the value lies does not depend on its bytes being there yet.
        let layout = view.layout();
        let located = match value {
            LocatedValue::Tombstone => return Ok(Some((seq, Located::Tombstone))),
            LocatedValue::Bytes(value) => {
                let range = subslice(bytes, value).expect("a value lies in its block");
                Ok(Located::Decoded(range.start, range.end))
            }
            LocatedValue::Planed(index) => Err(index),
        };
        *memo = None;
        load(scratch, false, held.is_none())?;
        *memo = retained.then_some(whole);
        let located = located.unwrap_or_else(|index| {
            let view = layout.view(&scratch.bytes()[..frame.decoded_len]);
            Located::Gathered(view.gather_plane(index, gathered) as u8)
        });
        Ok(Some((seq, located)))
    }

    fn effective(self, version: Version<'_>) -> Version<'_> {
        Version {
            seq: self.seq_override.unwrap_or(version.seq),
            ..version
        }
    }

    /// Returns a cursor positioned before the first record.
    pub fn cursor<'r>(self, workspace: &'r mut ReadWorkspace) -> RunCursor<'r>
    where
        'a: 'r,
    {
        workspace.position.reset();
        workspace.clear_bounds();
        RunCursor {
            view: self,
            workspace,
            next_block: 0,
            loaded: None,
            failure: None,
            head: None,
            expects_values: true,
        }
    }

    /// Returns a block's index key. `block` must be below the block count.
    pub(super) fn last_key(self, block: usize) -> Result<IndexKey<'a>, CorruptRun> {
        let mut key = IndexKey::new();
        for at in block / RESTART_INTERVAL * RESTART_INTERVAL..=block {
            self.append_index_key(at, &mut key)?;
        }
        Ok(key)
    }

    fn index_entry(self, block: usize) -> Result<(usize, &'a [u8]), CorruptRun> {
        let entry = self.table.get(block).ok_or(self.invalid_index(block))?;
        let start = block
            .checked_sub(1)
            .map_or(self.min_key.len(), |previous| key_end(self.table[previous]));
        let bytes = self
            .keys
            .get(start..key_end(*entry))
            .ok_or(self.invalid_index(block))?;
        let (shared, suffix) = bytes
            .split_first_chunk::<2>()
            .ok_or(self.invalid_index(block))?;
        let shared = u16::from_le_bytes(*shared) as usize;
        if ((block.is_multiple_of(RESTART_INTERVAL) || block + 1 == self.table.len())
            && shared != 0)
            || suffix.len() > MAX_KEY_LEN
        {
            return Err(self.invalid_index(block));
        }
        Ok((shared, suffix))
    }
    fn unshared_key(self, block: usize) -> Result<&'a [u8], CorruptRun> {
        let (shared, suffix) = self.index_entry(block)?;
        if shared != 0 {
            return Err(self.invalid_index(block));
        }
        Ok(suffix)
    }
    pub(super) fn append_index_key(
        self,
        block: usize,
        key: &mut IndexKey<'a>,
    ) -> Result<(), CorruptRun> {
        let (shared, suffix) = self.index_entry(block)?;
        key.append(shared, suffix).ok_or(self.invalid_index(block))
    }

    /// Finds a frame and checks its header. `block` must be below the block
    /// count.
    pub(super) fn frame(self, block: usize) -> Result<Frame<'a>, CorruptRun> {
        let start = frame_offset(self.table[block]);
        let end = self
            .table
            .get(block + 1)
            .map_or(self.frames.len(), |&next| frame_offset(next));
        let (header, stored) = self
            .frames
            .get(start..end)
            .and_then(<[u8]>::split_first_chunk::<{ frame::HEADER_LEN }>)
            .ok_or(self.invalid_index(block))?;
        let mut frame = Frame::parse(start, header, stored)?;
        if frame.codec == Codec::Zstd {
            if self.dictionary_id != self.dictionary.map_or(0, |d| d.id) {
                return Err(corrupt(0, RunCorruption::MissingDictionary));
            }
            frame.dictionary = self.dictionary;
        }
        Ok(frame)
    }

    fn table_offset(self) -> usize {
        self.frames.len()
    }

    fn invalid_key_range(self) -> CorruptRun {
        corrupt(
            self.table_offset() + size_of_val(self.table),
            RunCorruption::InvalidKeyRange,
        )
    }

    fn invalid_index(self, block: usize) -> CorruptRun {
        corrupt(
            self.table_offset() + block * TABLE_ENTRY_LEN,
            RunCorruption::InvalidIndex,
        )
    }
}

fn corrupt(offset: usize, kind: RunCorruption) -> CorruptRun {
    CorruptRun { offset, kind }
}

/// An offset too large for `usize` becomes one that no slice can satisfy.
fn frame_offset(entry: [u8; TABLE_ENTRY_LEN]) -> usize {
    read_u32(&entry, 0) as usize
}

fn key_end(entry: [u8; TABLE_ENTRY_LEN]) -> usize {
    read_u32(&entry, 4) as usize
}

/// Checks every invariant in the module documentation.
///
/// Frames tile the frame region because the first starts at 0, each ends where
/// the next starts and each must hold its header. The key area is tiled the
/// same way, and matching every index key against its block completes the
/// index checks.
///
/// Requires the matching validated dictionary before decoding any frame.
fn validate(
    bytes: &[u8],
    filter: Option<&KeyFilter>,
    prefix_filter: Option<(&KeyFilter, crate::PrefixFilter, u64)>,
    dictionary: Option<&SharedDictionary>,
) -> Result<(Seqs, bool, BlockSizes), CorruptRun> {
    let view = RunView {
        dictionary,
        ..RunView::open(bytes)?
    };
    if view.dictionary_id != dictionary.map_or(0, |d| d.id) {
        return Err(corrupt(0, RunCorruption::MissingDictionary));
    }
    let footer_at = bytes.len() - FOOTER_LEN;
    let expected = u32::from_le_bytes(bytes[footer_at + 36..footer_at + 40].try_into().unwrap());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&view.dictionary_id.to_le_bytes());
    crc.update(&bytes[view.table_offset()..footer_at]);
    if crc.finalize() != expected {
        return Err(corrupt(
            view.table_offset(),
            RunCorruption::ChecksumMismatch,
        ));
    }
    let mut workspace = ReadWorkspace::new();
    let mut walk = RecordWalk::default();
    let mut sizes = BlockSizes::default();
    let mut settled = Vec::with_capacity(view.table.len());
    let mut index_key = IndexKey::new();
    let mut previous_last = Vec::new();
    let mut prefix_changes =
        prefix_filter.and_then(|(_, rule, _)| PrefixChanges::for_validation(rule));
    for block in 0..view.table.len() {
        let frame = view.frame(block)?;
        sizes.largest_block = sizes.largest_block.max(frame.decoded_len);
        sizes.sample_weight += frame.decoded_len.min(super::SAMPLE_CHUNK) as u64;
        sizes.raw_block_bytes += frame.decoded_len as u64;
        // Decoding verifies compressed frames.
        if frame.codec == Codec::None {
            frame.verify_checksum()?;
        }
        if frame.layout.is_split() {
            workspace.open(&frame, true)?;
        }
        let decoded = workspace.load(&frame)?;

        let records_before = walk.record_count;
        let payload_before = walk.payload_bytes;
        let mut first_in_run = block == 0;
        let mut min_key_mismatch = false;
        let mut filter_mismatch = false;
        let mut last_hashed: Option<u64> = None;
        if let Some(changes) = &mut prefix_changes {
            changes.reset();
        }
        previous_last.clone_from(&walk.key);
        let mut first_in_block = true;
        let mut separator_mismatch = false;
        walk.validate_block_with(decoded, |key| {
            if first_in_block && block > 0 {
                let order = index_key.cmp(key);
                separator_mismatch = order.is_gt() || (order.is_eq() && previous_last != key);
            }
            first_in_block = false;
            if first_in_run {
                first_in_run = false;
                min_key_mismatch = key != view.min_key;
            }
            if !filter_mismatch && let Some(filter) = filter {
                let hash = super::filter::hash(key);
                if last_hashed != Some(hash) {
                    if !filter.may_contain(hash) {
                        filter_mismatch = true;
                    } else {
                        last_hashed = Some(hash);
                    }
                }
            }
            if !filter_mismatch
                && let Some((filter, _, levels)) = prefix_filter
                && let Some(changes) = &mut prefix_changes
            {
                changes.for_each_new(key, |entry| {
                    if !filter_mismatch
                        && (levels == 0 || (levels & (1u64 << entry.level())) != 0)
                        && !filter.may_contain(entry.hash())
                    {
                        filter_mismatch = true;
                    }
                });
            }
        })
        .map_err(|error| frame.block_error(error))?;
        if walk.record_count == records_before {
            return Err(frame.error(RunCorruption::EmptyBlock));
        }
        if min_key_mismatch {
            return Err(view.invalid_key_range());
        }
        if filter_mismatch {
            return Err(corrupt(bytes.len(), RunCorruption::InvalidFilter));
        }
        settled.push(if walk.block_settled {
            (
                u32::try_from(walk.record_count - records_before).unwrap_or(u32::MAX),
                walk.payload_bytes - payload_before,
            )
        } else {
            (0, 0)
        });
        view.append_index_key(block, &mut index_key)?;
        let order = index_key.cmp(&walk.key);
        if separator_mismatch
            || order.is_lt()
            || (block + 1 == view.block_count() && !order.is_eq())
        {
            return Err(view.invalid_index(block));
        }
    }
    if walk.record_count != view.record_count {
        return Err(corrupt(
            bytes.len() - FOOTER_LEN,
            RunCorruption::RecordCountMismatch,
        ));
    }
    let seqs = Seqs {
        min: walk.min_seq,
        max: walk.max_seq,
    };
    sizes.logical_len = walk.payload_bytes.saturating_add(
        walk.record_count
            .saturating_mul(super::RECORD_INPUT_OVERHEAD),
    );
    sizes.payload_bytes = walk.payload_bytes;
    sizes.settled = SettledCounts::from_blocks(&settled);
    Ok((seqs, walk.reclaimable, sizes))
}

#[cfg(test)]
#[path = "tests/storage.rs"]
mod storage_tests;

/// One stored segment, for offline recompression.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Debug)]
pub struct SegmentSample {
    /// The raw-content dictionary stored for the segment.
    pub dictionary: Vec<u8>,
    /// Raw length predicted from the first stored block at the default target.
    pub hint: usize,
    /// Decoded blocks, in order.
    pub blocks: Vec<Vec<u8>>,
    /// Magicless Zstandard frames in the same order as the decoded blocks,
    /// with the headers their stored payloads imply.
    pub frames: Vec<Vec<u8>>,
    /// Dictionary-free encoding of the first block, for diagnostic comparisons.
    pub probe: Vec<u8>,
}

/// Observed first-block ratio and an independent dictionary-free comparison.
#[cfg(feature = "diagnostics")]
fn segment_observation(blocks: &[Vec<u8>], frames: &[Vec<u8>]) -> (usize, Vec<u8>) {
    let raw = &blocks[0];
    let hint = super::TARGET_BLOCK_COMPRESSED.saturating_mul(raw.len())
        / (frames[0].len() + frame::HEADER_LEN);
    let mut encoder = super::codec::Compressor::new(Codec::Zstd);
    encoder.begin_segment(raw.len());
    let mut comparison = Vec::new();
    encoder.compress(raw, &mut comparison);
    (hint.clamp(1, super::RAW_BLOCK_CAP), comparison)
}

/// Stored bytes of one run by component, and its raw block bytes.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RunMemory {
    pub records: usize,
    pub raw: usize,
    pub frames: usize,
    pub dictionaries: usize,
    pub segment_table: usize,
    pub index: usize,
    pub filters: usize,
    pub prefix_filters: usize,
    pub footer: usize,
    pub physical: usize,
}

#[cfg(feature = "diagnostics")]
impl<B: AsRef<[u8]>> Run<B> {
    /// Raw bytes of every stored block, from frame headers.
    pub(crate) fn raw_len(&self) -> usize {
        let view = self.view();
        (0..view.block_count())
            .map(|block| view.frame(block).expect(VALIDATED).decoded_len)
            .sum()
    }
    /// Raw bytes of the blocks a merge of this view decodes, from frame
    /// headers: every block, or for a bounded view only the blocks from the
    /// one holding its first key through the last holding its final key.
    pub(crate) fn merged_raw_len(&self) -> usize {
        let view = self.view();
        let blocks = match self.slice() {
            None => 0..view.block_count(),
            Some((min, max)) => {
                let first = view.locate(min).expect(VALIDATED);
                let mut last = view.locate(max).expect(VALIDATED);
                // Older versions of the final key may continue in later blocks.
                while let Some(block) = last
                    && block + 1 < view.block_count()
                    && view.last_key(block).expect(VALIDATED).cmp(max).is_eq()
                {
                    last = Some(block + 1);
                }
                match (first, last) {
                    (Some(first), Some(last)) => first..last + 1,
                    (Some(first), None) => first..view.block_count(),
                    _ => 0..0,
                }
            }
        };
        blocks
            .map(|block| view.frame(block).expect(VALIDATED).decoded_len)
            .sum()
    }
    /// Each segment's raw blocks, its dictionary and the block-size hint its
    /// builder used, for segments `keep` accepts by their ordinal.
    pub(crate) fn segment_samples(
        &self,
        keep: &mut dyn FnMut() -> bool,
        out: &mut Vec<SegmentSample>,
    ) {
        let view = self.view();
        let mut workspace = ReadWorkspace::new();
        let mut block = 0;
        while block < view.block_count() {
            let first = view.frame(block).expect(VALIDATED);
            let mut end = block + 1;
            while end < view.block_count() {
                end += 1;
            }
            if first.codec == Codec::Zstd && keep() {
                let mut blocks = Vec::with_capacity(end - block);
                let mut frames = Vec::with_capacity(end - block);
                for at in block..end {
                    let frame = view.frame(at).expect(VALIDATED);
                    blocks.push(workspace.load(&frame).expect(VALIDATED).to_vec());
                    let mut rebuilt = Vec::new();
                    super::codec::rebuild_frame(
                        frame.layout,
                        frame.decoded_len,
                        frame.stored,
                        &mut rebuilt,
                    )
                    .expect(VALIDATED);
                    frames.push(rebuilt);
                }
                let (hint, probe) = segment_observation(&blocks, &frames);
                out.push(SegmentSample {
                    dictionary: first.dictionary.map_or_else(Vec::new, |d| d.bytes.to_vec()),
                    hint,
                    blocks,
                    frames,
                    probe,
                });
            }
            block = end;
        }
    }
    pub(crate) fn memory(&self) -> RunMemory {
        let view = self.view();
        RunMemory {
            records: view.len(),
            raw: self.raw_len(),
            frames: view.frame_bytes(),
            dictionaries: 0,
            segment_table: 0,
            index: self.index_bytes(),
            filters: self.filter_bytes(),
            prefix_filters: self.prefix_filter_bytes(),
            footer: FOOTER_LEN,
            physical: self.backing.data.held_bytes()
                + size_of_val(&self.backing.sample_weight)
                + size_of_val(&self.backing.raw_block_bytes)
                + size_of_val(&self.backing.cache_id),
        }
    }
}
