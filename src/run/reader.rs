//! Immutable run ownership, validation and sparse-index reads. Recovery
//! establishes format invariants once; checked reads decode only touched
//! frames and lend values through caller-owned reusable workspaces.

use std::fmt;
use std::ops::{Bound, Range};
use std::sync::Arc;
#[cfg(test)]
use std::sync::Weak;

use crate::block::{
    BlockLayout, BlockPosition, BlockView, Head, LocatedValue, MAX_KEY_LEN, RESTART_INTERVAL,
    Record, RecordWalk, Value, ValueBuffer, Version, common_prefix_len,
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

mod cursor;
mod decode;
#[cfg(feature = "diagnostics")]
mod diagnostics;
mod lookup;
mod recover;
mod view;

use cursor::EndBound;
pub use cursor::RunCursor;
pub(crate) use decode::ReadWorkspace;
use decode::{Decoder, loaded_bytes, open_decoded};
#[cfg(feature = "diagnostics")]
pub use diagnostics::{
    BlockDecode, LookupBlock, SegmentSample, with_block_observer, with_lookup_observer,
};
#[cfg(feature = "diagnostics")]
use diagnostics::{LOOKUP_SINK, observer};
#[cfg(test)]
pub(crate) use lookup::Found;
pub(crate) use lookup::LookupWorkspace;
pub(crate) use recover::PersistedFilters;
#[cfg(test)]
use recover::validate;

/// A valid run over any byte storage, such as `Vec<u8>`, `Arc<[u8]>` or
/// `&[u8]`. Built and recovered runs own pooled chunks plus an exact
/// index/footer buffer; the serialized format is the same.
///
/// Holding a `Run` is proof of validity: it comes from
/// [`RunBuilder::finish`](super::RunBuilder::finish) or from a full check by
/// [`recover_persisted`](Self::recover_persisted). Reads never repeat
/// that check. They still return errors, because a checksum mismatch in
/// memory is a detectable event and not a programming error. The storage must
/// keep returning the same bytes from `as_ref`.
///
/// The catalog keeps this handle for a whole packed file or a slice.
/// All slices share the same bytes, filter, index and checkpoint identity.
/// Each reader supplies its own workspace.
///
/// - Select by `key_range`, then `filter_matches` or `excludes_prefix`.
/// - Borrow a `view` for point and batch probes or start a `cursor` for scans.
/// - Use `separator` and `raw_through` for weighted cuts, `sample_weight` and
///   `sample_block` for training. A separator need not be a record key.
/// - Cut with `bounded` or use `within` for known endpoints. Counts and sizes
///   describe the physical file even when the visible interval is smaller.
/// - Save `chunks`, dictionary and filter data once per backing, plus `slice`
///   per handle. After recovery, `restore_slice` checks both endpoints.
#[derive(Clone, Debug)]
pub struct Run<B> {
    backing: Arc<RunBacking<B>>,
    /// Exact inclusive keys visible through this view, if restricted.
    slice: Option<Box<(Vec<u8>, Vec<u8>)>>,
    seqs: Seqs,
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

    /// A slice still holds the records outside its bounds. Passing it
    /// through a bottom fold would count the entire file again.
    pub(crate) fn reclaimable(&self) -> bool {
        self.reclaimable || self.slice.is_some()
    }

    /// Returns the largest sequence number of any record in the run, or 0
    /// if it has none. No record in the run is newer.
    pub fn max_seq(&self) -> u64 {
        self.seqs.max
    }

    /// Returns the smallest sequence number of any record in the run, or 0
    /// if it has none. No record in the run is older.
    #[cfg(test)]
    pub(crate) fn min_seq(&self) -> u64 {
        self.seqs.min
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

    /// Probe after catalog selection has checked the file bounds. A missing
    /// filter returns None and leaves the shared hash untouched.
    pub(crate) fn filter_matches(&self, hash: &mut Option<u64>, key: &[u8]) -> Option<bool> {
        self.filter()
            .map(|filter| filter.may_contain(*hash.get_or_insert_with(|| key_filter::hash(key))))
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

    /// Number of physical blocks, including any outside a slice.
    pub fn block_count(&self) -> usize {
        self.backing.layout.table_len / TABLE_ENTRY_LEN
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
    #[cfg(test)]
    pub(crate) fn excludes(&self, key: &[u8], hash: &mut Option<u64>) -> bool {
        let Some(range) = self.key_range() else {
            return true;
        };
        if key < range.min || key > range.max {
            return true;
        }
        self.filter_matches(hash, key) == Some(false)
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

    pub fn view(&self) -> RunView<'_> {
        RunView {
            cache_id: self.backing.cache_id,
            residency: Some(&self.backing.residency),
            filtered: self.backing.filter.is_some(),
            dictionary: self.backing.dictionary.as_deref(),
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
    ) -> Result<Option<Self>, CorruptRun> {
        let Some(range) = self.key_range() else {
            return Ok(None);
        };
        let lo = lo.map_or(range.min, |lo| lo.max(range.min));
        if lo > range.max || hi.is_some_and(|hi| lo >= hi) {
            return Ok(None);
        }
        let view = self.view();
        let first = if lo == range.min {
            range.min.to_vec()
        } else {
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
        let last = if let Some(hi) = hi.filter(|hi| *hi <= range.max) {
            // Index entries are separators, not keys, so the last key below
            // `hi` is found by walking from the block before `hi`'s.
            let block = view.locate(hi)?.expect("hi lies within the run");
            let mut cursor = view.cursor(workspace);
            cursor.load_block(block.saturating_sub(1))?;
            let mut last = first.clone();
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
            last
        } else {
            range.max.to_vec()
        };
        Ok(Some(self.within(first, last)))
    }

    /// A view of the same immutable bytes between two of its keys.
    pub(crate) fn within(&self, first: Vec<u8>, last: Vec<u8>) -> Self {
        Self {
            backing: Arc::clone(&self.backing),
            slice: Some(Box::new((first, last))),
            seqs: self.seqs,
            reclaimable: self.reclaimable,
        }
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
        let mut cursor = self.cursor(&mut workspace);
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

    /// The lifetime of physical storage, shared by all its bounded views.
    #[cfg(test)]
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

/// A run's smallest and largest user keys, bytewise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyRange<'a> {
    /// The user key of the run's first record.
    pub min: &'a [u8],
    /// The user key of the run's last record.
    pub max: &'a [u8],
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

fn corrupt(offset: usize, kind: RunCorruption) -> CorruptRun {
    CorruptRun { offset, kind }
}

/// An offset too large for `usize` becomes one that no slice can satisfy.
fn frame_offset(entry: [u8; TABLE_ENTRY_LEN]) -> usize {
    read_u32(&entry, 0) as usize
}

#[cfg(test)]
#[path = "tests/storage.rs"]
mod storage_tests;

fn key_end(entry: [u8; TABLE_ENTRY_LEN]) -> usize {
    read_u32(&entry, 4) as usize
}
