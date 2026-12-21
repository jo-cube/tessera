//! Sorted-run encoding with bounded raw buffers and adaptive block cuts.
//! A builder captures one immutable dictionary for its entire run.
//! Buffered blocks are re-cut using real compression observations; compatible
//! settled input frames can be copied with their checksums unchanged.

use super::OutputBudget;
use super::codec::{Codec, Compressor, Encoding, KeysPart, Layout, SPLIT_SHARE};
use super::dictionary::{SAMPLE_CHUNK, SharedDictionary};
use super::filter::{KeyHashes, PrefixEntry, PrefixHashes};
use super::frame::Frame;
use super::settled::SettledCounts;
use super::storage::{Packing, RunData};
use super::{
    CorruptRun, FOOTER_LEN, FORMAT_VERSION, MAGIC, MAX_BLOCK_SIZE, TABLE_ENTRY_LEN,
    TARGET_BLOCK_COMPRESSED, TARGET_BLOCK_LEN, frame, raw_block_cap,
    reader::{BlockSizes, Run, Seqs},
};
use crate::block::{
    BlockBuilder, BlockPosition, BlockView, BuildError, MAX_KEY_LEN, RESTART_INTERVAL, Value,
    common_prefix_len,
};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge, Ledger};
use std::fmt;
use std::sync::Arc;

/// Held metadata reserved beside each block's stored bytes: its share of
/// storage segments, settled counts and restart heads.
const BLOCK_HELD: usize = 64;
/// Reserved when a run's output is first limited: its footer and fixed
/// held fields.
const RUN_HELD: usize = FOOTER_LEN + 192;

/// The most a builder limited by an [`OutputBudget`] reserves for runs that
/// store `stored` bytes in `blocks` blocks and `runs` runs, with no key
/// longer than `key_len`.
///
/// A builder reserves each block's frame and index entry as appended (so
/// `stored` covers them), [`BLOCK_HELD`] per block, and per run [`RUN_HELD`],
/// its first key and, at finish, the growth of its last index entry to a
/// whole key: at most `2 × (key_len + 2)`. A caller that knows its output
/// only from its inputs estimates each argument; no input-relative bound
/// covers recompressed frames.
pub(crate) fn reservation_bound(
    stored: usize,
    blocks: usize,
    runs: usize,
    key_len: usize,
) -> usize {
    let key_len = key_len.min(MAX_KEY_LEN);
    let per_run = RUN_HELD + 2 * (key_len + 2);
    stored
        .saturating_add(blocks.saturating_mul(BLOCK_HELD))
        .saturating_add(runs.saturating_mul(per_run))
}

/// Encodes sorted records with bounded single-block buffering. Rejected records
/// leave the builder unchanged. A single oversized record is stored in its own
/// block.
///
/// Blocks target a stored length using real encoder observations with the
/// captured dictionary, bounded by the raw cap. The first multi-record Zstd
/// block calibrates the raw length and is re-cut if it exceeds the target;
/// subsequent blocks stream directly and update the ratio.
pub struct RunBuilder<'d> {
    #[cfg(test)]
    originals: std::collections::BTreeMap<Vec<u8>, u64>,
    target: usize,
    /// Raw block cap derived from the stored target.
    raw_cap: usize,
    raw_target: Option<usize>,
    /// Estimated raw length; adaptive Zstd starts at the raw cap.
    block_target: usize,
    /// Whether the adaptive Zstd target has been calibrated on a real block.
    calibrated: bool,
    /// Source-size hint last passed to the compressor (0 before init).
    hint_len: usize,
    compressor: Compressor<'d>,
    /// The open block, sealed one block at a time into its scratch buffer.
    block: BlockBuilder,
    last_seq: u64,
    /// Key bytes of the records in the open block.
    pending_key_bytes: usize,
    frames: Vec<u8>,
    storage: Packing,
    scratch: Vec<u8>,
    table: Vec<u8>,
    keys: Vec<u8>,
    index_last_key: Vec<u8>,
    min_key_len: usize,
    record_count: usize,
    reclaimable: bool,
    logical_len: usize,
    payload_bytes: usize,
    largest_block: usize,
    sample_weight: u64,
    raw_block_bytes: u64,
    min_seq: u64,
    max_seq: u64,
    key_hashes: KeyHashes,
    /// The key prefixes' hashes, if the run gets a prefix filter.
    prefix_hashes: Option<PrefixHashes>,
    output_budget: Option<Arc<OutputBudget>>,
    output_refused: bool,
    /// Per indexed block, its `(records, payload_bytes)` if all have
    /// sequence 0 and a value, otherwise `(0, 0)`.
    settled: Vec<(u32, usize)>,
    /// Whether every record of the open block has sequence 0 and a value.
    open_settled: bool,
    /// Key and value bytes of the records in the open block.
    open_payload_bytes: usize,
    /// The ledger the pool charges, which also holds [`Self::oversized`].
    ledger: Arc<Ledger>,
    /// Build workspace charged while the open block holds one record longer
    /// than the raw cap; see [`Self::charge_oversized`].
    oversized: Option<Charge>,
}

impl Default for RunBuilder<'_> {
    fn default() -> Self {
        Self::new(Codec::default())
    }
}
impl<'d> RunBuilder<'d> {
    pub(crate) fn batch_accounting(&mut self) {
        self.storage.batch_accounting();
    }

    pub fn new(encoding: impl Into<Encoding>) -> Self {
        Self::with_target_block_compressed(encoding, TARGET_BLOCK_COMPRESSED)
    }
    pub fn with_target_block_compressed(encoding: impl Into<Encoding>, target: usize) -> Self {
        Self::in_pool(encoding, target, &ChunkPool::new(0))
    }
    pub(crate) fn in_pool(encoding: impl Into<Encoding>, target: usize, pool: &ChunkPool) -> Self {
        let encoding = encoding.into();
        let target = target.clamp(1, MAX_BLOCK_SIZE);
        let mut compressor = Compressor::new(encoding);
        compressor.keys_limit = target / SPLIT_SHARE;
        Self {
            #[cfg(test)]
            originals: Default::default(),
            target,
            raw_cap: raw_block_cap(target),
            raw_target: None,
            block_target: if encoding.codec == Codec::None {
                TARGET_BLOCK_LEN
            } else {
                raw_block_cap(target)
            },
            calibrated: encoding.codec != Codec::Zstd,
            hint_len: 0,
            compressor,
            block: BlockBuilder::new(),
            last_seq: 0,
            pending_key_bytes: 0,
            frames: Vec::new(),
            storage: Packing::new(pool),
            scratch: Vec::new(),
            table: Vec::new(),
            keys: Vec::new(),
            index_last_key: Vec::new(),
            min_key_len: 0,
            record_count: 0,
            reclaimable: false,
            logical_len: 0,
            payload_bytes: 0,
            largest_block: 0,
            sample_weight: 0,
            raw_block_bytes: 0,
            min_seq: 0,
            max_seq: 0,
            key_hashes: KeyHashes::new(),
            prefix_hashes: None,
            output_budget: None,
            output_refused: false,
            settled: Vec::new(),
            open_settled: true,
            open_payload_bytes: 0,
            ledger: Arc::clone(pool.ledger()),
            oversized: None,
        }
    }
    /// Allows split blocks whose compressed keys exceed the share limit, up to
    /// what a frame header can describe. Used where overlapping files
    /// make it worth decoding keys alone even for a larger key stream.
    pub(crate) fn split_any_keys(&mut self) {
        self.compressor.keys_limit = KeysPart::MAX_LEN;
    }
    /// Leave at least two thirds of the target for values while
    /// accommodating a larger key section on unfiltered bottom misses.
    pub(crate) fn split_bottom_keys(&mut self) {
        self.compressor.keys_limit = self.target / 3;
    }

    /// Leave less work for a short prefix seek on very dense data.
    /// Apply the bound both to calibration and to later adaptive cuts.
    pub(crate) fn bound_prefix_blocks(&mut self) {
        debug_assert!(!self.has_records());
        if self.compressor.codec() == Codec::Zstd {
            self.raw_cap = self.raw_cap.min(24 * self.target);
            self.block_target = self.raw_cap;
        }
    }
    /// Fixed targets used by physical reader tests, including tiny blocks.
    #[cfg(test)]
    pub fn with_raw_block_target(encoding: impl Into<Encoding>, target: usize) -> Self {
        let mut builder = Self::with_target_block_compressed(encoding, MAX_BLOCK_SIZE);
        builder.raw_target = Some(target.clamp(1, builder.raw_cap));
        builder.block_target = target.clamp(1, builder.raw_cap);
        builder.calibrated = true;
        builder
    }
    /// The raw block length expected to compress to the target.
    fn target_for(&self, raw: usize, stored: usize) -> usize {
        self.target
            .saturating_mul(raw)
            .checked_div(stored)
            .unwrap_or(1)
            .clamp(1, self.raw_cap)
    }
    /// Catalog rows are disjoint within an age. Keep original sequences
    /// only as witnesses for tests, outside everything the merge can see.
    pub(crate) fn add_catalog(
        &mut self,
        key: &[u8],
        original: u64,
        value: Value<'_>,
    ) -> Result<(), BuildError> {
        self.add(key, 0, value)?;
        #[cfg(test)]
        self.originals.insert(key.to_vec(), original);
        let _ = original;
        Ok(())
    }

    pub fn add(&mut self, key: &[u8], seq: u64, value: Value<'_>) -> Result<(), BuildError> {
        BlockBuilder::check_limits(key, value)?;
        let (common, duplicate) = if self.record_count > 0 {
            let last_key = self.block.last_key();
            let common = common_prefix_len(last_key, key);
            let key_ord = last_key.get(common).cmp(&key.get(common));
            match key_ord.then(seq.cmp(&self.last_seq)) {
                std::cmp::Ordering::Less => (common, key_ord.is_eq()),
                std::cmp::Ordering::Equal => return Err(BuildError::DuplicateKey),
                std::cmp::Ordering::Greater => return Err(BuildError::OutOfOrder),
            }
        } else {
            (0, false)
        };
        // Reserve index room even if the open block is re-cut into singletons.
        let buffered_records = self.block.len();
        let buffered_keys = self
            .pending_key_bytes
            .saturating_add(buffered_records.saturating_mul(2));
        if !index_has_room(
            self.table.len() / TABLE_ENTRY_LEN + buffered_records,
            self.keys.len().saturating_add(buffered_keys),
        ) {
            return Err(BuildError::RunFull);
        }
        // The record's lengths, computed once and kept while the open block
        // is unchanged.
        let mut projection = self.block.project_with_common(key, seq, value, common);
        // Bound the complete serialized run, including the open block,
        // before accepting a record. No truncating offset casts can follow.
        // Flag changes can expand existing metadata; the per-record allowance
        // below covers that expansion as well as block framing.
        let stored = self
            .storage
            .frames_len
            .saturating_add(self.table.len())
            .saturating_add(self.keys.len());
        if !run_has_room(
            stored,
            self.block.encoded_len().saturating_add(projection.single),
            buffered_records + 1,
            buffered_keys.saturating_add(key.len() + 2),
        ) {
            return Err(BuildError::RunFull);
        }
        if self.output_refused {
            return Ok(());
        }
        if !self.block.is_empty() && self.cuts_before(key, value, projection.after) {
            self.flush_open_block(true);
            if self.output_refused {
                return Ok(());
            }
            projection = self.block.project_with_common(key, seq, value, common);
            if !self.block.is_empty() && self.cuts_before(key, value, projection.after) {
                self.emit_open_block(true);
                if self.output_refused {
                    return Ok(());
                }
                projection = projection.in_new_block();
            }
        }
        if self.record_count == 0 && !self.reserve_output(key.len()) {
            return Ok(());
        }
        if self.block.is_empty() {
            self.shorten_index(key);
        }
        self.block.append_projected(key, seq, value, projection)?;
        self.charge_oversized();
        if self.record_count == 0 {
            self.keys.extend_from_slice(key);
            self.min_key_len = key.len();
            self.charge_output();
        }
        let payload = super::payload_len(key, value);
        self.payload_bytes = self.payload_bytes.saturating_add(payload);
        self.open_payload_bytes = self.open_payload_bytes.saturating_add(payload);
        self.logical_len = self
            .logical_len
            .saturating_add(payload.saturating_add(super::RECORD_INPUT_OVERHEAD));
        self.reclaimable |= value == Value::Tombstone || duplicate;
        self.open_settled &= seq == 0 && value != Value::Tombstone;
        self.last_seq = seq;
        self.pending_key_bytes += key.len();
        self.min_seq = if self.record_count == 0 {
            seq
        } else {
            self.min_seq.min(seq)
        };
        self.record_count += 1;
        self.max_seq = self.max_seq.max(seq);
        self.key_hashes.add(key);
        if let Some(prefixes) = &mut self.prefix_hashes {
            prefixes.add(key);
        }
        Ok(())
    }
    /// Charges build workspace for an open block longer than the raw cap,
    /// which holds one record: the workspace estimate covers only blocks up
    /// to the raw cap. Until the block is emitted, the builder holds its
    /// record in the open block, then a sealed copy and the frame encoded from
    /// it, each about the block's length.
    fn charge_oversized(&mut self) {
        let len = self.block.encoded_len();
        if len > self.raw_cap && self.oversized.is_none() {
            self.oversized = Some(
                self.ledger
                    .charge(Account::BuildWorkspace, len.saturating_mul(3)),
            );
        }
    }
    /// Whether the open block ends before this record.
    fn cuts_before(&self, key: &[u8], value: Value<'_>, projected: usize) -> bool {
        let target = self.block_target;
        if self.raw_target.is_some() {
            let record_len = key.len()
                + match value {
                    Value::Bytes(v) => v.len(),
                    Value::Tombstone => 0,
                };
            let limit = if self.block.last_key() == key {
                2 * target
            } else {
                target
            };
            record_len >= target
                || self.block.encoded_len() + record_len / 2 >= limit
                || projected > self.raw_cap
        } else {
            projected > target
        }
    }
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.record_count
    }
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.record_count == 0
    }
    /// Whether the run holds a record.
    pub(super) fn has_records(&self) -> bool {
        self.record_count > 0
    }
    pub(crate) fn set_dictionary(&mut self, dictionary: Option<&'d Arc<SharedDictionary>>) {
        assert!(
            !self.has_records(),
            "dictionary fixed before the first record"
        );
        self.compressor.dictionary = if self.compressor.codec() == Codec::Zstd {
            dictionary
        } else {
            None
        };
    }
    pub(crate) fn set_captured(&mut self, captured: &'d super::CapturedDictionary) {
        self.set_dictionary(captured.active.as_ref());
        self.compressor.context = Some(captured.context.clone());
    }
    pub(crate) fn dictionary_id(&self) -> Option<u64> {
        self.compressor.dictionary.map(|d| d.id)
    }
    pub(super) fn copy_compatible(&self, frame: &Frame<'_>) -> bool {
        self.compressor.codec() == Codec::Zstd
            && self.key_hashes.disabled()
            && self.compressor.dictionary.map(|d| d.id) == frame.dictionary.map(|d| d.id)
    }

    /// After the fold has resolved age and deletions, an oversized
    /// singleton would form a block of its own again. Keep its frame.
    pub(crate) fn copy_large_winner(
        &mut self,
        merge: &super::MergeCursor<'_>,
        original: u64,
        room: usize,
    ) -> Result<Option<usize>, CorruptRun> {
        if self.prefix_hashes.is_some() {
            return Ok(None);
        }
        let Some((frame, payload)) = merge.current_run().oversized_singleton(self.raw_cap) else {
            return Ok(None);
        };
        let weight = payload + super::RECORD_INPUT_OVERHEAD;
        let (key, _, _) = merge.current_key().unwrap();
        if weight > room || !self.copy_frame(&frame, key, 1, payload, Some(key), &[])? {
            return Ok(None);
        }
        #[cfg(test)]
        self.originals.insert(key.to_vec(), original);
        let _ = original;
        Ok(Some(weight))
    }

    /// Builds a prefix filter over the key prefixes `rule` finds, as
    /// [`PrefixHashes`] does. Set before the first record.
    pub(crate) fn prefix_filter(&mut self, rule: crate::PrefixFilter, bottom: bool) {
        assert!(
            !self.has_records(),
            "prefix filter rule fixed before the first record"
        );
        self.prefix_hashes = PrefixHashes::new(rule, bottom);
    }

    /// Appends a compatible settled frame after draining the raw buffer.
    /// `first_key`, the frame's first key, is needed only if the run holds
    /// no record yet; `prefixes` are the hashes of its records' prefixes
    /// under the rule set by [`prefix_filter`](Self::prefix_filter). A full run or a
    /// required key filter declines copying. A frame whose
    /// stored bytes do not match its checksum is an error.
    pub(super) fn copy_frame(
        &mut self,
        frame: &Frame<'_>,
        last_key: &[u8],
        records: usize,
        payload_bytes: usize,
        first_key: Option<&[u8]>,
        prefixes: &[PrefixEntry],
    ) -> Result<bool, CorruptRun> {
        if self.output_refused
            || !self.copy_compatible(frame)
            || frame.codec != Codec::Zstd
            || records == 0
            || (self.record_count == 0 && first_key.is_none())
            || (self.raw_target.is_none()
                && !self.block.is_empty()
                && frame.decoded_len >= self.target.saturating_mul(4)
                && self.block.encoded_len() < frame.decoded_len / 2)
        {
            return Ok(false);
        }
        // Repeated copies can interrupt every block before it reaches the
        // initial raw cap. Calibrate and re-cut the first substantial prefix.
        // Short tails compress poorly and must not shrink an established target.
        if !self.calibrated && self.block.encoded_len() >= self.target {
            self.flush_open_block(false);
        } else {
            self.emit_open_block(false);
        }
        let stored = self
            .storage
            .frames_len
            .saturating_add(self.table.len())
            .saturating_add(self.keys.len())
            .saturating_add(frame::HEADER_LEN + frame.stored.len());
        let key_bytes = last_key.len() + first_key.map_or(0, <[u8]>::len);
        if self.output_refused
            || !index_has_room(
                self.table.len() / TABLE_ENTRY_LEN,
                self.keys.len().saturating_add(key_bytes),
            )
            || !run_has_room(stored, 0, 1, key_bytes)
        {
            return Ok(false);
        }
        // The first key opens the key area; shortening the previous index
        // key never lengthens this block's entry (see `index_entry_len`).
        let first_bytes = first_key
            .filter(|_| self.record_count == 0)
            .map_or(0, <[u8]>::len);
        if !self.reserve_output(
            frame::HEADER_LEN
                + frame.stored.len()
                + first_bytes
                + index_entry_len(&self.table, &self.index_last_key, last_key)
                + BLOCK_HELD,
        ) {
            return Ok(false);
        }
        let header = frame.verified_header()?;
        let offset = u32::try_from(self.storage.frames_len).expect("bounded run offset");
        self.storage.reused(frame::HEADER_LEN + frame.stored.len());
        self.storage.frame_parts(&header, frame.stored);
        if self.record_count == 0 {
            let first = first_key.expect("checked above");
            self.keys.extend_from_slice(first);
            self.min_key_len = first.len();
            self.min_seq = 0;
        }
        if let Some(first) = first_key {
            self.shorten_index(first);
        }
        push_index(
            &mut self.keys,
            &mut self.table,
            &mut self.index_last_key,
            last_key,
            offset,
        );
        self.settled.push((
            u32::try_from(records).expect("bounded block"),
            payload_bytes,
        ));
        if let Some(hashes) = &mut self.prefix_hashes {
            prefixes.iter().for_each(|&entry| hashes.add_entry(entry));
        }
        self.record_count += records;
        self.min_seq = 0;
        self.block.set_last_key(last_key);
        self.last_seq = 0;
        self.largest_block = self.largest_block.max(frame.decoded_len);
        self.sample_weight += frame.decoded_len.min(SAMPLE_CHUNK) as u64;
        self.raw_block_bytes += frame.decoded_len as u64;
        self.payload_bytes = self.payload_bytes.saturating_add(payload_bytes);
        self.logical_len = self.logical_len.saturating_add(
            payload_bytes.saturating_add(records.saturating_mul(super::RECORD_INPUT_OVERHEAD)),
        );
        self.charge_output();
        Ok(true)
    }

    pub(crate) fn limit_filter_build_bytes(&mut self, bytes: usize) {
        self.key_hashes.limit_to(bytes / size_of::<u64>());
    }
    /// Lowers the bytes prefix hashes may hold; a run past it gets no prefix
    /// filter.
    pub(crate) fn limit_prefix_build_bytes(&mut self, bytes: usize) {
        if let Some(hashes) = &mut self.prefix_hashes {
            hashes.limit_to(bytes / size_of::<u64>());
        }
    }
    pub(super) fn limit_output(&mut self, budget: Arc<OutputBudget>) {
        self.output_budget = Some(budget);
        self.reserve_output(RUN_HELD);
    }
    pub(super) fn output_refused(&self) -> bool {
        self.output_refused
    }
    #[cfg(test)]
    pub(super) fn open_block_len(&self) -> usize {
        self.block.len()
    }
    fn reserve_output(&mut self, bytes: usize) -> bool {
        if self.output_refused {
            return false;
        }
        if self
            .output_budget
            .as_ref()
            .is_some_and(|budget| !budget.reserve(bytes))
        {
            self.output_refused = true;
            return false;
        }
        true
    }

    #[cfg(test)]
    pub fn context_bytes(&self) -> usize {
        self.compressor.context_bytes()
    }
    pub fn finish(self) -> Run<Vec<u8>> {
        self.finish_checked()
            .expect("unlimited builders cannot exhaust output")
    }

    pub(super) fn finish_checked(mut self) -> Result<Run<Vec<u8>>, ()> {
        self.flush_open_block(false);
        if self.output_refused {
            return Err(());
        }
        // Store the upper bound whole as well, so range pruning can borrow it.
        // All other restart keys occur exactly every sixteen entries.
        if !self.table.is_empty() {
            let last = self.table.len() / TABLE_ENTRY_LEN - 1;
            let start = if last == 0 {
                self.min_key_len
            } else {
                u32::from_le_bytes(
                    self.table[(last - 1) * TABLE_ENTRY_LEN + 4..last * TABLE_ENTRY_LEN]
                        .try_into()
                        .unwrap(),
                ) as usize
            };
            // The last entry grows by the prefix it shared.
            let whole = 2 + self.index_last_key.len();
            if !self.reserve_output(whole.saturating_sub(self.keys.len() - start)) {
                return Err(());
            }
            self.keys.truncate(start);
            self.keys.extend_from_slice(&0u16.to_le_bytes());
            self.keys.extend_from_slice(&self.index_last_key);
            let end = u32::try_from(self.keys.len()).expect("bounded key area");
            let at = self.table.len() - 4;
            self.table[at..].copy_from_slice(&end.to_le_bytes());
        }
        let index_offset = self.storage.frames_len;
        let dictionary_id = self.compressor.dictionary.map_or(0, |d| d.id);
        let total = index_offset + self.table.len() + self.keys.len() + FOOTER_LEN;
        assert!(u32::try_from(total).is_ok(), "bounded run size");
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(&dictionary_id.to_le_bytes());
        checksum.update(&self.table);
        checksum.update(&self.keys);
        let index_crc = checksum.finalize();
        let mut data = Vec::new();
        data.extend_from_slice(&self.table);
        data.extend_from_slice(&self.keys);
        data.extend_from_slice(&(index_offset as u64).to_le_bytes());
        data.extend_from_slice(&(self.record_count as u64).to_le_bytes());
        data.extend_from_slice(&((self.table.len() / TABLE_ENTRY_LEN) as u32).to_le_bytes());
        data.extend_from_slice(&(self.min_key_len as u32).to_le_bytes());
        data.extend_from_slice(&dictionary_id.to_le_bytes());
        data.extend_from_slice(&0u32.to_le_bytes());
        data.extend_from_slice(&index_crc.to_le_bytes());
        data.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        data.extend_from_slice(&MAGIC.to_le_bytes());
        let (data, charge) = self.storage.finish(data.into_boxed_slice());
        let run = Run::from_builder(
            RunData::Segmented(data),
            charge,
            self.compressor.dictionary.cloned(),
            (
                self.key_hashes.finish(),
                (self.prefix_hashes).and_then(|hashes| hashes.finish(self.record_count)),
            ),
            Seqs {
                min: self.min_seq,
                max: self.max_seq,
            },
            self.reclaimable,
            BlockSizes {
                logical_len: self.logical_len,
                payload_bytes: self.payload_bytes,
                largest_block: self.largest_block,
                sample_weight: self.sample_weight,
                raw_block_bytes: self.raw_block_bytes,
                settled: SettledCounts::from_blocks(&self.settled),
            },
        );
        #[cfg(test)]
        let run = run.with_originals(self.originals);
        Ok(run)
    }
    /// Calibrates the adaptive target on the first multi-record Zstd block,
    /// reusing the compressed bytes if they already fit the target and
    /// re-cutting only that single block otherwise. When `keep_tail` is true,
    /// any trailing partial sub-block remains open for subsequent records.
    fn calibrate_and_emit(&mut self, keep_tail: bool) {
        if self.block.len() == 1 {
            // A singleton (including an oversized record) cannot be split;
            // compress it once and calibrate on the first multi-record block.
            self.emit_open_block(false);
            return;
        }
        self.compressor.begin_segment(self.raw_cap);
        self.hint_len = self.raw_cap;
        let settled = if self.open_settled {
            (
                u32::try_from(self.block.len()).expect("bounded block"),
                self.open_payload_bytes,
            )
        } else {
            (0, 0)
        };
        self.open_settled = true;
        self.open_payload_bytes = 0;
        self.pending_key_bytes = 0;
        self.block.seal();
        let raw_len = self.block.sealed().len();
        let layout = self.compressor.encode(
            self.block.sealed(),
            self.block.sealed_keys_len(),
            &mut self.frames,
        );
        let stored_len = frame::HEADER_LEN + self.frames.len();
        self.block_target = self.target_for(raw_len, stored_len);
        self.calibrated = true;
        if self.block_target >= raw_len {
            let entry = index_entry_len(&self.table, &self.index_last_key, self.block.last_key());
            if !self.reserve_output(entry + BLOCK_HELD) {
                self.block.clear_sealed();
                self.block.trim_empty(2 * self.raw_cap);
                retain_scratch(&mut self.frames, 2 * self.raw_cap);
                return;
            }
            let number = self.table.len() / TABLE_ENTRY_LEN;
            push_index(
                &mut self.keys,
                &mut self.table,
                &mut self.index_last_key,
                self.block.last_key(),
                0,
            );
            self.settled.push(settled);
            let _ = self.emit_zstd_frame(number, raw_len, layout, true);
            self.block.clear_sealed();
            self.block.trim_empty(2 * self.raw_cap);
            return;
        }
        let mut raw = std::mem::take(&mut self.scratch);
        raw.clear();
        raw.extend_from_slice(self.block.sealed());
        self.block.clear_sealed();
        retain_scratch(&mut self.frames, 2 * self.raw_cap);
        self.compressor.set_hint(self.block_target);
        self.hint_len = self.block_target;
        let view = BlockView::open(&raw).expect("built block");
        let mut cursor = BlockPosition::new();
        let mut first_record = true;
        while let Some(record) = cursor.next_record(view).expect("built record") {
            let mut p = self.block.project(record.key, record.seq, record.value);
            if !self.block.is_empty() && self.cuts_before(record.key, record.value, p.after) {
                self.emit_open_block(true);
                p = p.in_new_block();
            }
            if self.output_refused {
                break;
            }
            if !first_record && self.block.is_empty() {
                self.shorten_index(record.key);
            }
            first_record = false;
            self.block
                .append_projected(record.key, record.seq, record.value, p)
                .expect("one record fits");
            self.pending_key_bytes += record.key.len();
            self.open_payload_bytes = self
                .open_payload_bytes
                .saturating_add(super::payload_len(record.key, record.value));
            self.open_settled &= record.seq == 0 && record.value != Value::Tombstone;
        }
        if !keep_tail {
            self.emit_open_block(false);
        }
        retain_scratch(&mut raw, 2 * self.raw_cap);
        self.scratch = raw;
    }
    /// Replaces the final pending index key when the next block's first key
    /// allows a shorter separator. Earlier entries are unaffected.
    fn shorten_index(&mut self, next: &[u8]) {
        let last = &mut self.index_last_key;
        let common = common_prefix_len(last, next);
        if common == last.len() || common == next.len() || last[common] == 255 {
            return;
        }
        let byte = last[common] + 1;
        if byte > next[common] || (byte == next[common] && next.len() == common + 1) {
            return;
        }
        let n = self.table.len() / TABLE_ENTRY_LEN;
        if n == 0 {
            return;
        }
        let start = if n == 1 {
            self.min_key_len
        } else {
            u32::from_le_bytes(self.table[(n - 2) * 8 + 4..(n - 1) * 8].try_into().unwrap())
                as usize
        };
        let shared = (u16::from_le_bytes(self.keys[start..start + 2].try_into().unwrap()) as usize)
            .min(common);
        last.truncate(common + 1);
        last[common] = byte;
        self.keys.truncate(start);
        self.keys.extend_from_slice(&(shared as u16).to_le_bytes());
        self.keys.extend_from_slice(&last[shared..]);
        let end = self.keys.len() as u32;
        let at = self.table.len() - 4;
        self.table[at..].copy_from_slice(&end.to_le_bytes());
    }
    /// Flushes the open block, calibrating on the first multi-record Zstd block.
    fn flush_open_block(&mut self, keep_tail: bool) {
        if self.block.is_empty() || self.output_refused {
            return;
        }
        if !self.calibrated {
            self.calibrate_and_emit(keep_tail);
            return;
        }
        self.emit_open_block(true);
    }
    /// Seals, indexes and emits the open block directly into frame storage.
    /// When `adapt` is false, the emitted block does not update `block_target`.
    fn emit_open_block(&mut self, adapt: bool) {
        if self.block.is_empty() || self.output_refused {
            return;
        }
        if self.compressor.codec() == Codec::Zstd {
            if self.hint_len == 0 {
                self.compressor.begin_segment(self.block_target);
                self.hint_len = self.block_target;
            } else if self.block_target > self.hint_len.saturating_mul(2)
                || self.block_target.saturating_mul(2) < self.hint_len
            {
                self.compressor.set_hint(self.block_target);
                self.hint_len = self.block_target;
            }
        }
        let entry = index_entry_len(&self.table, &self.index_last_key, self.block.last_key());
        if !self.reserve_output(entry + BLOCK_HELD) {
            return;
        }
        let settled = if self.open_settled {
            (
                u32::try_from(self.block.len()).expect("bounded block"),
                self.open_payload_bytes,
            )
        } else {
            (0, 0)
        };
        let number = self.table.len() / TABLE_ENTRY_LEN;
        push_index(
            &mut self.keys,
            &mut self.table,
            &mut self.index_last_key,
            self.block.last_key(),
            0,
        );
        self.settled.push(settled);
        self.open_settled = true;
        self.open_payload_bytes = 0;
        self.pending_key_bytes = 0;
        self.block.seal();
        let _ = self.compress_block(number, adapt);
        self.block.clear_sealed();
        self.block.trim_empty(2 * self.raw_cap);
        self.oversized = None;
    }
    /// Compresses the sealed block, number `number`, into its frame and
    /// records the frame's offset in the index. Returns the stored frame
    /// length, or `None` if the output budget refused the frame.
    fn compress_block(&mut self, number: usize, adapt: bool) -> Option<usize> {
        let block = self.block.sealed();
        let len = block.len();
        let codec = self.compressor.codec();
        if codec == Codec::None {
            let offset = self.storage.frames_len;
            let frame_len = frame::HEADER_LEN + len;
            if !self.reserve_output(frame_len) {
                return None;
            }
            let block = self.block.sealed();
            let header = frame::header(codec, Layout::default(), len, block);
            self.storage.frame_parts(&header, block);
            self.record_emitted_block(number, offset, len, frame_len, false);
            Some(frame_len)
        } else {
            let keys_len = self.block.sealed_keys_len();
            let layout = self.compressor.encode(block, keys_len, &mut self.frames);
            self.emit_zstd_frame(number, len, layout, adapt)
        }
    }
    /// Observes and writes an already-encoded Zstd payload in `self.frames`.
    fn emit_zstd_frame(
        &mut self,
        number: usize,
        len: usize,
        layout: Layout,
        adapt: bool,
    ) -> Option<usize> {
        let offset = self.storage.frames_len;
        let header = frame::header(Codec::Zstd, layout, len, &self.frames);
        let frame_len = frame::HEADER_LEN + self.frames.len();
        if !self.reserve_output(frame_len) {
            retain_scratch(&mut self.frames, 2 * self.raw_cap);
            return None;
        }
        self.compressor
            .observe(self.block.sealed(), self.frames.len());
        self.storage.frame_parts(&header, &self.frames);
        retain_scratch(&mut self.frames, 2 * self.raw_cap);
        if adapt && self.raw_target.is_none() {
            self.block_target = self.target_for(len, frame_len);
        }
        self.record_emitted_block(number, offset, len, frame_len, true);
        Some(frame_len)
    }
    fn charge_output(&mut self) {
        self.storage.metadata(
            self.table.capacity()
                + self.keys.capacity()
                + self.settled.capacity() * size_of::<u32>(),
        );
    }

    fn record_emitted_block(
        &mut self,
        number: usize,
        offset: usize,
        len: usize,
        stored_len: usize,
        compressed: bool,
    ) {
        self.largest_block = self.largest_block.max(len);
        self.sample_weight += len.min(SAMPLE_CHUNK) as u64;
        self.raw_block_bytes += len as u64;
        self.storage.compressed(len, stored_len, compressed);
        self.charge_output();
        let at = number * TABLE_ENTRY_LEN;
        self.table[at..at + 4].copy_from_slice(
            &u32::try_from(offset)
                .expect("bounded run offset")
                .to_le_bytes(),
        );
    }
}

/// Appends the index entry of a block ending with `last`, with prefix
/// sharing against the previous index key, at frame `offset`.
fn push_index(
    keys: &mut Vec<u8>,
    table: &mut Vec<u8>,
    index_last_key: &mut Vec<u8>,
    last: &[u8],
    offset: u32,
) {
    let shared = index_shared(table, index_last_key, last);
    keys.extend_from_slice(&(shared as u16).to_le_bytes());
    keys.extend_from_slice(&last[shared..]);
    index_last_key.clear();
    index_last_key.extend_from_slice(last);
    table.extend_from_slice(&offset.to_le_bytes());
    table.extend_from_slice(
        &u32::try_from(keys.len())
            .expect("bounded key area")
            .to_le_bytes(),
    );
}

/// The prefix a block's index entry shares with the previous entry's key:
/// none at a restart entry.
fn index_shared(table: &[u8], index_last_key: &[u8], last: &[u8]) -> usize {
    if (table.len() / TABLE_ENTRY_LEN).is_multiple_of(RESTART_INTERVAL) {
        0
    } else {
        common_prefix_len(index_last_key, last).min(u16::MAX as usize)
    }
}

/// The bytes [`push_index`] appends for a block whose last key is `last`: a
/// table entry, the shared length and the unshared suffix. Shortening the
/// previous key before the push keeps at least the prefix it shared with
/// `last` and never lengthens the previous entry, so this bounds the entry
/// whenever it is computed before the block is indexed.
fn index_entry_len(table: &[u8], index_last_key: &[u8], last: &[u8]) -> usize {
    TABLE_ENTRY_LEN + 2 + last.len() - index_shared(table, index_last_key, last)
}

/// Keep ordinary scratch, but do not retain a singleton oversized record.
fn retain_scratch(bytes: &mut Vec<u8>, limit: usize) {
    if bytes.capacity() > limit {
        *bytes = Vec::new();
    } else {
        bytes.clear();
    }
}

/// Returns whether another block can be started and later indexed, given the
/// blocks and key bytes already recorded. It reserves a table entry and maximum
/// key space for both the open block and the new one, so that cutting those
/// blocks later cannot fail.
fn index_has_room(blocks: usize, key_bytes: usize) -> bool {
    let fits = |total: Option<usize>| total.is_some_and(|n| n <= u32::MAX as usize);
    fits(blocks.checked_add(2)) && fits(key_bytes.checked_add(2 * (MAX_KEY_LEN + 2)))
}

/// Conservative upper bound for pending frames: even singleton Zstd frames
/// fit in twice the raw bytes plus 128 bytes each. Reserve full key bounds
/// and the final footer.
fn run_has_room(stored: usize, raw: usize, records: usize, keys: usize) -> bool {
    let bound = stored
        .saturating_add(raw.saturating_mul(2))
        .saturating_add(records.saturating_mul(frame::HEADER_LEN + TABLE_ENTRY_LEN + 2 + 128))
        .saturating_add(keys)
        .saturating_add(2 * MAX_KEY_LEN)
        .saturating_add(FOOTER_LEN);
    bound <= u32::MAX as usize
}

impl fmt::Debug for RunBuilder<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunBuilder")
            .field("codec", &self.compressor.codec())
            .field("target", &self.target)
            .field("record_count", &self.record_count)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: usize = u32::MAX as usize;

    #[test]
    fn block_count_stops_with_room_for_two_more_blocks() {
        assert!(index_has_room(0, 0));
        assert!(index_has_room(LIMIT - 2, 0));
        assert!(!index_has_room(LIMIT - 1, 0));
    }

    #[test]
    fn key_area_stops_with_room_for_two_maximum_keys() {
        assert!(index_has_room(0, LIMIT - 2 * (MAX_KEY_LEN + 2)));
        assert!(!index_has_room(0, LIMIT - 2 * (MAX_KEY_LEN + 2) + 1));
    }

    #[test]
    fn oversize_runs_are_rejected_before_a_record_or_offset_is_written() {
        for codec in [Codec::None, Codec::Zstd] {
            let mut builder = RunBuilder::new(codec);
            builder.storage.frames_len = LIMIT - 1;
            assert_eq!(
                builder.add(b"key", 1, Value::Bytes(b"v")),
                Err(BuildError::RunFull)
            );
            assert_eq!(builder.len(), 0);
            assert!(builder.table.is_empty() && builder.block.is_empty());
        }
        assert!(!run_has_room(usize::MAX, 0, 0, 0));
        assert!(!run_has_room(0, usize::MAX, 1, 0));
        assert!(run_has_room(0, 1 << 30, 1000, 16000));
    }

    #[test]
    fn extreme_counts_are_rejected_without_overflow() {
        assert!(!index_has_room(usize::MAX, 0));
        assert!(!index_has_room(0, usize::MAX));
    }

    #[test]
    fn buffered_records_and_keys_count_toward_run_room_bounds() {
        let mut builder = RunBuilder::new(Codec::Zstd);
        let value = vec![b'a'; 100];
        for i in 0..250u32 {
            let mut key = vec![b'k'; 96];
            key.extend_from_slice(&i.to_be_bytes());
            builder.add(&key, 0, Value::Bytes(&value)).unwrap();
        }
        assert_eq!(builder.block.len(), 250);
        // Leave room for the raw bytes and key bytes without the 2-byte index
        // header per buffered record.
        let raw = builder.block.encoded_len() + 250;
        let headroom = raw * 2
            + (builder.block.len() + 1) * (frame::HEADER_LEN + TABLE_ENTRY_LEN + 2 + 128)
            + builder.pending_key_bytes
            + 100
            + 2 * MAX_KEY_LEN
            + FOOTER_LEN;
        builder.storage.frames_len = LIMIT - headroom - builder.table.len() - builder.keys.len();
        let mut next = vec![b'k'; 96];
        next.extend_from_slice(&250u32.to_be_bytes());
        assert_eq!(
            builder.add(&next, 0, Value::Bytes(&value)),
            Err(BuildError::RunFull)
        );
    }

    #[test]
    fn calibration_and_oversized_singletons_observe_each_block_once() {
        let context = Arc::new(crate::run::DictionaryContext::default());
        let captured = context.capture();
        let mut builder = RunBuilder::new(Codec::Zstd);
        builder.set_captured(&captured);
        let mut state = 0x1234_5678_9abc_def0u64;
        for i in 0..400u32 {
            let mut value = vec![0u8; 300];
            for b in &mut value {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *b = (state % 64) as u8;
            }
            builder
                .add(&i.to_be_bytes(), 0, Value::Bytes(&value))
                .unwrap();
        }
        let run = builder.finish();
        assert_eq!(context.observation().raw, run.raw_block_bytes());

        let singleton_ctx = Arc::new(crate::run::DictionaryContext::default());
        let singleton_captured = singleton_ctx.capture();
        let mut single = RunBuilder::new(Codec::Zstd);
        single.set_captured(&singleton_captured);
        let big = vec![b'z'; 200 << 10];
        single.add(b"big", 0, Value::Bytes(&big)).unwrap();
        let single_run = single.finish();
        assert_eq!(
            singleton_ctx.observation().raw,
            single_run.raw_block_bytes()
        );
    }

    /// Record sets covering prefix sharing, tombstones, versions, oversized
    /// records and every target mode, with the length and CRC of the run
    /// each builds.
    fn fingerprints() -> Vec<(usize, u32)> {
        let mut out = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let builders: [fn() -> RunBuilder<'static>; 6] = [
            || RunBuilder::new(Codec::Zstd),
            || RunBuilder::new(Codec::None),
            || RunBuilder::with_target_block_compressed(Codec::Zstd, 1),
            || RunBuilder::with_target_block_compressed(Codec::Zstd, MAX_BLOCK_SIZE),
            || RunBuilder::with_raw_block_target(Codec::Zstd, 300),
            || RunBuilder::new(Codec::Zstd),
        ];
        for make in builders {
            for shape in 0..4u64 {
                let mut builder = make();
                let count = [20_000, 3_000, 1, 300][shape as usize];
                for i in 0..count {
                    let key = format!("k{:07}", i / 2).into_bytes();
                    let seq = u64::MAX / 2 - i;
                    let len = match shape {
                        0 => (next() % 120) as usize,
                        1 => 600,
                        2 => 0,
                        _ => [8, 70_000, 3, 200_000][(i % 4) as usize],
                    };
                    let byte = (next() % 7) as u8;
                    let value: Vec<u8> = (0..len)
                        .map(|j| if j % 5 == 0 { byte } else { (j % 31) as u8 })
                        .collect();
                    let value = if next() % 9 == 0 {
                        Value::Tombstone
                    } else {
                        Value::Bytes(&value)
                    };
                    builder.add(&key, seq, value).unwrap();
                }
                let run = builder.finish();
                let bytes = run.as_bytes();
                out.push((bytes.len(), crc32fast::hash(&bytes)));
            }
        }
        out
    }

    #[test]
    fn runs_encode_to_the_recorded_bytes() {
        assert_eq!(fingerprints(), EXPECTED);
    }

    /// The length and CRC-32 of each run `fingerprints` builds. Any change
    /// to the bytes the builder writes shows here.
    const EXPECTED: &[(usize, u32)] = &[
        (274793, 150125363),
        (105257, 1915850425),
        (116, 898146023),
        (33863, 3977343395),
        (1343413, 896989286),
        (1643154, 4168800251),
        (123, 1531426909),
        (18047657, 1680087253),
        (2104692, 1699800177),
        (507345, 2870960654),
        (116, 898146023),
        (34160, 3400638522),
        (211575, 2172928232),
        (52291, 2134125640),
        (116, 898146023),
        (32001, 2693679487),
        (929783, 3579051566),
        (507840, 2116854786),
        (116, 898146023),
        (33905, 4062348075),
        (273857, 1679352428),
        (110375, 1582384372),
        (116, 898146023),
        (34119, 3328596540),
    ];
}
