//! Sorted-run encoding with bounded segment buffers and adaptive block cuts.
//! Records arrive in internal-key order and are cut into raw blocks as they
//! are added; each sampled segment buffers its prefix up to the segment length,
//! samples a dictionary, compresses the prefix, and continues compressing
//! following blocks against that dictionary until its stored-bytes target, raw
//! cap or drift guard closes the scope. Frames and dictionaries are packed
//! atomically so reads can borrow contiguous bytes from shared chunks. A merge
//! into the bottom level can instead open a segment that inherits an input
//! segment's dictionary, copy that segment's settled frames into it, and
//! compress its other blocks as they are cut.

use super::OutputBudget;
use super::codec::{Codec, Compressor, Encoding};
use super::dictionary::{
    self, SCOPE_MAX_RAW_MULTIPLE, SCOPE_STORED_MULTIPLE, SEGMENT_RAW_LEN, Segment,
};
use super::filter::KeyHashes;
use super::frame::Frame;
use super::settled::SettledCounts;
use super::storage::{Packing, RunData};
use super::{
    CorruptRun, FOOTER_LEN, FORMAT_VERSION, MAGIC, RAW_BLOCK_CAP, SEGMENT_ENTRY_LEN,
    TABLE_ENTRY_LEN, TARGET_BLOCK_COMPRESSED, TARGET_BLOCK_LEN, frame,
    reader::{BlockSizes, Run, Seqs},
};
use crate::block::{
    BlockBuilder, BlockPosition, BlockView, BuildError, MAX_KEY_LEN, RESTART_INTERVAL, Value,
    common_prefix_len,
};
use crate::chunk::ChunkPool;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

/// Encodes sorted records, buffering at most one segment of raw blocks before
/// compressing. Rejected records leave the builder unchanged. A single
/// oversized record is stored in its own block and, if necessary, its own
/// segment.
///
/// Blocks target a stored length using real encoder observations with the
/// segment dictionary, bounded by the raw cap. Buffered prefixes are cut
/// again after sampling their dictionary; streaming blocks update the ratio.
pub struct RunBuilder {
    target: usize,
    segment_len: usize,
    raw_target: Option<usize>,
    /// Estimated raw length; new sampled segments start at the raw cap.
    block_target: usize,
    compressor: Compressor,
    /// The open segment's finished raw blocks, sealed in place, then the
    /// open block.
    block: BlockBuilder,
    last_seq: u64,
    /// Key bytes of the records in the open block.
    pending_key_bytes: usize,
    /// Each pending block's end and the segment's record count through it.
    pending_blocks: Vec<(u32, u32)>,
    frames: Vec<u8>,
    storage: Packing,
    scratch: Vec<u8>,
    segments: Vec<u8>,
    table: Vec<u8>,
    keys: Vec<u8>,
    index_last_key: Vec<u8>,
    min_key_len: usize,
    record_count: usize,
    reclaimable: bool,
    build_estimate: usize,
    logical_len: usize,
    largest_block: usize,
    min_seq: u64,
    max_seq: u64,
    key_hashes: KeyHashes,
    output_budget: Option<Arc<OutputBudget>>,
    output_refused: bool,
    /// Per indexed block, its records if all have sequence 0 and a value,
    /// otherwise 0.
    settled: Vec<u32>,
    /// Whether every record of the open block has sequence 0 and a value.
    open_settled: bool,
    /// An open streaming segment compressing (or copying) blocks against a
    /// fixed dictionary: either inherited from a merge input or continuing a
    /// sampled segment past its buffered prefix.
    open: Option<OpenSegment>,
}

/// A streaming segment with a fixed dictionary and block target. Blocks are
/// compressed (or copied) as they finish rather than buffered raw.
#[derive(Debug)]
struct OpenSegment {
    mode: SegmentMode,
    /// The segment's reference, assigned immediately for a continued segment
    /// and lazily with the first frame for an inherited segment.
    reference: Option<u32>,
    /// Raw bytes of the segment's frames so far (including the sampled prefix
    /// for a continued segment).
    raw: usize,
    /// Maximum raw bytes allowed in this segment.
    raw_cap: usize,
}

#[derive(Debug)]
enum SegmentMode {
    Inherited(Vec<u8>),
    Continued(Continuation),
}

/// Stopping-rule state for a sampled segment's streaming continuation.
#[derive(Debug)]
struct Continuation {
    /// Stored frame bytes (including headers) emitted across the segment so far.
    stored: usize,
    /// Stored frame target that closes the scope.
    stored_cap: usize,
    /// Dictionary length, used by the cost-based drift guard.
    dict_len: usize,
    /// Raw and stored frame bytes of the sampled prefix, for the drift guard.
    prefix_raw: usize,
    prefix_stored: usize,
    /// Current tumbling drift-check window.
    window_raw: usize,
    window_stored: usize,
    /// Minimum raw bytes per drift-check window.
    drift_window: usize,
}

impl Default for RunBuilder {
    fn default() -> Self {
        Self::new(Codec::default())
    }
}
impl RunBuilder {
    pub fn new(encoding: impl Into<Encoding>) -> Self {
        Self::with_target_block_compressed(encoding, TARGET_BLOCK_COMPRESSED)
    }
    pub fn with_target_block_compressed(encoding: impl Into<Encoding>, target: usize) -> Self {
        Self::in_pool(encoding, target, &ChunkPool::new(0))
    }
    pub(crate) fn in_pool(encoding: impl Into<Encoding>, target: usize, pool: &ChunkPool) -> Self {
        let encoding = encoding.into();
        Self {
            target: target.clamp(1, RAW_BLOCK_CAP),
            segment_len: SEGMENT_RAW_LEN,
            raw_target: None,
            block_target: if encoding.codec == Codec::None {
                TARGET_BLOCK_LEN
            } else {
                RAW_BLOCK_CAP
            },
            compressor: Compressor::new(encoding),
            block: BlockBuilder::new(),
            last_seq: 0,
            pending_key_bytes: 0,
            pending_blocks: Vec::new(),
            frames: Vec::new(),
            storage: Packing::new(pool),
            scratch: Vec::new(),
            segments: Vec::new(),
            table: Vec::new(),
            keys: Vec::new(),
            index_last_key: Vec::new(),
            min_key_len: 0,
            record_count: 0,
            reclaimable: false,
            build_estimate: 0,
            logical_len: 0,
            largest_block: 0,
            min_seq: 0,
            max_seq: 0,
            key_hashes: KeyHashes::new(),
            output_budget: None,
            output_refused: false,
            settled: Vec::new(),
            open_settled: true,
            open: None,
        }
    }
    /// Fixed targets used by physical reader tests, including tiny blocks.
    #[cfg(test)]
    pub fn with_raw_block_target(encoding: impl Into<Encoding>, target: usize) -> Self {
        let mut builder = Self::new(encoding);
        builder.raw_target = Some(target.clamp(1, RAW_BLOCK_CAP));
        builder.block_target = target.clamp(1, RAW_BLOCK_CAP);
        builder
    }
    /// The raw block length expected to compress to the target.
    fn target_for(&self, raw: usize, stored: usize) -> usize {
        self.target
            .saturating_mul(raw)
            .checked_div(stored)
            .unwrap_or(1)
            .clamp(1, RAW_BLOCK_CAP)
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
        // Reserve index room even for an open block cut into singletons.
        if !index_has_room(
            self.table.len() / TABLE_ENTRY_LEN + self.block.len(),
            self.keys.len().saturating_add(self.pending_key_bytes),
        ) {
            return Err(BuildError::RunFull);
        }
        // The record's lengths, computed once and kept while the open block
        // is unchanged.
        let mut projection = self.block.project_with_common(key, seq, value, common);
        // Bound the complete serialized run, including the buffered segment,
        // before accepting a record. No truncating offset casts can follow.
        // The record adds at most a block of its own to the raw bytes.
        let stored = self
            .storage
            .frames_len
            .saturating_add(self.storage.dictionaries_len)
            .saturating_add(self.segments.len())
            .saturating_add(self.table.len())
            .saturating_add(self.keys.len());
        if !run_has_room(
            stored,
            self.block
                .sealed()
                .len()
                .saturating_add(self.block.encoded_len())
                .saturating_add(projection.single),
            self.pending_blocks.len() + self.block.len() + 1,
            self.pending_key_bytes.saturating_add(key.len()),
        ) {
            return Err(BuildError::RunFull);
        }
        if !self.block.is_empty() {
            if !self.block.is_empty() && self.cuts_before(key, value, projection.after) {
                self.finish_block();
                if self.output_refused {
                    return Ok(());
                }
                projection = projection.in_new_block();
            }
        }
        if let Some(open) = &self.open {
            if open.raw + projection.after > open.raw_cap {
                self.close_segment();
                projection = projection.in_new_block();
            }
        } else if !(self.block.is_empty() && self.pending_blocks.is_empty())
            && self.block.sealed().len() + projection.after > self.segment_len
        {
            self.cut_segment();
            projection = projection.in_new_block();
            if let Some(open) = &self.open
                && open.raw + projection.after > open.raw_cap
            {
                self.close_segment();
                projection = projection.in_new_block();
            }
        }
        if self.output_refused {
            return Ok(());
        }
        if self.record_count == 0 && !self.reserve_output(key.len()) {
            return Ok(());
        }
        if self.block.is_empty() {
            self.shorten_index(key);
        }
        self.block.append_projected(key, seq, value, projection)?;
        if self.record_count == 0 {
            self.keys.extend_from_slice(key);
            self.min_key_len = key.len();
        }
        let value_bytes = match value {
            Value::Bytes(bytes) => bytes.len(),
            Value::Tombstone => 0,
        };
        self.build_estimate = self.build_estimate.saturating_add(
            (key.len() + value_bytes)
                .saturating_mul(4)
                .saturating_add(256),
        );
        self.logical_len = self
            .logical_len
            .saturating_add(super::input_len(key, value));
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
        Ok(())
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
                || projected > RAW_BLOCK_CAP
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
    pub(super) fn limit_segment_len(&mut self, bytes: usize) {
        self.segment_len = bytes.clamp(dictionary::SAMPLE_LEN, SEGMENT_RAW_LEN);
    }
    /// Whether the run holds a record.
    pub(super) fn has_records(&self) -> bool {
        self.record_count > 0
    }
    /// Whether the open segment inherits an input segment's dictionary.
    pub(super) fn inheriting(&self) -> bool {
        matches!(
            self.open,
            Some(OpenSegment {
                mode: SegmentMode::Inherited(_),
                ..
            })
        )
    }

    /// Ends the open segment and opens one that compresses with
    /// `dictionary`, a merge input segment's raw dictionary. Blocks are cut
    /// at the raw length expected to compress to the target, from that
    /// segment's `raw` decoded and `stored` payload bytes in its frame
    /// headers. The segment ends with [`end_inherited`](Self::end_inherited),
    /// when the run finishes, or once it reaches its raw cap (sized from the
    /// input segment's compression ratio up to `SCOPE_MAX_RAW_MULTIPLE + 1`
    /// times the builder's segment length, and at least twice the segment
    /// length).
    pub(super) fn begin_inherited(&mut self, dictionary: &[u8], raw: usize, stored: usize) {
        self.cut_segment();
        if self.output_refused || self.compressor.codec() != Codec::Zstd {
            return;
        }
        let target = self.raw_target.unwrap_or(self.target_for(raw, stored));
        let scope_raw = dictionary
            .len()
            .saturating_mul(SCOPE_STORED_MULTIPLE)
            .saturating_mul(raw)
            .checked_div(stored)
            .unwrap_or(self.segment_len);
        let raw_cap = scope_raw.saturating_add(self.segment_len).clamp(
            2 * self.segment_len,
            (SCOPE_MAX_RAW_MULTIPLE + 1) * self.segment_len,
        );
        self.compressor.begin_segment(dictionary, target);
        self.block_target = target;
        self.open = Some(OpenSegment {
            mode: SegmentMode::Inherited(dictionary.to_vec()),
            reference: None,
            raw: 0,
            raw_cap,
        });
    }

    /// Closes any open streaming segment; later records start a sampled one.
    fn close_segment(&mut self) {
        if self.open.is_none() {
            return;
        }
        self.finish_block();
        self.open = None;
        if self.raw_target.is_none() {
            self.block_target = RAW_BLOCK_CAP;
        }
    }

    /// Closes an inherited segment; later records start a sampled one.
    pub(super) fn end_inherited(&mut self) {
        if self.inheriting() {
            self.close_segment();
        }
    }

    /// Appends a settled input frame of `records` records whose last key is
    /// `last_key` to the inherited segment, after ending the open block.
    /// `first_key`, the frame's first key, is needed only if the run holds
    /// no record yet. Returns whether the frame was copied; it is not if the
    /// segment is full, which ends it, if the run cannot hold it, or if the
    /// builder keeps a key filter, which needs every key. A frame whose
    /// stored bytes do not match its checksum is an error.
    pub(super) fn copy_frame(
        &mut self,
        frame: &Frame<'_>,
        last_key: &[u8],
        records: usize,
        first_key: Option<&[u8]>,
    ) -> Result<bool, CorruptRun> {
        let Some(open) = &self.open else {
            return Ok(false);
        };
        if !matches!(open.mode, SegmentMode::Inherited(_)) {
            return Ok(false);
        }
        if self.output_refused
            || !self.key_hashes.disabled()
            || frame.codec != Codec::Zstd
            || records == 0
            || (self.record_count == 0 && first_key.is_none())
        {
            return Ok(false);
        }
        if open.raw + frame.decoded_len > open.raw_cap {
            self.end_inherited();
            return Ok(false);
        }
        self.finish_block();
        let stored = self
            .storage
            .frames_len
            .saturating_add(self.storage.dictionaries_len)
            .saturating_add(self.segments.len())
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
        let Some(reference) = self.streaming_reference() else {
            return Ok(false);
        };
        if !self.reserve_output(
            frame::HEADER_LEN + frame.stored.len() + TABLE_ENTRY_LEN + 2 * key_bytes + 64,
        ) {
            return Ok(false);
        }
        let header = frame.verify_and_reseal(reference)?;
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
        self.settled
            .push(u32::try_from(records).expect("bounded block"));
        self.record_count += records;
        self.min_seq = 0;
        self.block.set_last_key(last_key);
        self.last_seq = 0;
        self.largest_block = self.largest_block.max(frame.decoded_len);
        self.build_estimate = self.build_estimate.saturating_add(
            frame
                .decoded_len
                .saturating_mul(4)
                .saturating_add(records.saturating_mul(256)),
        );
        self.logical_len = self.logical_len.saturating_add(
            frame
                .decoded_len
                .saturating_add(records.saturating_mul(super::RECORD_INPUT_OVERHEAD)),
        );
        if let Some(open) = &mut self.open {
            open.raw += frame.decoded_len;
        }
        Ok(true)
    }

    /// The open streaming segment's reference, storing an inherited segment's
    /// dictionary and segment entry with its first frame.
    fn streaming_reference(&mut self) -> Option<u32> {
        let open = self.open.as_ref()?;
        if let Some(reference) = open.reference {
            return Some(reference);
        }
        let SegmentMode::Inherited(dictionary) = &open.mode else {
            unreachable!("continued segments assign their reference on cut");
        };
        let len = dictionary.len();
        if !self.reserve_output(len + SEGMENT_ENTRY_LEN + 32) {
            return None;
        }
        let open = self.open.as_mut().expect("checked above");
        let SegmentMode::Inherited(dictionary) = &mut open.mode else {
            unreachable!("checked above");
        };
        let dictionary = std::mem::take(dictionary);
        let id = self.segments.len() / SEGMENT_ENTRY_LEN + 1;
        assert!(id < 1 << 24, "segment reference fits in 24 bits");
        self.segments
            .extend_from_slice(&(self.storage.dictionaries_len as u64).to_le_bytes());
        self.segments.extend_from_slice(&(len as u32).to_le_bytes());
        self.segments
            .extend_from_slice(&crc32fast::hash(&dictionary).to_le_bytes());
        self.storage.dictionary(&dictionary);
        open.reference = Some(id as u32);
        Some(id as u32)
    }
    pub(crate) fn limit_filter_build_bytes(&mut self, bytes: usize) {
        self.key_hashes.limit_to(bytes / size_of::<u64>());
    }
    pub(super) fn limit_output(&mut self, budget: Arc<OutputBudget>) {
        self.output_budget = Some(budget);
        self.reserve_output(FOOTER_LEN + 192);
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
        self.cut_segment();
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
            self.keys.truncate(start);
            self.keys.extend_from_slice(&0u16.to_le_bytes());
            self.keys.extend_from_slice(&self.index_last_key);
            let end = u32::try_from(self.keys.len()).expect("bounded key area");
            let at = self.table.len() - 4;
            self.table[at..].copy_from_slice(&end.to_le_bytes());
        }
        let dictionaries_offset = self.storage.frames_len;
        let index_offset =
            dictionaries_offset + self.storage.dictionaries_len + self.segments.len();
        // Segment offsets were relative to the dictionary region while building.
        for entry in self.segments.as_chunks_mut::<SEGMENT_ENTRY_LEN>().0 {
            let offset = u64::from_le_bytes(entry[..8].try_into().expect("offset"))
                + dictionaries_offset as u64;
            entry[..8].copy_from_slice(&offset.to_le_bytes());
        }
        let segment_count = self.segments.len() / SEGMENT_ENTRY_LEN;
        let total = index_offset + self.table.len() + self.keys.len() + FOOTER_LEN;
        assert!(u32::try_from(total).is_ok(), "bounded run size");
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(&self.table);
        checksum.update(&self.keys);
        let index_crc = checksum.finalize();
        let mut data = self.segments;
        data.extend_from_slice(&self.table);
        data.extend_from_slice(&self.keys);
        data.extend_from_slice(&(index_offset as u64).to_le_bytes());
        data.extend_from_slice(&(self.record_count as u64).to_le_bytes());
        data.extend_from_slice(&((self.table.len() / TABLE_ENTRY_LEN) as u32).to_le_bytes());
        data.extend_from_slice(&(self.min_key_len as u32).to_le_bytes());
        data.extend_from_slice(&(dictionaries_offset as u64).to_le_bytes());
        data.extend_from_slice(&(segment_count as u32).to_le_bytes());
        data.extend_from_slice(&index_crc.to_le_bytes());
        data.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        data.extend_from_slice(&MAGIC.to_le_bytes());
        Ok(Run::from_builder(
            RunData::Segmented(self.storage.finish(data.into_boxed_slice())),
            self.key_hashes.finish(),
            Seqs {
                min: self.min_seq,
                max: self.max_seq,
            },
            self.reclaimable,
            BlockSizes {
                build_estimate: self.build_estimate,
                logical_len: self.logical_len,
                largest_block: self.largest_block,
                settled: SettledCounts::from_blocks(&self.settled),
            },
        ))
    }
    /// Re-cuts the sampled prefix using its real dictionary and encoder.
    fn reblock(&mut self, dictionary: &[u8]) {
        if self.raw_target.is_some() || self.compressor.codec() != Codec::Zstd {
            return;
        }
        self.compressor.begin_segment(dictionary, RAW_BLOCK_CAP);
        let end = self.pending_blocks[0].0 as usize;
        self.compressor
            .compress(&self.block.sealed()[..end], &mut self.frames);
        self.block_target = self.target_for(end, frame::HEADER_LEN + self.frames.len());
        if self.pending_blocks.len() == 1 && self.pending_blocks[0].1 == 1 {
            return;
        }
        let mut raw = std::mem::take(&mut self.scratch);
        raw.clear();
        raw.extend_from_slice(self.block.sealed());
        let blocks = std::mem::take(&mut self.pending_blocks);
        self.block.clear_sealed();
        let first = self.table.len() / TABLE_ENTRY_LEN - blocks.len();
        self.table.truncate(first * TABLE_ENTRY_LEN);
        self.settled.truncate(first);
        let key_end = self
            .table
            .last_chunk::<TABLE_ENTRY_LEN>()
            .map_or(self.min_key_len, |e| {
                u32::from_le_bytes(e[4..].try_into().unwrap()) as usize
            });
        self.keys.truncate(key_end);
        self.index_last_key.clear();
        if first > 0 {
            let mut key = super::index::IndexKey::new();
            for i in (first - 1) / RESTART_INTERVAL * RESTART_INTERVAL..first {
                let start = if i == 0 {
                    self.min_key_len
                } else {
                    u32::from_le_bytes(self.table[i * 8 - 4..i * 8].try_into().unwrap()) as usize
                };
                let end = u32::from_le_bytes(self.table[i * 8 + 4..i * 8 + 8].try_into().unwrap())
                    as usize;
                let entry = &self.keys[start..end];
                key.append(
                    u16::from_le_bytes(entry[..2].try_into().unwrap()) as usize,
                    &entry[2..],
                )
                .expect("built index");
            }
            key.copy_into(&mut self.index_last_key);
        }
        let mut start = 0;
        self.open_settled = true;
        for (end, _) in blocks {
            let end = end as usize;
            let view = BlockView::open(&raw[start..end]).expect("built block");
            let mut cursor = BlockPosition::new();
            while let Some(record) = cursor.next_record(view).expect("built record") {
                let mut p = self.block.project(record.key, record.seq, record.value);
                if !self.block.is_empty() && self.cuts_before(record.key, record.value, p.after) {
                    self.finish_block();
                    p = p.in_new_block();
                }
                if self.output_refused {
                    break;
                }
                if self.block.is_empty() {
                    self.shorten_index(record.key);
                }
                self.block
                    .append_projected(record.key, record.seq, record.value, p)
                    .expect("one record fits");
                self.open_settled &= record.seq == 0 && record.value != Value::Tombstone;
            }
            start = end;
            if self.output_refused {
                break;
            }
        }
        self.finish_block();
        retain_scratch(&mut raw, 2 * (self.segment_len + RAW_BLOCK_CAP));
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
    /// Moves the open block into the segment buffer and writes its index
    /// entry, whose frame offset is filled in when the segment is compressed.
    /// An inherited segment compresses the block at once.
    fn finish_block(&mut self) {
        if self.block.is_empty() {
            return;
        }
        let last = self.block.last_key();
        // Full keys twice bound both index suffixes and the final unshared key;
        // 64 bounds restart heads and physical frame/dictionary ownership.
        if !self.reserve_output(TABLE_ENTRY_LEN + 2 * last.len() + 64) {
            return;
        }
        push_index(
            &mut self.keys,
            &mut self.table,
            &mut self.index_last_key,
            self.block.last_key(),
            0,
        );
        self.settled.push(if self.open_settled {
            u32::try_from(self.block.len()).expect("bounded block")
        } else {
            0
        });
        self.open_settled = true;
        let records = self.pending_blocks.last().map_or(0, |&(_, n)| n as usize) + self.block.len();
        self.block.seal();
        self.pending_blocks.push((
            u32::try_from(self.block.sealed().len()).expect("bounded segment"),
            u32::try_from(records).expect("bounded segment"),
        ));
        self.pending_key_bytes = 0;
        if self.open.is_some() {
            self.compress_streaming();
        }
    }
    /// Compresses the one buffered block of an open streaming segment and
    /// closes a continued segment once its stopping rule fires.
    fn compress_streaming(&mut self) {
        let Some(reference) = self.streaming_reference() else {
            return;
        };
        let len = self.block.sealed().len();
        let number = self.table.len() / TABLE_ENTRY_LEN - 1;
        let Some(stored_len) = self.compress_block(number, 0..len, reference) else {
            return;
        };
        self.block.clear_sealed();
        self.pending_blocks.clear();
        let close = if let Some(open) = &mut self.open {
            open.raw += len;
            match &mut open.mode {
                SegmentMode::Inherited(_) => false,
                SegmentMode::Continued(c) => {
                    c.stored += stored_len;
                    c.window_raw += len;
                    c.window_stored += stored_len;
                    let mut stop = c.stored >= c.stored_cap || open.raw >= open.raw_cap;
                    if !stop && c.window_raw >= c.drift_window {
                        // Close once drift consumes more than a quarter of the
                        // pro-rated dictionary savings:
                        // window_stored / window_raw > (prefix_stored + dict_len / 4) / prefix_raw.
                        stop = 4u128 * (c.window_stored as u128) * (c.prefix_raw as u128)
                            > (4u128 * (c.prefix_stored as u128) + (c.dict_len as u128))
                                * (c.window_raw as u128);
                        c.window_raw = 0;
                        c.window_stored = 0;
                    }
                    stop
                }
            }
        } else {
            false
        };
        if close {
            self.open = None;
            if self.raw_target.is_none() {
                self.block_target = RAW_BLOCK_CAP;
            }
        }
    }
    fn cut_segment(&mut self) {
        if self.open.is_some() {
            self.close_segment();
            return;
        }
        self.finish_block();
        if self.output_refused || self.pending_blocks.is_empty() {
            return;
        }
        let codec = self.compressor.codec();
        let dictionary = if codec == Codec::Zstd {
            dictionary::sample(&Segment {
                raw: self.block.sealed(),
                blocks: &self.pending_blocks,
            })
        } else {
            Vec::new()
        };
        self.reblock(&dictionary);
        if self.output_refused {
            return;
        }
        if !self.reserve_output(
            dictionary.len()
                + if codec == Codec::Zstd {
                    SEGMENT_ENTRY_LEN + 32
                } else {
                    0
                },
        ) {
            return;
        }
        let reference = if codec == Codec::Zstd {
            let id = self.segments.len() / SEGMENT_ENTRY_LEN + 1;
            assert!(id < 1 << 24, "segment reference fits in 24 bits");
            self.segments
                .extend_from_slice(&(self.storage.dictionaries_len as u64).to_le_bytes());
            self.segments
                .extend_from_slice(&(dictionary.len() as u32).to_le_bytes());
            self.segments
                .extend_from_slice(&crc32fast::hash(&dictionary).to_le_bytes());
            id as u32
        } else {
            0
        };
        let target = self.block_target;
        // The context prepares the dictionary once for every block.
        self.compressor.begin_segment(&dictionary, target);
        let prefix_raw = self.block.sealed().len();
        let mut prefix_stored = 0usize;
        let mut start = 0;
        let first = self.table.len() / TABLE_ENTRY_LEN - self.pending_blocks.len();
        for i in 0..self.pending_blocks.len() {
            let end = self.pending_blocks[i].0 as usize;
            let Some(stored_len) = self.compress_block(first + i, start..end, reference) else {
                return;
            };
            prefix_stored += stored_len;
            start = end;
        }
        self.storage.dictionary(&dictionary);
        self.block.clear_sealed();
        self.pending_blocks.clear();
        self.block
            .trim_empty(2 * (self.segment_len + RAW_BLOCK_CAP));
        let stored_cap = dictionary.len().saturating_mul(SCOPE_STORED_MULTIPLE);
        let raw_cap = self.segment_len.saturating_mul(SCOPE_MAX_RAW_MULTIPLE);
        if codec == Codec::Zstd
            && !dictionary.is_empty()
            && prefix_stored < stored_cap
            && prefix_raw < raw_cap
        {
            self.open = Some(OpenSegment {
                mode: SegmentMode::Continued(Continuation {
                    stored: prefix_stored,
                    stored_cap,
                    dict_len: dictionary.len(),
                    prefix_raw,
                    prefix_stored,
                    window_raw: 0,
                    window_stored: 0,
                    drift_window: dictionary::SAMPLE_LEN,
                }),
                reference: Some(reference),
                raw: prefix_raw,
                raw_cap,
            });
        } else if codec == Codec::Zstd && self.raw_target.is_none() {
            // The next segment measures its own ratio.
            self.block_target = RAW_BLOCK_CAP;
        }
    }
    /// Compresses the pending bytes of block `number` into its frame and
    /// records the frame's offset in the index. Returns the stored frame
    /// length, or `None` if the output budget refused the frame.
    fn compress_block(
        &mut self,
        number: usize,
        bytes: Range<usize>,
        reference: u32,
    ) -> Option<usize> {
        let offset = self.storage.frames_len;
        let len = bytes.len();
        let codec = self.compressor.codec();
        let stored_len = if codec == Codec::None {
            let frame_len = frame::HEADER_LEN + len;
            if !self.reserve_output(frame_len) {
                return None;
            }
            let block = &self.block.sealed()[bytes];
            let header = frame::header(codec, len, reference, block);
            self.storage.frame_parts(&header, block);
            frame_len
        } else {
            let block = &self.block.sealed()[bytes];
            self.compressor.compress(block, &mut self.frames);
            let header = frame::header(codec, len, reference, &self.frames);
            let frame_len = frame::HEADER_LEN + self.frames.len();
            if !self.reserve_output(frame_len) {
                retain_scratch(&mut self.frames, 2 * RAW_BLOCK_CAP);
                return None;
            }
            self.storage.frame_parts(&header, &self.frames);
            retain_scratch(&mut self.frames, 2 * RAW_BLOCK_CAP);
            frame_len
        };
        if self.raw_target.is_none() && codec == Codec::Zstd {
            self.block_target = self.target_for(len, stored_len);
        }
        self.largest_block = self.largest_block.max(len);
        self.storage
            .compressed(len, stored_len, codec == Codec::Zstd);
        let at = number * TABLE_ENTRY_LEN;
        self.table[at..at + 4].copy_from_slice(
            &u32::try_from(offset)
                .expect("bounded run offset")
                .to_le_bytes(),
        );
        Some(stored_len)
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
    let shared = if (table.len() / TABLE_ENTRY_LEN).is_multiple_of(RESTART_INTERVAL) {
        0
    } else {
        common_prefix_len(index_last_key, last).min(u16::MAX as usize)
    };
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
/// fit in twice the raw bytes plus 128 bytes each. Reserve both a segment
/// dictionary and a possible new oversized segment, and a whole final key.
fn run_has_room(stored: usize, raw: usize, records: usize, keys: usize) -> bool {
    let bound = stored
        .saturating_add(raw.saturating_mul(2))
        .saturating_add(records.saturating_mul(frame::HEADER_LEN + TABLE_ENTRY_LEN + 2 + 128))
        .saturating_add(keys)
        .saturating_add(2 * (dictionary::DICTIONARY_LEN + SEGMENT_ENTRY_LEN + MAX_KEY_LEN))
        .saturating_add(FOOTER_LEN);
    bound <= u32::MAX as usize
}

impl fmt::Debug for RunBuilder {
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
        let builders: [fn() -> RunBuilder; 6] = [
            || RunBuilder::new(Codec::Zstd),
            || RunBuilder::new(Codec::None),
            || RunBuilder::with_target_block_compressed(Codec::Zstd, 1),
            || RunBuilder::with_target_block_compressed(Codec::Zstd, RAW_BLOCK_CAP),
            || RunBuilder::with_raw_block_target(Codec::Zstd, 300),
            || {
                let mut b = RunBuilder::new(Codec::Zstd);
                b.limit_segment_len(RAW_BLOCK_CAP);
                b
            },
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
        (219187, 2312248128),
        (129610, 3750165015),
        (154, 3041926606),
        (115516, 4056658812),
        (1343745, 2356313461),
        (1643566, 522494727),
        (127, 1816919995),
        (18048737, 4042026107),
        (1289805, 1207579870),
        (261442, 2639596885),
        (154, 3041926606),
        (100269, 3724300093),
        (198455, 291469406),
        (100101, 3845299643),
        (154, 3041926606),
        (115433, 4115045105),
        (474194, 4238030057),
        (251026, 3676438057),
        (154, 3041926606),
        (115741, 3886936607),
        (256195, 3853881237),
        (144257, 251206480),
        (154, 3041926606),
        (750881, 3267757372),
    ];
}
