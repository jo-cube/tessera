//! Sorted-run encoding with bounded raw buffers and adaptive block cuts.
//! A builder captures one immutable dictionary for its entire run.
//! The builder adjusts cuts to measured compression. It can copy an eligible
//! oversized singleton frame with its checksum unchanged.

use super::codec::{Codec, Compressor, Encoding, KeysPart, Layout, SPLIT_SHARE};
use super::dictionary::{SAMPLE_CHUNK, SharedDictionary};
use super::filter::{KeyHashes, PrefixHashes};
use super::settled::SettledCounts;
use super::storage::Packing;
use super::words::{self, Packer};
use super::{
    CorruptRun, FOOTER_LEN, FORMAT_VERSION, MAGIC, MAX_BLOCK_SIZE, MAX_RAW_BLOCK_CAP,
    TABLE_ENTRY_LEN, TARGET_BLOCK_LEN, frame, raw_block_cap,
    reader::{BlockSizes, Run},
};
use crate::block::{
    BlockBuilder, BlockPosition, BlockView, BuildError, MAX_KEY_LEN, RESTART_INTERVAL, Value,
    common_prefix_len,
};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge, Ledger};
use std::fmt;
use std::sync::Arc;

/// Reserve space for a streaming builder and its compression context.
pub(crate) fn builder_workspace(block_size: usize) -> usize {
    const CONTEXT_ALLOWANCE: usize = 2 << 20;
    let raw_cap = raw_block_cap(block_size);
    // Streaming single-block builder: open block, sealed/re-cut scratch and
    // frame buffer sized from the configured raw cap, plus open-block
    // metadata entries. A block holding one record longer than the raw cap
    // is charged by its builder while it holds it.
    (CONTEXT_ALLOWANCE + super::codec::CDICT_ALLOWANCE)
        .saturating_add(raw_cap.saturating_mul(6))
        .saturating_add(BlockBuilder::metadata_allowance(raw_cap))
}

/// The raw bytes of recent blocks that decide the next cut, in raw caps. One
/// block says little: a cut that follows each block's own ratio makes blocks
/// of very different lengths, which costs both space and decoded bytes.
const RECENT_CAPS: usize = 16;

/// Totals of sealed blocks.
#[derive(Clone, Copy, Default)]
struct Seen {
    raw: usize,
    stored: usize,
    records: usize,
    values: usize,
}
impl Seen {
    /// Adds a block, giving older ones half the weight whenever the total
    /// exceeds `window` raw bytes.
    fn add(&mut self, block: Self, window: usize) {
        let shift = u32::from(self.raw > window);
        self.raw = (self.raw >> shift) + block.raw;
        self.stored = (self.stored >> shift) + block.stored;
        self.records = (self.records >> shift) + block.records;
        self.values = (self.values >> shift) + block.values;
    }
}

/// An ordinary block may probe its first pair after a delay. A successful
/// trial supplies the next pair's limits. Only an open trial extends the
/// current block past ordinary cuts.
#[derive(Clone, Copy)]
enum Columns {
    After(usize),
    Next(Trial),
    Open(Trial),
}

#[derive(Clone, Copy)]
struct Trial {
    rows: usize,
    warm: bool,
}

impl Trial {
    const FIRST: Self = Self {
        rows: BlockBuilder::COLUMN_ROWS,
        warm: false,
    };

    /// Aim for the stored target and at most one sample chunk decoded.
    /// A fourfold reduction earns a relaxed test on the next block.
    fn following(rows: usize, raw: usize, frame: &Encoded, target: usize) -> Self {
        if frame.decoded * 4 > raw {
            return Self {
                rows: Self::FIRST.rows / 2,
                warm: false,
            };
        }
        let stored_limit = (rows * target + frame.stored / 2) / frame.stored;
        Self {
            rows: stored_limit
                .min(rows * SAMPLE_CHUNK / frame.decoded)
                .clamp(RESTART_INTERVAL, Self::FIRST.rows),
            warm: true,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    Adaptive,
    /// The shorter column cut during replay cannot request another retry.
    Retry,
    /// A forced tail gives no evidence for the next ordinary cut.
    Tail,
}

/// A sealed candidate. Its payload stays in the builder until publication
/// or replay. The stored price includes the frame header.
struct Encoded {
    layout: Layout,
    start: usize,
    decoded: usize,
    stored: usize,
}

/// Only these totals are rebuilt by replay. Run totals and filters
/// already include every input record.
#[derive(Default)]
struct Pending {
    keys: usize,
    payload: usize,
    has_delete: bool,
}

impl Pending {
    fn add(&mut self, key: &[u8], value: Value<'_>) -> usize {
        let payload = super::payload_len(key, value);
        self.keys += key.len();
        self.payload = self.payload.saturating_add(payload);
        self.has_delete |= value == Value::Tombstone;
        payload
    }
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
    target: usize,
    /// Raw block cap derived from the stored target.
    raw_cap: usize,
    raw_target: Option<usize>,
    /// Estimated raw length; adaptive Zstd starts at the raw cap.
    block_target: usize,
    /// Once set, ordinary cuts cannot trigger another calibration replay.
    /// The ordinary history can still be empty after extended prefixes.
    calibrated: bool,
    /// Source-size hint last passed to the compressor (0 before init).
    hint_len: usize,
    compressor: Compressor<'d>,
    /// The open block, sealed one block at a time into its scratch buffer.
    block: BlockBuilder,
    columns: Columns,
    pending: Pending,
    column_workspace: Option<Charge>,
    packing: Option<Box<(Packer, Charge)>>,
    word_sources: Vec<(u64, bool)>,
    /// Both layouts inform later ordinary cuts.
    recent: Seen,
    /// Only ordinary frames and their initial sample price a column trial.
    ordinary: Seen,
    frames: Vec<u8>,
    storage: Packing,
    /// When sampling, return the blocks before frame compression.
    samples: Option<Vec<(Box<[u8]>, usize)>>,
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
    column_expansion: u64,
    key_hashes: KeyHashes,
    /// The key prefixes' hashes, if the run gets a prefix filter.
    prefix_hashes: Option<PrefixHashes>,
    /// Per indexed block, its `(records, payload_bytes)` if all have
    /// a value, otherwise `(0, 0)`.
    settled: Vec<(u32, usize)>,
    /// The ledger the pool charges, which also holds [`Self::oversized`].
    ledger: Arc<Ledger>,
    /// Build workspace charged while the open block holds one record longer
    /// than the raw cap; see [`Self::charge_oversized`].
    oversized: Option<Charge>,
}

impl<'d> RunBuilder<'d> {
    pub(crate) fn batch_accounting(&mut self) {
        self.storage.batch_accounting();
    }

    pub(crate) fn in_pool(encoding: impl Into<Encoding>, target: usize, pool: &ChunkPool) -> Self {
        let encoding = encoding.into();
        let target = target.clamp(1, MAX_BLOCK_SIZE);
        let mut compressor = Compressor::new(encoding);
        compressor.keys_limit = target / SPLIT_SHARE;
        Self {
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
            columns: Columns::After(if encoding.codec == Codec::Zstd {
                0
            } else {
                usize::MAX
            }),
            pending: Pending::default(),
            column_workspace: None,
            packing: None,
            word_sources: Vec::new(),
            recent: Seen::default(),
            ordinary: Seen::default(),
            frames: Vec::new(),
            storage: Packing::new(pool),
            samples: None,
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
            column_expansion: 0,
            key_hashes: KeyHashes::new(),
            prefix_hashes: None,
            settled: Vec::new(),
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
    /// The raw length to cut at next, judged by the blocks in `seen`. It is
    /// the length that reaches the stored target. A dictionary lets blocks
    /// reach that target with many times more raw bytes, all of which a hit
    /// decodes, so with one a block is cut earlier:
    ///
    /// - Small values: once the values besides the one a hit wants take up
    ///   twice the target.
    /// - Values so large that this would leave fewer than four records to
    ///   share the cost of a block: leave a fifth of the target free for
    ///   variation, but keep room for four average records if they fit.
    fn target_for(&self, seen: Seen, gains_from_length: bool) -> usize {
        let filled = self.target.saturating_mul(seen.raw) / seen.stored.max(1);
        let others = 2 * self.target;
        let target = if self.compressor.dictionary.is_none() || seen.values == 0 {
            filled
        } else if others.saturating_mul(seen.records) < 3 * seen.values {
            let four = seen.raw.saturating_mul(4) / seen.records;
            (filled / 5 * 4).max(four.min(filled))
        } else if gains_from_length {
            filled
        } else {
            let record = seen.raw / seen.records;
            filled.min(record + others.saturating_mul(seen.raw) / seen.values)
        };
        target.clamp(1, self.raw_cap)
    }
    /// What the block just sealed tells about the next cut.
    fn seen(&self, raw: usize, stored: usize) -> Seen {
        let (records, values) = self.block.sealed_values();
        Seen {
            raw,
            stored,
            records,
            values,
        }
    }
    /// Keep the compressor's observations between independent samples.
    pub(crate) fn sampler(encoding: Encoding, target: usize) -> Self {
        let mut builder = Self::in_pool(encoding, target, &ChunkPool::with_slots(0, 1));
        builder.limit_filter_build_bytes(0);
        builder.samples = Some(Vec::new());
        builder
    }

    /// Distant neighbours must not share a block or a failed column probe.
    pub(crate) fn end_place(&mut self) {
        self.flush_open_block();
        if self.word_id().is_none() {
            self.columns = Columns::After(0);
        }
    }

    /// Running trial cost after ending a place. Index separators can
    /// shorten when the next block starts.
    pub(crate) fn placed_bytes(&self) -> usize {
        self.storage.frames_len + self.table.len() + self.keys.len()
    }

    pub(crate) fn samples(&mut self) -> impl Iterator<Item = (Box<[u8]>, usize)> {
        self.end_place();
        self.record_count = 0;
        self.keys.clear();
        self.samples.as_mut().unwrap().drain(..)
    }

    /// Adds one record in strictly increasing key order.
    pub fn add(&mut self, key: &[u8], value: Value<'_>) -> Result<(), BuildError> {
        BlockBuilder::check_limits(key, value)?;
        if let Value::Bytes(v) = value
            && let Some(words) = self.compressor.dictionary.and_then(|d| d.words.as_deref())
        {
            let mut packing = self.packing.take().unwrap_or_else(|| {
                Box::new((
                    Packer::default(),
                    self.ledger.charge(Account::BuildWorkspace, 0),
                ))
            });
            packing.0.pack(words, key, v);
            packing
                .1
                .resize(size_of_val(&*packing) + packing.0.capacity());
            let result = self.add_encoded(key, Value::Bytes(&packing.0.out));
            self.packing = Some(packing);
            return result;
        }
        self.add_encoded(key, value)
    }

    /// Value bytes already in the destination dictionary's representation.
    pub(crate) fn add_encoded(&mut self, key: &[u8], value: Value<'_>) -> Result<(), BuildError> {
        let common = if self.record_count > 0 {
            let last_key = self.block.last_key();
            let common = common_prefix_len(last_key, key);
            let key_ord = last_key.get(common).cmp(&key.get(common));
            match key_ord {
                std::cmp::Ordering::Less => common,
                std::cmp::Ordering::Equal => return Err(BuildError::DuplicateKey),
                std::cmp::Ordering::Greater => return Err(BuildError::OutOfOrder),
            }
        } else {
            0
        };
        // Reserve index room even if the open block is re-cut into singletons.
        let buffered_records = self.block.len();
        let buffered_keys = self
            .pending
            .keys
            .saturating_add(buffered_records.saturating_mul(2));
        if !index_has_room(
            self.table.len() / TABLE_ENTRY_LEN + buffered_records,
            self.keys.len().saturating_add(buffered_keys),
        ) {
            return Err(BuildError::RunFull);
        }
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
            self.block
                .encoded_len()
                .saturating_add(BlockBuilder::single_len(key, value)),
            buffered_records + 1,
            buffered_keys.saturating_add(key.len() + 2),
        ) {
            return Err(BuildError::RunFull);
        }
        if self.block.len() == 1 && self.raw_target.is_none() {
            self.probe_pair(key, value);
        }
        let mut projection = self.block.project_with_common(key, value, common);
        while !self.block.is_empty() && self.cuts_before(key, value, projection.after) {
            self.emit_open_block(Cut::Adaptive);
            projection = self.block.project_with_common(key, value, common);
        }
        if self.block.is_empty() {
            self.shorten_index(key);
        }
        self.block.append_projected(key, value, projection)?;
        if !matches!(self.columns, Columns::Open(_)) {
            self.charge_oversized();
        }
        if self.record_count == 0 {
            self.keys.extend_from_slice(key);
            self.min_key_len = key.len();
            self.charge_output();
        }
        let payload = self.count_payload(key, value);
        self.payload_bytes = self.payload_bytes.saturating_add(payload);
        self.logical_len = self
            .logical_len
            .saturating_add(payload.saturating_add(super::RECORD_INPUT_OVERHEAD));
        self.reclaimable |= value == Value::Tombstone;
        self.record_count += 1;
        self.key_hashes.add(key);
        if let Some(prefixes) = &mut self.prefix_hashes {
            prefixes.add(key);
        }
        Ok(())
    }
    fn count_payload(&mut self, key: &[u8], value: Value<'_>) -> usize {
        if let Value::Bytes(v) = value
            && self.word_id().is_some()
        {
            let payload = key.len() + words::original(v);
            self.pending.keys += key.len();
            self.pending.payload += payload;
            return payload;
        }
        self.pending.add(key, value)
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
    fn probe_pair(&mut self, key: &[u8], value: Value<'_>) {
        let trial = match self.columns {
            Columns::After(at) if self.record_count < at => return,
            Columns::After(_) => Trial::FIRST,
            // A shorter replay can leave a single row in an open trial.
            Columns::Next(trial) | Columns::Open(trial) => trial,
        };
        if BlockBuilder::column_row(key, value) && self.block.try_columns(value, trial.warm) {
            self.columns = Columns::Open(trial);
            // Covers the extended block, replay, field slices and program.
            self.column_workspace
                .get_or_insert_with(|| self.ledger.charge(Account::BuildWorkspace, 2 << 20));
        } else {
            self.cool_columns(trial.warm);
        }
    }

    /// After losing a warm stretch, try a cold pair immediately. Otherwise
    /// double the distance from the start, up to 64 full blocks. Once
    /// columns have paid here, wait only one restart span.
    fn cool_columns(&mut self, warm: bool) {
        let skip = if warm {
            0
        } else if self.column_expansion == 0 {
            self.record_count.min(64 * BlockBuilder::COLUMN_ROWS)
        } else {
            RESTART_INTERVAL
        };
        self.columns = Columns::After(self.record_count.saturating_add(skip));
    }

    /// Whether the open block ends before this record.
    fn cuts_before(&self, key: &[u8], value: Value<'_>, projected: usize) -> bool {
        if let Columns::Open(trial) = self.columns {
            return self.block.len() >= trial.rows
                || projected > MAX_RAW_BLOCK_CAP
                || !BlockBuilder::column_row(key, value);
        }
        let target = self.block_target;
        if self.raw_target.is_some() {
            let record_len = key.len()
                + match value {
                    Value::Bytes(v) => v.len(),
                    Value::Tombstone => 0,
                };
            record_len >= target
                || self.block.encoded_len() + record_len / 2 >= target
                || projected > self.raw_cap
        } else if projected <= target {
            false
        } else if projected > self.raw_cap
            || self.compressor.codec() != Codec::Zstd
            || (self.block.len() > 1 && self.block.encoded_len() <= target)
        {
            true
        } else {
            // A singleton's ratio cannot tell us what its neighbours add.
            // Extend only that cut. The first row pays for its prefix once.
            // Allow an eighth of the target for the other rows, priced
            // like this one including its key and metadata.
            let shared = self.block.shared_prefix(value);
            let added = projected - self.block.encoded_len() - shared;
            added > shared || added.saturating_mul(self.block.len()) > self.target / 8
        }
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
        if self.word_id().is_some() {
            // Leave half the hit budget for reconstructing values.
            self.target = self.target.div_ceil(2);
            self.raw_cap = self.raw_cap.min(raw_block_cap(self.target));
            self.block_target = self.raw_cap;
            self.columns = Columns::After(usize::MAX);
        }
    }

    /// A source names its own immutable spelling table. Compare the
    /// prefix once per source, even for interleaved winners after recovery.
    pub(super) fn encoded_value(
        &mut self,
        source: &SharedDictionary,
        value: &[u8],
        out: &mut Vec<u8>,
    ) -> bool {
        out.clear();
        let Some(target) = self.compressor.dictionary.and_then(|d| d.words.as_deref()) else {
            return false;
        };
        let Some(words) = source.words.as_deref() else {
            return false;
        };
        if self.dictionary_id() == Some(source.id) {
            return true;
        }
        let compatible =
            if let Some((_, ok)) = self.word_sources.iter().find(|(id, _)| *id == source.id) {
                *ok
            } else {
                let ok = target.bytes.starts_with(&words.bytes);
                self.word_sources.push((source.id, ok));
                self.charge_output();
                ok
            };
        compatible && (target.bytes.len() == words.bytes.len() || target.recode(value, out))
    }

    fn word_id(&self) -> Option<u64> {
        self.compressor
            .dictionary
            .filter(|d| d.words.is_some())
            .map(|d| d.id)
    }

    pub(crate) fn dictionary_id(&self) -> Option<u64> {
        self.compressor.dictionary.map(|d| d.id)
    }

    /// After the fold has resolved age and deletions, an oversized
    /// singleton would form a block of its own again. Keep its frame.
    pub(crate) fn copy_large_winner(
        &mut self,
        merge: &super::MergeCursor<'_>,
        room: usize,
    ) -> Result<Option<usize>, CorruptRun> {
        if self.compressor.codec() != Codec::Zstd
            || !self.key_hashes.disabled()
            || self.prefix_hashes.is_some()
        {
            return Ok(None);
        }
        let Some((frame, payload)) = merge.current_run().oversized_singleton(self.raw_cap) else {
            return Ok(None);
        };
        let weight = payload + super::RECORD_INPUT_OVERHEAD;
        if weight > room
            || frame.codec != Codec::Zstd
            || self.dictionary_id() != frame.dictionary.map(|d| d.id)
            || (self.raw_target.is_none()
                && !self.block.is_empty()
                && frame.decoded_len >= self.target.saturating_mul(4)
                && self.block.encoded_len() < frame.decoded_len / 2)
        {
            return Ok(None);
        }
        let (key, _) = merge.current_key().unwrap();
        // Repeated copies can interrupt every block before it reaches the
        // initial raw cap. Calibrate and re-cut the first substantial prefix.
        // Short tails compress poorly and must not shrink an established target.
        if matches!(self.columns, Columns::Open(_))
            || (!self.calibrated && self.block.encoded_len() >= self.target)
        {
            self.flush_open_block();
        } else {
            self.emit_open_block(Cut::Tail);
        }
        let stored = self
            .storage
            .frames_len
            .saturating_add(self.table.len())
            .saturating_add(self.keys.len())
            .saturating_add(frame::HEADER_LEN + frame.stored.len());
        let key_bytes = 2 * key.len();
        if !index_has_room(
            self.table.len() / TABLE_ENTRY_LEN,
            self.keys.len().saturating_add(key_bytes),
        ) || !run_has_room(stored, 0, 1, key_bytes)
        {
            return Ok(None);
        }
        let header = frame.verified_header()?;
        let offset = u32::try_from(self.storage.frames_len).expect("bounded run offset");
        self.storage.reused(frame::HEADER_LEN + frame.stored.len());
        self.storage.frame_parts(&header, frame.stored);
        if self.record_count == 0 {
            self.keys.extend_from_slice(key);
            self.min_key_len = key.len();
        }
        self.shorten_index(key);
        push_index(
            &mut self.keys,
            &mut self.table,
            &mut self.index_last_key,
            key,
            offset,
        );
        self.settled.push((1, payload));
        if self.word_id().is_some() {
            self.column_expansion += payload.saturating_sub(frame.decoded_len) as u64;
        }
        self.record_count += 1;
        self.block.set_last_key(key);
        self.largest_block = self.largest_block.max(frame.decoded_len);
        self.sample_weight += frame.decoded_len.min(SAMPLE_CHUNK) as u64;
        self.raw_block_bytes += frame.decoded_len as u64;
        self.payload_bytes = self.payload_bytes.saturating_add(payload);
        self.logical_len = self.logical_len.saturating_add(weight);
        self.charge_output();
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

    pub(crate) fn limit_filter_build_bytes(&mut self, bytes: usize) {
        self.key_hashes.limit_to(bytes / size_of::<u64>());
    }
    pub fn finish(mut self) -> Run {
        self.flush_open_block();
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
        let dictionary = self.compressor.dictionary.cloned();
        drop((
            self.block,
            self.frames,
            self.compressor,
            self.index_last_key,
        ));
        let index_offset = self.storage.frames_len;
        let dictionary_id = dictionary.as_ref().map_or(0, |d| d.id);
        let total = index_offset + self.table.len() + self.keys.len() + FOOTER_LEN;
        assert!(u32::try_from(total).is_ok(), "bounded run size");
        let mut checksum = crc32fast::Hasher::new();
        checksum.update(&dictionary_id.to_le_bytes());
        checksum.update(&self.table);
        checksum.update(&self.keys);
        let index_crc = checksum.finalize();
        let blocks = (self.table.len() / TABLE_ENTRY_LEN) as u32;
        let mut data = self.table;
        data.reserve_exact(self.keys.len() + FOOTER_LEN);
        data.extend_from_slice(&self.keys);
        drop(self.keys);
        data.extend_from_slice(&(index_offset as u32).to_le_bytes());
        data.extend_from_slice(&(self.record_count as u64).to_le_bytes());
        data.extend_from_slice(&blocks.to_le_bytes());
        data.extend_from_slice(&(self.min_key_len as u32).to_le_bytes());
        data.extend_from_slice(&dictionary_id.to_le_bytes());
        data.extend_from_slice(&index_crc.to_le_bytes());
        data.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        data.extend_from_slice(&MAGIC.to_le_bytes());
        let (data, charge) = self.storage.finish(data.into_boxed_slice());
        Run::from_builder(
            data,
            charge,
            dictionary,
            (
                self.key_hashes.finish(),
                (self.prefix_hashes).and_then(|hashes| hashes.finish(self.record_count)),
            ),
            self.reclaimable,
            BlockSizes {
                logical_len: self.logical_len,
                payload_bytes: self.payload_bytes,
                largest_block: self.largest_block,
                sample_weight: self.sample_weight,
                raw_block_bytes: self.raw_block_bytes,
                column_expansion: self.column_expansion,
                settled: SettledCounts::from_blocks(&self.settled),
            },
        )
    }

    /// Replay a rejected block through ordinary cuts or a shorter
    /// column cut. Leave the last partial block open.
    fn recut(&mut self) {
        let (raw, start) = self.block.take_sealed();
        let view = BlockView::open(&raw[start..]).expect("built block");
        let mut cursor = BlockPosition::new();
        let mut first_record = true;
        while let Some(record) = cursor.next_record(view).expect("built record") {
            let mut p = self.block.project(record.key, record.value);
            while !self.block.is_empty() && self.cuts_before(record.key, record.value, p.after) {
                let cut = match self.columns {
                    Columns::Open(_) => Cut::Retry,
                    _ => Cut::Adaptive,
                };
                self.emit_open_block(cut);
                p = self.block.project(record.key, record.value);
            }
            if !first_record && self.block.is_empty() {
                self.shorten_index(record.key);
            }
            first_record = false;
            self.block
                .append_projected(record.key, record.value, p)
                .expect("one record fits");
            self.count_payload(record.key, record.value);
        }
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
    /// A calibration cut may leave a partial block. Flush that too
    /// before a copied frame or the end of a run.
    fn flush_open_block(&mut self) {
        self.emit_open_block(Cut::Adaptive);
        // Rejection can still leave the first ordinary block to calibrate.
        while !self.block.is_empty() {
            self.emit_open_block(if self.calibrated {
                Cut::Tail
            } else {
                Cut::Adaptive
            });
        }
    }

    /// Compare the first column trial with an ordinary block of the
    /// same records. The column frame is still available on either
    /// outcome, including when its rows must go through ordinary cuts.
    fn ordinary_sample(&mut self) -> (Seen, bool) {
        let view = BlockView::open(self.block.sealed()).expect("built block");
        let mut cursor = BlockPosition::new();
        let mut sample = BlockBuilder::new();
        while let Some(row) = cursor.next_record(view).expect("built record") {
            let p = sample.project(row.key, row.value);
            if p.after > self.raw_cap && !sample.is_empty() {
                break;
            }
            sample
                .append_projected(row.key, row.value, p)
                .expect("one record fits");
        }
        let raw = sample.encoded_len();
        sample.seal_packed(self.compressor.dictionary.is_some());
        let mut bytes = Vec::new();
        let (_, start) =
            self.compressor
                .encode_zstd(sample.sealed(), sample.sealed_keys_len(), &mut bytes);
        let (records, values) = sample.sealed_values();
        let seen = Seen {
            raw,
            stored: frame::HEADER_LEN + bytes.len() - start,
            records,
            values,
        };
        (seen, sample.sealed_gains_from_length())
    }

    /// Compare stored bytes per input byte. Give a short ordinary
    /// sample credit for the rest of the cut it predicts. Keep that
    /// price until there is another ordinary observation.
    fn columns_pay(&mut self, raw: usize, stored: usize) -> bool {
        let cheaper = |sample: Seen, cut: usize| {
            stored as u64 * (sample.raw.max(cut) as u64) < sample.stored as u64 * raw as u64
        };
        // Calibration can recut the entire first block into extended
        // prefixes. Those cuts tell us no ordinary price.
        if self.ordinary.records != 0 {
            return cheaper(self.ordinary, self.block_target);
        }
        let (sample, gains_from_length) = self.ordinary_sample();
        let cut = self.raw_cap.min(sample.raw * self.target / sample.stored);
        if !cheaper(sample, cut) {
            return false;
        }
        self.calibrated = true;
        self.ordinary = sample;
        self.recent = sample;
        self.block_target = self.target_for(sample, gains_from_length);
        true
    }

    /// Decide a whole block before publishing any of its bytes. A rejected
    /// candidate is itself the replay source. Recuts are bounded: a shorter
    /// trial can only fall back to ordinary cuts, and ordinary calibration
    /// marks itself complete before it can recut.
    fn emit_open_block(&mut self, cut: Cut) {
        let rows = self.block.len();
        if rows == 0 {
            return;
        }
        let pending = std::mem::take(&mut self.pending);
        let raw = self.block.encoded_len();
        let frame = match self.columns {
            Columns::Open(trial) => {
                debug_assert!(!pending.has_delete);
                self.column_frame(cut, trial, rows, raw, pending.payload)
            }
            _ => self.ordinary_frame(cut, raw),
        };
        if let Some(frame) = frame {
            let settled = if pending.has_delete {
                (0, 0)
            } else {
                (u32::try_from(rows).expect("bounded block"), pending.payload)
            };
            if self.word_id().is_some() {
                self.column_expansion += pending.payload.saturating_sub(frame.decoded) as u64;
            }
            self.write_frame(frame, settled);
        } else {
            self.recut();
        }
    }

    /// Test the decoded saving first, then the stored size and price.
    /// Only a trial that shares enough but overshoots the stored target
    /// can request a shorter replay.
    fn column_frame(
        &mut self,
        cut: Cut,
        trial: Trial,
        rows: usize,
        raw: usize,
        payload: usize,
    ) -> Option<Encoded> {
        self.prepare_compressor(false);
        // Require a sixteenfold saving including keys on entry. An
        // oversized trial can establish sharing before the first write.
        let cap = if self.column_expansion == 0 && !trial.warm {
            self.raw_cap.min(raw / 16)
        } else {
            self.raw_cap
        };
        if !self.block.seal_columns(&mut self.frames, cap, trial.warm) {
            self.cool_columns(trial.warm);
            self.block.seal();
            return None;
        }
        let frame = self.encode();
        let next = Trial::following(rows, raw, &frame, self.target);
        if frame.stored > 2 * self.target {
            if cut == Cut::Adaptive && next.warm && next.rows < rows {
                self.columns = Columns::Open(next);
            } else {
                self.cool_columns(false);
            }
            return None;
        }
        if !self.columns_pay(raw, frame.stored) {
            self.cool_columns(false);
            return None;
        }
        // Continue cutting the remaining replay rows at the new estimate.
        // Fresh input starts with an ordinary row and probes the next pair.
        self.columns = if cut == Cut::Retry && next.warm {
            Columns::Open(next)
        } else {
            Columns::Next(next)
        };
        self.recent.add(
            Seen {
                raw,
                stored: frame.stored,
                records: rows,
                values: payload,
            },
            RECENT_CAPS * self.raw_cap,
        );
        self.column_expansion += payload.saturating_sub(frame.decoded) as u64;
        Some(frame)
    }

    fn ordinary_frame(&mut self, cut: Cut, raw: usize) -> Option<Encoded> {
        if self.compressor.codec() == Codec::None {
            self.block.seal();
            return Some(Encoded {
                layout: Layout::default(),
                start: 0,
                decoded: raw,
                stored: frame::HEADER_LEN + raw,
            });
        }
        // A singleton cannot establish the first ordinary target.
        let adapt = cut == Cut::Adaptive
            && self.raw_target.is_none()
            && (self.calibrated || self.block.len() > 1);
        let calibrate = adapt && !self.calibrated;
        self.prepare_compressor(calibrate);
        self.block.seal_packed(self.compressor.dictionary.is_some());
        let frame = self.encode();
        if !adapt {
            return Some(frame);
        }
        let seen = self.seen(raw, frame.stored);
        let gains = self.block.sealed_gains_from_length();
        if calibrate {
            self.calibrated = true;
            self.block_target = self.target_for(seen, gains);
            if self.block_target < raw {
                self.compressor.set_hint(self.block_target);
                self.hint_len = self.block_target;
                return None;
            }
        }
        // An extended prefix says little about unrelated values. Feeding
        // it back would also hide the same sharing at the next cut.
        if seen.records == 1 || raw <= self.block_target {
            self.ordinary.add(seen, RECENT_CAPS * self.raw_cap);
            self.recent.add(seen, RECENT_CAPS * self.raw_cap);
            self.block_target = self.target_for(self.recent, gains);
        }
        Some(frame)
    }

    fn prepare_compressor(&mut self, calibrate: bool) {
        if self.hint_len == 0 || calibrate {
            self.compressor.begin_segment(self.block_target);
            self.hint_len = self.block_target;
        } else if self.block_target > self.hint_len.saturating_mul(2)
            || self.block_target.saturating_mul(2) < self.hint_len
        {
            self.compressor.set_hint(self.block_target);
            self.hint_len = self.block_target;
        }
    }

    fn encode(&mut self) -> Encoded {
        let (layout, start) = self.compressor.encode_zstd(
            self.block.sealed(),
            self.block.sealed_keys_len(),
            &mut self.frames,
        );
        Encoded {
            layout,
            start,
            decoded: self.block.sealed().len(),
            stored: frame::HEADER_LEN + self.frames.len() - start,
        }
    }

    fn write_frame(&mut self, frame: Encoded, settled: (u32, usize)) {
        if let Some(samples) = &mut self.samples {
            samples.push((self.block.sealed().into(), settled.1));
            self.block.clear_sealed();
            self.oversized = None;
            return;
        }
        let codec = self.compressor.codec();
        let len = frame.decoded;
        let offset = u32::try_from(self.storage.frames_len).expect("bounded run offset");
        let stored = if codec == Codec::Zstd {
            &self.frames[frame.start..]
        } else {
            self.block.sealed()
        };
        let header = frame::header(codec, frame.layout, len, stored);
        self.storage.frame_parts(&header, stored);
        // Only output from the codec has an omitted frame header.
        self.storage.compressed(len, frame.stored, frame.start != 0);
        push_index(
            &mut self.keys,
            &mut self.table,
            &mut self.index_last_key,
            self.block.last_key(),
            offset,
        );
        self.settled.push(settled);
        self.largest_block = self.largest_block.max(len);
        self.sample_weight += len.min(SAMPLE_CHUNK) as u64;
        self.raw_block_bytes += len as u64;
        self.charge_output();
        self.block.clear_sealed();
        let value_cap = if self.column_workspace.is_some() {
            MAX_RAW_BLOCK_CAP
        } else {
            self.raw_cap
        };
        self.block.trim_empty(2 * self.raw_cap, 2 * value_cap);
        retain_scratch(&mut self.frames, 2 * self.raw_cap);
        self.oversized = None;
    }

    fn charge_output(&mut self) {
        self.storage.metadata(
            self.table.capacity()
                + self.keys.capacity()
                + self.word_sources.capacity() * size_of::<(u64, bool)>()
                + self.settled.capacity() * size_of::<(u32, usize)>(),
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
    use crate::run::TARGET_BLOCK_COMPRESSED;

    impl<'d> RunBuilder<'d> {
        pub(crate) fn new(encoding: impl Into<Encoding>) -> Self {
            Self::with_target_block_compressed(encoding, TARGET_BLOCK_COMPRESSED)
        }

        pub(crate) fn with_target_block_compressed(
            encoding: impl Into<Encoding>,
            target: usize,
        ) -> Self {
            Self::in_pool(encoding, target, &ChunkPool::new(0))
        }

        /// Fixed targets used by physical reader tests, including tiny blocks.
        pub(crate) fn with_raw_block_target(encoding: impl Into<Encoding>, target: usize) -> Self {
            let mut builder = Self::with_target_block_compressed(encoding, MAX_BLOCK_SIZE);
            builder.raw_target = Some(target.clamp(1, builder.raw_cap));
            builder.block_target = target.clamp(1, builder.raw_cap);
            builder.calibrated = true;
            builder
        }

        pub(crate) fn len(&self) -> usize {
            self.record_count
        }

        pub(crate) fn is_empty(&self) -> bool {
            self.record_count == 0
        }
    }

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
                builder.add(b"key", Value::Bytes(b"v")),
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
            builder.add(&key, Value::Bytes(&value)).unwrap();
        }
        assert_eq!(builder.block.len(), 250);
        // Leave room for the raw bytes and key bytes without the 2-byte index
        // header per buffered record.
        let raw = builder.block.encoded_len() + 250;
        let headroom = raw * 2
            + (builder.block.len() + 1) * (frame::HEADER_LEN + TABLE_ENTRY_LEN + 2 + 128)
            + builder.pending.keys
            + 100
            + 2 * MAX_KEY_LEN
            + FOOTER_LEN;
        builder.storage.frames_len = LIMIT - headroom - builder.table.len() - builder.keys.len();
        let mut next = vec![b'k'; 96];
        next.extend_from_slice(&250u32.to_be_bytes());
        assert_eq!(
            builder.add(&next, Value::Bytes(&value)),
            Err(BuildError::RunFull)
        );
    }

    #[test]
    fn a_hard_prefix_does_not_split_repeated_values_into_singletons() {
        let mut state = 13u64;
        let mut text = |len| {
            (0..len)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    b'a' + (state >> 60) as u8
                })
                .collect::<Vec<_>>()
        };
        for width in [1200, 3000] {
            let mut builder = RunBuilder::new(Codec::Zstd);
            let mut rows = Vec::new();
            let common = text(width - 16);
            for i in 0..512u32 {
                let mut value = if i < 64 {
                    text(width - 16)
                } else {
                    common.clone()
                };
                value.extend(text(16));
                builder.add(&i.to_be_bytes(), Value::Bytes(&value)).unwrap();
                rows.push(value);
            }
            let run = Run::recover(builder.finish().as_bytes()).unwrap();
            assert!(!run.has_columns());
            assert!(run.block_count() < rows.len() / 2);
            let mut lookup = crate::run::LookupWorkspace::default();
            let mut ws = crate::run::ReadWorkspace::new();
            let mut scan = run.cursor(&mut ws);
            for (i, expected) in rows.iter().enumerate() {
                let key = (i as u32).to_be_bytes();
                let value = Value::Bytes(expected);
                assert_eq!(run.get(&key, &mut lookup).unwrap(), Some(value));
                let row = scan.next_record().unwrap().unwrap();
                assert_eq!((row.key, row.value), (key.as_slice(), value));
            }
            assert!(scan.next_record().unwrap().is_none());
        }
    }

    #[test]
    fn column_cuts_limit_stored_bytes_without_a_dictionary() {
        // The common text shrinks away, but a full directory of varying
        // fields still takes several times the stored target.
        let values: Vec<_> = (0..513u64)
            .map(|i| {
                let id = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                format!("body={};id={id:016x};", "ab".repeat(400))
            })
            .collect();
        let pack = |target| {
            let mut b = RunBuilder::with_target_block_compressed(Codec::Zstd, target);
            for (i, text) in values.iter().enumerate() {
                b.add(&i.to_be_bytes(), Value::Bytes(text.as_bytes()))
                    .unwrap();
            }
            let run = b.finish();
            let reopened = Run::recover(run.as_bytes()).unwrap();
            assert_eq!(reopened.column_expansion(), run.column_expansion());
            reopened
        };
        // At the smaller target even one restart span is too long.
        assert!(!pack(64).has_columns());
        let target = 512;
        let reopened = pack(target);
        let mut ws = crate::run::ReadWorkspace::new();
        let first = reopened.sample_block(0, &mut ws).unwrap();
        assert_ne!(first[0] & crate::block::COLUMNS, 0);
        for i in 0..reopened.block_count() {
            if reopened.sample_block(i, &mut ws).unwrap()[0] & crate::block::COLUMNS != 0 {
                let frame = reopened.view().frame(i).unwrap();
                assert!(frame::HEADER_LEN + frame.stored.len() <= 2 * target);
            }
        }
        let mut scan = reopened.cursor(&mut ws);
        for (i, text) in values.iter().enumerate() {
            let record = scan.next_record().unwrap().unwrap();
            assert_eq!(record.key, i.to_be_bytes());
            assert_eq!(record.value, Value::Bytes(text.as_bytes()));
        }
        assert!(scan.next_record().unwrap().is_none());
    }

    #[test]
    fn an_ordinary_sample_sets_the_cut_from_its_own_layout() {
        let dictionary = crate::run::tests::dictionary::trained(7, Ledger::new());
        let mut b = RunBuilder::new(Codec::Zstd);
        b.set_dictionary(Some(&dictionary));
        for i in 0..128u8 {
            let key = format!("{i:03}-{i}");
            let text = format!("body={};n={key};", "ab".repeat(290));
            b.add(key.as_bytes(), Value::Bytes(text.as_bytes()))
                .unwrap();
        }
        b.flush_open_block();
        assert!(b.column_expansion > 0);
        // The ordinary prefix has small values of different lengths.
        // It pays for decoding its other values even though the column
        // header carries a common tag.
        let sample = b.ordinary;
        let expected = sample.raw / sample.records + 2 * b.target * sample.raw / sample.values;
        assert_eq!(b.block_target, expected);
    }

    #[test]
    fn an_extended_first_cut_leaves_columns_a_price_to_beat() {
        let mut b = RunBuilder::with_target_block_compressed(Codec::Zstd, 128);
        let mut rng = crate::test_support::Rng(33);
        let text: Vec<u8> = (0..4000).map(|_| rng.next() as u8).collect();
        // One copy nearly fills the raw cap's first half. The two
        // together calibrate below a single row but share their prefix,
        // so the extended pair contributes no ordinary observation.
        for i in 0..2 {
            b.add(&[i], Value::Bytes(&text)).unwrap();
        }
        for i in 2..130 {
            b.add(&[i], Value::Bytes(&[7; 512])).unwrap();
        }
        assert!(b.calibrated);
        assert_eq!(b.ordinary.records, 0);
        let run = b.finish();
        let run = Run::recover(run.as_bytes()).unwrap();
        assert!(run.has_columns());
        assert_eq!(run.len(), 130);
    }

    #[test]
    fn interrupted_column_trials_release_workspace_and_preserve_each_row() {
        let mut rows = Vec::new();
        for i in 0..132u16 {
            let mut key = i.to_be_bytes().to_vec();
            let id = u64::from(i).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let value = match i {
                16 | 128 => Some(Vec::new()),
                129 => None,
                130 => {
                    key.resize(256, 0);
                    Some(vec![1; 4097])
                }
                _ => Some(format!("body={};id={id:016x};", "ab".repeat(400)).into_bytes()),
            };
            rows.push((key, value));
        }
        // Exercise a short tail either side of a restart, the full trial
        // with a singleton group, and a one-row rest before a deletion.
        for target in [64, 512] {
            for end in [2, 15, 16, 17, 31, 32, 127, 128, 129, 130, 131, 132] {
                let pool = ChunkPool::new(0);
                let build = || {
                    let mut b = RunBuilder::in_pool(Codec::Zstd, target, &pool);
                    for (key, value) in &rows[..end] {
                        b.add(key, value.as_deref().map_or(Value::Tombstone, Value::Bytes))
                            .unwrap();
                    }
                    assert!(pool.ledger().held(Account::BuildWorkspace) > 0);
                    b
                };
                drop(build());
                assert_eq!(pool.ledger().used(), 0);
                let run = build().finish();
                assert_eq!(pool.ledger().held(Account::BuildWorkspace), 0);
                let recovered = Run::recover(run.as_bytes()).unwrap();
                assert_eq!(run.len(), end);
                assert_eq!(run.logical_len(), recovered.logical_len());
                assert_eq!(run.column_expansion(), recovered.column_expansion());
                assert_eq!(run.reclaimable(), end > 129);
                for i in 0..run.block_count() {
                    assert_eq!(
                        run.view().settled_block(i),
                        recovered.view().settled_block(i)
                    );
                }
                let mut ws = crate::run::ReadWorkspace::new();
                let mut scan = recovered.cursor(&mut ws);
                for (key, value) in &rows[..end] {
                    let row = scan.next_record().unwrap().unwrap();
                    assert_eq!(row.key, key);
                    assert_eq!(
                        row.value,
                        value.as_deref().map_or(Value::Tombstone, Value::Bytes)
                    );
                }
                assert!(scan.next_record().unwrap().is_none());
            }
        }
    }

    #[test]
    fn rejected_columns_preserve_the_ordinary_cuts() {
        for count in [3, 29, 128] {
            let pack = |probe: bool| {
                let mut b = RunBuilder::new(Codec::Zstd);
                if !probe {
                    b.columns = Columns::After(usize::MAX);
                }
                for i in 0..count {
                    // The values share almost everything, but the long
                    // suffixes prevent a large saving on the whole block.
                    let key = format!("item/{i:04}/{}", "x".repeat(128));
                    let mut text = format!(r#"{{"key":"{key}","title":"{}"}}"#, "xy".repeat(600));
                    if i == 50 {
                        text.push_str(&"p".repeat(200_000));
                    }
                    let v = if i == 89 {
                        Value::Tombstone
                    } else {
                        Value::Bytes(text.as_bytes())
                    };
                    b.add(key.as_bytes(), v).unwrap();
                }
                assert_eq!(b.column_workspace.is_some(), probe);
                let r = b.finish();
                assert!(!r.has_columns());
                r.as_bytes()
            };
            assert_eq!(pack(true), pack(false));
        }
    }

    /// Record sets covering prefix sharing, tombstones, oversized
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
                    let key = format!("k{i:07}").into_bytes();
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
                    builder.add(&key, value).unwrap();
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
        (210743, 1826292061),
        (101465, 1647564541),
        (105, 1949103937),
        (32363, 3977652486),
        (1173112, 4104653447),
        (1617718, 2461695289),
        (102, 519284976),
        (18044061, 4199024496),
        (1916438, 2314975199),
        (481825, 1318315676),
        (105, 1949103937),
        (31473, 276452630),
        (160886, 2817422280),
        (42353, 339945164),
        (105, 1949103937),
        (30336, 2374097197),
        (840217, 2334971753),
        (482057, 1795111651),
        (105, 1949103937),
        (32383, 4210534770),
        (210805, 1059820400),
        (98315, 1208820606),
        (105, 1949103937),
        (32619, 2478782995),
    ];

    #[test]
    fn open_run_charges_the_entire_settled_buffer() {
        let pool = ChunkPool::new(0);
        let mut builder = RunBuilder::in_pool(Codec::None, TARGET_BLOCK_COMPRESSED, &pool);
        for key in 0..256u32 {
            builder
                .add(&key.to_be_bytes(), Value::Bytes(&[1; 8192]))
                .unwrap();
        }
        let metadata = builder.table.capacity()
            + builder.keys.capacity()
            + builder.settled.capacity() * size_of::<(u32, usize)>();
        let charged = pool.ledger().held(Account::BuildOutput);
        assert!(charged >= builder.storage.frames_len + metadata);
        drop(builder);
        assert_eq!(pool.ledger().used(), 0);
    }
}
