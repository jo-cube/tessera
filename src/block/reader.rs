//! Borrowed split-block access and full structural validation.
use super::{
    FIXED_VALUE, HEADER_LEN, MAX_BLOCK_LEN, MAX_KEY_LEN, MAX_VALUE_LEN, RESTART_INTERVAL, U8_META,
    Value, ZERO_SEQ, cmp_internal, common_prefix_len, varint,
};
use std::cmp::Ordering;
use std::fmt;
use std::ops::Range;

#[cfg(test)]
#[derive(Clone, Debug)]
pub struct Block<B> {
    data: B,
    record_count: usize,
}
#[cfg(test)]
impl<B: AsRef<[u8]>> Block<B> {
    pub fn new(data: B) -> Result<Self, CorruptBlock> {
        let mut walk = RecordWalk::default();
        walk.validate_block(data.as_ref())?;
        Ok(Self {
            data,
            record_count: walk.record_count,
        })
    }
    pub fn len(&self) -> usize {
        self.record_count
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn get(&self, key: &[u8]) -> Option<Version<'_>> {
        self.view().get(key).expect("validated block")
    }
    pub fn view(&self) -> BlockView<'_> {
        BlockView::open(self.data.as_ref()).expect("validated block")
    }
    pub fn cursor(&self) -> Cursor<'_> {
        Cursor {
            view: self.view(),
            position: BlockPosition::new(),
        }
    }
}

/// One stored version of a user key, yielded by [`BlockPosition::next_record`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// The reconstructed user key.
    pub key: &'a [u8],
    /// The record's sequence number.
    pub seq: u64,
    /// The record's value or tombstone.
    pub value: Value<'a>,
}

/// The sequence number and payload found by [`BlockView::get`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version<'a> {
    /// The record's sequence number.
    pub seq: u64,
    /// The record's value or tombstone.
    pub value: Value<'a>,
}

#[cfg(test)]
#[derive(Clone, Debug)]
pub struct Cursor<'a> {
    view: BlockView<'a>,
    position: BlockPosition,
}
#[cfg(test)]
impl Cursor<'_> {
    pub fn next_record(&mut self) -> Option<Record<'_>> {
        self.position
            .next_record(self.view)
            .expect("validated block")
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct State {
    index: usize,
    meta: usize,
    suffix: usize,
    value: usize,
}

/// Resumable traversal that retains one reconstructed key.
#[derive(Clone, Debug, Default)]
pub struct BlockPosition {
    state: State,
    key: Vec<u8>,
    value: Range<usize>,
}
impl BlockPosition {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn reset(&mut self) {
        self.state = State::default();
        self.key.clear();
        self.value = 0..0;
    }
    #[cfg(test)]
    pub fn is_finished(&self, block: BlockView<'_>) -> bool {
        self.state.index >= block.count
    }
    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }
    /// Ordinal of the next record.
    pub(crate) fn offset(&self) -> usize {
        self.state.index
    }
    pub(crate) fn value_range(&self) -> Range<usize> {
        self.value.clone()
    }
    pub(crate) fn seek_restart(
        &mut self,
        block: BlockView<'_>,
        restart: usize,
    ) -> Result<(), CorruptBlock> {
        self.key.clear();
        self.state = block.restart(restart)?;
        Ok(())
    }
    pub fn seek(&mut self, block: BlockView<'_>, target: &[u8]) -> Result<(), CorruptBlock> {
        self.reset();
        let result = self.walk_to(block, target);
        if result.is_err() {
            self.reset();
        }
        result
    }
    fn walk_to(&mut self, block: BlockView<'_>, target: &[u8]) -> Result<(), CorruptBlock> {
        self.state = block.search_start(target)?;
        while self.state.index < block.count {
            let mut next = self.state;
            let record = block.decode(&mut next)?;
            record
                .check_key_len(self.key.len())
                .map_err(|kind| block.error(self.state.meta, kind))?;
            if cmp_joined(&self.key[..record.shared], record.suffix, target).is_ge() {
                break;
            }
            self.key.truncate(record.shared);
            self.key.extend_from_slice(record.suffix);
            self.state = next;
        }
        Ok(())
    }
    pub fn next_record<'p>(
        &'p mut self,
        block: BlockView<'p>,
    ) -> Result<Option<Record<'p>>, CorruptBlock> {
        if self.state.index == block.count {
            return Ok(None);
        }
        let mut next = self.state;
        let record = block.decode(&mut next)?;
        record
            .check_key_len(self.key.len())
            .map_err(|kind| block.error(self.state.meta, kind))?;
        self.key.truncate(record.shared);
        self.key.extend_from_slice(record.suffix);
        self.value = block.values_start + self.state.value..block.values_start + next.value;
        self.state = next;
        Ok(Some(Record {
            key: &self.key,
            seq: record.seq,
            value: record.value,
        }))
    }
}

/// Constant-time view of previously validated block bytes. Reads check every
/// range they touch; full validation must precede trusting order or metadata.
#[derive(Clone, Copy, Debug)]
pub struct BlockView<'a> {
    metadata: &'a [u8],
    suffixes: &'a [u8],
    values: &'a [u8],
    directory: &'a [u8],
    count: usize,
    flags: u8,
    common_tag: Option<u64>,
    stride: usize,
    values_start: usize,
}
impl<'a> BlockView<'a> {
    pub fn open(bytes: &'a [u8]) -> Result<Self, CorruptBlock> {
        if bytes.len() > MAX_BLOCK_LEN {
            return Err(corrupt(0, Corruption::BlockTooLong));
        }
        let header = bytes
            .get(..HEADER_LEN)
            .ok_or(corrupt(0, Corruption::Truncated))?;
        let flags = header[0];
        if flags & !(ZERO_SEQ | FIXED_VALUE | U8_META) != 0 {
            return Err(corrupt(0, Corruption::InvalidRestarts));
        }
        let count = number(header, 1)?;
        let meta_len = number(header, 5)?;
        let suffix_len = number(header, 9)?;
        let mut rest = &bytes[HEADER_LEN..];
        let common_tag = if flags & FIXED_VALUE != 0 {
            Some(varint::read(&mut rest).map_err(|kind| corrupt(HEADER_LEN, kind))?)
        } else {
            None
        };
        if common_tag.is_some_and(|tag| tag > MAX_VALUE_LEN as u64 + 1) {
            return Err(corrupt(HEADER_LEN, Corruption::ValueTooLong));
        }
        // At least two key metadata bytes are required for every record.
        if count > meta_len / 2 {
            return Err(corrupt(1, Corruption::Truncated));
        }
        let direct_meta = flags == ZERO_SEQ | FIXED_VALUE | U8_META;
        let stride = 4 + if direct_meta { 0 } else { 4 } + if common_tag.is_some() { 0 } else { 4 };
        let directory_len = count
            .div_ceil(RESTART_INTERVAL)
            .checked_mul(stride)
            .ok_or(corrupt(1, Corruption::InvalidRestarts))?;
        let directory = take(&mut rest, directory_len)?;
        let metadata = take(&mut rest, meta_len)?;
        let suffixes = take(&mut rest, suffix_len)?;
        let values_start = bytes.len() - rest.len();
        let block = Self {
            metadata,
            suffixes,
            values: rest,
            directory,
            count,
            flags,
            common_tag,
            stride,
            values_start,
        };
        if count == 0
            && (flags != 0 || !metadata.is_empty() || !suffixes.is_empty() || !rest.is_empty())
        {
            return Err(corrupt(1, Corruption::InvalidRestarts));
        }
        if count > 0 && block.restart(0)? != State::default() {
            return Err(corrupt(1, Corruption::InvalidRestarts));
        }
        Ok(block)
    }
    /// Number of records; cursor offsets use record ordinals.
    pub(crate) fn entries_len(self) -> usize {
        self.count
    }
    fn restart(self, r: usize) -> Result<State, CorruptBlock> {
        let entry = self
            .directory
            .get(r * self.stride..(r + 1) * self.stride)
            .ok_or(corrupt(r, Corruption::InvalidRestarts))?;
        let index = r * RESTART_INTERVAL;
        let mut at = 4;
        let meta = if self.stride == 4 {
            2 * index
        } else {
            at += 4;
            number(entry, 4)?
        };
        let value = if let Some(tag) = self.common_tag {
            index
                .checked_mul(tag.saturating_sub(1) as usize)
                .ok_or(corrupt(r, Corruption::InvalidRestarts))?
        } else {
            number(entry, at)?
        };
        let suffix = number(entry, 0)?;
        if meta > self.metadata.len() || suffix > self.suffixes.len() || value > self.values.len() {
            return Err(corrupt(r, Corruption::InvalidRestarts));
        }
        Ok(State {
            index,
            meta,
            suffix,
            value,
        })
    }
    fn error(self, metadata_offset: usize, kind: Corruption) -> CorruptBlock {
        corrupt(
            self.values_start - self.suffixes.len() - self.metadata.len() + metadata_offset,
            kind,
        )
    }
    fn decode(self, state: &mut State) -> Result<RawRecord<'a>, CorruptBlock> {
        let offset = state.meta;
        let err = |kind| self.error(offset, kind);
        if state.index >= self.count {
            return Err(err(Corruption::Truncated));
        }
        let mut meta = self
            .metadata
            .get(state.meta..)
            .ok_or(err(Corruption::Truncated))?;
        let (shared, suffix_len) = if self.flags & U8_META != 0 {
            let m = take(&mut meta, 2).map_err(|error| err(error.kind))?;
            (u64::from(m[0]), u64::from(m[1]))
        } else {
            (
                varint::read(&mut meta).map_err(err)?,
                varint::read(&mut meta).map_err(err)?,
            )
        };
        let tag = if let Some(tag) = self.common_tag {
            tag
        } else {
            varint::read(&mut meta).map_err(err)?
        };
        let seq = if self.flags & ZERO_SEQ != 0 {
            0
        } else {
            varint::read(&mut meta).map_err(err)?
        };
        if shared > MAX_KEY_LEN as u64 || suffix_len > MAX_KEY_LEN as u64 {
            return Err(err(Corruption::KeyTooLong));
        }
        if tag > MAX_VALUE_LEN as u64 + 1 {
            return Err(err(Corruption::ValueTooLong));
        }
        let suffix = self
            .suffixes
            .get(state.suffix..)
            .and_then(|s| s.get(..suffix_len as usize))
            .ok_or(err(Corruption::Truncated))?;
        let len = tag.saturating_sub(1) as usize;
        let bytes = self
            .values
            .get(state.value..)
            .and_then(|s| s.get(..len))
            .ok_or(err(Corruption::Truncated))?;
        state.index += 1;
        state.meta = self.metadata.len() - meta.len();
        state.suffix += suffix.len();
        state.value += len;
        Ok(RawRecord {
            shared: shared as usize,
            suffix,
            seq,
            value: if tag == 0 {
                Value::Tombstone
            } else {
                Value::Bytes(bytes)
            },
        })
    }
    fn search_start(self, target: &[u8]) -> Result<State, CorruptBlock> {
        let (mut lo, mut hi) = (0usize, self.count.div_ceil(RESTART_INTERVAL));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut state = self.restart(mid)?;
            let offset = state.meta;
            let record = self.decode(&mut state)?;
            if record.shared != 0 {
                return Err(self.error(offset, Corruption::InvalidRestarts));
            }
            if record.suffix < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if self.count == 0 {
            return Ok(State::default());
        }
        self.restart(lo.saturating_sub(1))
    }
    /// Returns the newest matching version without allocating or rebuilding keys.
    pub fn get(self, target: &[u8]) -> Result<Option<Version<'a>>, CorruptBlock> {
        let mut state = self.search_start(target)?;
        let mut matched = 0;
        while state.index < self.count {
            let r = self.decode(&mut state)?;
            if r.shared > matched {
                continue;
            }
            let tail = &target[r.shared..];
            let common = common_prefix_len(r.suffix, tail);
            matched = r.shared + common;
            match r.suffix.get(common).cmp(&tail.get(common)) {
                Ordering::Less => {}
                Ordering::Greater => return Ok(None),
                Ordering::Equal => {
                    return Ok(Some(Version {
                        seq: r.seq,
                        value: r.value,
                    }));
                }
            }
        }
        Ok(None)
    }
}
fn corrupt(offset: usize, kind: Corruption) -> CorruptBlock {
    CorruptBlock { offset, kind }
}
fn number(bytes: &[u8], at: usize) -> Result<usize, CorruptBlock> {
    let b: [u8; 4] = bytes
        .get(at..at + 4)
        .ok_or(corrupt(at, Corruption::Truncated))?
        .try_into()
        .unwrap();
    Ok(u32::from_le_bytes(b) as usize)
}
fn take<'a>(rest: &mut &'a [u8], len: usize) -> Result<&'a [u8], CorruptBlock> {
    let (head, tail) = rest
        .split_at_checked(len)
        .ok_or(corrupt(0, Corruption::Truncated))?;
    *rest = tail;
    Ok(head)
}
fn cmp_joined(prefix: &[u8], suffix: &[u8], target: &[u8]) -> Ordering {
    let (head, tail) = target.split_at(prefix.len().min(target.len()));
    prefix.cmp(head).then_with(|| suffix.cmp(tail))
}
struct RawRecord<'a> {
    shared: usize,
    suffix: &'a [u8],
    seq: u64,
    value: Value<'a>,
}
impl RawRecord<'_> {
    fn check_key_len(&self, previous_len: usize) -> Result<(), Corruption> {
        if self.shared > previous_len {
            return Err(Corruption::InvalidPrefix);
        }
        if self.shared + self.suffix.len() > MAX_KEY_LEN {
            return Err(Corruption::KeyTooLong);
        }
        Ok(())
    }
}

/// Full validation state, which can continue across adjacent blocks.
///
/// The first record of a block has `shared == 0`, so walking a second block
/// with the same state also orders it against the previous block's last key.
/// The one key buffer is bounded by [`MAX_KEY_LEN`], whatever the input claims.
#[derive(Debug, Default)]
pub(crate) struct RecordWalk {
    /// The most recently walked user key.
    pub(crate) key: Vec<u8>,
    seq: u64,
    /// Records walked so far, across every block.
    pub(crate) record_count: usize,
    /// The smallest and largest sequence numbers walked so far.
    pub(crate) min_seq: u64,
    pub(crate) max_seq: u64,
    /// Tombstones or older versions that a complete merge could discard.
    pub(crate) reclaimable: bool,
    /// Logical output estimate for a run rebuilt with different block cuts.
    pub(crate) build_estimate: usize,
    /// Total key and value payload bytes walked so far.
    pub(crate) payload_bytes: usize,
    /// Whether every record of the last block walked has sequence 0 and a
    /// value.
    pub(crate) block_settled: bool,
}

impl RecordWalk {
    /// Checks every format invariant of one block and returns the length of
    /// its record region.
    #[cfg(test)]
    pub(crate) fn validate_block(&mut self, bytes: &[u8]) -> Result<usize, CorruptBlock> {
        self.validate_block_with(bytes, |_| {})
    }

    /// Checks every format invariant of one block, invoking `visit` with each
    /// reconstructed user key in order so callers can check filter membership
    /// or the minimum key in the same pass.
    pub(crate) fn validate_block_with(
        &mut self,
        bytes: &[u8],
        mut visit: impl FnMut(&[u8]),
    ) -> Result<usize, CorruptBlock> {
        let block = BlockView::open(bytes)?;
        let corrupt = |offset, kind| block.error(offset, kind);
        let mut state = State::default();
        self.block_settled = true;
        while state.index < block.count {
            let offset = state.meta;
            if state.index.is_multiple_of(RESTART_INTERVAL) {
                let expected = block.restart(state.index / RESTART_INTERVAL)?;
                if expected != state {
                    return Err(corrupt(offset, Corruption::InvalidRestarts));
                }
            }
            let record = block.decode(&mut state)?;
            self.block_settled &= record.seq == 0 && record.value != Value::Tombstone;

            if (state.index - 1).is_multiple_of(RESTART_INTERVAL) && record.shared != 0 {
                return Err(corrupt(offset, Corruption::InvalidRestarts));
            }
            record
                .check_key_len(self.key.len())
                .map_err(|kind| corrupt(offset, kind))?;
            if self.record_count > 0 {
                // Both keys share their first `shared` bytes, so comparing
                // what follows orders the whole keys.
                match cmp_internal(
                    &self.key[record.shared..],
                    self.seq,
                    record.suffix,
                    record.seq,
                ) {
                    Ordering::Less => {}
                    Ordering::Equal => return Err(corrupt(offset, Corruption::DuplicateKey)),
                    Ordering::Greater => return Err(corrupt(offset, Corruption::OutOfOrder)),
                }
            }

            self.reclaimable |= record.value == Value::Tombstone
                || (self.record_count > 0 && self.key[record.shared..] == *record.suffix);
            self.key.truncate(record.shared);
            self.key.extend_from_slice(record.suffix);
            visit(&self.key);
            let value_bytes = match record.value {
                Value::Bytes(bytes) => bytes.len(),
                Value::Tombstone => 0,
            };
            let payload = self.key.len() + value_bytes;
            self.payload_bytes = self.payload_bytes.saturating_add(payload);
            self.build_estimate = self
                .build_estimate
                .saturating_add(payload.saturating_mul(4).saturating_add(256));
            self.seq = record.seq;
            self.min_seq = if self.record_count == 0 {
                record.seq
            } else {
                self.min_seq.min(record.seq)
            };
            self.max_seq = self.max_seq.max(record.seq);
            self.record_count += 1;
        }

        if state.meta != block.metadata.len()
            || state.suffix != block.suffixes.len()
            || state.value != block.values.len()
        {
            return Err(corrupt(state.meta, Corruption::InvalidRestarts));
        }
        Ok(block.count)
    }
}

/// Why bytes were rejected by full validation or a [`BlockView`] read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CorruptBlock {
    /// Byte offset in the block of the offending record or directory.
    pub offset: usize,
    /// The invariant that was violated.
    pub kind: Corruption,
}

/// The kinds of structural corruption detected in a block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum Corruption {
    /// The bytes end before a required field does.
    Truncated,
    /// A varint overflows `u64` or is not in canonical form.
    InvalidVarint,
    /// A key exceeds [`MAX_KEY_LEN`].
    KeyTooLong,
    /// A value exceeds [`MAX_VALUE_LEN`].
    ValueTooLong,
    /// The block exceeds the 128 MiB format limit.
    BlockTooLong,
    /// A record reuses more key bytes than the previous key has.
    InvalidPrefix,
    /// The restart directory does not match the records.
    InvalidRestarts,
    /// A record sorts before its predecessor.
    OutOfOrder,
    /// A record repeats its predecessor's user key and sequence number.
    DuplicateKey,
}

impl fmt::Display for Corruption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Truncated => "truncated field",
            Self::InvalidVarint => "invalid varint",
            Self::KeyTooLong => "key exceeds limit",
            Self::ValueTooLong => "value exceeds limit",
            Self::BlockTooLong => "block exceeds limit",
            Self::InvalidPrefix => "shared prefix exceeds previous key",
            Self::InvalidRestarts => "restart directory does not match records",
            Self::OutOfOrder => "record out of order",
            Self::DuplicateKey => "duplicate user key and sequence number",
        })
    }
}

impl fmt::Display for CorruptBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "corrupt block at offset {}: {}", self.offset, self.kind)
    }
}

impl std::error::Error for CorruptBlock {}

#[cfg(test)]
mod seek_restart_tests {
    use super::*;
    use crate::block::BlockBuilder;

    #[test]
    fn seek_restart_reports_corrupt_restart_entry_without_panicking() {
        let mut builder = BlockBuilder::new();
        for i in 0..20u32 {
            let key = format!("k{i:04}");
            builder
                .append(key.as_bytes(), 0, Value::Bytes(b"val!"))
                .unwrap();
        }
        let mut bytes = builder.finish();
        // Header (13) + 1-byte common_tag + restart 0 (4 bytes) -> restart 1 at 18..22.
        bytes[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
        let view = BlockView::open(&bytes).expect("restart 0 is intact");
        let mut pos = BlockPosition::new();
        assert_eq!(
            pos.seek_restart(view, 1).unwrap_err().kind,
            Corruption::InvalidRestarts
        );
        assert_eq!(
            pos.seek_restart(view, 99).unwrap_err().kind,
            Corruption::InvalidRestarts
        );
    }

    #[test]
    fn empty_blocks_with_nonzero_flags_are_rejected() {
        let mut bytes = vec![0u8; HEADER_LEN];
        bytes[0] = ZERO_SEQ;
        assert_eq!(
            BlockView::open(&bytes).unwrap_err().kind,
            Corruption::InvalidRestarts
        );
    }
}
