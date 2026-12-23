//! Borrowed split-block access and full structural validation.
mod series;

use super::{
    BYTE_PLANES, FIXED_VALUE, HEADER_LEN, MAX_BLOCK_LEN, MAX_KEY_LEN, MAX_PLANE_WIDTH,
    MAX_SHARED_WIDTH, MAX_VALUE_LEN, RESTART_INTERVAL, SERIES, SERIES_VALUES, SHARED_SUFFIX,
    U8_META, Value, ZERO_SEQ, cmp_internal, common_prefix_len, plane_width, varint,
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
    pub fn get<'b>(&'b self, key: &[u8], scratch: &'b mut ValueBuffer) -> Option<Version<'b>> {
        self.view().get(key, scratch).expect("validated block")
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

/// Inline storage for byte planes and reusable space for a wider value.
#[derive(Clone, Debug)]
pub(crate) struct ValueBuffer {
    small: [u8; MAX_PLANE_WIDTH],
    wide: Vec<u8>,
}

impl Default for ValueBuffer {
    fn default() -> Self {
        Self {
            small: [0; MAX_PLANE_WIDTH],
            wide: Vec::new(),
        }
    }
}

impl ValueBuffer {
    #[inline]
    pub(crate) fn as_slice(&self, len: usize) -> &[u8] {
        if len > MAX_PLANE_WIDTH {
            &self.wide[..len]
        } else {
            &self.small[..len]
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.wide.capacity()
    }
}

/// Where a value found by [`BlockView::locate`] lives.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LocatedValue {
    Tombstone,
    /// Offsets in the values section, even when it is still compressed.
    Bytes(usize, usize),
    Gather(usize),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct State {
    index: usize,
    meta: usize,
    suffix: usize,
    value: usize,
}

/// Resumable traversal that retains one reconstructed key and, for
/// byte-planed blocks, the current gathered value.
#[derive(Clone, Debug, Default)]
pub struct BlockPosition {
    state: State,
    key: Vec<u8>,
    value: Range<usize>,
    value_buf: ValueBuffer,
    gathered_len: u16,
}
impl BlockPosition {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.key.capacity() + self.value_buf.capacity()
    }

    pub fn new() -> Self {
        Self::default()
    }
    pub fn reset(&mut self) {
        self.state = State::default();
        self.key.clear();
        self.value = 0..0;
        self.gathered_len = 0;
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
    pub(crate) fn value_bytes<'p>(&'p self, values: &'p [u8]) -> &'p [u8] {
        if self.gathered_len != 0 {
            self.value_buf.as_slice(usize::from(self.gathered_len))
        } else {
            &values[self.value.clone()]
        }
    }
    #[cfg(test)]
    pub(crate) fn seek_restart(
        &mut self,
        block: BlockView<'_>,
        restart: usize,
    ) -> Result<(), CorruptBlock> {
        self.key.clear();
        self.value = 0..0;
        self.gathered_len = 0;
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
        if block.flags & SERIES != 0 {
            self.state = block.series_seek(target)?.0;
            return Ok(());
        }
        if let Some((record, _)) = block.lower_bound(target, &mut self.state)? {
            // The first record at or above the target can only inherit
            // bytes matched by the target. Rebuild just those bytes.
            self.key.extend_from_slice(&target[..record.shared]);
        }
        Ok(())
    }
    /// Moves past the next record and rebuilds its key, reading nothing of
    /// its value. [`fetch_value`](Self::fetch_value) must run before
    /// [`value_bytes`](Self::value_bytes).
    pub(crate) fn next_head(&mut self, block: BlockView<'_>) -> Result<Option<Head>, CorruptBlock> {
        if self.state.index == block.count {
            return Ok(None);
        }
        if block.flags & SERIES != 0 {
            return self.series_head(block);
        }
        let mut next = self.state;
        let record = block.decode_meta(&mut next)?;
        record
            .check_key_len(self.key.len())
            .map_err(|kind| block.error(self.state.meta, kind))?;
        self.key.truncate(record.shared);
        self.key.extend_from_slice(record.suffix);
        let tombstone = record.tag == 0;
        self.value = if tombstone || needs_gather(block.flags) {
            0..0
        } else {
            self.state.value..next.value
        };
        self.gathered_len = 0;
        self.state = next;
        Ok(Some(Head {
            seq: record.seq,
            tombstone,
        }))
    }
    /// Reconstructs the current value when it cannot be borrowed.
    pub(crate) fn fetch_value(&mut self, block: BlockView<'_>) {
        if self.gathered_len == 0 && needs_gather(block.flags) && self.state.index > 0 {
            self.gathered_len =
                block.gather_value(self.state.index - 1, &mut self.value_buf) as u16;
        }
    }
    pub fn next_record<'p>(
        &'p mut self,
        block: BlockView<'p>,
    ) -> Result<Option<Record<'p>>, CorruptBlock> {
        let Some(head) = self.next_head(block)? else {
            return Ok(None);
        };
        self.fetch_value(block);
        let value = if head.tombstone {
            Value::Tombstone
        } else {
            Value::Bytes(self.value_bytes(block.values))
        };
        Ok(Some(Record {
            key: &self.key,
            seq: head.seq,
            value,
        }))
    }
}

/// What a record says besides its key and value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Head {
    pub(crate) seq: u64,
    pub(crate) tombstone: bool,
}

#[cfg(test)]
thread_local! {
    /// Block views this thread opened by parsing a header.
    static OPENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The block views this thread has opened by parsing a header so far.
#[cfg(test)]
pub(crate) fn opens() -> usize {
    OPENS.with(std::cell::Cell::get)
}

/// The sections of a block that [`BlockView::open`] accepted, so that a view
/// of the same bytes can be rebuilt by slicing, without parsing the header.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BlockLayout {
    directory_start: usize,
    metadata_start: usize,
    suffixes_start: usize,
    values_start: usize,
    len: usize,
    pub(crate) count: usize,
    flags: u8,
    common_tag: Option<u64>,
    stride: usize,
}

impl BlockLayout {
    pub(crate) fn needs_gather(&self) -> bool {
        needs_gather(self.flags)
    }

    pub(crate) fn values(self, bytes: &[u8]) -> &[u8] {
        &bytes[self.values_start..self.len]
    }

    /// The view of `bytes`, which must be the bytes the layout was taken
    /// from.
    pub(crate) fn view(self, bytes: &[u8]) -> BlockView<'_> {
        debug_assert_eq!(bytes.len(), self.len, "a layout views its own block");
        BlockView {
            directory: &bytes[self.directory_start..self.metadata_start],
            metadata: &bytes[self.metadata_start..self.suffixes_start],
            suffixes: &bytes[self.suffixes_start..self.values_start],
            values: &bytes[self.values_start..self.len],
            count: self.count,
            flags: self.flags,
            common_tag: self.common_tag,
            stride: self.stride,
            values_start: self.values_start,
        }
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
fn needs_gather(flags: u8) -> bool {
    flags & (BYTE_PLANES | SERIES_VALUES | SHARED_SUFFIX) != 0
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
        if flags & SERIES != 0 {
            return Self::open_series(bytes);
        }
        if flags & !(ZERO_SEQ | FIXED_VALUE | U8_META | BYTE_PLANES | SHARED_SUFFIX) != 0 {
            return Err(corrupt(0, Corruption::InvalidRestarts));
        }
        let count = number(header, 1)?;
        let meta_len = number(header, 5)?;
        let suffix_len = number(header, 9)?;
        let mut rest = &bytes[HEADER_LEN..];
        let mut common_tag = if flags & FIXED_VALUE != 0 {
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
        let direct_meta =
            (flags & (ZERO_SEQ | FIXED_VALUE | U8_META)) == (ZERO_SEQ | FIXED_VALUE | U8_META);
        let stride = 4 + if direct_meta { 0 } else { 4 } + if common_tag.is_some() { 0 } else { 4 };
        let directory_len = count
            .div_ceil(RESTART_INTERVAL)
            .checked_mul(stride)
            .ok_or(corrupt(1, Corruption::InvalidRestarts))?;
        let directory = take(&mut rest, directory_len)?;
        let metadata = take(&mut rest, meta_len)?;
        let suffixes = take(&mut rest, suffix_len)?;
        let values_start = bytes.len() - rest.len();
        if flags & SHARED_SUFFIX != 0 {
            let invalid = || corrupt(values_start, Corruption::InvalidRestarts);
            let width = common_tag.ok_or_else(invalid)?.saturating_sub(1) as usize;
            if flags & BYTE_PLANES != 0
                || count < 4
                || !(MAX_PLANE_WIDTH + 1..=MAX_SHARED_WIDTH).contains(&width)
            {
                return Err(invalid());
            }
            let extra = rest.len().checked_sub(width).ok_or_else(invalid)?;
            let front = extra / (count - 1);
            if front == 0 || front > width / 2 || !extra.is_multiple_of(count - 1) {
                return Err(invalid());
            }
            // Restarts and metadata address the physical fronts only.
            common_tag = Some(front as u64 + 1);
        }
        if flags & BYTE_PLANES != 0 {
            let Some(width) = plane_width(common_tag, count) else {
                return Err(corrupt(0, Corruption::InvalidRestarts));
            };
            let expected = count
                .checked_mul(width)
                .ok_or(corrupt(0, Corruption::InvalidRestarts))?;
            if rest.len() < expected {
                return Err(corrupt(values_start, Corruption::Truncated));
            }
            if rest.len() > expected {
                return Err(corrupt(values_start, Corruption::InvalidRestarts));
            }
        }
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
        #[cfg(test)]
        OPENS.with(|opens| opens.set(opens.get() + 1));
        Ok(block)
    }
    /// Use the frame's raw final block in place of the undecoded tail.
    pub(crate) fn with_values(mut self, values: &'a [u8]) -> Option<Self> {
        if self.values.len() != values.len() {
            return None;
        }
        self.values = values;
        Some(self)
    }

    /// Where this view's sections lie in the bytes it was opened from.
    pub(crate) fn layout(self) -> BlockLayout {
        let suffixes_start = self.values_start - self.suffixes.len();
        let metadata_start = suffixes_start - self.metadata.len();
        BlockLayout {
            directory_start: metadata_start - self.directory.len(),
            metadata_start,
            suffixes_start,
            values_start: self.values_start,
            len: self.values_start + self.values.len(),
            count: self.count,
            flags: self.flags,
            common_tag: self.common_tag,
            stride: self.stride,
        }
    }
    /// Where the values start in the bytes the view was opened from.
    pub(crate) fn values_start(self) -> usize {
        self.values_start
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
    fn shared_len(self) -> usize {
        if self.flags & SHARED_SUFFIX == 0 {
            return 0;
        }
        self.values.len() - (self.common_tag.expect("fixed width") as usize - 1) * self.count
    }
    /// Reconstructs record `index`'s fixed-width value in `out`,
    /// returning its byte width.
    pub(crate) fn gather_value(self, index: usize, out: &mut ValueBuffer) -> usize {
        if self.flags & SERIES_VALUES != 0 {
            return self.gather_series(index, out);
        }
        let width = self.common_tag.expect("fixed width") as usize - 1;
        if self.flags & SHARED_SUFFIX != 0 {
            out.wide.clear();
            let tail = &self.values[self.count * width..];
            out.wide.reserve_exact(width + tail.len());
            out.wide
                .extend_from_slice(&self.values[index * width..(index + 1) * width]);
            out.wide.extend_from_slice(tail);
            return out.wide.len();
        }
        debug_assert!(self.flags & BYTE_PLANES != 0);
        let count = self.count;
        assert!(index < count);
        for (byte, plane) in out.small[..width]
            .iter_mut()
            .zip(self.values.chunks_exact(count))
        {
            *byte = plane[index];
        }
        width
    }
    fn decode_meta(self, state: &mut State) -> Result<DecodedMeta<'a>, CorruptBlock> {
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
        let value_end = state
            .value
            .checked_add(len)
            .filter(|&end| end <= self.values.len())
            .ok_or(err(Corruption::Truncated))?;
        state.index += 1;
        state.meta = self.metadata.len() - meta.len();
        state.suffix += suffix.len();
        state.value = value_end;
        Ok(DecodedMeta {
            shared: shared as usize,
            suffix,
            seq,
            tag,
        })
    }
    fn search_start(self, target: &[u8]) -> Result<State, CorruptBlock> {
        // Restart zero is the fallback even for targets below its key.
        let (mut lo, mut hi) = (1usize, self.count.div_ceil(RESTART_INTERVAL));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let mut state = self.restart(mid)?;
            let offset = state.meta;
            let record = self.decode_meta(&mut state)?;
            if record.shared != 0 {
                return Err(self.error(offset, Corruption::InvalidRestarts));
            }
            if record.suffix < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 1 {
            return Ok(State::default());
        }
        self.restart(lo - 1)
    }
    /// Leave state before the first ordinary record at or above target,
    /// or at the end. No skipped key needs to be materialized.
    #[inline]
    fn lower_bound(
        self,
        target: &[u8],
        state: &mut State,
    ) -> Result<Option<(DecodedMeta<'a>, Ordering)>, CorruptBlock> {
        *state = self.search_start(target)?;
        let mut previous_len = 0;
        let mut matched = 0;
        while state.index < self.count {
            let mut next = *state;
            let record = self.decode_meta(&mut next)?;
            record
                .check_key_len(previous_len)
                .map_err(|kind| self.error(state.meta, kind))?;
            previous_len = record.shared + record.suffix.len();
            // Sharing past the first mismatch keeps the byte that made
            // the preceding key smaller. Otherwise compare just the tail.
            if record.shared <= matched {
                let tail = &target[record.shared..];
                let common = common_prefix_len(record.suffix, tail);
                matched = record.shared + common;
                let order = record.suffix.get(common).cmp(&tail.get(common));
                if order.is_ge() {
                    return Ok(Some((record, order)));
                }
            }
            *state = next;
        }
        Ok(None)
    }

    /// Locates the newest matching version without allocating, rebuilding keys
    /// or gathering byte planes.
    pub(crate) fn locate(self, target: &[u8]) -> Result<Option<(u64, LocatedValue)>, CorruptBlock> {
        if self.flags & SERIES != 0 {
            let (state, found) = self.series_seek(target)?;
            return Ok(found.then_some((0, LocatedValue::Gather(state.index))));
        }
        let mut state = State::default();
        let Some((record, Ordering::Equal)) = self.lower_bound(target, &mut state)? else {
            return Ok(None);
        };
        let value = if record.tag == 0 {
            LocatedValue::Tombstone
        } else if needs_gather(self.flags) {
            LocatedValue::Gather(state.index)
        } else {
            // decode_meta checked the end of this value.
            LocatedValue::Bytes(state.value, state.value + (record.tag as usize - 1))
        };
        Ok(Some((record.seq, value)))
    }

    /// Returns the newest matching version without rebuilding keys.
    /// Values that cannot be borrowed are assembled in `scratch`.
    #[cfg(test)]
    pub(crate) fn get<'b>(
        self,
        target: &[u8],
        scratch: &'b mut ValueBuffer,
    ) -> Result<Option<Version<'b>>, CorruptBlock>
    where
        'a: 'b,
    {
        let Some((seq, located)) = self.locate(target)? else {
            return Ok(None);
        };
        Ok(Some(Version {
            seq,
            value: self.value(located, scratch),
        }))
    }

    /// Resolve a location after the values section is available.
    pub(crate) fn value<'b>(self, located: LocatedValue, scratch: &'b mut ValueBuffer) -> Value<'b>
    where
        'a: 'b,
    {
        match located {
            LocatedValue::Tombstone => Value::Tombstone,
            LocatedValue::Bytes(start, end) => Value::Bytes(&self.values[start..end]),
            LocatedValue::Gather(index) => {
                let len = self.gather_value(index, scratch);
                Value::Bytes(scratch.as_slice(len))
            }
        }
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
struct DecodedMeta<'a> {
    shared: usize,
    suffix: &'a [u8],
    seq: u64,
    tag: u64,
}
impl DecodedMeta<'_> {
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
        if block.flags & SERIES != 0 {
            return self.validate_series(block, visit);
        }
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
            let record = block.decode_meta(&mut state)?;
            let is_tombstone = record.tag == 0;
            self.block_settled &= record.seq == 0 && !is_tombstone;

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

            self.reclaimable |= is_tombstone
                || (self.record_count > 0 && self.key[record.shared..] == *record.suffix);
            self.key.truncate(record.shared);
            self.key.extend_from_slice(record.suffix);
            visit(&self.key);
            let value_bytes = record.tag.saturating_sub(1) as usize;
            let payload = self.key.len() + value_bytes + block.shared_len();
            self.payload_bytes = self.payload_bytes.saturating_add(payload);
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
            || state.value + block.shared_len() != block.values.len()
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
