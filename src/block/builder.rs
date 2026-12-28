//! Split block construction with flags accumulated while records arrive.

use super::{
    BYTE_PLANES, FIXED_VALUE, HEADER_LEN, MAX_BLOCK_LEN, MAX_KEY_LEN, MAX_PLANE_WIDTH,
    MAX_SHARED_WIDTH, MAX_VALUE_LEN, RESTART_INTERVAL, RESTARTS, SERIES, SERIES_VALUES,
    SHARED_SUFFIX, U8_META, Value, common_prefix_len, low_word, plane_width, varint,
};
use std::fmt;

#[derive(Clone, Copy, Debug)]
struct Entry {
    shared: u32,
    suffix: u32,
    tag: u32,
}

#[derive(Clone, Copy, Debug, Default)]
struct Shape {
    count: usize,
    key_meta: usize,
    tags: usize,
    suffixes: usize,
    values: usize,
    common_tag: Option<u64>,
    small: bool,
}
fn write_planes(out: &mut Vec<u8>, values: &[u8], count: usize, width: usize) {
    debug_assert_eq!(values.len(), count * width);
    let base = out.len();
    out.resize(base + values.len(), 0);
    let dst = &mut out[base..];
    for (plane_idx, plane) in (0..width).zip(dst.chunks_exact_mut(count)) {
        for (slot, value) in plane.iter_mut().zip(values.chunks_exact(width)) {
            *slot = value[plane_idx];
        }
    }
}
impl Shape {
    fn with(mut self, shared: usize, suffix: usize, value: Value<'_>) -> Self {
        let tag = match value {
            Value::Tombstone => 0,
            Value::Bytes(v) => v.len() as u64 + 1,
        };
        self.common_tag = if self.count == 0 {
            Some(tag)
        } else {
            self.common_tag.filter(|&t| t == tag)
        };
        self.small = (self.count == 0 || self.small) && shared < 256 && suffix < 256;
        self.count += 1;
        self.key_meta += varint::encoded_len(shared as u64) + varint::encoded_len(suffix as u64);
        self.tags += varint::encoded_len(tag);
        self.suffixes += suffix;
        self.values += tag.saturating_sub(1) as usize;
        self
    }
    fn plane_width(self) -> Option<usize> {
        plane_width(self.common_tag, self.count)
    }
    fn flags(self) -> u8 {
        (u8::from(self.count != 0) * RESTARTS)
            | (u8::from(self.common_tag.is_some()) * FIXED_VALUE)
            | (u8::from(self.small) * U8_META)
            | (u8::from(self.plane_width().is_some()) * BYTE_PLANES)
    }
    fn stride(self) -> usize {
        4 + if self.small && self.common_tag.is_some() {
            0
        } else {
            4
        } + if self.common_tag.is_some() { 0 } else { 4 }
    }
    fn meta_len(self) -> usize {
        (if self.small {
            2 * self.count
        } else {
            self.key_meta
        }) + if self.common_tag.is_none() {
            self.tags
        } else {
            0
        }
    }
    fn len(self) -> usize {
        HEADER_LEN
            + self.common_tag.map_or(0, varint::encoded_len)
            + self.count.div_ceil(RESTART_INTERVAL) * self.stride()
            + self.meta_len()
            + self.suffixes
            + self.values
    }
}

/// Prefix space reserved ahead of value bytes so sealing writes metadata and
/// key suffixes directly in front of the values without copying them again.
const HEADROOM: usize = 2048;

/// Encodes strictly increasing records into a split block.
#[derive(Debug, Default)]
pub struct BlockBuilder {
    entries: Vec<Entry>,
    suffixes: Vec<u8>,
    values: Vec<u8>,
    sealed: Vec<u8>,
    /// Start offset in `values` when the sealed block reuses `values` in place.
    sealed_start: usize,
    sealed_in_values: bool,
    /// Bytes of `sealed` before its values.
    sealed_keys_len: usize,
    last_key: Vec<u8>,
    shape: Shape,
}
impl BlockBuilder {
    pub(crate) const COLUMN_ROWS: usize = super::columns::ROWS;

    pub(crate) fn column_row(key: &[u8], value: Value<'_>) -> bool {
        key.len() <= u8::MAX as usize
            && matches!(value, Value::Bytes(v) if v.len() <= MAX_SHARED_WIDTH)
    }

    /// Probe the first pair before extending the ordinary cut.
    pub(crate) fn try_columns(&self, value: Value<'_>, warm: bool) -> bool {
        let Value::Bytes(next) = value else {
            return false;
        };
        self.len() == 1
            && self.last_key.len() <= u8::MAX as usize
            && (1..=MAX_SHARED_WIDTH).contains(&self.shape.values)
            && (warm
                || ((128..=MAX_SHARED_WIDTH / 2).contains(&self.shape.values)
                    && (128..=MAX_SHARED_WIDTH / 2).contains(&next.len())
                    && self.values[HEADROOM] == next[0]))
    }

    /// Keep the ordinary representation intact until the columns fit.
    /// Rebuild the keys into idle sealing scratch. Values already live
    /// together and are borrowed throughout discovery.
    pub(crate) fn seal_columns(&mut self, program: &mut Vec<u8>, cap: usize, warm: bool) -> bool {
        let n = self.len();
        if !(RESTART_INTERVAL / 2..=Self::COLUMN_ROWS).contains(&n)
            || (!warm && n < 2 * RESTART_INTERVAL)
        {
            return false;
        }
        let mut shape = self.shape;
        shape.values = 0;
        shape.common_tag = Some(1);
        // Require a large saving before extending cuts. After a good
        // block, tolerate occasional changes in field order or presence.
        let limit = cap
            .saturating_sub(shape.len())
            .min(self.shape.values / if warm { 2 } else { 8 });
        let keys = &mut self.sealed;
        keys.clear();
        let mut suffixes = self.suffixes.as_slice();
        let mut start = 0;
        for e in &self.entries {
            let shared = e.shared as usize;
            if shared + e.suffix as usize > u8::MAX as usize
                || e.tag == 0
                || e.tag as usize > MAX_SHARED_WIDTH + 1
            {
                return false;
            }
            let next = keys.len();
            keys.extend_from_within(start..start + shared);
            start = next;
            let (suffix, rest) = suffixes.split_at(e.suffix as usize);
            keys.extend_from_slice(suffix);
            suffixes = rest;
        }
        let mut keys = keys.as_slice();
        let mut values = self.values.get(HEADROOM..).unwrap_or_default();
        let mut rows = [(&[][..], &[][..]); Self::COLUMN_ROWS];
        for (row, e) in rows.iter_mut().zip(&self.entries) {
            (row.0, keys) = keys.split_at((e.shared + e.suffix) as usize);
            (row.1, values) = values.split_at(e.tag as usize - 1);
        }
        if !super::columns::encode(&rows[..n], program, limit) {
            return false;
        }
        self.shape = shape;
        self.values.truncate(HEADROOM);
        self.seal();
        self.sealed[0] |= super::COLUMNS;
        self.sealed.extend_from_slice(program);
        true
    }

    /// Creates an empty builder.
    pub fn new() -> Self {
        Self::default()
    }
    /// Checks the key and value length limits only, for callers that order
    /// records themselves.
    pub(crate) fn check_limits(user_key: &[u8], value: Value<'_>) -> Result<(), BuildError> {
        if user_key.len() > MAX_KEY_LEN {
            return Err(BuildError::KeyTooLong {
                len: user_key.len(),
            });
        }
        if let Value::Bytes(bytes) = value
            && bytes.len() > MAX_VALUE_LEN
        {
            return Err(BuildError::ValueTooLong { len: bytes.len() });
        }
        Ok(())
    }

    /// Size reserved for the next record if it starts a block.
    pub(crate) fn single_len(key: &[u8], value: Value<'_>) -> usize {
        Shape::default().with(0, key.len(), value).len()
    }

    pub(crate) fn project(&self, key: &[u8], value: Value<'_>) -> Projection {
        let common = if self.is_empty() {
            0
        } else {
            common_prefix_len(&self.last_key, key)
        };
        self.project_with_common(key, value, common)
    }
    pub(crate) fn project_with_common(
        &self,
        key: &[u8],
        value: Value<'_>,
        common: usize,
    ) -> Projection {
        let shared = if self.len().is_multiple_of(RESTART_INTERVAL) {
            0
        } else {
            common
        };
        let shape = self.shape.with(shared, key.len() - shared, value);
        Projection {
            shared,
            shape,
            after: shape.len(),
        }
    }
    pub(crate) fn append(&mut self, key: &[u8], value: Value<'_>) -> Result<(), BuildError> {
        self.append_projected(key, value, self.project(key, value))
    }
    pub(crate) fn append_projected(
        &mut self,
        key: &[u8],
        value: Value<'_>,
        p: Projection,
    ) -> Result<(), BuildError> {
        if p.after > MAX_BLOCK_LEN {
            return Err(BuildError::BlockFull);
        }
        let tag = match value {
            Value::Tombstone => 0u32,
            Value::Bytes(v) => v.len() as u32 + 1,
        };
        self.shape = p.shape;
        self.entries.push(Entry {
            shared: p.shared as u32,
            suffix: (key.len() - p.shared) as u32,
            tag,
        });
        self.suffixes.extend_from_slice(&key[p.shared..]);
        if let Value::Bytes(v) = value
            && !v.is_empty()
        {
            if self.values.is_empty() {
                self.values.resize(HEADROOM, 0);
            }
            self.values.extend_from_slice(v);
        }
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
        Ok(())
    }
    /// Open-block metadata scratch: at least two encoded bytes per record,
    /// with at most twice the required vector capacity.
    pub(crate) fn metadata_allowance(raw_cap: usize) -> usize {
        raw_cap.saturating_mul(size_of::<Entry>())
    }

    /// Number of records in the open block.
    pub fn len(&self) -> usize {
        self.shape.count
    }
    /// Whether the open block is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Exact encoded length of the open block.
    pub fn encoded_len(&self) -> usize {
        self.shape.len()
    }
    /// Bytes the next value can copy from the start of the first one.
    pub(crate) fn shared_prefix(&self, value: Value<'_>) -> usize {
        let Value::Bytes(next) = value else {
            return 0;
        };
        let len = self.entries[0].tag.saturating_sub(1) as usize;
        if len == 0 {
            return 0;
        }
        common_prefix_len(&self.values[HEADROOM..HEADROOM + len], next)
    }
    /// Use the ordinary prefix layout to project cuts, even if the final
    /// representation is smaller. This also bounds the open builder.
    pub(crate) fn seal_packed(&mut self, dictionary: bool) {
        if self.try_series() {
            return;
        }
        let tail = self.shared_suffix(dictionary);
        if tail > 0 {
            let width = self.shape.values / self.shape.count;
            let front = width - tail;
            let values = &mut self.values[HEADROOM..];
            for i in 1..self.shape.count {
                values.copy_within(i * width..i * width + front, i * front);
            }
            values.copy_within(self.shape.values - tail.., self.shape.count * front);
            self.values
                .truncate(HEADROOM + self.shape.count * front + tail);
        }
        self.seal_with_suffix(tail > 0);
    }

    /// Shrink the common ending as new rows differ. Stop as soon as
    /// less than half the row would be shared.
    fn shared_suffix(&self, dictionary: bool) -> usize {
        let Some(tag) = self.shape.common_tag else {
            return 0;
        };
        let width = tag.saturating_sub(1) as usize;
        if self.shape.count < 4 || !(MAX_PLANE_WIDTH + 1..=MAX_SHARED_WIDTH).contains(&width) {
            return 0;
        }
        let mut rows = self.values[HEADROOM..].chunks_exact(width);
        let first = rows.next().expect("multiple rows");
        let mut front = 0;
        for row in rows {
            if first[front..] != row[front..] {
                let half = width / 2;
                if first[half..] != row[half..] {
                    return 0;
                }
                front = first[..half]
                    .iter()
                    .zip(&row[..half])
                    .rposition(|(a, b)| a != b)
                    .expect("rows differ in their first half")
                    + 1;
            }
        }
        // Until a dictionary is available keep repeated text in the
        // samples. A run of padding needs no dictionary to compress.
        if front == 0 || (!dictionary && !first[front..].iter().all(|&b| b == first[front])) {
            return 0;
        }
        width - front
    }

    fn try_series(&mut self) -> bool {
        let s = self.shape;
        let Some(width) = s.plane_width() else {
            return false;
        };
        let key_len = self.last_key.len();
        if !s.small
            || !(4..=255).contains(&key_len)
            || width < 4
            || !(RESTART_INTERVAL..=u16::MAX as usize).contains(&s.count)
        {
            return false;
        }
        let values = &self.values[HEADROOM..];
        let mut key = [0u8; 255];
        let key = &mut key[..key_len];
        let mut suffixes = self.suffixes.as_slice();
        let out = &mut self.sealed;
        out.clear();
        out.resize(HEADER_LEN + 1, 0);
        let mut ranges = 0;
        let mut rising = true;
        let stride = 2 + key_len;
        for (i, entry) in self.entries.iter().enumerate() {
            let shared = entry.shared as usize;
            if shared + entry.suffix as usize != key_len {
                return false;
            }
            let (suffix, tail) = suffixes.split_at(entry.suffix as usize);
            suffixes = tail;
            let prefix = key_len - 4;
            let adjacent =
                i != 0 && (shared >= prefix || key[shared..prefix] == suffix[..prefix - shared]);
            let prev = low_word(key);
            key[shared..].copy_from_slice(suffix);
            if adjacent && prev.checked_add(1) == Some(low_word(key)) {
                if rising {
                    let at = i * width;
                    let a = &values[at - width..at];
                    let b = &values[at..at + width];
                    rising = a[..width - 4] == b[..width - 4]
                        && low_word(a).checked_add(1) == Some(low_word(b));
                }
            } else {
                ranges += 1;
                // Keep at most one base per ordinary restart on average.
                if ranges > s.count.div_ceil(RESTART_INTERVAL)
                    || out.len() + stride > s.len() - s.values
                {
                    return false;
                }
                out.extend_from_slice(&(i as u16).to_le_bytes());
                out.extend_from_slice(key);
            }
        }
        out[0] = if rising {
            SERIES | SERIES_VALUES
        } else {
            SERIES | BYTE_PLANES
        };
        out[1..5].copy_from_slice(&(s.count as u32).to_le_bytes());
        out[5..9].copy_from_slice(&(key_len as u32).to_le_bytes());
        out[9..13].copy_from_slice(&(ranges as u32).to_le_bytes());
        out[HEADER_LEN] = width as u8;
        self.sealed_keys_len = out.len();
        if rising {
            for i in 0..ranges {
                let at = HEADER_LEN + 1 + i * stride;
                let row = u16::from_le_bytes([out[at], out[at + 1]]) as usize;
                out.extend_from_slice(&values[row * width..(row + 1) * width]);
            }
        } else {
            write_planes(out, values, s.count, width);
        }
        self.values.truncate(HEADROOM);
        self.sealed_in_values = false;
        self.entries.clear();
        self.suffixes.clear();
        self.shape = Shape::default();
        true
    }

    /// Seals the open block, keeping its last key.
    pub(crate) fn seal(&mut self) {
        self.seal_with_suffix(false);
    }
    fn seal_with_suffix(&mut self, shared_suffix: bool) {
        let s = self.shape;
        let keys_len = s.len() - s.values;
        let in_place = s.values > 0 && s.plane_width().is_none() && keys_len <= HEADROOM;
        let out = &mut self.sealed;
        out.clear();
        out.reserve(if in_place { keys_len } else { s.len() });
        out.push(s.flags() | if shared_suffix { SHARED_SUFFIX } else { 0 });
        for n in [s.count, s.meta_len(), s.suffixes] {
            out.extend_from_slice(&(n as u32).to_le_bytes());
        }
        if let Some(tag) = s.common_tag {
            varint::write(out, tag);
        }
        let directory = out.len();
        out.resize(
            directory + s.count.div_ceil(RESTART_INTERVAL) * s.stride(),
            0,
        );
        let meta_start = out.len();
        let (mut suffix, mut value) = (0usize, 0usize);
        for (i, e) in self.entries.iter().enumerate() {
            if i.is_multiple_of(RESTART_INTERVAL) {
                let mut at = directory + i / RESTART_INTERVAL * s.stride();
                let meta_offset = out.len() - meta_start;
                let mut put = |n: usize| {
                    out[at..at + 4].copy_from_slice(&(n as u32).to_le_bytes());
                    at += 4;
                };
                put(suffix);
                if !(s.small && s.common_tag.is_some()) {
                    put(meta_offset);
                }
                if s.common_tag.is_none() {
                    put(value);
                }
            }
            if s.small {
                out.extend_from_slice(&[e.shared as u8, e.suffix as u8]);
            } else {
                varint::write(out, u64::from(e.shared));
                varint::write(out, u64::from(e.suffix));
            }
            if s.common_tag.is_none() {
                varint::write(out, u64::from(e.tag));
            }
            suffix += e.suffix as usize;
            value += e.tag.saturating_sub(1) as usize;
        }
        out.extend_from_slice(&self.suffixes);
        debug_assert_eq!(out.len(), keys_len);
        self.sealed_keys_len = keys_len;
        if in_place {
            let start = HEADROOM - keys_len;
            self.values[start..HEADROOM].copy_from_slice(out);
            out.clear();
            self.sealed_start = start;
            self.sealed_in_values = true;
        } else {
            let values = if self.values.len() > HEADROOM {
                &self.values[HEADROOM..]
            } else {
                &[]
            };
            if let Some(width) = s.plane_width() {
                write_planes(out, values, s.count, width);
            } else {
                out.extend_from_slice(values);
            }
            if self.values.len() > HEADROOM {
                self.values.truncate(HEADROOM);
            }
            self.sealed_in_values = false;
        }
        self.entries.clear();
        self.suffixes.clear();
        self.shape = Shape::default();
    }
    pub(crate) fn sealed(&self) -> &[u8] {
        if self.sealed_in_values {
            &self.values[self.sealed_start..]
        } else {
            &self.sealed
        }
    }
    /// The length of the sealed block's lengths and keys, which its values
    /// follow.
    pub(crate) fn sealed_keys_len(&self) -> usize {
        self.sealed_keys_len
    }
    /// The sealed block's records and the bytes of their values.
    pub(crate) fn sealed_values(&self) -> (usize, usize) {
        let block = self.sealed();
        let count = u32::from_le_bytes(block[1..5].try_into().expect("sealed header")) as usize;
        (count, block.len() - self.sealed_keys_len)
    }
    /// Whether the sealed block's layout needs many records to pay: a series,
    /// or values of one length that share an ending.
    pub(crate) fn sealed_gains_from_length(&self) -> bool {
        let flags = self.sealed()[0];
        flags & SERIES != 0 || (flags & FIXED_VALUE != 0 && flags & BYTE_PLANES == 0)
    }
    /// Give a calibration pass the sealed bytes while the builder
    /// starts the smaller blocks. The first bytes may be unused headroom.
    pub(crate) fn take_sealed(&mut self) -> (Vec<u8>, usize) {
        // Reuse the space budget of the probe for its replacements.
        // Growing from zero would reallocate at each of the first cuts.
        let next = Vec::with_capacity(self.sealed().len());
        if self.sealed_in_values {
            self.sealed_in_values = false;
            (std::mem::replace(&mut self.values, next), self.sealed_start)
        } else {
            (std::mem::replace(&mut self.sealed, next), 0)
        }
    }

    pub(crate) fn clear_sealed(&mut self) {
        debug_assert!(self.is_empty());
        if self.sealed_in_values {
            self.values.truncate(HEADROOM);
            self.sealed_in_values = false;
        } else {
            self.sealed.clear();
        }
    }
    pub(crate) fn trim_empty(&mut self, limit: usize, columns: bool) {
        debug_assert!(self.is_empty() && !self.sealed_in_values && self.sealed.is_empty());
        if self.entries.capacity() * size_of::<Entry>() > limit {
            self.entries = Vec::new();
        }
        let value_limit = if columns { limit.max(512 << 10) } else { limit };
        if self.values.capacity() > value_limit.saturating_add(HEADROOM) {
            self.values = Vec::new();
        }
        for b in [&mut self.suffixes, &mut self.sealed] {
            if b.capacity() > limit {
                *b = Vec::new();
            }
        }
    }
    pub(crate) fn last_key(&self) -> &[u8] {
        &self.last_key
    }
    pub(crate) fn set_last_key(&mut self, key: &[u8]) {
        debug_assert!(self.is_empty());
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
    }
}

/// The next shape can be committed without recomputing record lengths
/// as long as the open block has not changed.
pub(crate) struct Projection {
    shared: usize,
    shape: Shape,
    pub after: usize,
}

/// Why a record was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildError {
    /// The user key exceeds [`MAX_KEY_LEN`].
    KeyTooLong {
        /// Length of the rejected key.
        len: usize,
    },
    /// The value exceeds [`MAX_VALUE_LEN`].
    ValueTooLong {
        /// Length of the rejected value.
        len: usize,
    },
    /// The record sorts before the preceding record.
    OutOfOrder,
    /// The record has the same key as the previous record.
    DuplicateKey,
    /// Accepting the record would exceed [`MAX_BLOCK_LEN`].
    BlockFull,
    /// The run's block table or key area would exceed its 32-bit limits.
    RunFull,
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyTooLong { len } => {
                write!(f, "key of {len} bytes exceeds limit of {MAX_KEY_LEN}")
            }
            Self::ValueTooLong { len } => {
                write!(f, "value of {len} bytes exceeds limit of {MAX_VALUE_LEN}")
            }
            Self::OutOfOrder => f.write_str("record sorts before the previous record"),
            Self::DuplicateKey => f.write_str("duplicate key"),
            Self::BlockFull => write!(f, "record would exceed block limit of {MAX_BLOCK_LEN}"),
            Self::RunFull => f.write_str("run would exceed its 32-bit size or index limits"),
        }
    }
}

impl std::error::Error for BuildError {}
