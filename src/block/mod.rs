//! Compact, immutable, sorted data blocks.
//!
//! A block stores one record per key in strictly increasing key order.
//! [`BlockBuilder`] encodes records supplied in that order. The test walk
//! validates every record in a checkpoint.
//!
//! # Reading
//!
//! Full validation costs O(block length), so it is separated from access:
//!
//! - `RecordWalk::validate_block_with` checks recovered blocks in tests.
//! - [`BlockView::open`] costs O(1) and suits bytes already known to be valid,
//!   such as a validated block decompressed again into a scratch buffer. Its
//!   reads stay panic free and report what they touch; its documentation
//!   states the trust contract.
//! - [`BlockPosition`] is a cursor that does not borrow the block, so it can
//!   live beside the buffer it walks.
//!
//! # Format
//!
//! In an ordinary block the layout byte, record count, metadata length and suffix length form
//! a 13-byte header. Bit 0 selects restarts, bit 4 a series. An empty block
//! has layout zero. A common value tag follows when flagged. The restart
//! directory, record metadata, key suffixes and values follow in that order.
//! When every record holds a value of the same width in `2..=64` bytes and
//! the block has at least 4 records, the values section is flagged and stored
//! as byte planes. Byte 0 of every value comes first, then byte 1, and so on.
//! Other values can share a suffix or use contiguous storage.
//! Integers here are canonical unsigned LEB128 or
//! little-endian u32. Metadata stores shared/suffix lengths (one byte each
//! when flagged), and value tags unless common.
//! Tag 0 means a tombstone; other tags mean value length plus one. Restart
//! records have shared=0. Each restart stores a suffix offset, a metadata
//! offset unless metadata has a fixed two-byte stride, and a value offset
//! unless values have common width. Readers validate exact region coverage,
//! plane dimensions, restart placement and key order.
//!
//! With a shared value suffix, the common tag still describes a whole
//! value. The values section stores each distinct front followed by the
//! common ending once. Removing one full width leaves one front for
//! each remaining record, so no extra length is stored.
//!
//! A series block holds fixed-width rows in consecutive
//! ranges. Its header is a flag byte, row count, key width and range count
//! (three u32s), then one byte of value width. Each range starts with a
//! u16 row ordinal and a full key. The last four key bytes advance as a
//! big-endian integer. Values follow in byte planes, or one base per range
//! when the same increment reconstructs them too.
//!
//! Bit 7 denotes live rows with a common tag of one. Their prefix keys
//! address no individual value bytes. Instead, the values section holds
//! up to eight groups. After the group count, multiple groups have one
//! group byte per row and a u16 start for each group after the first.
//! Each group has a row count and pairs of a u16-length literal and a
//! field, ending in a literal with field zero. A field selects key bytes
//! or a column, optionally through a byte ID per row. Column boundaries
//! use a fixed width, u16 ends or byte lengths with cumulative u16 ends
//! every restart span (including the last partial span).

mod builder;
mod columns;
mod reader;
pub(crate) mod varint;

#[cfg(test)]
pub(crate) mod tests;

pub use builder::{BlockBuilder, BuildError};
#[cfg(test)]
pub(crate) use reader::RecordWalk;
#[cfg(test)]
pub(crate) use reader::opens as block_view_opens;
pub(crate) use reader::{BlockLayout, Corruption, Head, LocatedValue, ValueBuffer};
pub use reader::{BlockPosition, BlockView, CorruptBlock, Record};

/// Number of records between restart points written by [`BlockBuilder`].
pub const RESTART_INTERVAL: usize = 16;

/// Maximum user key length in bytes.
pub const MAX_KEY_LEN: usize = 1 << 16;

/// Maximum value length in bytes.
pub const MAX_VALUE_LEN: usize = 1 << 26;

/// Maximum encoded block length in bytes.
///
/// This is a hard format ceiling, not a target block size. Keeping all limits
/// well below `u32::MAX` means offsets fit their encoding and sums of bounded
/// lengths cannot overflow, even with a 32-bit `usize`. Raising a limit later
/// does not invalidate existing blocks.
pub const MAX_BLOCK_LEN: usize = 1 << 27;

const HEADER_LEN: usize = 13;
pub(crate) const SERIES: u8 = 16;
const SERIES_VALUES: u8 = 32;
pub(crate) const SHARED_SUFFIX: u8 = 64;
/// Bound each reader's scratch for assembling one value.
const MAX_SHARED_WIDTH: usize = 4096;
const RESTARTS: u8 = 1;
pub(crate) const COLUMNS: u8 = 128;

/// The low word of a fixed-width, big-endian counter.
fn low_word(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(*bytes.last_chunk().expect("at least four bytes"))
}
pub(crate) const FIXED_VALUE: u8 = 2;
const U8_META: u8 = 4;
pub(crate) const BYTE_PLANES: u8 = 8;

/// Inclusive value-width bounds for byte-plane storage.
pub(crate) const MIN_PLANE_WIDTH: usize = 2;
pub(crate) const MAX_PLANE_WIDTH: usize = 64;
/// Minimum record count for byte-plane storage.
pub(crate) const MIN_PLANE_RECORDS: usize = 4;

/// Returns the fixed value width when `common_tag` and `count` call for
/// byte-plane storage.
pub(crate) fn plane_width(common_tag: Option<u64>, count: usize) -> Option<usize> {
    let width = common_tag?.checked_sub(1)?;
    (count >= MIN_PLANE_RECORDS
        && (MIN_PLANE_WIDTH as u64..=MAX_PLANE_WIDTH as u64).contains(&width))
    .then_some(width as usize)
}

/// Any record within the key and value limits fits in an empty block, so
/// [`BuildError::BlockFull`] always means "start a new block".
const _: () =
    assert!(MAX_KEY_LEN + MAX_VALUE_LEN + 3 * varint::MAX_LEN + HEADER_LEN + 12 <= MAX_BLOCK_LEN);

/// The payload of a record: either value bytes or a deletion marker.
///
/// An empty value is `Bytes(b"")`, which is distinct from `Tombstone`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    /// The record holds these value bytes, which may be empty.
    Bytes(&'a [u8]),
    /// The record marks its user key as deleted.
    Tombstone,
}

pub(crate) fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let len = a.len().min(b.len());
    let mut offset = 0;
    let (a_chunks, _) = a[..len].as_chunks::<8>();
    let (b_chunks, _) = b[..len].as_chunks::<8>();
    for (&ac, &bc) in a_chunks.iter().zip(b_chunks) {
        let diff = u64::from_le_bytes(ac) ^ u64::from_le_bytes(bc);
        if diff != 0 {
            return offset + (diff.trailing_zeros() / 8) as usize;
        }
        offset += 8;
    }
    while offset < len && a[offset] == b[offset] {
        offset += 1;
    }
    offset
}

#[cfg(test)]
mod prefix_tests {
    use super::common_prefix_len;

    #[test]
    fn common_prefix_len_matches_bytewise_across_word_boundaries() {
        let base: Vec<u8> = (0..33u8).collect();
        for len_a in 0..=base.len() {
            for len_b in 0..=base.len() {
                assert_eq!(
                    common_prefix_len(&base[..len_a], &base[..len_b]),
                    len_a.min(len_b)
                );
            }
            for diff_at in 0..len_a {
                let mut other = base[..len_a].to_vec();
                other[diff_at] ^= 0x80;
                assert_eq!(common_prefix_len(&base[..len_a], &other), diff_at);
            }
        }
    }
}
