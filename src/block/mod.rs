//! Compact, immutable, sorted data blocks.
//!
//! A block stores versioned records ordered by user key ascending, then
//! sequence number descending. [`BlockBuilder`] encodes records supplied in
//! that order. [`RecordWalk`] validates every record during run recovery.
//!
//! # Reading
//!
//! Full validation costs O(block length), so it is separated from access:
//!
//! - [`RecordWalk::validate_block_with`] validates bytes of unknown origin.
//! - [`BlockView::open`] costs O(1) and suits bytes already known to be valid,
//!   such as a validated block decompressed again into a scratch buffer. Its
//!   reads stay panic free and report what they touch; its documentation
//!   states the trust contract.
//! - [`BlockPosition`] is a cursor that does not borrow the block, so it can
//!   live beside the buffer it walks.
//!
//! # Format
//!
//! Flags, record count, metadata length and suffix length form a 13-byte
//! header. A common value tag follows when flagged. The restart directory,
//! record metadata, key suffixes and contiguous values follow in that order.
//! Integers are canonical unsigned LEB128 or little-endian u32. Metadata
//! stores shared/suffix lengths (one byte each when flagged), value tags
//! unless common, and sequences unless all zero. Tag 0 means a tombstone;
//! other tags mean value length plus one. Restart records have shared=0.
//! Each restart stores a suffix offset, a metadata offset unless metadata has
//! a fixed two-byte stride, and a value offset unless values have common width.
//! Readers validate exact region coverage, restart placement and key order.

mod builder;
mod reader;
mod varint;

#[cfg(test)]
mod tests;

use std::cmp::Ordering;

pub use builder::{BlockBuilder, BuildError};
#[cfg(test)]
pub use reader::Block;
pub use reader::{BlockPosition, BlockView, CorruptBlock, Record, Version};
pub(crate) use reader::{Corruption, RecordWalk};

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
const ZERO_SEQ: u8 = 1;
const FIXED_VALUE: u8 = 2;
const U8_META: u8 = 4;

/// Any record within the key and value limits fits in an empty block, so
/// [`BuildError::BlockFull`] always means "start a new block".
const _: () =
    assert!(MAX_KEY_LEN + MAX_VALUE_LEN + 4 * varint::MAX_LEN + HEADER_LEN + 12 <= MAX_BLOCK_LEN);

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

/// Compares internal keys: user key ascending, then sequence number
/// descending. This is the single definition of block order.
pub(crate) fn cmp_internal(a_key: &[u8], a_seq: u64, b_key: &[u8], b_seq: u64) -> Ordering {
    a_key.cmp(b_key).then(b_seq.cmp(&a_seq))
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
