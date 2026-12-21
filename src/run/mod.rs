//! Self-contained, immutable sorted runs of independently compressed blocks.
//!
//! A run stores versioned records across many [`block`](crate::block)s, with a
//! sparse index holding upper separators between blocks. [`RunBuilder`] consumes
//! records in internal-key order and compresses each block as it is cut.
//!
//! # Reading and ownership
//!
//! Every read takes a [`ReadWorkspace`], which owns the decompression buffer.
//! Returned values borrow from the run for uncompressed blocks and from the
//! workspace otherwise, under one signature. The borrow checker therefore
//! rejects a second read through the workspace while a result is alive.
//!
//! # Trust
//!
//! Four concerns are kept apart:
//!
//! - **Structural validation** is [`Run::recover_with_dictionary`], for checkpoint bytes.
//!   It verifies every checksum, decompresses every block and walks every
//!   record, using memory for one decoded block at a time.
//! - **Trusted runs** come from [`RunBuilder::finish`], which is not walked
//!   again. Reads of any [`Run`] never scan it.
//! - **Integrity** is a CRC-32 over each frame's header fields and stored
//!   bytes. Decompressing a frame verifies it first, at a small cost relative
//!   to decompression. An uncompressed frame is read in place, where a checksum
//!   would turn a lookup into a read of the whole block, so recovery
//!   verifies it. A checksum shows bytes are unchanged. It cannot show that
//!   whoever wrote them produced a valid run.
//!   External trained dictionaries are verified once during recovery and
//!   shared immutably by their runs, like validated run structure.
//! - **Checked decoding** is what [`RunView`] reads do on every path: they are
//!   panic free and report whatever malformed structure they touch, through
//!   [`CorruptRun`], whether or not the run was validated. Memory corruption
//!   of a validated compressed run is a reportable event, so reads on [`Run`]
//!   are fallible too.
//!
//! A point lookup binary searches restart keys, scans at most sixteen index
//! entries and then decodes one frame.
//!
//! # Format
//!
//! All integers are little-endian. A given record sequence, encoding, target
//! block length and dictionary always encode to the same bytes. A run
//! contains no process pointers.
//!
//! A run stores independently decodable blocks, the sparse block index, keys
//! and footer. It refers to at most one external immutable dictionary.
//!
//! ```text
//! frame := decoded_len_and_layout:u32 checksum:u32 stored
//! entry := frame_offset:u32 key_end:u32
//! index_key := shared_prefix:u16 suffix (length delimited by key_end)
//! footer := index_offset:u64 record_count:u64 block_count:u32 min_key_len:u32
//!           dictionary_id:u64 reserved_zero:u32 index_crc:u32 version:u32 magic:u32
//! ```
//!
//! The frame's low two bits are its layout, the third marks a split payload
//! and the upper 29 bits are the decoded length. Layout 0 stores the block
//! uncompressed. Layout 1 stores the blocks of a Zstandard frame without its
//! frame header; layout 2 also omits the header of the last, compressed
//! Zstandard block. A store holds no byte the frame header or the index
//! determines: the omitted frame header is a zero descriptor and a window of
//! the decoded length rounded up to a power of two, at least 1 KiB; the
//! omitted block header marks the last block, which fills the rest of the
//! payload. Frames carry no content size, checksum or dictionary ID.
//! Dictionary ID zero means no dictionary. The frame CRC covers its first four
//! bytes and stored payload. The index CRC covers the dictionary ID followed by
//! table and keys.
//!
//! A split payload's first Zstandard block decodes to exactly the block's
//! lengths and keys, everything before its values, and is readable alone as a
//! frame of one block. The values follow in the same Zstandard frame and may
//! refer back to the keys, so reading them decodes the whole frame. The first
//! block's header is omitted too: a split frame keeps its decoded length, at
//! most 128 KiB, in 18 bits, whether that block is compressed or raw in the
//! next bit, and its stored length in the upper 10. `codec.rs` decides which
//! blocks are split.
//!
//! The CRC is checked before either part is decoded, so changed bytes are
//! reported whichever part they lie in. A reader that decodes only the keys
//! does not notice values that were written wrongly under a valid CRC.
//! Recovery decodes both parts.
//!
//! Prepared compression and decompression tables live in the shared dictionary.
//!
//! The key area starts with the minimum key, then prefix-compressed separators.
//! Each separator is at least its block maximum and below the next first key,
//! except when a version chain crosses the boundary. The final key is the exact
//! run maximum. Every sixteenth key and the final key have zero shared prefix. Shared lengths
//! refer to the previous key and are capped at 65,535. The index CRC is
//! verified during full validation, while trusted reads check the entries they
//! touch. Runs must fit in `u32::MAX` bytes.
//!
//! Validation checks all regions, checksums, record ordering, index keys,
//! the minimum key and record count. Empty runs contain only the footer.
//! Internal keys increase across blocks; versions of one key may span blocks.
//! A lookup chooses the first block whose separator is at least the target.

mod builder;
mod cache;
mod codec;
mod compact;
#[cfg(feature = "diagnostics")]
pub(crate) mod copy_audit;
mod dictionary;
mod filter;
mod frame;
mod group;
mod index;
mod logical;
mod merge;
mod output_budget;
mod reader;
mod settled;
mod storage;
#[expect(
    dead_code,
    reason = "waiting runs are built independently of the directory"
)]
pub(crate) mod waiting;

#[cfg(test)]
mod tests;

use std::fmt;

use crate::block::Corruption;

pub use builder::RunBuilder;
pub(crate) use builder::reservation_bound;
pub(crate) use cache::BlockCache;
pub use codec::{Codec, Encoding};
#[cfg(test)]
pub use compact::CompactStats;
#[cfg(feature = "diagnostics")]
pub(crate) use compact::CopyStats;
#[cfg(test)]
pub use compact::workspace_estimate;
pub(crate) use compact::{
    BuildPlan, CompactBuildError, PiecePlan, SeqFloor, assemble_pieces, compact_limited_in,
    compact_piece, compact_with_in, plan_pieces,
};
pub use compact::{CompactLimits, Compacted, OutputCuts, workspace_estimate_for};
#[cfg(test)]
pub(crate) use compact::{compact_erasing, compact_with};
pub(crate) use filter::hash as key_hash;
#[cfg(feature = "diagnostics")]
pub(crate) use filter::take_prefix_hashes_built;
pub(crate) use filter::{MAX_FILTER_BYTES, MAX_PREFIX_FILTER_BYTES, PrefixProbe};
pub(crate) use group::RunList;
#[cfg(test)]
pub(crate) use logical::latest_in;
pub(crate) use logical::{ConflictingCopies, ReadError};
pub use logical::{LiveRecord, LiveValue, LogicalCursor, LogicalWorkspace};
pub(crate) use logical::{LookupQueue, LookupSource, has_version_at, latest_from};
pub(crate) use merge::Groups;
pub use merge::{MergeCursor, MergeWorkspace};
pub(crate) use output_budget::{OutputBudget, OutputCounters};
#[cfg(feature = "diagnostics")]
pub use reader::{
    BlockDecode, LookupBlock, SegmentSample, with_block_observer, with_lookup_observer,
};
pub use reader::{Run, RunView};

// Used beyond this module only by its tests.
#[cfg(test)]
pub use compact::{CONTEXT_ALLOWANCE, compact};
pub(crate) use dictionary::DICTIONARY_MULTIPLE;
pub(crate) use dictionary::{
    CapturedDictionary, DictionaryBaseline, DictionaryContext, SEGMENT_RAW_LEN, SharedDictionary,
};
pub(crate) use dictionary::{
    MAX_DICTIONARY, MAX_SAMPLE, MIN_DICTIONARY, MIN_STORED, SAMPLE_CHUNK, SAMPLE_MULTIPLE,
};
pub(crate) use dictionary::{dictionary_size, incompressible_sample};
#[cfg(test)]
pub use logical::RunSet;
#[cfg(test)]
pub use reader::RunCursor;
pub(crate) use reader::{LookupWorkspace, PersistedFilters, ReadWorkspace};

/// Default stored target: amortize the mandatory 8-byte frame header and
/// 10-byte index entry below one fortieth of a block, rounded up to a power
/// of two. Key suffixes are additional variable costs; dictionaries are shared per keyspace.
pub const TARGET_BLOCK_COMPRESSED: usize = 1024;
/// Fixed raw target for uncompressed runs.
pub const TARGET_BLOCK_LEN: usize = 16 << 10;
/// Largest accepted stored target. It keeps each run's raw cap at most 256 KiB,
/// so each block a lookup decodes is at most that plus one record whatever the
/// ratio.
pub const MAX_BLOCK_SIZE: usize = 4 << 10;
/// Raw cap per stored target byte. The cap binds only above this compression
/// ratio, where it bounds each decoded block (and a settled get).
pub const RAW_CAP_MULTIPLE: usize = 64;
/// Raw cap of the largest stored target, for bounds that hold for every run.
#[cfg(test)]
pub const MAX_RAW_BLOCK_CAP: usize = RAW_CAP_MULTIPLE * MAX_BLOCK_SIZE;

/// Raw block cap for a stored target, bounding decoded work independently of
/// compression ratio, except for a single oversized record.
pub const fn raw_block_cap(block_size: usize) -> usize {
    let size = if block_size == 0 {
        1
    } else if block_size > MAX_BLOCK_SIZE {
        MAX_BLOCK_SIZE
    } else {
        block_size
    };
    RAW_CAP_MULTIPLE * size
}
/// Raw cap at the default stored target.
#[cfg(any(test, feature = "diagnostics"))]
pub const RAW_BLOCK_CAP: usize = raw_block_cap(TARGET_BLOCK_COMPRESSED);
/// Scratch capacity kept per reader buffer when idle; also bounds point-lookup
/// block memoization so memo entries retain no bytes beyond reused scratch and
/// cover every configured `block_size` (up to 256 KiB raw caps plus one record).
pub(crate) const RETAINED_BUFFER_BYTES: usize = 1 << 20;

/// The largest input per output run accepted when flushing or compacting. It
/// keeps every run far enough inside the format's 32-bit index limits that
/// building one cannot fail.
pub const MAX_TARGET_RUN_LEN: usize = 1 << 30;

/// Input counted per record beyond its key and value when splitting output
/// into runs, so that the number of records in a run is bounded as well.
pub(crate) const RECORD_INPUT_OVERHEAD: usize = 16;

/// Uncompressed key and value bytes of one record (a tombstone counts its key).
pub(crate) fn payload_len(key: &[u8], value: crate::block::Value<'_>) -> usize {
    key.len()
        + match value {
            crate::block::Value::Bytes(bytes) => bytes.len(),
            crate::block::Value::Tombstone => 0,
        }
}

/// Logical input charged when splitting flush, ingestion and compaction runs.
pub(crate) fn input_len(key: &[u8], value: crate::block::Value<'_>) -> usize {
    payload_len(key, value) + RECORD_INPUT_OVERHEAD
}

const MAGIC: u32 = u32::from_le_bytes(*b"TSRA");
const FORMAT_VERSION: u32 = 6;
const TABLE_ENTRY_LEN: usize = 8;
const FOOTER_LEN: usize = 48;

/// Reads a little-endian `u32` from a fixed-size structure.
fn read_u32<const N: usize>(bytes: &[u8; N], at: usize) -> u32 {
    u32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

/// Reads a little-endian `u64` from a fixed-size structure.
fn read_u64<const N: usize>(bytes: &[u8; N], at: usize) -> u64 {
    let low = u64::from(read_u32(bytes, at));
    let high = u64::from(read_u32(bytes, at + 4));
    low | (high << 32)
}

/// Why a run's bytes were rejected as damaged: on loading a checkpoint,
/// which validates every run in full, or while reading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) struct CorruptRun {
    /// Byte offset in the run of the offending structure.
    pub offset: usize,
    /// The invariant that was violated.
    pub kind: RunCorruption,
}

/// The kinds of structural corruption detected in a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum RunCorruption {
    /// The bytes are too short to hold a footer.
    Truncated,
    /// The footer does not end with the run magic number.
    InvalidMagic,
    /// The footer declares a format version this build cannot read.
    UnsupportedVersion,
    /// The footer's regions do not exactly cover the bytes.
    InvalidFooter,
    /// A table entry, or the key it delimits, does not match the frames.
    InvalidIndex,
    /// The stored minimum key does not match the run's records.
    InvalidKeyRange,
    /// A frame header is inconsistent with its frame.
    InvalidFrame,
    /// A frame uses a compression codec this build cannot read.
    UnsupportedCodec,
    /// A frame's stored bytes or header fields, or the dictionary's bytes, do
    /// not match their checksum.
    ChecksumMismatch,
    /// A frame needs a dictionary and the run stores none.
    MissingDictionary,
    /// A frame's stored bytes do not decompress to its declared length.
    CorruptPayload,
    /// A persisted Bloom filter has an invalid length or rules out a stored key.
    InvalidFilter,
    /// A frame holds a block with no records.
    EmptyBlock,
    /// The footer's record count differs from the records stored.
    RecordCountMismatch,
    /// A block is malformed, or is out of order against the previous block.
    Block(Corruption),
}

impl fmt::Display for CorruptRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "corrupt run at offset {}: ", self.offset)?;
        match self.kind {
            RunCorruption::Truncated => f.write_str("too short for a footer"),
            RunCorruption::InvalidMagic => f.write_str("invalid magic number"),
            RunCorruption::UnsupportedVersion => f.write_str("unsupported format version"),
            RunCorruption::InvalidFooter => f.write_str("footer does not match the regions"),
            RunCorruption::InvalidIndex => f.write_str("index does not match the frames"),
            RunCorruption::InvalidKeyRange => f.write_str("minimum key does not match the records"),
            RunCorruption::InvalidFrame => f.write_str("inconsistent frame header"),
            RunCorruption::UnsupportedCodec => f.write_str("unsupported codec"),
            RunCorruption::ChecksumMismatch => f.write_str("checksum mismatch"),
            RunCorruption::MissingDictionary => f.write_str("frame needs a missing dictionary"),
            RunCorruption::CorruptPayload => f.write_str("corrupt compressed payload"),
            RunCorruption::InvalidFilter => f.write_str("invalid persisted filter"),
            RunCorruption::EmptyBlock => f.write_str("block has no records"),
            RunCorruption::RecordCountMismatch => f.write_str("record count mismatch"),
            RunCorruption::Block(kind) => write!(f, "invalid block: {kind}"),
        }
    }
}

impl std::error::Error for CorruptRun {}
