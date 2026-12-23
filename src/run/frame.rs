//! Frame headers, checksums and bounded structural checks. Headers bind the
//! codec and decoded length to the stored payload;
//! checksums are verified before compressed data reaches the decoder.

use crc32fast::Hasher;

use crate::block::{CorruptBlock, MAX_BLOCK_LEN};

use super::codec::{BLOCK_SIZE_MAX, Codec, KeysPart, Layout};
use super::{CorruptRun, RunCorruption, read_u32};

/// Length of a frame header.
pub(super) const HEADER_LEN: usize = 8;

/// The header bytes covered by the checksum.
const CHECKSUMMED_LEN: usize = 4;

/// Low header bits of a Zstandard payload whose last block has no header.
const SINGLE_BLOCK: u8 = 2;
/// The header bit of a split Zstandard payload. Such a block is short, so the
/// bits above its length describe the payload's first part.
const SPLIT: u8 = 4;
const LEN_SHIFT: u32 = 3;
const KEYS_COMPRESSED_SHIFT: u32 = 21;
const KEYS_LEN_SHIFT: u32 = 22;
const SPLIT_LEN_MASK: u32 = (1 << (KEYS_COMPRESSED_SHIFT - LEN_SHIFT)) - 1;
const _: () = assert!(MAX_BLOCK_LEN <= (u32::MAX >> LEN_SHIFT) as usize);
const _: () = assert!(BLOCK_SIZE_MAX <= SPLIT_LEN_MASK as usize);
const _: () = assert!(KeysPart::MAX_LEN <= (u32::MAX >> KEYS_LEN_SHIFT) as usize);

/// Seals the packed layout/decoded-length word and stored payload.
pub(super) fn header(
    codec: Codec,
    layout: Layout,
    decoded_len: usize,
    stored: &[u8],
) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    let bits = if layout.single {
        SINGLE_BLOCK
    } else {
        codec.to_byte()
    };
    let mut flags = ((decoded_len as u32) << LEN_SHIFT) | u32::from(bits);
    if let Some(keys) = layout.keys {
        debug_assert!(decoded_len <= BLOCK_SIZE_MAX && keys.len() <= KeysPart::MAX_LEN);
        flags |= u32::from(SPLIT)
            | (u32::from(keys.compressed) << KEYS_COMPRESSED_SHIFT)
            | (u32::from(keys.len) << KEYS_LEN_SHIFT);
    }
    header[..4].copy_from_slice(&flags.to_le_bytes());
    let checksum = checksum(&header[..CHECKSUMMED_LEN], stored);
    header[CHECKSUMMED_LEN..].copy_from_slice(&checksum.to_le_bytes());
    header
}

fn checksum(header: &[u8], stored: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(header);
    hasher.update(stored);
    hasher.finalize()
}

/// A frame whose header fields have passed their constant-time checks.
#[derive(Clone, Copy, Debug)]
pub(super) struct Frame<'a> {
    offset: usize,
    header: &'a [u8; HEADER_LEN],
    pub(super) codec: Codec,
    pub(super) layout: Layout,
    pub(super) decoded_len: usize,
    pub(super) dictionary: Option<&'a super::dictionary::SharedDictionary>,
    pub(super) stored: &'a [u8],
}

impl<'a> Frame<'a> {
    /// Checks the header of the frame at `offset` in the run.
    pub(super) fn parse(
        offset: usize,
        header: &'a [u8; HEADER_LEN],
        stored: &'a [u8],
    ) -> Result<Self, CorruptRun> {
        let error = |kind| CorruptRun { offset, kind };

        let low = header[0] & 3;
        let flags = read_u32(header, 0);
        let mut decoded_len = flags >> LEN_SHIFT;
        let keys = (header[0] & SPLIT != 0).then(|| {
            decoded_len &= SPLIT_LEN_MASK;
            KeysPart {
                compressed: (flags >> KEYS_COMPRESSED_SHIFT) & 1 != 0,
                len: (flags >> KEYS_LEN_SHIFT) as u16,
            }
        });
        let decoded_len = decoded_len as usize;
        let layout = Layout {
            single: low == SINGLE_BLOCK,
            keys,
        };
        let codec = if layout.single {
            Codec::Zstd
        } else {
            Codec::from_byte(low).ok_or_else(|| error(RunCorruption::UnsupportedCodec))?
        };
        let invalid = match codec {
            Codec::None => decoded_len != stored.len() || keys.is_some(),
            Codec::Zstd => keys.is_some_and(|keys| keys.len() == 0 || keys.len() >= stored.len()),
        };
        if decoded_len > MAX_BLOCK_LEN || invalid {
            return Err(error(RunCorruption::InvalidFrame));
        }
        Ok(Self {
            offset,
            header,
            codec,
            layout,
            decoded_len,
            stored,
            dictionary: None,
        })
    }

    /// Verifies the frame and returns its unchanged header for copying.
    pub(super) fn verified_header(&self) -> Result<[u8; HEADER_LEN], CorruptRun> {
        self.verify_checksum()?;
        Ok(*self.header)
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn checksummed_len(&self) -> usize {
        CHECKSUMMED_LEN + self.stored.len()
    }

    pub(super) fn verify_checksum(&self) -> Result<(), CorruptRun> {
        if checksum(&self.header[..CHECKSUMMED_LEN], self.stored) == read_u32(self.header, 4) {
            Ok(())
        } else {
            Err(self.error(RunCorruption::ChecksumMismatch))
        }
    }

    pub(super) fn error(&self, kind: RunCorruption) -> CorruptRun {
        CorruptRun {
            offset: self.offset,
            kind,
        }
    }

    /// Places a block error in the run. A position inside a compressed block
    /// has no meaning in the run's bytes, so it is reported at the frame.
    pub(super) fn block_error(&self, error: CorruptBlock) -> CorruptRun {
        let offset = if self.codec == Codec::None {
            self.offset + HEADER_LEN + error.offset
        } else {
            self.offset
        };
        CorruptRun {
            offset,
            kind: RunCorruption::Block(error.kind),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl<'a> Frame<'a> {
        /// The header's first word.
        pub(crate) fn flags(&self) -> u32 {
            read_u32(self.header, 0)
        }
    }

    #[test]
    fn copied_headers_keep_their_checksum_and_reject_damage() {
        let payload = b"compressed block payload spanning multiple words for crc combine";
        let raw_len = 256usize;
        let orig = header(Codec::Zstd, Layout::default(), raw_len, payload);

        let frame = Frame::parse(0, &orig, payload).expect("valid frame");
        assert_eq!(frame.verified_header().expect("verified header"), orig);

        let mut damaged = payload.to_vec();
        damaged[5] ^= 1;
        let bad = Frame::parse(0, &orig, &damaged).expect("header still parses");
        assert_eq!(
            bad.verified_header().unwrap_err().kind,
            RunCorruption::ChecksumMismatch
        );
    }
}
