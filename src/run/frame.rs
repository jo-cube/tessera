//! Frame headers, checksums and bounded structural checks. Headers bind the
//! codec and decoded length to the stored payload;
//! checksums are verified before compressed data reaches the decoder.

use crc32fast::Hasher;

use crate::block::{CorruptBlock, MAX_BLOCK_LEN};

use super::codec::Codec;
use super::{CorruptRun, RunCorruption, read_u32};

/// Length of a frame header.
pub(super) const HEADER_LEN: usize = 8;

/// The header bytes covered by the checksum.
const CHECKSUMMED_LEN: usize = 4;

/// Low header bits of a Zstandard payload that is one compressed block.
const SINGLE_BLOCK: u8 = 2;

/// Seals the packed layout/decoded-length word and stored payload. `single`
/// marks a Zstandard payload that is one compressed block.
pub(super) fn header(
    codec: Codec,
    single: bool,
    decoded_len: usize,
    stored: &[u8],
) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    let layout = if single {
        SINGLE_BLOCK
    } else {
        codec.to_byte()
    };
    let flags = ((decoded_len as u32) << 2) | u32::from(layout);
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
    /// Whether a Zstandard payload is one compressed block without headers.
    pub(super) single: bool,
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

        let layout = header[0] & 3;
        let single = layout == SINGLE_BLOCK;
        let codec = if single {
            Codec::Zstd
        } else {
            Codec::from_byte(layout).ok_or_else(|| error(RunCorruption::UnsupportedCodec))?
        };
        let decoded_len = (read_u32(header, 0) >> 2) as usize;
        let raw_len_differs = codec == Codec::None && decoded_len != stored.len();
        if decoded_len > MAX_BLOCK_LEN || raw_len_differs {
            return Err(error(RunCorruption::InvalidFrame));
        }
        Ok(Self {
            offset,
            header,
            codec,
            single,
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

    #[test]
    fn copied_headers_keep_their_checksum_and_reject_damage() {
        let payload = b"compressed block payload spanning multiple words for crc combine";
        let raw_len = 256usize;
        let orig = header(Codec::Zstd, false, raw_len, payload);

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
