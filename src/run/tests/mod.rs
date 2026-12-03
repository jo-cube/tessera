//! The run format and its readers: physical, merged, logical, seeking and
//! ranged reads.

mod compact;
mod dictionary;
mod format;
mod forward;
mod logical;
mod merge;
mod ranges;
mod seek;
mod sequences;

use crate::run::{Codec, Run};

/// The magicless Zstandard frame a stored payload abbreviates, rebuilt
/// independently of the codec: a zero descriptor, a window of the decoded
/// length rounded up to a power of two (at least 1 KiB), and for a single
/// compressed block its header.
fn zstd_frame(single: bool, decoded_len: usize, stored: &[u8]) -> Vec<u8> {
    let log = decoded_len.max(1024).next_power_of_two().ilog2();
    let mut frame = vec![0, ((log - 10) << 3) as u8];
    if single {
        frame.extend_from_slice(&(((stored.len() as u32) << 3) | 5).to_le_bytes()[..3]);
    }
    frame.extend_from_slice(stored);
    frame
}

/// The literal section types of a magicless Zstandard frame's compressed
/// blocks: 0 raw, 1 RLE, 2 Huffman-coded, 3 with the previous table.
fn literal_types(stored: &[u8]) -> Vec<u8> {
    let mut rest = &stored[2..];
    let mut types = Vec::new();
    loop {
        let header = u32::from_le_bytes([rest[0], rest[1], rest[2], 0]);
        let size = (header >> 3) as usize;
        let stored_len = match (header >> 1) & 3 {
            1 => 1,
            2 => {
                types.push(rest[3] & 3);
                size
            }
            _ => size,
        };
        rest = &rest[3 + stored_len..];
        if header & 1 != 0 {
            assert!(rest.is_empty());
            return types;
        }
    }
}
fn literal_counts(run: &Run<Vec<u8>>) -> [usize; 4] {
    let view = run.view();
    let mut counts = [0; 4];
    for block in 0..view.block_count() {
        let frame = view.frame(block).unwrap();
        assert_eq!(frame.codec, Codec::Zstd);
        for kind in literal_types(&zstd_frame(frame.single, frame.decoded_len, frame.stored)) {
            counts[kind as usize] += 1;
        }
    }
    counts
}
