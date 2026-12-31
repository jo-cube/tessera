//! Streaming XXH64 with seed zero. All arithmetic is modulo 2^64.
//! [XXH64 specification](https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md)

use std::num::Wrapping as W;

const P1: W<u64> = W(11_400_714_785_074_694_791);
const P2: W<u64> = W(14_029_467_366_897_019_727);
const P3: W<u64> = W(1_609_587_929_392_839_161);
const P4: W<u64> = W(9_650_029_242_287_828_579);
const P5: W<u64> = W(2_870_177_450_012_600_261);

fn round(acc: W<u64>, word: W<u64>) -> W<u64> {
    W((acc + word * P2).0.rotate_left(31)) * P1
}

pub(super) struct Hasher {
    lanes: [W<u64>; 4],
    len: u64,
    tail: [u8; 32],
}

impl Hasher {
    pub(super) fn new() -> Self {
        Self {
            lanes: [P1 + P2, P2, W(0), W(0) - P1],
            len: 0,
            tail: [0; 32],
        }
    }

    fn stripe(lanes: &mut [W<u64>; 4], bytes: &[u8; 32]) {
        for (lane, word) in lanes.iter_mut().zip(bytes.as_chunks::<8>().0) {
            *lane = round(*lane, W(u64::from_le_bytes(*word)));
        }
    }

    pub(super) fn update(&mut self, mut bytes: &[u8]) {
        let held = self.len as usize % 32;
        self.len += bytes.len() as u64;
        if held != 0 {
            let take = (32 - held).min(bytes.len());
            self.tail[held..held + take].copy_from_slice(&bytes[..take]);
            if held + take < 32 {
                return;
            }
            Self::stripe(&mut self.lanes, &self.tail);
            bytes = &bytes[take..];
        }
        let (stripes, rest) = bytes.as_chunks();
        for stripe in stripes {
            Self::stripe(&mut self.lanes, stripe);
        }
        self.tail[..rest.len()].copy_from_slice(rest);
    }

    pub(super) fn finalize(&self) -> u64 {
        let mut h = P5;
        if self.len >= 32 {
            h = W(0);
            for (lane, shift) in self.lanes.into_iter().zip([1, 7, 12, 18]) {
                h += W(lane.0.rotate_left(shift));
            }
            for lane in self.lanes {
                h = (h ^ round(W(0), lane)) * P1 + P4;
            }
        }
        h += W(self.len);
        let (words, rest) = self.tail[..self.len as usize % 32].as_chunks::<8>();
        for word in words {
            h ^= round(W(0), W(u64::from_le_bytes(*word)));
            h = W(h.0.rotate_left(27)) * P1 + P4;
        }
        let mut rest = rest;
        if let Some((word, tail)) = rest.split_first_chunk() {
            h ^= W(u64::from(u32::from_le_bytes(*word))) * P1;
            h = W(h.0.rotate_left(23)) * P2 + P3;
            rest = tail;
        }
        for &byte in rest {
            h ^= W(u64::from(byte)) * P5;
            h = W(h.0.rotate_left(11)) * P1;
        }
        h = (h ^ (h >> 33)) * P2;
        h = (h ^ (h >> 29)) * P3;
        (h ^ (h >> 32)).0
    }
}

pub(super) fn checksum(parts: &[&[u8]]) -> u64 {
    let mut hash = Hasher::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize()
}

#[test]
fn xxh64_matches_the_published_vectors_across_buffer_boundaries() {
    // xxHash cli/xsum_sanity_check.c, XSUM_XXH64_testdata and XSUM_fillTestBuffer.
    let mut state = 2_654_435_761u64;
    let data = [0u8; 222].map(|_| {
        let b = (state >> 56) as u8;
        state = state.wrapping_mul(11_400_714_785_074_694_797);
        b
    });
    for (len, expected) in [
        (0, 0xef46_db37_51d8_e999),
        (1, 0xe934_a84a_db05_2768),
        (4, 0x9136_a0dc_a574_57ee),
        (14, 0x8282_dcc4_994e_35c8),
        (222, 0xb641_ae8c_b691_c174),
    ] {
        let bytes = &data[..len];
        assert_eq!(checksum(&[bytes]), expected);
        for width in 1..=len {
            let mut h = Hasher::new();
            for piece in bytes.chunks(width) {
                h.update(piece);
                h.update(&[]);
            }
            assert_eq!(h.finalize(), expected);
        }
    }
}
