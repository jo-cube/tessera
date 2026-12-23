//! The run format and its readers.

pub(super) mod dictionary;
mod format;
mod merge;
mod model;
mod ranges;
mod seek;

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::Arc;

use crate::block::{MAX_KEY_LEN, Record, Value};
use crate::run::{
    Codec, Encoding, MergeCursor, MergeWorkspace, Run, RunBuilder, RunList, SharedDictionary,
};
use crate::test_support::{Rng, edge_keys};

/// A record as the models hold it: key, sequence and value, or `None` for a
/// tombstone.
type Owned = (Vec<u8>, u64, Option<Vec<u8>>);

fn owned_record(record: Record<'_>) -> Owned {
    let value = match record.value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    };
    (record.key.to_vec(), record.seq, value)
}

/// Records with the keys `key:00000` upward and one short value.
fn numbered(range: Range<usize>) -> Vec<Owned> {
    let record = |i| {
        (
            format!("key:{i:05}").into_bytes(),
            0,
            Some(b"value".to_vec()),
        )
    };
    range.map(record).collect()
}

/// Builds `records`, which must be in internal order, in blocks of about
/// `target` raw bytes.
fn build(codec: Codec, records: &[Owned], target: usize) -> Run<Vec<u8>> {
    build_with(RunBuilder::with_raw_block_target(codec, target), records)
}

/// Runs a merge can address by position.
#[derive(Debug)]
pub(super) struct Runs(pub(super) Vec<Run<Vec<u8>>>);

impl RunList for Runs {
    fn run(&self, position: usize) -> &Run<Vec<u8>> {
        &self.0[position]
    }
}

impl Runs {
    /// A merge of `groups` of runs with disjoint keys.
    pub(super) fn merge<'a, I>(
        &'a self,
        groups: I,
        workspace: &'a mut MergeWorkspace,
    ) -> MergeCursor<'a>
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: ExactSizeIterator,
    {
        MergeCursor::grouped(self, groups, workspace)
    }
}

/// Keys for one model case, from [`edge_keys`]: usually short, sometimes
/// long enough that shared prefixes and suffixes pass a byte's range, and
/// sometimes up to the key limit, with one key at it.
fn case_keys(rng: &mut Rng, count: usize) -> Vec<Vec<u8>> {
    let max_len = [12, 96, 96, 600, MAX_KEY_LEN][rng.below(5)];
    let mut keys = edge_keys(rng, count, max_len);
    if max_len == MAX_KEY_LEN {
        let at = rng.below(keys.len());
        keys[at] = vec![keys[at].first().copied().unwrap_or(0); MAX_KEY_LEN];
        keys.sort();
        keys.dedup();
    }
    keys
}

/// The value of version `seq` of `key`, decided by both alone so that copies
/// of a version in different runs are identical: a tombstone, an empty
/// value, a short value, or one longer than most blocks.
fn edge_value(key: &[u8], seq: u64) -> Option<Vec<u8>> {
    let hash = key.iter().fold(seq ^ 0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    });
    let len = (hash >> 16) as usize;
    match hash % 16 {
        0 | 1 => None,
        2 => Some(Vec::new()),
        3 => Some(vec![hash as u8; 1500 + len % 6000]),
        _ => Some(vec![hash as u8; len % 24]),
    }
}

/// Records of one run in internal order, over the keys `pick` admits: most
/// keys hold one version, some a short chain and a few a chain long enough
/// to span several blocks. Sequence numbers are drawn below `seqs`, so runs
/// share versions, or with `seqs` at `u64::MAX` from the whole range and its
/// ends.
fn edge_records(
    rng: &mut Rng,
    keys: &[Vec<u8>],
    seqs: u64,
    mut pick: impl FnMut(&mut Rng) -> bool,
) -> Vec<Owned> {
    let mut records = Vec::new();
    for key in keys {
        if !pick(rng) {
            continue;
        }
        let versions = match rng.below(24) {
            0 => 40 + rng.below(90),
            1..6 => 2 + rng.below(4),
            _ => 1,
        };
        let mut chain = BTreeSet::new();
        for _ in 0..versions {
            chain.insert(match seqs {
                u64::MAX => match rng.below(8) {
                    0 => [0, 1, 1 << 63, u64::MAX][rng.below(4)],
                    _ => rng.next() >> rng.below(64),
                },
                _ => rng.next() % seqs,
            });
        }
        records.extend(
            chain
                .into_iter()
                .rev()
                .map(|seq| (key.clone(), seq, edge_value(key, seq))),
        );
    }
    records
}

/// A builder in one of the ways runs encode blocks: uncompressed,
/// Zstandard with compressed or raw literals, or with a shared trained
/// dictionary, each at a fixed raw block target (1 cuts before every
/// record), and Zstandard with adaptive blocks aimed at a compressed size.
/// Half the dictionary targets are long enough for split blocks.
/// Returns the builder and a description for failure messages.
fn edge_builder<'d>(
    rng: &mut Rng,
    dictionary: &'d Arc<SharedDictionary>,
) -> (RunBuilder<'d>, String) {
    let target = [1, 48, 256, 1024, 4096, 16 << 10][rng.below(6)];
    let raw_literals = Encoding {
        codec: Codec::Zstd,
        raw_literals: true,
    };
    let (mut builder, name) = match rng.below(5) {
        0 => (
            RunBuilder::with_raw_block_target(Codec::None, target),
            "none",
        ),
        1 => (
            RunBuilder::with_raw_block_target(Codec::Zstd, target),
            "zstd",
        ),
        2 => (
            RunBuilder::with_raw_block_target(raw_literals, target),
            "raw literals",
        ),
        3 => (
            RunBuilder::with_target_block_compressed(Codec::Zstd, target.min(4096)),
            "adaptive",
        ),
        _ => (
            RunBuilder::with_raw_block_target(Codec::Zstd, [target, 32 << 10][rng.below(2)]),
            "dictionary",
        ),
    };
    if name == "dictionary" {
        builder.set_dictionary(Some(dictionary));
    }
    (builder, format!("{name} {target}"))
}

/// Builds `records`, which must be in internal order.
fn build_with(mut builder: RunBuilder<'_>, records: &[Owned]) -> Run<Vec<u8>> {
    for (key, seq, value) in records {
        let value = value.as_deref().map_or(Value::Tombstone, Value::Bytes);
        builder.add(key, *seq, value).unwrap();
    }
    assert_eq!(builder.len(), records.len());
    builder.finish()
}

/// The magicless Zstandard frame a stored payload abbreviates, rebuilt
/// independently of the codec: a zero descriptor, a window of the decoded
/// length rounded up to a power of two (at least 1 KiB), the first block's
/// header if the payload is split, and the last block's if it is implied.
/// `flags` is the frame header's first word.
fn zstd_frame(flags: u32, decoded_len: usize, mut stored: &[u8]) -> Vec<u8> {
    let log = decoded_len.max(1024).next_power_of_two().ilog2();
    let mut rebuilt = vec![0, ((log - 10) << 3) as u8];
    if flags & 4 != 0 {
        let (compressed, len) = ((flags >> 21) & 1, flags >> 22);
        rebuilt.extend_from_slice(&((len << 3) | (compressed << 2)).to_le_bytes()[..3]);
        let (keys, values) = stored.split_at(len as usize);
        rebuilt.extend_from_slice(keys);
        stored = values;
    }
    if flags & 3 == 2 {
        rebuilt.extend_from_slice(&(((stored.len() as u32) << 3) | 5).to_le_bytes()[..3]);
    }
    rebuilt.extend_from_slice(stored);
    rebuilt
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
        for kind in literal_types(&zstd_frame(frame.flags(), frame.decoded_len, frame.stored)) {
            counts[kind as usize] += 1;
        }
    }
    counts
}
