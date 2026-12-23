//! Executable specification of the block format and its API.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::block::{
    Block, BlockBuilder, BlockPosition, BlockView, BuildError, CorruptBlock, Corruption,
    MAX_KEY_LEN, MAX_VALUE_LEN, RESTART_INTERVAL, Record, Value, ValueBuffer, Version,
};

type Owned = (Vec<u8>, u64, Option<Vec<u8>>);

fn value_of(value: &Option<Vec<u8>>) -> Value<'_> {
    match value {
        Some(bytes) => Value::Bytes(bytes),
        None => Value::Tombstone,
    }
}

fn build(records: &[Owned]) -> Vec<u8> {
    let mut builder = BlockBuilder::new();
    for (key, seq, value) in records {
        builder.add(key, *seq, value_of(value)).unwrap();
    }
    assert_eq!(builder.len(), records.len());
    let expected_len = builder.encoded_len();
    let bytes = builder.finish();
    assert_eq!(bytes.len(), expected_len);
    bytes
}

fn owned(key: &[u8], seq: u64, value: Option<&[u8]>) -> Owned {
    (key.to_vec(), seq, value.map(<[u8]>::to_vec))
}

/// Larger than any test block, so a traversal that stops advancing fails
/// quickly instead of exhausting memory.
const RECORD_BOUND: usize = 100_000;

fn collect<B: AsRef<[u8]>>(block: &Block<B>) -> Vec<Owned> {
    let mut cursor = block.cursor();
    let mut records = Vec::new();
    while let Some(Record { key, seq, value }) = cursor.next_record() {
        let value = match value {
            Value::Bytes(bytes) => Some(bytes.to_vec()),
            Value::Tombstone => None,
        };
        records.push((key.to_vec(), seq, value));
        assert!(records.len() < RECORD_BOUND, "cursor did not terminate");
    }
    records
}

/// Deterministic SplitMix64, so failures reproduce from the seed alone.
use crate::test_support::Rng;

fn corruption(bytes: &[u8]) -> Corruption {
    Block::new(bytes).unwrap_err().kind
}

#[test]
fn empty_block_is_valid_and_has_no_records() {
    let builder = BlockBuilder::new();
    assert!(builder.is_empty());
    let bytes = builder.finish();
    assert_eq!(bytes, [0; super::HEADER_LEN]);

    let block = Block::new(bytes).unwrap();
    assert!(block.is_empty());
    assert_eq!(block.len(), 0);
    let mut scratch = ValueBuffer::default();
    assert_eq!(block.get(b"", &mut scratch), None);
    assert_eq!(block.get(b"anything", &mut scratch), None);
    assert_eq!(block.cursor().next_record(), None);
}

/// A builder refuses a record out of internal order, a repeated version and
/// a key or value over the limit, and stays usable: a refused record
/// changes nothing.
#[test]
fn a_builder_refuses_disorder_and_over_limit_records_and_stays_usable() {
    let mut builder = BlockBuilder::new();
    let long_key = vec![b'k'; MAX_KEY_LEN + 1];
    assert_eq!(
        builder.add(&long_key, 1, Value::Tombstone),
        Err(BuildError::KeyTooLong {
            len: MAX_KEY_LEN + 1
        })
    );
    let long_value = vec![0; MAX_VALUE_LEN + 1];
    assert_eq!(
        builder.add(b"k", 1, Value::Bytes(&long_value)),
        Err(BuildError::ValueTooLong {
            len: MAX_VALUE_LEN + 1
        })
    );
    assert!(builder.is_empty());
    builder.add(b"b", 5, Value::Bytes(b"x")).unwrap();
    let len = builder.encoded_len();

    let lower_key = builder.add(b"a", 5, Value::Bytes(b"x"));
    let higher_seq = builder.add(b"b", 6, Value::Bytes(b"x"));
    let duplicate = builder.add(b"b", 5, Value::Tombstone);
    assert_eq!(lower_key, Err(BuildError::OutOfOrder));
    assert_eq!(higher_seq, Err(BuildError::OutOfOrder));
    assert_eq!(duplicate, Err(BuildError::DuplicateKey));

    assert_eq!(builder.len(), 1);
    assert_eq!(builder.encoded_len(), len);
    builder.add(b"b", 4, Value::Tombstone).unwrap();
    builder.add(b"c", 9, Value::Bytes(b"y")).unwrap();

    let block = Block::new(builder.finish()).unwrap();
    assert_eq!(
        collect(&block),
        [
            owned(b"b", 5, Some(b"x")),
            owned(b"b", 4, None),
            owned(b"c", 9, Some(b"y")),
        ]
    );
}

#[test]
fn prefix_compression_reconstructs_keys_and_saves_space() {
    let keys: [&[u8]; 7] = [b"a", b"ab", b"abc", b"abd", b"abd\0", b"b", b"ba"];
    let records: Vec<Owned> = keys.iter().map(|k| owned(k, 1, Some(b""))).collect();
    let block = Block::new(build(&records)).unwrap();
    assert_eq!(collect(&block), records);

    let long: Vec<Owned> = (0..16u8)
        .map(|i| {
            let mut key = vec![b'x'; 1000];
            key.push(i);
            (key, 1, None)
        })
        .collect();
    assert!(build(&long).len() < 1000 + 16 * 8 + 8);
}

#[test]
fn block_works_over_any_byte_storage() {
    let bytes = build(&[owned(b"k", 1, Some(b"v"))]);
    let expected = Some(Version {
        seq: 1,
        value: Value::Bytes(b"v"),
    });

    let mut scratch = ValueBuffer::default();
    assert_eq!(
        Block::new(&bytes[..]).unwrap().get(b"k", &mut scratch),
        expected
    );
    let shared: Arc<[u8]> = Arc::from(bytes.as_slice());
    assert_eq!(
        Block::new(shared).unwrap().get(b"k", &mut scratch),
        expected
    );
    assert_eq!(Block::new(bytes).unwrap().get(b"k", &mut scratch), expected);
}

fn owned_record(record: Record<'_>) -> Owned {
    let value = match record.value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    };
    (record.key.to_vec(), record.seq, value)
}

fn walk(view: BlockView<'_>) -> Result<Vec<Owned>, CorruptBlock> {
    let mut position = BlockPosition::new();
    let mut records = Vec::new();
    while let Some(record) = position.next_record(view)? {
        records.push(owned_record(record));
        assert!(records.len() < RECORD_BOUND, "position did not terminate");
    }
    assert!(position.is_finished(view));
    Ok(records)
}

/// Any bytes `Block::new` accepts must then be fully readable, and a view must
/// be panic free and terminate whether or not the bytes are valid.
fn assert_reads_are_safe(bytes: &[u8], probes: &[&[u8]]) {
    let mut scratch = ValueBuffer::default();
    if let Ok(block) = Block::new(bytes) {
        assert_eq!(collect(&block).len(), block.len());
        for probe in probes {
            let _ = block.get(probe, &mut scratch);
        }
    }
    if let Ok(view) = BlockView::open(bytes) {
        for probe in probes {
            let _ = view.get(probe, &mut scratch);
        }
        let _ = walk(view);
    }
}

#[test]
fn truncation_and_bit_flips_never_panic() {
    let records: Vec<Owned> = (0..40u32)
        .map(|i| {
            let value = (i % 3 != 0).then(|| vec![i as u8; (i % 5) as usize]);
            (
                format!("key{:03}", i / 2).into_bytes(),
                100 - u64::from(i),
                value,
            )
        })
        .collect();
    let bytes = build(&records);
    let probes: [&[u8]; 4] = [b"", b"key005", b"key005\0", b"zzz"];

    for end in 0..bytes.len() {
        assert_reads_are_safe(&bytes[..end], &probes);
    }
    for position in 0..bytes.len() {
        for mask in [0x01, 0x10, 0x80, 0xff] {
            let mut mutated = bytes.clone();
            mutated[position] ^= mask;
            assert_reads_are_safe(&mutated, &probes);
        }
    }
}

/// A reusable block buffer and traversal state can share one owner because
/// the position holds no borrow into its block.
struct RunIterator<'f> {
    frames: std::slice::Iter<'f, Vec<u8>>,
    scratch: Vec<u8>,
    position: BlockPosition,
}

impl RunIterator<'_> {
    fn next_record(&mut self) -> Result<Option<Record<'_>>, CorruptBlock> {
        while self.scratch.is_empty() || self.position.is_finished(BlockView::open(&self.scratch)?)
        {
            let Some(frame) = self.frames.next() else {
                return Ok(None);
            };
            self.scratch.clear();
            self.scratch.extend_from_slice(frame);
            self.position.reset();
        }
        self.position.next_record(BlockView::open(&self.scratch)?)
    }
}

#[test]
fn an_iterator_can_own_a_reused_buffer_and_position_across_blocks() {
    let groups: [Vec<Owned>; 3] = [
        (0..40u32)
            .map(|i| owned(format!("a{i:03}").as_bytes(), 9, Some(b"first")))
            .collect(),
        Vec::new(),
        (0..40u32)
            .map(|i| owned(format!("b{i:03}").as_bytes(), 1, None))
            .collect(),
    ];
    let frames: Vec<Vec<u8>> = groups.iter().map(|group| build(group)).collect();
    let largest = frames.iter().map(Vec::len).max().unwrap();

    let mut iterator = RunIterator {
        frames: frames.iter(),
        scratch: Vec::with_capacity(largest),
        position: BlockPosition::new(),
    };
    let buffer = iterator.scratch.as_ptr();

    let mut seen = Vec::new();
    while let Some(record) = iterator.next_record().unwrap() {
        seen.push(owned_record(record));
        assert!(seen.len() < RECORD_BOUND, "iterator did not terminate");
    }
    assert_eq!(seen, groups.concat());
    assert_eq!(iterator.scratch.as_ptr(), buffer, "buffer was reallocated");
}

/// Records for one block over edge keys, in internal order, in one of the
/// shapes that select the block's flags: every sequence 0 (one version per
/// key), every value one width (including byte-plane width and record-count
/// bounds), every key and shared prefix under 256 bytes, deletions mixed into
/// fixed-width values, or mixed widths. Chains may span several restart
/// intervals, and sequence numbers reach both ends of their range.
fn edge_block(rng: &mut Rng) -> Vec<Owned> {
    let max_len = [12, 96, 600, MAX_KEY_LEN][rng.below(4)];
    let count = match rng.below(5) {
        0 => 1 + rng.below(6),
        _ => 1 + rng.below(200),
    };
    let mut keys = crate::test_support::edge_keys(rng, count, max_len);
    if max_len == MAX_KEY_LEN {
        keys.push(vec![0xff; MAX_KEY_LEN]);
        keys.dedup();
    }
    let zero = rng.below(3) == 0;
    enum ValueShape {
        AllTombstones,
        Fixed(usize),
        FixedWithDeletion(usize),
        Mixed,
    }
    let shape = match rng.below(6) {
        0 => ValueShape::AllTombstones,
        1..=3 => ValueShape::Fixed(crate::test_support::edge_value_width(rng)),
        4 => ValueShape::FixedWithDeletion(2 + rng.below(63)),
        _ => ValueShape::Mixed,
    };
    let mut records = Vec::new();
    let mut ordinal = 0usize;
    for key in keys {
        let versions = match (zero, rng.below(16)) {
            (true, _) => 1,
            (_, 0) => RESTART_INTERVAL * 2 + rng.below(RESTART_INTERVAL * 2),
            (_, 1..5) => 2 + rng.below(3),
            _ => 1,
        };
        let mut seqs = std::collections::BTreeSet::new();
        while seqs.len() < versions {
            seqs.insert(match (zero, rng.below(6)) {
                (true, _) => 0,
                (_, 0) => [0, 1, 1 << 63, u64::MAX][rng.below(4)],
                _ => rng.next() >> rng.below(64),
            });
        }
        for seq in seqs.into_iter().rev() {
            let value = match shape {
                ValueShape::AllTombstones => None,
                ValueShape::Fixed(len) => Some(crate::test_support::edge_value(rng, ordinal, len)),
                ValueShape::FixedWithDeletion(len) => {
                    if rng.below(6) == 0 {
                        None
                    } else {
                        Some(crate::test_support::edge_value(rng, ordinal, len))
                    }
                }
                ValueShape::Mixed => match rng.below(8) {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => {
                        let len = 300 + rng.below(3000);
                        Some(crate::test_support::edge_value(rng, ordinal, len))
                    }
                    _ => {
                        let len = rng.below(70);
                        Some(crate::test_support::edge_value(rng, ordinal, len))
                    }
                },
            };
            ordinal += 1;
            records.push((key.clone(), seq, value));
        }
    }
    records
}

/// The flags the layout calls for: sequences only if one is not zero, a
/// common value tag if every record has one, one-byte key lengths if every
/// shared prefix and suffix is under 256 bytes, and byte planes when every
/// value shares a width in `2..=64` across at least 4 records.
fn expected_flags(records: &[Owned]) -> u8 {
    let tag = |value: &Option<Vec<u8>>| value.as_ref().map_or(0, |v| v.len() as u64 + 1);
    if records.is_empty() {
        return 0;
    }
    let zero = records.iter().all(|r| r.1 == 0);
    let first_tag = tag(&records[0].2);
    let fixed = records.iter().all(|r| tag(&r.2) == first_tag);
    let planes = super::plane_width(fixed.then_some(first_tag), records.len()).is_some();
    let mut small = true;
    for (at, record) in records.iter().enumerate() {
        let shared = match at % RESTART_INTERVAL {
            0 => 0,
            _ => super::common_prefix_len(&records[at - 1].0, &record.0),
        };
        small &= shared < 256 && record.0.len() - shared < 256;
    }
    (u8::from(zero) * super::ZERO_SEQ)
        | (u8::from(fixed) * super::FIXED_VALUE)
        | (u8::from(small) * super::U8_META)
        | (u8::from(planes) * super::BYTE_PLANES)
}

/// A validated block and an unchecked view of `bytes` both iterate exactly
/// `records` and find the newest version of every key and nothing near
/// them; one position, reused in any direction, seeks to the first record
/// at or above every key and probe.
fn assert_reads_like(bytes: &[u8], records: &[Owned], position: &mut BlockPosition, rng: &mut Rng) {
    let block = Block::new(bytes).unwrap();
    assert_eq!(block.len(), records.len());
    assert_eq!(collect(&block), records);
    let view = BlockView::open(bytes).unwrap();
    assert_eq!(walk(view).as_deref(), Ok(records));

    let mut newest = BTreeMap::new();
    for (key, seq, value) in records.iter().rev() {
        newest.insert(key.clone(), (*seq, value_of(value)));
    }
    let mut probes: Vec<Vec<u8>> = newest.keys().cloned().collect();
    let keys = probes.clone();
    probes.extend((0..100).map(|_| crate::test_support::near(rng, &keys)));
    let mut scratch = ValueBuffer::default();
    for probe in &probes {
        let expected = newest
            .get(probe)
            .map(|&(seq, value)| Version { seq, value });
        assert_eq!(block.get(probe, &mut scratch), expected, "{probe:02x?}");
        assert_eq!(view.get(probe, &mut scratch), Ok(expected), "{probe:02x?}");

        position.seek(view, probe).unwrap();
        let at = records.partition_point(|r| r.0 < *probe);
        for want in records[at..].iter().take(1 + rng.below(3)) {
            let found = position.next_record(view).unwrap().map(owned_record);
            assert_eq!(found.as_ref(), Some(want), "seek {probe:02x?}");
        }
        if at == records.len() {
            assert!(position.is_finished(view));
            assert_eq!(position.next_record(view), Ok(None));
        }
    }
}

/// Builds blocks over edge keys in every flag shape, with chains across
/// restart intervals, tombstones, empty and large values and extreme
/// sequence numbers. Each block takes the flags its records call for, is
/// the same bytes when built again, and its length is announced before it
/// is finished, and it reads like its records; one position serves every
/// block.
fn blocks(seed: u64, cases: usize) {
    let mut rng = Rng(seed);
    let mut seen = [false; 16];
    let mut position = BlockPosition::new();
    for case in 0..cases {
        let mut records = edge_block(&mut rng);
        if case % 32 == 31 {
            records.clear();
        }
        let bytes = build(&records);
        assert_eq!(build(&records), bytes, "case {case}");
        assert_eq!(bytes[0], expected_flags(&records), "case {case}");
        seen[usize::from(bytes[0])] = true;
        assert_reads_like(&bytes, &records, &mut position, &mut rng);
    }
    for (flags, &was_seen) in seen.iter().enumerate() {
        let valid =
            (flags as u8) & super::BYTE_PLANES == 0 || (flags as u8) & super::FIXED_VALUE != 0;
        assert_eq!(was_seen, valid, "flags {flags:#x} in {seen:?}");
    }
}

#[test]
fn blocks_read_like_their_records_in_every_flag_shape() {
    blocks(0x626c_6f63, 160);
}

#[test]
#[ignore = "long block model campaign"]
fn long_blocks_read_like_their_records_in_every_flag_shape() {
    blocks(crate::test_support::campaign_seed(0x626c_6f63), 4_000);
}

#[test]
fn consecutive_ranges_seek_across_gaps_and_carries() {
    let mut builder = BlockBuilder::new();
    let mut pos = BlockPosition::new();
    let mut rng = Rng(0x72616e6765);
    for (width, rising, change_prefix) in [
        (4, true, false),
        (8, false, false),
        (64, true, false),
        (8, false, true),
    ] {
        let mut records = Vec::new();
        for key in (240..272u32)
            .chain(600..670)
            .chain(u32::MAX - 18..=u32::MAX)
        {
            let mut value = vec![0; width];
            value[width - 4..]
                .copy_from_slice(&key.wrapping_mul(if rising { 1 } else { 3 }).to_be_bytes());
            let prefix = if change_prefix && key >= 600 {
                b"second"
            } else {
                b"prefix"
            };
            let key = [prefix.as_slice(), &key.to_be_bytes()].concat();
            builder.add(&key, 0, Value::Bytes(&value)).unwrap();
            records.push((key, 0, Some(value)));
        }
        builder.seal_packed(false);
        let bytes = builder.sealed();
        assert_ne!(bytes[0] & super::SERIES, 0);
        assert_eq!(bytes[0] & super::SERIES_VALUES != 0, rising);
        assert_reads_like(bytes, &records, &mut pos, &mut rng);
        // Move off a partially consumed range, then across a prefix change.
        let view = BlockView::open(bytes).unwrap();
        for start in [44, 12, 31, 0] {
            pos.seek(view, &records[start].0).unwrap();
            for (key, _, _) in records.iter().skip(start).take(22) {
                assert_eq!(pos.next_record(view).unwrap().unwrap().key, key);
            }
        }
        let probes = [records[0].0.as_slice(), b"prefix", &records[41].0];
        // Neither a rising value nor a key may wrap inside its range.
        if rising {
            let mut overflow = bytes.to_vec();
            let last = overflow.last_chunk_mut::<4>().unwrap();
            *last = (u32::MAX - 17).to_be_bytes();
            assert!(Block::new(&overflow).is_err());
            assert_reads_are_safe(&overflow, &probes);
        }
        let mut overflow = bytes.to_vec();
        let end = super::HEADER_LEN + 1 + 2 + records[0].0.len();
        overflow[end - 4..end].copy_from_slice(&u32::MAX.to_be_bytes());
        let view = BlockView::open(&overflow).unwrap();
        pos.reset();
        assert!(pos.next_record(view).unwrap().is_some());
        assert!(pos.next_record(view).is_err());
        assert!(Block::new(&overflow).is_err());
        assert_reads_are_safe(&overflow, &probes);
        for (at, byte) in [
            (1, 0),
            (5, 3),
            (9, 255),
            (13, 0),
            (14, 1),
            (26, 0),
            (38, 255),
        ] {
            let mut changed = bytes.to_vec();
            changed[at] = byte;
            assert!(Block::new(&changed).is_err(), "byte {at}");
            assert_reads_are_safe(&changed, &probes);
        }
        builder.clear_sealed();
    }
}

#[test]
fn shared_value_suffixes_reconstruct_only_the_requested_rows() {
    let mut builder = BlockBuilder::new();
    let mut pos = BlockPosition::new();
    let mut rng = Rng(0x7461696c);
    for (width, front) in [(65, 1), (512, 256), (4096, 1024), (512, 257), (4097, 100)] {
        let mut records = Vec::new();
        for i in 0..48u32 {
            let mut value = vec![9u8; width];
            value[0] = i as u8;
            if width == 512 {
                value[511] = 42;
            }
            if i == 47 {
                value[front - 1] = 11;
            }
            let mut key = vec![1; if width == 512 { 1024 } else { 4 }];
            key.extend_from_slice(&i.to_be_bytes());
            builder
                .add(&key, u64::from(i), Value::Bytes(&value))
                .unwrap();
            records.push((key, u64::from(i), Some(value)));
        }
        let original = builder.encoded_len();
        builder.seal_packed(width == 512);
        let bytes = builder.sealed();
        let shared = front <= width / 2 && width <= super::MAX_SHARED_WIDTH;
        assert_eq!(bytes[0] & super::SHARED_SUFFIX != 0, shared);
        if shared {
            assert_eq!(original - bytes.len(), 47 * (width - front));
            let mut walk = super::RecordWalk::default();
            walk.validate_block(bytes).unwrap();
            assert_eq!(walk.payload_bytes, 48 * (records[0].0.len() + width));
            assert!(Block::new(&bytes[..bytes.len() - 1]).is_err());
            let mut damaged = bytes.to_vec();
            damaged[0] |= super::BYTE_PLANES;
            assert!(Block::new(&damaged).is_err());
        }
        assert_reads_like(bytes, &records, &mut pos, &mut rng);
        builder.clear_sealed();
    }
}

// Seeking within one block.

// A hand encoder for general metadata, independent of builder flag selection.
fn general(
    metadata: &[u8],
    suffixes: &[u8],
    values: &[u8],
    count: u32,
    directory: &[[u32; 3]],
) -> Vec<u8> {
    let mut b = vec![0];
    for n in [count, metadata.len() as u32, suffixes.len() as u32] {
        b.extend_from_slice(&n.to_le_bytes());
    }
    for entry in directory {
        for n in entry {
            b.extend_from_slice(&n.to_le_bytes());
        }
    }
    b.extend_from_slice(metadata);
    b.extend_from_slice(suffixes);
    b.extend_from_slice(values);
    b
}
#[test]
fn encoding_matches_the_documented_layout() {
    let bytes = build(&[
        owned(b"apple", 9, Some(b"red")),
        owned(b"apple", 7, None),
        owned(b"apricot", 3, Some(b"")),
    ]);
    let mut expected = vec![super::U8_META];
    for n in [3u32, 12, 10, 0, 0, 0] {
        expected.extend_from_slice(&n.to_le_bytes());
    }
    expected.extend_from_slice(&[0, 5, 4, 9, 5, 0, 0, 7, 2, 5, 1, 3]);
    expected.extend_from_slice(b"applericotred");
    assert_eq!(bytes, expected);
}
#[test]
fn general_metadata_accepts_nonmaximal_prefixes() {
    let bytes = general(&[0, 3, 2, 9, 1, 2, 1, 7], b"abcbd", b"v", 2, &[[0, 0, 0]]);
    let records = [owned(b"abc", 9, Some(b"v")), owned(b"abd", 7, Some(b""))];
    assert_reads_like(&bytes, &records, &mut BlockPosition::new(), &mut Rng(4));
}
#[test]
fn malformed_regions_metadata_and_restarts_are_rejected() {
    for n in 0..super::HEADER_LEN {
        assert_eq!(corruption(&vec![0; n]), Corruption::Truncated);
    }
    let cases = [
        (
            general(&[1, 1, 1, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
        (
            general(&[0, 1, 1, 5, 2, 0, 1, 1], b"a", b"", 2, &[[0, 0, 0]]),
            Corruption::InvalidPrefix,
        ),
        (
            general(&[0, 1, 1, 5, 0, 1, 1, 1], b"ba", b"", 2, &[[0, 0, 0]]),
            Corruption::OutOfOrder,
        ),
        (
            general(&[0, 1, 1, 5, 1, 0, 1, 5], b"a", b"", 2, &[[0, 0, 0]]),
            Corruption::DuplicateKey,
        ),
        (
            general(&[0, 1, 1, 5, 1, 0, 1, 6], b"a", b"", 2, &[[0, 0, 0]]),
            Corruption::OutOfOrder,
        ),
        (
            general(&[0x80, 0, 1, 1, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::InvalidVarint,
        ),
        (
            general(&[0, 9, 1, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::Truncated,
        ),
        (
            general(&[0, 1, 9, 1], b"a", b"v", 1, &[[0, 0, 0]]),
            Corruption::Truncated,
        ),
        (
            general(&[0, 1, 1, 1], b"a", b"", 1, &[[1, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
        (
            general(&[0, 1, 1, 1], b"a", b"extra", 1, &[[0, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
    ];
    for (bytes, kind) in cases {
        assert_eq!(corruption(&bytes), kind);
        assert_reads_are_safe(&bytes, &[b"a", b"zzz"]);
    }
    let records: Vec<_> = (0..33u32)
        .map(|i| owned(&i.to_be_bytes(), 0, Some(b"x")))
        .collect();
    let mut bytes = build(&records);
    bytes[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(Block::new(&bytes).is_err());
    assert_reads_are_safe(&bytes, &[b"", b"zzz"]);
}
#[test]
fn arbitrary_headers_and_regions_never_panic() {
    let mut rng = Rng(99);
    for _ in 0..4000 {
        let metadata: Vec<_> = (0..rng.below(120)).map(|_| rng.next() as u8).collect();
        let count = rng.below(40) as u32;
        let dir: Vec<_> = (0..(count as usize).div_ceil(RESTART_INTERVAL))
            .map(|i| {
                if i == 0 {
                    [0, 0, 0]
                } else {
                    [
                        rng.below(120) as u32,
                        rng.below(120) as u32,
                        rng.below(120) as u32,
                    ]
                }
            })
            .collect();
        let bytes = general(&metadata, &metadata, &metadata, count, &dir);
        assert_reads_are_safe(&bytes, &[b"", b"abc", b"zzz"]);
    }
}

#[test]
fn record_errors_use_physical_metadata_offsets() {
    let bytes = general(&[0, 1, 1, 5, 0, 1, 1, 1], b"ba", b"", 2, &[[0, 0, 0]]);
    let error = Block::new(&bytes).unwrap_err();
    assert_eq!(error.kind, Corruption::OutOfOrder);
    assert_eq!(error.offset, 13 + 12 + 4);
    let bytes = general(&[0, 1, 1, 5, 2, 0, 1, 1], b"a", b"", 2, &[[0, 0, 0]]);
    let mut position = BlockPosition::new();
    let view = BlockView::open(&bytes).unwrap();
    position.next_record(view).unwrap().unwrap();
    let error = position.next_record(view).unwrap_err();
    assert_eq!(error.kind, Corruption::InvalidPrefix);
    assert_eq!(error.offset, 13 + 12 + 4);
}

fn fixed_records(count: usize, width: usize, seq: u64) -> Vec<Owned> {
    let mut rng = Rng(0x706c_616e ^ ((count as u64) << 16) ^ width as u64);
    (0..count)
        .map(|i| {
            let key = format!("k{i:04}").into_bytes();
            let val = crate::test_support::edge_value(&mut rng, i, width);
            (key, seq, Some(val))
        })
        .collect()
}

#[test]
fn byte_planes_apply_at_width_and_record_count_bounds() {
    let mut position = BlockPosition::new();
    let mut rng = Rng(0x51a0);

    for width in [
        0,
        1,
        super::MIN_PLANE_WIDTH,
        8,
        super::MAX_PLANE_WIDTH,
        super::MAX_PLANE_WIDTH + 1,
    ] {
        for count in [
            1,
            super::MIN_PLANE_RECORDS - 1,
            super::MIN_PLANE_RECORDS,
            17,
            33,
        ] {
            let records = fixed_records(count, width, 0);
            let bytes = build(&records);
            let expect_planes = count >= super::MIN_PLANE_RECORDS
                && (super::MIN_PLANE_WIDTH..=super::MAX_PLANE_WIDTH).contains(&width);
            assert_eq!(
                bytes[0] & super::BYTE_PLANES != 0,
                expect_planes,
                "width={width} count={count}"
            );
            assert_eq!(bytes[0], expected_flags(&records));
            if expect_planes {
                let values_start = bytes.len() - count * width;
                let stored = &bytes[values_start..];
                for plane in 0..width {
                    for (idx, (_, _, val)) in records.iter().enumerate() {
                        assert_eq!(
                            stored[plane * count + idx],
                            val.as_ref().unwrap()[plane],
                            "width={width} count={count} plane={plane} idx={idx}"
                        );
                    }
                }
            }
            assert_reads_like(&bytes, &records, &mut position, &mut rng);
        }
    }
}

#[test]
fn byte_planes_do_not_apply_with_deletions_or_mixed_widths() {
    let mut position = BlockPosition::new();
    let mut rng = Rng(0x51a1);

    let base = fixed_records(8, 8, 5);
    let base_bytes = build(&base);
    assert_ne!(base_bytes[0] & super::BYTE_PLANES, 0);

    // One deletion mixed into fixed-width values clears FIXED_VALUE and BYTE_PLANES.
    for drop_at in [0, 4, 7] {
        let mut with_del = base.clone();
        with_del[drop_at].2 = None;
        let bytes = build(&with_del);
        assert_eq!(bytes[0] & (super::FIXED_VALUE | super::BYTE_PLANES), 0);
        assert_reads_like(&bytes, &with_del, &mut position, &mut rng);
    }

    // All tombstones set FIXED_VALUE (common tag 0) but never BYTE_PLANES.
    let all_del: Vec<Owned> = (0..8)
        .map(|i| owned(format!("d{i:03}").as_bytes(), 1, None))
        .collect();
    let del_bytes = build(&all_del);
    assert_ne!(del_bytes[0] & super::FIXED_VALUE, 0);
    assert_eq!(del_bytes[0] & super::BYTE_PLANES, 0);
    assert_reads_like(&del_bytes, &all_del, &mut position, &mut rng);

    // One value of a different width clears FIXED_VALUE and BYTE_PLANES.
    for alt_width in [0, 7, 9, 64] {
        let mut mixed = base.clone();
        mixed[3].2 = Some(vec![0xab; alt_width]);
        let bytes = build(&mixed);
        assert_eq!(bytes[0] & (super::FIXED_VALUE | super::BYTE_PLANES), 0);
        assert_reads_like(&bytes, &mixed, &mut position, &mut rng);
    }
}

#[test]
fn damaged_byte_planes_are_rejected() {
    let records = fixed_records(6, 8, 0);
    let valid = build(&records);
    assert_ne!(valid[0] & super::BYTE_PLANES, 0);
    assert_eq!(collect(&Block::new(&valid).unwrap()), records);

    // BYTE_PLANES without FIXED_VALUE.
    let mut no_fixed = valid.clone();
    no_fixed[0] &= !super::FIXED_VALUE;
    assert_eq!(corruption(&no_fixed), Corruption::InvalidRestarts);
    assert_reads_are_safe(&no_fixed, &[b"k0000", b"k0005"]);

    // Wrong common_tag (at byte 13, 1-byte varint for tags < 128):
    // tombstone (0), width 0 (1), width 1 (2), width 65 (66).
    for bad_tag in [0u8, 1, 2, (super::MAX_PLANE_WIDTH + 2) as u8] {
        let mut bad = valid.clone();
        bad[13] = bad_tag;
        assert_eq!(
            corruption(&bad),
            Corruption::InvalidRestarts,
            "bad_tag={bad_tag}"
        );
        assert_reads_are_safe(&bad, &[b"k0000", b"k0005"]);
    }

    // Wrong width inside 2..=64: raised width leaves planes truncated; lowered width leaves trailing bytes.
    let mut wider = valid.clone();
    wider[13] = 12 + 1;
    assert_eq!(corruption(&wider), Corruption::Truncated);
    assert_reads_are_safe(&wider, &[b"k0000", b"k0005"]);

    let mut narrower = valid.clone();
    narrower[13] = 4 + 1;
    assert_eq!(corruption(&narrower), Corruption::InvalidRestarts);
    assert_reads_are_safe(&narrower, &[b"k0000", b"k0005"]);

    // Truncated plane (1 byte short and 1 full plane short).
    for cut in [1, 6] {
        let truncated = &valid[..valid.len() - cut];
        assert_eq!(corruption(truncated), Corruption::Truncated);
        assert_reads_are_safe(truncated, &[b"k0000", b"k0005"]);
    }

    // Extra trailing byte after planes.
    let mut extra = valid.clone();
    extra.push(0);
    assert_eq!(corruption(&extra), Corruption::InvalidRestarts);
    assert_reads_are_safe(&extra, &[b"k0000", b"k0005"]);

    // BYTE_PLANES set on fewer than MIN_PLANE_RECORDS records.
    let mut too_few = build(&fixed_records(super::MIN_PLANE_RECORDS - 1, 8, 0));
    assert_eq!(too_few[0] & super::BYTE_PLANES, 0);
    too_few[0] |= super::BYTE_PLANES;
    assert_eq!(corruption(&too_few), Corruption::InvalidRestarts);
    assert_reads_are_safe(&too_few, &[b"k0000", b"k0002"]);
}

#[test]
fn byte_plane_truncation_and_bit_flips_never_panic() {
    let records = fixed_records(24, 8, 0);
    let bytes = build(&records);
    assert_ne!(bytes[0] & super::BYTE_PLANES, 0);
    let probes: [&[u8]; 4] = [b"", b"k0000", b"k0012", b"zzz"];

    for end in 0..bytes.len() {
        assert_reads_are_safe(&bytes[..end], &probes);
    }
    for position in 0..bytes.len() {
        for mask in [0x01, 0x10, 0x80, 0xff] {
            let mut mutated = bytes.clone();
            mutated[position] ^= mask;
            assert_reads_are_safe(&mutated, &probes);
        }
    }
}

#[test]
fn reused_block_builder_handles_in_place_headroom_and_fallbacks() {
    type Row = (Vec<u8>, u64, Option<Vec<u8>>);
    let mut builder = BlockBuilder::new();
    let cases: Vec<Vec<Row>> = vec![
        // In-place headroom path with large values.
        (0..12u32)
            .map(|i| (format!("k{i:04}").into_bytes(), 0, Some(vec![i as u8; 256])))
            .collect(),
        // Tombstone-only block (no value bytes).
        (0..8u32)
            .map(|i| (format!("t{i:04}").into_bytes(), 1, None))
            .collect(),
        // Fallback when keys/metadata exceed the 2048-byte headroom.
        (0..8u32)
            .map(|i| {
                let mut k = vec![b'a' + (i as u8); 400];
                k[0] = b'a' + (i as u8);
                (k, 0, Some(vec![i as u8; 128]))
            })
            .collect(),
        // Byte-plane fallback after in-place sealing.
        (0..8u32)
            .map(|i| (format!("p{i:04}").into_bytes(), 0, Some(vec![i as u8; 16])))
            .collect(),
        // Back to in-place after trim_empty.
        (0..6u32)
            .map(|i| (format!("z{i:04}").into_bytes(), 0, Some(vec![i as u8; 300])))
            .collect(),
    ];
    for (idx, rows) in cases.iter().enumerate() {
        for (k, seq, v) in rows {
            let val = v.as_deref().map_or(Value::Tombstone, Value::Bytes);
            builder.add(k, *seq, val).unwrap();
        }
        builder.seal();
        let view = BlockView::open(builder.sealed()).unwrap();
        let mut cursor = BlockPosition::new();
        for (k, seq, v) in rows {
            let rec = cursor.next_record(view).unwrap().unwrap();
            assert_eq!(rec.key, k.as_slice());
            assert_eq!(rec.seq, *seq);
            assert_eq!(
                rec.value,
                v.as_deref().map_or(Value::Tombstone, Value::Bytes)
            );
        }
        assert!(cursor.next_record(view).unwrap().is_none());
        builder.clear_sealed();
        if idx == 3 {
            builder.trim_empty(64);
        }
    }
}

#[test]
fn a_point_probe_rejects_a_prefix_longer_than_the_previous_key() {
    let bytes = general(&[0, 1, 1, 5, 2, 0, 1, 1], b"a", b"", 2, &[[0, 0, 0]]);
    let view = BlockView::open(&bytes).unwrap();
    let mut pos = BlockPosition::new();
    let expected = pos.seek(view, b"b").unwrap_err();
    assert_eq!(expected.kind, Corruption::InvalidPrefix);
    assert_eq!(view.locate(b"b").unwrap_err(), expected);
}
