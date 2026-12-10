//! Executable specification of the block format and its API.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::block::{
    Block, BlockBuilder, BlockPosition, BlockView, BuildError, CorruptBlock, Corruption,
    MAX_KEY_LEN, MAX_VALUE_LEN, RESTART_INTERVAL, Record, Value, Version,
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
fn output_is_deterministic() {
    let records: Vec<Owned> = (0..100u32)
        .map(|i| owned(format!("key{i:04}").as_bytes(), 1, Some(b"v")))
        .collect();
    assert_eq!(build(&records), build(&records));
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
    assert_eq!(block.get(b""), None);
    assert_eq!(block.get(b"anything"), None);
    assert_eq!(block.cursor().next_record(), None);
}

#[test]
fn builder_rejects_out_of_order_records_and_stays_usable() {
    let mut builder = BlockBuilder::new();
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
fn lookup_returns_the_newest_version_and_cursor_returns_all() {
    let records = [
        owned(b"k", 30, None),
        owned(b"k", 20, Some(b"old")),
        owned(b"k", 10, Some(b"older")),
    ];
    let block = Block::new(build(&records)).unwrap();
    assert_eq!(
        block.get(b"k"),
        Some(Version {
            seq: 30,
            value: Value::Tombstone
        })
    );
    assert_eq!(collect(&block), records);
}

#[test]
fn newest_version_is_found_when_versions_span_restart_intervals() {
    // "b" begins near the end of the first interval and covers several
    // restarts, so later restart keys equal the target.
    let mut records = vec![owned(b"a", 1, Some(b"before"))];
    let versions = RESTART_INTERVAL as u64 * 3;
    records.extend((0..versions).map(|i| owned(b"b", 1000 - i, Some(&i.to_le_bytes()))));
    records.push(owned(b"c", 1, Some(b"after")));

    let block = Block::new(build(&records)).unwrap();
    let newest = block.get(b"b").unwrap();
    assert_eq!(newest.seq, 1000);
    assert_eq!(newest.value, Value::Bytes(&0u64.to_le_bytes()));
    assert_eq!(block.len(), records.len());
    assert_eq!(collect(&block), records);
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
fn tombstones_are_distinct_from_empty_values() {
    let records = [owned(b"deleted", 2, None), owned(b"empty", 1, Some(b""))];
    let block = Block::new(build(&records)).unwrap();
    assert_eq!(block.get(b"deleted").unwrap().value, Value::Tombstone);
    assert_eq!(block.get(b"empty").unwrap().value, Value::Bytes(b""));
    assert_eq!(collect(&block), records);
}

#[test]
fn binary_keys_order_bytewise_and_include_the_empty_key() {
    let records = [
        owned(b"", 2, Some(b"empty-new")),
        owned(b"", 1, Some(b"empty-old")),
        owned(b"\x00", 1, Some(b"nul")),
        owned(b"\x00\x00", 1, Some(b"nul2")),
        owned(b"\x7f\xff", 1, Some(b"mid")),
        owned(b"\xff", 1, Some(b"high")),
        owned(b"\xff\xff", 1, None),
    ];
    let block = Block::new(build(&records)).unwrap();
    assert_eq!(collect(&block), records);
    assert_eq!(block.get(b"").unwrap().seq, 2);
    assert_eq!(block.get(b"\xff\xff").unwrap().value, Value::Tombstone);
    assert_eq!(block.get(b"\x00\x01"), None);
}

#[test]
fn lookup_misses_at_every_relative_position() {
    let records: Vec<Owned> = (0..50u32)
        .map(|i| owned(format!("key{:04}", i * 2).as_bytes(), 1, Some(b"v")))
        .collect();
    let block = Block::new(build(&records)).unwrap();

    for absent in [
        &b""[..],     // before everything
        b"a",         // before the first key
        b"key",       // proper prefix of every key
        b"key0000\0", // extension of the first key
        b"key0001",   // between keys in one interval
        b"key0033",   // between intervals
        b"key0098\0", // extension of the last key
        b"z",         // after everything
    ] {
        assert_eq!(block.get(absent), None, "{absent:?}");
    }
}

#[test]
fn extreme_sequence_numbers_round_trip() {
    let records = [
        owned(b"k", u64::MAX, Some(b"max")),
        owned(b"k", 1 << 63, Some(b"top-bit")),
        owned(b"k", 0, Some(b"zero")),
    ];
    let bytes = build(&records);
    let block = Block::new(bytes).unwrap();
    assert_eq!(block.get(b"k").unwrap().seq, u64::MAX);
    assert_eq!(collect(&block), records);
}

#[test]
fn block_works_over_any_byte_storage() {
    let bytes = build(&[owned(b"k", 1, Some(b"v"))]);
    let expected = Some(Version {
        seq: 1,
        value: Value::Bytes(b"v"),
    });

    assert_eq!(Block::new(&bytes[..]).unwrap().get(b"k"), expected);
    let shared: Arc<[u8]> = Arc::from(bytes.as_slice());
    assert_eq!(Block::new(shared).unwrap().get(b"k"), expected);
    assert_eq!(Block::new(bytes).unwrap().get(b"k"), expected);
}

#[test]
fn builder_enforces_key_and_value_limits() {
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
    if let Ok(block) = Block::new(bytes) {
        assert_eq!(collect(&block).len(), block.len());
        for probe in probes {
            let _ = block.get(probe);
        }
    }
    if let Ok(view) = BlockView::open(bytes) {
        for probe in probes {
            let _ = view.get(probe);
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

#[test]
fn a_validated_block_and_its_view_agree() {
    let records = [owned(b"a", 2, Some(b"v")), owned(b"a", 1, None)];
    let bytes = build(&records);
    let block = Block::new(&bytes[..]).unwrap();
    assert_eq!(walk(block.view()), Ok(records.to_vec()));
    assert_eq!(block.view().get(b"a"), Ok(block.get(b"a")));
}

fn assert_matches_model(bytes: &[u8], records: &[Owned], rng: &mut Rng) {
    let block = Block::new(bytes).unwrap();
    assert_eq!(block.len(), records.len());
    assert_eq!(collect(&block), records);
    let view = BlockView::open(bytes).unwrap();
    assert_eq!(walk(view).as_deref(), Ok(records));

    let mut newest = BTreeMap::new();
    for (key, seq, value) in records.iter().rev() {
        newest.insert(key.as_slice(), (*seq, value_of(value)));
    }
    for (key, (seq, value)) in &newest {
        let expected = Some(Version {
            seq: *seq,
            value: *value,
        });
        assert_eq!(block.get(key), expected);
        assert_eq!(view.get(key), Ok(expected));
    }
    for _ in 0..200 {
        let probe: Vec<u8> = (0..rng.below(8))
            .map(|_| [0x00, 0x01, b'a', b'b', 0xff][rng.below(5)])
            .collect();
        let expected = newest
            .get(probe.as_slice())
            .map(|&(seq, value)| Version { seq, value });
        assert_eq!(block.get(&probe), expected, "probe {probe:02x?}");
        assert_eq!(view.get(&probe), Ok(expected), "view probe {probe:02x?}");
    }
}

/// Records for one block over edge keys, in internal order, in one of the
/// shapes that select the block's flags: every sequence 0 (one version per
/// key), every value one width, every key and shared prefix under 256
/// bytes, or none of these. Chains may span several restart intervals, and
/// sequence numbers reach both ends of their range.
fn edge_block(rng: &mut Rng) -> Vec<Owned> {
    let max_len = [12, 96, 600, MAX_KEY_LEN][rng.below(4)];
    let count = 1 + rng.below(200);
    let mut keys = crate::test_support::edge_keys(rng, count, max_len);
    if max_len == MAX_KEY_LEN {
        keys.push(vec![0xff; MAX_KEY_LEN]);
        keys.dedup();
    }
    let zero = rng.below(4) == 0;
    let width = match rng.below(4) {
        0 => Some(None),
        1 => Some(Some([rng.below(70), 127, 128, 4095, 16_384][rng.below(5)])),
        _ => None,
    };
    let mut records = Vec::new();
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
            let value = match width {
                Some(width) => width.map(|len| vec![seq as u8; len]),
                None => match rng.below(8) {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => Some(vec![seq as u8; 300 + rng.below(3000)]),
                    _ => Some(vec![seq as u8; rng.below(12)]),
                },
            };
            records.push((key.clone(), seq, value));
        }
    }
    records
}

/// The flags the layout calls for: sequences only if one is not zero, a
/// common value tag if every record has one, and one-byte key lengths if
/// every shared prefix and suffix is under 256 bytes.
fn expected_flags(records: &[Owned]) -> u8 {
    let tag = |value: &Option<Vec<u8>>| value.as_ref().map_or(0, |v| v.len() + 1);
    let zero = records.iter().all(|r| r.1 == 0);
    let fixed = records.iter().all(|r| tag(&r.2) == tag(&records[0].2));
    let mut small = true;
    for (at, record) in records.iter().enumerate() {
        let shared = match at % RESTART_INTERVAL {
            0 => 0,
            _ => super::common_prefix_len(&records[at - 1].0, &record.0),
        };
        small &= shared < 256 && record.0.len() - shared < 256;
    }
    if records.is_empty() {
        return 0;
    }
    (u8::from(zero) * super::ZERO_SEQ)
        | (u8::from(fixed) * super::FIXED_VALUE)
        | (u8::from(small) * super::U8_META)
}

/// A probe near `keys`: a key, the empty key, a run of `0xff`, or a key cut
/// short, extended by a zero byte or with its last byte raised.
fn near(rng: &mut Rng, records: &[Owned]) -> Vec<u8> {
    let Some(record) = records.get(rng.below(records.len().max(1))) else {
        return Vec::new();
    };
    let mut key = record.0.clone();
    match rng.below(7) {
        0 => key.clear(),
        1 => key = vec![0xff; 1 + rng.below(4)],
        2 => key.truncate(rng.below(key.len() + 1)),
        3 => key.push(0),
        4 => match key.last_mut() {
            Some(last) if *last < 0xff => *last += 1,
            _ => key.push(1),
        },
        _ => {}
    }
    key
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
    probes.extend((0..100).map(|_| near(rng, records)));
    for probe in &probes {
        let expected = newest
            .get(probe)
            .map(|&(seq, value)| Version { seq, value });
        assert_eq!(block.get(probe), expected, "{probe:02x?}");
        assert_eq!(view.get(probe), Ok(expected), "{probe:02x?}");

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
    let mut seen = [false; 8];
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
    assert!(seen.iter().all(|&seen| seen), "flag combinations {seen:?}");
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

// Seeking within one block.

fn from_seek(view: BlockView<'_>, target: &[u8]) -> Result<Vec<Owned>, CorruptBlock> {
    let mut position = BlockPosition::new();
    position.seek(view, target)?;
    let mut records = Vec::new();
    while let Some(record) = position.next_record(view)? {
        records.push(owned_record(record));
        assert!(records.len() < RECORD_BOUND, "seek did not terminate");
    }
    Ok(records)
}

fn expected_from(records: &[Owned], target: &[u8]) -> Vec<Owned> {
    records
        .iter()
        .filter(|(key, ..)| key.as_slice() >= target)
        .cloned()
        .collect()
}

#[test]
fn seek_stops_at_the_first_record_at_or_above_every_target() {
    // Several restart intervals, with keys that share long prefixes.
    let records: Vec<Owned> = (0..RESTART_INTERVAL * 5)
        .flat_map(|i| {
            let key = format!("key:{i:05}").into_bytes();
            [owned(&key, 2, Some(b"new")), owned(&key, 1, None)]
        })
        .collect();
    let bytes = build(&records);
    let view = BlockView::open(&bytes).unwrap();

    let mut targets: Vec<Vec<u8>> = vec![Vec::new(), b"a".to_vec(), b"z".to_vec()];
    for (key, ..) in &records {
        targets.push(key.clone());
        // A gap directly after this key and a shorter key directly before it.
        targets.push([key.as_slice(), &[0]].concat());
        targets.push(key[..key.len() - 1].to_vec());
    }
    for target in &targets {
        assert_eq!(
            from_seek(view, target).as_ref(),
            Ok(&expected_from(&records, target)),
            "target {target:02x?}"
        );
    }
}

#[test]
fn seek_finds_the_newest_version_of_a_chain_spanning_restarts() {
    let mut records = vec![owned(b"a", 1, Some(b"before"))];
    let chain = (RESTART_INTERVAL * 3 + 5) as u64;
    records.extend((1..=chain).rev().map(|seq| owned(b"m", seq, Some(b"v"))));
    records.push(owned(b"z", 1, Some(b"after")));
    let bytes = build(&records);
    let view = BlockView::open(&bytes).unwrap();

    let found = from_seek(view, b"m").unwrap();
    assert_eq!(found.first().map(|(_, seq, _)| *seq), Some(chain));
    assert_eq!(found, expected_from(&records, b"m"));
}

#[test]
fn seek_on_an_empty_block_and_past_the_end_yields_nothing() {
    let empty = build(&[]);
    let view = BlockView::open(&empty).unwrap();
    assert_eq!(from_seek(view, b"anything"), Ok(Vec::new()));

    let bytes = build(&[owned(b"a", 1, None)]);
    let view = BlockView::open(&bytes).unwrap();
    let mut position = BlockPosition::new();
    position.seek(view, b"b").unwrap();
    assert!(position.is_finished(view));
    assert_eq!(position.next_record(view), Ok(None));

    // A position that has walked elsewhere finds an empty block empty too.
    let view = BlockView::open(&empty).unwrap();
    position.seek(view, b"a").unwrap();
    assert_eq!(position.next_record(view), Ok(None));
}

#[test]
fn seek_repositions_in_any_direction_and_reuses_the_position() {
    let records: Vec<Owned> = (0..50)
        .map(|i| owned(format!("{i:03}").as_bytes(), 1, Some(b"v")))
        .collect();
    let bytes = build(&records);
    let view = BlockView::open(&bytes).unwrap();
    let mut position = BlockPosition::new();
    for target in [&b"030"[..], b"040", b"010", b"010", b"", b"049"] {
        position.seek(view, target).unwrap();
        let record = position.next_record(view).unwrap().map(owned_record);
        assert_eq!(record.as_ref(), expected_from(&records, target).first());
    }
}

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
fn flags_follow_every_metadata_transition() {
    for width in [0, 1, 2, 8, 64, 65, 256, 4096] {
        let records: Vec<_> = (0..40u32)
            .map(|i| owned(&i.to_be_bytes(), 0, Some(&vec![i as u8; width])))
            .collect();
        let bytes = build(&records);
        assert_eq!(
            bytes[0],
            super::ZERO_SEQ | super::FIXED_VALUE | super::U8_META
        );
        assert_matches_model(&bytes, &records, &mut Rng(0));
        let mut mixed = records.clone();
        mixed.push(owned(b"zz", u64::MAX, None));
        let bytes = build(&mixed);
        assert_eq!(bytes[0], super::U8_META);
        assert_matches_model(&bytes, &mixed, &mut Rng(1));
    }
    for value in [None, Some(&b""[..])] {
        let records: Vec<_> = (0..40u32)
            .map(|i| owned(&i.to_be_bytes(), 0, value))
            .collect();
        assert_matches_model(&build(&records), &records, &mut Rng(2));
    }
    let records = [
        owned(&vec![b'a'; MAX_KEY_LEN], 0, Some(b"x")),
        owned(&vec![b'b'; MAX_KEY_LEN], 1, Some(b"yy")),
    ];
    let bytes = build(&records);
    assert_eq!(bytes[0], 0);
    assert_matches_model(&bytes, &records, &mut Rng(3));
}
#[test]
fn general_metadata_accepts_nonmaximal_prefixes() {
    let bytes = general(&[0, 3, 2, 9, 1, 2, 1, 7], b"abcbd", b"v", 2, &[[0, 0, 0]]);
    let records = [owned(b"abc", 9, Some(b"v")), owned(b"abd", 7, Some(b""))];
    assert_matches_model(&bytes, &records, &mut Rng(4));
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
fn every_flag_combination_matches_the_record_model() {
    for zero in [false, true] {
        for fixed in [false, true] {
            for small in [false, true] {
                let records: Vec<_> = (0..40u32)
                    .map(|i| {
                        let mut key = if small { Vec::new() } else { vec![b'x'; 300] };
                        key.extend_from_slice(&i.to_be_bytes());
                        owned(
                            &key,
                            if zero { 0 } else { u64::from(i) + 1 },
                            Some(&vec![i as u8; if fixed { 8 } else { i as usize % 9 }]),
                        )
                    })
                    .collect();
                let bytes = build(&records);
                let flags = if zero { super::ZERO_SEQ } else { 0 }
                    | if fixed { super::FIXED_VALUE } else { 0 }
                    | if small { super::U8_META } else { 0 };
                assert_eq!(bytes[0], flags);
                assert_matches_model(&bytes, &records, &mut Rng(71));
            }
        }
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
