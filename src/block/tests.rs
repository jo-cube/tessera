//! Executable specification of the block format and its API.

use std::collections::{BTreeMap, BTreeSet};

use crate::block::{
    BlockBuilder, BlockPosition, BlockView, CorruptBlock, Corruption, MAX_KEY_LEN,
    RESTART_INTERVAL, Record, RecordWalk, Value, ValueBuffer,
};
use crate::test_support::Rng;

pub(crate) type Owned = (Vec<u8>, Option<Vec<u8>>);

fn value_of(value: &Option<Vec<u8>>) -> Value<'_> {
    match value {
        Some(bytes) => Value::Bytes(bytes),
        None => Value::Tombstone,
    }
}

fn owned(key: &[u8], value: Option<&[u8]>) -> Owned {
    (key.to_vec(), value.map(<[u8]>::to_vec))
}

fn owned_record(record: Record<'_>) -> Owned {
    let value = match record.value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    };
    (record.key.to_vec(), value)
}

/// The block `builder` makes of `records`: in the ordinary layout, or in the
/// one it picks for compression, with or without a dictionary.
fn seal(builder: &mut BlockBuilder, records: &[Owned], dictionary: Option<bool>) -> Vec<u8> {
    for (key, value) in records {
        builder.append(key, value_of(value)).unwrap();
    }
    assert_eq!(builder.len(), records.len());
    let announced = builder.encoded_len();
    match dictionary {
        None => builder.seal(),
        Some(dictionary) => builder.seal_packed(dictionary),
    }
    let bytes = builder.sealed().to_vec();
    match dictionary {
        None => assert_eq!(bytes.len(), announced),
        Some(_) => assert!(bytes.len() <= announced),
    }
    builder.clear_sealed();
    bytes
}

fn build(records: &[Owned]) -> Vec<u8> {
    seal(&mut BlockBuilder::new(), records, None)
}

/// A view of `bytes`, once every record in them is validated.
pub(crate) fn checked(bytes: &[u8]) -> Result<BlockView<'_>, CorruptBlock> {
    RecordWalk::default().validate_block_with(bytes, |_| {})?;
    BlockView::open(bytes)
}

/// Larger than any test block, so a traversal that stops advancing fails
/// quickly instead of exhausting memory.
const RECORD_BOUND: usize = 100_000;

fn walk(view: BlockView<'_>) -> Result<Vec<Owned>, CorruptBlock> {
    let mut position = BlockPosition::new();
    let mut records = Vec::new();
    while let Some(record) = position.next_record(view)? {
        records.push(owned_record(record));
        assert!(records.len() < RECORD_BOUND, "position did not terminate");
    }
    assert_eq!(position.offset(), records.len());
    Ok(records)
}

/// The records of a block that has to be valid.
pub(crate) fn read(bytes: &[u8]) -> Result<Vec<Owned>, CorruptBlock> {
    walk(checked(bytes)?)
}

fn corruption(bytes: &[u8]) -> Corruption {
    checked(bytes).unwrap_err().kind
}

/// Any bytes validation accepts must then be fully readable, and a view must
/// be panic free and terminate whether or not the bytes are valid.
fn assert_reads_are_safe(bytes: &[u8], probes: &[&[u8]]) {
    let valid = checked(bytes).is_ok();
    let Ok(view) = BlockView::open(bytes) else {
        assert!(!valid);
        return;
    };
    let mut scratch = ValueBuffer::default();
    for probe in probes {
        let found = view.locate(probe);
        assert!(!valid || found.is_ok());
        if let Ok(Some(located)) = found {
            let value = view.value(located, probe, &mut scratch);
            assert!(!valid || value.is_ok());
        }
    }
    let records = walk(view);
    assert!(!valid || records.is_ok());
}

/// Rising keys with mixed widths, fixed-width values or deletions.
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
    for (ordinal, key) in keys.into_iter().enumerate() {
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
        records.push((key, value));
    }
    records
}

/// Sixteen rows or more whose keys count upwards, in ranges, under one or two
/// prefixes, with values of one width that count along with the keys, all but
/// one of them, or not at all.
/// Ranges start where a byte of the counter carries and at both its ends.
fn series_block(rng: &mut Rng) -> Vec<Owned> {
    let prefix = vec![b'p'; [0, 1, 40, 251][rng.below(4)]];
    let mut words = BTreeSet::new();
    for _ in 0..1 + rng.below(3) {
        let start = [0, 0xf0, 0xfff0, 0xff_fff0, u32::MAX - 60, rng.next() as u32][rng.below(6)];
        words.extend((0..16 + rng.below(40) as u32).map_while(|i| start.checked_add(i)));
    }
    if rng.below(4) == 0 {
        let skipped = *words.iter().nth(rng.below(words.len())).unwrap();
        words.remove(&skipped);
    }
    let second = (!prefix.is_empty() && rng.below(3) == 0).then(|| rng.below(words.len()));
    let width = [4, 5, 8, 63, 64][rng.below(5)];
    let counting = rng.below(3) != 0;
    let odd = (rng.below(4) == 0).then(|| rng.below(words.len()));
    let rows = words.into_iter().enumerate().map(|(i, word)| {
        let mut key = prefix.clone();
        if second.is_some_and(|at| i >= at) {
            *key.last_mut().unwrap() = b'q';
        }
        key.extend_from_slice(&word.to_be_bytes());
        let mut value = vec![7; width];
        value[width - 4..].copy_from_slice(&word.wrapping_add(9).to_be_bytes());
        if !counting {
            value = crate::test_support::edge_value(rng, i, width);
        } else if odd == Some(i) {
            value[rng.below(width)] ^= 1;
        }
        (key, Some(value))
    });
    rows.collect()
}

/// Rows of one length that differ in a front and share the rest, around the
/// longest front and the lengths that may share it.
fn shared_ending_block(rng: &mut Rng) -> Vec<Owned> {
    let width = [64, 65, 512, 4096, 4097][rng.below(5)];
    let front = [1, 9, width / 2, width / 2 + 1][rng.below(4)];
    let text = rng.below(2) == 0;
    let ending: Vec<u8> = (0..width).map(|i| if text { i as u8 } else { 7 }).collect();
    let count = 1 + rng.below(40);
    let max_len = [12, 600][rng.below(2)];
    let keys = crate::test_support::edge_keys(rng, count, max_len);
    let rows = keys.into_iter().enumerate().map(|(i, key)| {
        let mut value = ending.clone();
        value[rng.below(front)] ^= 1 + i as u8;
        value[front - 1] ^= i as u8;
        (key, Some(value))
    });
    rows.collect()
}

/// The flags the ordinary layout calls for: a common value tag if every record has one, one-byte key lengths if
/// every shared prefix and suffix is under 256 bytes, and byte planes when at
/// least 4 records all hold a value of one width in `2..=64`.
fn expected_flags(records: &[Owned]) -> u8 {
    let Some((_, first)) = records.first() else {
        return 0;
    };
    let width = |value: &Option<Vec<u8>>| value.as_ref().map(Vec::len);
    let fixed = records.iter().all(|r| width(&r.1) == width(first));
    let planes = fixed && records.len() >= 4 && width(first).is_some_and(|w| (2..=64).contains(&w));
    let mut small = true;
    for (at, record) in records.iter().enumerate() {
        let shared = match at % RESTART_INTERVAL {
            0 => 0,
            _ => super::common_prefix_len(&records[at - 1].0, &record.0),
        };
        small &= shared < 256 && record.0.len() - shared < 256;
    }
    super::RESTARTS
        | (u8::from(fixed) * super::FIXED_VALUE)
        | (u8::from(small) * super::U8_META)
        | (u8::from(planes) * super::BYTE_PLANES)
}

/// What a reader keeps from block to block.
#[derive(Default)]
struct Reader {
    position: BlockPosition,
    scratch: ValueBuffer,
}

/// Validated `bytes` iterate exactly `records`, and a lookup finds every key and nothing near them; one position, reused in any
/// direction, seeks to the first record at or above every key and probe.
fn assert_reads_like(bytes: &[u8], records: &[Owned], reader: &mut Reader, rng: &mut Rng) {
    let Reader { position, scratch } = reader;
    let view = checked(bytes).unwrap();
    assert_eq!(walk(view).as_deref(), Ok(records));

    let mut by_key = BTreeMap::new();
    for (key, value) in records {
        by_key.insert(key.clone(), value_of(value));
    }
    let mut probes: Vec<Vec<u8>> = by_key.keys().cloned().collect();
    let keys = probes.clone();
    probes.extend((0..100).map(|_| crate::test_support::near(rng, &keys)));
    for probe in &probes {
        let expected = by_key.get(probe).copied();
        let found = view.locate(probe).unwrap();
        let found = found.map(|located| view.value(located, probe, scratch).unwrap());
        assert_eq!(found, expected, "{probe:02x?}");

        position.seek(view, probe).unwrap();
        let at = records.partition_point(|r| r.0 < *probe);
        let steps = if rng.below(16) == 0 { 40 } else { 3 };
        for want in records[at..].iter().take(1 + rng.below(steps)) {
            let found = position.next_record(view).unwrap().map(owned_record);
            assert_eq!(found.as_ref(), Some(want), "seek {probe:02x?}");
        }
        if at == records.len() {
            assert_eq!(position.next_record(view), Ok(None));
        }
    }
}

/// Builds blocks over edge keys in every layout, with multiple restart
/// intervals, tombstones, empty and large values. Each takes the flags its records call for, and packed for
/// compression it is never longer. Both forms read like the records. One
/// builder and one reader serve every block, as they do in a run.
fn blocks(seed: u64, cases: usize) {
    let mut rng = Rng(seed);
    let mut seen = BTreeSet::new();
    let mut packed = BTreeSet::new();
    let mut builder = BlockBuilder::new();
    let mut reader = Reader::default();
    for case in 0..cases {
        let records = match case % 32 {
            31 => vec![],
            n if n % 5 == 1 => series_block(&mut rng),
            n if n % 5 == 3 => shared_ending_block(&mut rng),
            _ => edge_block(&mut rng),
        };
        let bytes = seal(&mut builder, &records, None);
        assert_eq!(bytes[0], expected_flags(&records), "case {case}");
        seen.insert(bytes[0]);
        assert_reads_like(&bytes, &records, &mut reader, &mut rng);

        let short = seal(&mut builder, &records, Some(rng.below(2) == 0));
        if short != bytes {
            packed.insert(short[0] & (super::SERIES | super::SERIES_VALUES | super::SHARED_SUFFIX));
            assert_reads_like(&short, &records, &mut reader, &mut rng);
        }
        if rng.below(4) == 0 {
            builder.trim_empty(64, false);
        }
    }
    let valid = std::iter::once(0)
        .chain((1..16).step_by(2))
        .filter(|f| f & super::BYTE_PLANES == 0 || f & super::FIXED_VALUE != 0);
    assert!(seen.iter().copied().eq(valid), "{seen:x?}");
    assert_eq!(packed.len(), 3, "{packed:x?}");
}

#[test]
fn blocks_read_like_their_records_in_every_layout() {
    blocks(0x626c_6f63, 160);
}

#[test]
#[ignore = "long block model campaign"]
fn long_blocks_read_like_their_records_in_every_layout() {
    blocks(crate::test_support::campaign_seed(0x626c_6f63), 4_000);
}

fn counting_rows(words: impl IntoIterator<Item = u32>, step: u32) -> Vec<Owned> {
    let row = |i: u32| {
        let value = [&[1; 4][..], &i.wrapping_mul(step).to_be_bytes()].concat();
        (i.to_be_bytes().to_vec(), Some(value))
    };
    words.into_iter().map(row).collect()
}

fn shared_ending_rows() -> Vec<Owned> {
    let row = |i: u8| owned(&[i], Some(&[&[i][..], &[9; 64]].concat()));
    (0..4).map(row).collect()
}

fn packed(records: &[Owned]) -> Vec<u8> {
    seal(&mut BlockBuilder::new(), records, Some(false))
}

#[test]
fn each_layout_is_the_documented_bytes() {
    let numbers =
        |numbers: &[u32]| -> Vec<u8> { numbers.iter().flat_map(|n| n.to_le_bytes()).collect() };
    assert_eq!(build(&[]), [0; super::HEADER_LEN]);

    let records = [
        owned(b"apple", Some(b"red")),
        owned(b"apply", None),
        owned(b"apricot", Some(b"")),
    ];
    let expected = [
        &[super::U8_META | super::RESTARTS][..],
        &numbers(&[3, 9, 11, 0, 0, 0]),
        &[0, 5, 4, 4, 1, 0, 2, 5, 1],
        b"appleyricotred",
    ];
    assert_eq!(build(&records), expected.concat());

    let planes: Vec<Owned> = (0..4).map(|i| owned(&[i], Some(&[i, 5]))).collect();
    let flags = super::U8_META | super::RESTARTS | super::FIXED_VALUE | super::BYTE_PLANES;
    let expected = [
        &[flags][..],
        &numbers(&[4, 8, 4]),
        &[3],
        &numbers(&[0]),
        &[0, 1, 0, 1, 0, 1, 0, 1],
        &[0, 1, 2, 3],
        &[0, 1, 2, 3, 5, 5, 5, 5],
    ];
    assert_eq!(build(&planes), expected.concat());

    let flags = super::U8_META | super::RESTARTS | super::FIXED_VALUE | super::SHARED_SUFFIX;
    let expected = [
        &[flags][..],
        &numbers(&[4, 8, 4]),
        &[66],
        &numbers(&[0]),
        &[0, 1, 0, 1, 0, 1, 0, 1],
        &[0, 1, 2, 3],
        &[0, 1, 2, 3],
        &[9; 64],
    ];
    assert_eq!(packed(&shared_ending_rows()), expected.concat());

    // Two ranges of keys, with one value each if the values count too.
    let rows = counting_rows((0..16).chain(300..316), 1);
    let ranges = [
        &numbers(&[32, 4, 2])[..],
        &[8],
        &[0, 0, 0, 0, 0, 0],
        &[16, 0, 0, 0, 1, 44],
    ]
    .concat();
    let values = [1, 1, 1, 1, 0, 0, 0, 0, 1, 1, 1, 1, 0, 0, 1, 44];
    let expected = [
        &[super::SERIES | super::SERIES_VALUES][..],
        &ranges,
        &values,
    ];
    assert_eq!(packed(&rows), expected.concat());
    let bytes = packed(&counting_rows((0..16).chain(300..316), 3));
    let expected = [
        &[super::SERIES | super::BYTE_PLANES][..],
        &ranges,
        &[1; 4 * 32],
    ]
    .concat();
    assert_eq!(bytes[..expected.len()], expected);
    assert_eq!(bytes.len(), expected.len() + 4 * 32);
}

/// A dictionary finds repeated text better than a shared ending does. Until
/// there is one, only a run of one byte is shared, so samples keep the text.
#[test]
fn repeated_text_is_shared_only_beside_a_dictionary() {
    let text: Vec<u8> = (0..64).collect();
    let row = |i: u8| owned(&[i], Some(&[&[i][..], &text].concat()));
    let rows: Vec<Owned> = (0..4).map(row).collect();
    let mut builder = BlockBuilder::new();
    let flags = |bytes: Vec<u8>| bytes[0] & super::SHARED_SUFFIX;
    assert_eq!(flags(seal(&mut builder, &rows, Some(false))), 0);
    assert_ne!(flags(seal(&mut builder, &rows, Some(true))), 0);
}

#[test]
fn truncation_and_bit_flips_never_panic_in_any_layout() {
    let general: Vec<Owned> = (0..40u32)
        .map(|i| {
            let value = (i % 3 != 0).then(|| vec![i as u8; (i % 5) as usize]);
            let key = format!("key{i:03}").into_bytes();
            (key, value)
        })
        .collect();
    let blocks = [
        build(&general),
        build(&fixed_records(24, 8)),
        packed(&shared_ending_rows()),
        packed(&counting_rows((0..16).chain(300..316), 1)),
        packed(&counting_rows((0..16).chain(300..316), 3)),
    ];
    for bytes in blocks {
        let records = read(&bytes).unwrap();
        let probes = [b"", &records[3].0[..], &records.last().unwrap().0, b"zzz"];
        for end in 0..bytes.len() {
            assert!(checked(&bytes[..end]).is_err());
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
}

#[test]
fn damaged_series_are_rejected() {
    let rows = counting_rows(
        (240..272).chain(600..670).chain(u32::MAX - 18..=u32::MAX),
        1,
    );
    let valid = packed(&rows);
    assert_eq!(valid[0], super::SERIES | super::SERIES_VALUES);
    assert_eq!(read(&valid).as_ref(), Ok(&rows));
    let probes = [&rows[0].0[..], b"", &rows[41].0];
    let last = u32::MAX.to_be_bytes();
    for (what, at, bytes) in [
        ("no rows", 1, &[0][..]),
        ("keys under four bytes", 5, &[3]),
        ("more ranges than bytes", 9, &[255]),
        ("values of no width", 13, &[0]),
        ("a first range past the first row", 14, &[1]),
        ("a second range at the first row", 20, &[0]),
        ("a third range past the last row", 26, &[255]),
        (
            "a key repeated at the next range",
            22,
            &271u32.to_be_bytes(),
        ),
        ("a key that wraps inside its range", 16, &last),
        (
            "a value that wraps inside its range",
            valid.len() - 4,
            &last,
        ),
    ] {
        let mut damaged = valid.clone();
        damaged[at..at + bytes.len()].copy_from_slice(bytes);
        assert!(checked(&damaged).is_err(), "{what}");
        assert_reads_are_safe(&damaged, &probes);
    }
    // Validation refuses the key that wraps; an unchecked view does as well,
    // once it gets there.
    let mut damaged = valid;
    damaged[16..20].copy_from_slice(&last);
    let view = BlockView::open(&damaged).unwrap();
    let mut position = BlockPosition::new();
    assert!(position.next_record(view).unwrap().is_some());
    assert!(position.next_record(view).is_err());
}

#[test]
fn damaged_shared_endings_are_rejected() {
    let valid = packed(&shared_ending_rows());
    assert_ne!(valid[0] & super::SHARED_SUFFIX, 0);
    let mut walk = RecordWalk::default();
    walk.validate_block_with(&valid, |_| {}).unwrap();
    assert_eq!(
        walk.payload_bytes,
        4 * (1 + 65),
        "as if nothing were shared"
    );
    let mut both = valid.clone();
    both[0] |= super::BYTE_PLANES;
    assert!(checked(&both).is_err());
    assert_reads_are_safe(&both, &[&[0], &[3]]);
}

// A hand encoder for general metadata, independent of builder flag selection.
fn general(
    metadata: &[u8],
    suffixes: &[u8],
    values: &[u8],
    count: u32,
    directory: &[[u32; 3]],
) -> Vec<u8> {
    let mut b = vec![super::RESTARTS];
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
fn general_metadata_accepts_nonmaximal_prefixes() {
    let bytes = general(&[0, 3, 2, 1, 2, 1], b"abcbd", b"v", 2, &[[0, 0, 0]]);
    let records = [owned(b"abc", Some(b"v")), owned(b"abd", Some(b""))];
    assert_reads_like(&bytes, &records, &mut Reader::default(), &mut Rng(4));
}

#[test]
fn malformed_regions_metadata_and_restarts_are_rejected() {
    for n in 0..super::HEADER_LEN {
        assert_eq!(corruption(&vec![0; n]), Corruption::Truncated);
    }
    let cases = [
        (
            general(&[1, 1, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
        (
            general(&[0, 1, 1, 2, 0, 1], b"a", b"", 2, &[[0, 0, 0]]),
            Corruption::InvalidPrefix,
        ),
        (
            general(&[0, 1, 1, 0, 1, 1], b"ba", b"", 2, &[[0, 0, 0]]),
            Corruption::OutOfOrder,
        ),
        (
            general(&[0, 1, 1, 1, 0, 1], b"a", b"", 2, &[[0, 0, 0]]),
            Corruption::DuplicateKey,
        ),
        (
            general(&[0x80, 0, 1, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::InvalidVarint,
        ),
        (
            general(&[0, 9, 1], b"a", b"", 1, &[[0, 0, 0]]),
            Corruption::Truncated,
        ),
        (
            general(&[0, 1, 9], b"a", b"v", 1, &[[0, 0, 0]]),
            Corruption::Truncated,
        ),
        (
            general(&[0, 1, 1], b"a", b"", 1, &[[1, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
        (
            general(&[0, 1, 1], b"a", b"extra", 1, &[[0, 0, 0]]),
            Corruption::InvalidRestarts,
        ),
    ];
    let mut missing = build(&[owned(b"a", None)]);
    missing[0] &= !super::RESTARTS;
    assert_eq!(corruption(&missing), Corruption::InvalidRestarts);
    let mut flagged = vec![0; super::HEADER_LEN];
    flagged[0] = super::RESTARTS;
    let flagged = (flagged, Corruption::InvalidRestarts);
    for (bytes, kind) in cases.into_iter().chain([flagged]) {
        assert_eq!(corruption(&bytes), kind);
        assert_reads_are_safe(&bytes, &[b"a", b"zzz"]);
    }
    let records: Vec<_> = (0..33u32)
        .map(|i| owned(&i.to_be_bytes(), Some(b"x")))
        .collect();
    let mut bytes = build(&records);
    bytes[18..22].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(checked(&bytes).is_err());
    assert_reads_are_safe(&bytes, &[b"", b"zzz"]);
}

#[test]
fn arbitrary_headers_and_regions_never_panic() {
    let mut rng = Rng(99);
    for case in 0..4000 {
        let metadata: Vec<_> = (0..rng.below(120)).map(|_| rng.next() as u8).collect();
        let count = rng.below(40) as u32;
        let dir: Vec<_> = (0..(count as usize).div_ceil(RESTART_INTERVAL))
            .map(|i| [(); 3].map(|()| if i == 0 { 0 } else { rng.below(120) as u32 }))
            .collect();
        let mut bytes = general(&metadata, &metadata, &metadata, count, &dir);
        if case % 2 == 1 {
            bytes[0] = rng.next() as u8;
        }
        assert_reads_are_safe(&bytes, &[b"", b"abc", b"zzz"]);
    }
}

#[test]
fn record_errors_use_physical_metadata_offsets() {
    let bytes = general(&[0, 1, 1, 0, 1, 1], b"ba", b"", 2, &[[0, 0, 0]]);
    let error = checked(&bytes).unwrap_err();
    assert_eq!(error.kind, Corruption::OutOfOrder);
    assert_eq!(error.offset, 13 + 12 + 3);
    let bytes = general(&[0, 1, 1, 2, 0, 1], b"a", b"", 2, &[[0, 0, 0]]);
    let mut position = BlockPosition::new();
    let view = BlockView::open(&bytes).unwrap();
    position.next_record(view).unwrap().unwrap();
    let error = position.next_record(view).unwrap_err();
    assert_eq!(error.kind, Corruption::InvalidPrefix);
    assert_eq!(error.offset, 13 + 12 + 3);
}

fn fixed_records(count: usize, width: usize) -> Vec<Owned> {
    let mut rng = Rng(0x706c_616e ^ ((count as u64) << 16) ^ width as u64);
    (0..count)
        .map(|i| {
            let key = format!("k{i:04}").into_bytes();
            let val = crate::test_support::edge_value(&mut rng, i, width);
            (key, Some(val))
        })
        .collect()
}

#[test]
fn byte_planes_apply_at_width_and_record_count_bounds() {
    for (width, count, planes) in [
        (2, 3, false),
        (2, 4, true),
        (64, 4, true),
        (1, 4, false),
        (65, 4, false),
    ] {
        let bytes = build(&fixed_records(count, width));
        assert_eq!(
            bytes[0] & super::BYTE_PLANES != 0,
            planes,
            "{width} {count}"
        );
    }
}

#[test]
fn damaged_byte_planes_are_rejected() {
    let records = fixed_records(6, 8);
    let valid = build(&records);
    assert_ne!(valid[0] & super::BYTE_PLANES, 0);
    assert_eq!(read(&valid), Ok(records));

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
    let mut too_few = build(&fixed_records(super::MIN_PLANE_RECORDS - 1, 8));
    assert_eq!(too_few[0] & super::BYTE_PLANES, 0);
    too_few[0] |= super::BYTE_PLANES;
    assert_eq!(corruption(&too_few), Corruption::InvalidRestarts);
    assert_reads_are_safe(&too_few, &[b"k0000", b"k0002"]);
}

#[test]
fn a_point_probe_rejects_a_prefix_longer_than_the_previous_key() {
    let bytes = general(&[0, 1, 1, 2, 0, 1], b"a", b"", 2, &[[0, 0, 0]]);
    let view = BlockView::open(&bytes).unwrap();
    let mut pos = BlockPosition::new();
    let expected = pos.seek(view, b"b").unwrap_err();
    assert_eq!(expected.kind, Corruption::InvalidPrefix);
    assert_eq!(view.locate(b"b").unwrap_err(), expected);
}

#[test]
fn columns_resolve_group_ranks_key_parts_lists_and_short_lengths() {
    let mut records = Vec::new();
    let mut order = Vec::new();
    for i in 0..36 {
        let key = format!("s/{i:02}");
        let value = if i % 2 == 0 {
            let tail = if i % 4 == 0 { "red" } else { "green" };
            format!("{}={tail}", &key[2..])
        } else {
            format!("{key}:{}", "x".repeat(i / 2))
        };
        records.push(owned(key.as_bytes(), Some(value.as_bytes())));
        order.push((i % 2) as u8);
    }
    let mut block = build(
        &records
            .iter()
            .map(|(k, _)| owned(k, Some(&[])))
            .collect::<Vec<_>>(),
    );
    block[0] |= super::COLUMNS;
    let start = block.len();
    block.push(2);
    block.extend_from_slice(&order);
    let second = block.len();
    block.extend_from_slice(&[0, 0]);
    block.extend_from_slice(&[18, 0, 0, 2, b'/', 1, 1, 0, b'=', 8 | 5]);
    let ids = block.len();
    block.extend((0..18).map(|i| i % 2));
    block.extend_from_slice(&[2, 3, 0, 8, 0]);
    block.extend_from_slice(b"redgreen");
    block.extend_from_slice(&[0, 0, 0]);
    let offset = (block.len() - start) as u16;
    block[second..second + 2].copy_from_slice(&offset.to_le_bytes());
    block.extend_from_slice(&[18, 0, 0, 1, 0, 0, 1, 0, b':', 4]);
    block.extend(0..18);
    let sums = block.len();
    block.extend_from_slice(&[120, 0, 153, 0]);
    block.extend_from_slice(&[b'x'; 153]);
    block.extend_from_slice(&[0, 0, 0]);
    assert_reads_like(&block, &records, &mut Reader::default(), &mut Rng(42));
    for at in [
        0,
        13,
        start,
        start + 1,
        second,
        second + 2,
        second + 7,
        ids,
        ids + 18,
        ids + 19,
        sums,
        sums + 2,
        block.len() - 1,
    ] {
        let mut changed = block.clone();
        changed[at] ^= 0xff;
        assert!(checked(&changed).is_err(), "byte {at}");
        assert_reads_are_safe(&changed, &[b"s/00", b"s/35"]);
    }
    for len in 0..block.len() {
        assert!(checked(&block[..len]).is_err());
        assert_reads_are_safe(&block[..len], &[b"s/00", b"s/35"]);
    }
}
