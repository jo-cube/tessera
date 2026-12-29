//! The run format: its documented bytes, block layout, builder refusals,
//! workspaces, and how damage is found. Reads over generated runs of every
//! encoding are the model's, in `model.rs`.
//!
//! Every loop that retains data has an explicit bound, so a broken reader
//! fails an assertion instead of exhausting memory. Bytes are assembled by
//! hand, using the codec libraries directly, where a test must not depend on
//! the crate's own encoder or decoder.

use crate::block::{BuildError, Corruption, MAX_BLOCK_LEN, MAX_KEY_LEN, Record, Value};
use crate::run::{
    Codec, CorruptRun, LookupWorkspace, ReadWorkspace, Run, RunBuilder, RunCorruption, RunView,
    TARGET_BLOCK_LEN,
};

type Owned = (Vec<u8>, Option<Vec<u8>>);

const CODECS: [Codec; 2] = [Codec::None, Codec::Zstd];
const COMPRESSED: [Codec; 1] = [Codec::Zstd];
const RECORD_BOUND: usize = 200_000;
/// Bounds retained bytes too, since values can be megabytes long.
const RETAINED_BOUND: usize = 512 << 20;
const HEADER: usize = 8;
const ENTRY: usize = 8;
const FOOTER: usize = 40;

fn rec(key: &[u8], value: Option<&[u8]>) -> Owned {
    (key.to_vec(), value.map(<[u8]>::to_vec))
}

fn as_value(value: &Option<Vec<u8>>) -> Value<'_> {
    value.as_deref().map_or(Value::Tombstone, Value::Bytes)
}

fn owned_value(value: Value<'_>) -> Option<Vec<u8>> {
    match value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    }
}

fn value_len(value: Value<'_>) -> usize {
    match value {
        Value::Bytes(bytes) => bytes.len(),
        Value::Tombstone => 0,
    }
}

fn owned(record: Record<'_>) -> Owned {
    (record.key.to_vec(), owned_value(record.value))
}

fn build(codec: Codec, records: &[Owned], target: usize) -> Run {
    let mut builder = RunBuilder::with_raw_block_target(codec, target);
    for (key, value) in records {
        builder.add(key, as_value(value)).unwrap();
    }
    assert_eq!(builder.len(), records.len());
    builder.finish()
}

fn walk(view: RunView<'_>) -> Result<Vec<Owned>, CorruptRun> {
    let mut workspace = ReadWorkspace::new();
    let mut cursor = view.cursor(&mut workspace);
    let mut records = Vec::new();
    let mut retained = 0;
    while let Some(record) = cursor.next_record()? {
        retained += record.key.len() + value_len(record.value);
        records.push(owned(record));
        assert!(
            records.len() <= RECORD_BOUND && retained <= RETAINED_BOUND,
            "cursor did not terminate"
        );
    }
    Ok(records)
}

fn all(run: &Run) -> Vec<Owned> {
    walk(run.view()).unwrap()
}

fn lookup(run: &Run, key: &[u8]) -> Option<Option<Vec<u8>>> {
    let mut workspace = LookupWorkspace::default();
    run.get(key, &mut workspace).unwrap().map(owned_value)
}

/// Offsets of each region, decoded independently of the crate.
#[derive(Clone, Copy, Debug)]
struct Layout {
    table: usize,
    keys: usize,
    footer: usize,
    block_count: usize,
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn put_u32(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut [u8], at: usize, value: u64) {
    bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

fn layout(bytes: &[u8]) -> Layout {
    let footer = bytes.len() - FOOTER;
    let table = u32_at(bytes, footer) as usize;
    let block_count = u32_at(bytes, footer + 12) as usize;
    Layout {
        table,
        keys: table + block_count * ENTRY,
        footer,
        block_count,
    }
}

pub(super) fn frame_ranges(bytes: &[u8]) -> Vec<(usize, usize)> {
    let l = layout(bytes);
    (0..l.block_count)
        .map(|i| {
            let start = u32_at(bytes, l.table + i * ENTRY) as usize;
            let end = if i + 1 < l.block_count {
                u32_at(bytes, l.table + (i + 1) * ENTRY) as usize
            } else {
                l.table
            };
            (start, end)
        })
        .collect()
}

fn checksum(header: &[u8], stored: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&header[..4]);
    hasher.update(stored);
    hasher.finalize()
}

/// Recomputes every frame checksum, so that a mutation reaches the checks
/// behind the checksum instead of stopping at it.
pub(super) fn reseal(bytes: &mut [u8]) {
    for (start, end) in frame_ranges(bytes) {
        let sum = checksum(&bytes[start..start + HEADER], &bytes[start + HEADER..end]);
        put_u32(bytes, start + 4, sum);
    }
}

fn reseal_index(bytes: &mut [u8]) {
    let footer = bytes.len() - FOOTER;
    let start = u32_at(bytes, footer) as usize;
    if start <= footer {
        let sum =
            crc32fast::hash(&[&bytes[footer + 20..footer + 28], &bytes[start..footer]].concat());
        put_u32(bytes, footer + 28, sum);
    }
}

fn codec_byte(codec: Codec) -> u8 {
    match codec {
        Codec::None => 0,
        Codec::Zstd => 1,
    }
}
fn compress(codec: Codec, block: &[u8]) -> Vec<u8> {
    if codec == Codec::None {
        return block.to_vec();
    }
    let mut out = Vec::with_capacity(zstd_safe::compress_bound(block.len()));
    let mut ctx = zstd_safe::CCtx::create();
    ctx.set_parameter(zstd_safe::CParameter::CompressionLevel(3))
        .unwrap();
    for parameter in [
        zstd_safe::CParameter::Format(zstd_safe::FrameFormat::Magicless),
        zstd_safe::CParameter::ContentSizeFlag(false),
        zstd_safe::CParameter::ChecksumFlag(false),
        zstd_safe::CParameter::DictIdFlag(false),
    ] {
        ctx.set_parameter(parameter).unwrap();
    }
    ctx.compress2(&mut out, block).unwrap();
    // Layout 1 stores the frame's blocks without its two-byte header.
    out.drain(..2);
    out
}
fn decode_frame(frame: &[u8], dictionary: &[u8]) -> Vec<u8> {
    let stored = &frame[HEADER..];
    let mut out = vec![0; (u32_at(frame, 0) >> 3) as usize];
    match frame[0] & 3 {
        0 => out.copy_from_slice(stored),
        1 | 2 => {
            let stored = &super::zstd_frame(u32_at(frame, 0), out.len(), stored);
            let mut ctx = zstd_safe::DCtx::create();
            ctx.set_parameter(zstd_safe::DParameter::Format(
                zstd_safe::FrameFormat::Magicless,
            ))
            .unwrap();
            ctx.decompress_using_dict(&mut out[..], stored, dictionary)
                .unwrap();
        }
        other => panic!("codec {other}"),
    }
    out
}
fn dictionary_of<'a>(_bytes: &'a [u8], _frame: &[u8]) -> &'a [u8] {
    &[]
}

/// Returns each decoded block's bytes.
fn decoded_blocks(bytes: &[u8]) -> Vec<Vec<u8>> {
    frame_ranges(bytes)
        .into_iter()
        .map(|(start, end)| {
            decode_frame(&bytes[start..end], dictionary_of(bytes, &bytes[start..end]))
        })
        .collect()
}

/// Returns every block's records.
fn blocks(run: &Run) -> Vec<Vec<Owned>> {
    decoded_blocks(&run.as_bytes())
        .iter()
        .map(|payload| crate::block::tests::read(payload).unwrap())
        .collect()
}

fn leb128(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Encodes general metadata and whole keys independently of builder policy.
fn raw_block(records: &[Owned]) -> Vec<u8> {
    let (mut meta, mut keys, mut values, mut directory) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (i, (key, value)) in records.iter().enumerate() {
        if i.is_multiple_of(16) {
            for n in [keys.len(), meta.len(), values.len()] {
                directory.extend_from_slice(&(n as u32).to_le_bytes());
            }
        }
        leb128(0, &mut meta);
        leb128(key.len() as u64, &mut meta);
        leb128(value.as_ref().map_or(0, |v| v.len() as u64 + 1), &mut meta);
        keys.extend_from_slice(key);
        values.extend_from_slice(value.as_deref().unwrap_or_default());
    }
    let mut block = vec![u8::from(!records.is_empty())];
    for n in [records.len(), meta.len(), keys.len()] {
        block.extend_from_slice(&(n as u32).to_le_bytes());
    }
    block.extend(directory);
    block.extend(meta);
    block.extend(keys);
    block.extend(values);
    block
}

/// Assembles a run by hand from `(codec byte, decoded length, stored bytes)`
/// frames and index keys, with correct checksums.
///
/// The minimum key is taken to be the first block's last key, which suits
/// frames whose first block has a single user key or that are not decodable.
fn assemble_frames(
    frames: &[(u8, u32, Vec<u8>)],
    last_keys: &[&[u8]],
    record_count: u64,
) -> Vec<u8> {
    let min_key = last_keys.first().copied().unwrap_or(b"");
    assemble_frames_with_min(frames, min_key, last_keys, record_count)
}

/// Reads the first user key of an encoded block. A first record shares no
/// prefix, so this needs only its leading varints.
fn first_key_of(block: &[u8]) -> Option<&[u8]> {
    fn varint(rest: &mut &[u8]) -> Option<usize> {
        let (mut value, mut shift) = (0, 0);
        loop {
            let (&byte, tail) = rest.split_first()?;
            *rest = tail;
            value |= usize::from(byte & 0x7F).checked_shl(shift)?;
            if byte & 0x80 == 0 {
                return Some(value);
            }
            shift += 7;
        }
    }
    if block.len() < 13 {
        return None;
    }
    let count = u32_at(block, 1) as usize;
    let meta_len = u32_at(block, 5) as usize;
    let mut rest = block.get(13 + count.div_ceil(16) * 12..)?;
    varint(&mut rest)?;
    let suffix_len = varint(&mut rest)?;
    block
        .get(13 + count.div_ceil(16) * 12 + meta_len..)?
        .get(..suffix_len)
}

fn assemble_frames_with_min(
    frames: &[(u8, u32, Vec<u8>)],
    min_key: &[u8],
    last_keys: &[&[u8]],
    record_count: u64,
) -> Vec<u8> {
    let mut run = Vec::new();
    let mut table = Vec::new();
    let mut keys = min_key.to_vec();
    for (at, ((codec, decoded_len, stored), key)) in frames.iter().zip(last_keys).enumerate() {
        table.extend_from_slice(&(run.len() as u32).to_le_bytes());
        let header = ((decoded_len << 3) | u32::from(*codec)).to_le_bytes();
        let sum = checksum(&header, stored);
        run.extend_from_slice(&header);
        run.extend_from_slice(&sum.to_le_bytes());
        run.extend_from_slice(stored);
        let shared = if at % 16 == 0 || at + 1 == frames.len() {
            0
        } else {
            last_keys[at - 1]
                .iter()
                .zip(*key)
                .take_while(|(a, b)| a == b)
                .count()
                .min(u16::MAX as usize)
        };
        keys.extend_from_slice(&(shared as u16).to_le_bytes());
        keys.extend_from_slice(&key[shared..]);
        table.extend_from_slice(&(keys.len() as u32).to_le_bytes());
    }
    let index_offset = run.len() as u32;
    run.extend_from_slice(&table);
    run.extend_from_slice(&keys);
    run.extend_from_slice(&index_offset.to_le_bytes());
    run.extend_from_slice(&record_count.to_le_bytes());
    run.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    run.extend_from_slice(&(min_key.len() as u32).to_le_bytes());
    run.extend_from_slice(&0u64.to_le_bytes());
    run.extend_from_slice(&0u32.to_le_bytes());
    run.extend_from_slice(&9u32.to_le_bytes());
    run.extend_from_slice(b"TSRA");
    reseal_index(&mut run);
    run
}

/// Assembles a run whose blocks are all compressed with `codec`.
fn assemble(codec: Codec, blocks: &[Vec<u8>], last_keys: &[&[u8]], record_count: u64) -> Vec<u8> {
    let frames: Vec<_> = blocks
        .iter()
        .map(|block| {
            (
                codec_byte(codec),
                block.len() as u32,
                compress(codec, block),
            )
        })
        .collect();
    // A first key above the index key would be refused on open. Clamping it
    // lets tests of malformed blocks reach the block checks.
    let last = last_keys.first().copied();
    let first = blocks.first().and_then(|block| first_key_of(block));
    let min_key = first
        .filter(|&key| Some(key) <= last)
        .or(last)
        .unwrap_or(b"");
    assemble_frames_with_min(&frames, min_key, last_keys, record_count)
}

fn three_blocks() -> [Vec<Owned>; 3] {
    [
        vec![rec(b"appla", Some(b"one")), rec(b"apple", None)],
        vec![rec(b"mango", Some(b"two"))],
        vec![rec(b"pear", Some(b"")), rec(b"plum", Some(b"three"))],
    ]
}

fn three_block_bytes(codec: Codec) -> Vec<u8> {
    let blocks = three_blocks().map(|records| raw_block(&records));
    assemble(codec, &blocks, &[b"apple", b"mango", b"plum"], 5)
}

fn sample_records(count: usize) -> Vec<Owned> {
    (0..count)
        .map(|i| {
            rec(
                format!("key{i:05}").as_bytes(),
                Some(format!("value-{i}").as_bytes()),
            )
        })
        .collect()
}

use crate::test_support::Rng;

// Format.

#[test]
fn a_run_is_exactly_the_documented_bytes() {
    let empty = RunBuilder::new(Codec::Zstd).finish().as_bytes();
    assert_eq!(empty, assemble(Codec::Zstd, &[], &[], 0));
    assert!(Run::recover(empty).unwrap().key_range().is_none());

    let run = build(
        Codec::None,
        &[rec(b"a", Some(b"x")), rec(b"b", None)],
        1, // Each record becomes its own block.
    );

    let block0: &[u8] = &[
        7, 1, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 1, b'a', b'x',
    ];
    let block1: &[u8] = &[
        7, 1, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, b'b',
    ];
    let header0 = [176, 0, 0, 0];
    let header1 = [168, 0, 0, 0];

    #[rustfmt::skip]
    let expected: Vec<u8> = [
        // frame: decoded_len_and_layout, checksum, stored
        &header0[..],
        &checksum(&header0, block0).to_le_bytes(),
        block0,
        &header1,
        &checksum(&header1, block1).to_le_bytes(),
        block1,
        // table: frame_offset, key_end
        &[0, 0, 0, 0, 4, 0, 0, 0],
        &[30, 0, 0, 0, 7, 0, 0, 0],
        // key area: the minimum key, then each block's last key
        b"a\0\0a\0\0b",
        // footer: index_offset, record_count, block_count, min_key_len,
        // dictionary ID, index_crc, version, magic
        &[59, 0, 0, 0],
        &[2, 0, 0, 0, 0, 0, 0, 0],
        &[2, 0, 0, 0],
        &[1, 0, 0, 0],
        &[0; 8],
        &crc32fast::hash(&[&[0;8][..], &[0,0,0,0,4,0,0,0], &[30,0,0,0,7,0,0,0], b"a\0\0a\0\0b"].concat()).to_le_bytes(),
        &[9, 0, 0, 0],
        b"TSRA",
    ]
    .concat();
    assert_eq!(run.as_bytes(), expected);
}

/// Very high compression ratios remain valid, including oversized records.
#[test]
fn highly_repetitive_data_round_trips_at_extreme_ratios() {
    let value_len = 8 << 20;
    let values = [vec![0; value_len], b"abcd".repeat(value_len / 4)];
    for value in &values {
        let records = vec![rec(b"a", Some(value)), rec(b"b", Some(value))];
        let run = build(Codec::Zstd, &records, TARGET_BLOCK_LEN);
        let ratio = 2 * value_len / run.stored_len();
        assert!(ratio >= 1000, "ratio {ratio}");
        assert_eq!(all(&Run::recover(run.as_bytes()).unwrap()), records);
    }
}

// Logical behavior, once per codec.

#[test]
fn blocks_land_near_the_target() {
    let records: Vec<Owned> = (0..4000)
        .map(|i| rec(format!("key{i:06}").as_bytes(), Some(&[7; 40])))
        .collect();
    let target = 1024;
    for codec in CODECS {
        let run = build(codec, &records, target);
        let payloads = decoded_blocks(&run.as_bytes());
        let (last, whole) = payloads.split_last().unwrap();
        assert!(whole.len() > 10);
        for payload in whole {
            // One record is about 60 bytes, and cuts land within half of one.
            assert!(
                payload.len().abs_diff(target) <= 64,
                "block of {} bytes",
                payload.len()
            );
        }
        assert!(last.len() <= target + 64);
    }
}

/// A cut lands on whichever side of the target is closer, so a record much
/// larger than the remaining space moves to the next block.
#[test]
fn large_ordinary_records_prefer_the_nearer_boundary() {
    for (value_len, per_block) in [(800, 1), (300, 3)] {
        let value = vec![7; value_len];
        let records: Vec<Owned> = (0..30)
            .map(|i| rec(format!("{i:02}").as_bytes(), Some(&value)))
            .collect();
        let run = build(Codec::None, &records, 1024);
        let sizes: Vec<usize> = blocks(&run).iter().map(Vec::len).collect();
        assert!(sizes.iter().all(|&n| n == per_block), "{sizes:?}");
        assert_eq!(all(&run), records);
    }
}

/// A record longer than the target gets a block of its own, as does each
/// of several in a row.
#[test]
fn oversized_records_occupy_their_own_blocks() {
    let large = vec![9; 100 << 10];
    let records = vec![
        rec(b"a", Some(b"small")),
        rec(b"b", Some(&large)),
        rec(b"b2", Some(&large[..3000])),
        rec(b"c", Some(b"small")),
    ];
    for codec in CODECS {
        let run = build(codec, &records, 1024);
        let by_block = blocks(&run);
        assert_eq!(by_block.len(), 4);
        assert_eq!(by_block[1], vec![records[1].clone()]);
        assert_eq!(by_block[2], vec![records[2].clone()]);
        let recovered = Run::recover(run.as_bytes()).unwrap();
        assert_eq!(all(&recovered), records);
        // A reader reserves room for the largest block before it reads one.
        let largest = decoded_blocks(&run.as_bytes())[1].len();
        assert_eq!(
            [run.largest_block(), recovered.largest_block()],
            [largest; 2]
        );
        let stored = run.as_bytes();
        let view = RunView::open(&stored).unwrap();
        assert_eq!(view.largest_block_len(), Ok(largest));
    }
}

// Builder contract.

/// A builder refuses a record out of key order, a repeated key and
/// a key over the limit, within a block and across a cut, and stays usable:
/// a refused record changes nothing in the run it goes on to build.
#[test]
fn a_builder_refuses_disorder_and_over_limit_records_and_stays_usable() {
    let records = sample_records(300);
    let long_key = vec![b'k'; crate::block::MAX_KEY_LEN + 1];
    let long_value = vec![0; crate::block::MAX_VALUE_LEN + 1];
    for codec in CODECS {
        let mut builder = RunBuilder::with_raw_block_target(codec, 1);
        assert_eq!(
            builder.add(b"k", Value::Bytes(&long_value)),
            Err(BuildError::ValueTooLong {
                len: long_value.len()
            })
        );
        assert_eq!(
            builder.add(&long_key, Value::Tombstone),
            Err(BuildError::KeyTooLong {
                len: long_key.len()
            })
        );
        assert!(builder.is_empty());
        builder.add(b"k", Value::Bytes(b"xx")).unwrap();
        builder.add(b"l", Value::Bytes(b"xx")).unwrap();
        for (key, error) in [
            (&b"a"[..], BuildError::OutOfOrder),
            (b"k", BuildError::OutOfOrder),
            (b"l", BuildError::DuplicateKey),
        ] {
            assert_eq!(builder.add(key, Value::Bytes(b"xx")), Err(error));
        }
        builder.add(b"m", Value::Tombstone).unwrap();
        assert_eq!(builder.len(), 3);

        let clean = build(codec, &records, 128);
        let mut builder = RunBuilder::with_raw_block_target(codec, 128);
        for (key, value) in &records {
            // A large out-of-order record would force a cut if it were not
            // refused first.
            assert!(builder.is_empty() || builder.add(b"", Value::Bytes(&[0; 4096])).is_err());
            builder.add(key, as_value(value)).unwrap();
        }
        assert_eq!(builder.finish().as_bytes(), clean.as_bytes());
    }
}

// Workspace ownership and storage.

#[test]
fn uncompressed_reads_borrow_the_run_and_never_use_the_workspace() {
    let mut records = sample_records(200);
    // Vary one value in the probed block so it stores contiguous values rather
    // than byte planes, while another block stays fixed-width and planed.
    records[150].1 = Some(b"variable-width-value-150".to_vec());
    let run = build(Codec::None, &records, 256);
    let mut workspace = ReadWorkspace::new();
    let mut lookups = LookupWorkspace::default();
    let ranges: Vec<_> = run.chunks().map(<[u8]>::as_ptr_range).collect();
    let found = run.get(b"key00150", &mut lookups).unwrap().unwrap();
    let Value::Bytes(value) = found else {
        panic!("expected a value");
    };
    assert!(ranges.iter().any(|range| range.contains(&value.as_ptr())));
    assert_eq!(workspace.capacity(), 0);

    // Byte-planed uncompressed blocks still allocate no workspace scratch.
    let found = run.get(b"key00180", &mut lookups).unwrap().unwrap();
    assert_eq!(found, Value::Bytes(b"value-180"));
    assert_eq!(workspace.capacity(), 0);

    let mut cursor = run.cursor(&mut workspace);
    let mut steps = 0;
    while cursor.next_record().unwrap().is_some() {
        steps += 1;
        assert!(steps <= 200);
    }
    assert_eq!(workspace.capacity(), 0);
}

#[test]
fn compressed_reads_borrow_the_workspace_at_exactly_the_block_size() {
    for codec in COMPRESSED {
        let run = build(codec, &sample_records(200), 256);
        let largest = decoded_blocks(&run.as_bytes())
            .iter()
            .map(Vec::len)
            .max()
            .unwrap();
        let mut workspace = LookupWorkspace::default();
        let ranges: Vec<_> = run.chunks().map(<[u8]>::as_ptr_range).collect();
        {
            let found = run.get(b"key00150", &mut workspace).unwrap().unwrap();
            let Value::Bytes(value) = found else {
                panic!("expected a value");
            };
            assert!(!ranges.iter().any(|range| range.contains(&value.as_ptr())));
        }
        // Touch every block, then the capacity must stop changing.
        for (key, ..) in sample_records(200) {
            run.get(&key, &mut workspace).unwrap().unwrap();
        }
        let warm = workspace.capacity();
        assert_eq!(warm, largest, "{codec:?}");
        for (key, ..) in sample_records(200) {
            run.get(&key, &mut workspace).unwrap().unwrap();
        }
        assert_eq!(workspace.capacity(), warm);
    }
}

// Malformed input.

fn probe_all(view: RunView<'_>, workspace: &mut LookupWorkspace) {
    let mut scan = ReadWorkspace::new();
    let mut cursor = view.cursor(&mut scan);
    for probe in [&b""[..], b"apple", b"key00030", b"mango", b"plum", b"zzz"] {
        let _ = view.get(probe, workspace);
        let _ = view.locate(probe);
        for prefix in [false, true] {
            let sought = match prefix {
                false => cursor.seek(probe),
                true => cursor.seek_prefix(probe),
            };
            let steps = (0..RECORD_BOUND).find(|_| !matches!(cursor.next_record(), Ok(Some(_))));
            assert!(
                sought.is_err() || steps.is_some(),
                "cursor did not terminate"
            );
        }
    }
}

/// No input may panic, hang or grow a workspace past the block limit.
fn assert_read_paths_are_safe(bytes: &[u8]) {
    let mut workspace = LookupWorkspace::default();
    if let Ok(view) = RunView::open(bytes) {
        let _ = walk(view);
        probe_all(view, &mut workspace);
    }
    if let Ok(run) = Run::recover(bytes) {
        // A bit flip may survive validation only inside a value, so accepted
        // bytes must still scan to the end.
        let scanned = walk(run.view()).expect("validated bytes must scan");
        assert_eq!(scanned.len(), run.len());
        probe_all(run.view(), &mut workspace);
    }
    assert!(workspace.capacity() <= MAX_BLOCK_LEN);
}

type Mutation = fn(&mut Vec<u8>, Layout);

/// Damage to the footer and index, which is the same for every codec.
#[test]
fn malformed_structures_are_rejected() {
    use RunCorruption::*;

    #[rustfmt::skip]
    let cases: &[(&str, Mutation, RunCorruption)] = &[
        ("magic", |b, l| b[l.footer + 39] ^= 1, InvalidMagic),
        ("zero version", |b, l| put_u32(b, l.footer + 32, 0), UnsupportedVersion),
        ("previous version", |b, l| put_u32(b, l.footer + 32, 8), UnsupportedVersion),
        ("older version", |b, l| put_u32(b, l.footer + 32, 5), UnsupportedVersion),
        ("next version", |b, l| put_u32(b, l.footer + 32, 10), UnsupportedVersion),
        ("maximum version", |b, l| put_u32(b, l.footer + 32, u32::MAX), UnsupportedVersion),
        ("index offset past end", |b, l| put_u32(b, l.footer, l.footer as u32 + 1), InvalidFooter),
        ("index offset overflow", |b, l| put_u32(b, l.footer, u32::MAX), InvalidFooter),
        ("block count too large", |b, l| put_u32(b, l.footer + 12, u32::MAX), InvalidFooter),
        ("no blocks but frames", |b, l| put_u32(b, l.footer + 12, 0), InvalidFooter),
        ("first frame offset", |b, l| put_u32(b, l.table, 1), InvalidIndex),
        ("offset past frames", |b, l| put_u32(b, l.table + ENTRY, 1 << 30), InvalidIndex),
        ("offset overflow", |b, l| put_u32(b, l.table + ENTRY, u32::MAX), InvalidIndex),
        ("frame too short for header", |b, l| put_u32(b, l.table + ENTRY, 5), InvalidIndex),
        ("frame overlap", |b, l| {
            let second = u32_at(b, l.table + ENTRY);
            put_u32(b, l.table + 2 * ENTRY, second - 1);
        }, InvalidIndex),
        ("key end past area", |b, l| put_u32(b, l.table + 2 * ENTRY + 4, 1 << 20), InvalidIndex),
        ("key ends decrease", |b, l| put_u32(b, l.table + ENTRY + 4, 1), InvalidIndex),
        ("key area has trailing bytes", |b, l| b.insert(l.footer, 0), InvalidIndex),
        // The key area starts with the five bytes of the minimum key, "apple".
        ("minimum key too low", |b, l| b[l.keys] -= 1, InvalidKeyRange),
        ("minimum key above the block maximum", |b, l| b[l.keys] = 0xff, InvalidKeyRange),
        ("minimum key shortened", |b, l| put_u32(b, l.footer + 16, 4), InvalidIndex),
        ("minimum key past the first index key", |b, l| put_u32(b, l.footer + 16, 13), InvalidIndex),
        ("minimum key past the area", |b, l| put_u32(b, l.footer + 16, 33), InvalidFooter),
        ("minimum key length overflow", |b, l| put_u32(b, l.footer + 16, u32::MAX), InvalidFooter),
        ("separator below block maximum", |b, l| b[l.keys + 18] -= 1, InvalidIndex),
        ("last key below minimum", |b, l| b[l.keys + 7] ^= 1, InvalidKeyRange),
        ("final key differs", |b, l| b[l.footer - 1] ^= 1, InvalidIndex),
        ("record count low", |b, l| put_u64(b, l.footer + 4, 4), RecordCountMismatch),
        ("record count high", |b, l| put_u64(b, l.footer + 4, 6), RecordCountMismatch),
    ];
    for codec in CODECS {
        let base = three_block_bytes(codec);
        assert_eq!(all(&Run::recover(&base).unwrap()), three_blocks().concat());
        for (name, mutate, kind) in cases {
            let mut bytes = base.clone();
            mutate(&mut bytes, layout(&base));
            reseal_index(&mut bytes);
            let error = Run::recover(bytes.as_slice()).expect_err(name);
            assert_eq!(error.kind, *kind, "{codec:?} {name}");
            assert_read_paths_are_safe(&bytes);
        }
    }
}

#[test]
fn regions_of_an_empty_run_have_to_be_empty() {
    let empty = assemble(Codec::None, &[], &[], 0);
    let mut counted = empty.clone();
    counted[4] = 1;
    let mut keyed = empty.clone();
    keyed[16] = 1;
    for bytes in [counted, keyed, [&[7], &empty[..]].concat()] {
        let error = Run::recover(bytes).unwrap_err();
        assert_eq!(error.kind, RunCorruption::InvalidFooter);
    }
}

#[test]
fn a_minimum_key_over_the_limit_is_rejected_even_inside_a_large_key_area() {
    let records: Vec<Owned> = (0..20_000)
        .map(|i| rec(format!("{i:08}").as_bytes(), None))
        .collect();
    let mut bytes = build(Codec::None, &records, 1).as_bytes();
    let l = layout(&bytes);
    assert!(l.footer - l.keys > MAX_KEY_LEN);
    put_u32(&mut bytes, l.footer + 16, MAX_KEY_LEN as u32 + 1);
    let error = Run::recover(bytes).unwrap_err();
    assert_eq!(error.kind, RunCorruption::InvalidFooter);
}

type HeaderMutation = fn(&mut Vec<u8>);

/// Header damage behind a correct checksum, so the checks behind it run. The
/// expected kinds are for uncompressed and Zstandard frames.
#[test]
fn invalid_frame_headers_are_rejected_behind_a_valid_checksum() {
    use RunCorruption::*;

    let cases: [(&str, HeaderMutation, [RunCorruption; 2]); 5] = [
        (
            "unknown codec",
            |b| b[0] = (b[0] & !3) | 3,
            [UnsupportedCodec; 2],
        ),
        (
            "split after an empty first part",
            |b| b[0] |= 4,
            [InvalidFrame; 2],
        ),
        (
            "decoded length over the limit",
            |b| {
                let flags = u32_at(b, 0) & 7;
                put_u32(b, 0, ((MAX_BLOCK_LEN as u32 + 1) << 3) | flags);
            },
            [InvalidFrame; 2],
        ),
        (
            "decoded length one too long",
            |b| {
                let n = u32_at(b, 0);
                put_u32(b, 0, n + 8);
            },
            [InvalidFrame, CorruptPayload],
        ),
        (
            "decoded length one too short",
            |b| {
                let n = u32_at(b, 0);
                put_u32(b, 0, n - 8);
            },
            [InvalidFrame, CorruptPayload],
        ),
    ];
    for (index, codec) in CODECS.into_iter().enumerate() {
        for (name, mutate, kinds) in &cases {
            let mut bytes = three_block_bytes(codec);
            mutate(&mut bytes);
            reseal(&mut bytes);
            let error = Run::recover(bytes.as_slice()).expect_err(name);
            assert_eq!(error.kind, kinds[index], "{codec:?} {name}");
            assert_eq!(error.offset, 0, "{codec:?} {name}");
            // A lookup of a key in that frame reports the same problem.
            let mut workspace = LookupWorkspace::default();
            let view = RunView::open(&bytes).unwrap();
            assert_eq!(
                view.get(b"apple", &mut workspace).unwrap_err().kind,
                kinds[index],
                "{codec:?} {name}"
            );
        }
    }
}

#[test]
fn a_gap_between_frames_is_rejected() {
    for (codec, kind) in [
        (Codec::None, RunCorruption::InvalidFrame),
        (Codec::Zstd, RunCorruption::ChecksumMismatch),
    ] {
        let mut bytes = three_block_bytes(codec);
        let l = layout(&bytes);
        let second = u32_at(&bytes, l.table + ENTRY);
        put_u32(&mut bytes, l.table + ENTRY, second + 1);
        reseal_index(&mut bytes);
        assert_eq!(Run::recover(bytes.as_slice()).unwrap_err().kind, kind);
    }
}

#[test]
fn malformed_blocks_report_their_position_in_the_run() {
    let good = raw_block(&[rec(b"a", None)]);

    // A truncated block whose frame header still matches.
    let mut short = good.clone();
    short.truncate(2);
    let bytes = assemble(Codec::None, &[good.clone(), short], &[b"a", b"b"], 2);
    let error = Run::recover(bytes.as_slice()).unwrap_err();
    assert!(
        matches!(error.kind, RunCorruption::Block(Corruption::Truncated)),
        "{error:?}"
    );
    assert_eq!(error.offset, HEADER * 2 + good.len());

    // Inside a compressed block, the position is the frame's.
    let mut overrun = good.clone();
    overrun[1] = 100;
    for (codec, offset) in [(Codec::None, HEADER + 1), (Codec::Zstd, 0)] {
        let bytes = assemble(codec, std::slice::from_ref(&overrun), &[b"a"], 1);
        let error = Run::recover(bytes.as_slice()).unwrap_err();
        assert_eq!(error.kind, RunCorruption::Block(Corruption::Truncated));
        assert_eq!(error.offset, offset);
        assert_read_paths_are_safe(&bytes);
    }

    // A block with no records.
    for codec in CODECS {
        let bytes = assemble(codec, &[raw_block(&[])], &[b""], 0);
        assert_eq!(
            Run::recover(bytes.as_slice()).unwrap_err().kind,
            RunCorruption::EmptyBlock
        );
    }
}

type Disorder<'a> = (&'a str, Vec<Vec<u8>>, &'a [&'a [u8]], Corruption);

/// A correct checksum over a structurally invalid block proves nothing.
#[test]
fn disorder_behind_valid_checksums_is_rejected() {
    use Corruption::{DuplicateKey, OutOfOrder};

    let one = |key: &[u8]| raw_block(&[rec(key, None)]);
    let within = raw_block(&[rec(b"b", None), rec(b"a", None)]);
    for codec in CODECS {
        let cases: [Disorder; 4] = [
            (
                "user key",
                vec![one(b"b"), one(b"a")],
                &[b"b", b"a"],
                OutOfOrder,
            ),
            (
                "duplicate within one block",
                vec![raw_block(&[rec(b"a", None), rec(b"a", Some(b"v"))])],
                &[b"a"],
                DuplicateKey,
            ),
            (
                "duplicate",
                vec![one(b"a"), one(b"a")],
                &[b"a", b"a"],
                DuplicateKey,
            ),
            ("within a block", vec![within.clone()], &[b"a"], OutOfOrder),
        ];
        for (name, blocks, keys, kind) in cases {
            let bytes = assemble(codec, &blocks, keys, 2);
            let error = Run::recover(bytes.as_slice()).unwrap_err();
            assert_eq!(error.kind, RunCorruption::Block(kind), "{codec:?} {name}");
        }
    }
}

// Integrity.

#[test]
fn every_bit_flip_in_a_frame_is_detected() {
    for codec in CODECS {
        let bytes = three_block_bytes(codec);
        for at in 0..layout(&bytes).table {
            for bit in 0..8 {
                let mut flipped = bytes.clone();
                flipped[at] ^= 1 << bit;
                assert!(
                    Run::recover(flipped.as_slice()).is_err(),
                    "{codec:?} byte {at} bit {bit}"
                );
                assert_read_paths_are_safe(&flipped);
            }
        }
    }
}

/// Decoding a frame verifies it first; a raw frame is read in place and is
/// checked only by full validation.
#[test]
fn lookups_verify_only_frames_they_decode() {
    for codec in COMPRESSED {
        let mut bytes = three_block_bytes(codec);
        let last_stored_byte = frame_ranges(&bytes)[1].1 - 1;
        bytes[last_stored_byte] ^= 1;
        let view = RunView::open(&bytes).unwrap();
        let mut workspace = LookupWorkspace::default();
        assert!(view.get(b"apple", &mut workspace).is_ok());
        assert_eq!(
            view.get(b"mango", &mut workspace).unwrap_err().kind,
            RunCorruption::ChecksumMismatch
        );
        assert_eq!(
            walk(view).unwrap_err().kind,
            RunCorruption::ChecksumMismatch
        );
    }

    let mut bytes = three_block_bytes(Codec::None);
    bytes[4] ^= 1;
    let view = RunView::open(&bytes).unwrap();
    let mut workspace = LookupWorkspace::default();
    assert!(view.get(b"apple", &mut workspace).unwrap().is_some());
}

// Bounded decoding.

/// The declared length of a block bounds what a reader allocates for it, so
/// one that the stored bytes cannot reach is refused before they are decoded.
#[test]
fn a_false_decoded_length_allocates_no_more_than_it_declares() {
    let zeros = compress(Codec::Zstd, &vec![0; 1 << 20]);
    let block = compress(Codec::Zstd, &raw_block(&[rec(b"a", None)]));
    for (declared, stored, allowed) in [
        (MAX_BLOCK_LEN as u32, block, 0),
        (MAX_BLOCK_LEN as u32 + 1, vec![0; 32], 0),
        (1024, zeros, 1024),
    ] {
        let bytes = assemble_frames(&[(1, declared, stored)], &[b"a"], 1);
        let mut workspace = LookupWorkspace::default();
        let view = RunView::open(&bytes).unwrap();
        let error = view.get(b"a", &mut workspace).unwrap_err();
        assert_eq!(error.kind, RunCorruption::InvalidFrame, "{declared}");
        assert!(workspace.capacity() <= allowed, "{declared}");
        let error = Run::recover(&bytes).unwrap_err();
        assert_eq!(error.kind, RunCorruption::InvalidFrame, "{declared}");
    }
}

#[test]
fn zstd_payloads_omit_implied_headers_and_round_trip() {
    let block = raw_block(&[rec(b"a", None)]);
    // Layout 1: the frame's blocks, without the frame header.
    let blocks = compress(Codec::Zstd, &block);
    let frames = [(1, block.len() as u32, blocks.clone())];
    let bytes = assemble_frames(&frames, &[b"a"], 1);
    assert_eq!(all(&Run::recover(bytes).unwrap()), [rec(b"a", None)]);
    // Layout 2: one compressed block, without its block header either.
    let header = u32::from_le_bytes([blocks[0], blocks[1], blocks[2], 0]);
    assert_eq!(header & 7, 5, "a last compressed block");
    assert_eq!((header >> 3) as usize, blocks.len() - 3);
    let frames = [(2, block.len() as u32, blocks[3..].to_vec())];
    let bytes = assemble_frames(&frames, &[b"a"], 1);
    assert_eq!(all(&Run::recover(bytes).unwrap()), [rec(b"a", None)]);
    // A payload that keeps a standard frame header is refused.
    let mut ctx = zstd_safe::CCtx::create();
    ctx.set_parameter(zstd_safe::CParameter::ContentSizeFlag(false))
        .unwrap();
    let mut stored = Vec::with_capacity(zstd_safe::compress_bound(block.len()));
    ctx.compress2(&mut stored, &block).unwrap();
    let bytes = assemble_frames(&[(1, block.len() as u32, stored)], &[b"a"], 1);
    assert_eq!(
        Run::recover(bytes).unwrap_err().kind,
        RunCorruption::InvalidFrame
    );
}

#[test]
fn truncated_compressed_payloads_are_rejected() {
    let block = raw_block(&sample_records(40));
    for codec in COMPRESSED {
        let stored = compress(codec, &block);
        for cut in 1..stored.len() {
            let frames = [(
                codec_byte(codec),
                block.len() as u32,
                stored[..cut].to_vec(),
            )];
            let bytes = assemble_frames(&frames, &[b"key00039"], 40);
            let error = Run::recover(bytes.as_slice()).unwrap_err();
            assert!(
                matches!(
                    error.kind,
                    RunCorruption::CorruptPayload | RunCorruption::InvalidFrame
                ),
                "{codec:?} cut {cut}: {error:?}"
            );
        }
    }
}

#[test]
fn codec_confusion_is_rejected() {
    let block = raw_block(&sample_records(40));
    for (written, claimed) in [(Codec::None, Codec::Zstd), (Codec::Zstd, Codec::None)] {
        let frames = [(
            codec_byte(claimed),
            block.len() as u32,
            compress(written, &block),
        )];
        let bytes = assemble_frames(&frames, &[b"key00039"], 40);
        assert!(
            Run::recover(bytes.as_slice()).is_err(),
            "{written:?} as {claimed:?}"
        );
        assert_read_paths_are_safe(&bytes);
    }
}

/// `RunView` is constant time to open and only checks what it reads. This
/// states that boundary: an index that lies is invisible to it and is caught
/// by full validation.
#[test]
fn view_trusts_the_index_and_full_validation_does_not() {
    for codec in CODECS {
        let base = three_block_bytes(codec);
        let l = layout(&base);
        let mut lying = base.clone();
        // "mango" becomes "aango", which is below its block's real last key.
        // It follows the minimum key and the first block's key, both "apple".
        lying[l.keys + 14] = b'a';
        reseal_index(&mut lying);

        let view = RunView::open(&lying).unwrap();
        let mut workspace = LookupWorkspace::default();
        assert_eq!(view.locate(b"mango"), Ok(Some(2)));
        assert_eq!(view.get(b"mango", &mut workspace), Ok(None));
        assert_eq!(
            Run::recover(lying.as_slice()).unwrap_err().kind,
            RunCorruption::InvalidIndex
        );
    }
}

#[test]
fn every_truncation_is_rejected() {
    for codec in CODECS {
        let bytes = build(codec, &sample_records(40), 64).as_bytes();
        for len in 0..bytes.len() {
            let error = Run::recover(&bytes[..len]).unwrap_err();
            if len < FOOTER {
                assert_eq!((error.offset, error.kind), (0, RunCorruption::Truncated));
            }
            assert_read_paths_are_safe(&bytes[..len]);
        }
    }
}

#[test]
fn random_corruption_never_panics_or_hangs() {
    for codec in CODECS {
        let base = build(codec, &sample_records(60), 128).as_bytes();
        for seed in 0..1500 {
            let mut rng = Rng(seed);
            let mut bytes = base.clone();
            for _ in 0..1 + rng.below(6) {
                let at = rng.below(bytes.len());
                bytes[at] = rng.next() as u8;
            }
            if rng.below(4) == 0 {
                bytes.truncate(rng.below(bytes.len() + 1));
            }
            assert_read_paths_are_safe(&bytes);
        }
    }
}

/// Resealing lets random damage reach the decompressors and the block reader.
#[test]
fn corrupt_payloads_behind_valid_checksums_never_panic_or_hang() {
    for codec in COMPRESSED {
        let base = build(codec, &sample_records(60), 128).as_bytes();
        let frames = frame_ranges(&base);
        for seed in 0..1500 {
            let mut rng = Rng(seed);
            let mut bytes = base.clone();
            for _ in 0..1 + rng.below(4) {
                let (start, end) = frames[rng.below(frames.len())];
                let at = start + HEADER + rng.below(end - start - HEADER);
                bytes[at] = rng.next() as u8;
            }
            reseal(&mut bytes);
            assert_read_paths_are_safe(&bytes);
        }
    }
}

#[test]
fn errors_format_their_offset_and_reason() {
    let error = Run::recover(vec![0; FOOTER]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "corrupt run at offset 0: invalid magic number"
    );
}

#[test]
fn prefix_compressed_index_restarts_and_damage_are_checked() {
    let records: Vec<_> = (0..65)
        .map(|i| {
            rec(
                format!("a-long-shared-prefix/{i:04}").as_bytes(),
                Some(b"v"),
            )
        })
        .collect();
    let run = build(Codec::None, &records, 1);
    let bytes = run.as_bytes();
    let l = layout(&bytes);
    assert_eq!(l.block_count, 65);
    let entry_start = |at: usize| {
        if at == 0 {
            l.keys + records[0].0.len()
        } else {
            l.keys + u32_at(&bytes, l.table + (at - 1) * ENTRY + 4) as usize
        }
    };
    for (at, record) in records.iter().enumerate() {
        let start = entry_start(at);
        let shared = u16::from_le_bytes(bytes[start..start + 2].try_into().unwrap());
        assert_eq!(shared == 0, at % 16 == 0 || at == 64);
        assert_eq!(run.view().locate(&record.0).unwrap(), Some(at));
    }
    assert!(run.view().index_len() < 65 * (ENTRY + records[0].0.len()));
    for (at, prefix) in [(16, 1u16), (17, u16::MAX), (64, 1)] {
        let mut damaged = bytes.to_vec();
        let start = entry_start(at);
        damaged[start..start + 2].copy_from_slice(&prefix.to_le_bytes());
        assert_eq!(
            Run::recover(damaged.clone()).unwrap_err().kind,
            RunCorruption::ChecksumMismatch
        );
        reseal_index(&mut damaged);
        assert_eq!(
            Run::recover(damaged.clone()).unwrap_err().kind,
            RunCorruption::InvalidIndex
        );
        assert_read_paths_are_safe(&damaged);
    }
}

#[test]
fn separators_shorten_keys_without_hiding_boundaries() {
    let keys: &[&[u8]] = &[
        b"",
        b"ablong",
        b"acmore",
        b"prefix/alpha00000",
        b"prefix/gamma00000",
        b"z",
        b"zz",
        b"\xff",
        b"\xff\0",
    ];
    let records: Vec<_> = keys.iter().map(|k| rec(k, Some(b"v"))).collect();
    for codec in CODECS {
        let run = build(codec, &records, 1);
        let view = run.view();
        assert_eq!(view.last_key(1).unwrap().to_vec(), b"ac");
        assert_eq!(view.last_key(3).unwrap().to_vec(), b"prefix/b");
        assert_eq!(view.key_range().unwrap().unwrap().max, b"\xff\0");
        let restored = Run::recover(run.as_bytes()).unwrap();
        for key in keys {
            assert_eq!(lookup(&restored, key), Some(Some(b"v".to_vec())));
        }
        for key in [b"ac".as_slice(), b"prefix/b", b"prefix/between"] {
            assert_eq!(lookup(&restored, key), None);
        }
        assert_eq!(all(&restored), records);
    }
    // An upper bound equal to the next first key would hide that key.
    let bytes = assemble(
        Codec::None,
        &[raw_block(&[rec(b"a", None)]), raw_block(&[rec(b"b", None)])],
        &[b"b", b"b"],
        2,
    );
    assert_eq!(
        Run::recover(bytes).unwrap_err().kind,
        RunCorruption::InvalidIndex
    );
}

#[test]
fn checkpoint_counts_match_the_walk_and_restore_identical_run_bytes() {
    use crate::chunk::ChunkPool;
    use crate::run::PersistedFilters;
    let mut random = crate::test_support::Rng(897);
    let noise: Vec<u8> = (0..100_000).map(|_| random.next() as u8).collect();
    let mut mixed = sample_records(1000);
    mixed[99].1 = None;
    mixed[401].1 = Some(noise);
    let sets = [vec![rec(b"", Some(b""))], sample_records(5000), mixed];
    for codec in CODECS {
        for set in &sets {
            for target in [1, 512, 1 << 18] {
                let run = build(codec, set, target);
                let mut bytes = Vec::new();
                run.write_checkpoint(&mut bytes).unwrap();
                assert!(bytes.len() * 200 <= run.stored_len() * 201);
                let open = |bytes| {
                    Run::open_checkpoint(
                        bytes,
                        PersistedFilters {
                            keys: &[],
                            prefix: &[],
                            tag: 0,
                        },
                        &ChunkPool::new(0),
                        None,
                    )
                };
                let restored = open(bytes.clone()).unwrap();
                assert_eq!(restored.as_bytes(), run.as_bytes());
                assert_eq!(all(&restored), *set);
                assert_eq!(restored.logical_len(), run.logical_len());
                assert_eq!(restored.reclaimable(), run.reclaimable());
                // Toggle the physical tombstone flag without changing a frame.
                let mut counts = &bytes[run.frame_bytes()..];
                crate::block::varint::read(&mut counts).unwrap();
                let at = bytes.len() - counts.len();
                bytes[at] ^= 1;
                assert_eq!(open(bytes).unwrap_err().kind, RunCorruption::InvalidIndex);
            }
        }
    }
}

#[test]
fn a_raw_or_compressed_block_is_checked_when_loaded() {
    for codec in CODECS {
        let run = build(codec, &sample_records(256), 2048).damaged_at(4);
        let error = walk(run.view()).unwrap_err();
        assert_eq!(error.kind, RunCorruption::ChecksumMismatch);
        let error = run
            .get(b"key00000", &mut LookupWorkspace::default())
            .unwrap_err();
        assert_eq!(error.kind, RunCorruption::ChecksumMismatch);
    }
}
