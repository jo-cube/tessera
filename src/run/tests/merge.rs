//! Merged iteration over several runs: copies in input order, the blocks a
//! merge loads, damage and workspaces. Merges of generated runs are the
//! model's, in `model.rs`.
//!
//! The expected stream is a sorted reference model built only from the input
//! records: internal order, then input position for identical internal keys.
//! Every collecting loop bounds records and bytes, so a stuck cursor fails an
//! assertion instead of exhausting memory.

use crate::block::{Record, Value};
use crate::run::{
    Codec, CorruptRun, MergeCursor, MergeWorkspace, Run, RunBuilder, RunCorruption, RunView,
};

type Owned = (Vec<u8>, u64, Option<Vec<u8>>);

const CODECS: [Codec; 2] = [Codec::None, Codec::Zstd];
const RECORD_BOUND: usize = 200_000;
const RETAINED_BOUND: usize = 64 << 20;
const SMALL_BLOCK: usize = 1024;

fn rec(key: &[u8], seq: u64, value: Option<&[u8]>) -> Owned {
    (key.to_vec(), seq, value.map(<[u8]>::to_vec))
}

fn owned(record: Record<'_>) -> Owned {
    let value = match record.value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    };
    (record.key.to_vec(), record.seq, value)
}

fn build(codec: Codec, records: &[Owned], target: usize) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_raw_block_target(codec, target);
    for (key, seq, value) in records {
        let value = value.as_deref().map_or(Value::Tombstone, Value::Bytes);
        builder.add(key, *seq, value).unwrap();
    }
    builder.finish()
}

fn views(runs: &[Run<Vec<u8>>]) -> Vec<RunView<'_>> {
    runs.iter().map(Run::view).collect()
}

fn rest(cursor: &mut MergeCursor<'_>) -> Result<Vec<Owned>, CorruptRun> {
    let mut records = Vec::new();
    let mut retained = 0;
    while let Some(record) = cursor.next_record()? {
        retained += record.key.len();
        records.push(owned(record));
        assert!(
            records.len() <= RECORD_BOUND && retained <= RETAINED_BOUND,
            "merge did not terminate"
        );
    }
    Ok(records)
}

/// The expected merged stream, from the inputs alone.
fn model(inputs: &[Vec<Owned>]) -> Vec<Owned> {
    let mut all: Vec<(usize, &Owned)> = inputs
        .iter()
        .enumerate()
        .flat_map(|(input, records)| records.iter().map(move |record| (input, record)))
        .collect();
    all.sort_by(|(a_input, a), (b_input, b)| {
        a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(a_input.cmp(b_input))
    });
    all.into_iter().map(|(_, record)| record.clone()).collect()
}

fn build_all(inputs: &[Vec<Owned>], codecs: &[Codec], target: usize) -> Vec<Run<Vec<u8>>> {
    inputs
        .iter()
        .enumerate()
        .map(|(i, records)| build(codecs[i % codecs.len()], records, target))
        .collect()
}

fn scan(runs: &[Run<Vec<u8>>]) -> Vec<Owned> {
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(views(runs), &mut workspace);
    rest(&mut cursor).unwrap()
}

fn numbered(range: std::ops::Range<usize>) -> Vec<Owned> {
    range
        .map(|i| {
            rec(
                format!("key:{i:05}").as_bytes(),
                i as u64 + 1,
                Some(b"value"),
            )
        })
        .collect()
}

/// Every record to the input `(index % count)`, so runs interleave closely.
fn interleave(records: &[Owned], count: usize) -> Vec<Vec<Owned>> {
    let mut inputs = vec![Vec::new(); count];
    for (index, record) in records.iter().enumerate() {
        inputs[index % count].push(record.clone());
    }
    inputs
}

fn frame_start(bytes: &[u8], frame: usize) -> usize {
    let footer = bytes.len() - 48;
    let table = u64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    let at = table + frame * 8;
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}

#[test]
fn identical_internal_keys_keep_every_copy_in_input_order() {
    let inputs = vec![
        vec![rec(b"a", 2, Some(b"from-0")), rec(b"b", 1, Some(b"same"))],
        vec![rec(b"a", 2, Some(b"from-1")), rec(b"b", 1, Some(b"same"))],
        vec![rec(b"a", 2, None), rec(b"c", 1, None)],
    ];
    let runs = build_all(&inputs, &CODECS, SMALL_BLOCK);
    let found = scan(&runs);
    assert_eq!(
        found[..3],
        [
            rec(b"a", 2, Some(b"from-0")),
            rec(b"a", 2, Some(b"from-1")),
            rec(b"a", 2, None),
        ]
    );
    assert_eq!(found, model(&inputs));

    // Reordering inputs reorders only the copies.
    let reversed: Vec<Vec<Owned>> = inputs.iter().rev().cloned().collect();
    let runs = build_all(&reversed, &CODECS, SMALL_BLOCK);
    assert_eq!(scan(&runs), model(&reversed));
    assert_eq!(scan(&runs)[0], rec(b"a", 2, None));
}

#[test]
fn a_full_merge_loads_each_block_once() {
    let records = numbered(0..900);
    let inputs = interleave(&records, 3);
    let runs = build_all(&inputs, &CODECS, SMALL_BLOCK);
    let blocks: u64 = runs.iter().map(|run| run.block_count() as u64).sum();
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(views(&runs), &mut workspace);
    assert_eq!(rest(&mut cursor).unwrap().len(), records.len());
    assert_eq!(workspace.blocks_loaded(), blocks);
}

#[test]
fn seeks_skip_inputs_entirely_below_the_target() {
    let records = numbered(0..900);
    let inputs = vec![
        records[..300].to_vec(),
        records[300..600].to_vec(),
        records[600..].to_vec(),
    ];
    let runs = build_all(&inputs, &CODECS, SMALL_BLOCK);
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(views(&runs), &mut workspace);
    cursor.seek(b"key:00700").unwrap();
    assert_eq!(
        cursor.next_record().unwrap().map(owned).as_ref(),
        Some(&records[700])
    );
    assert_eq!(
        workspace.blocks_loaded(),
        1,
        "only the last input has a head"
    );
}

#[test]
fn a_seek_decodes_one_block_in_each_input_that_may_hold_the_target() {
    let records = numbered(0..900);
    let runs = build_all(&interleave(&records, 3), &CODECS, SMALL_BLOCK);
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(views(&runs), &mut workspace);
    cursor.seek(b"key:00450").unwrap();
    assert_eq!(workspace.blocks_loaded(), 3);
}

fn corrupt_run(codec: Codec, records: &[Owned], frame: usize) -> Vec<u8> {
    let mut bytes = build(codec, records, SMALL_BLOCK).as_bytes().to_vec();
    let start = frame_start(&bytes, frame);
    bytes[start + 12] ^= 0xFF;
    bytes
}

#[test]
fn a_damaged_input_fails_the_seek_until_a_good_seek() {
    let records = numbered(0..600);
    let inputs = interleave(&records, 2);
    let good = build(Codec::Zstd, &inputs[0], SMALL_BLOCK);
    let bytes = corrupt_run(Codec::Zstd, &inputs[1], 1);
    let damaged = RunView::open(&bytes).unwrap();
    let in_second_block = inputs[1]
        .iter()
        .find(|r| damaged.locate(&r.0).unwrap() == Some(1))
        .unwrap()
        .0
        .clone();
    let expected = CorruptRun {
        offset: frame_start(&bytes, 1),
        kind: RunCorruption::ChecksumMismatch,
    };

    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new([good.view(), damaged], &mut workspace);
    assert_eq!(cursor.seek(&in_second_block), Err(expected));
    assert_eq!(cursor.next_record(), Err(expected));
    assert_eq!(cursor.next_record(), Err(expected), "the failure persists");

    cursor.seek(b"").unwrap();
    assert_eq!(
        cursor.next_record().unwrap().map(owned).as_ref(),
        Some(&records[0])
    );
}

#[test]
fn iteration_stops_at_a_damaged_input_without_misordering() {
    let records = numbered(0..600);
    let inputs = interleave(&records, 2);
    let good = build(Codec::Zstd, &inputs[0], SMALL_BLOCK);
    let bytes = corrupt_run(Codec::Zstd, &inputs[1], 2);
    let damaged = RunView::open(&bytes).unwrap();
    let expected = CorruptRun {
        offset: frame_start(&bytes, 2),
        kind: RunCorruption::ChecksumMismatch,
    };

    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new([good.view(), damaged], &mut workspace);
    let mut seen = Vec::new();
    let error = loop {
        match cursor.next_record() {
            Ok(Some(record)) => seen.push(owned(record)),
            Ok(None) => panic!("the merge must reach the damaged frame"),
            Err(error) => break error,
        }
        assert!(seen.len() <= RECORD_BOUND);
    };
    assert_eq!(error, expected);
    assert_eq!(seen, records[..seen.len()]);
    assert_eq!(cursor.next_record(), Err(expected));
}

#[test]
fn a_first_read_of_a_damaged_input_fails_and_keeps_failing() {
    let records = numbered(0..200);
    let inputs = interleave(&records, 2);
    // The damaged input holds the first key, so the first read must reach it.
    let good = build(Codec::Zstd, &inputs[1], SMALL_BLOCK);
    let bytes = corrupt_run(Codec::Zstd, &inputs[0], 0);
    let damaged = RunView::open(&bytes).unwrap();
    let expected = CorruptRun {
        offset: frame_start(&bytes, 0),
        kind: RunCorruption::ChecksumMismatch,
    };

    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new([good.view(), damaged], &mut workspace);
    assert_eq!(cursor.next_record(), Err(expected));
    assert_eq!(cursor.next_record(), Err(expected), "not a partial stream");
}

#[test]
fn the_workspace_reports_and_reuses_what_it_retains() {
    let records = numbered(0..900);
    let runs = build_all(&interleave(&records, 3), &CODECS, SMALL_BLOCK);
    let mut workspace = MergeWorkspace::new();
    assert_eq!(workspace.capacity(), 0);
    let mut cursor = MergeCursor::new(views(&runs), &mut workspace);
    assert_eq!(rest(&mut cursor).unwrap().len(), records.len());
    let retained = workspace.capacity();
    assert!(
        retained >= SMALL_BLOCK,
        "compressed inputs decode into scratch"
    );
    let mut cursor = MergeCursor::new(views(&runs), &mut workspace);
    assert_eq!(rest(&mut cursor).unwrap().len(), records.len());
    assert_eq!(
        workspace.capacity(),
        retained,
        "a second pass needs no growth"
    );
}
