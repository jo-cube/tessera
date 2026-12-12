//! Run key ranges and the reads they let skip decoding: how the minimum key
//! is stored and checked, and worked examples of the decoding a range
//! spares. The model in `model.rs` checks ranges and lookup bounds over
//! generated runs.

use std::ops::Bound;

use crate::block::{MAX_KEY_LEN, Value};
use crate::run::{
    Codec, LogicalCursor, LogicalWorkspace, MergeCursor, MergeWorkspace, ReadError, ReadWorkspace,
    Run, RunBuilder, RunCorruption, RunSet, RunView,
};

type Input = (Vec<u8>, u64, Option<Vec<u8>>);

const FOOTER: usize = 48;
const SMALL_BLOCK: usize = 512;
const RECORD_BOUND: usize = 200_000;

fn put(key: &[u8], seq: u64, value: &[u8]) -> Input {
    (key.to_vec(), seq, Some(value.to_vec()))
}

fn build(codec: Codec, records: &[Input], target: usize) -> Run<Vec<u8>> {
    let mut sorted: Vec<&Input> = records.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let mut builder = RunBuilder::with_raw_block_target(codec, target);
    for (key, seq, value) in sorted {
        let value = value.as_deref().map_or(Value::Tombstone, Value::Bytes);
        builder.add(key, *seq, value).unwrap();
    }
    builder.finish()
}

fn numbered(range: std::ops::Range<usize>) -> Vec<Input> {
    range
        .map(|i| put(format!("key:{i:05}").as_bytes(), i as u64 + 1, b"value"))
        .collect()
}

fn rest(cursor: &mut LogicalCursor<'_>) -> Result<Vec<Vec<u8>>, ReadError> {
    let mut keys = Vec::new();
    while let Some(record) = cursor.next_record()? {
        keys.push(record.key.to_vec());
        assert!(keys.len() <= RECORD_BOUND, "scan did not terminate");
    }
    Ok(keys)
}

/// The byte offsets of a finished run's parts.
struct Layout {
    table: usize,
    keys: usize,
    footer: usize,
    min_len: usize,
    first_frame_payload: usize,
}

fn layout(bytes: &[u8]) -> Layout {
    let footer = bytes.len() - FOOTER;
    let u64_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let table = u64_at(footer);
    Layout {
        table,
        keys: table + u32_at(footer + 16) * 8,
        footer,
        min_len: u32_at(footer + 20),
        first_frame_payload: 12,
    }
}

fn put_u32(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn kind_of(error: crate::run::CorruptRun) -> RunCorruption {
    error.kind
}

#[test]
fn an_empty_run_has_no_range_and_no_stored_key() {
    let run = build(Codec::Zstd, &[], SMALL_BLOCK);
    assert_eq!(run.key_range(), None);
    assert_eq!(run.as_bytes().len(), FOOTER);
    assert_eq!(layout(&run.as_bytes()).min_len, 0);
    assert_eq!(Run::new(run.as_bytes()).unwrap().key_range(), None);
}

#[test]
fn the_minimum_key_is_stored_once_ahead_of_the_block_keys() {
    let run = build(Codec::None, &numbered(0..3), 1);
    let bytes = run.as_bytes();
    let l = layout(&bytes);
    assert_eq!(l.min_len, 9);
    assert_eq!(&bytes[l.keys..l.keys + 9], b"key:00000");
    // One minimum key, then one last key per block.
    assert_eq!(l.footer - l.keys, 9 + (2 + 9) * 2 + (2 + 1));
    assert_eq!(
        run.view().index_len(),
        8 * run.block_count() + 9 + (2 + 9) * 2 + (2 + 1)
    );
}

#[test]
fn reading_a_range_touches_no_frame() {
    let mut bytes = build(Codec::Zstd, &numbered(0..500), SMALL_BLOCK)
        .as_bytes()
        .to_vec();
    let l = layout(&bytes);
    for byte in &mut bytes[..l.table] {
        *byte ^= 0xFF;
    }
    let view = RunView::open(&bytes).unwrap();
    let range = view.key_range().unwrap().unwrap();
    assert_eq!(range.min, b"key:00000");
    assert_eq!(range.max, b"key:00499");
}

#[test]
fn a_minimum_key_differing_from_the_first_record_is_rejected() {
    for (name, damage) in [
        (
            "lowered",
            (|b: &mut [u8], at: usize| b[at] -= 1) as fn(&mut [u8], usize),
        ),
        ("raised within the first block", |b: &mut [u8], at| {
            b[at + 8] += 1
        }),
    ] {
        let mut bytes = build(Codec::Zstd, &numbered(0..500), SMALL_BLOCK)
            .as_bytes()
            .to_vec();
        let at = layout(&bytes).keys;
        damage(&mut bytes, at);
        let l = layout(&bytes);
        let sum = crc32fast::hash(
            &[
                &bytes[l.footer + 24..l.footer + 32],
                &bytes[l.table..l.footer],
            ]
            .concat(),
        );
        put_u32(&mut bytes, l.footer + 36, sum);
        assert_eq!(
            kind_of(Run::new(bytes).unwrap_err()),
            RunCorruption::InvalidKeyRange,
            "{name}"
        );
    }
}

#[test]
fn a_minimum_above_the_first_blocks_last_key_is_rejected_on_open() {
    let mut bytes = build(Codec::Zstd, &numbered(0..500), SMALL_BLOCK)
        .as_bytes()
        .to_vec();
    let at = layout(&bytes).keys;
    bytes[at] = 0xFF;
    let error = RunView::open(&bytes).unwrap_err();
    assert_eq!(kind_of(error), RunCorruption::InvalidKeyRange);
    assert_eq!(error.offset, at);
}

#[test]
fn malformed_minimum_key_lengths_are_rejected_on_open() {
    let original = build(Codec::Zstd, &numbered(0..500), SMALL_BLOCK)
        .as_bytes()
        .to_vec();
    let l = layout(&original);
    let key_area = (l.footer - l.keys) as u32;
    for (name, value, kind) in [
        (
            "past the key area",
            key_area + 1,
            RunCorruption::InvalidFooter,
        ),
        (
            "over the key limit",
            MAX_KEY_LEN as u32 + 1,
            RunCorruption::InvalidFooter,
        ),
        ("overflow", u32::MAX, RunCorruption::InvalidFooter),
        ("past the first block key", 19, RunCorruption::InvalidIndex),
    ] {
        let mut bytes = original.clone();
        put_u32(&mut bytes, l.footer + 20, value);
        let error = RunView::open(&bytes).unwrap_err();
        assert_eq!(kind_of(error), kind, "{name}");
        assert_eq!(kind_of(Run::new(bytes).unwrap_err()), kind, "{name}");
    }
}

#[test]
fn a_minimum_key_over_the_limit_is_rejected_even_inside_a_large_key_area() {
    // One block per record, so the key area outgrows the key length limit.
    let mut bytes = build(Codec::None, &numbered(0..24000), 1)
        .as_bytes()
        .to_vec();
    let l = layout(&bytes);
    assert!(l.footer - l.keys > MAX_KEY_LEN);
    put_u32(&mut bytes, l.footer + 20, MAX_KEY_LEN as u32 + 1);
    assert_eq!(
        kind_of(RunView::open(&bytes).unwrap_err()),
        RunCorruption::InvalidFooter
    );
}

#[test]
fn a_shortened_minimum_key_is_rejected() {
    let original = build(Codec::Zstd, &numbered(0..500), SMALL_BLOCK)
        .as_bytes()
        .to_vec();
    let l = layout(&original);
    let mut bytes = original.clone();
    put_u32(&mut bytes, l.footer + 20, 4);
    assert!(Run::new(bytes).is_err());
}

#[test]
fn an_empty_run_with_a_stored_minimum_is_rejected() {
    let mut bytes = build(Codec::Zstd, &[], SMALL_BLOCK).as_bytes().to_vec();
    put_u32(&mut bytes, 20, 1);
    let error = RunView::open(&bytes).unwrap_err();
    assert_eq!(kind_of(error), RunCorruption::InvalidFooter);
}

#[test]
fn empty_and_inverted_range_seeks_decode_nothing() {
    let run = build(Codec::Zstd, &numbered(100..200), SMALL_BLOCK);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    for (start, end) in [
        (&b"key:00150"[..], Bound::Excluded(&b"key:00150"[..])),
        (&b"key:00160"[..], Bound::Excluded(&b"key:00140"[..])),
        (&b"key:00160"[..], Bound::Included(&b"key:00140"[..])),
    ] {
        cursor.seek_range(start, end).unwrap();
        assert_eq!(cursor.next_record().unwrap(), None);
    }
    assert_eq!(workspace.blocks_loaded(), 0);
}

fn three_disjoint() -> Vec<Run<Vec<u8>>> {
    vec![
        build(Codec::None, &numbered(0..300), SMALL_BLOCK),
        build(Codec::Zstd, &numbered(300..600), SMALL_BLOCK),
        build(Codec::Zstd, &numbered(600..900), SMALL_BLOCK),
    ]
}

fn views(runs: &[Run<Vec<u8>>]) -> Vec<RunView<'_>> {
    runs.iter().map(Run::view).collect()
}

#[test]
fn a_seek_waits_to_decode_runs_above_the_target() {
    let runs = three_disjoint();
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(runs.iter().map(Run::view), &mut workspace);
    cursor.seek(b"key:00450").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 451);
    assert_eq!(
        workspace.blocks_loaded(),
        1,
        "only the run holding the target"
    );
}

#[test]
fn a_merge_decodes_each_disjoint_run_only_when_it_reaches_it() {
    let runs = three_disjoint();
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(runs.iter().map(Run::view), &mut workspace);
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 1);
    for seq in 2..=300 {
        assert_eq!(cursor.next_record().unwrap().unwrap().seq, seq);
    }
    let loaded_first_run = runs[0].block_count() as u64;
    assert_eq!(workspace.blocks_loaded(), loaded_first_run);
}

#[test]
fn a_seek_below_every_run_decodes_nothing_until_read() {
    let runs = three_disjoint();
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::new(runs.iter().map(Run::view), &mut workspace);
    cursor.seek(b"a").unwrap();
    assert_eq!(workspace.blocks_loaded(), 0);
}

#[test]
fn a_conflict_with_a_waiting_run_is_still_detected() {
    let a = build(
        Codec::Zstd,
        &[put(b"a", 1, b"a"), put(b"m", 5, b"one")],
        SMALL_BLOCK,
    );
    let b = build(Codec::Zstd, &[put(b"m", 5, b"two")], SMALL_BLOCK);
    let views = [a.view(), b.view()];
    let set = RunSet::new(&views);
    let mut workspace = LogicalWorkspace::new();
    let mut cursor = set.cursor(&mut workspace);
    assert_eq!(cursor.next_record().unwrap().unwrap().key, b"a");
    assert!(matches!(
        cursor.next_record(),
        Err(ReadError::ConflictingCopies(_))
    ));
}

fn prefix_scan(runs: &[Run<Vec<u8>>], prefix: &[u8]) -> (Vec<Vec<u8>>, u64) {
    let views = views(runs);
    let mut workspace = LogicalWorkspace::new();
    let mut cursor = RunSet::new(&views).cursor(&mut workspace);
    cursor.seek_prefix(prefix, None).unwrap();
    let found = rest(&mut cursor).unwrap();
    (found, workspace.blocks_loaded())
}

#[test]
fn a_prefix_scan_decodes_only_runs_its_interval_can_touch() {
    let runs = three_disjoint();
    let (found, blocks) = prefix_scan(&runs, b"key:0035");
    assert_eq!(found.len(), 10);
    assert_eq!(blocks, 1, "the runs below and above are not decoded");
    let (found, blocks) = prefix_scan(&runs, b"nothing");
    assert_eq!((found.len(), blocks), (0, 0), "above every run");
    let (found, blocks) = prefix_scan(&runs, b"a");
    assert_eq!((found.len(), blocks), (0, 0), "below every run");
}

#[test]
fn a_prefix_ending_at_a_run_boundary_covers_both_runs() {
    let runs = three_disjoint();
    let (found, _) = prefix_scan(&runs, b"key:0029");
    assert_eq!(found.len(), 10);
    let (found, _) = prefix_scan(&runs, b"key:0030");
    assert_eq!(found.len(), 10);
    let (found, blocks) = prefix_scan(&runs, b"key:00299");
    assert_eq!((found, blocks), (vec![b"key:00299".to_vec()], 1));
    let (found, blocks) = prefix_scan(&runs, b"key:00300");
    assert_eq!((found, blocks), (vec![b"key:00300".to_vec()], 1));
    let (found, _) = prefix_scan(&runs, b"key:");
    assert_eq!(found.len(), 900, "a prefix spanning every run");
}

#[test]
fn prefixes_of_0xff_bytes_and_binary_ranges_prune_correctly() {
    let low = build(
        Codec::Zstd,
        &[put(&[0x00], 1, b"a"), put(&[0x00, 0xFF], 1, b"b")],
        SMALL_BLOCK,
    );
    let high = build(
        Codec::Zstd,
        &[
            put(&[0xFF], 1, b"c"),
            put(&[0xFF, 0x00], 1, b"d"),
            put(&[0xFF, 0xFF], 1, b"e"),
        ],
        SMALL_BLOCK,
    );
    let runs = vec![low, high];
    assert_eq!(prefix_scan(&runs, &[]).0.len(), 5);
    assert_eq!(prefix_scan(&runs, &[0xFF]).0.len(), 3);
    assert_eq!(prefix_scan(&runs, &[0xFF, 0xFF]).0.len(), 1);
    assert_eq!(prefix_scan(&runs, &[0xFF, 0xFF, 0xFF]), (Vec::new(), 0));
    assert_eq!(prefix_scan(&runs, &[0x00]).0.len(), 2);
    let (found, blocks) = prefix_scan(&runs, &[0xFE]);
    assert_eq!((found.len(), blocks), (0, 0), "between the two runs");
    assert_eq!(
        prefix_scan(&runs, &vec![0xFF; MAX_KEY_LEN + 1]),
        (Vec::new(), 0)
    );
}

fn damaged(run: &Run<Vec<u8>>, frame: usize) -> Vec<u8> {
    let mut bytes = run.as_bytes().to_vec();
    let at = layout(&bytes).table + frame * 8;
    let start = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let _ = layout(&bytes).first_frame_payload;
    bytes[start + 12] ^= 0xFF;
    bytes
}

/// A range check trusts validated metadata, so a read the range rules out
/// never reaches the damaged frame and cannot report it. A read that needs
/// the run still fails.
#[test]
fn a_damaged_run_is_reported_only_by_reads_its_range_admits() {
    let run = build(Codec::Zstd, &numbered(100..700), SMALL_BLOCK);
    let bytes = damaged(&run, 0);
    let bad = RunView::open(&bytes).unwrap();
    let views = [bad];
    let set = RunSet::new(&views);
    let mut workspace = LogicalWorkspace::new();

    assert_eq!(
        set.get(b"key:00099", &mut workspace).unwrap(),
        None,
        "below"
    );
    assert_eq!(set.get(b"z", &mut workspace).unwrap(), None, "above");
    assert!(matches!(
        set.get(b"key:00100", &mut workspace),
        Err(ReadError::Corrupt(_))
    ));

    let mut cursor = set.cursor(&mut workspace);
    cursor.seek_prefix(b"a", None).unwrap();
    assert_eq!(
        cursor.next_record().unwrap(),
        None,
        "a prefix below the range"
    );
    cursor.seek_prefix(b"z", None).unwrap();
    assert_eq!(
        cursor.next_record().unwrap(),
        None,
        "a prefix above the range"
    );
    cursor.seek_prefix(b"key:001", None).unwrap();
    assert!(matches!(cursor.next_record(), Err(ReadError::Corrupt(_))));
}

#[test]
fn a_waiting_damaged_run_fails_when_the_merge_reaches_it() {
    let good = build(Codec::Zstd, &numbered(0..100), SMALL_BLOCK);
    let bad_run = build(Codec::Zstd, &numbered(100..200), SMALL_BLOCK);
    let bytes = damaged(&bad_run, 0);
    let views = [good.view(), RunView::open(&bytes).unwrap()];
    let set = RunSet::new(&views);
    let mut workspace = LogicalWorkspace::new();
    let mut cursor = set.cursor(&mut workspace);
    for _ in 0..100 {
        cursor.next_record().unwrap().unwrap();
    }
    assert!(matches!(cursor.next_record(), Err(ReadError::Corrupt(_))));
    assert!(cursor.next_record().is_err(), "the failure persists");
    cursor.seek(b"key:00000").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 1);
}

#[test]
fn a_seek_after_a_read_can_rewind_to_a_waiting_position() {
    let runs = three_disjoint();
    let views = views(&runs);
    let mut workspace = LogicalWorkspace::new();
    let mut cursor = RunSet::new(&views).cursor(&mut workspace);
    assert_eq!(rest(&mut cursor).unwrap().len(), 900);
    cursor.seek(b"a").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 1);
    cursor.seek(b"key:00150").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 151);
    cursor.seek(b"key:00000").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().seq, 1);
}
