//! Seeking over runs: the blocks a cursor loads, and how damage fails a read
//! until a later seek succeeds. Seek results over generated runs
//! are the model's, in `model.rs`.
//!
//! Every collecting loop has an explicit bound, so a cursor that stops
//! advancing fails an assertion instead of exhausting memory. Blocks are kept
//! small so most operations cross them.

use std::ops::Bound;

use super::format::{frame_ranges, reseal};
use super::*;
use crate::run::{CorruptRun, ReadWorkspace, RunCorruption, RunCursor, RunView};
const CODECS: [Codec; 2] = [Codec::None, Codec::Zstd];
const RECORD_BOUND: usize = 200_000;
/// Bounds retained bytes too, since keys can be 64 KiB long.
const RETAINED_BOUND: usize = 64 << 20;
/// More than one restart interval of small records, and few enough that 100
/// of them take several blocks.
const SMALL_BLOCK: usize = 512;

fn rec(key: &[u8], value: Option<&[u8]>) -> Owned {
    (key.to_vec(), value.map(<[u8]>::to_vec))
}

fn rest(cursor: &mut RunCursor<'_>) -> Result<Vec<Owned>, CorruptRun> {
    let mut records = Vec::new();
    let mut retained = 0;
    while let Some(record) = cursor.next_record()? {
        retained += record.key.len();
        records.push(owned_record(record));
        assert!(
            records.len() <= RECORD_BOUND && retained <= RETAINED_BOUND,
            "cursor did not terminate"
        );
    }
    Ok(records)
}

#[test]
fn traversal_loads_each_block_once() {
    let records = numbered(0..300);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let blocks = run.block_count() as u64;
        let mut workspace = ReadWorkspace::new();

        let mut cursor = run.cursor(&mut workspace);
        assert_eq!(rest(&mut cursor).unwrap().len(), records.len());
        assert_eq!(workspace.blocks_loaded(), blocks);

        let before = workspace.blocks_loaded();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek(&records[0].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap().len(), records.len());
        assert_eq!(workspace.blocks_loaded() - before, blocks, "seek shares it");
    }
}

#[test]
fn seeks_load_only_blocks_they_need() {
    let records = numbered(0..300);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let view = run.view();
        let index = |key: &[u8]| view.locate(key).unwrap().unwrap();
        // The first key of the first block with an interior record to spare.
        let block = index(&records[100].0);
        let first = records.iter().position(|r| index(&r.0) == block).unwrap();

        let mut workspace = ReadWorkspace::new();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek(b"z").unwrap();
        assert_eq!(cursor.next_record().unwrap(), None);
        assert_eq!(workspace.blocks_loaded(), 0, "beyond the last key");

        let mut cursor = run.cursor(&mut workspace);
        cursor.seek(&records[first].0).unwrap();
        cursor.seek(&records[first + 2].0).unwrap();
        let found = owned_record(cursor.next_record().unwrap().unwrap());
        assert_eq!(found, records[first + 2]);
        cursor.seek(&records[first + 1].0).unwrap();
        let found = owned_record(cursor.next_record().unwrap().unwrap());
        assert_eq!(found, records[first + 1]);
        assert_eq!(workspace.blocks_loaded(), 1, "reseeks within the block");

        // A fresh cursor shares no decoded state with the previous query.
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek(&records[first].0).unwrap();
        assert_eq!(workspace.blocks_loaded(), 2);
    }
}

#[test]
fn prefix_scans_stop_without_loading_later_blocks() {
    let records = numbered(0..300);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let view = run.view();
        let index = |key: &[u8]| view.locate(key).unwrap().unwrap();
        // A block whose last key and the next one differ in their last byte
        // alone, so that no shorter separator fits between them.
        let ends = |i: &usize| index(&records[*i].0) != index(&records[*i + 1].0);
        let last = (100..299).filter(ends).find(|i| i % 10 != 9).unwrap();
        let block = index(&records[last].0);
        let interior = records.iter().position(|r| index(&r.0) == block).unwrap() + 1;

        let mut workspace = ReadWorkspace::new();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek_prefix(&records[interior].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[interior..=interior]);
        assert_eq!(workspace.blocks_loaded(), 1, "ends inside its block");

        // The last key of a block ends its prefix there, and finding that out
        // takes the next block's first record.
        let before = workspace.blocks_loaded();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek_prefix(&records[last].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[last..=last]);
        assert_eq!(workspace.blocks_loaded() - before, 2, "one more to end");

        // Once ended, further calls neither return records nor load blocks.
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek_prefix(&records[interior].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[interior..=interior]);
        for _ in 0..4 {
            assert_eq!(cursor.next_record().unwrap(), None);
        }
        let loaded = workspace.blocks_loaded();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek_prefix(&records[interior].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[interior..=interior]);
        for _ in 0..4 {
            assert_eq!(cursor.next_record().unwrap(), None);
        }
        assert_eq!(workspace.blocks_loaded() - loaded, 1, "the end is free");
    }
}

#[test]
fn a_walk_parses_each_block_header_once() {
    let records = numbered(0..300);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut workspace = ReadWorkspace::new();
        let opened = crate::block::block_view_opens();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek(&records[0].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records);
        let blocks = workspace.blocks_loaded() as usize;
        assert!(blocks > 1, "the walk crosses blocks");
        assert_eq!(crate::block::block_view_opens() - opened, blocks);
    }
}

/// Damage to the frame at these offsets, and what a read that needs it says.
type Damage = (fn(&mut [u8], Range<usize>), RunCorruption);

const DAMAGE: [Damage; 3] = [
    (
        |bytes, frame| bytes[frame.end - 1] ^= 0xFF,
        RunCorruption::ChecksumMismatch,
    ),
    // Stored bytes that do not decode, under a checksum that holds.
    (
        |bytes, frame| {
            bytes[(frame.start + frame.end) / 2..frame.end].fill(0xFF);
            reseal(bytes);
        },
        RunCorruption::CorruptPayload,
    ),
    (
        |bytes, frame| bytes[frame.start] |= 3,
        RunCorruption::UnsupportedCodec,
    ),
];

/// A failed decode may have overwritten the block the workspace held, so a
/// later seek must not find that one there.
#[test]
fn damage_fails_each_read_that_needs_it_until_a_seek_elsewhere() {
    let records = numbered(0..300);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    let clean = run.as_bytes();
    let block = |i: usize| run.view().locate(&records[i].0).unwrap().unwrap();
    let bad = (0..300).find(|&i| block(i) == 1).unwrap();
    let after = (0..300).find(|&i| block(i) == 2).unwrap();
    for (damage, kind) in DAMAGE {
        let mut bytes = clean.clone();
        let (start, end) = frame_ranges(&bytes)[1];
        damage(&mut bytes, start..end);
        let view = RunView::open(&bytes).unwrap();
        let expected = CorruptRun {
            offset: start,
            kind,
        };
        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        for record in &records[..bad] {
            let found = cursor.next_record().unwrap().unwrap();
            assert_eq!(owned_record(found), *record);
        }
        for _ in 0..2 {
            assert_eq!(cursor.peek(), Err(expected));
            assert_eq!(cursor.next_record(), Err(expected));
        }
        for good in [0, bad - 1, after] {
            cursor.seek(&records[good].0).unwrap();
            let found = cursor.next_record().unwrap().unwrap();
            assert_eq!(owned_record(found), records[good]);
            assert_eq!(cursor.seek(&records[bad + 1].0), Err(expected));
            assert_eq!(cursor.next_record(), Err(expected));
            assert_eq!(cursor.seek_prefix(&records[bad + 1].0), Err(expected));
            assert_eq!(cursor.next_record(), Err(expected));
        }
    }
}

#[test]
fn an_oversized_prefix_discards_a_peeked_record() {
    let records = numbered(0..10);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    assert_eq!(owned_record(cursor.peek().unwrap().unwrap()), records[0]);
    cursor
        .seek_prefix(&vec![b'k'; crate::block::MAX_KEY_LEN + 1])
        .unwrap();
    assert_eq!(cursor.peek().unwrap(), None);
    assert_eq!(cursor.next_record().unwrap(), None);
}

#[test]
fn seeking_to_the_first_key_reuses_a_first_block_already_held() {
    let records = numbered(0..100);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    assert_eq!(
        owned_record(cursor.next_record().unwrap().unwrap()),
        records[0]
    );
    cursor.seek(&records[0].0).unwrap();
    assert_eq!(
        owned_record(cursor.next_record().unwrap().unwrap()),
        records[0]
    );
    assert_eq!(workspace.blocks_loaded(), 1);
}

#[test]
fn a_shortened_separator_finishes_a_scan_even_in_a_gap() {
    for codec in CODECS {
        let records = [
            rec(b"aa/0", Some(b"a")),
            rec(b"aa/1", Some(b"b")),
            rec(b"ac/0", Some(b"c")),
        ];
        let run = build(codec, &records, 1);
        assert_eq!(run.separator(1).unwrap(), b"ab");
        let mut ws = ReadWorkspace::new();
        let mut cursor = run.cursor(&mut ws);
        cursor.seek_prefix(b"aa").unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[..2]);
        assert_eq!(ws.blocks_loaded(), 2);

        let mut cursor = run.cursor(&mut ws);
        cursor.seek_prefix(b"aa/z").unwrap();
        assert_eq!(cursor.next_record().unwrap(), None);
        assert_eq!(ws.blocks_loaded(), 3);

        for end in [Bound::Excluded(&b"ab"[..]), Bound::Included(b"aa/1")] {
            let before = ws.blocks_loaded();
            let mut cursor = run.cursor(&mut ws);
            cursor.seek_range(b"aa/1", end).unwrap();
            assert_eq!(rest(&mut cursor).unwrap(), records[1..2]);
            assert_eq!(ws.blocks_loaded() - before, 1);
        }
    }
}

#[test]
fn an_equal_separator_finishes_an_inclusive_range_but_can_extend_a_prefix() {
    let records = [rec(b"a", Some(b"new")), rec(b"ab", Some(b"extension"))];
    let run = build(Codec::Zstd, &records, 1);
    let mut ws = ReadWorkspace::new();
    let mut c = run.cursor(&mut ws);
    c.seek_range(b"", Bound::Included(b"a")).unwrap();
    assert_eq!(rest(&mut c).unwrap(), records[..1]);
    assert_eq!(ws.blocks_loaded(), 1);
    let mut c = run.cursor(&mut ws);
    c.seek_prefix(b"a").unwrap();
    assert_eq!(rest(&mut c).unwrap(), records);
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
