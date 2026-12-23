//! Seeking over runs: the blocks a cursor loads, and how a damaged frame
//! fails a seek until a later one succeeds. Seek results over generated runs
//! are the model's, in `model.rs`.
//!
//! Every collecting loop has an explicit bound, so a cursor that stops
//! advancing fails an assertion instead of exhausting memory. Blocks are kept
//! small so most operations cross them.

use crate::block::{Record, Value};
use crate::run::{
    Codec, CorruptRun, ReadWorkspace, Run, RunBuilder, RunCorruption, RunCursor, RunView,
};

type Owned = (Vec<u8>, u64, Option<Vec<u8>>);

const CODECS: [Codec; 2] = [Codec::None, Codec::Zstd];
const COMPRESSED: [Codec; 1] = [Codec::Zstd];
const RECORD_BOUND: usize = 200_000;
/// Bounds retained bytes too, since keys can be 64 KiB long.
const RETAINED_BOUND: usize = 64 << 20;
/// About 30 small records, which is more than one restart interval.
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

fn rest(cursor: &mut RunCursor<'_>) -> Result<Vec<Owned>, CorruptRun> {
    let mut records = Vec::new();
    let mut retained = 0;
    while let Some(record) = cursor.next_record()? {
        retained += record.key.len();
        records.push(owned(record));
        assert!(
            records.len() <= RECORD_BOUND && retained <= RETAINED_BOUND,
            "cursor did not terminate"
        );
    }
    Ok(records)
}

/// Keys `key:0000` upward, enough for several small blocks.
fn numbered(count: usize) -> Vec<Owned> {
    (0..count)
        .map(|i| {
            rec(
                format!("key:{i:04}").as_bytes(),
                i as u64 + 1,
                Some(b"value"),
            )
        })
        .collect()
}

#[test]
fn traversal_loads_each_block_once() {
    let records = numbered(300);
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
    let records = numbered(300);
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
        let found = owned(cursor.next_record().unwrap().unwrap());
        assert_eq!(found, records[first + 2]);
        cursor.seek(&records[first + 1].0).unwrap();
        let found = owned(cursor.next_record().unwrap().unwrap());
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
    let records = numbered(300);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let view = run.view();
        let index = |key: &[u8]| view.locate(key).unwrap().unwrap();
        let block = index(&records[100].0);
        let interior = records.iter().position(|r| index(&r.0) == block).unwrap() + 1;

        let mut workspace = ReadWorkspace::new();
        let mut cursor = run.cursor(&mut workspace);
        cursor.seek_prefix(&records[interior].0).unwrap();
        assert_eq!(rest(&mut cursor).unwrap(), records[interior..=interior]);
        assert_eq!(workspace.blocks_loaded(), 1, "ends inside its block");

        // The last key of a block ends its prefix there, and finding that out
        // takes the next block's first record.
        let last = records.iter().rposition(|r| index(&r.0) == block).unwrap();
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
    let records = numbered(300);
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

fn frame_starts(bytes: &[u8]) -> Vec<usize> {
    let footer = bytes.len() - 48;
    let table = u64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    let count = u32::from_le_bytes(bytes[footer + 16..footer + 20].try_into().unwrap()) as usize;
    (0..count)
        .map(|i| {
            let at = table + i * 8;
            u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
        })
        .collect()
}

#[test]
fn a_corrupt_frame_fails_a_seek_until_a_later_seek_succeeds() {
    let records = numbered(300);
    for codec in COMPRESSED {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut bytes = run.as_bytes().to_vec();
        let starts = frame_starts(&bytes);
        bytes[starts[1] + 12] ^= 0xFF;
        let view = RunView::open(&bytes).unwrap();
        let in_bad_block = records
            .iter()
            .find(|r| view.locate(&r.0).unwrap() == Some(1))
            .unwrap()
            .0
            .clone();
        let expected = CorruptRun {
            offset: starts[1],
            kind: RunCorruption::ChecksumMismatch,
        };

        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        assert_eq!(cursor.seek(&in_bad_block), Err(expected));
        assert_eq!(cursor.next_record(), Err(expected));
        assert_eq!(cursor.next_record(), Err(expected), "the failure persists");
        assert_eq!(cursor.seek_prefix(&in_bad_block), Err(expected));
        assert_eq!(cursor.next_record(), Err(expected));

        cursor.seek(&records[0].0).unwrap();
        assert_eq!(owned(cursor.next_record().unwrap().unwrap()), records[0]);
    }
}

/// A checksum can pass while the payload still fails to decode, and a failed
/// decode may have overwritten the block the workspace was holding.
#[test]
fn a_failed_decode_forgets_the_block_it_overwrote() {
    let records = numbered(300);
    for codec in COMPRESSED {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut bytes = run.as_bytes().to_vec();
        let starts = frame_starts(&bytes);
        let (start, end) = (starts[1], starts[2]);
        let stored = &mut bytes[start + 12..end];
        let middle = stored.len() / 2;
        stored[middle..].fill(0xFF);
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&bytes[start..start + 8]);
        hasher.update(&bytes[start + 12..end]);
        let checksum = hasher.finalize().to_le_bytes();
        bytes[start + 8..start + 12].copy_from_slice(&checksum);

        let view = RunView::open(&bytes).unwrap();
        let in_block = |block| {
            records
                .iter()
                .position(|r| view.locate(&r.0).unwrap() == Some(block))
                .unwrap()
        };
        let good = in_block(0);
        let bad = in_block(1);

        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        cursor.seek(&records[good].0).unwrap();
        assert!(cursor.seek(&records[bad].0).is_err());
        cursor.seek(&records[good].0).unwrap();
        assert_eq!(owned(cursor.next_record().unwrap().unwrap()), records[good]);
    }
}

#[test]
fn iteration_stops_at_a_corrupt_frame_it_crosses_into() {
    let records = numbered(300);
    for codec in COMPRESSED {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut bytes = run.as_bytes().to_vec();
        let starts = frame_starts(&bytes);
        bytes[starts[2] + 12] ^= 0xFF;
        let view = RunView::open(&bytes).unwrap();
        let expected = CorruptRun {
            offset: starts[2],
            kind: RunCorruption::ChecksumMismatch,
        };
        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        cursor.seek_prefix(b"key:").unwrap();
        let mut seen = Vec::new();
        let error = loop {
            match cursor.next_record() {
                Ok(Some(record)) => seen.push(owned(record)),
                Ok(None) => panic!("the scan must reach the corrupt frame"),
                Err(error) => break error,
            }
            assert!(seen.len() <= RECORD_BOUND);
        };
        assert_eq!(error, expected);
        assert_eq!(seen, records[..seen.len()]);
        assert_eq!(cursor.next_record(), Err(expected));
    }
}

#[test]
fn an_unknown_codec_fails_a_seek_in_any_run() {
    let records = numbered(100);
    for codec in CODECS {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut bytes = run.as_bytes().to_vec();
        let starts = frame_starts(&bytes);
        bytes[starts[0]] = (bytes[starts[0]] & !3) | 3;
        let view = RunView::open(&bytes).unwrap();
        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        let expected = CorruptRun {
            offset: starts[0],
            kind: RunCorruption::UnsupportedCodec,
        };
        // A seek at the first key decodes nothing, so the read reports it.
        cursor.seek(&records[0].0).unwrap();
        assert_eq!(cursor.next_record(), Err(expected));
        // A target inside the block has to read it during the seek.
        assert_eq!(cursor.seek(&records[1].0), Err(expected));
    }
}

#[test]
fn seeks_over_damaged_bytes_never_panic_or_run_away() {
    let records = numbered(120);
    let probes: [&[u8]; 4] = [b"", b"key:0050", b"key:0119\0", b"z"];
    for codec in CODECS {
        let run = build(codec, &records, 512);
        let clean = run.as_bytes();
        for at in (0..clean.len()).step_by(11) {
            let mut bytes = clean.to_vec();
            bytes[at] ^= 0x41;
            let Ok(view) = RunView::open(&bytes) else {
                continue;
            };
            let mut workspace = ReadWorkspace::new();
            let mut cursor = view.cursor(&mut workspace);
            for probe in probes {
                if cursor.seek(probe).is_ok() {
                    let mut steps = 0;
                    while let Ok(Some(_)) = cursor.next_record() {
                        steps += 1;
                        assert!(steps <= RECORD_BOUND);
                    }
                }
                if cursor.seek_prefix(probe).is_ok() {
                    let mut steps = 0;
                    while let Ok(Some(_)) = cursor.next_record() {
                        steps += 1;
                        assert!(steps <= RECORD_BOUND);
                    }
                }
            }
        }
    }
}

#[test]
fn peek_reports_a_corrupt_frame_and_leaves_a_seek_able_to_recover() {
    let records = numbered(300);
    for codec in COMPRESSED {
        let run = build(codec, &records, SMALL_BLOCK);
        let mut bytes = run.as_bytes().to_vec();
        let starts = frame_starts(&bytes);
        bytes[starts[1] + 12] ^= 0xFF;
        let view = RunView::open(&bytes).unwrap();
        let bad = records
            .iter()
            .position(|r| view.locate(&r.0).unwrap() == Some(1))
            .unwrap();
        let mut workspace = ReadWorkspace::new();
        let mut cursor = view.cursor(&mut workspace);
        for expected in &records[..bad] {
            assert_eq!(&owned(cursor.next_record().unwrap().unwrap()), expected);
        }
        assert!(cursor.peek().is_err());
        cursor.seek(&records[0].0).unwrap();
        assert_eq!(owned(cursor.peek().unwrap().unwrap()), records[0]);
    }
}

#[test]
fn a_finished_prefix_reads_nothing_further_however_often_it_is_polled() {
    let records = numbered(300);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    assert!(run.block_count() > 2);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    cursor.seek_prefix(&records[0].0).unwrap();
    assert_eq!(owned(cursor.next_record().unwrap().unwrap()), records[0]);
    for _ in 0..2 * records.len() {
        assert_eq!(cursor.peek().unwrap(), None);
        assert_eq!(cursor.next_record().unwrap(), None);
    }
    assert_eq!(workspace.blocks_loaded(), 1);
}

#[test]
fn an_oversized_prefix_discards_a_peeked_record() {
    let records = numbered(10);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    assert_eq!(owned(cursor.peek().unwrap().unwrap()), records[0]);
    cursor
        .seek_prefix(&vec![b'k'; crate::block::MAX_KEY_LEN + 1])
        .unwrap();
    assert_eq!(cursor.peek().unwrap(), None);
    assert_eq!(cursor.next_record().unwrap(), None);
}

#[test]
fn seeking_to_the_first_key_reuses_a_first_block_already_held() {
    let records = numbered(100);
    let run = build(Codec::Zstd, &records, SMALL_BLOCK);
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    assert_eq!(owned(cursor.next_record().unwrap().unwrap()), records[0]);
    cursor.seek(&records[0].0).unwrap();
    assert_eq!(owned(cursor.next_record().unwrap().unwrap()), records[0]);
    assert_eq!(workspace.blocks_loaded(), 1);
}

#[test]
fn a_shortened_separator_finishes_a_scan_even_in_a_gap() {
    use std::ops::Bound;

    for codec in CODECS {
        let records = [
            rec(b"aa/0", 1, Some(b"a")),
            rec(b"aa/1", 1, Some(b"b")),
            rec(b"ac/0", 1, Some(b"c")),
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
fn a_fence_equal_to_an_inclusive_end_can_have_more_versions() {
    let records = [
        rec(b"a", 2, Some(b"new")),
        rec(b"a", 1, None),
        rec(b"ab", 0, Some(b"extension")),
    ];
    let run = build(Codec::Zstd, &records, 1);
    let mut ws = ReadWorkspace::new();
    let mut c = run.cursor(&mut ws);
    c.seek_range(b"", std::ops::Bound::Included(b"a")).unwrap();
    assert_eq!(rest(&mut c).unwrap(), records[..2]);
    c.seek_prefix(b"a").unwrap();
    assert_eq!(rest(&mut c).unwrap(), records);
}
