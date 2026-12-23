//! How a run stores its smallest key and what it accepts as one. The model
//! in `model.rs` checks key ranges over generated runs.

use std::ops::Bound;

use super::*;
use crate::run::{ReadWorkspace, RunCorruption, RunView};

const FOOTER: usize = 48;
const SMALL_BLOCK: usize = 512;

/// The byte offsets of a finished run's parts.
struct Layout {
    table: usize,
    keys: usize,
    footer: usize,
    min_len: usize,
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
    assert_eq!(Run::recover(run.as_bytes()).unwrap().key_range(), None);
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
            kind_of(Run::recover(bytes).unwrap_err()),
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
        assert_eq!(kind_of(Run::recover(bytes).unwrap_err()), kind, "{name}");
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
    assert!(Run::recover(bytes).is_err());
}

#[test]
fn an_empty_run_with_a_stored_minimum_is_rejected() {
    let mut bytes = build(Codec::Zstd, &[], SMALL_BLOCK).as_bytes();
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
