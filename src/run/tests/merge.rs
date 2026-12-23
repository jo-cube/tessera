//! The blocks a merge decodes, and its errors. The records it yields are the picture model's
//! subject, in `src/engine/catalog/tests/pictures.rs`.

use super::*;
use crate::run::{MergeWorkspace, RunCorruption};
use std::ops::Bound;

const SMALL_BLOCK: usize = 512;

/// Reads everything `cursor` has left and returns how many records it had.
fn drain(cursor: &mut MergeCursor<'_>) -> usize {
    (0..).take_while(|_| cursor.advance().unwrap()).count()
}

/// Three runs over adjacent parts of 900 keys, and how a merge can take them:
/// as one group or as a group each.
fn disjoint() -> (Runs, [Vec<Range<usize>>; 2]) {
    let runs = [Codec::None, Codec::Zstd, Codec::Zstd]
        .into_iter()
        .zip([0..300, 300..600, 600..900])
        .map(|(codec, keys)| build(codec, &numbered(keys), SMALL_BLOCK))
        .collect();
    let whole = std::iter::once(0..3).collect();
    (Runs(runs), [whole, vec![0..1, 1..2, 2..3]])
}

/// Three runs that each hold every third of 900 keys.
fn interleaved() -> Runs {
    let mut inputs = vec![Vec::new(); 3];
    for (i, record) in numbered(0..900).into_iter().enumerate() {
        inputs[i % 3].push(record);
    }
    let codecs = [Codec::None, Codec::Zstd, Codec::Zstd];
    let runs = codecs.into_iter().zip(&inputs);
    Runs(
        runs.map(|(codec, records)| build(codec, records, SMALL_BLOCK))
            .collect(),
    )
}

#[test]
fn a_full_merge_loads_each_block_once_into_buffers_it_keeps() {
    let runs = interleaved();
    let blocks: u64 = runs.0.iter().map(|run| run.block_count() as u64).sum();
    let mut workspace = MergeWorkspace::new();
    assert_eq!(workspace.capacity(), 0);
    let mut retained = 0;
    for pass in 1..=2 {
        assert_eq!(
            drain(&mut runs.merge([0..1, 1..2, 2..3], &mut workspace)),
            900
        );
        assert_eq!(workspace.blocks_loaded(), pass * blocks);
        if pass == 2 {
            assert_eq!(workspace.capacity(), retained);
        }
        retained = workspace.capacity();
        assert!(retained >= SMALL_BLOCK);
    }
}

#[test]
fn a_seek_decodes_a_block_only_in_runs_that_reach_across_the_target() {
    let mut workspace = MergeWorkspace::new();
    let runs = interleaved();
    let mut cursor = runs.merge([0..1, 1..2, 2..3], &mut workspace);
    cursor
        .seek_range(b"key:00450", Bound::Unbounded, None)
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), 3);

    let (runs, groupings) = disjoint();
    for groups in groupings {
        for (target, blocks) in [(&b"a"[..], 0), (b"key:00450", 1), (b"z", 0)] {
            let mut workspace = MergeWorkspace::new();
            let mut cursor = runs.merge(groups.clone(), &mut workspace);
            cursor.seek_range(target, Bound::Unbounded, None).unwrap();
            assert_eq!(workspace.blocks_loaded(), blocks, "{target:?}");
        }
    }
}

#[test]
fn a_merge_decodes_a_run_only_when_it_reaches_it() {
    let (runs, groupings) = disjoint();
    for groups in groupings {
        let mut workspace = MergeWorkspace::new();
        let mut cursor = runs.merge(groups, &mut workspace);
        for _ in 0..300 {
            assert!(cursor.advance().unwrap());
        }
        assert_eq!(cursor.current_key().unwrap().0, b"key:00299");
        let first = runs.0[0].block_count() as u64;
        assert_eq!(workspace.blocks_loaded(), first);
    }
}

#[test]
fn a_prefix_scan_decodes_only_runs_its_interval_can_touch() {
    let (runs, groupings) = disjoint();
    let middle = runs.0[1].view();
    let block = |key: &[u8]| middle.locate(key).unwrap().unwrap();
    let ten = 1 + block(b"key:00359") - block(b"key:00350");
    for groups in groupings {
        for (prefix, records, blocks) in [
            (&b"key:0035"[..], 10, ten),
            (b"key:00299", 1, 1),
            (b"key:00300", 1, 1),
            (b"a", 0, 0),
            (b"nothing", 0, 0),
        ] {
            let mut workspace = MergeWorkspace::new();
            let mut cursor = runs.merge(groups.clone(), &mut workspace);
            cursor.seek_prefix(prefix, None).unwrap();
            assert_eq!(drain(&mut cursor), records, "{prefix:?}");
            assert_eq!(workspace.blocks_loaded(), blocks as u64, "{prefix:?}");
        }
    }
}

/// A merge cannot order what it cannot read.
#[test]
fn a_merge_repeats_an_error_until_it_is_positioned_again() {
    let mut runs = interleaved();
    runs.0[1] = runs.0[1].damaged_at(runs.0[1].frame_bytes() / 2);
    let mut workspace = MergeWorkspace::new();
    let mut cursor = runs.merge([0..1, 1..2, 2..3], &mut workspace);
    let read = (0..).take_while(|_| cursor.advance().is_ok()).count();
    assert!(0 < read && read < 900, "{read}");
    let error = cursor.advance().unwrap_err();
    assert_eq!(error.kind, RunCorruption::ChecksumMismatch);
    assert_eq!(cursor.advance(), Err(error));
    cursor.seek_range(b"", Bound::Unbounded, None).unwrap();
    assert_eq!(cursor.advance(), Ok(true));
}
