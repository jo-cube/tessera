//! Packed and contiguous runs must agree on restart searches and decoding.
//! Round trips check byte identity, shared chunk retention and exact tails.

use super::*;
use crate::block::BlockBuilder;
use crate::run::RunBuilder;
use crate::run::dictionary::SEGMENT_RAW_LEN;
use crate::test_support::{Rng, edge_keys};

#[test]
fn restart_heads_search_equal_heads_and_short_zero_padded_keys() {
    let mut keys: Vec<Vec<u8>> = (0..=12).map(|len| vec![0; len]).collect();
    keys.extend((0..=255u8).map(|byte| vec![byte]));
    keys.extend((0..512u16).map(|i| [b"samehead".as_slice(), &i.to_be_bytes()].concat()));
    keys.sort();
    keys.dedup();
    for codec in [Codec::None, Codec::Zstd] {
        let mut builder = RunBuilder::with_raw_block_target(codec, 1);
        for key in &keys {
            builder.add(key, 1, Value::Bytes(b"v")).unwrap();
        }
        let built = builder.finish();
        assert_eq!(built.block_count(), keys.len());
        let bytes = built.as_bytes().into_owned();
        let (recovered, _) = Run::recover(bytes.clone()).unwrap();
        let wrapped = Run::new(bytes.as_slice()).unwrap();
        assert_eq!(built.backing.restart_heads, recovered.backing.restart_heads);
        assert_eq!(built.backing.restart_heads, wrapped.backing.restart_heads);
        assert_eq!(recovered.as_bytes(), bytes);
        assert_eq!(
            built.backing.restart_heads.len(),
            keys.len().div_ceil(RESTART_INTERVAL)
        );
        assert_eq!(
            built.index_bytes(),
            built.view().index_len() + built.backing.restart_heads.len() * 8
        );
        let raw = RunView::open(&bytes).unwrap();
        let separators: Vec<_> = (0..raw.block_count())
            .map(|i| raw.last_key(i).unwrap().to_vec())
            .collect();
        for target in keys.iter().cloned().chain(keys.iter().map(|key| {
            let mut absent = key.clone();
            absent.push(0);
            absent
        })) {
            let at = separators.partition_point(|key| key < &target);
            let expected = (at < keys.len()).then_some(at);
            assert_eq!(raw.locate(&target).unwrap(), expected);
            for run in [&built, &recovered] {
                assert_eq!(run.view().locate(&target).unwrap(), expected);
                assert_eq!(
                    run.get(&target, &mut ReadWorkspace::new())
                        .unwrap()
                        .is_some(),
                    keys.binary_search(&target).is_ok()
                );
            }
            assert_eq!(wrapped.view().locate(&target).unwrap(), expected);
        }
    }
}

#[test]
fn persisted_filters_cannot_hide_present_keys() {
    for codec in [Codec::None, Codec::Zstd] {
        let mut builder = RunBuilder::new(codec);
        builder.add(b"key", 1, Value::Bytes(b"value")).unwrap();
        let bytes = builder.finish().as_bytes().into_owned();
        let result = Run::recover_checkpoint_in(bytes.clone(), &[0; 64], &ChunkPool::new(0));
        assert_eq!(result.unwrap_err().kind, RunCorruption::InvalidFilter);
        // Extra Bloom bits and absent filters are safe.
        for filter in [&[][..], &[255; 64][..]] {
            let (run, _) =
                Run::recover_checkpoint_in(bytes.clone(), filter, &ChunkPool::new(0)).unwrap();
            assert!(
                run.get(b"key", &mut ReadWorkspace::new())
                    .unwrap()
                    .is_some()
            );
        }
    }
}

fn build(codec: Codec) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::new(codec);
    for i in 0..9_000u32 {
        builder
            .add(
                &i.to_be_bytes(),
                u64::from(i) + 1,
                Value::Bytes(&vec![(i % 19) as u8; 1024]),
            )
            .unwrap();
    }
    builder.finish()
}
fn parts(run: &Run<Vec<u8>>) -> &Segmented {
    let RunData::Segmented(parts) = &run.backing.data else {
        panic!("expected segmented storage");
    };
    parts
}
#[test]
fn multiple_allocations_preserve_serialization_and_all_read_paths() {
    for codec in [Codec::None, Codec::Zstd] {
        let run = build(codec);
        if codec == Codec::Zstd {
            assert_eq!(parts(&run).allocations.len(), 1);
        } else {
            assert!(parts(&run).allocations.len() >= 9);
        }
        let bytes = run.as_bytes().into_owned();
        assert_eq!(bytes.len(), run.stored_len());
        let (recovered, max) = Run::recover(bytes.clone()).unwrap();
        assert_eq!(max, 9_000);
        assert_eq!(recovered.view().block_count(), run.view().block_count());
        assert_eq!(recovered.as_bytes(), bytes);
        let mut workspace = ReadWorkspace::new();
        for candidate in [&run, &recovered] {
            let mut cursor = candidate.cursor(&mut workspace);
            for i in 0..9_000u32 {
                let record = cursor.next_record().unwrap().unwrap();
                assert_eq!(record.key, i.to_be_bytes());
                assert_eq!(record.value, Value::Bytes(&vec![(i % 19) as u8; 1024]));
            }
            assert!(cursor.next_record().unwrap().is_none());
            for i in [0u32, 4_000, 4_100, 8_000, 8_999] {
                let found = candidate
                    .get(&i.to_be_bytes(), &mut workspace)
                    .unwrap()
                    .unwrap();
                assert_eq!(found.seq, u64::from(i) + 1);
                assert_eq!(found.value, Value::Bytes(&vec![(i % 19) as u8; 1024]));
            }
        }
    }
}
#[test]
fn a_segment_exactly_at_the_raw_boundary_ends_before_the_next_record() {
    let value = vec![7; SEGMENT_RAW_LEN - 29];
    let mut block = BlockBuilder::new();
    block.add(b"a", 1, Value::Bytes(&value)).unwrap();
    assert_eq!(block.encoded_len(), SEGMENT_RAW_LEN);
    for codec in [Codec::None, Codec::Zstd] {
        let mut builder = RunBuilder::new(codec);
        builder.add(b"a", 1, Value::Bytes(&value)).unwrap();
        builder.add(b"b", 2, Value::Bytes(b"next")).unwrap();
        let run = builder.finish();
        assert_eq!(run.view().block_count(), 2);
        assert_eq!(run.view().frame(0).unwrap().decoded_len, SEGMENT_RAW_LEN);
        let mut workspace = ReadWorkspace::new();
        assert_eq!(
            run.get(b"a", &mut workspace).unwrap().unwrap().value,
            Value::Bytes(&value)
        );
        assert_eq!(
            run.get(b"b", &mut workspace).unwrap().unwrap().value,
            Value::Bytes(b"next")
        );
    }
}
#[test]
fn damage_in_one_segment_leaves_other_segments_readable() {
    let run = build(Codec::Zstd);
    let view = run.view();
    let block = view.block_count() / 2;
    let middle_start = frame_offset(view.table[block]);
    let frame = view.frame(block).unwrap();
    let mut workspace = ReadWorkspace::new();
    let decoded = workspace.load(&frame).unwrap();
    let mut position = BlockPosition::new();
    let key = position
        .next_record(BlockView::open(decoded).unwrap())
        .unwrap()
        .unwrap()
        .key
        .to_vec();
    let damaged = run.damaged_at(middle_start + frame::HEADER_LEN);
    assert_eq!(
        damaged.get(&key, &mut workspace).unwrap_err().kind,
        RunCorruption::ChecksumMismatch
    );
    for i in [0u32, 8_999] {
        assert!(
            damaged
                .get(&i.to_be_bytes(), &mut workspace)
                .unwrap()
                .is_some()
        );
    }
    let mut cursor = damaged.cursor(&mut workspace);
    assert!(cursor.seek(&key).is_err());
    cursor.seek(&8_999u32.to_be_bytes()).unwrap();
    assert_eq!(
        cursor.next_record().unwrap().unwrap().key,
        8_999u32.to_be_bytes()
    );
    assert_eq!(
        Run::new(damaged.as_bytes()).unwrap_err().kind,
        RunCorruption::ChecksumMismatch
    );
}

#[test]
fn every_frame_stays_in_one_allocation_including_oversized_frames() {
    use crate::chunk::{CHUNK_BYTES, ChunkPool};
    for codec in [Codec::None, Codec::Zstd] {
        let pool = ChunkPool::new(4 * CHUNK_BYTES);
        let mut builder = RunBuilder::in_pool(codec, 1024, &pool);
        for i in 0..6000u32 {
            builder
                .add(&i.to_be_bytes(), i as u64 + 1, Value::Bytes(&[3; 1024]))
                .unwrap();
        }
        let big = vec![7; CHUNK_BYTES + 211];
        builder
            .add(&6000u32.to_be_bytes(), 6001, Value::Bytes(&big))
            .unwrap();
        let run = builder.finish();
        let storage = parts(&run);
        let contains = |bytes: &[u8]| {
            storage.allocations.iter().any(|chunk| {
                let offset = bytes
                    .as_ptr()
                    .addr()
                    .checked_sub(chunk.bytes().as_ptr().addr());
                offset.is_some_and(|offset| offset + bytes.len() <= chunk.bytes().len())
            })
        };
        let view = run.view();
        for block in 0..view.block_count() {
            let start = frame_offset(view.table[block]);
            let end = view
                .table
                .get(block + 1)
                .map_or(view.frames.len(), |&e| frame_offset(e));
            assert!(contains(view.frames.get(start..end).unwrap()));
        }
        if codec == Codec::None {
            assert!(
                storage
                    .allocations
                    .iter()
                    .any(|chunk| chunk.bytes().len() > CHUNK_BYTES)
            );
        }
        let mut workspace = ReadWorkspace::new();
        assert_eq!(
            run.get(&6000u32.to_be_bytes(), &mut workspace)
                .unwrap()
                .unwrap()
                .value,
            Value::Bytes(&big)
        );
        let bytes = run.as_bytes().into_owned();
        assert_eq!(storage.frames_len + storage.tail.len(), bytes.len());
        let (restored, _) = Run::recover_in(bytes.clone(), &pool).unwrap();
        assert_eq!(restored.as_bytes(), bytes);
    }
}

/// One record of [`bounded_views`]'s model: key, sequence and value, or
/// `None` for a tombstone.
type Version = (Vec<u8>, u64, Option<Vec<u8>>);

fn versions_of(run: &Run<Vec<u8>>, ws: &mut ReadWorkspace) -> Vec<Version> {
    let mut cursor = run.cursor(ws);
    let mut out = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        let value = match record.value {
            Value::Bytes(bytes) => Some(bytes.to_vec()),
            Value::Tombstone => None,
        };
        out.push((record.key.to_vec(), record.seq, value));
    }
    out
}

/// A bound near `keys`: none, a key, the empty key, a run of `0xff`, or a
/// key cut short, extended by a zero byte or with its last byte raised.
fn near(rng: &mut Rng, keys: &[Vec<u8>]) -> Option<Vec<u8>> {
    let mut key = keys[rng.below(keys.len())].clone();
    match rng.below(8) {
        0 => return None,
        1 => key.clear(),
        2 => key = vec![0xff; 1 + rng.below(4)],
        3 => key.truncate(rng.below(key.len() + 1)),
        4 => key.push(0),
        5 => match key.last_mut() {
            Some(last) if *last < 0xff => *last += 1,
            _ => key.push(1),
        },
        _ => {}
    }
    Some(key)
}

/// Builds runs over keys of every shape and takes bounded views of them,
/// and of views, at random bounds. Each view holds exactly the records of
/// its source within its bounds, starts and ends at real keys, and shares
/// the run's bytes; restoring its range on the whole run, as recovery does,
/// gives a run that reads exactly like the view.
fn bounded_views(seed: u64, cases: usize) {
    let mut rng = Rng(seed);
    let mut ws = ReadWorkspace::new();
    for case in 0..cases {
        let max_len = if case % 8 == 0 {
            crate::block::MAX_KEY_LEN
        } else {
            96
        };
        let count = 2 + rng.below(160);
        let keys = edge_keys(&mut rng, count, max_len);
        let target = [32, 96, 512, 4096][rng.below(4)];
        let codec = [Codec::None, Codec::Zstd][rng.below(2)];
        let mut builder = RunBuilder::with_raw_block_target(codec, target);
        let mut all = Vec::new();
        for key in &keys {
            for seq in (1..=1 + rng.below(3) as u64).rev() {
                let value = match rng.below(16) {
                    0 => None,
                    1 => Some(vec![seq as u8; 2 * target + rng.below(4 * target)]),
                    _ => Some(vec![seq as u8; rng.below(12)]),
                };
                let stored = value.as_deref().map_or(Value::Tombstone, Value::Bytes);
                builder.add(key, seq, stored).unwrap();
                all.push((key.clone(), seq, value));
            }
        }
        let run = builder.finish();
        assert_eq!(versions_of(&run, &mut ws), all);
        let mut views = vec![(run.clone(), all)];
        for _ in 0..16 {
            let (source, records) = views[rng.below(views.len())].clone();
            let (lo, hi) = (near(&mut rng, &keys), near(&mut rng, &keys));
            let within = |key: &[u8]| {
                lo.as_deref().is_none_or(|lo| key >= lo) && hi.as_deref().is_none_or(|hi| key < hi)
            };
            let expected: Vec<Version> = records.into_iter().filter(|r| within(&r.0)).collect();
            let context = format!("case {case} {codec:?} {target} {lo:?}..{hi:?}");
            let Some(view) = source
                .bounded(lo.as_deref(), hi.as_deref(), &mut ws)
                .unwrap()
            else {
                assert!(expected.is_empty(), "{context}");
                continue;
            };
            assert!(Arc::ptr_eq(&run.backing, &view.backing));
            assert_eq!(versions_of(&view, &mut ws), expected, "{context}");
            let range = view.key_range().unwrap();
            let (min, max) = (range.min.to_vec(), range.max.to_vec());
            assert_eq!(min, expected[0].0, "{context}");
            assert_eq!(max, expected.last().unwrap().0, "{context}");
            let mut restored = run.clone();
            restored.restore_slice(min.clone(), max.clone()).unwrap();
            assert_eq!(versions_of(&restored, &mut ws), expected, "{context}");
            for key in &keys {
                let newest = expected.iter().find(|r| r.0 == *key).map(|r| r.1);
                for read in [&view, &restored] {
                    let found = read.get(key, &mut ws).unwrap().map(|v| v.seq);
                    assert_eq!(found, newest, "{context} {key:?}");
                    assert_eq!(
                        read.view().get(key, &mut ws).unwrap().map(|v| v.seq),
                        newest
                    );
                    assert_eq!(read.excludes(key, &mut None), newest.is_none());
                }
            }
            let mut answered = 0;
            let order: Vec<_> = (0..keys.len()).collect();
            restored
                .view()
                .get_many(&keys, &order, &mut ws, |index, version| {
                    let newest = expected.iter().find(|r| r.0 == keys[index]).map(|r| r.1);
                    assert_eq!(version.map(|v| v.seq), newest, "{context}");
                    answered += 1;
                })
                .unwrap();
            assert_eq!(answered, keys.len());
            {
                let probe = near(&mut rng, &keys).unwrap_or_default();
                let mut cursor = view.cursor(&mut ws);
                cursor.seek(&probe).unwrap();
                let next = cursor.next_record().unwrap().map(|r| r.key.to_vec());
                let after = expected.iter().find(|r| r.0 >= probe).map(|r| r.0.clone());
                assert_eq!(next, after, "{context} seek {probe:?}");
                cursor.seek_prefix(&probe).unwrap();
                let mut prefixed = expected.iter().filter(|r| r.0.starts_with(&probe));
                while let Some(record) = cursor.next_record().unwrap() {
                    assert_eq!(record.key, prefixed.next().unwrap().0, "{context}");
                }
                assert!(prefixed.next().is_none(), "{context}");
            }
            views.push((view, expected));
        }
        let mut invalid = run.clone();
        let (first, last) = (keys[0].clone(), keys.last().unwrap().clone());
        assert!(invalid.restore_slice(last.clone(), first.clone()).is_err() || first == last);
        let mut absent = first.clone();
        absent.push(0);
        if keys.binary_search(&absent).is_err() {
            assert!(invalid.restore_slice(absent, last).is_err());
        }
    }
}

#[test]
fn bounded_views_restore_to_runs_that_read_like_the_view() {
    bounded_views(0x7669_6577, 24);
}

#[test]
#[ignore = "long bounded view campaign"]
fn long_bounded_views_restore_to_runs_that_read_like_the_view() {
    bounded_views(crate::test_support::campaign_seed(0x7669_6577), 600);
}
