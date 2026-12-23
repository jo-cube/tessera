//! Split blocks: lengths and keys decode alone, and values only when wanted.
use super::*;
use crate::run::codec::{Compressor, Layout};
use crate::run::tests::dictionary::trained;
use crate::run::{
    LogicalCursor, LogicalWorkspace, MergeCursor, MergeWorkspace, RunBuilder, SharedDictionary,
    frame,
};

fn dictionary() -> Arc<SharedDictionary> {
    trained(3, Arc::default())
}

fn key(i: u32) -> [u8; 8] {
    (u64::from(i) << 16).to_be_bytes()
}

/// Bytes that do not compress, different for each `i`.
fn noise(i: u32) -> [u8; 32] {
    let mut state = u64::from(i) + 1;
    std::array::from_fn(|_| {
        state = state.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (state >> 29);
        (state >> 56) as u8
    })
}

/// A long value, the larger part of it dictionary text.
fn value(i: u32) -> Vec<u8> {
    let text = "dictionary vocabulary and reusable metadata ".repeat(10);
    [text.as_bytes(), &planed(i)].concat()
}

fn common_ending(i: u32) -> Vec<u8> {
    let ending = "dictionary vocabulary and reusable metadata ".repeat(12);
    [noise(i).as_slice(), ending.as_bytes()].concat()
}

/// Values of one short length, which a block stores as byte planes.
fn planed(i: u32) -> Vec<u8> {
    [noise(i), noise(!i)].concat()
}

fn build(
    dictionary: &Arc<SharedDictionary>,
    keys: impl IntoIterator<Item = u32>,
    seq: u64,
    value: fn(u32) -> Vec<u8>,
) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 16 << 10);
    builder.set_dictionary(Some(dictionary));
    for i in keys {
        builder.add(&key(i), seq, Value::Bytes(&value(i))).unwrap();
    }
    builder.finish()
}

/// Asserts that every block but the last, which may be short, is split.
fn assert_split(run: &Run<Vec<u8>>) {
    let blocks = run.block_count();
    assert!(blocks > 1);
    assert!((0..blocks - 1).all(|block| run.view().frame(block).unwrap().layout.is_split()));
}

#[test]
fn the_first_part_of_a_split_block_holds_its_lengths_and_keys_alone() {
    let dictionary = dictionary();
    for value in [value as fn(u32) -> Vec<u8>, planed, common_ending] {
        let run = build(&dictionary, 0..3000, 0, value);
        assert_split(&run);
        for block in 0..run.block_count() - 1 {
            let frame = run.view().frame(block).unwrap();
            let mut keys = ReadWorkspace::new();
            let start = keys.open(&frame, true).unwrap().values_start();
            assert_eq!(
                (keys.decoded_bytes(), keys.values_loaded()),
                (start as u64, 0)
            );
            assert!(start * 4 < frame.decoded_len);
            let mut whole = ReadWorkspace::new();
            assert_eq!(whole.load(&frame).unwrap()[..start], keys.scratch[..start]);
        }
    }
}

#[test]
fn blocks_are_split_only_where_the_keys_are_a_small_part() {
    let dictionary = dictionary();
    let split = |run: Run<Vec<u8>>| {
        (0..run.block_count()).any(|block| run.view().frame(block).unwrap().layout.is_split())
    };
    assert!(split(build(&dictionary, 0..500, 0, value)));
    // Values shorter than their keys.
    assert!(!split(build(&dictionary, 0..9000, 0, |i| vec![i as u8; 5])));
    // One record longer than the encoder copies.
    assert!(!split(build(&dictionary, 0..1, 0, |_| vec![7; 200 << 10])));
    // Keys that are short beside the values, but not once both are compressed.
    let with_keys = |key: &dyn Fn(u32) -> Vec<u8>, allow_large_keys| {
        let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 1 << 10);
        if allow_large_keys {
            builder.split_any_keys();
        }
        builder.set_dictionary(Some(&dictionary));
        let text = "dictionary vocabulary and reusable metadata ".repeat(12);
        for i in 0..500 {
            builder
                .add(&key(i), 0, Value::Bytes(text.as_bytes()))
                .unwrap();
        }
        builder.finish()
    };
    let digits = |i| {
        noise(i)
            .iter()
            .map(|byte| b'a' + byte % 8)
            .collect::<Vec<_>>()
    };
    let long_keys = |i| [&key(i)[..], &digits(i)].concat();
    assert!(!split(with_keys(&long_keys, false)));
    assert!(split(with_keys(&long_keys, true)));
    // A dense block just over the ordinary key budget can still
    // answer a capped bottom miss from its keys alone.
    let dense = |chunks, capped| {
        let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 1024);
        if capped {
            builder.split_bottom_keys();
        }
        builder.set_dictionary(Some(&dictionary));
        let key: Vec<_> = (0..chunks).flat_map(noise).collect();
        builder.add(&key, 0, Value::Bytes(&[7; 12 << 10])).unwrap();
        builder.finish()
    };
    assert!(!split(dense(9, false)));
    assert!(split(dense(9, true)));
    assert!(!split(dense(12, true)));
    // Variable values can compress well enough to fill a large
    // frame. When keys and values stay together, ordinary cuts still
    // limit how many values a lookup needs to expand.
    let irregular = |i: u32| [i.to_be_bytes().as_slice(), &noise(i)].concat();
    let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 1024);
    builder.set_dictionary(Some(&dictionary));
    for i in 0..1500 {
        let bytes = [i as u8; 250];
        builder
            .add(
                &irregular(i),
                0,
                Value::Bytes(&bytes[..249 + i as usize % 2]),
            )
            .unwrap();
    }
    let run = builder.finish();
    let mut reader = ReadWorkspace::new();
    for i in 0..1500 {
        let before = reader.decoded_bytes();
        let found = run.get(&irregular(i), &mut reader).unwrap().unwrap();
        assert_eq!(
            found.value,
            Value::Bytes(&[i as u8; 250][..249 + i as usize % 2])
        );
        assert!(reader.decoded_bytes() - before <= 3 * 1024);
    }
    // No dictionary.
    let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 32 << 10);
    for i in 0..500 {
        builder.add(&key(i), 0, Value::Bytes(&value(i))).unwrap();
    }
    assert!(!split(builder.finish()));
}

#[test]
fn a_merge_decodes_values_only_in_blocks_that_give_a_record() {
    const RUNS: u32 = 16;
    let dictionary = dictionary();
    let runs: Vec<_> = (0..RUNS)
        .map(|r| build(&dictionary, (0..400).map(|i| i * RUNS + r), 0, value))
        .collect();
    runs.iter().for_each(assert_split);
    let mut workspace = MergeWorkspace::new();
    let mut merge = MergeCursor::new(runs.iter().map(Run::view), &mut workspace);
    merge.seek(&key(100 * RUNS)).unwrap();
    for i in 0..4 {
        let record = merge.next_record().unwrap().unwrap();
        assert_eq!(record.key, key(100 * RUNS + i));
        assert_eq!(record.value, Value::Bytes(&value(100 * RUNS + i)));
    }
    drop(merge);
    assert_eq!(workspace.blocks_loaded(), u64::from(RUNS));
    assert_eq!(workspace.values_loaded(), 4);

    // One run gives every record, so its blocks are decoded whole at once.
    let mut workspace = MergeWorkspace::new();
    let mut merge = MergeCursor::new([runs[0].view()], &mut workspace);
    merge.seek(&key(0)).unwrap();
    let mut records = 0;
    while merge.next_record().unwrap().is_some() {
        records += 1;
    }
    drop(merge);
    assert_eq!(records, 400);
    let raw: usize = (0..runs[0].block_count())
        .map(|block| runs[0].view().frame(block).unwrap().decoded_len)
        .sum();
    assert_eq!(workspace.decoded_bytes(), raw as u64);

    // An unfiltered bottom run decodes whole from its first block instead of
    // decoding its keys twice when it yields a record, while filtered upper
    // runs still decode only their keys.
    let mut views: Vec<_> = runs.iter().map(Run::view).collect();
    views[0].filtered = false;
    let bottom = views[0];
    let mut workspace = MergeWorkspace::new();
    let mut merge = MergeCursor::new(views, &mut workspace);
    merge.seek(&key(100 * RUNS)).unwrap();
    let record = merge.next_record().unwrap().unwrap();
    assert_eq!(record.key, key(100 * RUNS));
    assert_eq!(record.value, Value::Bytes(&value(100 * RUNS)));
    drop(merge);
    assert_eq!(workspace.blocks_loaded(), u64::from(RUNS));
    assert_eq!(workspace.values_loaded(), 1);
    let mut expected = bottom
        .frame(bottom.locate(&key(100 * RUNS)).unwrap().unwrap())
        .unwrap()
        .decoded_len as u64;
    for run in &runs[1..] {
        let view = run.view();
        let frame = view
            .frame(view.locate(&key(100 * RUNS)).unwrap().unwrap())
            .unwrap();
        let mut probe = ReadWorkspace::new();
        expected += probe.open(&frame, true).unwrap().values_start() as u64;
    }
    assert_eq!(workspace.decoded_bytes(), expected);
}

#[test]
fn a_scan_decodes_no_value_of_a_replaced_version() {
    let dictionary = dictionary();
    let old = build(&dictionary, 0..300, 1, value);
    let new = build(&dictionary, 0..300, 2, |i| value(i + 1000));
    let mut workspace = LogicalWorkspace::default();
    let mut scan = LogicalCursor::over([old.view(), new.view()], &mut workspace);
    scan.seek(&key(0)).unwrap();
    for i in 0..300 {
        let record = scan.next_record().unwrap().unwrap();
        assert_eq!((record.seq, record.value), (2, &value(i + 1000)[..]));
    }
    assert!(scan.next_record().unwrap().is_none());
    drop(scan);
    let last_is_whole = u64::from(
        !old.view()
            .frame(old.block_count() - 1)
            .unwrap()
            .layout
            .is_split(),
    );
    assert_eq!(
        workspace.values_loaded(),
        new.block_count() as u64 + last_is_whole
    );
}

#[test]
fn lookups_after_an_absent_key_decode_values_only_once_a_key_is_there() {
    let dictionary = dictionary();
    let compressed_planes = |i| [noise(i), noise(i)].concat();
    for (value, literal) in [
        (value as fn(u32) -> Vec<u8>, false),
        (compressed_planes, false),
        (common_ending, false),
        (planed, true),
    ] {
        let loads = u64::from(!literal);
        let run = build(&dictionary, (0..3000).map(|i| i * 2), 0, value);
        assert_split(&run);
        // As a bottom run, which carries no key filter.
        let view = RunView {
            filtered: false,
            ..run.view()
        };
        let mut workspace = LookupWorkspace::default();
        let absent = |workspace: &mut LookupWorkspace, i| {
            assert!(workspace.get(view, &key(i), 0, None).unwrap().is_none());
        };
        let present = |workspace: &mut LookupWorkspace, i| {
            let (_, found) = workspace.get(view, &key(i), 0, None).unwrap().unwrap();
            assert_eq!(workspace.value(found), Value::Bytes(&value(i)));
        };
        let work =
            |workspace: &LookupWorkspace| (workspace.blocks_loaded(), workspace.values_loaded());
        let decode_len = |block| {
            let frame = view.frame(block).unwrap();
            let raw = frame.layout.raw_values(frame.stored);
            assert_eq!(raw.is_some(), literal);
            (frame.decoded_len - raw.map_or(0, |v| v.len())) as u64
        };
        // A raw value section is available without a second decode.
        // Otherwise, the first block is decoded whole.
        absent(&mut workspace, 5001);
        assert_eq!(work(&workspace), (1, loads));
        // A single stray miss does not switch to keys-only: the next present
        // key decodes its block whole once instead of decoding keys twice.
        let decoded = workspace.decoded_bytes();
        present(&mut workspace, 2);
        let first = decode_len(0);
        assert_eq!(workspace.decoded_bytes() - decoded, first);
        // After three consecutive misses, further misses decode keys alone.
        absent(&mut workspace, 5001);
        absent(&mut workspace, 3001);
        absent(&mut workspace, 1001);
        let before = work(&workspace);
        absent(&mut workspace, 1);
        absent(&mut workspace, 3);
        assert_eq!(work(&workspace), (before.0 + 1, before.1));
        // The same block's values follow its keys when they are wanted.
        present(&mut workspace, 2);
        present(&mut workspace, 4);
        absent(&mut workspace, 5);
        assert_eq!(work(&workspace), (before.0 + 1, before.1 + loads));
        // After a present key, blocks are decoded whole at once.
        present(&mut workspace, 2);
        let decoded = workspace.decoded_bytes();
        present(&mut workspace, 5000);
        let block = view.locate(&key(5000)).unwrap().unwrap();
        let len = decode_len(block);
        assert_eq!(workspace.decoded_bytes() - decoded, len);

        // A filter that let the key through makes it all but certainly there.
        workspace = LookupWorkspace::default();
        for miss in [5001, 3001, 1001] {
            absent(&mut workspace, miss);
        }
        let likely = RunView {
            filtered: true,
            ..view
        };
        let decoded = workspace.decoded_bytes();
        workspace.get(likely, &key(2), 0, None).unwrap().unwrap();
        let first = decode_len(0);
        assert_eq!(workspace.decoded_bytes() - decoded, first);

        // The keys of one call that share a block are found in one load, and
        // keys-only mode starts after three consecutive empty blocks.
        let keys = [
            key(1),
            key(2),
            key(3),
            key(4),
            key(1001),
            key(3001),
            key(5001),
        ];
        let mut workspace = ReadWorkspace::new();
        for (probes, expected) in [
            (&[4, 5, 6][..], (3, 3 * loads)),
            (&[0, 2], (4, 3 * loads)),
            (&[0, 1, 2, 3], (5, 4 * loads)),
        ] {
            let mut seen = Vec::new();
            view.get_many(&keys, probes, &mut workspace, |at, version| {
                let wanted = value(at as u32 + 1);
                let wanted = (at < 4 && at % 2 == 1).then_some(Value::Bytes(&wanted));
                assert_eq!(version.map(|version| version.value), wanted);
                seen.push(at);
            })
            .unwrap();
            assert_eq!(seen, probes);
            assert_eq!(
                (workspace.blocks_loaded(), workspace.values_loaded()),
                expected
            );
        }
    }
}

#[test]
fn literal_planes_are_checked_and_read_in_place() {
    let mut builder = RunBuilder::new(Codec::Zstd);
    for i in 0..512u32 {
        builder
            .add(&i.to_be_bytes(), 0, Value::Bytes(&noise(i)))
            .unwrap();
    }
    let built = builder.finish();
    let run = Run::new(built.as_bytes().into_owned()).unwrap();
    let view = run.view();
    let frame = view.frame(0).unwrap();
    let raw = frame.layout.raw_values(frame.stored).unwrap();
    let keys = frame.decoded_len - raw.len();
    let mut lookup = LookupWorkspace::default();
    let probes = [0u32.to_be_bytes(), 2u32.to_be_bytes(), 2u32.to_be_bytes()];
    for key in probes {
        let (_, found) = lookup.get(view, &key, 0, None).unwrap().unwrap();
        assert_eq!(
            lookup.value(found),
            Value::Bytes(&noise(u32::from_be_bytes(key)))
        );
    }
    assert_eq!(lookup.decoded_bytes(), keys as u64);
    let mut workspace = ReadWorkspace::new();
    view.get_many(&probes, &[0, 1, 2], &mut workspace, |i, v| {
        assert_eq!(
            v.unwrap().value,
            Value::Bytes(&noise(u32::from_be_bytes(probes[i])))
        );
    })
    .unwrap();
    assert_eq!(workspace.decoded_bytes(), keys as u64);
    let mut scan = view.cursor(&mut workspace);
    scan.seek(&probes[1]).unwrap();
    for i in 2..6 {
        assert_eq!(
            scan.next_record().unwrap().unwrap().value,
            Value::Bytes(&noise(i))
        );
    }
    assert_eq!(workspace.decoded_bytes(), 2 * keys as u64);
    let damaged = run.damaged_at(frame::HEADER_LEN + frame.stored.len() - 1);
    assert_eq!(
        lookup
            .get(damaged.view(), &probes[0], 0, None)
            .unwrap_err()
            .kind,
        RunCorruption::ChecksumMismatch
    );
}

/// The bytes of one-block `run` with its payload replaced, under a valid
/// checksum.
fn with_payload(run: &Run<Vec<u8>>, edit: impl FnOnce(&Frame<'_>) -> (Layout, Vec<u8>)) -> Vec<u8> {
    assert_eq!(run.block_count(), 1);
    let frame = run.view().frame(0).unwrap();
    let (layout, stored) = edit(&frame);
    let bytes = run.as_bytes();
    let tail = &bytes[run.frame_bytes()..];
    let header = frame::header(Codec::Zstd, layout, frame.decoded_len, &stored);
    let mut out = [&header[..], &stored, tail].concat();
    let footer = out.len() - FOOTER_LEN;
    let index = (header.len() + stored.len()) as u64;
    out[footer..footer + 8].copy_from_slice(&index.to_le_bytes());
    out
}

#[test]
fn damage_is_reported_before_anything_derived_from_it() {
    let dictionary = dictionary();
    let run = build(&dictionary, (0..28).map(|i| i * 2), 0, value);

    // Changed bytes fail the checksum wherever they lie, so even a reader
    // that wants keys alone reports damage to the values.
    let damaged = run.damaged_at(run.frame_bytes() - 1);
    let mut workspace = LookupWorkspace::default();
    for _ in 0..2 {
        let error = workspace.get(damaged.view(), &key(1), 0, None).unwrap_err();
        assert_eq!(error.kind, RunCorruption::ChecksumMismatch);
    }

    // Values written wrongly under a valid checksum: the keys still read, the
    // values do not, and recovery refuses the run.
    let wrong_values = with_payload(&run, |frame| {
        let mut stored = frame.stored.to_vec();
        let at = stored.len() - 1;
        stored[at] = 0;
        (frame.layout, stored)
    });
    // A first part that ends elsewhere than the keys: nothing is read.
    let wrong_split = |extra: isize| {
        with_payload(&run, |frame| {
            let mut whole = ReadWorkspace::new();
            let block = whole.load(frame).unwrap();
            let keys = BlockView::open(block).unwrap().values_start();
            let mut compressor = Compressor::new(Codec::Zstd);
            compressor.dictionary = Some(&dictionary);
            compressor.begin_segment(block.len());
            let mut stored = Vec::new();
            let layout =
                compressor.encode(block, keys.checked_add_signed(extra).unwrap(), &mut stored);
            assert!(layout.is_split());
            (layout, stored)
        })
    };
    for (bytes, keys_read) in [
        (wrong_values, true),
        (wrong_split(8), false),
        (wrong_split(-8), false),
    ] {
        let view = RunView {
            cache_id: 7,
            dictionary: Some(&dictionary),
            ..RunView::open(&bytes).unwrap()
        };
        let mut workspace = LookupWorkspace {
            absent_streak: ABSENT_STREAK,
            ..Default::default()
        };
        for _ in 0..2 {
            assert_eq!(workspace.get(view, &key(1), 0, None).is_ok(), keys_read);
        }
        for _ in 0..2 {
            let error = workspace.get(view, &key(2), 0, None).unwrap_err();
            assert_eq!(error.kind, RunCorruption::CorruptPayload);
        }
        // A merge reports it once the record is wanted, and from then on.
        let other = build(&dictionary, [1], 0, value);
        let filtered = RunView {
            filtered: true,
            ..view
        };
        let mut workspace = MergeWorkspace::new();
        let mut merge = MergeCursor::new([filtered, other.view()], &mut workspace);
        assert_eq!(merge.seek(&key(1)).is_ok(), keys_read);
        assert_eq!(merge.next_record().is_ok(), keys_read);
        for _ in 0..2 {
            let error = merge.next_record().unwrap_err();
            assert_eq!(error.kind, RunCorruption::CorruptPayload);
        }
        assert!(
            Run::recover_with_dictionary(
                bytes.clone(),
                &[],
                &ChunkPool::new(0),
                Some(Arc::clone(&dictionary)),
            )
            .is_err()
        );
    }
}

#[test]
fn skipping_heads_does_not_assemble_shared_value_suffixes() {
    let dictionary = dictionary();
    let run = build(&dictionary, 0..100, 0, common_ending);
    let mut ws = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut ws);
    cursor.fill_head().unwrap();
    for _ in 0..20 {
        cursor.advance_head().unwrap();
    }
    assert!(ws.position.retained_bytes() < common_ending(0).len());

    let mut cursor = run.cursor(&mut ws);
    assert_eq!(
        cursor.next_record().unwrap().unwrap().value,
        Value::Bytes(&common_ending(0))
    );
    assert!(ws.position.retained_bytes() >= common_ending(0).len());
}
