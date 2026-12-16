//! Copying settled blocks forward: which blocks a merge into the bottom level
//! copies, the inherited-segment policy, integrity, and settled counts.
use crate::block::Value;
use crate::run::{
    Codec, CompactLimits, Compacted, CorruptRun, Encoding, MergeWorkspace, OutputCuts, ReadError,
    ReadWorkspace, Run, RunBuilder, RunCorruption, compact_erasing,
};

type Physical = (Vec<u8>, u64, Option<Vec<u8>>);

fn key(i: usize) -> Vec<u8> {
    format!("k{i:06}").into_bytes()
}

/// A 900-byte value that compresses a little.
fn value(i: usize) -> Vec<u8> {
    let mut state = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..900)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            b"abcdefghijklmnop"[(state % 16) as usize]
        })
        .collect()
}

/// `count` records, one per block, in segments of at most 64 KiB raw.
/// Record `i` has sequence `seq(i)` and is a tombstone if `tombstone(i)`.
fn bottom(
    count: usize,
    seq: impl Fn(usize) -> u64,
    tombstone: impl Fn(usize) -> bool,
) -> Run<Vec<u8>> {
    bottom_in(Codec::Zstd.into(), count, seq, tombstone)
}

fn bottom_in(
    encoding: Encoding,
    count: usize,
    seq: impl Fn(usize) -> u64,
    tombstone: impl Fn(usize) -> bool,
) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_raw_block_target(encoding, 1);
    for i in 0..count {
        let value = value(i);
        let value = if tombstone(i) {
            Value::Tombstone
        } else {
            Value::Bytes(&value)
        };
        builder.add(&key(i), seq(i), value).unwrap();
    }
    builder.finish()
}

fn newer(keys: &[Vec<u8>]) -> Run<Vec<u8>> {
    let mut keys = keys.to_vec();
    keys.sort();
    let mut builder = RunBuilder::new(Codec::Zstd);
    for key in &keys {
        builder.add(key, 9, Value::Bytes(b"newer")).unwrap();
    }
    builder.finish()
}

fn limits(encoding: Encoding, copy_forward: bool) -> CompactLimits {
    CompactLimits {
        target_run_len: usize::MAX,
        max_workspace_bytes: usize::MAX,
        encoding,
        target_block_compressed: 1024,
        zero_seq: true,
        copy_forward,
    }
}

fn merge(inputs: &[&Run<Vec<u8>>], copy: bool) -> Result<Compacted, ReadError> {
    merge_in(inputs, Codec::Zstd.into(), copy)
}

fn merge_in(
    inputs: &[&Run<Vec<u8>>],
    encoding: Encoding,
    copy: bool,
) -> Result<Compacted, ReadError> {
    let views: Vec<_> = inputs.iter().map(|run| run.view()).collect();
    let cuts = OutputCuts {
        omit_filter: true,
        ..OutputCuts::default()
    };
    compact_erasing(
        &views,
        |_| true,
        limits(encoding, copy),
        &cuts,
        &[],
        &mut MergeWorkspace::new(),
    )
}

fn records(runs: &[Run<Vec<u8>>]) -> Vec<Physical> {
    let mut out = Vec::new();
    let mut ws = ReadWorkspace::new();
    for run in runs {
        let mut cursor = run.cursor(&mut ws);
        while let Some(record) = cursor.next_record().unwrap() {
            let value = match record.value {
                Value::Bytes(bytes) => Some(bytes.to_vec()),
                Value::Tombstone => None,
            };
            out.push((record.key.to_vec(), record.seq, value));
        }
    }
    out
}

fn settled(run: &Run<Vec<u8>>) -> Vec<usize> {
    let view = run.view();
    (0..view.block_count())
        .map(|block| view.settled_block(block).map_or(0, |(n, _)| n))
        .collect()
}

/// Merges with copying on and off, checks that both outputs hold the same
/// records and recover to the same settled counts, and returns the blocks
/// copied.
fn copied(inputs: &[&Run<Vec<u8>>]) -> u64 {
    let on = merge(inputs, true).unwrap();
    let off = merge(inputs, false).unwrap();
    assert_eq!(off.copied.blocks, 0);
    assert_eq!(records(&on.runs), records(&off.runs));
    assert_eq!(on.stats, off.stats);
    for run in on.runs.iter().chain(&off.runs) {
        let (recovered, _) = Run::recover(run.as_bytes().to_vec()).unwrap();
        assert_eq!(settled(&recovered), settled(run));
    }
    on.copied.blocks
}

#[test]
fn blocks_touched_by_another_input_are_decoded() {
    let run = bottom(400, |_| 0, |_| false);
    // Before every key; equal to block 0's only key; equal to block 10's
    // last key; just above block 20's last key, inside block 21; and equal
    // to the last block's key.
    let mut just_above = key(20);
    just_above.push(0);
    let touching = newer(&[b"a".to_vec(), key(0), key(10), just_above, key(399)]);
    assert_eq!(copied(&[&touching, &run]), 400 - 4);
    // The newer input listed after the bottom one: order changes nothing.
    assert_eq!(copied(&[&run, &touching]), 400 - 4);
}

#[test]
fn copying_shared_dictionary_frames_respects_output_run_targets() {
    let dictionary = super::dictionary::trained(3, std::sync::Arc::default());
    let context = std::sync::Arc::new(crate::run::DictionaryContext::default());
    context.state.lock().unwrap().active = Some(dictionary.clone());
    let captured = context.capture();
    let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 1);
    builder.set_captured(&captured);
    for i in 0..400 {
        builder.add(&key(i), 0, Value::Bytes(&value(i))).unwrap();
    }
    let run = builder.finish();
    let views = [run.view()];
    let target = 8 << 10;
    let cuts = OutputCuts {
        omit_filter: true,
        dictionaries: Some(context),
        ..OutputCuts::default()
    };
    let output = compact_erasing(
        &views,
        |_| true,
        CompactLimits {
            target_run_len: target,
            ..limits(Codec::Zstd.into(), true)
        },
        &cuts,
        &[],
        &mut MergeWorkspace::new(),
    )
    .unwrap();
    assert!(output.runs.len() > 1);
    assert!(
        output
            .runs
            .iter()
            .all(|r| r.logical_len() <= target + run.largest_block() + 16)
    );
    for run in &output.runs {
        let weight: u64 = (0..run.block_count())
            .map(|block| {
                run.view()
                    .frame(block)
                    .unwrap()
                    .decoded_len
                    .min(crate::run::SAMPLE_CHUNK) as u64
            })
            .sum();
        assert_eq!(run.sample_weight(), weight);
        assert_eq!(run.payload_bytes(), run.decoded_payload_bytes());
    }
    assert_eq!(
        output.runs.iter().map(Run::payload_bytes).sum::<usize>(),
        run.payload_bytes()
    );
    assert!(output.copied.blocks + output.runs.len() as u64 >= run.block_count() as u64);
    assert!(
        output
            .runs
            .iter()
            .all(|r| r.dictionary().unwrap().id == dictionary.id)
    );
    assert_eq!(records(&output.runs), records(std::slice::from_ref(&run)));
    // A different output dictionary identity requires decoding and re-encoding.
    let rewritten = compact_erasing(
        &views,
        |_| true,
        limits(Codec::Zstd.into(), true),
        &OutputCuts {
            omit_filter: true,
            ..OutputCuts::default()
        },
        &[],
        &mut MergeWorkspace::new(),
    )
    .unwrap();
    assert_eq!(rewritten.copied.blocks, 0);
    assert_eq!(records(&rewritten.runs), records(&[run]));
}

#[test]
fn compaction_captures_a_dictionary_adopted_between_output_runs() {
    let dictionary = super::dictionary::trained(11, std::sync::Arc::default());
    let context = std::sync::Arc::new(crate::run::DictionaryContext::default());
    let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 512);
    for i in 0..400 {
        let bytes = value(i);
        let value = if i == 1 {
            Value::Tombstone
        } else {
            Value::Bytes(&bytes)
        };
        builder.add(&key(i), 1, value).unwrap();
    }
    let run = builder.finish();
    let views = [run.view()];
    let cuts = OutputCuts {
        omit_filter: true,
        dictionaries: Some(context.clone()),
        ..OutputCuts::default()
    };
    let output = compact_erasing(
        &views,
        |_| {
            // Adopt the dictionary while the first output run is already open.
            context.state.lock().unwrap().active = Some(dictionary.clone());
            false
        },
        CompactLimits {
            target_run_len: 8 << 10,
            ..limits(Codec::Zstd.into(), false)
        },
        &cuts,
        &[],
        &mut MergeWorkspace::new(),
    )
    .unwrap();
    assert!(output.runs.len() > 1);
    assert!(output.runs[0].dictionary().is_none());
    assert!(
        output.runs[1..]
            .iter()
            .all(|r| r.dictionary().map(|d| d.id) == Some(dictionary.id))
    );
}

fn payloads(runs: &[Run<Vec<u8>>]) -> Vec<Vec<u8>> {
    let views = runs.iter().map(Run::view);
    views
        .flat_map(|view| {
            (0..view.block_count()).map(move |b| {
                let frame = view.frame(b).unwrap();
                super::zstd_frame(frame.flags(), frame.decoded_len, frame.stored)
            })
        })
        .collect()
}

/// Copied blocks keep the encoding they were built with, and decoded blocks
/// are encoded with the merge's, in either direction between encodings.
#[test]
fn copied_blocks_keep_their_encoding_and_others_take_the_merge_encoding() {
    let fast = Encoding {
        codec: Codec::Zstd,
        raw_literals: true,
    };
    for (built, merged) in [(Encoding::default(), fast), (fast, Encoding::default())] {
        let run = bottom_in(built, 400, |_| 0, |_| false);
        let touching = newer(&[key(10), key(200)]);
        let input = payloads(std::slice::from_ref(&run));
        let on = merge_in(&[&touching, &run], merged, true).unwrap();
        let off = merge_in(&[&touching, &run], merged, false).unwrap();
        assert_eq!(records(&on.runs), records(&off.runs));
        let coded = |payload: &Vec<u8>| super::literal_types(payload).contains(&2);
        // Default-encoded blocks of this content have Huffman-coded literals.
        assert_eq!(input.iter().any(coded), !built.raw_literals);
        assert_eq!(on.copied.blocks, 400 - 2);
        // Copied frames are the input's; the others are encoded as merged.
        let encoded_as_merged = |p: &Vec<u8>| !(merged.raw_literals && coded(p));
        let (kept, fresh): (Vec<_>, Vec<_>) = payloads(&on.runs)
            .into_iter()
            .partition(|p| input.contains(p));
        assert_eq!(kept.len(), 400 - 2, "{built:?} into {merged:?}");
        assert!(
            fresh.iter().all(encoded_as_merged),
            "{built:?} into {merged:?}"
        );
        let rewritten = payloads(&off.runs);
        assert!(rewritten.iter().all(encoded_as_merged));
        assert_eq!(rewritten.iter().any(coded), !merged.raw_literals);
    }
}

#[test]
fn a_first_block_needs_the_run_minimum_and_an_untouched_start() {
    let run = bottom(200, |_| 0, |_| false);
    // Nothing newer below or in the run's range: every block is copied,
    // the first with the bottom run's minimum key as the output's.
    let after = newer(&[b"z".to_vec()]);
    assert_eq!(copied(&[&after, &run]), 200);
    // A newer version of the minimum key holds the first block back.
    let first = newer(&[key(0)]);
    assert_eq!(copied(&[&first, &run]), 199);
}

#[test]
fn a_bounded_view_counts_only_the_keys_it_shows() {
    let run = bottom(200, |_| 0, |_| false);
    let physical = newer(&[key(30), key(120)]);
    let mut ws = ReadWorkspace::new();
    // The view starts at key 120, so key 30 does not touch block 30.
    let view = physical
        .bounded(Some(&key(100)), None, &mut ws)
        .unwrap()
        .unwrap();
    assert_eq!(copied(&[&view, &run]), 199);
    // A view ending before key 120 touches block 30 only.
    let view = physical
        .bounded(None, Some(&key(100)), &mut ws)
        .unwrap()
        .unwrap();
    assert_eq!(copied(&[&view, &run]), 199);
    // A view of the other input is never copied from.
    let settled_view = run.bounded(Some(&key(50)), None, &mut ws).unwrap().unwrap();
    let after = newer(&[b"z".to_vec()]);
    assert_eq!(
        merge(&[&after, &settled_view], true).unwrap().copied.blocks,
        0
    );
}

#[test]
fn blocks_with_sequences_or_tombstones_are_never_copied() {
    let run = bottom(400, |i| u64::from(i == 50) * 3, |i| i == 60);
    let counts = settled(&run);
    assert_eq!((counts[50], counts[60], counts[61]), (0, 0, 1));
    let after = newer(&[b"z".to_vec()]);
    // Blocks 50 and 60 are decoded. Block 51 is too: block 50 ends with a
    // nonzero sequence, so block 51 could begin with an older version.
    assert_eq!(copied(&[&after, &run]), 400 - 3);
}

#[test]
fn a_damaged_frame_refuses_the_merge() {
    let run = bottom(200, |_| 0, |_| false);
    let view = run.view();
    let after = newer(&[b"z".to_vec()]);
    let frame_at: usize = (0..30).map(|b| view.block_bytes(b)).sum();
    // A stored byte of block 30, which would be copied.
    let damaged = run.damaged_at(frame_at + 20);
    let error = merge(&[&after, &damaged], true).unwrap_err();
    assert!(
        matches!(
            error,
            ReadError::Corrupt(CorruptRun {
                offset,
                kind: RunCorruption::ChecksumMismatch,
            }) if offset == frame_at
        ),
        "{error:?}"
    );
}

#[test]
fn recovery_recomputes_settled_counts() {
    // Several records per block, with versions, tombstones and sequences.
    for target in [1, 300, 4 << 10] {
        let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, target);
        for i in 0..2_000usize {
            let seq = if i % 97 == 0 { 7 } else { 0 };
            let value = value(i);
            let value = if i % 131 == 0 {
                Value::Tombstone
            } else {
                Value::Bytes(&value[..i % 200])
            };
            builder.add(&key(i), seq, value).unwrap();
        }
        let run = builder.finish();
        let counts = settled(&run);
        assert!(counts.iter().any(|&n| n > 0) && counts.contains(&0));
        let (recovered, _) = Run::recover(run.as_bytes().to_vec()).unwrap();
        assert_eq!(settled(&recovered), counts, "target {target}");
    }
    // A run without a settled block holds no counts.
    let flushed = newer(&[key(1), key(2)]);
    assert_eq!(settled(&flushed), vec![0]);
}

#[test]
fn declining_a_copy_after_reading_its_bound_reloads_the_next_block() {
    let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 128);
    for i in 0..30u32 {
        builder
            .add(
                &i.to_be_bytes(),
                0,
                Value::Bytes(&vec![i as u8; 40 + i as usize * 7]),
            )
            .unwrap();
    }
    let run = builder.finish();
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    cursor.fill_head().unwrap();
    while !cursor.head_ends_block() {
        cursor.advance_head().unwrap();
    }
    let previous = u32::from_be_bytes(cursor.head_key().unwrap().0.try_into().unwrap());
    cursor.consume_head();
    let mut last = Vec::new();
    cursor.block_max(&mut last, None).unwrap();
    // The output declines to copy this frame; resume ordinary decoding.
    for expected in previous + 1..30 {
        let record = cursor.next_record().unwrap().unwrap();
        assert_eq!(record.key, expected.to_be_bytes());
        assert_eq!(
            record.value,
            Value::Bytes(&vec![expected as u8; 40 + expected as usize * 7])
        );
    }
    assert!(cursor.next_record().unwrap().is_none());
}

#[test]
fn incompatible_settled_blocks_are_not_decoded_twice() {
    use crate::run::{DictionaryContext, SharedDictionary};
    use std::sync::Arc;

    let base = bottom(30, |_| 0, |_| false);
    let top = newer(&[key(0)]);
    let mut samples = Vec::new();
    let mut sizes = Vec::new();
    for i in 0..400 {
        let v = value(i);
        samples.extend_from_slice(&v);
        sizes.push(v.len());
    }
    let dict = SharedDictionary::train(&samples, &sizes, 16 << 10, crate::ledger::Ledger::new())
        .expect("trained dictionary");
    let context = Arc::new(DictionaryContext::default());
    context.state.lock().unwrap().active = Some(dict);

    let cuts = OutputCuts {
        dictionaries: Some(context),
        omit_filter: true,
        ..OutputCuts::default()
    };
    let mut workspace = MergeWorkspace::new();
    let compacted = compact_erasing(
        &[top.view(), base.view()],
        |_| false,
        limits(Codec::Zstd.into(), true),
        &cuts,
        &[],
        &mut workspace,
    )
    .unwrap();
    assert_eq!(compacted.copied.blocks, 0);
    assert_eq!(
        workspace.blocks_loaded(),
        (top.block_count() + base.block_count()) as u64,
        "each input block must be decoded once when copy-forward is incompatible"
    );
}

#[test]
fn copied_blocks_keep_the_output_prefix_filter() {
    // `Prefix(4)` finds one prefix per hundred keys.
    let base = bottom(400, |_| 0, |_| false);
    let touch = newer(&[key(150)]);
    let views = [base.view(), touch.view()];
    let cuts = OutputCuts {
        omit_filter: true,
        prefix_filter: crate::PrefixFilter::Prefix(4),
        ..OutputCuts::default()
    };
    // A workspace with no room beside the merge still holds the hashes.
    let tight = |copy| CompactLimits {
        max_workspace_bytes: 0,
        ..limits(Codec::Zstd.into(), copy)
    };
    let [on, off] = [true, false].map(|copy| {
        compact_erasing(
            &views,
            |_| true,
            tight(copy),
            &cuts,
            &[],
            &mut MergeWorkspace::new(),
        )
        .unwrap()
    });
    assert!(on.copied.blocks > 0);
    assert_eq!(records(&on.runs), records(&off.runs));
    let filters = |out: &Compacted| -> Vec<Vec<[u8; 8]>> {
        (out.runs.iter())
            .map(|run| run.prefix_filter_words().collect())
            .collect()
    };
    assert!(filters(&on).iter().all(|words| !words.is_empty()));
    assert_eq!(filters(&on), filters(&off));
}

#[test]
fn copy_boundary_calibrates_the_first_rewritten_block() {
    let base = bottom(32, |i| u64::from(i < 16), |_| false);
    let on = merge(&[&base], true).unwrap();
    let off = merge(&[&base], false).unwrap();
    assert!(on.copied.blocks > 0);
    assert_eq!(records(&on.runs), records(&off.runs));
    assert!(on.runs[0].largest_block() <= 2 * off.runs[0].largest_block());
}

#[test]
fn copying_forward_preserves_adaptive_block_target() {
    // Grouped compressible values: full multi-record blocks compress ~10x,
    // while 1-record blocks compress poorly. A short partial open block before
    // a copied frame must not shrink the adaptive block target.
    let grouped = |i: usize, tag: u8| -> Vec<u8> {
        let mut out = format!("group/{:04}/shared-", i / 32).into_bytes();
        out.extend(std::iter::repeat_n(b'a' + (i / 32 % 26) as u8, 600));
        out.extend_from_slice(format!("-member-{i:04}-v{tag}").as_bytes());
        out
    };
    let mut builder = RunBuilder::new(Codec::Zstd);
    for i in 0..400 {
        builder
            .add(&key(i), 0, Value::Bytes(&grouped(i, 0)))
            .unwrap();
    }
    let base = builder.finish();
    let mut top_builder = RunBuilder::new(Codec::Zstd);
    for &i in &[0usize, 120, 240] {
        top_builder
            .add(&key(i), 5, Value::Bytes(&grouped(i, 1)))
            .unwrap();
    }
    let top = top_builder.finish();
    let on = merge(&[&top, &base], true).unwrap();
    let off = merge(&[&top, &base], false).unwrap();
    assert!(on.copied.blocks > 0);
    assert_eq!(records(&on.runs), records(&off.runs));
    assert!(
        on.output_bytes <= off.output_bytes + off.output_bytes / 10,
        "copy-forward bloated output: {} vs {} bytes",
        on.output_bytes,
        off.output_bytes
    );
}

fn rebuilt_from(run: &Run<Vec<u8>>, rule: crate::PrefixFilter) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::new(Codec::Zstd);
    builder.prefix_filter(rule, true);
    builder.limit_filter_build_bytes(0);
    let mut ws = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut ws);
    while let Some(record) = cursor.next_record().unwrap() {
        builder.add(record.key, record.seq, record.value).unwrap();
    }
    builder.finish()
}

fn recover_with_prefix_filter(run: &Run<Vec<u8>>) -> Run<Vec<u8>> {
    let prefix_bytes: Vec<u8> = run.prefix_filter_words().flatten().collect();
    let tag = run.prefix_filter().map_or(0, |p| p.tag());
    let filters = crate::run::PersistedFilters {
        keys: &[],
        prefix: &prefix_bytes,
        tag,
    };
    let (recovered, _) = Run::recover_persisted(
        run.as_bytes().to_vec(),
        filters,
        &crate::chunk::ChunkPool::new(0),
        None,
    )
    .expect("copied run must pass checkpoint recovery");
    recovered
}

#[test]
fn copied_prefix_spanning_run_boundary_stays_in_prefix_filter() {
    for (old_rule, rule) in [
        (
            crate::PrefixFilter::Prefix(2),
            crate::PrefixFilter::Prefix(3),
        ),
        (
            crate::PrefixFilter::Segments {
                delim: b'/',
                count: 1,
            },
            crate::PrefixFilter::SegmentsUpTo {
                delim: b'/',
                count: 2,
            },
        ),
    ] {
        let make_run = |entries: &[(&str, usize, usize)]| -> Run<Vec<u8>> {
            let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 200);
            // Build input runs under a different rule to prove copied frames
            // re-hash keys under the output run's rule.
            builder.prefix_filter(old_rule, true);
            for &(part, start, end) in entries {
                for i in start..end {
                    let k = format!("{part}/loc{}/k{i:04}", i / 20);
                    builder
                        .add(k.as_bytes(), 0, Value::Bytes(b"value-payload-0123456789"))
                        .unwrap();
                }
            }
            builder.finish()
        };
        let run_a = make_run(&[("p0", 0, 20), ("p1", 0, 20)]);
        let run_b = make_run(&[("p1", 20, 40), ("p2", 0, 40)]);
        let views = [run_a.view(), run_b.view()];
        let cuts = OutputCuts {
            omit_filter: true,
            prefix_filter: rule,
            ..OutputCuts::default()
        };
        let on = compact_erasing(
            &views,
            |_| true,
            CompactLimits {
                target_run_len: run_a.logical_len(),
                ..limits(Codec::Zstd.into(), true)
            },
            &cuts,
            &[],
            &mut MergeWorkspace::new(),
        )
        .unwrap();
        assert!(on.copied.blocks > 0);
        assert!(on.runs.len() >= 2);
        // Confirm the second output run starts inside prefix "p1/".
        let second_min = on.runs[1].key_range().unwrap().min;
        assert!(
            second_min.starts_with(b"p1/"),
            "expected boundary run to start in p1/, got {:?}",
            String::from_utf8_lossy(second_min)
        );
        let p1_probe = rule.probe(b"p1/loc1/k0020").unwrap();
        assert!(
            !on.runs[1].excludes_prefix(&p1_probe),
            "prefix filter on boundary run must admit p1/"
        );
        for run in &on.runs {
            assert_eq!(run.prefix_filter().unwrap().tag(), rule.tag());
            let rebuilt = rebuilt_from(run, rule);
            let on_words: Vec<_> = run.prefix_filter_words().collect();
            let rebuilt_words: Vec<_> = rebuilt.prefix_filter_words().collect();
            assert!(!on_words.is_empty());
            assert_eq!(on_words, rebuilt_words);
            let _ = recover_with_prefix_filter(run);
        }
    }
}

#[test]
fn copied_runs_summarise_like_rebuilt_runs() {
    let rule = crate::PrefixFilter::Prefix(3);
    let shared = "x".repeat(120);
    let make_run = |entries: &[(&str, usize, usize)]| -> Run<Vec<u8>> {
        let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 2048);
        for &(part, start, end) in entries {
            for i in start..end {
                let k = format!("{part}/{shared}-k{i:04}");
                builder
                    .add(k.as_bytes(), 0, Value::Bytes(b"v0123456789abcdef"))
                    .unwrap();
            }
        }
        builder.finish()
    };
    let run_a = make_run(&[("p0", 0, 40), ("p1", 0, 40)]);
    let run_b = make_run(&[("p1", 40, 80), ("p2", 0, 40)]);
    let views = [run_a.view(), run_b.view()];
    let cuts = OutputCuts {
        omit_filter: true,
        prefix_filter: rule,
        ..OutputCuts::default()
    };
    let [on, off] = [true, false].map(|copy| {
        compact_erasing(
            &views,
            |_| true,
            CompactLimits {
                target_run_len: run_a.logical_len(),
                ..limits(Codec::Zstd.into(), copy)
            },
            &cuts,
            &[],
            &mut MergeWorkspace::new(),
        )
        .unwrap()
    });
    assert!(on.copied.blocks > 0);
    assert!(on.runs.len() >= 2);
    assert_eq!(records(&on.runs), records(&off.runs));
    assert_eq!(on.logical_bytes, off.logical_bytes);
    assert_eq!(
        on.runs.iter().map(Run::logical_len).sum::<usize>(),
        on.logical_bytes
    );
    for run in &on.runs {
        let rebuilt = rebuilt_from(run, rule);
        assert_eq!(run.len(), rebuilt.len());
        assert_eq!(run.payload_bytes(), rebuilt.payload_bytes());
        assert_eq!(run.logical_len(), rebuilt.logical_len());
        assert_eq!(run.key_range(), rebuilt.key_range());
        assert_eq!(run.min_seq(), rebuilt.min_seq());
        assert_eq!(run.max_seq(), rebuilt.max_seq());
        assert_eq!(run.reclaimable(), rebuilt.reclaimable());
        assert!(run.filter().is_none() && rebuilt.filter().is_none());
        assert_eq!(
            run.prefix_filter_words().collect::<Vec<_>>(),
            rebuilt.prefix_filter_words().collect::<Vec<_>>()
        );
        let recovered = recover_with_prefix_filter(run);
        assert_eq!(recovered.logical_len(), run.logical_len());
        assert_eq!(recovered.payload_bytes(), run.payload_bytes());
        assert_eq!(recovered.len(), run.len());
        assert_eq!(recovered.key_range(), run.key_range());
        assert_eq!(settled(&recovered), settled(run));
    }
}
