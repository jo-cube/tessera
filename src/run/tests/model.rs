//! The run layer's reference models. Keys come from the shared edge
//! generator and every encoding is drawn; expected results come from the
//! generated records alone.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Owned, build_with, case_keys, edge_builder, edge_records, owned_record};
use crate::PrefixFilter;
use crate::block::Value;
use crate::chunk::ChunkPool;
use crate::run::{
    Codec, CompactLimits, Encoding, LogicalWorkspace, MergeCursor, MergeWorkspace,
    PersistedFilters, ReadWorkspace, Run, RunSet, RunView, SharedDictionary, compact, latest_in,
};
use crate::test_support::{Rng, near};

/// Bounds a collecting loop, so a cursor that stops advancing fails.
const RECORD_BOUND: usize = 200_000;

fn dictionary() -> Arc<SharedDictionary> {
    super::dictionary::trained(5, Arc::default())
}

const RULES: [PrefixFilter; 8] = [
    PrefixFilter::None,
    PrefixFilter::Prefix(1),
    PrefixFilter::Prefix(3),
    PrefixFilter::Segments {
        delim: 0xff,
        count: 1,
    },
    PrefixFilter::Segments {
        delim: b'/',
        count: 2,
    },
    PrefixFilter::SegmentsUpTo {
        delim: 0xff,
        count: 2,
    },
    PrefixFilter::SegmentsUpTo {
        delim: b'/',
        count: 2,
    },
    PrefixFilter::SegmentsUpTo {
        delim: b'/',
        count: 3,
    },
];

/// The newest version of each key.
fn newest(records: &[Owned]) -> BTreeMap<&[u8], &Owned> {
    let mut newest = BTreeMap::new();
    for record in records {
        newest.entry(record.0.as_slice()).or_insert(record);
    }
    newest
}

fn value_of(value: Value<'_>) -> Option<Vec<u8>> {
    match value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    }
}

fn versions(run: &Run<Vec<u8>>, ws: &mut ReadWorkspace) -> Vec<Owned> {
    let mut cursor = run.cursor(ws);
    let mut out = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        out.push(owned_record(record));
        assert!(out.len() <= RECORD_BOUND, "cursor did not terminate");
    }
    out
}

/// Builds single runs of every encoding over edge keys, version chains,
/// tombstones, empty and oversized values and extreme sequence numbers,
/// with a partition rule drawn per run. One workspace serves every read, so
/// stale state from a differently encoded block would show. Building the
/// same records again gives the same bytes. Each run, and
/// its bytes reloaded with its filters under the rule that built them,
/// under another rule and with no filters:
/// - iterates exactly the records, and reports their count and key range;
/// - finds the newest version of every key, by lookup, view and batch, and
///   nothing for probes near them, at every block boundary;
/// - never has a key or partition filter rule out a present key, and never
///   probes a partition filter another rule built;
/// - seeks and prefix scans from every key and probe, through one cursor
///   repositioned in any direction and read partway, with `peek` agreeing.
fn runs(seed: u64, cases: usize) {
    let dictionary = dictionary();
    let mut rng = Rng(seed);
    let mut ws = ReadWorkspace::new();
    // Runs with a usable partition filter, with a key spanning blocks, with
    // a key at the limit, and with no records.
    let mut reach = [0; 4];
    for case in 0..cases {
        let count = 1 + rng.below(300);
        let mut keys = case_keys(&mut rng, count);
        // Include delimited edge keys: fewer than count delimiters, empty
        // segments, and a trailing delimiter.
        if case % 2 == 0 {
            for extra in [
                &b"/"[..],
                b"//",
                b"/a/",
                b"a/",
                b"a//b",
                b"a/b/",
                b"a/b/c/",
                b"a/b0",
                b"a/c/d/e",
            ] {
                keys.push(extra.to_vec());
            }
            keys.sort();
            keys.dedup();
        }
        let share = 1 + rng.below(4);
        let mut records = edge_records(&mut rng, &keys, u64::MAX, |rng| rng.below(share) == 0);
        if case % 16 == 15 {
            records.clear();
        }
        let mut again = rng;
        let (mut builder, encoding) = edge_builder(&mut rng, &dictionary);
        let rule = RULES[rng.below(RULES.len())];
        let bottom = rng.below(2) == 0;
        builder.prefix_filter(rule, bottom);
        let run = build_with(builder, &records);
        let context = format!("case {case} {encoding} {rule:?} bottom={bottom}");
        let (mut builder, _) = edge_builder(&mut again, &dictionary);
        builder.prefix_filter(rule, bottom);
        let rebuilt = build_with(builder, &records);
        assert_eq!(rebuilt.as_bytes(), run.as_bytes(), "{context}");
        let newest = newest(&records);
        reach[0] += usize::from(run.prefix_filter().is_some());
        reach[1] += usize::from(run.block_count() > newest.len());
        reach[2] += usize::from(
            keys.iter()
                .any(|key| key.len() == crate::block::MAX_KEY_LEN),
        );
        reach[3] += usize::from(records.is_empty());

        let key_words: Vec<u8> = run.filter_words().flatten().collect();
        let prefix_words: Vec<u8> = run.prefix_filter_words().flatten().collect();
        let tag = run.prefix_filter().map_or(0, |pf| pf.tag());
        let dict = (run.view().dictionary_id != 0).then(|| Arc::clone(&dictionary));
        let reload = |keys: &[u8], prefix: &[u8], tag| {
            let filters = PersistedFilters { keys, prefix, tag };
            let bytes = run.as_bytes().into_owned();
            Run::recover_persisted(bytes, filters, &ChunkPool::new(0), dict.clone())
                .unwrap()
                .0
        };
        let other = RULES[(RULES.iter().position(|r| *r == rule).unwrap() + 1) % RULES.len()];
        let reloaded = [reload(&key_words, &prefix_words, tag), reload(&[], &[], 0)];
        assert_eq!(reloaded[0].filter_bytes(), run.filter_bytes(), "{context}");
        assert_eq!(
            reloaded[0].prefix_filter_bytes(),
            run.prefix_filter_bytes(),
            "{context}"
        );
        assert_eq!(reloaded[1].filter_bytes(), 0, "{context}");
        assert_eq!(reloaded[1].prefix_filter_bytes(), 0, "{context}");

        let mut probes: Vec<Vec<u8>> = keys.clone();
        probes.extend((0..64).map(|_| near(&mut rng, &keys)));
        probes.sort();
        probes.dedup();

        for (index, read) in [&run].into_iter().chain(&reloaded).enumerate() {
            let context = format!("{context} read {index}");
            assert_eq!(read.len(), records.len(), "{context}");
            if index > 0 {
                assert_eq!(versions(read, &mut ws), records, "{context}");
            }
            let range = read.key_range().map(|r| (r.min.to_vec(), r.max.to_vec()));
            let expected = records
                .first()
                .map(|first| (first.0.clone(), records.last().unwrap().0.clone()));
            assert_eq!(range, expected, "{context}");

            // A probe under another rule's tag is never excluded.
            if other != PrefixFilter::None {
                assert!(
                    !read
                        .excludes_prefix(
                            &crate::run::PrefixProbe::single(other.tag(), rng.next(),)
                        ),
                    "{context}"
                );
            }
            for probe in &probes {
                let want = newest.get(probe.as_slice()).map(|r| (r.1, r.2.clone()));
                let found = read
                    .get(probe, &mut ws)
                    .unwrap()
                    .map(|v| (v.seq, value_of(v.value)));
                assert_eq!(found, want, "{context} {probe:02x?}");
                let viewed = read.view().get(probe, &mut ws).unwrap().map(|v| v.seq);
                assert_eq!(viewed, want.as_ref().map(|w| w.0), "{context}");
                if want.is_some() {
                    assert!(!read.excludes(probe, &mut None), "{context} {probe:02x?}");
                    if let Some(p) = rule.probe(probe) {
                        assert!(!read.excludes_prefix(&p), "{context} {probe:02x?}");
                    }
                    // Every coarse level prefix of a present key is never excluded,
                    // and a range whose bounds share only that coarse level never
                    // excludes the run either.
                    if let PrefixFilter::SegmentsUpTo { delim, count } = rule {
                        for level in 1..=count {
                            if let Some(slice) = crate::engine::segments_slice(probe, delim, level)
                            {
                                let mut prefix = slice.to_vec();
                                prefix.push(delim);
                                let p = rule.probe(&prefix).unwrap();
                                assert!(
                                    !read.excludes_prefix(&p),
                                    "{context} L{level} {prefix:02x?}"
                                );
                                // Two range bounds `[prefix + "0", prefix + "z"]`
                                // whose LCP is exactly `prefix` (coarse level only).
                                let mut lo = prefix.clone();
                                lo.push(0x00);
                                let mut hi = prefix.clone();
                                hi.push(0xff);
                                let shared = lo.iter().zip(&hi).take_while(|(a, b)| a == b).count();
                                let rp = rule.probe(&lo[..shared]).unwrap();
                                assert!(
                                    !read.excludes_prefix(&rp),
                                    "{context} range L{level} {prefix:02x?}"
                                );
                            }
                        }
                    }
                }
            }
            // A batch reports every key it finds; absent keys may go unreported.
            let order: Vec<usize> = (0..probes.len()).collect();
            let mut batch = vec![None; probes.len()];
            read.view()
                .get_many(&probes, &order, &mut ws, |at, version| {
                    batch[at] = version.map(|v| v.seq);
                })
                .unwrap();
            for (probe, found) in probes.iter().zip(batch) {
                let want = newest.get(probe.as_slice()).map(|r| r.1);
                assert_eq!(found, want, "{context} batch {probe:02x?}");
            }
        }

        assert_eq!(versions(&run, &mut ws), records, "{context}");
        let mut cursor = run.cursor(&mut ws);
        // A seek to every key, peeked twice and read or left peeked, so
        // the next seek discards a peeked record.
        for key in &keys {
            cursor.seek(key).unwrap();
            let want = records.iter().find(|r| r.0 >= *key);
            for _ in 0..2 {
                let peeked = cursor.peek().unwrap().map(owned_record);
                assert_eq!(peeked.as_ref(), want, "{context} seek {key:02x?}");
            }
            if rng.below(2) == 0 {
                let found = cursor.next_record().unwrap().map(owned_record);
                assert_eq!(found.as_ref(), want, "{context} seek {key:02x?}");
            }
        }
        for _ in 0..80 {
            let probe = near(&mut rng, &keys);
            let prefix = rng.below(2) == 0;
            let wanted: Vec<&Owned> = if prefix {
                cursor.seek_prefix(&probe).unwrap();
                records.iter().filter(|r| r.0.starts_with(&probe)).collect()
            } else {
                cursor.seek(&probe).unwrap();
                records.iter().filter(|r| r.0 >= probe).collect()
            };
            let limit = match rng.below(3) {
                0 => wanted.len(),
                1 => rng.below(wanted.len() + 1),
                _ => wanted.len().min(rng.below(8)),
            };
            let context = format!("{context} probe {probe:02x?} prefix {prefix}");
            for want in &wanted[..limit] {
                if rng.below(4) == 0 {
                    let peeked = cursor.peek().unwrap().map(owned_record);
                    assert_eq!(peeked.as_ref(), Some(*want), "{context}");
                }
                let found = cursor.next_record().unwrap().map(owned_record);
                assert_eq!(found.as_ref(), Some(*want), "{context}");
            }
            if limit == wanted.len() {
                for _ in 0..2 {
                    assert_eq!(cursor.peek().unwrap(), None, "{context}");
                    assert_eq!(cursor.next_record().unwrap(), None, "{context}");
                }
            }
        }
    }
    assert!(reach.iter().all(|&n| n > 0), "{reach:?}");
}

#[test]
fn runs_read_like_their_records_in_every_encoding() {
    runs(0x7275_6e73, 40);
}

#[test]
#[ignore = "long run model campaign"]
fn long_runs_read_like_their_records_in_every_encoding() {
    runs(crate::test_support::campaign_seed(0x7275_6e73), 400);
}

/// The merged stream of `inputs`: internal order, then input order for
/// copies of one version.
fn merged(inputs: &[Vec<Owned>]) -> Vec<Owned> {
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

/// The latest state of `inputs`: each key's newest version, tombstones
/// included.
fn latest(inputs: &[Vec<Owned>]) -> Vec<Owned> {
    newest(&merged(inputs)).into_values().cloned().collect()
}

fn live(latest: &[Owned]) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
    latest
        .iter()
        .filter_map(|(key, seq, value)| Some((key.clone(), *seq, value.clone()?)))
        .collect()
}

fn limits(rng: &mut Rng, zero_seq: bool) -> CompactLimits {
    let encoding = [
        Codec::None.into(),
        Codec::Zstd.into(),
        Encoding {
            codec: Codec::Zstd,
            raw_literals: true,
        },
    ][rng.below(3)];
    CompactLimits {
        target_run_len: [64, 4096, usize::MAX][rng.below(3)],
        max_workspace_bytes: usize::MAX,
        encoding,
        target_block_compressed: [64, 256, 4096][rng.below(3)],
        zero_seq,
        copy_forward: zero_seq && rng.below(2) == 0,
    }
}

fn physical(runs: &[Run<Vec<u8>>], ws: &mut ReadWorkspace) -> Vec<Owned> {
    runs.iter().flat_map(|run| versions(run, ws)).collect()
}

/// Builds up to eight runs of every encoding over one pool of edge keys,
/// some confined to a slice of it so that ranges are often disjoint, with
/// sequence numbers shared across runs so that copies of a version occur.
/// The set:
/// - merges into every version in internal order, copies in input order;
/// - reads its latest state by scan and lookup, a lookup decoding no run
///   whose range excludes the key, and by a lookup that visits the runs in
///   order and stops once no later run can hold a newer version;
/// - seeks and prefix scans, merged and latest, through long-lived cursors
///   repositioned in any direction and read partway;
/// - compacts into ascending disjoint runs of any encoding that hold each
///   key's newest version, tombstones only where kept, and compacts again
///   into the bottom level, copying settled blocks forward or not, to runs
///   whose records all have sequence 0.
fn run_sets(seed: u64, cases: usize) {
    let dictionary = dictionary();
    let mut rng = Rng(seed);
    let mut ws = ReadWorkspace::new();
    let mut logical = LogicalWorkspace::new();
    let mut merge = MergeWorkspace::new();
    for case in 0..cases {
        let count = 2 + rng.below(200);
        let keys = case_keys(&mut rng, count);
        let mut inputs = Vec::new();
        for _ in 0..rng.below(9) {
            let records = if rng.below(3) == 0 {
                let start = rng.below(keys.len());
                let end = (start + 1 + rng.below(keys.len() / 4 + 1)).min(keys.len());
                edge_records(&mut rng, &keys[start..end], 64, |rng| rng.below(2) == 0)
            } else {
                let share = 1 + rng.below(6);
                edge_records(&mut rng, &keys, 64, |rng| rng.below(share) == 0)
            };
            inputs.push(records);
        }
        let mut encodings = Vec::new();
        let runs: Vec<Run<Vec<u8>>> = inputs
            .iter()
            .map(|records| {
                let (builder, encoding) = edge_builder(&mut rng, &dictionary);
                encodings.push(encoding);
                build_with(builder, records)
            })
            .collect();
        let context = format!("case {case} {encodings:?}");
        let views: Vec<RunView<'_>> = runs.iter().map(Run::view).collect();
        let all = merged(&inputs);
        let latest = latest(&inputs);
        let live = live(&latest);

        let mut cursor = MergeCursor::new(views.clone(), &mut merge);
        for _ in 0..40 {
            let probe = near(&mut rng, &keys);
            let prefix = rng.below(2) == 0;
            let wanted: Vec<&Owned> = if prefix {
                cursor.seek_prefix(&probe, None).unwrap();
                all.iter().filter(|r| r.0.starts_with(&probe)).collect()
            } else {
                cursor.seek(&probe).unwrap();
                all.iter().filter(|r| r.0 >= probe).collect()
            };
            let limit = match rng.below(2) {
                0 => wanted.len(),
                _ => wanted.len().min(rng.below(12)),
            };
            for want in &wanted[..limit] {
                let found = cursor.next_record().unwrap().map(owned_record);
                assert_eq!(found.as_ref(), Some(*want), "{context} merge {probe:02x?}");
            }
            if limit == wanted.len() {
                for _ in 0..2 {
                    assert!(cursor.next_record().unwrap().is_none(), "{context}");
                }
            }
        }
        // A new cursor on the workspace forgets the last one's prefix.
        let mut cursor = MergeCursor::new(views.clone(), &mut merge);
        let mut found = Vec::new();
        while let Some(record) = cursor.next_record().unwrap() {
            found.push(owned_record(record));
            assert!(found.len() <= RECORD_BOUND, "merge did not terminate");
        }
        assert_eq!(found, all, "{context}");
        drop(cursor);

        let set = RunSet::new(&views);
        let mut probes = keys.clone();
        probes.extend((0..64).map(|_| near(&mut rng, &keys)));
        for probe in &probes {
            let holding = inputs
                .iter()
                .filter(|records| {
                    records.first().is_some_and(|first| first.0 <= *probe)
                        && records.last().is_some_and(|last| last.0 >= *probe)
                })
                .count() as u64;
            let before = logical.blocks_loaded();
            let found = set
                .get(probe, &mut logical)
                .unwrap()
                .map(|v| (v.seq, v.value.to_vec()));
            assert!(
                logical.blocks_loaded() - before <= holding,
                "{context} {probe:02x?}"
            );
            let want = live
                .iter()
                .find(|r| r.0 == *probe)
                .map(|r| (r.1, r.2.clone()));
            assert_eq!(found, want, "{context} {probe:02x?}");
            let bounded = latest_in(&runs, probe, &mut logical)
                .unwrap()
                .map(|v| (v.seq, v.value.to_vec()));
            assert_eq!(bounded, want, "{context} newest first {probe:02x?}");
        }
        let mut cursor = set.cursor(&mut logical);
        let mut scanned = Vec::new();
        while let Some(record) = cursor.next_record().unwrap() {
            scanned.push((record.key.to_vec(), record.seq, record.value.to_vec()));
            assert!(scanned.len() <= RECORD_BOUND, "scan did not terminate");
        }
        assert_eq!(scanned, live, "{context}");
        let mut probe = Vec::new();
        for _ in 0..40 {
            // Sometimes the same key again: a key decided before a seek
            // must not hide it after.
            if rng.below(4) != 0 {
                probe = near(&mut rng, &keys);
            }
            let prefix = rng.below(2) == 0;
            let wanted: Vec<_> = if prefix {
                cursor.seek_prefix(&probe, None).unwrap();
                live.iter().filter(|r| r.0.starts_with(&probe)).collect()
            } else {
                cursor.seek(&probe).unwrap();
                live.iter().filter(|r| r.0 >= probe).collect()
            };
            let limit = match rng.below(2) {
                0 => wanted.len(),
                _ => wanted.len().min(rng.below(8)),
            };
            for want in &wanted[..limit] {
                let found = cursor
                    .next_record()
                    .unwrap()
                    .map(|r| (r.key.to_vec(), r.seq, r.value.to_vec()));
                assert_eq!(found.as_ref(), Some(*want), "{context} {probe:02x?}");
            }
            if limit == wanted.len() {
                for _ in 0..2 {
                    assert!(cursor.next_record().unwrap().is_none(), "{context}");
                }
            }
        }
        drop(cursor);

        let keep = rng.below(2) == 0;
        let once = compact(&views, |_| keep, limits(&mut rng, false), &mut merge).unwrap();
        let kept: Vec<Owned> = latest
            .iter()
            .filter(|r| keep || r.2.is_some())
            .cloned()
            .collect();
        assert_eq!(physical(&once.runs, &mut ws), kept, "{context} keep {keep}");
        for pair in once.runs.windows(2) {
            let (left, right) = (pair[0].key_range().unwrap(), pair[1].key_range().unwrap());
            assert!(left.max < right.min, "{context}");
        }
        let once: Vec<RunView<'_>> = once.runs.iter().map(Run::view).collect();
        let bottom = compact(&once, |_| false, limits(&mut rng, true), &mut merge).unwrap();
        let settled: Vec<Owned> = live
            .iter()
            .map(|r| (r.0.clone(), 0, Some(r.2.clone())))
            .collect();
        assert_eq!(physical(&bottom.runs, &mut ws), settled, "{context}");
        let bottom: Vec<RunView<'_>> = bottom.runs.iter().map(Run::view).collect();
        let again = compact(&bottom, |_| false, limits(&mut rng, true), &mut merge).unwrap();
        assert_eq!(physical(&again.runs, &mut ws), settled, "{context}");
    }
}

#[test]
fn run_sets_merge_read_latest_and_compact_like_their_records() {
    run_sets(0x7365_7473, 32);
}

#[test]
#[ignore = "long run set model campaign"]
fn long_run_sets_merge_read_latest_and_compact_like_their_records() {
    run_sets(crate::test_support::campaign_seed(0x7365_7473), 800);
}
