//! The reference model of a single run. Keys come from the shared edge
//! generator and every encoding is drawn; expected results come from the
//! generated records alone.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{Owned, build_with, case_keys, edge_builder, edge_records, owned_record};
use crate::PrefixFilter;
use crate::block::Value;
use crate::chunk::ChunkPool;
use crate::run::{LookupWorkspace, PersistedFilters, ReadWorkspace, Run, SharedDictionary};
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

fn value_of(value: Value<'_>) -> Option<Vec<u8>> {
    match value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    }
}

fn scan(run: &Run, ws: &mut ReadWorkspace) -> Vec<Owned> {
    let mut cursor = run.cursor(ws);
    let mut out = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        out.push(owned_record(record));
        assert!(out.len() <= RECORD_BOUND, "cursor did not terminate");
    }
    out
}

/// Builds single runs of every encoding over edge keys, tombstones,
/// empty and oversized values,
/// with a partition rule drawn per run. One workspace serves every read, so
/// stale state from a differently encoded block would show. Building the
/// same records again gives the same bytes. Each run, and
/// its bytes reloaded with its filters under the rule that built them,
/// under another rule and with no filters:
/// - iterates exactly the records, and reports their count and key range;
/// - finds every key, by lookup, view and batch, and
///   nothing for probes near them, at every block boundary;
/// - never has a key or partition filter rule out a present key, and never
///   probes a partition filter another rule built;
/// - seeks and prefix scans from every key and probe, through one cursor
///   repositioned in any direction and read partway, with `peek` agreeing.
fn runs(seed: u64, cases: usize) {
    let dictionary = dictionary();
    let mut rng = Rng(seed);
    let mut ws = ReadWorkspace::new();
    let mut lookups = LookupWorkspace::default();
    // Runs with a usable partition filter, with several blocks, with
    // a key at the limit, and with no records.
    let mut reach = [0; 4];
    // Absent keys, and those a key filter ruled out.
    let mut absent = [0; 2];
    // Also exercise adaptive layouts with and without prepared tables.
    for case in 0..cases + 4 {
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
        let mut records = edge_records(&mut rng, &keys, |rng| rng.below(share) == 0);
        if case % 16 == 15 {
            records.clear();
        }
        if case >= cases {
            records = (0..320)
                .map(|i| {
                    let key = format!("item/{i:04}");
                    let label = if i % 7 == 6 { "label" } else { "title" };
                    let body = "ab".repeat(160);
                    let n = i % 31;
                    let text = match case - cases {
                        0 | 1 => format!(r#"{{"key":"{key}","{label}":"{body}","n":{n}}}"#),
                        2 => format!("{label}\t{body}\t{n}\tend"),
                        _ => format!("{label}={body};n={n};key={key};"),
                    };
                    let value = (i != 133).then(|| text.into_bytes());
                    (key.into_bytes(), value)
                })
                .collect();
            keys = records.iter().map(|r| r.0.clone()).collect();
        }
        let make = |rng: &mut Rng| {
            if case < cases {
                return edge_builder(rng, &dictionary);
            }
            let mut builder = crate::run::RunBuilder::new(crate::run::Codec::Zstd);
            builder.set_dictionary(((case - cases) % 2 == 1).then_some(&dictionary));
            (builder, String::from("repeated fields"))
        };
        let mut again = rng;
        let (mut builder, encoding) = make(&mut rng);
        let rule = RULES[rng.below(RULES.len())];
        let bottom = rng.below(2) == 0;
        builder.prefix_filter(rule, bottom);
        let run = build_with(builder, &records);
        if case >= cases {
            assert!(run.has_columns());
        }
        let context = format!("case {case} {encoding} {rule:?} bottom={bottom}");
        let (mut builder, _) = make(&mut again);
        builder.prefix_filter(rule, bottom);
        let rebuilt = build_with(builder, &records);
        assert_eq!(rebuilt.as_bytes(), run.as_bytes(), "{context}");
        let by_key: BTreeMap<_, _> = records.iter().map(|(k, v)| (k.as_slice(), v)).collect();
        reach[0] += usize::from(run.prefix_filter().is_some());
        reach[1] += usize::from(run.block_count() > 1);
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
            let bytes = run.as_bytes();
            Run::recover_persisted(bytes, filters, &ChunkPool::new(0), dict.clone()).unwrap()
        };
        if case >= cases {
            let mut bytes = run.as_bytes();
            for at in 0..bytes.len() {
                assert!(
                    Run::recover_with(&bytes[..at], &[], &ChunkPool::new(0), dict.clone()).is_err()
                );
                bytes[at] ^= 1;
                assert!(
                    Run::recover_with(&bytes, &[], &ChunkPool::new(0), dict.clone()).is_err(),
                    "changed byte {at}"
                );
                bytes[at] ^= 1;
            }
        }
        let other = RULES[(RULES.iter().position(|r| *r == rule).unwrap() + 1) % RULES.len()];
        let reloaded = [reload(&key_words, &prefix_words, tag), reload(&[], &[], 0)];
        assert_eq!(
            reloaded[0].column_expansion(),
            run.column_expansion(),
            "{context}"
        );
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
                assert_eq!(scan(read, &mut ws), records, "{context}");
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
                let want = by_key.get(probe.as_slice()).copied().cloned();
                let found = read.get(probe, &mut lookups).unwrap().map(value_of);
                assert_eq!(found, want, "{context} {probe:02x?}");
                let viewed = read.view().get(probe, &mut lookups).unwrap().map(value_of);
                assert_eq!(viewed, want, "{context}");
                let excluded = read.excludes(probe, &mut None);
                if want.is_none() && read.filter_bytes() > 0 {
                    absent[0] += 1;
                    absent[1] += usize::from(excluded);
                }
                if want.is_some() {
                    assert!(!excluded, "{context} {probe:02x?}");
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
                    batch[at] = version.map(value_of);
                })
                .unwrap();
            for (probe, found) in probes.iter().zip(batch) {
                let want = by_key.get(probe.as_slice()).copied().cloned();
                assert_eq!(found, want, "{context} batch {probe:02x?}");
            }
        }

        assert_eq!(scan(&run, &mut ws), records, "{context}");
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
    assert!(absent[1] * 100 > absent[0] * 97, "{absent:?}");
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
