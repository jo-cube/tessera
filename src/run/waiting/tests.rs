use super::*;
use super::{gather::gather, values::Flush};
use crate::run::{ReadWorkspace, Run};
use std::collections::BTreeMap;

type Map = BTreeMap<Vec<u8>, (u64, Option<Vec<u8>>)>;

fn own(value: Value<'_>) -> Option<Vec<u8>> {
    match value {
        Value::Bytes(v) => Some(v.to_vec()),
        Value::Tombstone => None,
    }
}

fn check(streams: &[Stream], packed: &[Run<Vec<u8>>], at: u64, expected: &Map) {
    let mut all = Map::new();
    for file in packed {
        let mut workspace = ReadWorkspace::default();
        let mut cursor = file.cursor(&mut workspace);
        while let Some(r) = cursor.next_record().unwrap() {
            if r.seq <= at && all.get(r.key).is_none_or(|(seq, _)| *seq < r.seq) {
                all.insert(r.key.to_vec(), (r.seq, own(r.value)));
            }
        }
    }
    let mut scan = Scan::new(streams, &[], at).unwrap();
    let mut reader = Reader::default();
    let mut previous: Option<Vec<u8>> = None;
    while let Some(r) = scan.next().unwrap() {
        assert!(previous.as_deref().is_none_or(|k| k < r.key));
        previous = Some(r.key.to_vec());
        let found = reader.get(streams, r.key, at).unwrap().unwrap();
        assert_eq!((found.seq, found.value), (r.seq, r.value));
        if all.get(r.key).is_none_or(|(seq, _)| *seq < r.seq) {
            all.insert(r.key.to_vec(), (r.seq, own(r.value)));
        }
    }
    assert!(reader.get(streams, b"absent", at).unwrap().is_none());
    assert!(all == *expected);
}

#[test]
fn snapshots_and_partial_jobs_preserve_the_ordered_map() {
    let pool = ChunkPool::new(0);
    let mut seed = 123456789u64;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed as usize
    };
    let mut streams = vec![];
    let mut packed = vec![];
    let mut model = Map::new();
    let mut seq = u64::from(u32::MAX);
    let mut pinned = None;
    let mut flush = Flush::new(Codec::Zstd, None);
    for step in 0..64 {
        let mut rows = vec![];
        let before = model.clone();
        let at = seq;
        for i in 0..100 {
            let id = random() % 128;
            let k = vec![
                id as u8;
                match id {
                    0 => 0,
                    1 => crate::block::MAX_KEY_LEN,
                    _ => id % 31 + 1,
                }
            ];
            let n = match random() % 48 {
                0 => 70000,
                1 => 32703,
                2 => 65534,
                _ => random() % 320,
            };
            let v = (!random().is_multiple_of(5)).then(|| vec![i as u8; n]);
            seq += 1;
            model.insert(k.clone(), (seq, v.clone()));
            rows.push((k, seq, v));
        }
        rows.sort_by(|a, b| cmp_internal(&a.0, a.1, &b.0, b.1));
        let stream = flush
            .flush(
                &pool,
                0,
                rows.iter().map(|(k, s, v)| Record {
                    key: k,
                    seq: *s,
                    value: v.as_deref().map_or(Value::Tombstone, Value::Bytes),
                }),
            )
            .unwrap();
        streams.push(stream);
        check(&streams, &packed, at, &before);
        if step % 11 == 0 {
            pinned = Some((streams.clone(), packed.clone(), seq, model.clone()));
        }
        while !streams.is_empty() && !random().is_multiple_of(3) {
            let mut selected = Vec::new();
            for _ in 0..=random() % streams.len() {
                selected.push(streams.swap_remove(random() % streams.len()));
            }
            if random().is_multiple_of(3) {
                packed.push(
                    gather(&pool, &selected, None, |_| true, |_, s| s)
                        .unwrap()
                        .0,
                );
            } else {
                streams.push(merge(&pool, &selected, |_| true).unwrap());
            }
        }
        check(&streams, &packed, seq, &model);
        if let Some((runs, files, s, expected)) = &pinned {
            check(runs, files, *s, expected);
        }
    }
    drop((streams, packed, pinned));
    assert_eq!(pool.ledger().used(), 0);
}

#[test]
fn complete_coverage_settles_values_and_checks_identical_versions() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let mut make = |v| {
        flush
            .flush(
                &pool,
                0,
                (0..130).map(|i| Record {
                    key: if i == 0 { b"a" } else { b"b" },
                    seq: u64::MAX - i,
                    value: if i == 0 { Value::Tombstone } else { v },
                }),
            )
            .unwrap()
    };
    let a = make(Value::Bytes(b""));
    let b = make(Value::Bytes(b"value"));
    let mut reader = Reader::default();
    assert_eq!(
        reader
            .get(std::slice::from_ref(&a), b"b", u64::MAX - 100)
            .unwrap()
            .unwrap()
            .seq,
        u64::MAX - 100
    );
    assert!(matches!(
        merge(&pool, &[a.clone(), b], |_| true),
        Err(Error::Read(ReadError::ConflictingCopies(_)))
    ));
    let merged = merge(&pool, &[a.clone(), a], |_| false).unwrap();
    assert_eq!(merged.n, 1);
    let (run, _) = gather(&pool, &[merged], None, |_| false, |_, _| 0).unwrap();
    assert_eq!(
        run.get(b"b", &mut ReadWorkspace::default()).unwrap(),
        Some(Version {
            seq: 0,
            value: Value::Bytes(b"")
        })
    );
}

#[test]
fn pooled_values_are_pinned_and_damaged_pages_fail_closed() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let data = vec![31; 30000];
    let mut streams: Vec<_> = (0..48u8)
        .map(|i| {
            flush
                .flush(
                    &pool,
                    0,
                    std::iter::once(Record {
                        key: &[i],
                        seq: 1,
                        value: Value::Bytes(&data),
                    }),
                )
                .unwrap()
        })
        .collect();
    let merged = merge(&pool, &streams, |_| true).unwrap();
    assert_eq!(pool.accounting().1, crate::chunk::CHUNK_BYTES);
    let snapshot = merged.clone();
    let (packed, loads) = gather(&pool, &[merged], None, |_| false, |_, _| 0).unwrap();
    assert_eq!(loads, 48);
    assert_eq!(pool.accounting().1, crate::chunk::CHUNK_BYTES);
    drop(snapshot);
    assert_eq!(pool.accounting().1, 0);
    drop(packed);
    let mut broken = streams.pop().unwrap();
    Arc::get_mut(&mut broken).unwrap().sources[0].damage();
    assert!(matches!(
        gather(&pool, &[broken], None, |_| true, |_, s| s),
        Err(Error::Read(ReadError::Corrupt(_)))
    ));
    let mut bad = streams.pop().unwrap();
    Arc::get_mut(&mut bad).unwrap().data[0] ^= 1;
    assert!(matches!(
        merge(&pool, &[bad], |_| true),
        Err(Error::Read(ReadError::Corrupt(_)))
    ));
    drop(streams);
    assert_eq!(pool.ledger().used(), 0);
}

#[test]
fn interleaved_scans_bound_page_decoding_and_preserve_values() {
    for codec in [Codec::None, Codec::Zstd] {
        let pool = ChunkPool::new(0);
        let mut flush = Flush::new(codec, None);
        // Four rows share each source page, and key order alternates sources.
        // The second fan-in exceeds the scan cache and exercises eviction.
        for sources in [48u8, 80] {
            let data = vec![31; 7000];
            let streams: Vec<_> = (0..sources)
                .map(|i| {
                    let keys: Vec<_> = (0..4u8).map(|j| [j, i]).collect();
                    flush
                        .flush(
                            &pool,
                            0,
                            keys.iter().map(|key| Record {
                                key,
                                seq: 1,
                                value: Value::Bytes(&data),
                            }),
                        )
                        .unwrap()
                })
                .collect();
            let merged = merge(&pool, &streams, |_| true).unwrap();
            let inputs = [merged];
            let mut scan = Scan::new(&inputs, &[], u64::MAX).unwrap();
            for j in 0..4u8 {
                for i in 0..sources {
                    let record = scan.next().unwrap().unwrap();
                    assert_eq!(record.key, [j, i]);
                    assert_eq!(record.value, Value::Bytes(&data));
                }
            }
            assert!(scan.next().unwrap().is_none());
            assert!(scan.decoder.cached_bytes() <= 2 << 20);
            if sources == 48 {
                assert_eq!(scan.decoder.loads, usize::from(sources));
            }
        }
    }
}

#[test]
fn a_page_survives_cuts_and_a_fast_neighbour() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let quiet = flush
        .flush(
            &pool,
            0,
            [b"a", b"z"].into_iter().map(|key| Record {
                key,
                seq: 2,
                value: Value::Bytes(key),
            }),
        )
        .unwrap();
    let parts = partition(&pool, &quiet, &[b"m".to_vec(), b"m".to_vec()], true).unwrap();
    assert_eq!(parts[1].0, 2);
    drop(quiet);
    let hot = flush
        .flush(
            &pool,
            0,
            (0..2560).map(|i| Record {
                key: b"b",
                seq: 3000 - i,
                value: Value::Bytes(b"value"),
            }),
        )
        .unwrap();
    let mut decoder = Values::scan();
    let a = Position::seek(&parts[0].1, &[]).unwrap().unwrap();
    assert_eq!(decoder.load(&a).unwrap(), Value::Bytes(b"a"));
    let mut b = Position::seek(&hot, &[]).unwrap().unwrap();
    loop {
        assert_eq!(decoder.load(&b).unwrap(), Value::Bytes(b"value"));
        if !b.advance().unwrap() {
            break;
        }
    }
    let z = Position::seek(&parts[1].1, &[]).unwrap().unwrap();
    assert_eq!(decoder.load(&z).unwrap(), Value::Bytes(b"z"));
    assert_eq!(decoder.loads(), 81);
}
