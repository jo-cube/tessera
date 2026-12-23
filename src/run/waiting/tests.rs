use super::*;
use crate::PrefixFilter;
use crate::block::Version;
use crate::run::logical::conflict;

/// A sequence-bearing reference for standalone histories, including
/// multiple versions within one file and copies in arbitrary input order.
pub(super) struct History {
    at: u64,
    previous: Option<(Meta, usize)>,
    copies: [Decoder; 2],
}

impl Default for History {
    fn default() -> Self {
        Self {
            at: u64::MAX,
            previous: None,
            copies: Default::default(),
        }
    }
}

impl History {
    pub(super) fn begin(&mut self) {
        self.previous = None;
    }
    pub(super) fn check(
        &mut self,
        runs: &[Stream],
        head: &Head<'_>,
        key: &[u8],
    ) -> Result<bool, Error> {
        let m = head.cursor.meta;
        if m.seq != 0
            && let Some((last, k)) = self.previous.replace((m, head.input))
            && last.seq == m.seq
        {
            let [a, b] = &mut self.copies;
            if a.value(runs, k, last)? != b.value(runs, head.input, m)? {
                return Err(conflict(key, m.seq, head.input.min(k), head.input.max(k)).into());
            }
        }
        Ok(m.seq <= self.at)
    }
}

use super::{gather::gather, values::Flush};
use crate::run::{ReadWorkspace, Run};
use std::collections::BTreeMap;

const ALL: Span<'static> = Span { lo: &[], hi: None };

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
            let original = file.original(r.key);
            if original <= at && all.get(r.key).is_none_or(|(seq, _)| *seq < original) {
                all.insert(r.key.to_vec(), (original, own(r.value)));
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
                rows.iter().map(|(k, s, v)| Record {
                    key: k,
                    seq: *s,
                    value: v.as_deref().map_or(Value::Tombstone, Value::Bytes),
                }),
            )
            .unwrap();
        streams.push(with_history(stream, true));
        check(&streams, &packed, at, &before);
        if step % 11 == 0 {
            pinned = Some((streams.clone(), packed.clone(), seq, model.clone()));
        }
        while !streams.is_empty() && !random().is_multiple_of(3) {
            let mut selected = Vec::new();
            for _ in 0..=random() % streams.len() {
                selected.push(streams.swap_remove(random() % streams.len()));
            }
            let cut = [random() as u8 % 128; 2];
            let spans = [
                Span {
                    lo: &[],
                    hi: Some(&cut),
                },
                Span { lo: &cut, hi: None },
            ];
            let target = [1, 10_000, 1 << 30][random() % 3];
            for span in spans {
                if random().is_multiple_of(3) {
                    packed.push(gather(&pool, &selected, span, None, |_| true).unwrap().0);
                } else {
                    let files = merge(&pool, &selected, span, target, PrefixFilter::None, |_| true)
                        .unwrap();
                    assert!(files.windows(2).all(|w| w[0].last < w[1].last));
                    streams.extend(files);
                }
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
                (0..130).map(|i| Record {
                    key: if i == 0 { b"a" } else { b"b" },
                    seq: u64::MAX - i,
                    value: if i == 0 { Value::Tombstone } else { v },
                }),
            )
            .unwrap()
    };
    let a = with_history(make(Value::Bytes(b"")), true);
    let b = with_history(make(Value::Bytes(b"value")), true);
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
        merge(
            &pool,
            &[a.clone(), b],
            ALL,
            u64::MAX,
            PrefixFilter::None,
            |_| true
        ),
        Err(Error::Read(ReadError::ConflictingCopies(_)))
    ));
    let merged = merge(
        &pool,
        &[a.clone(), a],
        ALL,
        u64::MAX,
        PrefixFilter::None,
        |_| false,
    )
    .unwrap();
    assert_eq!((merged.len(), merged[0].n), (1, 1));
    let (run, _) = gather(&pool, &merged, ALL, None, |_| false).unwrap();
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
                    std::iter::once(Record {
                        key: &[i],
                        seq: 1,
                        value: Value::Bytes(&data),
                    }),
                )
                .unwrap()
        })
        .collect();
    let merged = merge(&pool, &streams, ALL, u64::MAX, PrefixFilter::None, |_| true).unwrap();
    assert_eq!(pool.accounting().1, crate::chunk::CHUNK_BYTES);
    let mut memory = Memory::default();
    for stream in &merged {
        stream.measure(&mut memory);
    }
    assert!(pool.accounting().3 > 0);
    assert_eq!(
        memory.frames,
        48 * (data.len() + crate::run::frame::HEADER_LEN)
    );
    let snapshot = merged.clone();
    let (packed, loads) = gather(&pool, &merged, ALL, None, |_| false).unwrap();
    assert_eq!(loads, 48);
    assert_eq!(pool.accounting().1, crate::chunk::CHUNK_BYTES);
    drop((merged, snapshot));
    assert_eq!(pool.accounting().1, 0);
    drop(packed);
    let mut broken = streams.pop().unwrap();
    Arc::get_mut(&mut broken).unwrap().sources[0].damage();
    assert!(matches!(
        gather(&pool, &[broken], ALL, None, |_| true),
        Err(Error::Read(ReadError::Corrupt(_)))
    ));
    let mut bad = streams.pop().unwrap();
    Arc::get_mut(&mut bad).unwrap().data[0] ^= 1;
    assert!(matches!(
        merge(&pool, &[bad], ALL, u64::MAX, PrefixFilter::None, |_| true),
        Err(Error::Read(ReadError::Corrupt(_)))
    ));
    let mut truncated = streams.pop().unwrap();
    let keys = Arc::get_mut(&mut truncated).unwrap();
    // A short header can be intact while its extended lengths are missing.
    keys.data = vec![0xff; 4].into_boxed_slice();
    keys.index[0].crc = crc32fast::hash(&keys.data);
    assert!(Position::seek(&truncated, b"").is_err());
    drop(truncated);
    drop(streams);
    assert_eq!(pool.ledger().used(), 0);
}

#[test]
fn prepared_waiting_pages_and_packed_blocks_share_a_decoder_dictionary() {
    let pool = ChunkPool::new(0);
    let dict = crate::run::tests::dictionary::trained(3, pool.ledger().clone());
    assert!(dict.waiting.is_some());
    let recovered =
        crate::run::SharedDictionary::new(dict.id, dict.bytes.to_vec(), pool.ledger().clone())
            .unwrap();
    assert!(recovered.waiting.is_some());
    assert_eq!(dict.memory(), recovered.memory());
    drop(recovered);
    assert_eq!(pool.ledger().used(), dict.memory());
    {
        let mut flush = Flush::new(Codec::Zstd, Some(&dict));
        let mut model = Map::new();
        let mut rng = crate::test_support::Rng(81);
        let mut inputs = Vec::new();
        for seq in 1..=8 {
            let mut table = Map::new();
            for _ in 0..80 {
                let key = vec![rng.next() as u8];
                let value = match rng.below(10) {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => Some(vec![seq as u8; 33000]),
                    _ => {
                        Some(b"dictionary vocabulary and reusable metadata ".repeat(rng.below(50)))
                    }
                };
                table.insert(key, (seq, value));
            }
            inputs.push(
                flush
                    .flush(
                        &pool,
                        table.iter().map(|(key, (seq, value))| Record {
                            key,
                            seq: *seq,
                            value: value.as_deref().map_or(Value::Tombstone, Value::Bytes),
                        }),
                    )
                    .unwrap(),
            );
            model.extend(table);
        }
        check(&inputs, &[], u64::MAX, &model);
        let (run, _) = gather(&pool, &inputs, ALL, Some(&dict), |_| true).unwrap();
        check(&[], &[run], u64::MAX, &model);
    }
    drop(dict);
    assert_eq!(pool.ledger().used(), 0);
}

#[test]
fn a_gather_decodes_each_interleaved_source_page_once() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::Zstd, None);
    let streams: Vec<_> = (0..640u32)
        .map(|source| {
            let keys: Vec<_> = (0..32).map(|i| (i * 640 + source).to_be_bytes()).collect();
            flush
                .flush(
                    &pool,
                    keys.iter().map(|key| Record {
                        key,
                        seq: 1,
                        value: Value::Bytes(key),
                    }),
                )
                .unwrap()
        })
        .collect();
    let inputs = merge(&pool, &streams, ALL, u64::MAX, PrefixFilter::None, |_| true).unwrap();
    let (packed, loads) = gather(&pool, &inputs, ALL, None, |_| false).unwrap();
    assert_eq!(loads, streams.len());
    let mut workspace = ReadWorkspace::default();
    let mut cursor = packed.cursor(&mut workspace);
    for i in 0..640u32 * 32 {
        let row = cursor.next_record().unwrap().unwrap();
        assert_eq!(row.key, i.to_be_bytes());
        assert_eq!(row.value, Value::Bytes(row.key));
    }
    assert!(cursor.next_record().unwrap().is_none());
}

#[test]
fn interleaved_scans_bound_page_decoding_and_preserve_values() {
    for codec in [Codec::None, Codec::Zstd] {
        let pool = ChunkPool::new(0);
        let mut flush = Flush::new(codec, None);
        // Four rows share each source page, and key order alternates sources.
        // The second fan-in exceeds the scan cache and exercises eviction.
        for sources in [48u8, 160] {
            let data = vec![31; 3500];
            let streams: Vec<_> = (0..sources)
                .map(|i| {
                    let keys: Vec<_> = (0..4u8).map(|j| [j, i]).collect();
                    flush
                        .flush(
                            &pool,
                            keys.iter().map(|key| Record {
                                key,
                                seq: 1,
                                value: Value::Bytes(&data),
                            }),
                        )
                        .unwrap()
                })
                .collect();
            let inputs =
                merge(&pool, &streams, ALL, u64::MAX, PrefixFilter::None, |_| true).unwrap();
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
fn parts_of_a_file_share_a_cached_page_beside_a_fast_neighbour() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let quiet = flush
        .flush(
            &pool,
            [b"a", b"z"].into_iter().map(|key| Record {
                key,
                seq: 2,
                value: Value::Bytes(key),
            }),
        )
        .unwrap();
    let (below, above) = quiet.around(b"m").unwrap();
    assert_eq!(
        (below, above),
        (Some((b"a".to_vec(), 1)), Some(b"z".to_vec()))
    );
    let hot = flush
        .flush(
            &pool,
            (0..2560).map(|i| Record {
                key: b"b",
                seq: 3000 - i,
                value: Value::Bytes(b"value"),
            }),
        )
        .unwrap();
    let mut decoder = Values::scan();
    let mut a = Position::seek_before(&quiet, &[], 1).unwrap().unwrap();
    assert_eq!(decoder.load(&a).unwrap(), Value::Bytes(b"a"));
    assert!(!a.advance().unwrap());
    let mut b = Position::seek(&hot, &[]).unwrap().unwrap();
    loop {
        assert_eq!(decoder.load(&b).unwrap(), Value::Bytes(b"value"));
        if !b.advance().unwrap() {
            break;
        }
    }
    let z = Position::seek(&quiet, b"z").unwrap().unwrap();
    assert_eq!(decoder.load(&z).unwrap(), Value::Bytes(b"z"));
    assert_eq!(decoder.loads(), 41);
}

#[test]
fn a_cut_keeps_every_version_of_a_key_on_one_side() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    // Keys 1, 3, 5 ... with 1 to 90 versions each, across restart groups.
    let rows: Vec<_> = (0..40u8)
        .flat_map(|i| (0..=u64::from(i) * 37 % 90).map(move |v| ([2 * i + 1], 1000 - v)))
        .collect();
    let file = flush
        .flush(
            &pool,
            rows.iter().map(|(key, seq)| Record {
                key,
                seq: *seq,
                value: Value::Bytes(b"v"),
            }),
        )
        .unwrap();
    for cut in 0..82u8 {
        let (below, above) = file.around(&[cut]).unwrap();
        let n = rows.partition_point(|(k, _)| k[0] < cut);
        assert_eq!(below, n.checked_sub(1).map(|i| (rows[i].0.to_vec(), n)));
        assert_eq!(above, rows.get(n).map(|(k, _)| k.to_vec()));
        let mut pos = Position::seek_before(&file, &[], n).unwrap();
        for (key, seq) in &rows[..n] {
            let p = pos.as_mut().unwrap();
            assert_eq!(p.head(), (&key[..], *seq, false));
            if !p.advance().unwrap() {
                pos = None;
            }
        }
        assert!(pos.is_none());
        assert!(Position::seek_before(&file, &[cut], n).unwrap().is_none());
    }
}

#[test]
fn a_filled_file_copies_only_the_pages_it_refers_to() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let data = vec![7; 10_000];
    // Four slices of half a chunk each. Every record has a page pair.
    let slices: Vec<_> = (0..4u8)
        .map(|i| {
            let keys: Vec<_> = (0..50u8).map(|k| [k, i]).collect();
            let rows = keys.iter().map(|key| Record {
                key,
                seq: 1,
                value: Value::Bytes(&data),
            });
            flush.flush(&pool, rows).unwrap()
        })
        .collect();
    let raw = 4 * 50 * data.len();
    let half = [
        Span {
            lo: &[],
            hi: Some(&[24]),
        },
        Span {
            lo: &[24],
            hi: None,
        },
    ];
    let parts: Vec<_> = half
        .iter()
        .flat_map(|span| {
            merge(&pool, &slices, *span, u64::MAX, PrefixFilter::None, |_| {
                true
            })
            .unwrap()
        })
        .collect();
    assert_eq!(parts.len(), 2);
    drop(slices);
    let held = pool.ledger().held(Account::Runs);
    // One page of three records a slice is on both sides.
    assert!(held < raw + 4 * 3 * data.len() + 20_000, "{held}");
    let mut scan = Scan::new(&parts, &[], u64::MAX).unwrap();
    for k in 0..50u8 {
        for i in 0..4u8 {
            let r = scan.next().unwrap().unwrap();
            assert_eq!((r.key, r.value), (&[k, i][..], Value::Bytes(&data)));
        }
    }
    assert!(scan.next().unwrap().is_none());
    drop(scan);
    drop(parts);
    assert_eq!(pool.ledger().used(), 0);
}

/// Ordered versions, including deletions so callers can combine packed inputs.
pub(crate) struct Scan<'a> {
    heads: Heads<'a>,
    decoder: Decoder,
}
impl<'a> Scan<'a> {
    pub(crate) fn new(runs: &'a [Stream], start: &'a [u8], at: u64) -> Result<Self, Error> {
        let mut heads = Heads::new(
            runs,
            Span {
                lo: start,
                hi: None,
            },
        )?;
        heads.history.at = at;
        Ok(Self {
            heads,
            decoder: Decoder::scan(),
        })
    }
    pub(crate) fn next(&mut self) -> Result<Option<Record<'_>>, Error> {
        let Some((_, input, m)) = self.heads.next()? else {
            return Ok(None);
        };
        let value = self.decoder.value(self.heads.runs, input, m)?;
        Ok(Some(Record {
            key: &self.heads.key,
            seq: m.seq,
            value,
        }))
    }
}

#[derive(Default)]
pub(crate) struct Reader(Decoder);
impl Reader {
    pub(crate) fn get<'a>(
        &'a mut self,
        runs: &[Stream],
        key: &[u8],
        at: u64,
    ) -> Result<Option<Version<'a>>, Error> {
        let mut heads = Heads::new(runs, Span { lo: key, hi: None })?;
        heads.history.at = at;
        let Some((found, input, m)) = heads.next()? else {
            return Ok(None);
        };
        if found != key {
            return Ok(None);
        }
        self.0.reset();
        Ok(Some(Version {
            seq: m.seq,
            value: self.0.value(runs, input, m)?,
        }))
    }
}

pub(super) fn with_history(mut stream: Stream, history: bool) -> Stream {
    Arc::get_mut(&mut stream).unwrap().history = history;
    stream
}

#[test]
fn merge_orders_short_long_and_all_ff_prefix_keys() {
    let pool = ChunkPool::new(0);
    let mut keys: Vec<Vec<u8>> = vec![
        vec![],
        vec![0x00],
        vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00],
        vec![0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01],
        b"short-key".to_vec(),
        vec![b'a'; 24],
        vec![b'a'; 25],
        [&[b'a'; 24][..], &[b'b'; 16][..]].concat(),
        vec![0xff; 7],
        vec![0xff; 8],
        vec![0xff; 9],
        [&[0xff; 8][..], &[0x00][..]].concat(),
        [&[0xff; 8][..], &[0xfe][..]].concat(),
        vec![0xff; 32],
        vec![0xff; 63],
        vec![0xff; 256],
    ];
    keys.extend((0..200u8).map(|i| [vec![0x80; 30], vec![i, 0]].concat()));
    keys.sort();
    keys.dedup();
    let mut runs = Vec::new();
    for lane in 0..4usize {
        let mut flush = values::Flush::new(Codec::None, None);
        let rows: Vec<_> = keys
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 4 == lane || *i == keys.len() - 1)
            .map(|(i, k)| Record {
                key: k.as_slice(),
                seq: (lane * 100 + i + 1) as u64,
                value: Value::Bytes(&k[..k.len().min(4)]),
            })
            .collect();
        runs.push(flush.flush(&pool, rows.into_iter()).unwrap());
    }
    let merged = merge(
        &pool,
        &runs,
        Span::default(),
        u64::MAX,
        PrefixFilter::None,
        |_| true,
    )
    .unwrap();
    let mut scan = Scan::new(&merged, &[], u64::MAX).unwrap();
    let mut got = Vec::new();
    while let Some(r) = scan.next().unwrap() {
        got.push(r.key.to_vec());
    }
    assert_eq!(got, keys);
    for key in &keys {
        for probe in [key.clone(), [key.as_slice(), &[1]].concat()] {
            let i = keys.partition_point(|k| k < &probe);
            let mut pos = Position::seek(&merged[0], &probe).unwrap();
            assert_eq!(
                pos.as_ref().map(|p| p.head().0),
                keys.get(i).map(Vec::as_slice)
            );
            if let Some(p) = &mut pos {
                assert_eq!(
                    p.advance().unwrap().then(|| p.head().0),
                    keys.get(i + 1).map(Vec::as_slice)
                );
            }
        }
    }
}

#[test]
fn gather_reuses_decoder_buffers_and_releases_charge_when_idle() {
    let pool = ChunkPool::new(0);
    let mut rng = crate::test_support::Rng(99);
    let mut make_streams = |tag: u8| {
        let mut flush = Flush::new(Codec::Zstd, None);
        let mut out = Vec::new();
        for s in 0..8u32 {
            let mut rows = Vec::new();
            for i in 0..40u32 {
                let key = ((i * 8 + s) ^ (u32::from(tag) << 16))
                    .to_be_bytes()
                    .to_vec();
                let mut val = vec![0u8; 900];
                for chunk in val.as_chunks_mut::<8>().0 {
                    *chunk = rng.next().to_le_bytes();
                }
                rows.push((key, val));
            }
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            let stream = flush
                .flush(
                    &pool,
                    rows.iter().map(|(k, v)| Record {
                        key: k,
                        seq: 1,
                        value: Value::Bytes(v),
                    }),
                )
                .unwrap();
            out.push((stream, rows));
        }
        out
    };
    let mut values = Values::default();
    let mut charge = None;
    for tag in [1u8, 2u8] {
        let built = make_streams(tag);
        let streams: Vec<_> = built.iter().map(|(s, _)| s.clone()).collect();
        let builder = crate::run::RunBuilder::in_pool(
            Codec::Zstd,
            crate::run::TARGET_BLOCK_COMPRESSED,
            &pool,
        );
        let (run, _) = gather::build(
            &pool,
            &streams,
            ALL,
            builder,
            &mut values,
            &mut charge,
            |_| true,
            |_, _| (),
        )
        .unwrap();
        assert!(charge.is_some());
        let mut expected: Vec<_> = built.into_iter().flat_map(|(_, r)| r).collect();
        expected.sort_by(|a, b| a.0.cmp(&b.0));
        let mut ws = ReadWorkspace::default();
        let mut cur = run.cursor(&mut ws);
        for (ek, ev) in expected {
            let rec = cur.next_record().unwrap().unwrap();
            assert_eq!(rec.key, ek.as_slice());
            assert_eq!(rec.value, Value::Bytes(ev.as_slice()));
        }
        assert!(cur.next_record().unwrap().is_none());
    }
    values.release_cache(&mut charge);
    assert!(charge.is_none());
    assert_eq!(pool.ledger().used(), 0);
}

#[test]
fn waiting_pages_fill_by_bytes_or_slots_and_preserve_boundary_values() {
    let pool = ChunkPool::new(0);
    let mut rng = crate::test_support::Rng(754);
    let mut short = vec![[0; 256]; 3 * values::SLOTS];
    for value in &mut short[..2 * values::SLOTS] {
        for bytes in value.as_chunks_mut::<8>().0 {
            *bytes = rng.next().to_le_bytes();
        }
    }
    let keys: Vec<_> = (0..short.len() as u32).map(u32::to_be_bytes).collect();
    let mut files = Vec::new();
    Flush::new(Codec::Zstd, None)
        .flush_streams(
            &pool,
            PrefixFilter::None,
            keys.iter().zip(&short).map(|(key, value)| Record {
                key,
                seq: 1,
                value: Value::Bytes(value),
            }),
            &mut files,
        )
        .unwrap();
    let mut reader = Reader::default();
    for (key, value) in keys.iter().zip(&short) {
        assert_eq!(
            reader.get(&files, key, 1).unwrap().unwrap().value,
            Value::Bytes(value)
        );
    }
    let page = |i: usize| Position::seek(&files[0], &keys[i]).unwrap().unwrap().page();
    assert_ne!(page(0), page(4));
    assert_ne!(page(values::SLOTS), page(values::SLOTS + 8));
    assert_eq!(page(3 * values::SLOTS - 16), page(3 * values::SLOTS - 1));
    let varied = keys
        .iter()
        .zip(&short)
        .enumerate()
        .map(|(i, (key, value))| Record {
            key,
            seq: 1,
            value: Value::Bytes(&value[..256 - i % 2]),
        });
    let stream = Flush::new(Codec::Zstd, None).flush(&pool, varied).unwrap();
    assert_eq!(
        Position::seek(&stream, &keys[0]).unwrap().unwrap().page(),
        Position::seek(&stream, &keys[values::SLOTS - 1])
            .unwrap()
            .unwrap()
            .page()
    );
    let tiny = keys.iter().zip(&short).map(|(key, value)| Record {
        key,
        seq: 1,
        value: Value::Bytes(&value[..24]),
    });
    let stream = Flush::new(Codec::Zstd, None).flush(&pool, tiny).unwrap();
    assert_eq!(stream.sources[0].page_index().1, 3);
    for codec in [Codec::None, Codec::Zstd] {
        let mut flush = Flush::new(codec, None);
        let lengths: Vec<_> = std::iter::repeat_n(8, values::SLOTS + 1)
            .chain([
                0, 1, 32759, 32760, 32761, 32764, 32765, 32768, 32769, 65534, 0,
            ])
            .collect();
        let keys: Vec<_> = (0..lengths.len())
            .map(|i| (i as u32).to_be_bytes())
            .collect();
        let values: Vec<_> = lengths
            .iter()
            .enumerate()
            .map(|(i, &n)| vec![i as u8; n])
            .collect();
        let stream = flush
            .flush(
                &pool,
                keys.iter()
                    .zip(&values)
                    .enumerate()
                    .map(|(i, (key, value))| Record {
                        key,
                        seq: 1,
                        value: if i == lengths.len() - 1 {
                            Value::Tombstone
                        } else {
                            Value::Bytes(value)
                        },
                    }),
            )
            .unwrap();
        let mut first = Position::seek(&stream, &keys[0]).unwrap().unwrap();
        let page = first.page().unwrap();
        for _ in 0..values::SLOTS - 1 {
            assert!(first.advance().unwrap());
            assert_eq!(first.page(), Some(page));
        }
        assert!(first.advance().unwrap());
        assert_ne!(first.page(), Some(page));
        let mut reader = Reader::default();
        let inputs = [stream];
        let merged = merge(&pool, &inputs, ALL, 4096, PrefixFilter::None, |_| true).unwrap();
        for (i, (key, value)) in keys.iter().zip(&values).enumerate() {
            let expected = if i == lengths.len() - 1 {
                Value::Tombstone
            } else {
                Value::Bytes(value)
            };
            assert_eq!(
                reader.get(&inputs, key, 1).unwrap().unwrap().value,
                expected
            );
            assert_eq!(
                reader.get(&merged, key, 1).unwrap().unwrap().value,
                expected
            );
        }
    }
}

#[test]
fn a_waiting_page_accepts_the_largest_key_and_value() {
    let pool = ChunkPool::new(0);
    let key = vec![17; crate::block::MAX_KEY_LEN];
    let value = vec![29; crate::block::MAX_VALUE_LEN];
    let run = Flush::new(Codec::Zstd, None)
        .flush(
            &pool,
            std::iter::once(Record {
                key: &key,
                seq: 1,
                value: Value::Bytes(&value),
            }),
        )
        .unwrap();
    let mut reader = Reader::default();
    assert_eq!(
        reader.get(&[run], &key, 1).unwrap().unwrap().value,
        Value::Bytes(&value)
    );
}

#[test]
fn waiting_prefixes_include_deletions_and_survive_key_merges() {
    let pool = ChunkPool::new(0);
    let rule = PrefixFilter::SegmentsUpTo {
        delim: b'/',
        count: 2,
    };
    let mut files = vec![];
    let mut flush = Flush::new(Codec::Zstd, None);
    let rows = [
        Record {
            key: b"a/x/1",
            seq: 1,
            value: Value::Bytes(b"value"),
        },
        Record {
            key: b"z/y/2",
            seq: 2,
            value: Value::Tombstone,
        },
    ];
    flush
        .flush_streams(&pool, rule, rows.into_iter(), &mut files)
        .unwrap();
    let merged = merge(&pool, &files, ALL, u64::MAX, rule, |_| true).unwrap();
    for file in files.iter().chain(&merged) {
        for key in [b"a/x/", b"z/y/"] {
            assert!(!file.excludes_prefix(&rule.probe(key).unwrap()));
        }
        assert!(file.excludes_prefix(&rule.probe(b"b/").unwrap()));
        assert!(!file.excludes_prefix(&PrefixFilter::Prefix(1).probe(b"b/").unwrap()));
    }
}

#[test]
fn compact_values_need_no_page_through_a_key_merge() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::Zstd, None);
    let mut files = Vec::new();
    let items: &[&[u8]] = &[
        b"word",
        b"abcd\0\0\0\0",
        b"\0\0\0\0abcd",
        &[0; 8],
        b"12345678",
        &[5; 65531],
        &[2; 65532],
        &[9; 65533],
        &[4; 65534],
        &[8; 65535],
        &[7; 65536],
    ];
    let keys: Vec<_> = (0..items.len()).map(usize::to_be_bytes).collect();
    flush
        .flush_streams(
            &pool,
            PrefixFilter::None,
            keys.iter().zip(items).map(|(key, v)| Record {
                key,
                seq: 1,
                value: Value::Bytes(v),
            }),
            &mut files,
        )
        .unwrap();
    let merged = merge(&pool, &files, ALL, u64::MAX, PrefixFilter::None, |_| true).unwrap();
    for file in files.iter().chain(&merged) {
        let mut reader = Values::default();
        for (i, key) in keys.iter().enumerate() {
            let pos = Position::seek(file, key).unwrap().unwrap();
            assert_eq!(reader.load(&pos).unwrap(), Value::Bytes(items[i]));
            assert_eq!(reader.loads(), i.saturating_sub(3));
        }
    }
}

#[test]
fn fresh_waiting_cost_matches_run_charges_even_without_value_pages() {
    let pool = ChunkPool::new(0);
    let keys: Vec<_> = (0..4096u64).map(u64::to_be_bytes).collect();
    let reserve = |codec, value| {
        let mut files = Vec::new();
        let rows = keys.iter().map(|key| Record { key, seq: 1, value });
        Flush::new(codec, None)
            .flush_streams(&pool, PrefixFilter::Prefix(6), rows, &mut files)
            .unwrap();
        let cost: u64 = files.iter().map(|file| file.waiting_cost()).sum();
        assert_eq!(cost, pool.ledger().held(Account::Runs) as u64);
        cost
    };
    let n = keys.len() as u64;
    let wide = reserve(Codec::None, Value::Bytes(b"word"));
    assert!((7 * n..16 * n).contains(&wide));
    // Empty values and deletions use the same short address as a low word.
    let empty = reserve(Codec::None, Value::Bytes(&[]));
    assert_eq!(reserve(Codec::None, Value::Tombstone), empty);
    assert_eq!(reserve(Codec::None, Value::Bytes(&[1, 2, 0, 0])), empty);
    assert_eq!(empty + 2 * n, wide);
    let value = Value::Bytes(&[7; 1024]);
    let raw = reserve(Codec::None, value);
    assert!(raw >= 1024 * n + wide);
    let compressed = reserve(Codec::Zstd, value);
    assert!(compressed > wide && compressed < raw);
}

#[test]
fn three_billion_winners_split_in_half() {
    let winners = 3_000_000_000u64.try_into().unwrap();
    assert_eq!(split_middle(winners).unwrap(), 1_500_000_000);
    assert!(matches!(split_middle(1), Err(BuildError::RunFull)));
}
