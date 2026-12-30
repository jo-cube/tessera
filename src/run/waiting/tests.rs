use super::values::Flush;
use super::*;
use crate::PrefixFilter;
use crate::run::{LookupWorkspace, ReadWorkspace, Run, RunBuilder};
use std::collections::BTreeMap;

impl<'a> Position<'a> {
    pub(crate) fn allocation(&self) -> (std::sync::Weak<dyn Send + Sync>, usize, usize) {
        let m = self.1.meta;
        self.0.sources[m.source()].allocation(m.page())
    }

    pub(crate) fn page(&self) -> Option<(usize, usize)> {
        let m = self.1.meta;
        m.has_page()
            .then(|| (self.0.sources[m.source()].id(), m.page()))
    }
}

impl Values {
    pub(crate) fn loads(&self) -> usize {
        self.0.loads
    }
}

const ALL: Span<'static> = Span { lo: &[], hi: None };

/// Fixtures for every module that needs a waiting file.
impl<'d> Flush<'d> {
    /// One file of the rising `rows`, flushed as the engine does.
    pub(crate) fn file<'a>(
        &mut self,
        pool: &ChunkPool,
        rows: impl IntoIterator<Item = (&'a [u8], Value<'a>)>,
    ) -> Stream {
        let rows = rows.into_iter();
        let rows = rows.map(|(key, value)| Record { key, seq: 1, value });
        let mut files = Vec::new();
        self.flush_streams(pool, PrefixFilter::None, rows, &mut files)
            .unwrap();
        assert_eq!(files.len(), 1);
        files.pop().unwrap()
    }
}

/// All `inputs` as one packed run, and the pages decoded for it.
fn gather(
    pool: &ChunkPool,
    inputs: &[Stream],
    dictionary: Option<&Arc<SharedDictionary>>,
) -> Result<(Run, usize), Error> {
    let mut builder = RunBuilder::in_pool(Codec::Zstd, crate::run::TARGET_BLOCK_COMPRESSED, pool);
    builder.set_dictionary(dictionary);
    let mut values = Values::default();
    let keep = |_: &[u8]| true;
    gather::build(
        pool,
        inputs,
        ALL,
        builder,
        &mut values,
        &mut None,
        keep,
        |_, _| (),
    )
}

fn merge_all(pool: &ChunkPool, inputs: &[Stream], target: u64) -> Result<Vec<Stream>, Error> {
    merge(pool, inputs, ALL, target, PrefixFilter::None)
}

fn update(value: &Option<Vec<u8>>) -> Value<'_> {
    value.as_deref().map_or(Value::Tombstone, Value::Bytes)
}

/// The update of `key` in the last of `files` that has one.
fn get<'v>(files: &[Stream], key: &[u8], values: &'v mut Values) -> Option<Value<'v>> {
    let mut found = files.iter().rev().filter_map(|file| {
        let pos = Position::seek(file, key).unwrap()?;
        (pos.head().0 == key).then_some(pos)
    });
    let pos = found.next()?;
    values.reset();
    Some(values.load(&pos).unwrap())
}

/// Calls `visit` with every update of `files`, which hold rising keys.
fn read(files: &[Stream], values: &mut Values, mut visit: impl FnMut(&[u8], Value<'_>)) {
    for file in files {
        let mut pos = Position::seek(file, &[]).unwrap().unwrap();
        loop {
            visit(pos.head().0, values.load(&pos).unwrap());
            if !pos.advance().unwrap() {
                break;
            }
        }
    }
}

#[test]
fn pooled_values_are_pinned_and_damaged_pages_fail_closed() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let data = vec![31; 30000];
    let mut streams: Vec<_> = (0..48u8)
        .map(|i| flush.file(&pool, [(&[i][..], Value::Bytes(&data))]))
        .collect();
    let merged = merge_all(&pool, &streams, u64::MAX).unwrap();
    assert_eq!(pool.stats().1, crate::chunk::CHUNK_BYTES);
    let mut memory = Memory::default();
    for stream in &merged {
        stream.measure(&mut memory);
    }
    assert!(pool.ledger().pool_slack() > 0);
    assert_eq!(
        memory.frames,
        48 * (data.len() + crate::run::frame::HEADER_LEN)
    );
    let snapshot = merged.clone();
    let (packed, loads) = gather(&pool, &merged, None).unwrap();
    assert_eq!(loads, 48);
    assert_eq!(pool.stats().1, crate::chunk::CHUNK_BYTES);
    drop((merged, snapshot));
    assert_eq!(pool.stats().1, 0);
    drop(packed);
    let mut broken = streams.pop().unwrap();
    Arc::get_mut(&mut broken).unwrap().sources[0].damage();
    assert!(matches!(
        gather(&pool, &[broken], None),
        Err(Error::Read(_))
    ));
    let mut bad = streams.pop().unwrap();
    Arc::get_mut(&mut bad).unwrap().data[0] ^= 1;
    assert!(matches!(
        merge_all(&pool, &[bad], u64::MAX),
        Err(Error::Read(_))
    ));
    // A merge also stops at damage in the second group of keys.
    let keys: Vec<_> = (0..=keys::INTERVAL).map(usize::to_be_bytes).collect();
    let mut later = flush.file(&pool, keys.iter().map(|k| (k.as_slice(), Value::Tombstone)));
    Arc::get_mut(&mut later).unwrap().index[1].crc ^= 1;
    assert!(matches!(
        merge_all(&pool, &[later], u64::MAX),
        Err(Error::Read(_))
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
        let mut model = BTreeMap::new();
        let mut rng = crate::test_support::Rng(81);
        let mut files = Vec::new();
        for age in 1..=8u8 {
            let mut table = BTreeMap::new();
            for _ in 0..80 {
                let value = match rng.below(10) {
                    0 => None,
                    1 => Some(Vec::new()),
                    2 => Some(vec![age; 33000]),
                    _ => {
                        Some(b"dictionary vocabulary and reusable metadata ".repeat(rng.below(50)))
                    }
                };
                table.insert([rng.next() as u8], value);
            }
            let rows = table.iter().map(|(key, value)| (&key[..], update(value)));
            files.push(flush.file(&pool, rows));
            model.extend(table);
        }
        let (run, _) = gather(&pool, &files, Some(&dict)).unwrap();
        assert_eq!(run.len(), model.len());
        let (mut values, mut blocks) = (Values::default(), LookupWorkspace::default());
        for (key, value) in &model {
            assert_eq!(get(&files, key, &mut values), Some(update(value)));
            let found = run.get(key, &mut blocks).unwrap().unwrap();
            assert_eq!(found, update(value));
        }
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
            let keys = (0..32).map(|i| u128::from(i * 640 + source).to_be_bytes());
            let keys: Vec<_> = keys.collect();
            flush.file(&pool, keys.iter().map(|k| (&k[..], Value::Bytes(k))))
        })
        .collect();
    let inputs = merge_all(&pool, &streams, u64::MAX).unwrap();
    let (packed, loads) = gather(&pool, &inputs, None).unwrap();
    assert_eq!(loads, streams.len());
    let mut workspace = ReadWorkspace::default();
    let mut cursor = packed.cursor(&mut workspace);
    for i in 0..640u128 * 32 {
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
                    flush.file(&pool, keys.iter().map(|k| (&k[..], Value::Bytes(&data))))
                })
                .collect();
            let inputs = merge_all(&pool, &streams, u64::MAX).unwrap();
            let mut values = Values::scan();
            let mut keys = (0..4u8).flat_map(|j| (0..sources).map(move |i| [j, i]));
            read(&inputs, &mut values, |key, value| {
                assert_eq!(key, keys.next().unwrap());
                assert_eq!(value, Value::Bytes(&data));
            });
            assert!(keys.next().is_none());
            assert!(values.0.cached_bytes() <= 2 << 20);
            if sources == 48 {
                assert_eq!(values.loads(), usize::from(sources));
            }
        }
    }
}

#[test]
fn parts_of_a_file_share_a_cached_page_beside_a_fast_neighbour() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    let quiet = [&b"a"[..], b"z"].map(|key| (key, Value::Bytes(key)));
    let quiet = flush.file(&pool, quiet);
    let (below, above) = quiet.around(b"m").unwrap();
    assert_eq!(
        (below, above),
        (Some((b"a".to_vec(), 1)), Some(b"z".to_vec()))
    );
    let keys: Vec<_> = (0..40 * values::SLOTS as u32)
        .map(|i| [b'b', (i >> 8) as u8, i as u8])
        .collect();
    let hot = keys.iter().map(|key| (&key[..], Value::Bytes(b"value")));
    let hot = [flush.file(&pool, hot)];
    let mut decoder = Values::scan();
    let mut a = Position::seek_before(&quiet, &[], 1).unwrap().unwrap();
    assert_eq!(decoder.load(&a).unwrap(), Value::Bytes(b"a"));
    assert!(!a.advance().unwrap());
    read(&hot, &mut decoder, |_, value| {
        assert_eq!(value, Value::Bytes(b"value"));
    });
    let z = Position::seek(&quiet, b"z").unwrap().unwrap();
    assert_eq!(decoder.load(&z).unwrap(), Value::Bytes(b"z"));
    assert_eq!(decoder.loads(), 41);
}

#[test]
fn a_cut_divides_a_file_at_the_first_key_not_below_it() {
    let pool = ChunkPool::new(0);
    // Odd keys, in several restart groups.
    let keys: Vec<_> = (0..200u16).map(|i| (2 * i + 1).to_be_bytes()).collect();
    let rows = keys.iter().map(|key| (&key[..], Value::Tombstone));
    let file = Flush::new(Codec::None, None).file(&pool, rows);
    for cut in (0..402u16).map(u16::to_be_bytes) {
        let (below, above) = file.around(&cut).unwrap();
        let n = keys.partition_point(|k| *k < cut);
        assert_eq!(below, n.checked_sub(1).map(|i| (keys[i].to_vec(), n)));
        assert_eq!(above, keys.get(n).map(|k| k.to_vec()));
        let mut pos = Position::seek_before(&file, &[], n).unwrap();
        for key in &keys[..n] {
            let p = pos.as_mut().unwrap();
            assert_eq!(p.head(), (&key[..], true));
            if !p.advance().unwrap() {
                pos = None;
            }
        }
        assert!(pos.is_none());
        assert!(Position::seek_before(&file, &cut, n).unwrap().is_none());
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
            flush.file(&pool, keys.iter().map(|k| (&k[..], Value::Bytes(&data))))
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
        .flat_map(|span| merge(&pool, &slices, *span, u64::MAX, PrefixFilter::None).unwrap())
        .collect();
    assert_eq!(parts.len(), 2);
    drop(slices);
    let held = pool.ledger().held(Account::Runs);
    // One page of three records a slice is on both sides.
    assert!(held < raw + 4 * 3 * data.len() + 20_000, "{held}");
    let mut keys = (0..50u8).flat_map(|k| (0..4u8).map(move |i| [k, i]));
    read(&parts, &mut Values::scan(), |key, value| {
        assert_eq!(key, keys.next().unwrap());
        assert_eq!(value, Value::Bytes(&data));
    });
    assert!(keys.next().is_none());
    drop(parts);
    assert_eq!(pool.ledger().used(), 0);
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
            let updates = rows.iter().map(|(k, v)| (&k[..], Value::Bytes(v)));
            out.push((flush.file(&pool, updates), rows));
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
    let rows = |cut: fn(usize) -> usize| {
        let rows = keys.iter().zip(&short).enumerate();
        rows.map(move |(i, (key, value))| (&key[..], Value::Bytes(&value[..cut(i)])))
    };
    let mut flush = Flush::new(Codec::Zstd, None);
    let files = [flush.file(&pool, rows(|_| 256))];
    let mut values = Values::default();
    for (key, value) in keys.iter().zip(&short) {
        assert_eq!(
            get(&files, key, &mut values),
            Some(Value::Bytes(&value[..]))
        );
    }
    let page = |i: usize| Position::seek(&files[0], &keys[i]).unwrap().unwrap().page();
    assert_ne!(page(0), page(4));
    assert_ne!(page(values::SLOTS), page(values::SLOTS + 8));
    assert_eq!(page(3 * values::SLOTS - 16), page(3 * values::SLOTS - 1));
    let stream = flush.file(&pool, rows(|i| 256 - i % 2));
    let page = |i: usize| Position::seek(&stream, &keys[i]).unwrap().unwrap().page();
    let fit = (values::TARGET - 2) / 258;
    // The first window gets all its slots. Once that window fails to
    // shrink, the next one ends at the short byte target.
    let next = values::SLOTS;
    assert_eq!(page(0), page(next - 1));
    assert_ne!(page(0), page(next));
    assert_eq!(page(next), page(next + fit - 1));
    assert_ne!(page(next), page(next + fit));
    let dict = crate::run::tests::dictionary::trained(8, pool.ledger().clone());
    let trained = Flush::new(Codec::Zstd, Some(&dict)).file(&pool, rows(|i| 256 - i % 2));
    let page = |i: usize| Position::seek(&trained, &keys[i]).unwrap().unwrap().page();
    assert_eq!(page(0), page(fit - 1));
    assert_ne!(page(0), page(fit));
    let stream = flush.file(&pool, rows(|_| 24));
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
        let bytes: Vec<_> = (lengths.iter().enumerate())
            .map(|(i, &n)| vec![i as u8 | 1; n])
            .collect();
        let updates = || {
            let updates = keys.iter().zip(&bytes).enumerate();
            updates.map(|(i, (key, value))| match i == lengths.len() - 1 {
                true => (&key[..], Value::Tombstone),
                false => (&key[..], Value::Bytes(value)),
            })
        };
        let stream = flush.file(&pool, updates());
        let mut first = Position::seek(&stream, &keys[0]).unwrap().unwrap();
        let page = first.page().unwrap();
        for _ in 0..values::SLOTS - 1 {
            assert!(first.advance().unwrap());
            assert_eq!(first.page(), Some(page));
        }
        assert!(first.advance().unwrap());
        assert_ne!(first.page(), Some(page));
        let inputs = [stream];
        let merged = merge_all(&pool, &inputs, 4096).unwrap();
        assert!(merged.len() > 1);
        for (key, value) in updates() {
            assert_eq!(get(&inputs, key, &mut values), Some(value));
            assert_eq!(get(&merged, key, &mut values), Some(value));
        }
    }
}

/// A value larger than a page takes a source of its own, and a file can
/// address 65,536 of them. The deletion after the last one starts a second
/// file. One compressible value for every key keeps the flush small.
#[test]
fn a_flush_keeps_both_files_when_it_runs_out_of_source_addresses() {
    let pool = ChunkPool::new(0);
    let last = u32::from(u16::MAX) + 1;
    let keys: Vec<_> = (0..=last).map(u32::to_be_bytes).collect();
    let value = vec![42; values::MAX_PAGE + 1];
    let (end, large) = keys.split_last().unwrap();
    let rows = large
        .iter()
        .map(|key| Record {
            key,
            seq: 0,
            value: Value::Bytes(&value),
        })
        .chain([Record {
            key: end,
            seq: 0,
            value: Value::Tombstone,
        }]);
    let mut files = Vec::new();
    Flush::new(Codec::Zstd, None)
        .flush_streams(&pool, PrefixFilter::None, rows, &mut files)
        .unwrap();
    assert_eq!(files.len(), 2);
    assert_eq!((files[0].n, files[1].n), (large.len(), 1));
    let mut values = Values::default();
    for i in [0, large.len() - 1] {
        assert_eq!(
            get(&files, &keys[i], &mut values),
            Some(Value::Bytes(&value))
        );
    }
    assert_eq!(get(&files, end, &mut values), Some(Value::Tombstone));
}

#[test]
fn a_waiting_page_accepts_the_largest_key_and_value() {
    let pool = ChunkPool::new(0);
    let key = vec![17; crate::block::MAX_KEY_LEN];
    let value = vec![29; crate::block::MAX_VALUE_LEN];
    let row = (&key[..], Value::Bytes(&value));
    let file = Flush::new(Codec::Zstd, None).file(&pool, [row]);
    let mut values = Values::default();
    assert_eq!(get(&[file], &key, &mut values), Some(row.1));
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
    let merged = merge(&pool, &files, ALL, u64::MAX, rule).unwrap();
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
    let rows = (keys.iter().zip(items)).map(|(key, v)| (&key[..], Value::Bytes(v)));
    let files = [Flush::new(Codec::Zstd, None).file(&pool, rows)];
    let merged = merge_all(&pool, &files, u64::MAX).unwrap();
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
fn a_full_output_is_split_at_its_middle_winner() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::None, None);
    // Two files of one row, and an older file that shares a key.
    let files = [&["a", "b"][..], &["c", "e"], &["a", "d"]].map(|keys| {
        let rows = keys.iter().map(|key| (key.as_bytes(), Value::Tombstone));
        flush.file(&pool, rows)
    });
    let mut merged = |span: Span<'_>| {
        let out = merge(&pool, &files, span, u64::MAX, PrefixFilter::None)?;
        if out.iter().any(|file| file.n > 2) {
            return Err(BuildError::RunFull.into());
        }
        Ok(out)
    };
    let parts = split_full(&files, ALL, &mut merged).unwrap();
    let keys = parts.iter().map(|part| {
        let mut keys = String::new();
        read(std::slice::from_ref(part), &mut Values::scan(), |key, _| {
            keys.push_str(std::str::from_utf8(key).unwrap());
        });
        keys
    });
    assert_eq!(Vec::from_iter(keys), ["ab", "c", "de"]);
    let above = Span { lo: b"f", hi: None };
    assert!(merged(above).unwrap().is_empty());
}

#[test]
fn three_billion_winners_split_in_half() {
    let winners = 3_000_000_000u64.try_into().unwrap();
    assert_eq!(split_middle(winners).unwrap(), 1_500_000_000);
    assert!(matches!(split_middle(1), Err(BuildError::RunFull)));
}

#[test]
fn a_flush_refuses_repeated_keys_even_with_distinct_sequences() {
    let pool = ChunkPool::new(0);
    let rows = [2, 1].map(|seq| Record {
        key: b"k",
        seq,
        value: Value::Tombstone,
    });
    let mut files = Vec::new();
    let result = Flush::new(Codec::None, None).flush_streams(
        &pool,
        PrefixFilter::None,
        rows.into_iter(),
        &mut files,
    );
    assert!(matches!(
        result,
        Err(Error::Build(BuildError::DuplicateKey))
    ));
    assert!(files.is_empty());
}

#[test]
fn word_pages_keep_input_lengths_and_gather_under_other_words() {
    let pool = ChunkPool::new(0);
    let rows: Vec<_> = (0..192u32)
        .map(|i| {
            let value = match i {
                0 => None,
                1 => Some(vec![]),
                2 => Some(vec![5; 4]),
                3 => Some(vec![0; 8]),
                4 => Some(vec![0; values::MAX_PAGE - 4]),
                5 => Some(vec![0xff; values::MAX_PAGE + 1]),
                6 => Some(b"day=2000-01-01,count=12;".repeat(3000)),
                _ => Some(format!("id={i},count=123;").repeat(5).into_bytes()),
            };
            (i.to_be_bytes(), value)
        })
        .collect();
    let dict = |seed| {
        let samples = rows
            .iter()
            .filter_map(|(k, v)| Some((k.as_slice(), v.as_deref()?)));
        crate::run::tests::dictionary::trained(seed, pool.ledger().clone())
            .with_words(crate::run::words::Words::learn(samples).unwrap())
    };
    let first = dict(3);
    let second = dict(5);
    let extra = std::iter::repeat_n((&b""[..], &b"other=12"[..]), 4);
    let longer = crate::run::tests::dictionary::trained(6, pool.ledger().clone())
        .with_words(crate::run::words::Words::grow(first.words.as_deref(), extra.clone()).unwrap());
    let different = crate::run::tests::dictionary::trained(7, pool.ledger().clone())
        .with_words(crate::run::words::Words::learn(extra).unwrap());
    let files = [Flush::new(Codec::Zstd, Some(&first)).file(
        &pool,
        rows.iter().map(|(key, v)| (key.as_slice(), update(v))),
    )];
    let mut pages = Values::scan();
    let mut total = 0;
    for (k, v) in &rows {
        assert_eq!(get(&files, k, &mut pages), Some(update(v)));
        total += crate::run::input_len(k, update(v));
    }
    assert_eq!(files[0].weight, total as u64);
    for to in [
        Some(&first),
        Some(&second),
        Some(&longer),
        Some(&different),
        None,
    ] {
        let run = gather(&pool, &files, to).unwrap().0;
        let recovered = Run::recover_with(run.as_bytes(), &[], &pool, to.cloned()).unwrap();
        assert_eq!(recovered.logical_len(), total);
        assert_eq!(run.logical_len(), total);
        let mut lookup = LookupWorkspace::default();
        for (k, v) in &rows {
            assert_eq!(recovered.get(k, &mut lookup).unwrap(), Some(update(v)));
        }
    }
}
