//! Shared dictionaries, adaptive cuts and checked prepared-table decoding.
use crate::block::Value;
use crate::run::{
    Codec, Encoding, LookupWorkspace, MAX_BLOCK_SIZE, MAX_RAW_BLOCK_CAP, RAW_BLOCK_CAP,
    ReadWorkspace, Run, RunBuilder, RunView, SAMPLE_CHUNK, raw_block_cap,
};

pub(crate) fn trained(
    seed: u32,
    memory: std::sync::Arc<crate::ledger::Ledger>,
) -> std::sync::Arc<crate::run::SharedDictionary> {
    let mut samples = Vec::new();
    let mut sizes = Vec::new();
    for i in 0..2000u32 {
        let value = format!(
            "{{\"kind\":\"record-{seed}\",\"id\":{i},\"name\":\"entry-{}\",\"text\":\"{}\"}}",
            i % 31,
            "dictionary vocabulary and reusable metadata ".repeat((i % 11 + 2) as usize)
        );
        sizes.push(value.len());
        samples.extend_from_slice(value.as_bytes());
    }
    crate::run::SharedDictionary::train(&samples, &sizes, 16 << 10, memory).unwrap()
}

#[test]
fn shared_tables_round_trip_and_recovery_requires_the_exact_dictionary() {
    use std::sync::Arc;
    let memory = Arc::default();
    let dictionary = trained(7, Arc::clone(&memory));
    let mut builder = RunBuilder::new(Codec::Zstd);
    builder.set_dictionary(Some(&dictionary));
    for i in 0..2000u32 {
        builder
            .add(
                &i.to_be_bytes(),
                0,
                Value::Bytes(&vec![(i % 19) as u8; 700]),
            )
            .unwrap();
    }
    let run = builder.finish();
    assert_eq!(run.view().dictionary_id, dictionary.id);
    assert_eq!(run.view().segment_count(), 0);
    let copy = Run::recover_with(
        run.as_bytes(),
        &[],
        &crate::chunk::ChunkPool::new(0),
        Some(dictionary.clone()),
    )
    .unwrap();
    let weight: u64 = (0..run.block_count())
        .map(|block| {
            run.view()
                .frame(block)
                .unwrap()
                .decoded_len
                .min(SAMPLE_CHUNK) as u64
        })
        .sum();
    assert_eq!(run.sample_weight(), weight);
    assert_eq!(copy.sample_weight(), weight);
    let raw: u64 = (0..run.block_count())
        .map(|block| run.view().frame(block).unwrap().decoded_len as u64)
        .sum();
    assert_eq!(run.raw_block_bytes(), raw);
    assert_eq!(copy.raw_block_bytes(), raw);
    let mut workspace = LookupWorkspace::default();
    for i in (0..2000u32).step_by(13) {
        assert_eq!(
            copy.get(&i.to_be_bytes(), &mut workspace)
                .unwrap()
                .unwrap()
                .value,
            Value::Bytes(&vec![(i % 19) as u8; 700])
        );
    }
    assert_eq!(
        Run::recover(run.as_bytes()).unwrap_err().kind,
        crate::run::RunCorruption::MissingDictionary
    );
    let wrong = trained(8, Arc::clone(&memory));
    assert_eq!(
        Run::recover_with(
            run.as_bytes(),
            &[],
            &crate::chunk::ChunkPool::new(0),
            Some(wrong.clone())
        )
        .unwrap_err()
        .kind,
        crate::run::RunCorruption::MissingDictionary
    );
    let weak = Arc::downgrade(&dictionary);
    drop(dictionary);
    drop(run);
    assert!(weak.upgrade().is_some());
    drop(copy);
    assert!(weak.upgrade().is_none());
    assert_eq!(
        memory.held(crate::ledger::Account::Dictionaries),
        wrong.memory()
    );
    drop(wrong);
    assert_eq!(memory.held(crate::ledger::Account::Dictionaries), 0);
}

/// The records and decoded bytes of every full block of a run whose values,
/// of about `len` bytes, are made of the dictionary's vocabulary.
fn blocks_of_vocabulary(len: usize) -> Vec<(usize, usize)> {
    let dictionary = trained(7, std::sync::Arc::default());
    let mut builder = RunBuilder::new(Codec::Zstd);
    builder.set_dictionary(Some(&dictionary));
    for i in 0..(2 << 20) / len as u32 {
        let mut value = format!("{{\"kind\":\"record-7\",\"id\":{i},\"text\":\"");
        let mut seed = i;
        while value.len() < len + (i as usize * 7) % (len / 8) {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            value +=
                ["dictionary vocabulary ", "reusable metadata ", "entry-"][seed as usize >> 8 & 1];
            value += &(seed >> 24).to_string();
        }
        let value = Value::Bytes(value.as_bytes());
        builder.add(&i.to_be_bytes(), 0, value).unwrap();
    }
    let run = builder.finish();
    let view = run.view();
    (0..run.block_count() - 1)
        .map(|block| {
            let (records, _) = view.settled_block(block).unwrap();
            (records, view.frame(block).unwrap().decoded_len)
        })
        .collect()
}

#[test]
fn blocks_of_large_values_hold_similar_numbers_of_records() {
    for len in [700, 900, 1_100] {
        let blocks = blocks_of_vocabulary(len);
        let fewest = blocks.iter().map(|b| b.0).min().unwrap();
        let most = blocks.iter().map(|b| b.0).max().unwrap();
        assert!(
            fewest >= 4 && most <= 2 * fewest,
            "{len} byte values: {fewest} to {most} records per block"
        );
    }
}

#[test]
fn a_hit_on_a_small_value_decodes_about_twice_the_target_besides_it() {
    for len in [100, 250, 500] {
        let blocks = blocks_of_vocabulary(len);
        let hits: usize = blocks.iter().map(|b| b.0).sum();
        let decoded: usize = blocks.iter().map(|b| b.0 * b.1).sum();
        let others = decoded / hits - len;
        assert!(
            (1_500..3_000).contains(&others),
            "{len} byte values: a hit decodes {others} other bytes"
        );
    }
}

#[test]
fn trained_dictionaries_preserve_uncompressed_literal_encoding() {
    let dictionary = trained(9, std::sync::Arc::default());
    let mut builder = RunBuilder::new(Encoding {
        codec: Codec::Zstd,
        raw_literals: true,
    });
    builder.set_dictionary(Some(&dictionary));
    for i in 0..3000u32 {
        if let Some(value) = text_value(i) {
            builder.add(&text_key(i), 0, Value::Bytes(&value)).unwrap();
        }
    }
    let run = builder.finish();
    let counts = super::literal_counts(&run);
    assert_eq!(counts[2] + counts[3], 0);
    let mut workspace = LookupWorkspace::default();
    for i in (0..3000u32).step_by(17) {
        if let Some(value) = text_value(i) {
            assert_eq!(
                run.get(&text_key(i), &mut workspace)
                    .unwrap()
                    .unwrap()
                    .value,
                Value::Bytes(&value)
            );
        }
    }
}

#[test]
fn dictionary_comparisons_preserve_literal_mode() {
    let mut rng = crate::test_support::Rng(19);
    let block: Vec<_> = (0..RAW_BLOCK_CAP)
        .map(|_| b"abcdefghijklmnopqrstuvwxyz"[rng.next() as usize % 26])
        .collect();
    let blocks = vec![block];
    let size = |raw_literals| {
        let codec = Codec::Zstd;
        crate::run::dictionary_size(
            &blocks,
            None,
            Encoding {
                codec,
                raw_literals,
            },
        )
    };
    assert!(size(true) > size(false));
}

fn u32_at(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}
fn u64_at(bytes: &[u8], at: usize) -> usize {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap()) as usize
}
fn segments(bytes: &[u8]) -> (usize, usize, usize) {
    let footer = bytes.len() - 48;
    let count = u32_at(bytes, footer + 32);
    (
        u64_at(bytes, footer + 24),
        u64_at(bytes, footer) - count * 16,
        count,
    )
}
fn build(codec: Codec, target: usize, count: u32, size: usize) -> Run {
    let mut b = RunBuilder::with_target_block_compressed(codec, target);
    for i in 0..count {
        b.add(
            &i.to_be_bytes(),
            u64::from(i) + 1,
            Value::Bytes(&vec![(i % 19) as u8; size]),
        )
        .unwrap();
    }
    b.finish()
}
fn check(run: &Run, count: u32, size: usize) {
    let mut w = ReadWorkspace::new();
    let mut lookups = LookupWorkspace::default();
    for i in 0..count {
        let v = run.get(&i.to_be_bytes(), &mut lookups).unwrap().unwrap();
        assert_eq!(v.seq, u64::from(i) + 1);
        assert_eq!(v.value, Value::Bytes(&vec![(i % 19) as u8; size]));
    }
    let view = run.view();
    let mut c = view.cursor(&mut w);
    let mut n = 0u32;
    while let Some(r) = c.next_record().unwrap() {
        assert_eq!(r.key, n.to_be_bytes());
        n += 1u32;
    }
    assert_eq!(n, count);
}
#[test]
fn adaptive_blocks_reach_but_do_not_exceed_the_raw_cap() {
    let run = build(Codec::Zstd, MAX_BLOCK_SIZE, 300, 4096);
    let lengths: Vec<_> = (0..run.block_count())
        .map(|i| run.view().frame(i).unwrap().decoded_len)
        .collect();
    assert!(lengths.iter().all(|&n| n <= MAX_RAW_BLOCK_CAP));
    assert!(lengths.iter().any(|&n| n > MAX_RAW_BLOCK_CAP - 8192));
    check(&run, 300, 4096);
    // A fixed-value singleton has a 31-byte split header, directory and key.
    let exact = build(Codec::Zstd, MAX_BLOCK_SIZE, 2, MAX_RAW_BLOCK_CAP - 31);
    assert_eq!(exact.block_count(), 2);
    for i in 0..2 {
        assert_eq!(
            exact.view().frame(i).unwrap().decoded_len,
            MAX_RAW_BLOCK_CAP
        );
    }
    Run::recover(exact.as_bytes()).unwrap();
}
#[test]
fn an_oversized_record_has_its_own_block() {
    let mut b = RunBuilder::default();
    b.add(b"a", 3, Value::Bytes(b"small")).unwrap();
    let large = vec![7; RAW_BLOCK_CAP + 1000];
    b.add(b"b", 2, Value::Bytes(&large)).unwrap();
    b.add(b"c", 1, Value::Tombstone).unwrap();
    let run = b.finish();
    assert_eq!(run.block_count(), 3);
    let mut w = ReadWorkspace::new();
    let mut lookups = LookupWorkspace::default();
    let f = run.view().frame(1).unwrap();
    assert!(f.decoded_len > RAW_BLOCK_CAP);
    let block = crate::block::tests::read(w.load(&f).unwrap()).unwrap();
    assert_eq!(block.len(), 1);
    assert_eq!(
        run.get(b"b", &mut lookups).unwrap().unwrap().value,
        Value::Bytes(&large)
    );
    // Built and validated runs record the same largest block, which a view
    // of the borrowed bytes recomputes from the frame headers.
    let bytes = run.as_bytes();
    assert_eq!(run.largest_block(), f.decoded_len);
    assert_eq!(Run::recover(&bytes).unwrap().largest_block(), f.decoded_len);
    assert_eq!(
        RunView::open(&bytes).unwrap().largest_block_len(),
        Ok(f.decoded_len)
    );
}

#[test]
fn uncompressed_runs_have_fixed_raw_blocks_and_no_dictionaries() {
    let a = build(Codec::None, 1, 1000, 500);
    let b = build(Codec::None, RAW_BLOCK_CAP, 1000, 500);
    assert_eq!(a.as_bytes(), b.as_bytes());
    assert_eq!(segments(&a.as_bytes()).2, 0);
    for i in 0..a.block_count() {
        let f = a.view().frame(i).unwrap();
        assert!(f.dictionary.is_none());
        assert!(f.decoded_len <= 16 << 10);
    }
    check(&a, 1000, 500);
    check(&Run::recover(a.as_bytes()).unwrap(), 1000, 500);
}

#[test]
fn arbitrary_content_cannot_be_mistaken_for_a_trained_dictionary() {
    let mut value = vec![7; (16 << 10) + 4];
    value[4..8].copy_from_slice(&[0x37, 0xa4, 0x30, 0xec]);
    let mut b = RunBuilder::default();
    b.add(b"key", 1, Value::Bytes(&value)).unwrap();
    let run = b.finish();
    let frame = run.view().frame(0).unwrap();
    assert!(frame.dictionary.is_none());
    Run::recover(run.as_bytes()).unwrap();
    assert_eq!(
        run.get(b"key", &mut LookupWorkspace::default())
            .unwrap()
            .unwrap()
            .value,
        Value::Bytes(&value)
    );
}

#[test]
fn raw_cuts_count_encoded_prefixes_and_restart_keys() {
    let mut b = RunBuilder::with_target_block_compressed(Codec::Zstd, 512);
    let mut key = vec![b'x'; 60_000];
    for i in 0..128u32 {
        key[59_996..].copy_from_slice(&i.to_be_bytes());
        b.add(&key, u64::from(i) + 1, Value::Bytes(&[7; 1024]))
            .unwrap();
    }
    let run = b.finish();
    // A key larger than the raw cap must occupy a singleton block.
    assert_eq!(run.block_count(), 128);
    for i in 0..run.block_count() {
        assert!(run.view().frame(i).unwrap().decoded_len < raw_block_cap(512) + 60_000 + 1024);
    }
    Run::recover(run.as_bytes()).unwrap();
}

/// Deterministic text-like records: words from a small vocabulary, with
/// some tombstones, over several segments.
fn build_text(encoding: impl Into<Encoding>) -> Run {
    let mut b = RunBuilder::new(encoding);
    for i in 0..TEXT_RECORDS {
        match text_value(i) {
            Some(value) => b.add(&text_key(i), u64::from(i % 5), Value::Bytes(&value)),
            None => b.add(&text_key(i), 7, Value::Tombstone),
        }
        .unwrap();
    }
    b.finish()
}
const TEXT_RECORDS: u32 = 40_000;
fn text_key(i: u32) -> Vec<u8> {
    format!("user:{:08}", i.wrapping_mul(7)).into_bytes()
}
fn text_value(i: u32) -> Option<Vec<u8>> {
    const WORDS: [&str; 12] = [
        "alpha", "bravo", "cache", "delta", "entry", "frame", "group", "heap", "index", "journal",
        "kilo", "level",
    ];
    if i.is_multiple_of(13) {
        return None;
    }
    let mut state = u64::from(i).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut value = format!("{{\"id\":{i},\"tags\":[");
    for _ in 0..(8 + i % 24) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        value.push_str(WORDS[(state % 12) as usize]);
        value.push(if state & 64 == 0 { ' ' } else { ',' });
    }
    value.push_str("]}");
    Some(value.into_bytes())
}

/// Pin the default encoding and check the explicit literal setting against it.
#[test]
fn the_default_encoding_builds_the_recorded_bytes() {
    let run = build_text(Codec::Zstd);
    let bytes = run.as_bytes();
    assert_eq!(run.view().segment_count(), 0);
    assert_eq!(
        (bytes.len(), crc32fast::hash(&bytes)),
        (DEFAULT_TEXT_LEN, DEFAULT_TEXT_CRC)
    );
    assert_eq!(build_text(Encoding::default()).as_bytes(), bytes);
}
const DEFAULT_TEXT_LEN: usize = 1_588_725;
const DEFAULT_TEXT_CRC: u32 = 3_292_404_356;

#[test]
fn raw_literal_runs_round_trip_without_literal_tables() {
    let fast = Encoding {
        codec: Codec::Zstd,
        raw_literals: true,
    };
    let (plain, raw) = (build_text(Codec::Zstd), build_text(fast));
    assert_eq!(build_text(fast).as_bytes(), raw.as_bytes(), "deterministic");
    let plain_counts = super::literal_counts(&plain);
    let raw_counts = super::literal_counts(&raw);
    assert!(plain_counts[2] > 0, "{plain_counts:?}");
    assert_eq!(raw_counts[2] + raw_counts[3], 0, "{raw_counts:?}");
    assert!(raw_counts[0] > 0, "{raw_counts:?}");
    assert!(raw.as_bytes().len() > plain.as_bytes().len());
    // Smaller raw blocks at the same stored target.
    assert!(raw.block_count() > plain.block_count());
    let copy = Run::recover(raw.as_bytes()).unwrap();
    let mut w = ReadWorkspace::new();
    let mut lookups = LookupWorkspace::default();
    for i in (0..TEXT_RECORDS).step_by(7) {
        let found = copy.get(&text_key(i), &mut lookups).unwrap().unwrap();
        match text_value(i) {
            Some(value) => assert_eq!(found.value, Value::Bytes(&value)),
            None => assert_eq!(found.value, Value::Tombstone),
        }
    }
    let view = copy.view();
    let mut cursor = view.cursor(&mut w);
    let mut n = 0;
    while cursor.next_record().unwrap().is_some() {
        n += 1;
        assert!(n <= TEXT_RECORDS);
    }
    assert_eq!(n, TEXT_RECORDS);
}

#[test]
fn large_trained_dictionary_round_trips_small_and_oversized_blocks() {
    use crate::run::SharedDictionary;

    // Build a >128 KiB trained dictionary and verify small blocks referencing
    // offsets across the entire dictionary as well as an oversized value.
    let mut state = 0x55aa_1234_9876_fedcu64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let vocab: Vec<Vec<u8>> = (0..1_200)
        .map(|i| {
            let mut s = format!("tok-{i:04}-").into_bytes();
            for _ in 0..180 {
                s.push(b'a' + (next() % 26) as u8);
            }
            s
        })
        .collect();
    let mut samples = Vec::new();
    let mut sizes = Vec::new();
    for s in 0..600 {
        let start = samples.len();
        for j in 0..14 {
            samples.extend_from_slice(&vocab[(s * 7 + j * 19) % vocab.len()]);
            samples.push(b'|');
        }
        sizes.push(samples.len() - start);
    }
    let dict = SharedDictionary::train(&samples, &sizes, 200 << 10, crate::ledger::Ledger::new())
        .expect("trained dictionary");
    assert!(dict.bytes.len() > 128 << 10);

    for raw_literals in [false, true] {
        let encoding = Encoding {
            codec: Codec::Zstd,
            raw_literals,
        };
        let mut builder = RunBuilder::with_target_block_compressed(encoding, 1);
        builder.set_dictionary(Some(&dict));
        let slices = [
            &dict.bytes[dict.bytes.len() / 8..dict.bytes.len() / 8 + 128],
            &dict.bytes[dict.bytes.len() / 2..dict.bytes.len() / 2 + 128],
            &dict.bytes[dict.bytes.len() - 128..],
        ];
        for (i, slice) in slices.iter().enumerate() {
            builder
                .add(format!("k{i}").as_bytes(), 0, Value::Bytes(slice))
                .unwrap();
        }
        let oversized = vec![b'x'; 512 << 10];
        builder.add(b"k9", 0, Value::Bytes(&oversized)).unwrap();
        let run = builder.finish();
        if raw_literals {
            let counts = super::literal_counts(&run);
            assert_eq!(counts[2] + counts[3], 0);
        }
        let mut ws = LookupWorkspace::default();
        for (i, slice) in slices.iter().enumerate() {
            let found = run
                .get(format!("k{i}").as_bytes(), &mut ws)
                .unwrap()
                .unwrap();
            assert_eq!(found.value, Value::Bytes(slice));
        }
        let found = run.get(b"k9", &mut ws).unwrap().unwrap();
        assert_eq!(found.value, Value::Bytes(&oversized));

        // Multi-record blocks above Zstd's default 16 KiB attach cutoff.
        let mut wide = RunBuilder::with_raw_block_target(encoding, 32 << 10);
        wide.set_dictionary(Some(&dict));
        for i in 0..400u32 {
            wide.add(&i.to_be_bytes(), 0, Value::Bytes(&vocab[i as usize]))
                .unwrap();
        }
        let wide_run = wide.finish();
        assert!(
            (0..wide_run.block_count())
                .any(|b| wide_run.view().frame(b).unwrap().decoded_len > (16 << 10))
        );
        if raw_literals {
            let counts = super::literal_counts(&wide_run);
            assert_eq!(counts[2] + counts[3], 0);
        }
        for i in (0..400u32).step_by(11) {
            let found = wide_run.get(&i.to_be_bytes(), &mut ws).unwrap().unwrap();
            assert_eq!(found.value, Value::Bytes(&vocab[i as usize]));
        }
    }
}
