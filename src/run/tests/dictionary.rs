//! Shared dictionaries, adaptive cuts and checked prepared-table decoding.
use crate::block::Value;
use crate::run::{
    Codec, Encoding, LookupWorkspace, MAX_BLOCK_SIZE, MAX_RAW_BLOCK_CAP, RAW_BLOCK_CAP, Run,
    RunBuilder, SAMPLE_CHUNK, dictionary_size, raw_block_cap,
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
fn recovery_requires_the_exact_dictionary_and_runs_share_it() {
    use std::sync::Arc;
    let memory = Arc::default();
    let dictionary = trained(7, Arc::clone(&memory));
    let mut builder = RunBuilder::new(Codec::Zstd);
    builder.set_dictionary(Some(&dictionary));
    for i in 0..2000u32 {
        builder
            .add(&i.to_be_bytes(), Value::Bytes(&vec![(i % 19) as u8; 700]))
            .unwrap();
    }
    let run = builder.finish();
    assert_eq!(run.view().dictionary_id, dictionary.id);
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
        builder.add(&i.to_be_bytes(), value).unwrap();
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

fn build(codec: Codec, target: usize, count: u32, size: usize) -> Run {
    let mut b = RunBuilder::with_target_block_compressed(codec, target);
    for i in 0..count {
        b.add(&i.to_be_bytes(), Value::Bytes(&vec![(i % 19) as u8; size]))
            .unwrap();
    }
    b.finish()
}
#[test]
fn adaptive_blocks_reach_but_do_not_exceed_the_raw_cap() {
    let run = build(Codec::Zstd, MAX_BLOCK_SIZE, 300, 4096);
    let lengths: Vec<_> = (0..run.block_count())
        .map(|i| run.view().frame(i).unwrap().decoded_len)
        .collect();
    assert!(lengths.iter().all(|&n| n <= MAX_RAW_BLOCK_CAP));
    assert!(lengths.iter().any(|&n| n > MAX_RAW_BLOCK_CAP - 8192));
    // A fixed-value singleton has a 26-byte split header, directory and key.
    let exact = build(Codec::Zstd, MAX_BLOCK_SIZE, 2, MAX_RAW_BLOCK_CAP - 26);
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
fn uncompressed_blocks_have_one_raw_length_whatever_the_stored_target() {
    let runs = [1, RAW_BLOCK_CAP].map(|target| build(Codec::None, target, 1000, 500));
    assert_eq!(runs[0].as_bytes(), runs[1].as_bytes());
    let lengths = (0..runs[0].block_count()).map(|i| runs[0].view().frame(i).unwrap().decoded_len);
    assert!(lengths.max().unwrap() <= 16 << 10);
}

#[test]
fn raw_cuts_count_encoded_prefixes_and_restart_keys() {
    let mut b = RunBuilder::with_target_block_compressed(Codec::Zstd, 512);
    let mut key = vec![b'x'; 60_000];
    for i in 0..128u32 {
        key[59_996..].copy_from_slice(&i.to_be_bytes());
        b.add(&key, Value::Bytes(&[7; 1024])).unwrap();
    }
    let run = b.finish();
    // A key larger than the raw cap must occupy a singleton block.
    assert_eq!(run.block_count(), 128);
    for i in 0..run.block_count() {
        assert!(run.view().frame(i).unwrap().decoded_len < raw_block_cap(512) + 60_000 + 1024);
    }
    Run::recover(run.as_bytes()).unwrap();
}

/// Random letters: nothing in them repeats, but eight bits a letter are too
/// many, so an encoder that may compress literals does.
#[test]
fn raw_literals_stay_raw_with_or_without_a_dictionary() {
    let dictionary = trained(9, std::sync::Arc::default());
    let mut rng = crate::test_support::Rng(19);
    let values: Vec<Vec<u8>> = (0..500)
        .map(|_| (0..200).map(|_| b'a' + rng.below(26) as u8).collect())
        .collect();
    let encodings = [true, false].map(|raw_literals| Encoding {
        codec: Codec::Zstd,
        raw_literals,
    });
    for dictionary in [None, Some(&dictionary)] {
        let [fast, small] = encodings.map(|encoding| {
            let mut builder = RunBuilder::with_raw_block_target(encoding, 16 << 10);
            builder.set_dictionary(dictionary);
            for (i, value) in values.iter().enumerate() {
                let key = (i as u32).to_be_bytes();
                builder.add(&key, Value::Bytes(value)).unwrap();
            }
            super::literal_counts(&builder.finish())
        });
        assert_eq!(fast[2] + fast[3], 0, "{fast:?}");
        assert!(small[2] + small[3] > 0, "{small:?}");
    }
    // A candidate dictionary is judged by the encoding it is for.
    let [fast, small] =
        encodings.map(|encoding| dictionary_size(&[values.concat()], None, encoding));
    assert!(fast > small);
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
                .add(format!("k{i}").as_bytes(), Value::Bytes(slice))
                .unwrap();
        }
        let oversized = vec![b'x'; 512 << 10];
        builder.add(b"k9", Value::Bytes(&oversized)).unwrap();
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
            assert_eq!(found, Value::Bytes(slice));
        }
        let found = run.get(b"k9", &mut ws).unwrap().unwrap();
        assert_eq!(found, Value::Bytes(&oversized));

        // Multi-record blocks above Zstd's default 16 KiB attach cutoff.
        let mut wide = RunBuilder::with_raw_block_target(encoding, 32 << 10);
        wide.set_dictionary(Some(&dict));
        for i in 0..400u32 {
            wide.add(&i.to_be_bytes(), Value::Bytes(&vocab[i as usize]))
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
            assert_eq!(found, Value::Bytes(&vocab[i as usize]));
        }
    }
}

#[test]
fn packed_training_reaches_later_patterns_after_a_repetitive_prefix() {
    let mut data = Vec::new();
    let mut sizes = Vec::new();
    let mut rng = crate::test_support::Rng(41);
    for i in 0..2048 {
        let start = data.len();
        if i < 1024 {
            data.extend(b"common fields ".repeat(32));
        } else {
            data.extend(b"later pattern ");
            for _ in 0..48 {
                data.extend(rng.next().to_le_bytes());
            }
        }
        sizes.push(data.len() - start);
    }
    let target = 128 << 10;
    let mut direct = Vec::with_capacity(target);
    zstd_safe::train_from_buffer(&mut direct, &data, &sizes).unwrap();
    assert!(direct.len() < target);
    let dict = crate::run::SharedDictionary::train_packed(
        &data,
        &sizes,
        target,
        std::sync::Arc::default(),
    )
    .unwrap();
    assert_eq!(dict.bytes.len(), target);
    assert!(dict.bytes.windows(13).any(|w| w == b"later pattern"));
}
