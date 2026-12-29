use super::*;

fn samples() -> Vec<Vec<u8>> {
    vec![
        b"".to_vec(),
        b"0".to_vec(),
        b"\0\xff\xe0\x12\x00".repeat(50),
        b"key=123, tail=987; seq=18446744073709551615; overflow=18446744073709551616;".repeat(12),
        b"0.0,-0.2,00043,1.00,00.01,1.23456789123456789,0.01234,0.00000000000000000001".repeat(20),
        b"2000-02-29 1900-02-29 0000-01-01 0001-01-01 9999-12-31 2026-12-32".repeat(20),
        (0..5000)
            .map(|i| {
                format!(
                    "{{field={},d=2024-02-{:02},f={}.5}},",
                    i * 97,
                    i % 29 + 1,
                    i % 3
                )
            })
            .collect::<String>()
            .into_bytes(),
        (0..2000)
            .map(|i| format!(" {}", u64::MAX - i))
            .collect::<String>()
            .into_bytes(),
    ]
}

#[test]
fn exact_spelling_and_reusable_buffers() {
    let key = &b"123:987"[..];
    let rows = samples();
    let learned = Words::learn(rows.iter().map(|v| (key, v.as_slice()))).unwrap();
    let words = Words::open(&learned.bytes).unwrap();
    assert_eq!(words.memory(), learned.memory());
    let mut packer = Packer::default();
    let mut buf = vec![];
    let mut rng = crate::test_support::Rng(8);
    let random = (0..512).map(|i| {
        (0..i)
            .map(|_| {
                if rng.next().is_multiple_of(3) {
                    rng.next() as u8
                } else {
                    b'0' + (rng.next() % 10) as u8
                }
            })
            .collect()
    });
    for v in rows.into_iter().chain(random) {
        let bytes = packer.pack(&learned, key, &v);
        assert_eq!(words.validate(key, bytes), Some(v.len()));
        assert_eq!(original(bytes), v.len());
        words.unpack(key, bytes, &mut buf);
        assert_eq!(buf, v);
    }
    assert!(packer.capacity() > 0);
}

#[test]
fn final_text_and_number_stop_at_the_value_and_dictionary_boundaries() {
    let prefix = b"repeated text that pays for any inline spelling";
    let mut out = Vec::new();
    for len in 0..=COPY * 2 + 1 {
        let gap = vec![b'x'; len];
        for digits in 0..=20 {
            if len == 0 && digits == 0 {
                continue;
            }
            let kind = if digits == 0 { END } else { INT };
            let mut list = Vec::new();
            literal(
                &mut list,
                Word {
                    kind: END,
                    gap: prefix,
                },
            );
            let last = list.len();
            literal(&mut list, Word { kind, gap: &gap });
            let expected = [prefix.as_slice(), &gap, &vec![b'1'; digits]].concat();
            // Exercise a short final source, a source with room, and inline text.
            for (code, padded) in [(3, false), (0, false), (3, true)] {
                if padded {
                    literal(
                        &mut list,
                        Word {
                            kind: END,
                            gap: &[b'z'; COPY],
                        },
                    );
                }
                let words = Words::open(&list).unwrap();
                let mut bytes = Vec::new();
                put(&mut bytes, expected.len() as u64);
                bytes.extend_from_slice(&[2, code]);
                if code == 0 {
                    bytes.extend_from_slice(&list[last..]);
                }
                if digits > 0 {
                    put(&mut bytes, "1".repeat(digits).parse().unwrap());
                }
                assert_eq!(words.validate(b"", &bytes), Some(expected.len()));
                words.unpack(b"", &bytes, &mut out);
                assert_eq!(out, expected);
            }
        }
    }
}

#[test]
fn lengths_ids_spelling_and_repetitions_are_bounded() {
    let words = Words::open(&[INT, 1, b',']).unwrap();
    for bad in [
        &[][..],
        &[0, 0],
        &[22, 0],
        &[33, 1, 2],
        &[INT, 2, b'a'],
        &[INT, 0, INT, 0],
    ] {
        assert!(Words::open(bad).is_none());
    }
    for bad in [
        &[20u8, 1, 0, 2][..],
        &[40, 1, 1, 0, 2, 0, 1],
        &[40, 1, 1, 200, 1, 2, 0, 1],
        &[20, 1, 1, 10, 2, 4, 1],
        &[20, 3],
        &[20, 0, 34, 0],
        &[10, 0, DATE, 0, 0],
        &[10, 2, 0x80],
        &[128, 128, 128, 128, 2, 2, 1],
    ] {
        assert_eq!(words.validate(b"", bad), None);
    }
    let mut check = Vec::new();
    let mut packer = Packer::default();
    for value in samples() {
        let bytes = packer.pack(&words, b"", &value);
        for at in 0..bytes.len().min(200) {
            let mut changed = bytes.to_vec();
            changed[at] ^= 0xff;
            for candidate in [&bytes[..at], &changed] {
                if let Some(n) = words.decode::<true>(b"", candidate, &mut check) {
                    let mut dst = vec![];
                    words.unpack(b"", candidate, &mut dst);
                    assert_eq!(dst.len(), n);
                }
            }
        }
    }
    assert_eq!(check.capacity(), 0);
}

#[test]
fn checked_lengths_match_rendered_digits_at_every_scale() {
    let mut out = Output {
        buf: &mut [0; 24 + COPY],
        at: 0,
    };
    for scale in 0..=u64::MAX.ilog10() {
        let kind = if scale == 0 { INT } else { DATE + scale as u8 };
        for power in 0..=u64::MAX.ilog10() {
            let unit = 10u64.pow(power);
            for n in [unit - 1, unit, unit + 1, u64::MAX] {
                let field = Field {
                    spelling: Spelling {
                        kind,
                        rest: b"n=",
                        len: 2,
                    },
                    mode: 0,
                    n,
                    stride: 0,
                    end: 0,
                };
                out.at = 0;
                field.write::<false>(b"", &mut out, &mut 0).unwrap();
                let mut left = out.at;
                field.write::<true>(b"", &mut out, &mut left).unwrap();
                assert_eq!(left, 0, "scale {scale}, n {n}");
            }
        }
    }
}

#[test]
fn recovery_checks_group_lengths_after_the_frame_checksum() {
    use crate::block::Value;
    use crate::run::{Codec, Run, RunBuilder, tests::dictionary::trained};

    let dict = trained(8, Default::default()).with_words(Words::open(&[INT, 1, b',']).unwrap());
    let pool = crate::chunk::ChunkPool::new(0);
    for count in [0, 1, 9, 10, 11, 127] {
        let mut b = RunBuilder::new(Codec::Zstd);
        b.set_dictionary(Some(&dict));
        // One constant field spelling ",1" must appear exactly ten times.
        b.add_encoded(b"k", Value::Bytes(&[20, 1, 1, count, 2, 0, 1]))
            .unwrap();
        let run = b.finish();
        let copy = Run::recover_with(run.as_bytes(), &[], &pool, Some(dict.clone()));
        assert_eq!(copy.is_ok(), count == 10);
    }
}

#[test]
fn a_literal_marker_fits_beside_the_largest_value() {
    use crate::block::Value;
    use crate::run::{Codec, ReadWorkspace, Run, RunBuilder, tests::dictionary::trained};

    let dict = trained(9, Default::default()).with_words(Words::open(&[INT, 1, b',']).unwrap());
    let mut b = RunBuilder::new(Codec::Zstd);
    b.set_dictionary(Some(&dict));
    let value = vec![b'x'; MAX_VALUE_LEN];
    b.add(b"k", Value::Bytes(&value)).unwrap();
    let run = b.finish();
    let pool = crate::chunk::ChunkPool::new(0);
    let copy = Run::recover_with(run.as_bytes(), &[], &pool, Some(dict)).unwrap();
    let mut ws = ReadWorkspace::new();
    let mut cursor = copy.cursor(&mut ws);
    assert!(cursor.next_record().unwrap().unwrap().value == Value::Bytes(&value));
}

#[test]
fn a_longer_list_recodes_inline_words_including_groups_and_whole_values() {
    use crate::run::{Codec, RunBuilder, tests::dictionary::trained};

    let list = |text: &[u8]| Words::open(text).unwrap();
    let old = [INT, 1, b'a'];
    let new = [INT, 1, b'a', INT, 1, b'b'];
    let source = trained(1, Default::default()).with_words(list(&old));
    let target = trained(2, Default::default()).with_words(list(&new));
    let mut builder = RunBuilder::new(Codec::Zstd);
    builder.set_dictionary(Some(&target));
    let mut packer = Packer::default();
    let mut decoded = Vec::new();
    let varying = b"a1a324a6a81a165a4".repeat(10);
    for (value, copy) in [
        (vec![], true),
        (b"b12345".to_vec(), false),
        (b"a12345b98765".repeat(20), false),
        (b"a12345c98765".repeat(20), true),
        ([&varying[..], b"b77"].concat(), false),
        (varying, true),
    ] {
        let encoded = packer
            .pack(source.words.as_ref().unwrap(), b"", &value)
            .to_vec();
        let mut recoded = Vec::new();
        let ready = builder.encoded_value(&source, &encoded, &mut recoded);
        assert_eq!(ready, encoded.first() != Some(&0));
        assert_eq!(ready && recoded.is_empty(), copy);
        let words = target.words.as_ref().unwrap();
        let fresh = packer.pack(words, b"", &value);
        assert_eq!(encoded == fresh, copy);
        if !recoded.is_empty() {
            assert_eq!(recoded, fresh);
            assert_eq!(words.validate(b"", &recoded), Some(value.len()));
        }
        words.unpack(b"", fresh, &mut decoded);
        assert_eq!(decoded, value);
    }
}

#[test]
fn a_prediction_is_checked_against_the_current_list() {
    let a = Words::open(&[INT, 1, b'a', INT, 1, b'b']).unwrap();
    let longer = Words::grow(Some(&a), std::iter::repeat_n((&b""[..], &b"c12"[..]), 4)).unwrap();
    let shorter = Words::open(&[INT, 1, b'b']).unwrap();
    let original = b"a2b3a4b5a6b7".repeat(40);
    let mut packer = Packer::default();
    let mut out = vec![];
    for words in [&a, &shorter, &longer, &a] {
        let packed = packer.pack(words, b"", &original);
        words.unpack(b"", packed, &mut out);
        assert_eq!(out, original);
    }
    // A matching gap can precede a different kind, or a number that
    // belongs to the next gap because it has no exact spelling.
    for prefix in ["a2.5", "a001b7", "a18446744073709551616b7"] {
        let v = [prefix.as_bytes(), &original].concat();
        packer.follows.fill(2);
        let packed = packer.pack(&a, b"", &v);
        assert_ne!(packed.first(), Some(&0));
        a.unpack(b"", packed, &mut out);
        assert_eq!(out, v);
    }
    let packed = packer.pack(&a, b"", &original);
    assert_ne!(packed.first(), Some(&0));
    assert_eq!(longer.validate(b"", packed), Some(original.len()));
    longer.unpack(b"", packed, &mut out);
    assert_eq!(out, original);
    assert!(shorter.validate(b"", packed).is_none());
}
