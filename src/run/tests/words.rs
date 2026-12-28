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
    let mut check = vec![];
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
        assert_eq!(words.validate(key, bytes, &mut check), Some(v.len()));
        assert_eq!(original(bytes), v.len());
        words.unpack(key, bytes, &mut buf);
        assert_eq!(buf, v);
    }
    assert!(packer.capacity() > 0);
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
    let mut check = vec![];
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
        assert_eq!(words.validate(b"", bad, &mut check), None);
    }
    let mut packer = Packer::default();
    for value in samples() {
        let bytes = packer.pack(&words, b"", &value);
        for at in 0..bytes.len().min(200) {
            let mut changed = bytes.to_vec();
            changed[at] ^= 0xff;
            for candidate in [&bytes[..at], &changed] {
                if let Some(n) = words.validate(b"", candidate, &mut check) {
                    let mut dst = vec![];
                    words.unpack(b"", candidate, &mut dst);
                    assert_eq!(dst.len(), n);
                }
            }
        }
    }
    assert!(check.capacity() < 128);
}
