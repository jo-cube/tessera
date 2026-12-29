use super::*;

impl RunPrefixFilter {
    /// Check every kept prefix once as the walk visits keys in order.
    pub(in crate::run) fn check_prefixes(&self) -> impl FnMut(&[u8]) -> bool + '_ {
        let rule = PrefixFilter::from_tag(self.tag).expect("checked prefix tag");
        let mut changes = PrefixChanges::new(rule).expect("nonempty prefix rule");
        move |key| {
            let mut present = true;
            changes.for_each_new(key, |entry| {
                if self.levels == 0 || self.levels & (1 << entry.level()) != 0 {
                    present &= self.filter.may_contain(entry.hash);
                }
            });
            present
        }
    }
}

fn filter(keys: &[&[u8]]) -> KeyFilter {
    let mut hashes = KeyHashes::new();
    for key in keys {
        hashes.add(key);
    }
    hashes.finish().unwrap()
}

#[test]
fn persisted_filters_keep_their_hash_and_bits() {
    // Golden hashes are independent of std's
    // DefaultHasher implementation and the machine's byte order.
    assert_eq!(hash(b""), 0xefd0_1f60_ba99_2926);
    assert_eq!(hash(b"a"), 0x82a2_a958_a9be_ce5b);
    assert_eq!(hash(b"abc"), 0x33eb_af99_27cb_c5bd);
    let original = filter(&[b"a", b"b", b"c"]);
    let bytes: Vec<_> = original.encoded().flatten().collect();
    let restored = KeyFilter::decode(&bytes).unwrap();
    assert_eq!(restored.blocks, original.blocks);
    assert_eq!(restored.blocks.as_ptr().addr() % 64, 0);
    assert_eq!(restored.build_bytes(), 0);
    assert!(
        [b"a", b"b", b"c"]
            .iter()
            .all(|key| restored.may_contain(hash(*key)))
    );
    assert!(KeyFilter::decode(&[]).is_none());
    assert!(KeyFilter::decode(&[0; 7]).is_none());
    assert!(KeyFilter::decode(&[0; 63]).is_none());
    assert!(KeyFilter::decode(&[0; 65]).is_none());
}

#[test]
fn every_key_added_is_reported_present() {
    let large = vec![0xFF; 4096];
    let mut keys: Vec<Vec<u8>> = vec![Vec::new(), vec![0], vec![0xFF], large];
    keys.extend((0..20_000u32).map(|i| i.to_be_bytes().to_vec()));
    keys.sort();
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let filter = filter(&refs);
    assert!(keys.iter().all(|key| filter.may_contain(hash(key))));
    assert_eq!(filter.blocks.as_ptr().addr() % 64, 0);
    assert!(filter.bytes() >= keys.len() * BITS_PER_KEY / 8);
    assert!(filter.bytes() < keys.len() * BITS_PER_KEY / 8 + 64);
    // One million absent keys; fixed hashes make this reproducible.
    let passed = (20_000..1_020_000u32)
        .filter(|i| filter.may_contain(hash(&i.to_be_bytes())))
        .count();
    println!("blocked Bloom: {passed}/1000000 absent keys passed");
    assert!((8_000..13_000).contains(&passed), "{passed}/1000000");
}

#[test]
fn adjacent_equal_hashes_count_once() {
    let mut hashes = KeyHashes::new();
    for key in [&b"a"[..], b"a", b"a", b"b", b"b"] {
        hashes.add(key);
    }
    assert_eq!(hashes.hashes.len(), 2);
    // Ten bits per key, rounded to a whole cache line.
    assert_eq!(hashes.finish().unwrap().bytes(), 64);
}

/// Over edge keys with key limits drawn below and
/// above the keys seen, and prefix filter rules of every kind: a key filter
/// exists only for some keys within its limit and holds every key, as
/// does the same filter decoded from its words; a bottom prefix filter
/// exists only where at least sixteen records share each prefix (an upper
/// prefix filter exists whenever any key fits the rule), carries its
/// rule's tag, and holds every prefix the rule finds, built or decoded.
#[test]
fn a_key_filter_never_hides_a_present_key_built_or_reloaded() {
    let mut rng = crate::test_support::Rng(0x6669_6c74);
    let rules = [
        PrefixFilter::Prefix(1),
        PrefixFilter::Prefix(3),
        PrefixFilter::Segments {
            delim: 0xff,
            count: 1,
        },
        PrefixFilter::Segments {
            delim: b'/',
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
            count: 4,
        },
    ];
    let mut reach = [0; 6];
    for case in 0..360 {
        let max_len = [12, 96, 600][rng.below(3)];
        let count = rng.below(400);
        let mut keys = match count {
            0 => Vec::new(),
            _ => crate::test_support::edge_keys(&mut rng, count, max_len),
        };
        // Mix in keys with empty segments, trailing delimiters, and mixed depth.
        if count > 0 && case % 3 == 0 {
            for extra in [
                &b"/"[..],
                b"//",
                b"/a/",
                b"a/",
                b"a//b",
                b"a/b/",
                b"a/b/c/",
                b"a/b0",
                b"a/c/d/e/f",
            ] {
                keys.push(extra.to_vec());
            }
            keys.sort();
            keys.dedup();
        }
        let distinct_keys = keys.len();
        let limit = [distinct_keys / 2, distinct_keys, MAX_FILTER_KEYS][rng.below(3)];
        let rule = rules[rng.below(rules.len())];
        let bottom = rng.below(2) == 0;
        let mut hashes = KeyHashes::with_limit(limit);
        let mut prefixes = PrefixHashes::new(rule, bottom).unwrap();
        let records = keys.len();
        for key in &keys {
            hashes.add(key);
            prefixes.add(key);
        }
        let context = format!("case {case} {rule:?} bottom={bottom} limit {limit}");

        let filter = hashes.finish();
        assert_eq!(
            filter.is_some(),
            distinct_keys > 0 && distinct_keys <= limit,
            "{context}"
        );
        if let Some(filter) = filter {
            let words: Vec<u8> = filter.encoded().flatten().collect();
            let decoded = KeyFilter::decode(&words).unwrap();
            for key in &keys {
                let hash = hash(key);
                assert!(filter.may_contain(hash), "{context} {key:02x?}");
                assert!(decoded.may_contain(hash), "{context} {key:02x?}");
            }
            reach[0] += 1;
        }

        let prefix = prefixes.finish(records);
        match rule {
            PrefixFilter::SegmentsUpTo { delim, count } => {
                let capped = count.min(MAX_SEGMENT_LEVELS);
                let mut expected_levels = 0u64;
                let mut total_kept = 0usize;
                let mut per_level: Vec<Vec<&[u8]>> = Vec::with_capacity(capped);
                for level in 1..=capped {
                    let mut slices: Vec<&[u8]> = keys
                        .iter()
                        .filter_map(|key| crate::engine::segments_slice(key, delim, level))
                        .collect();
                    slices.dedup();
                    if !bottom || slices.len() * BOTTOM_RECORDS_PER_PREFIX <= records {
                        expected_levels |= 1u64 << (level - 1);
                        total_kept += slices.len();
                    }
                    per_level.push(slices);
                }
                let expected = total_kept > 0;
                assert_eq!(prefix.is_some(), expected, "{context}");
                if let Some(prefix) = prefix {
                    assert_eq!(prefix.tag(), rule.tag(), "{context}");
                    assert_eq!(prefix.levels, expected_levels, "{context}");
                    if bottom && expected_levels != allowed_levels_mask(count) {
                        reach[4] += 1;
                    }
                    reach[5] += 1;
                    let filter = prefix.filter();
                    let words: Vec<u8> = filter.encoded().flatten().collect();
                    let decoded = KeyFilter::decode(&words).unwrap();
                    for (idx, slices) in per_level.iter().enumerate() {
                        if expected_levels & (1u64 << idx) == 0 {
                            continue;
                        }
                        for &slice in slices {
                            let h = hash(slice);
                            assert!(
                                decoded.may_contain(h),
                                "{context} L{} {slice:02x?}",
                                idx + 1
                            );
                        }
                    }
                    // Every present key (and every coarse prefix of it) is never excluded.
                    for key in &keys {
                        if let Some(p) = rule.probe(key) {
                            assert!(!prefix.excludes(&p), "{context} full {key:02x?}");
                        }
                        for level in 1..=capped {
                            if let Some(slice) = crate::engine::segments_slice(key, delim, level) {
                                let mut with_delim = slice.to_vec();
                                with_delim.push(delim);
                                let p = rule.probe(&with_delim).unwrap();
                                assert!(
                                    !prefix.excludes(&p),
                                    "{context} L{level} {with_delim:02x?}"
                                );
                            }
                        }
                    }
                }
            }
            _ => {
                let mut slices: Vec<&[u8]> =
                    keys.iter().filter_map(|key| rule.slice(key)).collect();
                slices.dedup();
                let expected = !slices.is_empty()
                    && (!bottom || slices.len() * BOTTOM_RECORDS_PER_PREFIX <= records);
                assert_eq!(prefix.is_some(), expected, "{context}");
                if bottom {
                    reach[1 + usize::from(expected)] += 1;
                } else if expected {
                    reach[3] += 1;
                }
                if let Some(prefix) = prefix {
                    assert_eq!(prefix.tag(), rule.tag(), "{context}");
                    assert_eq!(prefix.levels, 0, "{context}");
                    let filter = prefix.filter();
                    let words: Vec<u8> = filter.encoded().flatten().collect();
                    let decoded = KeyFilter::decode(&words).unwrap();
                    for slice in slices {
                        let hash = hash(slice);
                        assert!(
                            !prefix.excludes(&PrefixProbe::single(rule.tag(), hash)),
                            "{context} {slice:02x?}"
                        );
                        assert!(decoded.may_contain(hash), "{context} {slice:02x?}");
                    }
                }
            }
        }
    }
    assert!(reach.iter().all(|&n| n > 0), "{reach:?}");
}

#[test]
fn prefix_filters_apply_density_gate_only_on_bottom_runs() {
    let rule = PrefixFilter::Segments {
        delim: b'/',
        count: 2,
    };
    let build = |keys: usize, records: usize, bottom: bool| {
        let mut hashes = PrefixHashes::new(rule, bottom).unwrap();
        for key in 0..keys {
            for record in 0..records {
                hashes.add(format!("item/{key}/{record}").as_bytes());
            }
        }
        // Keys the rule does not fit add nothing.
        hashes.add(b"unfit");
        hashes.add(b"item/only-one-slash");
        hashes.finish(keys * records + 2)
    };
    let bottom_ok = build(10, 16, true).unwrap();
    assert!((0..10).all(|key| {
        !bottom_ok.excludes(&PrefixProbe::single(
            rule.tag(),
            hash(format!("item/{key}").as_bytes()),
        ))
    }));
    assert_eq!(bottom_ok.tag(), rule.tag());
    assert_eq!(bottom_ok.filter().bytes(), 64);
    assert!(build(10, 15, true).is_none());
    // Upper runs build even with 1 record per prefix.
    let upper_ok = build(10, 1, false).unwrap();
    assert!((0..10).all(|key| {
        !upper_ok.excludes(&PrefixProbe::single(
            rule.tag(),
            hash(format!("item/{key}").as_bytes()),
        ))
    }));
    // A probe under a different tag is never excluded.
    assert!(!upper_ok.excludes(&PrefixProbe::single(
        PrefixFilter::Prefix(4).tag(),
        hash(b"absent"),
    )));
    assert!(PrefixHashes::new(PrefixFilter::None, false).is_none());

    // SegmentsUpTo: bottom runs gate each level independently.
    let multi = PrefixFilter::SegmentsUpTo {
        delim: b'/',
        count: 2,
    };
    // 10 items x 4 locations x 5 dates = 200 records:
    // L1 has 10 distinct (20 rec/prefix >= 16 -> kept),
    // L2 has 40 distinct (5 rec/prefix < 16 -> dropped).
    let mut hashes = PrefixHashes::new(multi, true).unwrap();
    for item in 0..10 {
        for loc in 0..4 {
            for day in 0..5 {
                hashes.add(format!("i{item:02}/l{loc:02}/d{day:02}").as_bytes());
            }
        }
    }
    let partial = hashes.finish(200).unwrap();
    assert_eq!(partial.levels, 0b01);
    // Level-1 scan for an absent item is excluded, and a level-2 scan for
    // that absent item falls back to level 1 and is also excluded.
    let absent_l1 = (100..200)
        .filter(|i| partial.excludes(&multi.probe(format!("i{i:03}/").as_bytes()).unwrap()))
        .count();
    let absent_l2_item = (100..200)
        .filter(|i| partial.excludes(&multi.probe(format!("i{i:03}/l00/").as_bytes()).unwrap()))
        .count();
    assert!(absent_l1 >= 95, "{absent_l1}/100");
    assert!(absent_l2_item >= 95, "{absent_l2_item}/100");
    // Present item with absent location cannot be ruled out because L2 was dropped.
    assert!(!partial.excludes(&multi.probe(b"i00/l99/").unwrap()));

    // Mixed-depth bottom run: 200 shallow 1-slash keys (200 distinct L1, fails)
    // plus 20 deep 2-slash keys sharing one L2 prefix (1 distinct L2, passes).
    let mut mixed = PrefixHashes::new(multi, true).unwrap();
    for i in 0..20 {
        mixed.add(format!("deep/loc/{i:02}").as_bytes());
    }
    for i in 0..200 {
        mixed.add(format!("u{i:03}/x").as_bytes());
    }
    let mixed_filter = mixed.finish(220).unwrap();
    assert_eq!(mixed_filter.levels, 0b10);
    // Level-1 scan cannot use L2-only filter; level-2 scan excludes absent L2.
    assert!(!mixed_filter.excludes(&multi.probe(b"missing/").unwrap()));
    assert!(!mixed_filter.excludes(&multi.probe(b"deep/loc/").unwrap()));
    let absent_l2 = (0..100)
        .filter(|i| {
            mixed_filter.excludes(&multi.probe(format!("deep/miss{i}/").as_bytes()).unwrap())
        })
        .count();
    assert!(absent_l2 >= 95, "{absent_l2}/100");

    // Tight hash limit drops the largest level while keeping denser levels.
    let mut bounded = PrefixHashes::new(multi, false).unwrap();
    let PrefixHashesKind::Multi(hashes) = &mut bounded.kind else {
        unreachable!()
    };
    hashes.limit = 50;
    for item in 0..5 {
        for loc in 0..20 {
            bounded.add(format!("i{item:02}/l{loc:02}/d0").as_bytes());
        }
    }
    let kept = bounded.finish(100).unwrap();
    assert_eq!(kept.levels, 0b01);
    for item in 0..5 {
        assert!(!kept.excludes(&multi.probe(format!("i{item:02}/").as_bytes()).unwrap()));
    }
}

#[test]
fn prefix_filter_tags_round_trip_and_reject_invalid_encodings() {
    let rules = [
        PrefixFilter::Prefix(0),
        PrefixFilter::Prefix(1),
        PrefixFilter::Prefix(4),
        PrefixFilter::Segments {
            delim: b'/',
            count: 1,
        },
        PrefixFilter::Segments {
            delim: b'/',
            count: 2,
        },
        PrefixFilter::Segments {
            delim: b':',
            count: 2,
        },
        PrefixFilter::SegmentsUpTo {
            delim: b'/',
            count: 1,
        },
        PrefixFilter::SegmentsUpTo {
            delim: b'/',
            count: 2,
        },
        PrefixFilter::SegmentsUpTo {
            delim: b':',
            count: 5,
        },
    ];
    let tags: Vec<u64> = rules.iter().map(|r| r.tag()).collect();
    assert!(tags.iter().all(|&tag| tag != 0));
    assert!((1..tags.len()).all(|i| !tags[..i].contains(&tags[i])));
    for (rule, tag) in rules.into_iter().zip(tags) {
        assert_eq!(PrefixFilter::from_tag(tag), Some(rule));
    }
    assert_eq!(PrefixFilter::None.tag(), 0);
    assert_eq!(PrefixFilter::from_tag(0), Some(PrefixFilter::None));
    // Unknown kind, non-zero upper bits, zero segment count.
    assert_eq!(PrefixFilter::from_tag(1 << 8), None);
    assert_eq!(PrefixFilter::from_tag(4), None);
    assert_eq!(PrefixFilter::from_tag(1 | (1u64 << 40)), None);
    assert_eq!(PrefixFilter::from_tag(2 | (u64::from(b'/') << 8)), None);
    assert_eq!(PrefixFilter::from_tag(3 | (u64::from(b'/') << 8)), None);
    assert_eq!(
        PrefixFilter::from_tag(2 | (u64::from(b'/') << 8) | (1 << 16) | (1u64 << 48)),
        None
    );
    assert_eq!(
        PrefixFilter::from_tag(3 | (u64::from(b'/') << 8) | (1 << 16) | (1u64 << 48)),
        None
    );
}

/// The buffer never holds more than its limit, nor much more than twice
/// the keys seen.
#[test]
fn the_hash_buffer_grows_within_its_limit() {
    let mut hashes = KeyHashes::with_limit(5_000);
    for i in 0..3_000u32 {
        hashes.add(&i.to_be_bytes());
    }
    assert!(hashes.held_bytes() <= 5_000 * 8, "{}", hashes.held_bytes());
    assert!(hashes.held_bytes() < 2 * 3_000 * 8 + 64);
    hashes.limit_to(2_000);
    assert_eq!((hashes.disabled(), hashes.held_bytes()), (true, 0));
    hashes.add(b"another");
    assert!(hashes.finish().is_none());
}
