//! Tests for partition keys, routing, cuts, atomic multi-partition visibility,
//! rule changes across reopens, per-keyspace prefix filters, and a randomized
//! model-based oracle across K = 1, 4 and 8.

use super::*;
use crate::test_support::HANG_GUARD;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Barrier, mpsc};

const fn seg(delim: u8, count: usize) -> PartitionKey {
    PartitionKey::Segments { delim, count }
}

fn custom_prefix_4(key: &[u8]) -> Option<usize> {
    (key.len() >= 4).then_some(4)
}

fn custom_second_colon(key: &[u8]) -> Option<usize> {
    let first = key.iter().position(|&b| b == b':')?;
    let second = key[first + 1..].iter().position(|&b| b == b':')?;
    Some(first + 1 + second)
}

fn custom_oversized(key: &[u8]) -> Option<usize> {
    if key.starts_with(b"bad") {
        Some(key.len() + 10)
    } else {
        key.iter().position(|&b| b == b':')
    }
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tessera-part-{tag}-{}-{:032x}",
        std::process::id(),
        checkpoint::new_run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        self.0
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() >> 16) as usize % bound
    }
}

/// Finds `count` distinct keys in `ks` that map to distinct partitions.
fn distinct_partition_keys(
    ks: &Keyspace,
    count: usize,
    make: impl Fn(usize) -> Vec<u8>,
) -> Vec<(usize, Vec<u8>)> {
    let mut found: Vec<(usize, Vec<u8>)> = Vec::new();
    for i in 0..10_000 {
        let key = make(i);
        let p = ks.partition_of(&key);
        if !found.iter().any(|(seen, _)| *seen == p) {
            found.push((p, key));
            if found.len() == count {
                found.sort_by_key(|(p, _)| *p);
                return found;
            }
        }
    }
    panic!("could not find {count} distinct partitions");
}

#[test]
fn empty_partitions_hold_no_arena_chunks() {
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    assert_eq!(engine.core.partitions.len(), 8);
    assert_eq!(engine.engine_stats().pool_in_use_bytes, 0);

    // One write fills one chunk of the one partition it routes to.
    let plain = engine.keyspace("plain").unwrap();
    plain.put(b"k", b"v").unwrap();
    assert_eq!(
        engine.engine_stats().pool_in_use_bytes,
        crate::chunk::CHUNK_BYTES
    );
}

/// Partitions holding at least one record of the active memtables.
fn filled_partitions(engine: &Engine) -> Vec<usize> {
    (0..engine.core.partitions.len())
        .filter(|&p| !engine.core.read_partition_at(p).active.is_empty())
        .collect()
}

#[test]
fn keys_the_rule_does_not_fit_spread_by_whole_key() {
    type MakeKey = fn(usize) -> String;
    let unfit: [(PartitionKey, MakeKey); 4] = [
        (PartitionKey::Prefix(8), |i| format!("s{i}")),
        (seg(b':', 1), |i| format!("nodelim{i}")),
        (seg(b':', 2), |i| format!("one:delim{i}")),
        (PartitionKey::Custom(custom_oversized), |i| {
            format!("bad{i}:x")
        }),
    ];
    for (rule, make) in unfit {
        let engine = Engine::in_memory(Options {
            partitions: Some(8),
            partition_key: rule,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("ks").unwrap();
        for i in 0..64 {
            let key = make(i);
            assert_eq!(
                ks.partition_of(key.as_bytes()),
                PartitionKey::WholeKey.partition_of(key.as_bytes(), 8),
                "{rule:?} {key}"
            );
            ks.put(key.as_bytes(), b"v").unwrap();
        }
        let filled = filled_partitions(&engine);
        assert!(filled.len() > 1, "{rule:?} filled only {filled:?}");
        // Every unfit key stays visible to full scans.
        let mut reader = engine.reader();
        let mut scan = reader.prefix(&ks, b"");
        let mut seen = 0;
        while scan.next().unwrap().is_some() {
            seen += 1;
        }
        assert_eq!(seen, 64, "{rule:?}");
    }
}

#[test]
fn keys_sharing_a_partition_key_colocate_across_keyspaces() {
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        partition_key: seg(b':', 1),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let state = engine.keyspace("state").unwrap();
    let win = engine.keyspace("win").unwrap();
    for i in 0..32u32 {
        let k1 = format!("user{i}:state");
        let k2 = format!("user{i}:win:5");
        assert_eq!(
            state.partition_of(k1.as_bytes()),
            win.partition_of(k2.as_bytes())
        );
        let mut batch = WriteBatch::new();
        batch.put(&state, k1.as_bytes(), b"s");
        batch.put(&win, k2.as_bytes(), b"w");
        assert_eq!(batch.partitions().len(), 1);
        engine.write(&batch).unwrap();
    }
    for i in 0..32u32 {
        let k1 = format!("user{i}:state");
        let k2 = format!("user{i}:win:5");
        assert_eq!(
            state.get(k1.as_bytes()).unwrap().as_deref(),
            Some(&b"s"[..])
        );
        assert_eq!(win.get(k2.as_bytes()).unwrap().as_deref(), Some(&b"w"[..]));
    }
}

#[test]
fn reopening_with_another_rule_reads_everything_stored() {
    let dir = temp_dir("rule-change");
    let open = |parts: usize, rule: PartitionKey| {
        Engine::open(
            &dir,
            Options {
                partitions: Some(parts),
                partition_key: rule,
                background_compaction: None,
                ..Options::default()
            },
        )
        .unwrap()
    };
    let engine = open(4, seg(b':', 1));
    let orders = engine.keyspace("orders").unwrap();
    let custom = engine.keyspace("custom").unwrap();
    orders.put(b"user42:order:1", b"open").unwrap();
    custom.put(b"abcd:1", b"v").unwrap();
    // Every handle of a name routes alike.
    let again = engine.existing_keyspace("orders").unwrap().unwrap();
    assert_eq!(
        again.get(b"user42:order:1").unwrap().as_deref(),
        Some(&b"open"[..])
    );
    engine.checkpoint().unwrap();
    drop((orders, custom, again));
    engine.close().unwrap();

    for (parts, rule) in [
        (8, PartitionKey::Prefix(6)),
        (2, PartitionKey::Custom(custom_prefix_4)),
        (8, PartitionKey::WholeKey),
    ] {
        let reopened = open(parts, rule);
        let orders = reopened.existing_keyspace("orders").unwrap().unwrap();
        assert_eq!(
            orders.get(b"user42:order:1").unwrap().as_deref(),
            Some(&b"open"[..])
        );
        orders.put(b"user42:order:2", b"shipped").unwrap();
        let mut reader = reopened.reader();
        let mut scan = reader.prefix(&orders, b"user42:");
        let mut keys = Vec::new();
        while let Some((key, _)) = scan.next().unwrap() {
            keys.push(key.to_vec());
        }
        assert_eq!(
            keys,
            [b"user42:order:1".to_vec(), b"user42:order:2".to_vec()],
            "{rule:?}"
        );
        drop(scan);
        drop(reader);
        // Leave the next reopen what the checkpoint held.
        orders.delete(b"user42:order:2").unwrap();
        drop(orders);
        reopened.close().unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Records and run blocks loaded by a prefix scan of `prefix`, and by a range
/// scan of the same keys.
fn scan_counts(engine: &Engine, ks: &Keyspace, prefix: &[u8]) -> [(usize, u64); 2] {
    let upper = [prefix, &[0xff]].concat();
    [false, true].map(|range| {
        let mut reader = engine.reader();
        let mut scan = if range {
            reader.range(ks, prefix..upper.as_slice())
        } else {
            reader.prefix(ks, prefix)
        };
        let mut records = 0;
        while scan.next().unwrap().is_some() {
            records += 1;
        }
        drop(scan);
        (records, reader.counters().blocks_loaded)
    })
}

/// Writes items with even IDs below 64, keyed `{lead}{item:08x}/{location:04x}`,
/// with `locations` each, and flushes them into one run.
fn put_items(
    engine: &Engine,
    ks: &Keyspace,
    lead: &str,
    locations: impl Iterator<Item = u32> + Clone,
) {
    for item in (0..64u32).step_by(2) {
        for location in locations.clone() {
            let key = format!("{lead}{item:08x}/{location:04x}");
            ks.put(key.as_bytes(), b"location").unwrap();
        }
    }
    engine.flush().unwrap();
}

#[test]
fn absent_prefix_scans_decode_no_block_in_settled_or_scattered_runs() {
    fn settle(engine: &Engine) {
        if engine.core.waves.is_some() {
            engine.wait_for_compaction().unwrap();
        } else {
            let mut ws = MergeWorkspace::new();
            while engine.compact(&mut ws).unwrap().is_some() {}
        }
    }
    for (rule, lead) in [
        (
            PrefixFilter::Segments {
                delim: b'/',
                count: 1,
            },
            "",
        ),
        (
            PrefixFilter::Segments {
                delim: b'/',
                count: 2,
            },
            "item/",
        ),
        (PrefixFilter::Prefix(8), ""),
    ] {
        // Default WholeKey routing proves prefix filters are decoupled from
        // memtable partitioning.
        let engine = Engine::in_memory(Options {
            partitions: Some(4),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule))
            .unwrap();
        let plain = engine.keyspace("plain").unwrap();
        // Sibling keyspace with no prefix filter pays nothing.
        put_items(&engine, &plain, lead, 0..2);
        assert_eq!(
            engine
                .core
                .read_shared()
                .keyspaces
                .get(&plain.id())
                .unwrap()
                .runs
                .iter()
                .map(|r| r.run.prefix_filter_bytes())
                .sum::<usize>(),
            0,
            "{rule:?}"
        );

        let present_prefix = format!("{lead}00000020/");
        let absent_prefix = format!("{lead}00000021/");
        // Two level-0 runs, each spanning every item (>= 16 records/item).
        put_items(&engine, &ks, lead, (0..64).step_by(2));
        put_items(&engine, &ks, lead, (1..64).step_by(2));
        // Compact into the bottom level, then verify settled runs skip absent
        // prefixes with 0 block decodes (and present scans return all 64).
        settle(&engine);
        for (records, blocks) in scan_counts(&engine, &ks, present_prefix.as_bytes()) {
            assert!(records == 64 && blocks > 0, "{rule:?}: settled present");
        }
        assert_eq!(
            scan_counts(&engine, &ks, absent_prefix.as_bytes()),
            [(0, 0); 2],
            "{rule:?}: settled absent"
        );

        // Beside settled data, add scattered-update level-0 flushes with only
        // 1 or 2 locations per item (far below the 16-record bottom gate).
        put_items(&engine, &ks, lead, 0..1);
        put_items(&engine, &ks, lead, 1..3);
        for (records, blocks) in scan_counts(&engine, &ks, present_prefix.as_bytes()) {
            assert!(records == 64 && blocks > 0, "{rule:?}: writer present");
        }
        assert_eq!(
            scan_counts(&engine, &ks, absent_prefix.as_bytes()),
            [(0, 0); 2],
            "{rule:?}: scattered L0 absent must load zero blocks"
        );
    }

    // SegmentsUpTo filters both coarse (level 1) and fine (level 2) prefix and
    // range scans in settled and scattered runs, and falls back to level 1 when
    // a bottom run drops sparse level 2.
    {
        let rule = PrefixFilter::SegmentsUpTo {
            delim: b'/',
            count: 2,
        };
        let engine = Engine::in_memory(Options {
            partitions: Some(4),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule))
            .unwrap();
        let put_two_level = |dates: std::ops::Range<u32>| {
            for item in (0..32u32).step_by(2) {
                for loc in (0..8u32).step_by(2) {
                    for date in dates.clone() {
                        let key = format!("{item:08x}/{loc:04x}/{date:04x}");
                        ks.put(key.as_bytes(), b"v").unwrap();
                    }
                }
            }
            engine.flush().unwrap();
        };
        // 16 items x 4 locations x 20 dates = 1280 records (both L1 and L2 >= 16 rec/prefix).
        put_two_level(0..10);
        put_two_level(10..20);
        settle(&engine);
        // Present at L1 (80 records) and L2 (20 records).
        for (records, blocks) in scan_counts(&engine, &ks, b"00000010/") {
            assert!(records == 80 && blocks > 0, "settled L1 present");
        }
        for (records, blocks) in scan_counts(&engine, &ks, b"00000010/0002/") {
            assert!(records == 20 && blocks > 0, "settled L2 present");
        }
        // Absent at L1, absent item at L2, and present item + absent location at L2.
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/"),
            [(0, 0); 2],
            "settled L1 absent"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/0002/"),
            [(0, 0); 2],
            "settled L2 absent item"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000010/0003/"),
            [(0, 0); 2],
            "settled L2 absent location"
        );
        // Range scan whose bounds share only level 1 (`00000011/`).
        let mut reader = engine.reader();
        let mut scan = reader.range(&ks, &b"00000011/0000/0000"[..]..&b"00000011/ffff/ffff"[..]);
        assert!(scan.next().unwrap().is_none());
        drop(scan);
        assert_eq!(
            reader.counters().blocks_loaded,
            0,
            "range sharing only L1 must skip"
        );

        // Scattered L0 updates (1 date per item-location) still skip at both levels.
        put_two_level(0..1);
        put_two_level(1..2);
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/"),
            [(0, 0); 2],
            "scattered L0 L1 absent"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/0002/"),
            [(0, 0); 2],
            "scattered L0 L2 absent item"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000010/0003/"),
            [(0, 0); 2],
            "scattered L0 L2 absent location"
        );

        // Sparse level 2 on a bottom run (4 dates/location < 16, but 32 records/item >= 16):
        // bottom run keeps L1 only, so absent-item scans at both L1 and L2 decode 0 blocks.
        let sparse = engine
            .keyspace_with("sparse", KeyspaceOptions::default().prefix_filter(rule))
            .unwrap();
        for item in (0..32u32).step_by(2) {
            for loc in (0..16u32).step_by(2) {
                for date in 0..4u32 {
                    let key = format!("{item:08x}/{loc:04x}/{date:04x}");
                    sparse.put(key.as_bytes(), b"v").unwrap();
                }
            }
        }
        engine.flush().unwrap();
        settle(&engine);
        assert_eq!(
            scan_counts(&engine, &sparse, b"00000011/"),
            [(0, 0); 2],
            "sparse L2 bottom run keeps L1"
        );
        assert_eq!(
            scan_counts(&engine, &sparse, b"00000011/0002/"),
            [(0, 0); 2],
            "L2 absent item falls back to L1 on sparse bottom run"
        );
        for (records, blocks) in scan_counts(&engine, &sparse, b"00000010/0003/") {
            assert_eq!(records, 0);
            assert!(
                blocks > 0,
                "dropped L2 cannot prune absent location of present item"
            );
        }
    }
}

#[test]
fn prefix_filters_survive_checkpoints_reopen_and_rule_changes() {
    let dir = temp_dir("prefix-filter");
    let manual_opts = || Options {
        partitions: Some(1),
        background_compaction: None,
        ..Options::default()
    };
    let rule_a = PrefixFilter::Segments {
        delim: b'/',
        count: 2,
    };
    let rule_b = PrefixFilter::Segments {
        delim: b':',
        count: 1,
    };
    // Invalid zero segment count is rejected for both APIs.
    assert_eq!(
        Engine::in_memory(Options {
            partition_key: PartitionKey::Segments {
                delim: b'/',
                count: 0,
            },
            ..manual_opts()
        })
        .unwrap_err()
        .kind(),
        ErrorKind::Config
    );

    // Keys `item/<item>:<kind>/<location>`: `rule_a` (2 `/`-segments) extracts
    // `item/<item>:<kind>`; `rule_b` (1 `:`-segment) extracts `item/<item>`.
    let engine = Engine::in_memory(manual_opts()).unwrap();
    assert_eq!(
        engine
            .keyspace_with(
                "bad",
                KeyspaceOptions::default().prefix_filter(PrefixFilter::Segments {
                    delim: b'/',
                    count: 0,
                }),
            )
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        engine
            .keyspace_with(
                "bad",
                KeyspaceOptions::default().prefix_filter(PrefixFilter::SegmentsUpTo {
                    delim: b'/',
                    count: 0,
                }),
            )
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let ks = engine
        .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule_a))
        .unwrap();
    for item in (0..64u32).step_by(2) {
        for kind in ['a', 'b'] {
            for location in 0..32u32 {
                let key = format!("item/{item:08x}:{kind}/{location:04x}");
                ks.put(key.as_bytes(), b"location").unwrap();
            }
        }
    }
    engine.flush().unwrap();
    engine.checkpoint_to(&dir).unwrap();
    drop(ks);
    engine.close().unwrap();

    let run_files = || -> BTreeMap<_, _> {
        std::fs::read_dir(dir.join("runs"))
            .unwrap()
            .map(|entry| {
                let path = entry.unwrap().path();
                (path.clone(), std::fs::read(path).unwrap())
            })
            .collect()
    };
    let built = run_files();

    // 1. Reopening with plain `keyspace` preserves the saved rule, and
    // background compaction compacts before any handle is taken using it.
    {
        let engine = Engine::open(
            &dir,
            Options {
                partitions: Some(1),
                ..Options::default()
            },
        )
        .unwrap();
        // Force a compaction pass before taking any Keyspace handle.
        engine.core.complete_compaction().unwrap();
        let ks = engine.keyspace("items").unwrap();
        for (records, _) in scan_counts(&engine, &ks, b"item/00000020:") {
            assert_eq!(records, 64);
        }
        assert_eq!(
            scan_counts(&engine, &ks, b"item/00000020:c/"),
            [(0, 0); 2],
            "reopened engine and pre-handle compaction must use saved rule"
        );
        // Leave the checkpoint on disk unchanged for the next phase.
        drop(ks);
        engine.close().unwrap();
    }

    // 2. Reopening, switching the rule to `rule_b` ignores old-tag filters
    // until runs are rewritten, keeps old run files intact across checkpoints,
    // and builds rewritten runs with `rule_b`.
    {
        let engine = Engine::open(&dir, manual_opts()).unwrap();
        let old_handle = engine.existing_keyspace("items").unwrap().unwrap();
        assert_eq!(
            scan_counts(&engine, &old_handle, b"item/00000020:c/"),
            [(0, 0); 2]
        );

        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule_b))
            .unwrap();
        // Present keys under rule_b remain visible; old filter is ignored
        // (even through the older handle, because both share the atomic rule).
        for handle in [&old_handle, &ks] {
            for (records, _) in scan_counts(&engine, handle, b"item/00000020:") {
                assert_eq!(records, 64);
            }
            // Old run's filter has rule_a's tag, so rule_b ignores it and
            // loads a block to prove absence.
            for (records, blocks) in scan_counts(&engine, handle, b"item/00000021:") {
                assert_eq!(records, 0);
                assert!(blocks > 0, "old-tag filter must be ignored under new rule");
            }
        }
        // Checkpointing keeps old run files byte-identical while saving rule_b.
        ks.put(b"zzzz", b"later").unwrap();
        engine.checkpoint().unwrap();
        let files = run_files();
        assert!(
            built
                .iter()
                .all(|(path, bytes)| files.get(path) == Some(bytes))
        );
        // Rewrite the runs by flushing and compacting into the bottom level:
        // rewritten runs carry `rule_b` and skip absent `rule_b` prefixes.
        if let Some(pool) = &engine.core.waves {
            // An append alone would just extend the ordered stripe.
            ks.put(b"item/00000020:a/0000", b"updated").unwrap();
            engine.flush().unwrap();
            pool.tidy(&engine.core);
        } else {
            engine.flush().unwrap();
        }
        let mut ws = MergeWorkspace::new();
        while engine.compact(&mut ws).unwrap().is_some() {}
        assert_eq!(
            scan_counts(&engine, &ks, b"item/00000021:"),
            [(0, 0); 2],
            "rewritten runs must carry the new rule"
        );
        // Checkpoint and reopen: `rule_b` is now the saved rule.
        engine.checkpoint().unwrap();
        drop((old_handle, ks));
        engine.close().unwrap();
    }

    {
        let engine = Engine::open(&dir, manual_opts()).unwrap();
        let ks = engine.existing_keyspace("items").unwrap().unwrap();
        assert_eq!(scan_counts(&engine, &ks, b"item/00000021:"), [(0, 0); 2]);
        // Turning the filter off replaces it with None for subsequent rewrites.
        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default())
            .unwrap();
        for (records, blocks) in scan_counts(&engine, &ks, b"item/00000021:") {
            assert_eq!(records, 0);
            assert!(blocks > 0, "PrefixFilter::None must not probe old filters");
        }
        // Switching to SegmentsUpTo survives checkpoint, reopen and pre-handle compaction.
        let multi = PrefixFilter::SegmentsUpTo {
            delim: b'/',
            count: 2,
        };
        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default().prefix_filter(multi))
            .unwrap();
        ks.put(b"zzzz/loc/0", b"later").unwrap();
        if let Some(pool) = &engine.core.waves {
            // An append alone would just extend the ordered stripe.
            ks.put(b"item/00000020:a/0000", b"updated").unwrap();
            engine.flush().unwrap();
            pool.tidy(&engine.core);
        } else {
            engine.flush().unwrap();
        }
        let mut ws = MergeWorkspace::new();
        while engine.compact(&mut ws).unwrap().is_some() {}
        assert_eq!(scan_counts(&engine, &ks, b"absent/"), [(0, 0); 2]);
        assert_eq!(scan_counts(&engine, &ks, b"item/00000021:a/"), [(0, 0); 2]);
        engine.checkpoint().unwrap();
        drop(ks);
        engine.close().unwrap();
    }
    {
        let engine = Engine::open(&dir, manual_opts()).unwrap();
        let ks = engine.existing_keyspace("items").unwrap().unwrap();
        assert_eq!(scan_counts(&engine, &ks, b"absent/"), [(0, 0); 2]);
        assert_eq!(scan_counts(&engine, &ks, b"item/00000021:a/"), [(0, 0); 2]);
        for (records, _) in scan_counts(&engine, &ks, b"item/00000020:a/") {
            assert_eq!(records, 32);
        }
        drop(ks);
        engine.close().unwrap();
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn entity_scans_and_multi_get_lock_only_touched_partitions() {
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("items").unwrap();
    let picked = distinct_partition_keys(&ks, 4, |i| format!("u{i}:a").into_bytes());
    for (idx, (_, key)) in picked.iter().enumerate() {
        ks.put(key, format!("v{idx}").as_bytes()).unwrap();
    }
    // Hold an exclusive write lock on partition 3 from another thread so any
    // attempt to lock partition 3 would block.
    let locked = Barrier::new(2);
    let release = Barrier::new(2);
    std::thread::scope(|scope| {
        let holder = scope.spawn(|| {
            let _held = engine.core.write_partition_at(picked[3].0);
            locked.wait();
            release.wait();
        });
        locked.wait();

        // A prefix scan whose prefix holds a complete partition key for
        // partition 0 reads only partition 0 and never blocks on partition 3.
        let prefix0 = {
            let k = &picked[0].1;
            let colon = k.iter().position(|&b| b == b':').unwrap();
            &k[..=colon]
        };
        let mut reader = engine.reader();
        let mut scan = reader.prefix(&ks, prefix0);
        let mut rows = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            rows.push((k.to_vec(), v.to_vec()));
        }
        drop(scan);
        assert_eq!(rows, vec![(picked[0].1.clone(), b"v0".to_vec())]);

        // So does a range whose bounds share that partition key.
        let end = [prefix0, b"\xff"].concat();
        let mut scan = reader.range(&ks, (Bound::Included(prefix0), Bound::Excluded(&end[..])));
        let mut rows = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            rows.push((k.to_vec(), v.to_vec()));
        }
        drop(scan);
        assert_eq!(rows, vec![(picked[0].1.clone(), b"v0".to_vec())]);

        // multi_get touching only partitions 0 and 1 never blocks on partition 3.
        let values = reader
            .multi_get(&ks, &[picked[1].1.as_slice(), picked[0].1.as_slice()])
            .unwrap();
        assert_eq!(&*values, &[Some(&b"v1"[..]), Some(&b"v0"[..])]);
        drop(values);

        release.wait();
        holder.join().unwrap();
    });
}

/// A scan's snapshot needs only shared partition locks: after writes it takes
/// no exclusive lock, it completes while other readers hold every partition,
/// and concurrent snapshots of a partition share one view of it.
#[test]
fn scans_after_writes_take_shared_locks_and_share_views() {
    const SCANNERS: usize = 3;
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("items").unwrap();
    let picked = distinct_partition_keys(&ks, 4, |i| format!("k{i}").into_bytes());
    let _flushing = engine.core.serialize_flush();
    let write_locks = || engine.core.resources.write_locks.load(Ordering::Relaxed);
    let scan = |snapshot: &Snapshot| {
        let mut reader = snapshot.reader();
        let mut scan = reader.prefix(&ks, b"");
        let mut rows = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            rows.push((k.to_vec(), v.to_vec()));
        }
        rows
    };
    let expected = |round: usize| {
        let mut rows: Vec<_> = (picked.iter())
            .map(|(_, key)| (key.clone(), format!("v{round}").into_bytes()))
            .collect();
        rows.sort();
        rows
    };

    for (_, key) in &picked {
        ks.put(key, b"v0").unwrap();
    }
    let before = write_locks();
    let mut reader = engine.reader();
    let mut rows = Vec::new();
    let mut live = reader.prefix(&ks, b"");
    while let Some((k, v)) = live.next().unwrap() {
        rows.push((k.to_vec(), v.to_vec()));
    }
    drop(live);
    assert_eq!(rows, expected(0));
    assert_eq!(
        write_locks(),
        before,
        "a scan after writes locks exclusively"
    );

    for (_, key) in &picked {
        ks.put(key, b"v1").unwrap();
    }
    let before = write_locks();
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();
    let start = Barrier::new(SCANNERS);
    let engine = &engine;
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _held: Vec<_> = (0..4).map(|p| engine.core.read_partition_at(p)).collect();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();
        for _ in 0..SCANNERS {
            let done_tx = done_tx.clone();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                let snapshot = engine.snapshot();
                let rows = scan(&snapshot);
                done_tx.send((snapshot, rows)).unwrap();
            });
        }
        // Every scanner finishes while every partition is read-locked.
        let done: Vec<(Snapshot, _)> = (0..SCANNERS).map(|_| done_rx.recv().unwrap()).collect();
        release_tx.send(()).unwrap();
        assert_eq!(write_locks(), before);
        let first = &done[0].0.view.tables;
        assert_eq!(first.len(), 4);
        for (snapshot, rows) in &done {
            assert_eq!(rows, &expected(1));
            let tables = &snapshot.view.tables;
            assert!(first.iter().zip(tables).all(|(a, b)| a.same(b)));
        }

        // A later write changes only the partition it touches.
        ks.put(&picked[0].1, b"v2").unwrap();
        let after = engine.snapshot();
        let tables = &after.view.tables;
        assert!(!first[0].same(&tables[0]));
        assert!(first[1..].iter().zip(&tables[1..]).all(|(a, b)| a.same(b)));
        assert_eq!(scan(&done[0].0), expected(1));
        let mut rows = expected(1);
        let changed = rows.iter_mut().find(|(k, _)| *k == picked[0].1).unwrap();
        changed.1 = b"v2".to_vec();
        assert_eq!(scan(&after), rows);
    });
}

#[test]
fn multi_partition_batch_is_atomically_visible_when_paused_between_partitions() {
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("acct").unwrap();
    let picked = distinct_partition_keys(&ks, 3, |i| format!("acct{i}:bal").into_bytes());
    let k1 = &picked[0].1;
    let k2 = &picked[1].1;
    let k3 = &picked[2].1;
    ks.put(k1, b"100").unwrap();
    ks.put(k2, b"100").unwrap();
    ks.put(k3, b"untouched").unwrap();

    let paused = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let (p, r) = (Arc::clone(&paused), Arc::clone(&release));
    *engine.core.after_multi_batch_partition.lock().unwrap() = Some(Arc::new(move || {
        p.wait();
        r.wait();
    }));

    let mut batch = WriteBatch::new();
    batch.put(&ks, k1, b"50");
    batch.put(&ks, k2, b"150");
    assert_eq!(batch.partitions().len(), 2);

    std::thread::scope(|scope| {
        let writer = scope.spawn(|| engine.write(&batch).unwrap());
        paused.wait();

        // While paused between partition 0 and partition 1, an untouched
        // partition remains immediately readable.
        assert_eq!(ks.get(k3).unwrap().as_deref(), Some(&b"untouched"[..]));

        let (snap_tx, snap_rx) = mpsc::channel();
        let (mg_tx, mg_rx) = mpsc::channel();
        let (g1_tx, g1_rx) = mpsc::channel();
        let (g2_tx, g2_rx) = mpsc::channel();

        let (engine_ref, ks_ref) = (&engine, &ks);
        let snap_t = scope.spawn(move || {
            let snap = engine_ref.snapshot();
            let mut r = snap.reader();
            let a = r.get(ks_ref, k1).unwrap().map(<[u8]>::to_vec);
            let b = r.get(ks_ref, k2).unwrap().map(<[u8]>::to_vec);
            snap_tx.send((a, b)).unwrap();
        });
        let mg_t = scope.spawn(move || {
            let mut r = engine_ref.reader();
            let vals = r
                .multi_get(ks_ref, &[k1.as_slice(), k2.as_slice()])
                .unwrap();
            mg_tx
                .send((vals[0].map(<[u8]>::to_vec), vals[1].map(<[u8]>::to_vec)))
                .unwrap();
        });
        let g1_t = scope.spawn(move || g1_tx.send(ks_ref.get(k1).unwrap()).unwrap());
        let g2_t = scope.spawn(move || g2_tx.send(ks_ref.get(k2).unwrap()).unwrap());

        if engine.core.waves.is_some() {
            // A pinned cut can read both old values before commit.
            let old = (Some(b"100".to_vec()), Some(b"100".to_vec()));
            let snap = snap_rx.recv_timeout(HANG_GUARD);
            let multi = mg_rx.recv_timeout(HANG_GUARD);
            let one = g1_rx.recv_timeout(HANG_GUARD);
            let two = g2_rx.recv_timeout(HANG_GUARD);
            release.wait();
            writer.join().unwrap();
            assert_eq!(snap.unwrap(), old);
            assert_eq!(multi.unwrap(), old);
            assert_eq!(one.unwrap(), old.0);
            assert_eq!(two.unwrap(), old.1);
            return;
        }

        // Wait until readers are actually queued behind the locked partitions.
        crate::test_support::wait_until(|| {
            engine
                .core
                .partition_at(picked[0].0)
                .state
                .try_read()
                .is_err()
                && engine
                    .core
                    .partition_at(picked[1].0)
                    .state
                    .try_read()
                    .is_err()
        });
        assert!(snap_rx.try_recv().is_err());
        assert!(mg_rx.try_recv().is_err());
        assert!(g1_rx.try_recv().is_err());
        assert!(g2_rx.try_recv().is_err());

        release.wait();
        writer.join().unwrap();

        let expected = (Some(b"50".to_vec()), Some(b"150".to_vec()));
        assert_eq!(snap_rx.recv_timeout(HANG_GUARD).unwrap(), expected);
        assert_eq!(mg_rx.recv_timeout(HANG_GUARD).unwrap(), expected);
        assert_eq!(g1_rx.recv_timeout(HANG_GUARD).unwrap(), expected.0);
        assert_eq!(g2_rx.recv_timeout(HANG_GUARD).unwrap(), expected.1);
        snap_t.join().unwrap();
        mg_t.join().unwrap();
        g1_t.join().unwrap();
        g2_t.join().unwrap();
    });

    // A rejected multi-partition batch (dropped keyspace) consumes no sequences
    // and exposes no partial writes.
    let drop_ks = engine.keyspace("tmp").unwrap();
    let before_seq = engine.engine_stats().last_seq;
    assert!(engine.drop_keyspace("tmp").unwrap());
    let mut failing = WriteBatch::new();
    failing.put(&ks, k1, b"999");
    failing.put(&drop_ks, b"x", b"y");
    failing.put(&ks, k2, b"999");
    assert_eq!(
        engine.write(&failing).unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(engine.engine_stats().last_seq, before_seq);
    assert_eq!(ks.get(k1).unwrap().as_deref(), Some(&b"50"[..]));
    assert_eq!(ks.get(k2).unwrap().as_deref(), Some(&b"150"[..]));
}

/// Independent BTreeMap oracle for one keyspace (live keys only).
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn check_reader_against_model(
    reader: &mut Reader<'_>,
    ks: &Keyspace,
    model: &Model,
    keys: &[Vec<u8>],
    prefixes: &[Vec<u8>],
    rng: &mut Rng,
) {
    // Point gets
    for _ in 0..8 {
        let key = &keys[rng.below(keys.len())];
        assert_eq!(
            reader.get(ks, key).unwrap(),
            model.get(key).map(Vec::as_slice)
        );
    }
    // multi_get (unsorted, duplicates, misses)
    let probe_count = 1 + rng.below(10);
    let probes: Vec<&[u8]> = (0..probe_count)
        .map(|_| keys[rng.below(keys.len())].as_slice())
        .collect();
    let got = reader.multi_get(ks, &probes).unwrap();
    let expected: Vec<Option<&[u8]>> = probes
        .iter()
        .map(|k| model.get(*k).map(Vec::as_slice))
        .collect();
    assert_eq!(&*got, &expected[..]);
    drop(got);

    // Prefix scans (both full-partition-key prefixes and short/empty prefixes)
    for prefix in prefixes {
        let mut scan = reader.prefix(ks, prefix);
        let mut actual = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            actual.push((k.to_vec(), v.to_vec()));
        }
        let expected: Vec<(Vec<u8>, Vec<u8>)> = model
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        drop(scan);
        assert_eq!(actual, expected, "prefix scan mismatch for {prefix:?}");

        // The same keys as a range whose bounds share the prefix.
        let end = [prefix.as_slice(), b"\xff"].concat();
        let mut scan = reader.range(
            ks,
            (Bound::Included(&prefix[..]), Bound::Excluded(&end[..])),
        );
        let mut ranged = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            ranged.push((k.to_vec(), v.to_vec()));
        }
        assert_eq!(ranged, expected, "range mismatch for {prefix:?}");
    }

    // Range scan with random bounds
    let lo_key = &keys[rng.below(keys.len())];
    let hi_key = &keys[rng.below(keys.len())];
    let start = match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(lo_key.as_slice()),
        _ => Bound::Excluded(lo_key.as_slice()),
    };
    let end = match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(hi_key.as_slice()),
        _ => Bound::Excluded(hi_key.as_slice()),
    };
    let mut scan = reader.range(ks, (start, end));
    let mut actual = Vec::new();
    while let Some((k, v)) = scan.next().unwrap() {
        actual.push((k.to_vec(), v.to_vec()));
    }
    let expected: Vec<(Vec<u8>, Vec<u8>)> = model
        .iter()
        .filter(|(k, _)| {
            let k = k.as_slice();
            let above = match start {
                Bound::Unbounded => true,
                Bound::Included(s) => k >= s,
                Bound::Excluded(s) => k > s,
            };
            let below = match end {
                Bound::Unbounded => true,
                Bound::Included(e) => k <= e,
                Bound::Excluded(e) => k < e,
            };
            above && below
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(actual, expected, "range scan mismatch");
}

fn oracle_keys_and_prefixes(rule: PartitionKey) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut keys = Vec::new();
    let mut prefixes = vec![Vec::new()];
    match rule {
        PartitionKey::WholeKey => {
            for g in 0..8u8 {
                for s in 0..5u8 {
                    keys.push(format!("g{g}:k{s}").into_bytes());
                }
            }
            keys.push(b"short".to_vec());
            prefixes.extend([
                b"g0:".to_vec(),
                b"g3".to_vec(),
                b"g7:k2".to_vec(),
                b"z".to_vec(),
            ]);
        }
        PartitionKey::Prefix(n) => {
            for g in 0..8u8 {
                let p = format!("p{g:03}");
                assert_eq!(p.len(), n);
                prefixes.push(p.as_bytes().to_vec());
                for s in 0..5u8 {
                    keys.push(format!("{p}:item{s}").into_bytes());
                }
            }
            // Include keys shorter than n to exercise the whole-key fallback.
            keys.extend([b"a".to_vec(), b"ab".to_vec(), b"p00".to_vec()]);
            prefixes.extend([b"p0".to_vec(), b"p002:item".to_vec(), b"a".to_vec()]);
        }
        PartitionKey::Segments {
            delim: b':',
            count: 1,
        } => {
            for g in 0..8u8 {
                prefixes.push(format!("u{g}:").into_bytes());
                for s in 0..5u8 {
                    keys.push(format!("u{g}:k{s}").into_bytes());
                }
            }
            keys.extend([
                b"nodelim1".to_vec(),
                b"nodelim2".to_vec(),
                b":leading".to_vec(),
            ]);
            prefixes.extend([
                b"u".to_vec(),
                b"u2:k".to_vec(),
                b":".to_vec(),
                b"no".to_vec(),
            ]);
        }
        PartitionKey::Segments {
            delim: b':',
            count: 2,
        }
        | PartitionKey::Custom(_) => {
            for t in 0..4u8 {
                for u in 0..3u8 {
                    prefixes.push(format!("t{t}:u{u}:").into_bytes());
                    for s in 0..3u8 {
                        keys.push(format!("t{t}:u{u}:r{s}").into_bytes());
                    }
                }
            }
            keys.extend([b"t0:onlyone".to_vec(), b"none".to_vec()]);
            prefixes.extend([b"t1:".to_vec(), b"t2:u1:r".to_vec()]);
        }
        _ => unreachable!(),
    }
    (keys, prefixes)
}

fn run_oracle_case(k: usize, reopen_k: usize, rule: PartitionKey, seed: u64) {
    let dir = temp_dir(&format!("oracle-k{k}-{seed}"));
    let mut rng = Rng(seed);
    let (keys, prefixes) = oracle_keys_and_prefixes(rule);

    let opts = |parts: usize| Options {
        memtable_size: 4 << 10,
        target_run_len: 1 << 10,
        level_ratio: 2,
        background_compaction: None,
        partitions: Some(parts),
        partition_key: rule,
        ..Options::default()
    };

    let mut engine = Engine::open(&dir, opts(k)).unwrap();
    let mut main_ks = engine.keyspace("main").unwrap();
    let mut aux_ks = engine.keyspace("aux").unwrap();
    let mut ephem_ks = Some(engine.keyspace("ephem").unwrap());

    let mut main_model = Model::new();
    let mut aux_model = Model::new();
    let mut ephem_model = Model::new();
    let mut snapshots: Vec<(Snapshot, Model, Model)> = Vec::new();
    let mut step = 0usize;
    let mut explicit_rotations = 0u64;
    let mut auto_rotations = 0u64;
    let pad = "p".repeat(180);

    for op in 0..240 {
        step += 1;
        let rot_before = engine.core.cohorts.current_epoch();
        match rng.below(100) {
            0..=34 => {
                // Single put
                let key = &keys[rng.below(keys.len())];
                let val = format!("v-{step}-{}-{pad}", rng.next() % 1000).into_bytes();
                let target_aux = rng.below(4) == 0;
                if target_aux {
                    aux_ks.put(key, &val).unwrap();
                    aux_model.insert(key.clone(), val);
                } else {
                    main_ks.put(key, &val).unwrap();
                    main_model.insert(key.clone(), val);
                }
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            35..=49 => {
                // Single delete
                let key = &keys[rng.below(keys.len())];
                main_ks.delete(key).unwrap();
                main_model.remove(key);
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            50..=64 => {
                // Single-partition cross-keyspace batch (same key in main & aux)
                let key = &keys[rng.below(keys.len())];
                let mut batch = WriteBatch::new();
                let v1 = format!("sb1-{step}-{pad}").into_bytes();
                let v2 = format!("sb2-{step}-{pad}").into_bytes();
                batch.put(&main_ks, key, &v1);
                if rng.below(2) == 0 {
                    batch.put(&aux_ks, key, &v2);
                    aux_model.insert(key.clone(), v2);
                } else {
                    batch.delete(&aux_ks, key);
                    aux_model.remove(key);
                }
                main_model.insert(key.clone(), v1);
                assert_eq!(batch.partitions().len(), 1);
                engine.write(&batch).unwrap();
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            65..=79 => {
                // Multi-partition batch (mixed puts/deletes across random keys & keyspaces)
                let mut batch = WriteBatch::new();
                let count = 2 + rng.below(6);
                for j in 0..count {
                    let key = &keys[rng.below(keys.len())];
                    let use_aux = rng.below(3) == 0;
                    let is_del = rng.below(4) == 0;
                    if is_del {
                        if use_aux {
                            batch.delete(&aux_ks, key);
                            aux_model.remove(key);
                        } else {
                            batch.delete(&main_ks, key);
                            main_model.remove(key);
                        }
                    } else {
                        let val = format!("mb-{step}-{j}-{pad}").into_bytes();
                        if use_aux {
                            batch.put(&aux_ks, key, &val);
                            aux_model.insert(key.clone(), val);
                        } else {
                            batch.put(&main_ks, key, &val);
                            main_model.insert(key.clone(), val);
                        }
                    }
                }
                if let Some(ephem) = &ephem_ks {
                    let key = &keys[rng.below(keys.len())];
                    let val = format!("ep-{step}-{pad}").into_bytes();
                    batch.put(ephem, key, &val);
                    ephem_model.insert(key.clone(), val);
                }
                engine.write(&batch).unwrap();
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            80..=84 => {
                // Snapshot
                if snapshots.len() < 4 {
                    snapshots.push((engine.snapshot(), main_model.clone(), aux_model.clone()));
                }
            }
            85..=89 => {
                // Flush
                engine.flush().unwrap();
                explicit_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            90..=93 => {
                // Compact
                let mut ws = MergeWorkspace::new();
                let _ = engine.compact(&mut ws).unwrap();
            }
            94..=96 => {
                // Drop and recreate ephemeral keyspace
                if let Some(old) = ephem_ks.take() {
                    assert!(engine.drop_keyspace("ephem").unwrap());
                    assert_eq!(
                        old.get(&keys[0]).unwrap_err().kind(),
                        ErrorKind::KeyspaceDropped
                    );
                    ephem_model.clear();
                } else {
                    ephem_ks = Some(engine.keyspace("ephem").unwrap());
                }
            }
            _ => {
                // Checkpoint and reopen at a different K
                engine.checkpoint().unwrap();
                // Verify held snapshots before closing.
                for (snap, mm, am) in snapshots.drain(..) {
                    let mut r = snap.reader();
                    check_reader_against_model(&mut r, &main_ks, &mm, &keys, &prefixes, &mut rng);
                    check_reader_against_model(&mut r, &aux_ks, &am, &keys, &prefixes, &mut rng);
                }
                drop((main_ks, aux_ks, ephem_ks.take()));
                engine.close().unwrap();

                let next_k = if op % 2 == 0 { reopen_k } else { k };
                engine = Engine::open(&dir, opts(next_k)).unwrap();
                main_ks = engine.keyspace("main").unwrap();
                aux_ks = engine.keyspace("aux").unwrap();
                if engine.keyspaces().iter().any(|n| n == "ephem") {
                    ephem_ks = Some(engine.keyspace("ephem").unwrap());
                }
            }
        }

        // Verify latest-state reader periodically.
        if op % 5 == 0 {
            let mut reader = engine.reader();
            check_reader_against_model(
                &mut reader,
                &main_ks,
                &main_model,
                &keys,
                &prefixes,
                &mut rng,
            );
            check_reader_against_model(
                &mut reader,
                &aux_ks,
                &aux_model,
                &keys,
                &prefixes,
                &mut rng,
            );
            if let Some(ephem) = &ephem_ks {
                check_reader_against_model(
                    &mut reader,
                    ephem,
                    &ephem_model,
                    &keys,
                    &prefixes,
                    &mut rng,
                );
            }
        }
    }

    // Confirm the run crossed automatic rotations (not only explicit flushes).
    assert!(
        auto_rotations >= 2,
        "oracle at K={k} rule={rule:?} saw only {auto_rotations} auto rotations (explicit={explicit_rotations})"
    );

    // Final verification of latest state, snapshots, flush, compaction and reopen.
    for (snap, mm, am) in snapshots.drain(..) {
        let mut r = snap.reader();
        check_reader_against_model(&mut r, &main_ks, &mm, &keys, &prefixes, &mut rng);
        check_reader_against_model(&mut r, &aux_ks, &am, &keys, &prefixes, &mut rng);
    }
    engine.flush().unwrap();
    let mut ws = MergeWorkspace::new();
    while engine.compact(&mut ws).unwrap().is_some() {}
    {
        let mut reader = engine.reader();
        check_reader_against_model(
            &mut reader,
            &main_ks,
            &main_model,
            &keys,
            &prefixes,
            &mut rng,
        );
        check_reader_against_model(&mut reader, &aux_ks, &aux_model, &keys, &prefixes, &mut rng);
    }
    engine.checkpoint().unwrap();
    drop((main_ks, aux_ks, ephem_ks));
    engine.close().unwrap();

    // Reopen with another rule too and verify full recovery.
    let other = Options {
        partition_key: match rule {
            PartitionKey::WholeKey => seg(b':', 1),
            _ => PartitionKey::WholeKey,
        },
        ..opts(reopen_k)
    };
    let final_engine = Engine::open(&dir, other).unwrap();
    let final_main = final_engine.keyspace("main").unwrap();
    let final_aux = final_engine.keyspace("aux").unwrap();
    let mut reader = final_engine.reader();
    check_reader_against_model(
        &mut reader,
        &final_main,
        &main_model,
        &keys,
        &prefixes,
        &mut rng,
    );
    check_reader_against_model(
        &mut reader,
        &final_aux,
        &aux_model,
        &keys,
        &prefixes,
        &mut rng,
    );
    drop((reader, final_main, final_aux));
    final_engine.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

const RULES: [PartitionKey; 5] = [
    PartitionKey::Prefix(4),
    seg(b':', 1),
    seg(b':', 2),
    PartitionKey::WholeKey,
    PartitionKey::Custom(custom_second_colon),
];

/// Partition counts before and after a reopen.
const COUNTS: [(usize, usize); 3] = [(1, 4), (4, 8), (8, 1)];

fn oracle_case(counts: usize, rule: usize) {
    let (k, reopen_k) = COUNTS[counts];
    let seed = ((k as u64) << 16) ^ (((rule as u64) + 1) * 0x9e37_79b9);
    run_oracle_case(k, reopen_k, RULES[rule], seed);
}

/// Each rule once, and each change of partition count at least once.
#[test]
fn model_oracle_matches_across_partition_counts_and_rules() {
    for rule in 0..RULES.len() {
        oracle_case(rule % COUNTS.len(), rule);
    }
}

#[test]
#[ignore = "long partition oracle campaign"]
fn long_model_oracle_matches_across_every_partition_count_and_rule() {
    for counts in 0..COUNTS.len() {
        for rule in 0..RULES.len() {
            oracle_case(counts, rule);
        }
    }
}

#[test]
fn skewed_single_partition_flushes_at_memtable_size() {
    let budget = 16 << 10;
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(8),
        memtable_size: budget,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("skew").unwrap();
    let val = vec![b's'; 166]; // 1 prefix + 9 key + 166 val + 80 overhead = 256 B
    for i in 0..64u32 {
        let key = format!("hot:k{i:04}");
        ks.put(key.as_bytes(), &val).unwrap();
    }
    // Exactly 16 KiB charged on one partition must not have rotated early.
    assert_eq!(engine.engine_stats().flushes, 0);
    assert_eq!(engine.core.cohorts.current_epoch(), 0);
    assert_eq!(engine.engine_stats().active.charged, budget);

    // One more record crosses `memtable_size` and triggers the first rotation.
    ks.put(b"hot:k0064", &val).unwrap();
    assert_eq!(engine.core.cohorts.current_epoch(), 1);

    // Write 3 full memtables total plus a small tail.
    for i in 65..200u32 {
        let key = format!("hot:k{i:04}");
        ks.put(key.as_bytes(), &val).unwrap();
    }
    assert_eq!(engine.core.cohorts.current_epoch(), 3);
    engine.flush().unwrap();
    // The flusher may take two frozen tables in one job, so count tables:
    // three rotated at `memtable_size`, then the tail.
    assert_eq!(engine.core.read_shared().flush_totals.tables, 4);
    for i in 0..200u32 {
        let key = format!("hot:k{i:04}");
        assert_eq!(
            ks.get(key.as_bytes()).unwrap().as_deref(),
            Some(val.as_slice())
        );
    }
}

#[test]
fn spread_writes_across_k_partitions_produce_one_flush_per_memtable_size() {
    let budget = 16 << 10;
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(8),
        memtable_size: budget,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("spread").unwrap();
    let groups = distinct_partition_keys(&ks, 8, |i| format!("g{i:02}:").into_bytes());
    // Write 3 rounds of just over 1 * memtable_size each, spread evenly across
    // all 8 partitions (~2 KiB per partition per round, well below each
    // partition's 16 KiB local cap). Letting the flusher drain between rounds
    // proves each memtable_size of total data produces exactly one flush, not K.
    let val = vec![b'x'; 165]; // 1 prefix + 9 key + 165 val + 80 overhead = 255 B
    let per_round = 66u32; // ~16.8 KiB > 16 KiB budget
    let mut next_id = 0u32;
    for round in 1..=3u64 {
        for _ in 0..per_round {
            let (_, prefix) = &groups[(next_id as usize) % groups.len()];
            let mut key = prefix.clone();
            key.extend_from_slice(format!("k{next_id:04}").as_bytes());
            ks.put(&key, &val).unwrap();
            next_id += 1;
        }
        assert_eq!(
            engine.core.cohorts.current_epoch(),
            round,
            "round {round} should trigger one coordinated rotation across 8 partitions"
        );
        crate::test_support::wait_until(|| !engine.core.cohorts.has_frozen());
        assert_eq!(engine.engine_stats().flushes, round);
    }
    engine.flush().unwrap();
    let stats = engine.engine_stats();
    assert_eq!(
        stats.flushes, 4,
        "3 automatic flushes plus 1 tail flush, not K per memtable_size"
    );
    assert_eq!(
        stats.used,
        stats.memtable_bytes
            + stats.run_bytes
            + stats.held_bytes
            + stats.snapshot_bytes
            + stats.pool_unaccounted_bytes
            + stats.build_output_bytes
            + stats.build_workspace_bytes
            + stats.directory_bytes
            + stats.reader_bytes
    );
    for i in 0..next_id {
        let (_, prefix) = &groups[(i as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("k{i:04}").as_bytes());
        assert_eq!(ks.get(&key).unwrap().as_deref(), Some(val.as_slice()));
    }
}

#[test]
fn paused_flusher_stops_writers_at_max_frozen_cohorts() {
    let budget = 4 << 10;
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(8),
        memtable_size: budget,
        max_frozen_memtables: 2,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("cohorts").unwrap();
    let groups = distinct_partition_keys(&ks, 8, |i| format!("c{i:02}:").into_bytes());
    let val = vec![b'c'; 200]; // ~290 B charged -> ~14 records per 4 KiB cohort

    let started = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (s, r) = (Arc::clone(&started), Arc::clone(&resume));
    *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
        s.wait();
        r.wait();
    }));

    let mut next_id = 0u32;
    let mut put_next = |ks: &Keyspace| {
        let (_, prefix) = &groups[(next_id as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("r{next_id:04}").as_bytes());
        ks.put(&key, &val).unwrap();
        next_id += 1;
    };

    // Fill until cohort 1 freezes; flusher pauses inside `before_flush_build`.
    while engine.core.cohorts.current_epoch() < 1 {
        put_next(&ks);
    }
    started.wait();
    assert_eq!(engine.core.cohorts.visible().len(), 1);
    assert!(
        engine.engine_stats().frozen_tables > 1,
        "cohort 1 should freeze multiple partitions together"
    );

    // Fill until cohort 2 freezes: allowed because MAX_FROZEN_MEMTABLES counts
    // cohorts (2), not individual frozen tables (up to 16).
    while engine.core.cohorts.current_epoch() < 2 {
        put_next(&ks);
    }
    assert_eq!(engine.core.cohorts.visible().len(), 2);
    assert!(engine.engine_stats().frozen_tables >= 4);

    // Spawn a writer that writes enough records to require cohort 3 and must block.
    std::thread::scope(|scope| {
        let (done_tx, done_rx) = mpsc::channel();
        let ks_ref = &ks;
        let groups_ref = &groups;
        let val_ref = &val;
        let start_id = next_id;
        let writer = scope.spawn(move || {
            for id in start_id..start_id + 20 {
                let (_, prefix) = &groups_ref[(id as usize) % groups_ref.len()];
                let mut key = prefix.clone();
                key.extend_from_slice(format!("r{id:04}").as_bytes());
                ks_ref.put(&key, val_ref).unwrap();
            }
            done_tx.send(()).unwrap();
        });
        crate::test_support::wait_until(|| engine.core.cohorts.waits.load(Ordering::SeqCst) >= 1);
        assert_eq!(engine.core.cohorts.visible().len(), 2);
        assert!(done_rx.try_recv().is_err());

        resume.wait();
        done_rx.recv_timeout(HANG_GUARD).unwrap();
        writer.join().unwrap();
    });
    next_id += 20;

    engine.flush().unwrap();
    assert_eq!(engine.core.cohorts.visible().len(), 0);
    assert_eq!(engine.engine_stats().frozen_tables, 0);
    for id in 0..next_id {
        let (_, prefix) = &groups[(id as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("r{id:04}").as_bytes());
        assert_eq!(ks.get(&key).unwrap().as_deref(), Some(val.as_slice()));
    }
}

#[test]
fn idle_engine_freezes_and_flushes_nothing() {
    let engine = Engine::in_memory(Options {
        partition_key: seg(b':', 1),
        partitions: Some(8),
        ..Options::default()
    })
    .unwrap();
    let _plain = engine.keyspace("plain").unwrap();
    let _part = engine.keyspace("part").unwrap();
    let _snap = engine.snapshot();
    let report = engine.flush().unwrap();
    assert_eq!(report.tables, 0);
    assert_eq!(report.runs, 0);
    let stats = engine.engine_stats();
    assert_eq!(stats.flushes, 0);
    assert_eq!(stats.frozen_tables, 0);
    assert_eq!(stats.runs, 0);
    assert_eq!(stats.active.charged, 0);
    assert_eq!(stats.pool_in_use_bytes, 0);
    assert_eq!(engine.core.cohorts.visible().len(), 0);
    assert_eq!(engine.core.cohorts.current_epoch(), 0);
}

#[test]
fn leveled_level0_shape_matches_between_k1_and_k8() {
    let run = |k: usize| {
        let engine = Engine::in_memory(Options {
            partition_key: seg(b':', 1),
            partitions: Some(k),
            memtable_size: 16 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("shape").unwrap();
        // Establish 3 disjoint L1 runs so flush cuts exercise L1 boundaries too.
        for band in ["a", "m", "z"] {
            for i in 0..20u32 {
                ks.put(format!("{band}{i:02}:seed").as_bytes(), &[b'0'; 200])
                    .unwrap();
            }
            engine.flush().unwrap();
            let mut ws = MergeWorkspace::new();
            while engine.compact(&mut ws).unwrap().is_some() {}
        }
        assert_eq!(engine.engine_stats().level0_runs, 0);

        // Write the exact same 300 records (~76 KiB = ~4.75x memtable_size)
        // spread across 16 groups so K=8 spans all partitions.
        let val = vec![b'v'; 165];
        for i in 0..300u32 {
            let key = format!("g{:02}:k{i:04}", i % 16);
            ks.put(key.as_bytes(), &val).unwrap();
        }
        engine.flush().unwrap();
        let stats = engine.engine_stats();
        for i in 0..300u32 {
            let key = format!("g{:02}:k{i:04}", i % 16);
            assert_eq!(
                ks.get(key.as_bytes()).unwrap().as_deref(),
                Some(val.as_slice())
            );
        }
        (stats.level0_runs, stats.level0_flushes)
    };

    let (runs_1, flushes_1) = run(1);
    let (runs_8, flushes_8) = run(8);
    assert!(
        runs_1.abs_diff(runs_8) <= 1,
        "level-0 runs diverged: K=1 had {runs_1} ({flushes_1} flushes), K=8 had {runs_8} ({flushes_8} flushes)"
    );
    assert!(
        flushes_1.abs_diff(flushes_8) <= 1,
        "level-0 flushes diverged: K=1 had {flushes_1}, K=8 had {flushes_8}"
    );
}
