//! Prefix filters and rotation of the shared table.
use super::*;
use crate::test_support::{HANG_GUARD, Scratch};
use std::sync::{Barrier, mpsc};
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
        engine.wait_for_compaction().unwrap();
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
        let engine = Engine::in_memory(Options::default()).unwrap();
        let ks = engine
            .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule))
            .unwrap();
        let plain = engine.keyspace("plain").unwrap();
        // Sibling keyspace with no prefix filter pays nothing.
        put_items(&engine, &plain, lead, 0..2);
        assert_eq!(
            engine
                .core
                .waves
                .picture(plain.id())
                .unwrap()
                .packed_runs()
                .iter()
                .map(|r| r.prefix_filter_bytes())
                .sum::<usize>(),
            0,
            "{rule:?}"
        );

        let present_prefix = format!("{lead}00000020/");
        let absent_prefix = format!("{lead}00000021/");
        // Two flushes, each spanning every item (>= 16 records/item).
        put_items(&engine, &ks, lead, (0..64).step_by(2));
        put_items(&engine, &ks, lead, (1..64).step_by(2));
        // Compact into one stripe, then verify settled runs skip absent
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

        // Beside settled data, add scattered-update flushes with only
        // 1 or 2 locations per item (far below the 16-record bottom gate).
        put_items(&engine, &ks, lead, 0..1);
        put_items(&engine, &ks, lead, 1..3);
        for (records, blocks) in scan_counts(&engine, &ks, present_prefix.as_bytes()) {
            assert!(records == 64 && blocks > 0, "{rule:?}: writer present");
        }
        assert_eq!(
            scan_counts(&engine, &ks, absent_prefix.as_bytes()),
            [(0, 0); 2],
            "{rule:?}: scattered updates absent must load zero blocks"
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
        let engine = Engine::in_memory(Options::default()).unwrap();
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

        // Scattered updates (1 date per item-location) still skip at both levels.
        put_two_level(0..1);
        put_two_level(1..2);
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/"),
            [(0, 0); 2],
            "scattered updates L1 absent"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000011/0002/"),
            [(0, 0); 2],
            "scattered updates L2 absent item"
        );
        assert_eq!(
            scan_counts(&engine, &ks, b"00000010/0003/"),
            [(0, 0); 2],
            "scattered updates L2 absent location"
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
    let scratch = Scratch::new("prefix-filter");
    let dir = &scratch.0;
    let manual_opts = || Options::default();
    let rule_a = PrefixFilter::Segments {
        delim: b'/',
        count: 2,
    };
    let rule_b = PrefixFilter::Segments {
        delim: b':',
        count: 1,
    };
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
    engine.checkpoint_to(dir).unwrap();
    drop(ks);
    engine.close().unwrap();

    let run_files = || -> BTreeMap<_, _> {
        std::fs::read_dir(dir.join("data"))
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
        let engine = Engine::open(dir, Options::default()).unwrap();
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
        let engine = Engine::open(dir, manual_opts()).unwrap();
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
        // Rewrite the runs by flushing and compacting into one stripe:
        // rewritten runs carry `rule_b` and skip absent `rule_b` prefixes.
        let pool = &engine.core.waves;
        // An append alone would just extend the ordered stripe.
        ks.put(b"item/00000020:a/0000", b"updated").unwrap();
        engine.flush().unwrap();
        pool.tidy(&engine.core);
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
        let engine = Engine::open(dir, manual_opts()).unwrap();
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
        let pool = &engine.core.waves;
        // An append alone would just extend the ordered stripe.
        ks.put(b"item/00000020:a/0000", b"updated").unwrap();
        engine.flush().unwrap();
        pool.tidy(&engine.core);
        assert_eq!(scan_counts(&engine, &ks, b"absent/"), [(0, 0); 2]);
        assert_eq!(scan_counts(&engine, &ks, b"item/00000021:a/"), [(0, 0); 2]);
        engine.checkpoint().unwrap();
        drop(ks);
        engine.close().unwrap();
    }
    {
        let engine = Engine::open(dir, manual_opts()).unwrap();
        let ks = engine.existing_keyspace("items").unwrap().unwrap();
        assert_eq!(scan_counts(&engine, &ks, b"absent/"), [(0, 0); 2]);
        assert_eq!(scan_counts(&engine, &ks, b"item/00000021:a/"), [(0, 0); 2]);
        for (records, _) in scan_counts(&engine, &ks, b"item/00000020:a/") {
            assert_eq!(records, 32);
        }
        drop(ks);
        engine.close().unwrap();
    }
}

#[test]
fn paused_flush_stops_writers_at_max_frozen_cohorts() {
    let budget = 4 << 10;
    let engine = Engine::in_memory(Options {
        memtable_size: budget,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("cohorts").unwrap();
    let groups: Vec<_> = (0..8)
        .map(|i| (i, format!("c{i:02}:").into_bytes()))
        .collect();
    let val = vec![b'c'; 200]; // ~290 B charged -> ~14 records per 4 KiB cohort

    let started = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (s, r) = (Arc::clone(&started), Arc::clone(&resume));
    engine.core.hooks.before_flush_build.once(move |()| {
        s.wait();
        r.wait();
    });

    let mut next_id = 0u32;
    let mut put_next = |ks: &Keyspace| {
        let (_, prefix) = &groups[(next_id as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("r{next_id:04}").as_bytes());
        ks.put(&key, &val).unwrap();
        next_id += 1;
    };

    // Fill until cohort 1 freezes. The worker pauses inside `before_flush_build`.
    while engine.core.cohorts.current_epoch() < 1 {
        put_next(&ks);
    }
    started.wait();
    assert_eq!(engine.core.cohorts.visible().len(), 1);
    assert_eq!(engine.engine_stats().frozen_tables, 1);
    while engine.core.cohorts.current_epoch() < 2 {
        put_next(&ks);
    }
    assert_eq!(engine.core.cohorts.visible().len(), 2);
    assert_eq!(engine.engine_stats().frozen_tables, 2);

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
fn snapshots_at_each_publication_step_keep_a_whole_group() {
    use crate::memtable::shared::{Stage, hooks::pause};
    for stage in [
        Stage::Reserved,
        Stage::Linking,
        Stage::Linked(3),
        Stage::Linked(4),
        Stage::Linked(5),
        Stage::Linked(6),
        Stage::Publishing,
        Stage::Ready,
        Stage::Numbered,
        Stage::Published,
    ] {
        let e = Engine::in_memory(Options::default()).unwrap();
        let a = e.ks();
        let b = e.keyspace("other").unwrap();
        a.put(b"a", b"old").unwrap();
        b.put(b"b", b"old").unwrap();
        let before = e.snapshot();
        let mut group = WriteBatch::new();
        group.put(&a, b"a", b"intermediate");
        group.delete(&b, b"b");
        group.put(&a, b"a", b"new");
        group.put(&b, b"c", b"new");
        let check = |pin: &Snapshot, visible: bool| {
            let mut r = pin.reader();
            let value = if visible { b"new" } else { b"old" };
            assert_eq!(r.get(&a, b"a").unwrap(), Some(&value[..]), "{stage:?}");
            assert_eq!(
                r.get(&b, b"b").unwrap(),
                (!visible).then_some(&b"old"[..]),
                "{stage:?}"
            );
            assert_eq!(
                r.get(&b, b"c").unwrap(),
                visible.then_some(&b"new"[..]),
                "{stage:?}"
            );
            let mut scan = r.range(&b, ..);
            let expected = if visible { b"c" } else { b"b" };
            assert_eq!(scan.next().unwrap().unwrap().0, expected);
            assert!(scan.next().unwrap().is_none());
        };
        let (install, paused, go) = pause(move |s| s == stage);
        let during = std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                install();
                e.write(&group)
            });
            paused.recv_timeout(HANG_GUARD).unwrap();
            let pin = e.snapshot();
            check(&pin, stage == Stage::Published);
            // A helper seeing a ready group can win with a later interval.
            check(
                &e.snapshot(),
                matches!(stage, Stage::Ready | Stage::Numbered | Stage::Published),
            );
            go.send(()).unwrap();
            writer.join().unwrap().unwrap();
            pin
        });
        e.flush().unwrap();
        check(&before, false);
        check(&during, stage == Stage::Published);
        check(&e.snapshot(), true);
    }
}

#[test]
fn recovery_preserves_unused_publication_numbers() {
    use crate::memtable::shared::{Stage, hooks::pause};
    let scratch = Scratch::new("unused");
    let e = Engine::in_memory(Options::default()).unwrap();
    let k = e.ks();
    k.put(b"first", b"1").unwrap();
    let (install, paused, go) = pause(|s| s == Stage::Ready);
    let winner = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            install();
            k.put_seq(b"second", b"2")
        });
        paused.recv_timeout(HANG_GUARD).unwrap();
        assert!(k.get(b"second").unwrap().is_none());
        assert_eq!(k.get(b"second").unwrap().unwrap(), b"2");
        go.send(()).unwrap();
        writer.join().unwrap().unwrap()
    });
    let ceiling = e.core.current_seq();
    assert!(ceiling > winner);
    e.checkpoint_to(&scratch.0).unwrap();
    drop(k);
    e.close().unwrap();
    let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
    let k = reopened.ks();
    assert_eq!(k.get(b"second").unwrap().unwrap(), b"2");
    assert_eq!(k.put_seq(b"third", b"3"), Ok(ceiling + 1));
}

#[test]
fn rotation_includes_a_group_already_linking() {
    use crate::memtable::shared::{Stage, hooks::HOOK};
    let e = Engine::in_memory(Options::default()).unwrap();
    let k = e.ks();
    let mut batch = WriteBatch::new();
    batch.put(&k, b"a", b"first");
    batch.put(&k, b"b", b"last");
    let (linked, paused) = mpsc::channel();
    let (go, resume) = mpsc::channel();
    let before = std::thread::scope(|scope| {
        let engine = &e;
        let writer = scope.spawn(move || {
            HOOK.set(Some(Box::new(move |step| {
                if step == Stage::Linked(1) {
                    linked.send(STRIPE.with(|s| *s)).unwrap();
                    resume.recv().unwrap();
                }
            })));
            engine.write(&batch)
        });
        let stripe = paused.recv_timeout(HANG_GUARD).unwrap();
        assert!(e.core.writers[stripe].0.try_lock().is_err());
        let before = e.snapshot();
        let flush = scope.spawn(|| e.flush().unwrap());
        go.send(()).unwrap();
        writer.join().unwrap().unwrap();
        assert_eq!(flush.join().unwrap().tables, 1);
        before
    });
    assert!(before.reader().range(&k, ..).next().unwrap().is_none());
    assert_eq!(k.get(b"a").unwrap().unwrap(), b"first");
    assert_eq!(k.get(b"b").unwrap().unwrap(), b"last");
}

#[test]
fn an_interrupted_publication_fails_new_cuts_but_preserves_an_existing_snapshot() {
    use crate::memtable::shared::{Stage, hooks::HOOK};
    let e = Engine::in_memory(Options::default()).unwrap();
    let k = e.ks();
    k.put(b"key", b"saved").unwrap();
    let before = e.snapshot();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            HOOK.set(Some(Box::new(|step| {
                if step == Stage::Linked(2) {
                    panic!("stopped before publication");
                }
            })));
            k.put(b"key", b"pending")
        });
        assert!(writer.join().is_err());
        assert!(scope.spawn(|| e.snapshot()).join().is_err());
    });
    assert_eq!(
        before.reader().get(&k, b"key").unwrap(),
        Some(&b"saved"[..])
    );
}
