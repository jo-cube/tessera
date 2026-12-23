use super::*;
use std::sync::Barrier;

/// A panic while holding the state lock poisons it. Closing takes no
/// state lock, so it still stops the worker, reports the worker's own
/// panic if the poison reached it, and releases the core.
#[test]
fn closing_with_a_poisoned_state_lock_still_releases_the_core() {
    for options in [one_partition(), Options::default()] {
        let engine = Engine::in_memory(options).unwrap();
        engine.ks().put(b"k", b"v").unwrap();
        std::thread::scope(|scope| {
            let poisoned = scope.spawn(|| {
                let _state = engine.core.write_shared();
                panic!("poison the state lock");
            });
            assert!(poisoned.join().is_err());
        });
        assert!(engine.core.shared.is_poisoned());
        let core = Arc::clone(&engine.core);
        engine.close().unwrap();
        assert_eq!(Arc::strong_count(&core), 1);
        drop(core);
    }
}

/// One partition, so every key meets the partition these tests lock.
fn one_partition() -> Options {
    Options {
        partitions: Some(1),
        ..Options::default()
    }
}

#[test]
fn scans_reuse_reader_cursor_capacity_after_early_drop_and_source_release() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    ks.put(b"a", b"old").unwrap();
    ks.put(b"b", b"deleted").unwrap();
    let pause = engine.core.waves.hooks.pause_flushes();
    assert_eq!(engine.core.freeze_if(|_| true), Some(true));
    ks.put(b"a", b"new").unwrap();
    ks.delete(b"b").unwrap();
    ks.put(b"c", b"live").unwrap();
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.range(&ks, ..);
    assert_eq!(scan.tables.len(), 2);
    assert_eq!(scan.next().unwrap().unwrap().1, b"new");
    drop(scan); // Leave another live key unread.
    let allocation = reader.buffers.scan_tables.allocation();
    for _ in 0..3 {
        let mut scan = reader.prefix(&ks, b"c");
        assert_eq!(scan.tables.len(), 1);
        assert_eq!(scan.next().unwrap().unwrap().1, b"live");
        assert!(scan.next().unwrap().is_none());
        assert_eq!(scan.tables.len(), 0);
    }
    let mut empty = reader.prefix(&ks, b"z");
    assert_eq!(empty.tables.len(), 0);
    assert!(empty.next().unwrap().is_none());
    drop(empty);
    drop(reader);
    drop(snapshot);
    drop(pause);
    engine.flush().unwrap();
    // No cursor or borrowed source survives in the pooled buffers.
    let mut reader = engine.reader();
    let mut scan = reader.range(&ks, ..);
    assert!(scan.next().unwrap().is_some());
    drop(scan);
    assert_eq!(reader.buffers.scan_tables.allocation(), allocation);
}

#[test]
fn snapshots_take_no_exclusive_lock_and_share_an_unchanged_table() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    let extra = engine.keyspace("extra").unwrap();
    let write_locks = || engine.core.resources.write_locks.load(Ordering::Relaxed);
    let active = |snapshot: &Snapshot| snapshot.view.tables[0].clone();

    let before = write_locks();
    let empty = engine.snapshot();
    assert_eq!(write_locks(), before);
    drop(empty);

    ks.put(b"k1", b"v1").unwrap();
    extra.put(b"e1", b"ev1").unwrap();

    // Snapshots after a write take only the shared lock, also while
    // another shared holder is present, and share the unchanged table.
    let before = write_locks();
    let snap1 = engine.snapshot();
    let snap2 = engine.snapshot();
    let held_read = engine.core.partition_at(0).state.read().unwrap();
    let snap3 = engine.snapshot();
    drop(held_read);
    assert_eq!(write_locks(), before);
    assert!(active(&snap1).same(&active(&snap2)));
    assert!(active(&snap1).same(&active(&snap3)));
    assert_eq!(snap2.reader().get(&ks, b"k1").unwrap(), Some(&b"v1"[..]));
    assert_eq!(
        snap3.reader().get(&extra, b"e1").unwrap(),
        Some(&b"ev1"[..])
    );

    // Dropping a keyspace leaves the active table unchanged, so a shared
    // view of it still observes the updated directory.
    assert!(engine.drop_keyspace("extra").unwrap());
    let snap_after_drop = engine.snapshot();
    assert!(active(&snap1).same(&active(&snap_after_drop)));
    assert_eq!(
        snap1.reader().get(&extra, b"e1").unwrap(),
        Some(&b"ev1"[..])
    );
    assert_eq!(
        snap_after_drop
            .reader()
            .get(&extra, b"e1")
            .unwrap_err()
            .kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(
        snap_after_drop.reader().get(&ks, b"k1").unwrap(),
        Some(&b"v1"[..])
    );

    let snap4 = engine.snapshot();

    // A write makes the next snapshot a new view, shared until the next.
    ks.put(b"k2", b"v2").unwrap();
    let before = write_locks();
    let snap5 = engine.snapshot();
    let snap6 = engine.snapshot();
    assert_eq!(write_locks(), before);
    assert!(!active(&snap4).same(&active(&snap5)));
    assert!(active(&snap5).same(&active(&snap6)));
    assert_eq!(snap4.reader().get(&ks, b"k2").unwrap(), None);
    assert_eq!(snap5.reader().get(&ks, b"k2").unwrap(), Some(&b"v2"[..]));
    assert_eq!(snap6.reader().get(&ks, b"k2").unwrap(), Some(&b"v2"[..]));
}

fn overlapping_runs(engine: &Engine) {
    for value in [&b"1"[..], b"2", b"3"] {
        engine.ks().put(b"a", value).unwrap();
        engine.ks().put(b"z", value).unwrap();
        engine.flush().unwrap();
    }
}

#[test]
fn dropping_an_idle_engine_joins_the_worker_and_frees_the_core() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    overlapping_runs(&engine);
    engine.wait_for_compaction().unwrap();
    // Engine, shared state, workers and this test.
    let core = Arc::clone(&engine.core);
    let workers = core.background_threads;
    assert_eq!(Arc::strong_count(&core), 3 + workers);
    drop(engine);
    assert_eq!(Arc::strong_count(&core), 1);
    let status = core.waves.status();
    assert!(!status.running && status.panic.is_none());
}

#[test]
fn a_worker_that_cannot_start_fails_construction() {
    worker::tests::FAIL_SPAWN.with(|fail| fail.set(true));
    let refused = Engine::in_memory(Options {
        background_threads: 2,
        ..Options::default()
    })
    .map(drop);
    let Err(error) = refused else {
        panic!("{refused:?}");
    };
    assert_eq!(error.kind(), ErrorKind::Io);
    let source = std::error::Error::source(&error).unwrap();
    assert!(
        source.to_string().contains("injected spawn failure"),
        "{error}: {source}"
    );
    // The failure was injected once; the next engine starts its worker.
    let engine = Engine::in_memory(Options::default()).unwrap();
    assert!(engine.background_status().running);
    engine.close().unwrap();
}

#[test]
fn pooled_readers_trim_large_decoding_and_result_buffers() {
    let engine = Engine::in_memory(Options {
        memtable_size: 4 << 20,
        compression: Compression::Zstd,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    // A >1 MiB compressible value produces a >1 MiB decoded block.
    let big = vec![b'x'; (1 << 20) + 4096];
    ks.put(b"big", &big).unwrap();
    ks.put(b"small", b"tiny").unwrap();
    engine.flush().unwrap();

    {
        let mut reader = engine.reader();
        assert_eq!(reader.get(&ks, b"big").unwrap(), Some(big.as_slice()));
        assert!(reader.counters().capacity > (1 << 20));
        assert!(reader.value_buffer().1 > (1 << 20));

        let got = reader.multi_get(&ks, &[b"big"]).unwrap();
        assert_eq!(got[0], Some(big.as_slice()));
        drop(got);
        assert!(reader.buffers.multi.capacity() > (1 << 20));

        let mut scan = reader.range(&ks, ..);
        assert_eq!(scan.next().unwrap(), Some((&b"big"[..], big.as_slice())));
        drop(scan);
    }

    // The returned buffers must have trimmed every >1 MiB allocation.
    let mut reused = engine.reader();
    assert_eq!(reused.counters().capacity, 0);
    assert_eq!(reused.buffers.multi.capacity(), 0);
    assert_eq!(reused.value_buffer().1, 0);

    // Normal-sized buffers stay pooled across readers.
    assert_eq!(reused.get(&ks, b"small").unwrap(), Some(&b"tiny"[..]));
    let warm_cap = reused.counters().capacity;
    assert!(warm_cap > 0);
    drop(reused);
    let reused_again = engine.reader();
    assert_eq!(reused_again.counters().capacity, warm_cap);
}

#[test]
fn debug_format_engine_does_not_block_or_double_panic() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let _ks = engine.ks();
    assert!(format!("{engine:?}").contains("test"));

    let guard = engine.core.write_shared();
    assert!(format!("{engine:?}").contains("<locked>"));
    drop(guard);

    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = engine.core.write_shared();
        panic!("poison state lock");
    }));
    assert!(format!("{engine:?}").contains("<poisoned>"));
}

#[test]
fn concurrent_operations_obey_global_lock_order() {
    let dir = std::env::temp_dir().join(format!(
        "tessera-lock-order-{}-{:032x}",
        std::process::id(),
        checkpoint::new_run_id()
    ));
    let engine = Engine::open(
        &dir,
        Options {
            background_threads: 2,
            memtable_size: 4 << 10,
            target_run_len: 4 << 10,
            ..Options::default()
        },
    )
    .unwrap();
    let ks = engine.keyspace("main").unwrap();
    for round in 0..4u32 {
        let scratch = engine.keyspace(&format!("tmp-{round}")).unwrap();
        scratch.put(b"s", b"v").unwrap();
        for i in 0..3u32 {
            ks.put(format!("r{round}-{i}").as_bytes(), &[round as u8; 128])
                .unwrap();
            ks.put(b"hot", format!("v{round}-{i}").as_bytes()).unwrap();
            engine.flush().unwrap();
        }
        ks.put(b"mem", format!("m{round}").as_bytes()).unwrap();

        let flush_paused = Arc::new(Barrier::new(2));
        let flush_release = Arc::new(Barrier::new(2));
        let (fp, fr) = (Arc::clone(&flush_paused), Arc::clone(&flush_release));
        engine.core.hooks.before_flush_build.once(move |()| {
            fp.wait();
            fr.wait();
        });

        let comp_paused = Arc::new(Barrier::new(2));
        let comp_release = Arc::new(Barrier::new(2));
        let (cp, cr) = (Arc::clone(&comp_paused), Arc::clone(&comp_release));
        let comp_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        engine.core.hooks.after_build.set(move |()| {
            if !comp_fired.swap(true, Ordering::SeqCst) {
                cp.wait();
                cr.wait();
            }
        });

        // Hold both `flushing` and `compacting` before releasing writers,
        // readers, scanners, snapshots, checkpoint and drop_keyspace together.
        let go = Arc::new(Barrier::new(7));
        std::thread::scope(|scope| {
            let e = &engine;
            let k = &ks;
            let flusher = scope.spawn(move || {
                e.flush().unwrap();
            });
            let compactor = scope.spawn(move || {
                e.wait_for_compaction().unwrap();
            });
            flush_paused.wait();
            comp_paused.wait();

            let g = Arc::clone(&go);
            let checkpointer = scope.spawn(move || {
                g.wait();
                e.checkpoint().unwrap();
            });
            let g = Arc::clone(&go);
            let writer = scope.spawn(move || {
                g.wait();
                for i in 0..16u32 {
                    let key = format!("w{round}-{i}");
                    k.put(key.as_bytes(), b"written").unwrap();
                }
            });
            let g = Arc::clone(&go);
            let getter = scope.spawn(move || {
                g.wait();
                let mut reader = e.reader();
                for i in 0..16u32 {
                    let _ = reader.get(k, b"mem").unwrap();
                    let _ = reader.get(k, b"hot").unwrap();
                    let _ = reader
                        .get(k, format!("r{round}-{}", i % 3).as_bytes())
                        .unwrap();
                }
            });
            let g = Arc::clone(&go);
            let scanner = scope.spawn(move || {
                g.wait();
                let mut reader = e.reader();
                for _ in 0..4 {
                    let mut scan = reader.range(k, ..);
                    while scan.next().unwrap().is_some() {}
                }
            });
            let g = Arc::clone(&go);
            let snapshotter = scope.spawn(move || {
                g.wait();
                for _ in 0..4 {
                    let snap = e.snapshot();
                    let mut reader = snap.reader();
                    assert!(reader.get(k, b"hot").unwrap().is_some());
                }
            });
            let g = Arc::clone(&go);
            let dropper = scope.spawn(move || {
                g.wait();
                assert!(e.drop_keyspace(&format!("tmp-{round}")).unwrap());
            });

            go.wait();
            flush_release.wait();
            comp_release.wait();

            flusher.join().unwrap();
            compactor.join().unwrap();
            checkpointer.join().unwrap();
            writer.join().unwrap();
            getter.join().unwrap();
            scanner.join().unwrap();
            snapshotter.join().unwrap();
            dropper.join().unwrap();
        });
        engine.core.hooks.after_build.clear();
        assert_eq!(ks.get(b"w0-0").unwrap().as_deref(), Some(&b"written"[..]));
    }
    drop(ks);
    engine.close().unwrap();
    let reopened = Engine::open(&dir, one_partition()).unwrap();
    assert!(
        reopened
            .keyspace("main")
            .unwrap()
            .get(b"hot")
            .unwrap()
            .is_some()
    );
    reopened.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn reader_created_before_flush_sees_flushed_data_after_frozen_is_gone() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.keyspace("ks").unwrap();
    ks.put(b"old", b"v0").unwrap();
    engine.flush().unwrap();

    // Warm the reader's directory cache before the second flush.
    let mut reader = engine.reader();
    assert_eq!(reader.get(&ks, b"old").unwrap(), Some(&b"v0"[..]));

    ks.put(b"new", b"v1").unwrap();
    let published = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let (p, r) = (Arc::clone(&published), Arc::clone(&release));
    engine.core.hooks.after_flush_publish.once(move |()| {
        p.wait();
        r.wait();
    });
    std::thread::scope(|scope| {
        let flusher = scope.spawn(|| engine.flush().unwrap());
        published.wait();
        // Frozen tables are already removed, and the flusher has released
        // both locks; the pre-existing reader must refresh and see "new".
        assert!(!engine.core.cohorts.has_frozen());
        assert_eq!(reader.get(&ks, b"new").unwrap(), Some(&b"v1"[..]));
        assert_eq!(reader.get(&ks, b"old").unwrap(), Some(&b"v0"[..]));
        release.wait();
        flusher.join().unwrap();
    });
}

#[test]
fn concurrent_gets_across_flush_compaction_and_drop_keyspace() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.keyspace("live").unwrap();
    let temp = engine.keyspace("dropme").unwrap();
    for i in 0..32u32 {
        let key = format!("k{i:02}");
        ks.put(key.as_bytes(), b"v1").unwrap();
        temp.put(key.as_bytes(), b"t1").unwrap();
    }
    engine.flush().unwrap();
    for i in 0..32u32 {
        let key = format!("k{i:02}");
        ks.put(key.as_bytes(), b"v2").unwrap();
    }

    // Pre-warm readers so each holds a cached pre-flush directory.
    let mut r1 = engine.reader();
    let mut r2 = engine.reader();
    assert_eq!(r1.get(&temp, b"k00").unwrap(), Some(&b"t1"[..]));
    assert_eq!(r2.get(&temp, b"k00").unwrap(), Some(&b"t1"[..]));

    // 1) Concurrent gets across flush publish.
    let paused = Arc::new(Barrier::new(2));
    let go = Arc::new(Barrier::new(3));
    let (p, g) = (Arc::clone(&paused), Arc::clone(&go));
    engine.core.hooks.before_flush_build.once(move |()| {
        p.wait();
        g.wait();
    });
    std::thread::scope(|scope| {
        let flusher = scope.spawn(|| engine.flush().unwrap());
        paused.wait();
        let reader_thread = scope.spawn(|| {
            go.wait();
            for _ in 0..8 {
                for i in 0..32u32 {
                    let key = format!("k{i:02}");
                    assert_eq!(r1.get(&ks, key.as_bytes()).unwrap(), Some(&b"v2"[..]));
                }
            }
        });
        go.wait();
        flusher.join().unwrap();
        reader_thread.join().unwrap();
    });

    // 2) Concurrent gets across compaction publish.
    let paused = Arc::new(Barrier::new(2));
    let go = Arc::new(Barrier::new(3));
    let (p, g) = (Arc::clone(&paused), Arc::clone(&go));
    let fired = Arc::new(AtomicBool::new(false));
    engine.core.hooks.after_build.set(move |()| {
        if !fired.swap(true, Ordering::SeqCst) {
            p.wait();
            g.wait();
        }
    });
    std::thread::scope(|scope| {
        let compactor = scope.spawn(|| {
            ks.put(b"k00", b"v2").unwrap();
            engine.flush().unwrap();
            engine.wait_for_compaction().unwrap();
        });
        paused.wait();
        let reader_thread = scope.spawn(|| {
            go.wait();
            for _ in 0..8 {
                for i in 0..32u32 {
                    let key = format!("k{i:02}");
                    assert_eq!(r1.get(&ks, key.as_bytes()).unwrap(), Some(&b"v2"[..]));
                }
            }
        });
        go.wait();
        compactor.join().unwrap();
        reader_thread.join().unwrap();
    });
    engine.core.hooks.after_build.clear();

    // 3) Concurrent gets across drop_keyspace and immediate KeyspaceDropped.
    let start = Arc::new(Barrier::new(2));
    std::thread::scope(|scope| {
        let reader_thread = scope.spawn(|| {
            start.wait();
            loop {
                match r2.get(&temp, b"k00") {
                    Ok(Some(v)) => assert_eq!(v, b"t1"),
                    Ok(None) => panic!("live key must not vanish before KeyspaceDropped"),
                    Err(err) => {
                        assert_eq!(err.kind(), ErrorKind::KeyspaceDropped);
                        break;
                    }
                }
            }
        });
        start.wait();
        assert!(engine.drop_keyspace("dropme").unwrap());
        reader_thread.join().unwrap();
    });
    // A reader holding the pre-drop cache sees KeyspaceDropped immediately.
    assert_eq!(
        r1.get(&temp, b"k00").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
}
