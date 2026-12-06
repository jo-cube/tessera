use super::*;
use std::sync::mpsc;

fn engine() -> Engine {
    Engine::in_memory(Options {
        background_compaction: None,
        ..Options::default()
    })
    .unwrap()
}

fn slot() -> Weak<BufferSlot> {
    LOCAL_BUFFERS.with(|local| Arc::downgrade(&local.borrow().last().unwrap().slot))
}

#[test]
fn thread_buffers_distinguish_engines_and_recreated_keyspaces() {
    let engines = [engine(), engine(), engine()];
    let spaces = engines
        .each_ref()
        .map(|engine| engine.keyspace("rows").unwrap());
    for (i, (engine, ks)) in engines.iter().zip(&spaces).enumerate() {
        ks.put(b"key", &[i as u8; 1024]).unwrap();
        engine.flush().unwrap();
    }
    for _ in 0..3 {
        for (i, ks) in spaces.iter().enumerate() {
            assert_eq!(
                ks.get(b"key").unwrap().as_deref(),
                Some(&[i as u8; 1024][..])
            );
        }
    }
    let old = engines[0].snapshot();
    engines[0].drop_keyspace("rows").unwrap();
    let fresh = engines[0].keyspace("rows").unwrap();
    fresh.put(b"key", b"new").unwrap();
    engines[0].flush().unwrap();
    assert_eq!(fresh.get(b"key").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(
        spaces[0].get(b"key").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(
        old.reader().get(&spaces[0], b"key").unwrap(),
        Some(&[0; 1024][..])
    );
}

#[test]
fn engine_drop_frees_idle_buffers_on_a_living_thread() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[7; 1024]).unwrap();
    engine.flush().unwrap();
    let snapshot = engine.snapshot();
    let ledger = Arc::clone(engine.core.chunks.ledger());
    let core = Arc::downgrade(&engine.core);
    let (ready_tx, ready_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        assert!(ks.get(b"key").unwrap().is_some());
        drop(ks);
        let idle = slot();
        ready_tx.send(idle.clone()).unwrap();
        done_rx.recv().unwrap();
        assert!(idle.upgrade().unwrap().lock().unwrap().buffers.is_none());
    });
    let idle = ready_rx.recv().unwrap();
    assert!(ledger.held(Account::Readers) > 0);
    assert!(idle.upgrade().unwrap().lock().unwrap().buffers.is_some());
    drop(engine);
    assert!(core.upgrade().is_none());
    assert_eq!(ledger.held(Account::Readers), 0);
    assert!(idle.upgrade().unwrap().lock().unwrap().buffers.is_none());
    done_tx.send(()).unwrap();
    worker.join().unwrap();
    assert!(idle.upgrade().is_none());
    drop(snapshot);
}

#[test]
fn thread_exit_releases_buffers_while_engine_lives() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[3; 1024]).unwrap();
    engine.flush().unwrap();
    let idle = std::thread::spawn(move || {
        ks.get(b"key").unwrap();
        slot()
    })
    .join()
    .unwrap();
    assert!(idle.upgrade().is_none());
    assert_eq!(engine.shared.pool.len(), 0);
    assert_eq!(engine.core.chunks.ledger().held(Account::Readers), 0);
}

#[test]
fn engine_drop_clears_directories_carried_by_a_snapshot_reader() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    let snapshot = engine.snapshot();
    ks.put(b"key", &[5; 1024]).unwrap();
    engine.flush().unwrap();
    let run = engine.core.read_shared().only().runs[0].run.retirement();
    ks.get(b"key").unwrap();
    let reader = snapshot.reader();
    assert!(reader.has_cached_dirs());
    drop(ks);
    drop(engine);
    assert!(run.upgrade().is_none());
    assert!(!reader.has_cached_dirs());
}

#[test]
fn moving_a_reader_returns_buffers_to_its_destination_thread() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", b"value").unwrap();
    let engine = &engine;
    let mut reader = engine.reader();
    reader.get(&ks, b"key").unwrap();
    let buffer = reader.value_buffer();
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                drop(reader);
                assert_eq!(engine.reader().value_buffer(), buffer);
            })
            .join()
            .unwrap();
    });
}

#[test]
fn point_memo_does_not_keep_compacted_runs_alive() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    for round in 0..3u8 {
        for i in 0..64u32 {
            ks.put(&i.to_be_bytes(), &[round; 1024]).unwrap();
        }
        engine.flush().unwrap();
    }
    let retired: Vec<_> = engine
        .core
        .read_shared()
        .only()
        .runs
        .iter()
        .map(|r| r.run.retirement())
        .collect();
    let mut reader = engine.reader();
    let key = 0u32.to_be_bytes();
    assert_eq!(reader.get(&ks, &key).unwrap(), Some(&[2; 1024][..]));
    let loaded = reader.counters().blocks_loaded;
    reader.get(&ks, &key).unwrap();
    assert_eq!(reader.counters().blocks_loaded, loaded);
    let mut workspace = MergeWorkspace::new();
    while engine.compact(&mut workspace).unwrap().is_some() {}
    assert!(retired.iter().all(|run| run.upgrade().is_none()));
    assert_eq!(engine.engine_stats().retained_run_bytes, 0);
    assert_eq!(reader.get(&ks, &key).unwrap(), Some(&[2; 1024][..]));
    assert_eq!(reader.counters().blocks_loaded, loaded + 1);
}

#[test]
fn snapshot_and_latest_memos_preserve_visibility_when_interleaved() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[1; 1024]).unwrap();
    engine.flush().unwrap();
    let snapshot = engine.snapshot();
    let mut old = snapshot.reader();
    assert_eq!(old.get(&ks, b"key").unwrap(), Some(&[1; 1024][..]));
    ks.put(b"key", &[2; 1024]).unwrap();
    engine.flush().unwrap();
    for _ in 0..3 {
        assert_eq!(ks.get(b"key").unwrap().as_deref(), Some(&[2; 1024][..]));
        assert_eq!(old.get(&ks, b"key").unwrap(), Some(&[1; 1024][..]));
        drop(snapshot.reader());
    }
    drop(old);
    let mut latest = engine.reader();
    assert_eq!(latest.get(&ks, b"key").unwrap(), Some(&[2; 1024][..]));
    drop(latest);
    assert_eq!(
        snapshot.reader().get(&ks, b"key").unwrap(),
        Some(&[1; 1024][..])
    );
}

#[test]
fn convenience_get_reuses_buffers_trims_oversized_and_coexists_with_reader() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    let big = vec![9u8; (1 << 20) + 128];
    ks.put(b"small", b"ok").unwrap();
    ks.put(b"big", &big).unwrap();
    engine.flush().unwrap();
    assert_eq!(ks.get(b"big").unwrap().as_deref(), Some(big.as_slice()));
    let mut reader = engine.reader();
    assert_eq!(reader.value_buffer().1, 0);
    assert_eq!(reader.counters().capacity, 0);
    assert_eq!(ks.get(b"small").unwrap().as_deref(), Some(&b"ok"[..]));
    assert_eq!(reader.get(&ks, b"small").unwrap(), Some(&b"ok"[..]));
}

#[test]
#[should_panic(expected = "read buffers re-entered")]
fn a_reader_created_under_a_point_lookup_names_the_rule() {
    let engine = engine();
    engine.shared.pool.with_buffers(|_| drop(engine.reader()));
}

#[test]
#[should_panic(expected = "read buffers re-entered")]
fn clearing_buffers_under_a_point_lookup_names_the_rule() {
    let engine = engine();
    engine
        .shared
        .pool
        .with_buffers(|_| engine.shared.pool.clear());
}

#[test]
fn idle_reader_charges_follow_checkout_trim_clear_and_unwind() {
    let engine = engine();
    let pool = &engine.shared.pool;
    let ledger = engine.core.chunks.ledger();
    let before = engine.engine_stats().used;
    pool.with_buffers(|buffers| buffers.value = vec![0; 4096]);
    assert_eq!(ledger.held(Account::Readers), 4096);
    assert_eq!(engine.engine_stats().used, before + 4096);
    let mut reader = engine.reader();
    assert_eq!(
        ledger.held(Account::Readers),
        0,
        "checkout releases the idle charge"
    );
    reader.buffers.value = vec![0; RETAINED_BYTES + 1];
    drop(reader);
    assert_eq!(
        ledger.held(Account::Readers),
        0,
        "oversized capacity is trimmed"
    );
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        pool.with_buffers(|buffers| {
            buffers.value = vec![0; 8192];
            panic!("lookup unwound");
        });
    }));
    assert!(panic.is_err());
    assert_eq!(ledger.held(Account::Readers), 8192);
    pool.clear();
    assert_eq!(ledger.held(Account::Readers), 0);
}

#[test]
#[cfg(feature = "diagnostics")]
fn diagnostics_warm_pooled_lookups_make_no_global_shared_writes() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[7; 4096]).unwrap();
    engine.flush().unwrap();
    ks.get(b"key").unwrap();
    let charged = engine.core.chunks.ledger().held(Account::Readers);
    assert!(charged >= 4096);
    let before = shared_writes::this_thread();
    for _ in 0..100 {
        assert_eq!(ks.get(b"key").unwrap().unwrap(), [7; 4096]);
    }
    let writes = shared_writes::this_thread() - before;
    println!("warm_reader_shared_writes,100,{}", writes.global);
    assert_eq!(writes.global, 0);
    assert_eq!(engine.core.chunks.ledger().held(Account::Readers), charged);
    // Make the counter demonstrate that a capacity change is observed.
    let before = shared_writes::this_thread();
    engine
        .shared
        .pool
        .with_buffers(|buffers| buffers.lower = vec![0; 8192]);
    assert_eq!((shared_writes::this_thread() - before).global, 1);
}
