use super::*;
use std::sync::mpsc;

impl Snapshot {
    /// The last sequence number this snapshot sees.
    pub(in crate::engine) fn last_seq(&self) -> u64 {
        self.view.last_seq
    }
}

impl Pool {
    /// Idle buffer sets on this thread.
    pub(in crate::engine) fn len(&self) -> usize {
        self.local(|slot| usize::from(slot.buffers.is_some()))
            .unwrap_or(0)
    }
}

impl<'a> Reader<'a> {
    /// As [`ReaderDiagnostics::counters`](super::diagnostics::ReaderDiagnostics::counters).
    pub(in crate::engine) fn counters(&self) -> ReaderCounters {
        self.reader_counters()
    }

    /// This reader with fresh buffers instead of pooled ones, so that its
    /// capacity reflects only its own reads.
    pub(in crate::engine) fn unpooled(mut self) -> Self {
        self.buffers = Buffers::default();
        self.initial = ReaderCounters::default();
        self
    }

    /// The capacity of the vector multi-get results are collected into.
    pub(in crate::engine) fn result_capacity(&self) -> usize {
        self.buffers.results.capacity()
    }

    /// The address of the value buffer, which pooling keeps.
    pub(in crate::engine) fn value_buffer(&self) -> (usize, usize) {
        (
            self.buffers.value.as_ptr().addr(),
            self.buffers.value.capacity(),
        )
    }

    pub(in crate::engine) fn has_cached_dirs(&self) -> bool {
        self.buffers
            .dir_cache
            .as_ref()
            .is_some_and(|cache| cache.is_populated())
    }
}

impl ReaderCache {
    pub(in crate::engine) fn is_populated(&self) -> bool {
        self.pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }
}

fn engine() -> Engine {
    Engine::in_memory(Options::default()).unwrap()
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
    assert_eq!(engine.core.reader_pool.len(), 0);
    assert_eq!(engine.core.chunks.ledger().held(Account::Readers), 0);
}

#[test]
fn engine_drop_clears_directories_carried_by_a_snapshot_reader() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    let snapshot = engine.snapshot();
    ks.put(b"key", &[5; 1024]).unwrap();
    engine.flush().unwrap();
    let run = engine.core.waves.picture(ks.id()).unwrap().packed_runs()[0].retirement();
    ks.get(b"key").unwrap();
    let reader = snapshot.reader();
    assert!(
        reader
            .buffers
            .dir_cache
            .as_ref()
            .unwrap()
            .pins
            .lock()
            .unwrap()
            .is_some()
    );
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
    engine
        .core
        .reader_pool
        .with_buffers(|_| drop(engine.reader()));
}

#[test]
#[should_panic(expected = "read buffers re-entered")]
fn clearing_buffers_under_a_point_lookup_names_the_rule() {
    let engine = engine();
    engine
        .core
        .reader_pool
        .with_buffers(|_| engine.core.reader_pool.clear());
}

#[test]
fn idle_reader_charges_follow_checkout_trim_clear_and_unwind() {
    let engine = engine();
    let pool = &engine.core.reader_pool;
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
fn a_writer_can_reclaim_idle_buffers_but_skips_a_lookup_in_progress() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(8 << 20),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("rows").unwrap();
    let pool = &engine.core.reader_pool;
    let ledger = engine.core.chunks.ledger();
    let ceiling = ledger.writer_limits().0;
    let budget = ceiling / 16;
    pool.with_buffers(|buffers| buffers.value = vec![0; budget]);
    assert_eq!(ledger.held(Account::Readers), budget);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut reader = engine.reader();
            reader.buffers.value = vec![0; 4096];
            drop(reader);
            assert_eq!(pool.len(), 0, "other threads share the same budget");
        });
    });
    pool.with_buffers(|buffers| buffers.lower = vec![0; 4096]);
    assert_eq!(pool.len(), 0, "growth beyond the budget clears the slot");
    assert_eq!(ledger.held(Account::Readers), 0);
    let full = ledger.charge(Account::Runs, ceiling - ledger.used() - 4096);
    pool.with_buffers(|buffers| buffers.value = vec![7; 8192]);
    assert!(ledger.used() >= ceiling);
    pool.with_buffers(|buffers| {
        let error =
            std::thread::scope(|s| s.spawn(|| ks.put(b"k", b"v")).join().unwrap()).unwrap_err();
        assert_eq!(error.kind(), crate::ErrorKind::MemoryLimit);
        assert_eq!(buffers.value, [7; 8192]);
    });
    assert_eq!(ledger.held(Account::Readers), 8192);
    ks.put(b"k", b"v").unwrap();
    assert_eq!(ledger.held(Account::Readers), 0);
    assert_eq!(ks.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));

    // As many threads give their buffers as it takes.
    drop(full);
    for (over, left) in [(2048, 4096), (6144, 0)] {
        std::thread::scope(|scope| {
            let ((idle, is_idle), (done, wait)) = (mpsc::channel(), mpsc::channel::<()>());
            let other = scope.spawn(move || {
                pool.with_buffers(|buffers| buffers.value = vec![7; 4096]);
                idle.send(()).unwrap();
                let _ = wait.recv();
            });
            is_idle.recv().unwrap();
            pool.with_buffers(|buffers| buffers.value = vec![7; 4096]);
            let _full = ledger.charge(Account::Runs, ceiling + over - ledger.used());
            pool.reclaim_idle(ceiling);
            assert_eq!(ledger.held(Account::Readers), left);
            drop(done);
            // Unlike the end of the scope, this waits until its buffers are gone.
            other.join().unwrap();
        });
    }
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
        .core
        .reader_pool
        .with_buffers(|buffers| buffers.lower = vec![0; 8192]);
    assert_eq!((shared_writes::this_thread() - before).global, 1);
}

#[test]
fn an_idle_reader_releases_an_oversized_value_of_a_snapshot_or_a_scan() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    let big = vec![7; RETAINED_BYTES + 1];
    ks.put(b"big", &big).unwrap();
    let snapshot = engine.snapshot();
    assert_eq!(
        snapshot.reader().get(&ks, b"big").unwrap(),
        Some(big.as_slice())
    );
    assert!(engine.reader().buffers.retained_bytes() < RETAINED_BYTES);

    // Keys in order are packed at once, others wait beside their values.
    for earlier in [b"a", b"z"] {
        ks.put(earlier, b"small").unwrap();
        ks.put(b"big", &big).unwrap();
        engine.flush().unwrap();
        let mut reader = engine.reader();
        let mut scan = reader.range(&ks, &b"big"[..]..);
        assert_eq!(scan.next().unwrap(), Some((&b"big"[..], &big[..])));
        drop(scan);
        drop(reader);
        assert!(engine.reader().buffers.retained_bytes() < RETAINED_BYTES);
    }
}

#[test]
#[cfg(feature = "diagnostics")]
fn diagnostics_warm_reads_share_no_admission_lock() {
    let engine = engine();
    let ks = engine.ks();
    let mut reader = engine.reader();
    // Each point probe borrows the open page once. The repeated key in
    // multi_get shares its probe. The scan seeks, then borrows the row.
    // An individually sealed value needs none of those stripe locks.
    let large = vec![7; engine.core.chunks.arena_bytes()];
    for (value, striped) in [(b"value".as_slice(), 5), (large.as_slice(), 0)] {
        ks.put(b"k", value).unwrap();
        let mut read = || {
            assert_eq!(reader.get(&ks, b"k").unwrap(), Some(value));
            let keys = [b"k", b"z", b"k"];
            assert_eq!(reader.multi_get(&ks, &keys).unwrap()[2], Some(value));
            assert_eq!(reader.prefix(&ks, b"k").next().unwrap().unwrap().1, value);
        };
        read();
        let before = shared_writes::this_thread();
        read();
        assert_eq!(
            shared_writes::this_thread() - before,
            shared_writes::SharedWrites { global: 0, striped }
        );
    }
}
