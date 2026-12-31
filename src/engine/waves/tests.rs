use super::*;

impl Pool {
    /// Only explicit requests such as `quiet_now` may advance deadlines.
    pub(in crate::engine) fn freeze_time(&self) {
        self.lock().frozen_time = Some(Instant::now());
    }

    pub(in crate::engine) fn quiet_now(&self) {
        self.lock().quiet(None, false);
        self.work.notify_one();
    }

    pub(in crate::engine) fn tidy(&self, core: &Core) {
        while self.eager(core).unwrap() {}
    }

    pub(in crate::engine) fn damage_largest_run(&self, id: u32) {
        let mut s = self.lock();
        let catalog = &mut s.spaces.get_mut(&id).unwrap().catalog;
        catalog.damage_largest_run();
        self.show(id, catalog);
    }
}

fn engine(threads: usize) -> Engine {
    let options = Options {
        memtable_size: 8 << 10,
        background_threads: threads,
        ..Options::default()
    };
    let core = Core::new(&options);
    Engine::start(core, &options, None, None).unwrap()
}

type Map = BTreeMap<Vec<u8>, Vec<u8>>;

fn check(reader: &mut Reader<'_>, ks: &Keyspace, expected: &Map) {
    let mut scan = reader.range(ks, ..);
    for (key, value) in expected {
        assert_eq!(
            scan.next().unwrap(),
            Some((key.as_slice(), value.as_slice()))
        );
    }
    assert_eq!(scan.next().unwrap(), None);
    drop(scan);
    let keys: Vec<_> = (0..3).flat_map(|a| (0..24).map(move |b| [a, b])).collect();
    for k in &keys {
        assert_eq!(
            reader.get(ks, k).unwrap(),
            expected.get(&k[..]).map(Vec::as_slice)
        );
    }
    let hits = reader.multi_get(ks, &keys).unwrap();
    for (k, v) in keys.iter().zip(hits.iter()) {
        assert_eq!(*v, expected.get(&k[..]).map(Vec::as_slice));
    }
}

#[test]
fn a_partial_gather_survives_drop_and_recreation_in_a_pinned_view() {
    use std::sync::mpsc;
    let e = engine(1);
    let ks = e.keyspace("g").unwrap();
    let mut map = Map::new();
    // These compressible values span multiple raw intervals while
    // reserving less than a table, so the gather starts at settle.
    for n in 0..14u8 {
        for i in 0..4u8 {
            let key = vec![0, i, n];
            let value = vec![n; 1500];
            ks.put(&key, &value).unwrap();
            map.insert(key, value);
        }
        e.flush().unwrap();
    }
    let (ready, here) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let finished = ready.clone();
    let go = Mutex::new(go);
    let pool = e.core.waves.as_ref();
    pool.hooks.before.set(move |piece| {
        if piece.kind == Kind::Gather && piece.index == 1 {
            ready.send(true).unwrap();
            go.lock().unwrap().recv().unwrap();
        }
        Ok(())
    });
    let snap = std::thread::scope(|scope| {
        let drain = scope.spawn(|| {
            let result = e.wait_for_compaction();
            let _ = finished.send(false);
            result
        });
        assert!(here.recv().unwrap(), "the gather needs a second interval");
        let snap = e.snapshot();
        let removed = e.drop_keyspace("g");
        resume.send(()).unwrap();
        drain.join().unwrap().unwrap();
        assert!(removed.unwrap());
        snap
    });
    let new = e.keyspace("g").unwrap();
    assert_eq!(new.get(&[0, 0]).unwrap(), None);
    check(&mut snap.reader(), &ks, &map);
    e.close().unwrap();
}

#[test]
fn a_panicking_piece_stays_readable_and_reports_once_on_close() {
    let e = engine(2);
    let ks = e.keyspace("panic").unwrap();
    let pool = e.core.waves.as_ref();
    pool.hooks.before.set(|_| panic!("injected wave failure"));
    ks.put(b"k", b"v").unwrap();
    assert!(matches!(e.flush(), Err(BackgroundError::Panicked(_))));
    assert_eq!(ks.get(b"k").unwrap().unwrap(), b"v");
    assert_eq!(pool.status().failures, 1);
    assert!(!pool.status().running);
    pool.hooks.before.clear();
    ks.put(b"next", b"ok").unwrap();
    e.flush().unwrap();
    assert!(matches!(
        e.wait_for_compaction(),
        Err(BackgroundError::Panicked(_))
    ));
    assert!(pool.status().running);
    assert_eq!(ks.get(b"k").unwrap().unwrap(), b"v");
    assert_eq!(ks.get(b"next").unwrap().unwrap(), b"ok");
    assert_eq!(e.clone().close().unwrap_err().kind(), ErrorKind::Background);
    e.close().unwrap();
}

#[test]
fn a_table_whose_publication_panicked_is_published_by_the_next_attempt() {
    let e = engine(2);
    let ks = e.ks();
    let pool = e.core.waves.as_ref();
    for i in 0..64u8 {
        ks.put(&[i], &[1; 50]).unwrap();
    }
    // A put would resume the pool, so only the flush may meet the panic.
    pool.hooks
        .before_flush_publish
        .once(|()| panic!("injected"));
    assert!(matches!(e.flush(), Err(BackgroundError::Panicked(_))));
    assert_eq!(ks.get(&[7]).unwrap().unwrap(), [1; 50]);
    ks.put(&[7], b"next").unwrap();
    e.flush().unwrap();
    assert!(!e.core.cohorts.has_frozen());
    for i in 0..64u8 {
        let expected = if i == 7 { &b"next"[..] } else { &[1; 50] };
        assert_eq!(ks.get(&[i]).unwrap().unwrap(), expected);
    }
}

/// What is published stays published, whatever dropping the old files does.
#[test]
fn a_panic_after_a_publication_gives_nothing_back() {
    for fold in [false, true] {
        let e = engine(2);
        let ks = e.ks();
        let pool = e.core.waves.as_ref();
        let write = |n: u8| {
            for i in (0..64).rev() {
                ks.put(&[i], &[n]).unwrap();
            }
        };
        let panic = |()| panic!("injected after a publication");
        if fold {
            write(1);
            e.flush().unwrap();
            pool.tidy(&e.core);
            write(2);
            e.flush().unwrap();
            pool.hooks.after_fold_publish.once(panic);
            while pool.eager(&e.core).is_ok_and(|more| more) {}
        } else {
            write(2);
            e.core.hooks.after_flush_publish.once(panic);
            // The tables are gone. The failure may come too late for this call.
            let _ = e.flush();
        }
        crate::test_support::wait_until(|| pool.lock().failed());
        assert!(matches!(pool.lock().mode, Mode::Failed { .. }));
        write(3);
        e.flush().unwrap();
        let s = pool.lock();
        assert!(matches!(s.mode, Mode::Working));
        assert_eq!(s.planner.running(), 0);
        drop(s);
        for i in 0..64 {
            assert_eq!(ks.get(&[i]).unwrap(), Some(vec![3]));
        }
    }
}

/// The scheduler may be left half changed, so the pool builds nothing more.
#[test]
fn a_panic_with_the_scheduler_locked_answers_every_caller() {
    use crate::test_support::{HANG_GUARD, wait_until};
    use std::sync::mpsc;
    for kind in [Kind::Flush, Kind::Merge] {
        let e = engine(1);
        let ks = e.ks();
        let core = e.core.clone();
        let pool = core.waves.as_ref();
        let (resume, go) = mpsc::channel::<()>();
        let go = Mutex::new(go);
        pool.hooks.before.set(move |piece| {
            if piece.kind == kind {
                let _ = go.lock().unwrap().recv();
            }
            Ok(())
        });
        for n in 0..if kind == Kind::Merge { 8 } else { 2 } {
            for i in (0..4).rev() {
                ks.put(&[i], &[n]).unwrap();
            }
            if kind == Kind::Merge {
                e.flush().unwrap();
            } else {
                assert_eq!(core.freeze_if(|_| true), Some(true));
            }
        }
        let expected = ks.get(&[1]).unwrap();
        let (tx, rx) = mpsc::channel();
        let waiting = {
            let (e, ks) = (e.clone(), ks.clone());
            std::thread::spawn(move || {
                tx.send(match kind {
                    Kind::Merge => Error::from(e.wait_for_compaction().unwrap_err()).kind(),
                    _ => loop {
                        // Until the active table is full and no room is left.
                        if let Err(e) = ks.put(b"waiting", &[7; 1000]) {
                            break e.kind();
                        }
                    },
                })
                .unwrap();
            })
        };
        if kind == Kind::Flush {
            wait_until(|| core.cohorts.waits.load(Ordering::SeqCst) > 0);
        }
        pool.hooks
            .under_lock
            .once(|()| panic!("injected under the lock"));
        drop(resume);
        assert_eq!(rx.recv_timeout(HANG_GUARD), Ok(ErrorKind::Background));
        waiting.join().unwrap();
        for _ in 0..2 {
            let refused = ks.put(b"later", b"x").unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::Background);
        }
        // A new reader has nothing cached to fall back on.
        let get = |key: &[u8]| {
            e.snapshot()
                .reader()
                .get(&ks, key)
                .unwrap()
                .map(<[_]>::to_vec)
        };
        assert_eq!((get(&[1]), get(b"later")), (expected, None));
        let scratch = crate::test_support::Scratch::new("broken-pool");
        let refused = e.checkpoint_to(&scratch.0).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Background, "{refused}");
        assert_eq!(std::fs::read_dir(&scratch.0).unwrap().count(), 0);
        assert!(e.drop_keyspace("test").unwrap());
        assert_eq!(e.close().unwrap_err().kind(), ErrorKind::Background);
    }
}

#[test]
fn a_panicking_large_write_leaves_its_turn_to_the_next() {
    let e = limited_engine(32 << 20);
    let core = e.core.clone();
    let writer = std::thread::spawn(move || {
        let _turn = core.large_write(usize::MAX).unwrap();
        panic!("injected in a large write");
    });
    assert!(writer.join().is_err());
    e.ks().put(b"k", &[1; 1 << 20]).unwrap();
    assert_eq!(e.ks().get(b"k").unwrap().unwrap().len(), 1 << 20);
}

#[test]
fn a_writer_restarts_a_refused_flush_without_spending_a_sequence() {
    let e = engine(1);
    let ks = e.ks();
    let pool = e.core.waves.as_ref();
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    pool.hooks.before.set(move |_| {
        if calls.fetch_add(1, Ordering::Relaxed) == 0 {
            return Err(CompactionError::Stale);
        }
        Ok(())
    });
    ks.put(b"k", b"v").unwrap();
    assert!(matches!(e.flush(), Err(BackgroundError::Failed(_))));
    assert_eq!(attempts.load(Ordering::Relaxed), 1);
    let refused = ks.put(b"next", b"lost").unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Background);
    assert_eq!(ks.get(b"next").unwrap(), None);
    assert_eq!(ks.put_seq(b"next", b"ok").unwrap(), 2);
    e.flush().unwrap();
    assert!(pool.status().running);
    assert_eq!(ks.get(b"k").unwrap().unwrap(), b"v");
    assert_eq!(ks.get(b"next").unwrap().unwrap(), b"ok");
    e.close().unwrap();
}

#[test]
fn a_damaged_fold_reports_corruption_to_the_next_writer() {
    let e = engine(1);
    let ks = e.ks();
    for value in [1, 2] {
        let mut batch = WriteBatch::new();
        for i in 0..128u8 {
            batch.put(&ks, &[i], &[value; 1500]);
        }
        e.ingest_sorted(&batch).unwrap();
        if value == 1 {
            e.damage_largest_run(&ks);
        }
    }
    let err = e.wait_for_compaction().unwrap_err();
    assert_eq!(Error::from(err).kind(), ErrorKind::Corruption);
    assert_eq!(
        ks.put(b"next", b"lost").unwrap_err().kind(),
        ErrorKind::Corruption
    );
    assert_eq!(e.core.current_seq(), 2);
}

#[test]
fn shutdown_joins_a_claimed_piece_and_wakes_writers_before_it_finishes() {
    use crate::test_support::wait_until;
    use std::sync::mpsc;
    for kind in [Kind::Flush, Kind::Merge, Kind::Gather, Kind::Fold] {
        for close in [true, false] {
            let e = engine(1);
            let core = e.core.clone();
            let ks = e.ks();
            let pool = core.waves.as_ref();
            let (entered, here) = mpsc::channel();
            let (resume, go) = mpsc::channel();
            let go = Mutex::new(go);
            pool.hooks.before.set(move |piece| {
                if piece.kind == kind {
                    entered.send(()).unwrap();
                    go.lock().unwrap().recv().unwrap();
                }
                Ok(())
            });
            match kind {
                Kind::Flush => {
                    for n in 0..2 {
                        ks.put(b"k", &[n]).unwrap();
                        assert_eq!(core.freeze_if(|_| true), Some(true));
                    }
                    assert!(!core.cohorts.has_room());
                }
                Kind::Merge | Kind::Gather => {
                    for n in 0..if kind == Kind::Merge { 8 } else { 1 } {
                        for i in (0..4).rev() {
                            ks.put(&[i], &[n]).unwrap();
                        }
                        e.flush().unwrap();
                    }
                    if kind == Kind::Gather {
                        pool.quiet_now();
                    }
                }
                Kind::Fold => {
                    for n in 0..2 {
                        let mut batch = WriteBatch::new();
                        for i in 0..128 {
                            batch.put(&ks, &[i], &[n; 1500]);
                        }
                        e.ingest_sorted(&batch).unwrap();
                    }
                    pool.quiet_now();
                }
            }
            here.recv().unwrap();
            let blocked = if close && kind == Kind::Flush {
                ks.put(b"active", &[1; 6000]).unwrap();
                let writer = ks.clone();
                let seq = core.current_seq();
                let task = std::thread::spawn(move || writer.put(b"next", &[2; 4000]));
                wait_until(|| core.cohorts.waits.load(Ordering::SeqCst) != 0);
                Some((task, seq))
            } else {
                None
            };
            drop(ks);
            let shutdown = std::thread::spawn(move || {
                if close {
                    e.close().unwrap();
                } else {
                    drop(e);
                }
            });
            wait_until(|| pool.state.lock().unwrap().stop);
            if let Some((writer, seq)) = blocked {
                assert_eq!(
                    writer.join().unwrap().unwrap_err().kind(),
                    ErrorKind::Stopped
                );
                assert_eq!(core.current_seq(), seq);
            }
            assert!(!shutdown.is_finished());
            resume.send(()).unwrap();
            shutdown.join().unwrap();
            assert_eq!(Arc::strong_count(&core), 1);
        }
    }
}

#[test]
fn a_writer_waiting_on_a_gather_resumes_on_progress_drop_failure_or_close() {
    use crate::test_support::{Scratch, wait_until};
    use std::sync::mpsc;

    #[derive(Clone, Copy)]
    enum Event {
        Progress,
        Drop,
        Failure,
        Close,
    }
    for event in [Event::Progress, Event::Drop, Event::Failure, Event::Close] {
        let dir = Scratch::new("waiting-gather");
        let options = Options {
            memtable_size: 8192,
            background_threads: 1,
            compression: Compression::Uncompressed,
            ..Options::default()
        };
        let e = Engine::open(&dir.0, options).unwrap();
        let ks = e.keyspace("rows").unwrap();
        let pool = e.core.waves.as_ref();
        pool.freeze_time();
        let mut map = Map::new();
        // Hold the first wave until waiting files reach the ceiling.
        ks.put(b"z", b"high").unwrap();
        map.insert(b"z".to_vec(), b"high".to_vec());
        e.flush().unwrap();
        pool.lock().planner.set_hold_gather(ks.id(), true);
        let (entered, here) = mpsc::channel();
        let (resume, go) = mpsc::channel();
        let go = Mutex::new(go);
        pool.hooks.before.set(move |piece| {
            if piece.kind == Kind::Gather {
                entered.send(piece).unwrap();
                if go.lock().unwrap().recv().unwrap() {
                    return Err(CompactionError::Stale);
                }
            }
            Ok(())
        });
        for &key in b"cba" {
            ks.put(&[key], &[key; 6000]).unwrap();
            map.insert(vec![key], vec![key; 6000]);
            e.flush().unwrap();
        }
        let first = here.recv().unwrap();
        assert_eq!(first.of, 2);
        for &key in b"de" {
            ks.put(&[key], &[key]).unwrap();
            map.insert(vec![key], vec![key]);
            assert_eq!(e.core.freeze_if(|_| true), Some(true));
        }
        assert_eq!(pool.pacing.load(Ordering::Acquire), first.job);
        // One request larger than the initial share gets through.
        ks.put(b"f", &[1; 3000]).unwrap();
        map.insert(b"f".to_vec(), vec![1; 3000]);
        let seq = e.core.current_seq();
        let issued = pool.lock().issued;
        let writer = ks.clone();
        let task = std::thread::spawn(move || writer.put(b"c", b"new"));
        wait_until(|| pool.lock().issued > issued);
        assert_eq!(e.core.current_seq(), seq);
        match event {
            Event::Progress => {
                // Fill the remaining grants with contenders. The first
                // waiter keeps its place even if others wake first.
                let mut others = Vec::new();
                for key in 0..63u8 {
                    let writer = ks.clone();
                    let issued = pool.lock().issued;
                    others.push(std::thread::spawn(move || writer.put(&[key], &[key])));
                    wait_until(|| pool.lock().issued > issued);
                    map.insert(vec![key], vec![key]);
                }
                resume.send(false).unwrap();
                assert_eq!(here.recv().unwrap().index, 1);
                task.join().unwrap().unwrap();
                map.insert(b"c".to_vec(), b"new".to_vec());
                pool.hooks.before.clear();
                resume.send(false).unwrap();
                for writer in others {
                    writer.join().unwrap().unwrap();
                }
            }
            Event::Drop => {
                // The claimed piece cannot finish until the writer returns.
                assert!(e.drop_keyspace("rows").unwrap());
                assert_eq!(pool.pacing.load(Ordering::Acquire), 0);
                assert_eq!(
                    task.join().unwrap().unwrap_err().kind(),
                    ErrorKind::KeyspaceDropped
                );
                assert_eq!(e.core.current_seq(), seq);
                map.clear();
                pool.hooks.before.clear();
                resume.send(false).unwrap();
            }
            Event::Failure => {
                pool.hooks.before.clear();
                resume.send(true).unwrap();
                assert_eq!(
                    task.join().unwrap().unwrap_err().kind(),
                    ErrorKind::Background
                );
            }
            Event::Close => {
                e.checkpoint().unwrap();
                let close = e.clone();
                let shutdown = std::thread::spawn(move || close.close());
                assert_eq!(task.join().unwrap().unwrap_err().kind(), ErrorKind::Stopped);
                pool.hooks.before.clear();
                resume.send(false).unwrap();
                shutdown.join().unwrap().unwrap();
            }
        }
        if !matches!(event, Event::Close) {
            e.flush().unwrap();
            e.checkpoint().unwrap();
        }
        drop(ks);
        e.close().unwrap();
        let opened = Engine::open(&dir.0, options).unwrap();
        check(
            &mut opened.reader(),
            &opened.keyspace("rows").unwrap(),
            &map,
        );
        opened.close().unwrap();
    }
}

#[test]
fn deleted_high_keys_prevent_an_ordered_extension() {
    let e = engine(2);
    let ks = e.keyspace("above").unwrap();
    ks.delete(b"z").unwrap();
    e.flush().unwrap();
    ks.put(b"a", b"valid").unwrap();
    e.flush().unwrap();
    let pool = e.core.waves.as_ref();
    assert_eq!(
        pool.state.lock().unwrap().spaces[&ks.id()].high.as_deref(),
        Some(&b"z"[..])
    );
    e.wait_for_compaction().unwrap();
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"valid");
    assert_eq!(ks.get(b"z").unwrap(), None);
    e.close().unwrap();
}

#[cfg(feature = "diagnostics")]
#[test]
fn diagnostics_settled_reads_share_no_writes_after_warmup() {
    let e = engine(2);
    let a = e.keyspace("a").unwrap();
    let b = e.keyspace("b").unwrap();
    a.put(b"k", b"value").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let mut reader = e.reader();
    let mut probe = || {
        assert_eq!(reader.get(&a, b"k").unwrap(), Some(&b"value"[..]));
        assert!(reader.get(&b, b"k").unwrap().is_none());
        assert!(reader.range(&a, ..).next().unwrap().is_some());
        assert!(reader.prefix(&b, b"k").next().unwrap().is_none());
    };
    probe();
    let before = shared_writes::this_thread();
    for _ in 0..100 {
        probe();
    }
    assert_eq!(
        shared_writes::this_thread() - before,
        shared_writes::SharedWrites::default()
    );
}

/// A new reader, which has every source still to find, reads while the
/// scheduler's lock and the engine's state lock are held.
#[test]
fn reads_take_neither_the_scheduler_lock_nor_the_state_lock() {
    let e = engine(2);
    let ks = e.keyspace("a").unwrap();
    ks.put(b"run", b"1").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    for table in [false, true] {
        if table {
            ks.put(b"table", b"2").unwrap();
        }
        let writers = e.core.lock_writers();
        let shared = e.core.write_shared();
        let scheduler = e.core.waves.as_ref().state.lock().unwrap();
        let (done, read) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut reader = e.reader();
                let hit = reader.get(&ks, b"run").unwrap().is_some();
                let keys: &[&[u8]] = &[b"run", b"table", b"run"];
                let values = reader.multi_get(&ks, keys).unwrap();
                assert_eq!(values[0], Some(b"1".as_slice()));
                assert_eq!(values[1], table.then_some(b"2".as_slice()));
                assert_eq!(values[2], values[0]);
                drop(values);
                let mut scan = reader.range(&ks, ..);
                let mut rows = 0;
                while scan.next().unwrap().is_some() {
                    rows += 1;
                }
                done.send((hit, rows)).unwrap();
            });
            let seen = read.recv_timeout(crate::test_support::HANG_GUARD);
            drop(scheduler);
            drop(shared);
            drop(writers);
            assert_eq!(seen, Ok((true, 1 + usize::from(table))));
        });
    }
}

#[test]
fn scans_keep_their_cut_and_idle_point_pins_expire_on_publication() {
    let e = engine(2);
    let a = e.keyspace("a").unwrap();
    a.put(b"k", b"one").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let old = Arc::downgrade(&e.core.waves.as_ref().picture(a.id()).unwrap());
    let mut idle = e.reader();
    let mut reader = e.reader();
    assert_eq!(idle.get(&a, b"k").unwrap(), Some(&b"one"[..]));
    let mut scan = reader.range(&a, ..);
    a.delete(b"k").unwrap();
    let pause = e.core.waves.hooks.pause_flushes();
    assert_eq!(e.core.freeze_if(|_| true), Some(true));
    let deleted = e.snapshot();
    assert!(idle.get(&a, b"k").unwrap().is_none());
    assert!(deleted.reader().range(&a, ..).next().unwrap().is_none());
    a.put(b"k", b"two").unwrap();
    assert_eq!(idle.get(&a, b"k").unwrap(), Some(&b"two"[..]));
    drop(pause);
    e.flush().unwrap();
    assert!(deleted.reader().get(&a, b"k").unwrap().is_none());
    drop(deleted);
    let mut latest = e.reader().unpooled();
    assert_eq!(latest.get(&a, b"k").unwrap(), Some(&b"two"[..]));
    assert_eq!(latest.counters().blocks_loaded, 1);
    drop(latest);
    assert_eq!(scan.next().unwrap().unwrap().1, b"one");
    drop(scan);
    assert_eq!(reader.get(&a, b"k").unwrap(), Some(&b"two"[..]));
    crate::test_support::wait_until(|| old.upgrade().is_none());
    assert_eq!(idle.get(&a, b"k").unwrap(), Some(&b"two"[..]));
    e.drop_keyspace("a").unwrap();
    assert_eq!(
        idle.get(&a, b"k").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(
        reader.range(&a, ..).next().unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
}

#[test]
fn consecutive_scans_follow_an_active_tail_and_keep_frozen_cuts() {
    use crate::test_support::Rng;
    let e = engine(2);
    let ks = e.keyspace("tail").unwrap();
    let other = e.keyspace("other").unwrap();
    ks.put(b"a", b"old").unwrap();
    other.put(b"a", b"other").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let mut reader = e.reader();
    let mut map = Map::from([(b"a".to_vec(), b"old".to_vec())]);
    let mut rng = Rng(460);
    for round in 0..60 {
        let k = vec![b'a' + rng.below(12) as u8];
        if rng.below(4) == 0 {
            ks.delete(&k).unwrap();
            map.remove(&k);
        } else {
            ks.put(&k, &[round]).unwrap();
            map.insert(k, vec![round]);
        }
        let mut scan = reader.range(&ks, ..);
        if round % 7 == 0 {
            e.flush().unwrap();
        }
        for (key, value) in &map {
            assert_eq!(scan.next().unwrap(), Some((&key[..], &value[..])));
        }
        assert_eq!(scan.next().unwrap(), None);
        drop(scan);
        assert_eq!(
            reader.range(&other, ..).next().unwrap().unwrap().1,
            b"other"
        );
        let lo = vec![b'a' + rng.below(6) as u8];
        let hi = vec![b'g' + rng.below(6) as u8];
        {
            let mut range = reader.range(&ks, lo.clone()..hi.clone());
            for (key, value) in map.range(lo..hi) {
                assert_eq!(range.next().unwrap(), Some((&key[..], &value[..])));
            }
            assert_eq!(range.next().unwrap(), None);
        }
        for _ in 0..2 {
            let mut scan = reader.prefix(&ks, b"");
            for (key, value) in &map {
                assert_eq!(scan.next().unwrap(), Some((&key[..], &value[..])));
            }
            assert_eq!(scan.next().unwrap(), None);
        }
    }
    e.drop_keyspace("tail").unwrap();
    assert_eq!(
        reader.range(&ks, ..).next().unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    e.clone().close().unwrap();
    assert_eq!(
        reader.range(&other, ..).next().unwrap_err().kind(),
        ErrorKind::Stopped
    );
}

#[cfg(feature = "diagnostics")]
#[test]
fn diagnostics_unchanged_tail_scans_reuse_their_table_and_picture_pins() {
    let e = engine(2);
    let ks = e.keyspace("tail").unwrap();
    ks.put(b"a", b"old").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    ks.put(b"b", b"new").unwrap();
    let mut reader = e.reader();
    let mut probe = || {
        let mut scan = reader.range(&ks, ..);
        assert_eq!(scan.next().unwrap().unwrap().1, b"old");
        assert_eq!(scan.next().unwrap().unwrap().1, b"new");
    };
    probe();
    let before = shared_writes::this_thread();
    for _ in 0..100 {
        probe();
    }
    // The only shared writes are two borrows of the open page per scan,
    // one to seek and one to copy the row. Re-pinning would add global work.
    assert_eq!(
        shared_writes::this_thread() - before,
        shared_writes::SharedWrites {
            global: 0,
            striped: 2 * 100
        }
    );
}

#[test]
fn a_disordered_start_joins_the_wave_while_appends_pack_directly() {
    // Inspect the just-published file before this worker can gather it.
    let e = engine(1);
    let flush = |space: &Keyspace, waiting: bool| {
        let id = space.id();
        let core = e.core.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        e.core.hooks.after_flush_publish.once(move |()| {
            let picture = core.waves.as_ref().picture(id).unwrap();
            tx.send(picture.waiting_rows() > 0).unwrap();
        });
        assert!(e.flush().unwrap().held_bytes > 0);
        assert_eq!(rx.recv().unwrap(), waiting);
    };
    let random = e.keyspace("random").unwrap();
    let ordered = e.keyspace("ordered").unwrap();
    for i in (0..64u8).rev() {
        random.put(&[i], &[i]).unwrap();
    }
    flush(&random, true);
    for i in 0..64u8 {
        ordered.put(&[i], &[i]).unwrap();
    }
    flush(&ordered, false);
    for i in 0..64u8 {
        random.put(&[i], &[i + 1]).unwrap();
    }
    flush(&random, true);
    e.wait_for_compaction().unwrap();
    for i in 0..64u8 {
        assert_eq!(random.get(&[i]).unwrap(), Some(vec![i + 1]));
        assert_eq!(ordered.get(&[i]).unwrap(), Some(vec![i]));
    }
}

#[test]
fn a_single_piece_gather_invalidates_readers_once() {
    let e = engine(2);
    let ks = e.keyspace("changes").unwrap();
    ks.put(b"z", b"first").unwrap();
    e.flush().unwrap();
    let before = e.core.dir_version();
    ks.put(b"a", b"second").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    // The freeze, its publication, one gather and one fold of two equally
    // sized stripes.
    assert_eq!(e.core.dir_version() - before, 4);
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"second");
    assert_eq!(ks.get(b"z").unwrap().unwrap(), b"first");
}

#[test]
fn ordered_deletions_above_the_watermark_need_no_packed_file() {
    let e = engine(2);
    let a = e.keyspace("a").unwrap();
    let b = e.keyspace("b").unwrap();
    a.put(b"a", b"value").unwrap();
    e.flush().unwrap();
    let before = e.engine_stats().run_bytes;
    assert!(before > 0);
    for key in [b"b", b"c", b"d"] {
        a.delete(key).unwrap();
        b.delete(key).unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    assert_eq!(e.engine_stats().run_bytes, before);
    assert_eq!(a.get(b"a").unwrap(), Some(b"value".to_vec()));
    for key in [b"b", b"c", b"d"] {
        assert_eq!(a.get(key).unwrap(), None);
        assert_eq!(b.get(key).unwrap(), None);
    }
}

#[test]
fn bottom_stripes_omit_key_filters() {
    let e = engine(2);
    let ordered = e.keyspace("ordered").unwrap();
    let random = e.keyspace("random").unwrap();
    for i in 0..64u8 {
        ordered.put(&[i], &[i; 64]).unwrap();
    }
    for i in (0..64u8).rev() {
        random.put(&[i], &[i; 64]).unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let pool = e.core.waves.as_ref();
    for ks in [&ordered, &random] {
        let pic = pool.picture(ks.id()).unwrap();
        assert_eq!(pic.filtered_files(), vec![(true, 0)]);
    }
    e.close().unwrap();

    let limit = 32 << 20;
    let e = limited_engine(limit);
    for count in [1_000u32, 10_000] {
        let mut builder = packed(&e.core, None, false, crate::PrefixFilter::None);
        for i in 0..count {
            builder.add(&i.to_be_bytes(), Value::Tombstone).unwrap();
        }
        let run = builder.finish();
        assert_eq!(run.filter().is_some(), count == 1_000);
        assert!(run.filter_build_bytes() + run.filter_bytes() <= filter_workspace(limit));
        for i in 0..count {
            assert!(!run.excludes(&i.to_be_bytes(), &mut None));
        }
    }
    e.close().unwrap();
}

#[test]
fn packed_block_dictionary_trains_on_keys_and_refreshes_ordered_stripe() {
    let options = Options {
        memtable_size: 1 << 20,
        background_threads: 2,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    let ks = e.keyspace("views").unwrap();
    // Key-heavy records (keys composed of distinct random vocabulary tokens
    // and 4-byte values) where values alone cannot train a useful dictionary.
    let vocab: Vec<String> = (0..256u64)
        .map(|w| {
            let mut r = crate::test_support::Rng(w + 1);
            (0..4).map(|_| format!("{:016x}", r.next())).collect()
        })
        .collect();
    let mut rng = crate::test_support::Rng(7);
    let mut sample_key = Vec::new();
    for i in 0..32_000u32 {
        let key = format!(
            "{:08x}/{}/{}/{}",
            rng.next() as u32,
            vocab[rng.below(vocab.len())],
            vocab[rng.below(vocab.len())],
            vocab[rng.below(vocab.len())],
        );
        if i == 0 {
            sample_key = key.as_bytes().to_vec();
        }
        ks.put(key.as_bytes(), &i.to_be_bytes()).unwrap();
    }
    e.flush().unwrap();
    e.core.waves.tidy(&e.core);
    let pool = e.core.waves.as_ref();
    let active = e.core.read_shared().keyspaces[&ks.id()]
        .dictionaries
        .active()
        .expect("key-heavy records should adopt a packed-block dictionary");
    let pic = pool.picture(ks.id()).unwrap();
    assert!(
        pic.stale_dict_stripes(&crate::run::Dictionaries::single(Some(active.clone())))
            .iter()
            .all(|&(_, stale)| stale == 0),
        "files written before adoption should be refreshed with the new dictionary"
    );
    assert_eq!(
        ks.get(&sample_key).unwrap(),
        Some(0u32.to_be_bytes().to_vec())
    );
    drop(ks);
    let dir = crate::test_support::Scratch::new("bounded-dictionary");
    e.checkpoint_to(&dir.0).unwrap();
    e.close().unwrap();

    // A bounded open inspects compressed frame headers before decoding.
    let limited = Options {
        memory_limit: Some(64 << 20),
        ..options
    };
    let (core, _) = checkpoint::recover(&dir.0, &limited).unwrap().unwrap();
    let reopened = Engine::start(core, &limited, None, None).unwrap();
    let views = reopened.existing_keyspace("views").unwrap().unwrap();
    assert_eq!(
        views.get(&sample_key).unwrap(),
        Some(0u32.to_be_bytes().to_vec())
    );

    // A dictionary can also arrive between two intervals of a fold. The
    // last one is built with it, but the first is stale and is rewritten.
    let e = engine(1);
    e.core.waves.freeze_time();
    let ks = e.ks();
    let context = e.core.read_shared().keyspaces[&ks.id()]
        .dictionaries
        .clone();
    let expected = crate::run::Dictionaries::single(Some(active.clone()));
    e.core.hooks.after_build.once(move |piece| {
        assert_eq!(piece.kind, Kind::Fold);
        assert!(piece.of > 1);
        context.install_for_test(active);
    });
    for value in [1, 2] {
        let mut batch = WriteBatch::new();
        for i in 0..128u8 {
            batch.put(&ks, &[i], &[value; 1500]);
        }
        e.ingest_sorted(&batch).unwrap();
    }
    e.core.waves.tidy(&e.core);
    let picture = e.core.waves.picture(ks.id()).unwrap();
    let stripes = picture.stale_dict_stripes(&expected);
    assert!(matches!(stripes.as_slice(), [(_, 0)]), "{stripes:?}");
}

#[test]
fn kept_tombstones_in_upper_stripe_count_as_dead_and_fold_to_bottom() {
    let options = Options {
        memtable_size: 4 << 10,
        background_threads: 2,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    let ks = e.keyspace("tombstones").unwrap();
    // Create a small bottom stripe first.
    for i in 0..32u32 {
        ks.put(&i.to_be_bytes(), &[b'a'; 64]).unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    // Write and delete many keys overlapping the bottom stripe's range so the
    // second wave keeps tombstones before folding to the bottom.
    for i in 0..2048u32 {
        let k = [0u8, 0, (i >> 8) as u8, i as u8];
        if i >= 32 {
            ks.delete(&k).unwrap();
        }
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let pic = e.core.waves.as_ref().picture(ks.id()).unwrap();
    assert_eq!(pic.filtered_files(), vec![(true, 0)]);
    let mut reader = e.reader();
    let mut count = 0;
    let mut scan = reader.prefix(&ks, b"");
    while scan.next().unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 32);
    drop(scan);
    drop(reader);
    e.close().unwrap();
}

#[test]
fn settling_does_not_advance_the_quiet_fold_deadline() {
    for limit in [None, Some(32 << 20)] {
        check_quiet_fold(limit);
    }
}

fn check_quiet_fold(memory_limit: Option<usize>) {
    let options = Options {
        memory_limit,
        memtable_size: 1 << 20,
        background_threads: 2,
        compression: crate::Compression::Uncompressed,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    let ks = e.keyspace("timed").unwrap();
    let id = ks.id();
    let pool = e.core.waves.as_ref();
    for i in 0..512u32 {
        ks.put(&i.to_be_bytes(), &[0; 128]).unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let key = 1u32.to_be_bytes();
    let old = e.snapshot();
    for value in [1, 2] {
        ks.put(&key, &[value]).unwrap();
        e.flush().unwrap();
        e.wait_for_compaction().unwrap();
    }
    let deadline = || pool.state.lock().unwrap().spaces[&id].tidy.unwrap().0;
    let first = deadline();
    assert!(!pool.status().busy);
    assert_eq!(pool.pending_folds(), 1);
    assert_eq!(e.engine_stats().waiting_files, 0);
    assert!(e.engine_stats().max_stripes > 1);
    let files = pool.picture(id).unwrap().filtered_files();
    assert_eq!(files[0], (true, 0));
    assert!(files[1..].iter().all(|&(_, count)| count > 0));
    e.wait_for_compaction().unwrap();
    assert_eq!(deadline(), first);
    ks.put(&key, &[3]).unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let at = deadline();
    {
        let mut state = pool.state.lock().unwrap();
        assert_eq!(state.tidies.len(), 1);
        state.quiet(Some(at - Duration::from_nanos(1)), false);
        assert!(state.planner.idle());
        state.quiet(Some(at), false);
        assert!(!state.planner.idle());
        assert!(state.tidies.is_empty());
    }
    e.wait_for_compaction().unwrap();
    assert_eq!(pool.picture(id).unwrap().depth(), 1);
    assert!(!pool.status().busy);
    assert_eq!(pool.pending_folds(), 0);
    assert!(pool.status().passes > 0);
    assert_eq!(
        old.reader().get(&ks, &key).unwrap(),
        Some([0; 128].as_slice())
    );
    assert_eq!(ks.get(&key).unwrap().unwrap(), [3]);
    {
        let shared = e.core.read_shared();
        let mut state = pool.state.lock().unwrap();
        let start = Instant::now();
        let live = &shared.keyspaces[&id];
        state.writing(&e.core, id, live, start, Writers::Light);
        state.quiet(Some(start + SILENCE), true);
        let deadline = start + 2 * SILENCE + TAIL_PERIOD;
        assert_eq!(state.earliest_deadline(), Some(deadline));
        state.quiet(Some(deadline), true);
        assert!(state.deadlines.is_empty());
        state.writing(&e.core, id, live, start, Writers::Light);
        state.quiet(Some(start + SILENCE), false);
        assert!(state.deadlines.is_empty());
        state.writing(&e.core, id, live, start, Writers::Light);
        state.quiet(None, false);
        assert!(state.deadlines.is_empty());
    }
    e.close().unwrap();
}

#[test]
fn quiet_active_tail_flushes_and_settles_after_silence() {
    {
        let options = Options {
            memtable_size: 32 << 10,
            background_threads: 2,
            ..Options::default()
        };
        let mut core = Core::new(&options);
        core.waves.as_mut().tail_period = Duration::from_millis(25);
        let e = Engine::start(core, &options, None, None).unwrap();
        let ks = e.keyspace("quiet").unwrap();
        // Cross 1/8 of the 32 KiB budget with single-key puts without filling the table.
        for i in 0..80u32 {
            ks.put(&i.to_be_bytes(), &[b'q'; 100]).unwrap();
        }
        let stats = e.engine_stats();
        assert!(stats.active.charged >= e.core.quiet_tail_min());
        crate::test_support::wait_until(|| {
            let s = e.engine_stats();
            s.active.charged == 0 && s.memtable_bytes == 0
        });
        for i in 0..80u32 {
            assert_eq!(ks.get(&i.to_be_bytes()).unwrap(), Some(vec![b'q'; 100]));
        }
        e.close().unwrap();
    }
}

#[test]
fn low_rate_trickle_flushes_at_tail_floor_without_silence() {
    let options = Options {
        memtable_size: 64 << 10,
        background_threads: 2,
        ..Options::default()
    };
    let mut core = Core::new(&options);
    core.waves.as_mut().tail_period = Duration::from_millis(40);
    let e = Engine::start(core, &options, None, None).unwrap();
    let ks = e.keyspace("trickle").unwrap();
    // Cross the 8 KiB tail floor, then trickle tiny writes so the store is
    // never silent; the trickle rule must flush before reaching 64 KiB.
    for i in 0..100u32 {
        ks.put(&i.to_be_bytes(), &[b't'; 100]).unwrap();
    }
    let before_flushes = e.core.read_shared().flushes;
    let mut tick = 0u32;
    crate::test_support::wait_until(|| {
        ks.put(b"tick", &tick.to_be_bytes()).unwrap();
        tick += 1;
        std::thread::sleep(Duration::from_millis(5));
        e.core.read_shared().flushes > before_flushes
    });
    assert!(
        e.engine_stats().active.charged < options.memtable_size / 2,
        "trickle must flush well below the full memtable budget"
    );
    assert_eq!(ks.get(&0u32.to_be_bytes()).unwrap(), Some(vec![b't'; 100]));
    e.close().unwrap();
}

#[test]
fn streaming_flush_drops_empty_space_tombstones_and_preserves_multi_space_rows() {
    let options = Options {
        memtable_size: 32 << 10,
        background_threads: 2,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    let deletes_only = e.keyspace("deletes_only").unwrap();
    let ordered = e.keyspace("ordered").unwrap();
    let random = e.keyspace("random").unwrap();

    // Cohort 0: tombstones only in deletes_only, ascending keys in ordered,
    // descending/unordered keys + tombstones in random.
    for i in 0..500u32 {
        let k = i.wrapping_mul(2654435761).to_be_bytes();
        deletes_only.delete(&k).unwrap();
    }
    for i in 0..100u32 {
        ordered.put(&i.to_be_bytes(), &[b'o'; 64]).unwrap();
    }
    for i in (0..100u32).rev() {
        random.put(&i.to_be_bytes(), &[b'r'; 64]).unwrap();
    }
    random.delete(&50u32.to_be_bytes()).unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();

    assert_eq!(deletes_only.stats().unwrap().stored_bytes, 0);
    assert!(
        e.core.read_shared().keyspaces[&deletes_only.id()]
            .dictionaries
            .active()
            .is_none()
    );
    assert_eq!(random.get(&50u32.to_be_bytes()).unwrap(), None);
    assert_eq!(
        random.get(&49u32.to_be_bytes()).unwrap(),
        Some(vec![b'r'; 64])
    );

    // Cohort 1: deletes in random must still hide keys written in cohort 0.
    for i in 0..50u32 {
        random.delete(&i.to_be_bytes()).unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();

    for i in 0..100u32 {
        let expected = (i > 50).then(|| vec![b'r'; 64]);
        assert_eq!(random.get(&i.to_be_bytes()).unwrap(), expected);
        assert_eq!(ordered.get(&i.to_be_bytes()).unwrap(), Some(vec![b'o'; 64]));
    }
    e.close().unwrap();
}

#[test]
#[cfg(feature = "diagnostics")]
fn diagnostics_waiting_and_packed_files_account_for_their_storage_and_work() {
    let e = engine(1);
    let ks = e
        .keyspace_with(
            "groups",
            crate::KeyspaceOptions::default().prefix_filter(crate::PrefixFilter::Prefix(1)),
        )
        .unwrap();
    for i in (0..64u8).rev() {
        ks.put(&[i / 32, i], b"location").unwrap();
    }
    // A delayed observer must still see the waiting file even when
    // the idle deadline would already allow its gather to complete.
    let (resume, paused) = std::sync::mpsc::channel::<()>();
    let paused = Mutex::new(paused);
    let pool = e.core.waves.as_ref();
    pool.hooks.before.set(move |piece| {
        if piece.kind == Kind::Gather {
            let _ = paused.lock().unwrap().recv();
        }
        Ok(())
    });
    let flush = e.flush().unwrap();
    let waiting = diagnostics::stripes(&e);
    assert_eq!(waiting[0].records, 64);
    assert!(waiting[0].filters > 0 && waiting[0].prefix_filters > 0);
    assert_eq!(flush.held_bytes, e.engine_stats().held_bytes);
    assert!(pool.status().busy);
    let mut r = e.reader();
    assert!(r.get(&ks, &[1, 48]).unwrap().is_some());
    assert!(r.counters().filter_probes > 0);
    assert_eq!(r.counters().blocks_loaded, 1);
    pool.hooks.before.clear();
    drop(resume);
    e.wait_for_compaction().unwrap();
    let stripes = diagnostics::stripes(&e);
    let bottom = stripes.last().unwrap();
    assert_eq!(bottom.records, 64);
    assert!(bottom.blocks > 0 && bottom.prefix_filters > 0);
    let stats = e.engine_stats();
    assert_eq!(stats.build_output_bytes, 0);
    assert_eq!(stats.filter_bytes, bottom.prefix_filters);
    assert_eq!(stats.index_bytes, bottom.index);
    assert_eq!(
        diagnostics::streaming_shape(&e).stored_bytes,
        stats.run_bytes
    );
    assert_eq!(diagnostics::run_stripes(&e).1.len(), stats.runs);
    let status = e.background_status();
    assert_eq!(status.input_bytes, flush.run_bytes as u64);
    assert_eq!(status.output_bytes, stats.run_bytes as u64);
    let work = diagnostics::work(&e);
    assert!(work[0].raw_out > 0 && work[9].raw_in > 0 && work[9].raw_out > 0);

    // Even a group with one repeating value must leave a short first
    // read bounded, both in the calibration block and in later blocks.
    let mut builder = packed(&e.core, None, true, crate::PrefixFilter::Prefix(1));
    for i in 0..2048u32 {
        builder
            .add(&i.to_be_bytes(), Value::Bytes(&[0; 128]))
            .unwrap();
    }
    let run = builder.finish();
    assert!(run.largest_block() <= 24 * e.core.target_block_compressed);
}

#[test]
fn a_pinned_budget_parks_rewrites_but_releases_the_frozen_queue() {
    let options = Options {
        background_threads: 2,
        memory_limit: Some(32 << 20),
        memtable_size: 1 << 20,
        ..Options::default()
    };
    let core = Core::new(&options);
    let engine = Engine::start(core, &options, None, None).unwrap();
    let ks = engine.keyspace("test").unwrap();
    for i in (0..100u32).rev() {
        ks.put(&i.to_be_bytes(), &[1; 256]).unwrap();
    }
    let ledger = engine.core.chunks.ledger();
    let pin = ledger.charge(Account::Retained, (31 << 20) - ledger.used());
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let pool = engine.core.waves.as_ref();
    assert!(pool.state.lock().unwrap().parked());
    assert!(pool.status().busy);
    assert!(!pool.eager(&engine.core).unwrap());
    let scratch = crate::test_support::Scratch::new("parked-wave");
    let (core, _) = checkpoint_round_trip(&engine, &options, &scratch.0);
    assert_eq!(
        core.waves.as_ref().picture(ks.id()).unwrap().waiting_rows(),
        1
    );
    assert!(pool.state.lock().unwrap().parked());
    let recovered = Engine::start(core, &options, None, None).unwrap();
    assert_eq!(
        recovered.ks().get(&0u32.to_be_bytes()).unwrap(),
        Some(vec![1; 256])
    );
    recovered.wait_for_compaction().unwrap();
    assert_eq!(ks.get(&0u32.to_be_bytes()).unwrap(), Some(vec![1; 256]));
    drop(pin);
    engine.wait_for_compaction().unwrap();
    assert!(!pool.state.lock().unwrap().parked());
    assert_eq!(pool.picture(ks.id()).unwrap().waiting_rows(), 0);
}

#[test]
fn a_sleeping_worker_keeps_the_time_for_a_busy_one() {
    let e = engine(2);
    let pool = e.core.waves.as_ref();
    let (resume, go) = std::sync::mpsc::channel::<()>();
    let go = Mutex::new(go);
    pool.hooks.before.set(move |piece| {
        if piece.kind == Kind::Gather {
            let _ = go.lock().unwrap().recv();
        }
        Ok(())
    });
    for name in ["a", "b"] {
        let ks = e.keyspace(name).unwrap();
        for i in (0..4).rev() {
            ks.put(&[i], b"v").unwrap();
        }
        e.flush().unwrap();
    }
    // `a` falls silent first and keeps a worker busy. That one was asleep
    // until then to notice, and `b` still has its silence to come.
    crate::test_support::wait_until(|| pool.state.lock().unwrap().deadlines.is_empty());
    drop(resume);
    e.wait_for_compaction().unwrap();
}

#[test]
fn quiet_keyspaces_retry_short_trials_once_after_other_writers_pause() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        background_threads: 1,
        ..Options::default()
    })
    .unwrap();
    let core = &engine.core;
    let pool = &core.waves;
    pool.freeze_time();
    let spaces = [engine.ks(), engine.keyspace("second").unwrap()];
    let mut rows = WriteBatch::new();
    let mut rng = crate::test_support::Rng(77);
    for space in &spaces {
        for i in 0..2048u32 {
            let bytes: Vec<_> = (0..1024).map(|_| rng.next() as u8).collect();
            rows.put(space, &i.to_be_bytes(), &bytes);
        }
    }
    engine.ingest_sorted(&rows).unwrap();
    pool.tidy(core);

    // While another keyspace is writing, leave room for blocks alone.
    let writer = engine.keyspace("writing").unwrap();
    let ledger = core.chunks.ledger();
    let budget = pool.budget.unwrap();
    let count = || core.resources.dictionary_trainings.load(Ordering::Relaxed);
    let before = count();
    let pin = {
        let shared = core.read_shared();
        let mut s = pool.lock();
        let id = writer.id();
        s.writing(
            core,
            id,
            &shared.keyspaces[&id],
            Instant::now(),
            Writers::Light,
        );
        for space in &spaces {
            let id = space.id();
            s.spaces[&id].context.state.lock().unwrap().trained = None;
            s.train_check.insert(id);
        }
        let room = budget.training_reserve + dictionaries::FIRST_ROOM - (512 << 10);
        ledger.charge(Account::Retained, budget.usable - ledger.used() - room)
    };
    pool.work.notify_one();
    crate::test_support::wait_until(|| pool.lock().is_idle());
    assert_eq!(count(), before + 2);
    assert_eq!(pool.lock().deferred.len(), 2);
    drop(pin);
    pool.tidy(core);
    assert_eq!(count(), before + 4);
    assert!(pool.lock().deferred.is_empty());
    pool.tidy(core);
    assert_eq!(count(), before + 4);
}

#[test]
fn dictionary_training_waits_for_writer_room_beside_a_flush() {
    for (limit, writers) in [(64 << 20, 8 << 20), (1 << 30, 64 << 20)] {
        let core = Core::new(&Options {
            memory_limit: Some(limit),
            ..Options::default()
        });
        let pool = &core.waves;
        let budget = pool.budget.unwrap();
        let mut state = pool.lock();
        state.train_check.insert(1);
        state.reserved = budget.slot;
        let needed = state.reserved + dictionaries::FIRST_ROOM + budget.slot + writers;
        let ledger = core.chunks.ledger();
        let _pin = ledger.charge(Account::Retained, budget.usable - ledger.used() - needed);
        let last_byte = ledger.charge(Account::Retained, 1);
        let mut scratch = catalog::Scratch::default();
        assert!(pool.choose(&core, &mut state, &mut scratch).is_none());
        drop(last_byte);
        assert!(matches!(
            pool.choose(&core, &mut state, &mut scratch),
            Some(Task::Train(1))
        ));
    }
}

#[test]
fn dictionary_training_leaves_room_for_claimed_flush_slices() {
    use crate::test_support::{HANG_GUARD, wait_until};
    use std::sync::mpsc;

    let limit = 64 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        memtable_size: 1 << 20,
        background_threads: 4,
        ..Options::default()
    })
    .unwrap();
    let core = &engine.core;
    let pool = &core.waves;
    pool.freeze_time();
    let budget = pool.budget.unwrap();
    let ledger = core.chunks.ledger();
    let data = engine.ks();
    let mut batch = WriteBatch::new();
    let mut rng = crate::test_support::Rng(77);
    for i in 0..2048u32 {
        let bytes: Vec<_> = (0..1024).map(|_| rng.next() as u8).collect();
        batch.put(&data, &i.to_be_bytes(), &bytes);
    }
    engine.ingest_sorted(&batch).unwrap();
    pool.settle(core).unwrap();
    let context = pool.lock().spaces[&data.id()].context.clone();
    assert!(context.state.lock().unwrap().trained.is_some());

    // Let slice zero install the cuts. Three siblings have reserved their
    // slots but have yet to charge any output or workspace.
    let (entered, here) = mpsc::channel();
    let (resume, wait) = mpsc::channel::<()>();
    let wait = Mutex::new(wait);
    pool.hooks.before.set(move |piece| {
        if piece.kind == Kind::Flush && piece.index != 0 {
            entered.send(()).unwrap();
            let _ = wait.lock().unwrap().recv();
        }
        Ok(())
    });
    let other = engine.keyspace("other").unwrap();
    other.put(b"k", &vec![0; 224 << 10]).unwrap();
    assert_eq!(core.freeze_if(|_| true), Some(true));
    for _ in 0..3 {
        here.recv_timeout(HANG_GUARD).unwrap();
    }
    wait_until(|| pool.lock().reserved == 3 * budget.slot);
    // Leave room for the trainer and writers once the siblings finish.
    let left = dictionaries::FIRST_ROOM + budget.training_reserve + crate::chunk::CHUNK_BYTES;
    assert!(left >= 4 * budget.slot);
    assert!(left - 3 * budget.slot < dictionaries::FIRST_ROOM);
    let _pin = ledger.charge(Account::Retained, budget.usable - ledger.used() - left);
    let (waiting, observed) = mpsc::channel();
    pool.hooks
        .on_training_wait
        .once(move |()| waiting.send(()).unwrap());
    let trainer = core.hooks.before_dictionary.stop();
    context.state.lock().unwrap().trained = None;
    pool.lock().train_check.insert(data.id());
    pool.work.notify_one();
    observed.recv_timeout(HANG_GUARD).unwrap();
    assert!(context.state.lock().unwrap().trained.is_none());
    drop(resume);
    trainer.reached();
    assert_eq!(pool.lock().reserved, budget.slot);

    // Only one slot now fits. Writers must be able to flush repeatedly
    // while the trainer still holds that slot.
    pool.hooks.before.clear();
    let target = budget.usable - 2 * budget.slot + crate::chunk::CHUNK_BYTES;
    let _pressure = ledger.charge(Account::Retained, target - ledger.used());
    let free = budget.usable - ledger.used();
    assert!((budget.slot..2 * budget.slot).contains(&free));
    let before = engine.engine_stats().flushes;
    std::thread::scope(|scope| {
        let (done, flushed) = mpsc::channel();
        let (other, engine) = (&other, &engine);
        scope.spawn(move || {
            for i in 0..4 {
                other.put(&[i], b"next").unwrap();
                engine.flush().unwrap();
            }
            done.send(()).unwrap();
        });
        flushed.recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(engine.engine_stats().flushes, before + 4);
        assert!(pool.lock().training);
        trainer.release();
    });
    pool.settle(core).unwrap();
    assert!(context.state.lock().unwrap().trained.is_some());
    assert!(context.active().is_none());
}

#[test]
fn parked_workers_still_keep_the_time() {
    use crate::test_support::wait_until;
    let e = limited_engine(32 << 20);
    let (a, b) = (e.keyspace("a").unwrap(), e.keyspace("b").unwrap());
    let pool = e.core.waves.as_ref();
    for i in (0..4).rev() {
        a.put(&[i], b"a").unwrap();
    }
    e.flush().unwrap();
    for i in (0..4).rev() {
        b.put(&[i], b"b").unwrap();
    }
    // The worker lets go of its workspace after the flush has returned.
    wait_until(|| pool.state.lock().unwrap().reserved == 0);
    let ledger = e.core.chunks.ledger();
    let _pin = ledger.charge(Account::Retained, (31 << 20) - ledger.used());
    pool.quiet_now();
    e.flush().unwrap();
    // The gather of `a` has no room. The silence of `b` is noticed even so.
    wait_until(|| pool.state.lock().unwrap().parked());
    wait_until(|| pool.state.lock().unwrap().deadlines.is_empty());
}

fn limited_engine(limit: usize) -> Engine {
    let options = Options {
        memory_limit: Some(limit),
        compression: Compression::Uncompressed,
        background_threads: 2,
        ..Options::default()
    };
    let core = Core::new(&options);
    Engine::start(core, &options, None, None).unwrap()
}

#[test]
fn a_full_store_refuses_atomically_and_a_dropped_space_releases_only_unpinned_data() {
    let limit = 32 << 20;
    let e = limited_engine(limit);
    let a = e.keyspace("a").unwrap();
    let b = e.keyspace("b").unwrap();
    let value = vec![42; 32 << 10];
    let mut end = 0u32;
    loop {
        if let Err(error) = a.put(&end.to_be_bytes(), &value) {
            assert_eq!(error.kind(), ErrorKind::MemoryLimit);
            break;
        }
        end += 1;
        assert!(end < 1024);
    }
    assert!(end > 512);
    let seq = e.core.current_seq();
    let mut batch = WriteBatch::new();
    batch.delete(&a, &0u32.to_be_bytes());
    batch.put(&b, b"extra", &value);
    assert_eq!(e.write(&batch).unwrap_err().kind(), ErrorKind::MemoryLimit);
    assert_eq!(e.core.current_seq(), seq);
    assert_eq!(b.get(b"extra").unwrap(), None);
    let snap = e.snapshot();
    a.delete(&0u32.to_be_bytes()).unwrap();
    assert_eq!(a.get(&0u32.to_be_bytes()).unwrap(), None);
    assert!(e.drop_keyspace("a").unwrap());
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    assert_eq!(
        b.put(b"x", &vec![0; 8 << 20]).unwrap_err().kind(),
        ErrorKind::MemoryLimit
    );
    assert_eq!(
        snap.reader().get(&a, &0u32.to_be_bytes()).unwrap(),
        Some(&value[..])
    );
    assert_eq!(snap.reader().get(&a, &end.to_be_bytes()).unwrap(), None);
    drop(snap);
    b.put(b"x", &vec![0; 8 << 20]).unwrap();
    assert!(e.stats().memory_used < limit);
}

#[test]
fn deletes_reopen_a_full_store_while_readers_and_writers_share_it() {
    let limit = 32 << 20;
    let e = limited_engine(limit);
    let budget = e.core.waves.as_ref().budget.unwrap();
    assert_eq!(budget.cache / (32 << 10), 32);
    assert!(budget.slot >= 2 * budget.piece + budget.cache + crate::chunk::CHUNK_BYTES);
    let k = e.keyspace("rows").unwrap();
    let value = vec![19; 32 << 10];
    let mut count = 0u32;
    while k.put(&count.to_be_bytes(), &value).is_ok() {
        count += 1;
        assert!(count < 1024);
    }
    assert!(count > 512);
    let barrier = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        for lane in 0..2 {
            let (keyspace, start) = (&k, &barrier);
            scope.spawn(move || {
                start.wait();
                for i in (lane..count / 2).step_by(2) {
                    keyspace.delete(&i.to_be_bytes()).unwrap();
                }
            });
        }
        barrier.wait();
        let mut reader = e.reader();
        for i in count / 2..count {
            assert_eq!(reader.get(&k, &i.to_be_bytes()).unwrap(), Some(&value[..]));
        }
    });
    // Trigger relief without forcing a manual flush or compaction.
    k.put(b"extra", &vec![1; 1 << 20]).unwrap();
    for i in 0..count / 2 {
        assert_eq!(k.get(&i.to_be_bytes()).unwrap(), None);
    }
    assert!(e.stats().memory_used <= limit);
    let peak = e.core.chunks.ledger().peak_used.load(Ordering::SeqCst);
    assert!(peak <= limit + limit / 20, "charged {peak} bytes");
}

/// Inspect recovery before a worker can replace even one interval.
fn checkpoint_round_trip(e: &Engine, options: &Options, dir: &std::path::Path) -> (Core, u64) {
    let blocks = || e.core.chunks.counters().blocks_compressed;
    let before = blocks();
    let report = e.checkpoint_to(dir).unwrap();
    assert_eq!(blocks(), before);
    let (core, _) = checkpoint::recover(dir, options).unwrap().unwrap();
    assert_eq!(core.chunks.counters().blocks_compressed, 0);
    let saved = core
        .checkpoint_into(dir, checkpoint::Metadata::New(b"same"))
        .unwrap();
    assert_eq!(saved.runs_written, 0);
    assert_eq!(saved.runs_reused, report.runs_written);
    assert!(saved.bytes_reused > 0);
    (core, report.last_seq)
}

#[test]
fn recovery_resumes_the_remaining_gather_and_fold_intervals() {
    for kind in [Kind::Gather, Kind::Fold] {
        let e = engine(1);
        let ks = e.ks();
        let mut model = Map::new();
        if kind == Kind::Gather {
            for n in 0..14u8 {
                for i in 0..4u8 {
                    let k = vec![0, i, n];
                    let v = vec![n; 1500];
                    ks.put(&k, &v).unwrap();
                    model.insert(k, v);
                }
                e.flush().unwrap();
            }
        } else {
            for v in [1, 2] {
                let mut batch = WriteBatch::new();
                for i in 0..128u8 {
                    batch.put(&ks, &[i], &[v; 1500]);
                    model.insert(vec![i], vec![v; 1500]);
                }
                e.ingest_sorted(&batch).unwrap();
            }
        }
        let pool = e.core.waves.as_ref();
        pool.hooks.before.set(move |piece| {
            if piece.kind == kind && piece.index == 1 {
                Err(CompactionError::Stale)
            } else {
                Ok(())
            }
        });
        assert!(
            e.wait_for_compaction().is_err(),
            "{kind:?} needs a second interval"
        );
        let snap = e.snapshot();
        let scratch = crate::test_support::Scratch::new("unfinished-wave");
        let options = Options {
            background_threads: 2,
            memtable_size: 8 << 10,
            ..Options::default()
        };
        let (core, seq) = checkpoint_round_trip(&e, &options, &scratch.0);
        let resumed = core.waves.as_ref();
        resumed.hooks.before.set(move |p| {
            assert!(p.kind != kind || p.index > 0, "repeated completed interval");
            Ok(())
        });
        let recovered = Engine::start(core, &options, None, None).unwrap();
        let space = recovered.ks();
        check(&mut recovered.reader(), &space, &model);
        recovered.wait_for_compaction().unwrap();
        check(&mut recovered.reader(), &space, &model);
        assert_eq!(space.put_seq(b"new", b"after"), Ok(seq + 1));
        check(&mut snap.reader(), &ks, &model);
    }
}

/// Writes the same few keys again and again, until a job over them is divided.
/// The last write opens the merge, and the next settling the gather or the
/// fold.
fn few_large_keys(e: &Engine, kind: Kind, keys: u8, bottom: bool, model: &mut Map) {
    let ks = e.ks();
    for version in 0..8 + u8::from(!bottom) - u8::from(kind == Kind::Gather) {
        let value = vec![version; 7000 / usize::from(keys)];
        model.extend((0..keys).map(|key| (vec![0, key], value.clone())));
        let put = |key| ks.put(&[0, key], &value).unwrap();
        if kind == Kind::Fold {
            let mut batch = WriteBatch::new();
            (0..keys).for_each(|key| batch.put(&ks, &[0, key], &value));
            e.ingest_sorted(&batch).unwrap();
            continue;
        }
        // Keys that ascend in an empty store go straight to a stripe, below
        // all that is gathered later.
        if version == 0 && !bottom {
            (0..keys).for_each(put);
        } else {
            (0..keys).rev().for_each(put);
        }
        e.flush().unwrap();
    }
}

/// Publishes the intervals of a job one by one, beginning with each in turn
/// and going on in a random order. Before each, and after the last, the store
/// must reopen from a checkpoint.
fn reopen_between_intervals(kind: Kind) {
    use crate::test_support::{HANG_GUARD, Rng, Scratch, wait_until};
    use std::collections::BTreeSet;
    use std::sync::mpsc;
    let mut rng = Rng(5);
    let mut stepped = BTreeSet::new();
    for first in 0..4 {
        let mut model = Map::new();
        // A large pool cuts jobs into smaller intervals.
        let e = engine(64);
        let ks = e.ks();
        let pool = e.core.waves.as_ref();
        // Every interval of a divided job waits to be published.
        let (tx, built) = mpsc::channel();
        let settled = tx.clone();
        e.core.hooks.after_build.set(move |piece| {
            let (publish, turn) = mpsc::channel::<()>();
            if piece.of > 1 && tx.send(Some((piece, publish))).is_ok() {
                let _ = turn.recv();
            }
        });
        // Two keys in a file offer no place to cut it.
        let keys = 3 + rng.below(2) as u8;
        few_large_keys(&e, kind, keys, rng.below(2) == 0, &mut model);
        let scratch = Scratch::new("intervals");
        let options = Options {
            background_threads: 2,
            memtable_size: 8 << 10,
            ..Options::default()
        };
        let reopen = |model: &Map| {
            e.checkpoint_to(&scratch.0).unwrap();
            let recovered = Engine::open(&scratch.0, options).unwrap();
            let space = recovered.ks();
            check(&mut recovered.reader(), &space, model);
            recovered.wait_for_compaction().unwrap();
            check(&mut recovered.reader(), &space, model);
        };
        std::thread::scope(|scope| {
            // A failed check drops these first, which lets the workers go on.
            let built = built;
            let mut held = Vec::new();
            if kind == Kind::Merge {
                held.extend(built.recv_timeout(HANG_GUARD).unwrap());
            }
            scope.spawn(|| {
                e.wait_for_compaction().unwrap();
                let _ = settled.send(None);
            });
            while let Some(step) = built.recv_timeout(HANG_GUARD).unwrap() {
                held.push(step);
                let (job, of) = (held[0].0.job, held[0].0.of as usize);
                if held.iter().filter(|(p, _)| p.job == job).count() < of {
                    continue;
                }
                stepped.insert(held[0].0.kind);
                held.sort_by_key(|(p, _)| (p.job != job, p.index));
                for left in (1..=of).rev() {
                    reopen(&model);
                    let at = if left == of {
                        first % of
                    } else {
                        rng.below(left)
                    };
                    let (piece, publish) = held.remove(at);
                    publish.send(()).unwrap();
                    wait_until(|| {
                        let s = pool.state.lock().unwrap();
                        s.spaces[&ks.id()].catalog.take(piece).is_err()
                    });
                }
                reopen(&model);
            }
        });
        check(&mut e.reader(), &ks, &model);
    }
    assert_eq!(stepped, BTreeSet::from([kind]));
}

#[test]
fn a_store_reopens_between_any_two_intervals_of_a_merge_over_few_keys() {
    reopen_between_intervals(Kind::Merge);
}

#[test]
fn a_store_reopens_between_any_two_intervals_of_a_gather_over_few_keys() {
    reopen_between_intervals(Kind::Gather);
}

#[test]
fn a_store_reopens_between_any_two_intervals_of_a_fold_over_few_keys() {
    reopen_between_intervals(Kind::Fold);
}

#[test]
fn sorted_ingests_borrow_the_keys_and_extend_one_packed_stripe() {
    let e = engine(1);
    let ks = e.ks();
    let pool = e.core.waves.as_ref();
    let before = e.snapshot();
    for turn in 0..3u32 {
        let mut batch = WriteBatch::new();
        for i in 0..256u32 {
            batch.put(&ks, &(turn * 256 + i).to_be_bytes(), &[42; 256]);
        }
        let building = e.clone();
        e.core.hooks.after_ingest_build.once(move |()| {
            assert_eq!(
                building.engine_stats().build_workspace_bytes,
                crate::run::builder_workspace(crate::run::TARGET_BLOCK_COMPRESSED)
            );
        });
        e.write(&batch).unwrap();
        let picture = pool.picture(ks.id()).unwrap();
        assert_eq!(picture.depth(), 1);
        assert_eq!(picture.waiting_rows(), 0);
        assert_eq!(
            picture.packed_runs().iter().map(Run::len).sum::<usize>(),
            (turn as usize + 1) * 256
        );
    }
    let blocks = || e.core.chunks.counters().blocks_compressed;
    let built = blocks();
    assert_ne!(built, 0);
    e.wait_for_compaction().unwrap();
    assert_eq!(blocks(), built);
    assert_eq!(before.reader().get(&ks, &0u32.to_be_bytes()).unwrap(), None);
    assert_eq!(ks.get(&767u32.to_be_bytes()).unwrap(), Some(vec![42; 256]));
}

#[test]
fn refusing_a_bulk_build_releases_all_its_unpublished_runs() {
    let limit = 8 << 20;
    let e = limited_engine(limit);
    let ks = e.ks();
    let mut batch = WriteBatch::new();
    for i in 0..256u32 {
        batch.put(&ks, &i.to_be_bytes(), &[9; 32 << 10]);
    }
    let err = e.ingest_sorted(&batch).unwrap_err();
    assert!(matches!(err, UpdateError::MemoryLimit { .. }));
    assert_eq!(e.core.current_seq(), 0);
    assert!(ks.get(&0u32.to_be_bytes()).unwrap().is_none());
    assert_eq!(e.engine_stats().build_workspace_bytes, 0);
    let peak = e.core.chunks.ledger().peak_used.load(Ordering::SeqCst);
    assert!(peak <= limit + limit / 20, "charged {peak} bytes");
    assert_eq!(ks.put_seq(b"k", b"ok"), Ok(1));
}

#[test]
fn an_invalid_manifest_or_catalog_cannot_replace_a_recoverable_checkpoint() {
    let dir = crate::test_support::Scratch::new("catalog-before-commit");
    let e = engine(1);
    let ks = e.ks();
    ks.put(b"k", b"saved").unwrap();
    e.flush().unwrap();
    e.checkpoint_to(&dir.0).unwrap();
    ks.put(b"k", b"new").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    // A sound catalog cannot make an inconsistent manifest safe to commit.
    let id = ks.id();
    let next = e.core.read_shared().next_keyspace;
    e.core.write_shared().next_keyspace = id;
    assert!(e.checkpoint_to(&dir.0).is_err());
    e.core.write_shared().next_keyspace = next;
    drop(ks);
    // Simulate a publication that failed to raise the saved high key.
    let pool = &e.core.waves;
    let high = pool
        .state
        .lock()
        .unwrap()
        .spaces
        .get_mut(&id)
        .unwrap()
        .published_high
        .take();
    assert!(e.checkpoint_to(&dir.0).is_err());
    let recovered = Engine::open(&dir.0, Options::default()).unwrap();
    assert_eq!(recovered.ks().get(b"k").unwrap().unwrap(), b"saved");
    recovered.close().unwrap();
    pool.state
        .lock()
        .unwrap()
        .spaces
        .get_mut(&id)
        .unwrap()
        .published_high = high;
    e.checkpoint_to(&dir.0).unwrap();
    let recovered = Engine::open(&dir.0, Options::default()).unwrap();
    assert_eq!(recovered.ks().get(b"k").unwrap().unwrap(), b"new");
}

#[test]
fn a_panic_removing_a_space_signals_pool_failure_to_writers() {
    let e = engine(1);
    let ks = e.ks();
    ks.put(b"k", b"v").unwrap();
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    let pool = &e.core.waves;
    pool.hooks
        .under_lock
        .once(|()| panic!("injected during removal"));
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| pool.remove(&e.core, ks.id()))
                .join()
                .is_err()
        );
    });
    assert!(e.core.cohorts.failed());
    assert_eq!(e.core.check_writing(), Err(UpdateError::Worker));
}

#[test]
fn a_broken_pool_refuses_ingest_before_numbering_or_publication() {
    let e = engine(1);
    let ks = e.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"k", b"v");
    let core = e.core.clone();
    e.core.hooks.after_ingest_build.once(move |()| {
        // Catch publication in the interval between poisoning the pool
        // lock and telling the writers that the pool broke.
        std::thread::scope(|scope| {
            assert!(
                scope
                    .spawn(|| {
                        let _state = core.waves.lock();
                        panic!("injected under the pool lock");
                    })
                    .join()
                    .is_err()
            );
        });
    });
    assert_eq!(e.ingest_sorted(&batch), Err(UpdateError::Worker));
    assert_eq!(e.core.current_seq(), 0);
    assert_eq!(ks.get(b"k").unwrap(), None);
}

/// Fill the writer ceiling with interleaved, uncompressed stripes and a
/// fixed charge standing in for the rest of the live data. Keep writers
/// active so the only reason to fold these stripes is memory pressure.
fn full_stripes(distinct: u8) -> (Engine, crate::ledger::Charge) {
    let e = limited_engine(32 << 20);
    let ks = e.ks();
    let pool = &e.core.waves;
    pool.freeze_time();
    for wave in 0..8u8 {
        for key in (0..128u8).rev() {
            ks.put(&[key, wave % distinct], &[wave; 8192]).unwrap();
        }
        e.flush().unwrap();
        pool.lock().planner.seal_wave();
        pool.work.notify_one();
        crate::test_support::wait_until(|| pool.lock().is_idle());
    }
    assert_eq!(e.engine_stats().max_stripes, 8);
    let ledger = e.core.chunks.ledger();
    let (ceiling, _) = ledger.writer_limits();
    let live = ledger.charge(Account::Runs, ceiling - ledger.used());
    (e, live)
}

#[test]
fn a_rewrite_at_the_ceiling_waits_for_hidden_versions_to_leave() {
    let (e, _live) = full_stripes(6);
    let ks = e.ks();
    let value = vec![9; 256 << 10];
    ks.put(&[0, 0], &value).unwrap();
    assert_eq!(ks.get(&[0, 0]).unwrap(), Some(value));
    assert_eq!(ks.get(&[127, 1]).unwrap(), Some(vec![7; 8192]));
}

#[test]
fn a_full_store_of_live_stripes_refuses_a_put_but_accepts_a_delete() {
    let (e, _live) = full_stripes(8);
    let ks = e.ks();
    let err = ks.put(b"more", &vec![9; 256 << 10]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::MemoryLimit);
    assert_eq!(ks.get(b"more").unwrap(), None);
    ks.delete(&[0, 0]).unwrap();
    assert_eq!(ks.get(&[0, 0]).unwrap(), None);
}

#[test]
fn pressure_seals_waiting_rows_before_a_running_flush_can_join_them() {
    let e = limited_engine(32 << 20);
    let ks = e.ks();
    let core = &e.core;
    let pool = &core.waves;
    pool.freeze_time();
    ks.put(b"z", b"first").unwrap();
    ks.put(b"a", b"second").unwrap();
    e.flush().unwrap();
    assert_eq!(pool.lock().planner.wave_progress().0, 1);

    let flush = pool.hooks.before_flush_publish.stop();
    ks.put(b"b", b"third").unwrap();
    assert_eq!(core.freeze_if(|_| true), Some(true));
    flush.reached();
    let (waiting, observed) = std::sync::mpsc::channel();
    pool.hooks
        .on_memory_wait
        .once(move |()| waiting.send(()).unwrap());
    std::thread::scope(move |scope| {
        // A ceiling below the live data forces the writer to wait.
        let writer = scope.spawn(|| pool.relieve(core, 1, false));
        observed
            .recv_timeout(crate::test_support::HANG_GUARD)
            .unwrap();
        let tables = pool.lock().planner.wave_progress().0;
        flush.release();
        assert_eq!(tables, 0);
        assert!(writer.join().unwrap().unwrap().is_some());
    });
}
