use super::*;
use crate::test_support::HANG_GUARD;

#[test]
fn custom_routing_leaves_close_stripes_free() {
    use std::cell::RefCell;

    thread_local! {
        static ENGINE: RefCell<Option<Engine>> = const { RefCell::new(None) };
        static CALLS: RefCell<Vec<(char, bool)>> = const { RefCell::new(Vec::new()) };
    }
    fn route(key: &[u8]) -> Option<usize> {
        ENGINE.with_borrow(|engine| {
            let engine = engine.as_ref().unwrap();
            let free = engine.shared.open[open_stripe()].0.try_write().is_ok();
            CALLS.with_borrow_mut(|calls| calls.push((char::from(key[0]), free)));
        });
        Some(1)
    }

    let engine = Engine::in_memory(Options {
        partitions: Some(2),
        partition_key: PartitionKey::Custom(route),
        bulk_ingest_min: Some(1),
        ..Options::default()
    })
    .unwrap();
    ENGINE.set(Some(engine.clone()));
    let ks = engine.ks();
    let mut reader = engine.reader();
    ks.get(b"a").unwrap();
    reader.get(&ks, b"b").unwrap();
    reader.multi_get(&ks, &[b"d", b"c"]).unwrap();
    ks.put(b"e", b"value").unwrap();
    ks.delete(b"f").unwrap();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"g", b"value");
    engine.write(&batch).unwrap();
    ENGINE.take();
    let expected: Vec<_> = "abdcefg".chars().map(|key| (key, true)).collect();
    assert_eq!(CALLS.take(), expected);
}

#[test]
fn closing_or_dropping_unlocks_a_shared_file_description() {
    for close in [false, true] {
        let scratch = crate::test_support::Scratch::new("shared-lock-description");
        let engine = Engine::open(&scratch.0, Options::default()).unwrap();
        // Duplication shares the open file description, just as fork does
        // until the child closes it or executes another program.
        let inherited = engine
            .shared
            .lock
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .0
            .try_clone()
            .unwrap();
        assert_eq!(
            Engine::open(&scratch.0, Options::default())
                .unwrap_err()
                .kind(),
            ErrorKind::Locked
        );
        if close {
            engine.close().unwrap();
        } else {
            drop(engine);
        }
        let reopened = Engine::open(&scratch.0, Options::default());
        drop(inherited);
        reopened.unwrap().close().unwrap();
    }
}
use std::sync::mpsc;

#[test]
fn multi_get_resolves_keys_before_entering_the_reader_gate() {
    struct ClosingKey<'a> {
        bytes: &'a [u8],
        entered: mpsc::Sender<()>,
        closed: mpsc::Receiver<()>,
    }
    impl AsRef<[u8]> for ClosingKey<'_> {
        fn as_ref(&self) -> &[u8] {
            self.entered.send(()).unwrap();
            self.closed
                .recv_timeout(HANG_GUARD)
                .expect("close must not deadlock on multi_get key resolution");
            self.bytes
        }
    }

    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("test").unwrap();
    ks.put(b"k", b"v").unwrap();

    let (entered_tx, entered_rx) = mpsc::channel();
    let (closed_tx, closed_rx) = mpsc::channel();
    let closer_engine = engine.clone();
    let closer = std::thread::spawn(move || {
        entered_rx
            .recv_timeout(HANG_GUARD)
            .expect("multi_get should invoke AsRef before entering the reader gate");
        closer_engine.close().unwrap();
        closed_tx.send(()).unwrap();
    });

    let keys = [ClosingKey {
        bytes: b"k",
        entered: entered_tx,
        closed: closed_rx,
    }];
    let mut reader = engine.reader();
    let err = reader.multi_get(&ks, &keys).unwrap_err();
    drop(keys);
    assert_eq!(err.kind(), ErrorKind::Stopped);
    closer.join().unwrap();
}

#[test]
fn rejected_multi_get_skips_key_conversion() {
    struct PanicKey;
    impl AsRef<[u8]> for PanicKey {
        fn as_ref(&self) -> &[u8] {
            panic!("key conversion should not run for a rejected multi_get");
        }
    }

    let engine = Engine::in_memory(Options::default()).unwrap();
    let other = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("test").unwrap();
    let foreign = other.keyspace("test").unwrap();
    let snap = engine.snapshot();
    engine.drop_keyspace("test").unwrap();
    let after_drop = engine.snapshot();
    let later_ks = engine.keyspace("later").unwrap();

    let mut reader = engine.reader();
    assert_eq!(
        reader.multi_get(&foreign, &[PanicKey]).unwrap_err().kind(),
        ErrorKind::UnknownKeyspace
    );

    let mut snap_reader = snap.reader();
    assert_eq!(
        snap_reader
            .multi_get(&foreign, &[PanicKey])
            .unwrap_err()
            .kind(),
        ErrorKind::UnknownKeyspace
    );
    assert_eq!(
        snap_reader.multi_get(&later_ks, &[PanicKey]).unwrap().len(),
        1
    );

    let mut dropped_reader = after_drop.reader();
    assert_eq!(
        dropped_reader
            .multi_get(&ks, &[PanicKey])
            .unwrap_err()
            .kind(),
        ErrorKind::KeyspaceDropped
    );

    drop(reader);
    engine.clone().close().unwrap();
    let mut closed_reader = engine.reader();
    assert_eq!(
        closed_reader
            .multi_get(&foreign, &[PanicKey])
            .unwrap_err()
            .kind(),
        ErrorKind::Stopped
    );
}

#[test]
fn close_drains_a_bulk_build_outside_the_partition_locks() {
    let engine = Engine::in_memory(Options {
        bulk_ingest_min: Some(1),
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"k", b"v");
    let (built, ready) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    engine.core.hooks.after_ingest_build.once(move |()| {
        built.send(open_stripe()).unwrap();
        resume.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
    });

    std::thread::scope(|scope| {
        let writer = scope.spawn(|| engine.write(&batch));
        let stripe = ready.recv_timeout(HANG_GUARD).unwrap();
        engine
            .clone()
            .close_with(|i| {
                if i == stripe {
                    // A partition drain alone would let close pass this writer.
                    assert!(engine.core.partition_at(0).state.try_write().is_ok());
                    assert!(matches!(
                        engine.shared.open[i].0.try_write(),
                        Err(std::sync::TryLockError::WouldBlock)
                    ));
                    release.send(()).unwrap();
                }
            })
            .unwrap();
        assert_eq!(
            writer.join().unwrap().unwrap_err().kind(),
            ErrorKind::Stopped
        );
    });
    assert_eq!(engine.snapshot().reader().get(&ks, b"k").unwrap(), None);
}

/// Close takes every open stripe in order before exposing `Stopped`,
/// so calls meanwhile block rather than fail; a second close meanwhile
/// returns only once the workers have stopped and the lock is released.
#[test]
fn concurrent_closes_hold_every_stripe_then_wait_for_workers_and_the_lock() {
    let dir = std::env::temp_dir().join(format!(
        "tessera-concurrent-close-{:032x}",
        checkpoint::new_run_id()
    ));
    let engine = Engine::open(&dir, Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"k", b"v").unwrap();
    drop(ks);

    let (flush_started_tx, flush_started_rx) = mpsc::channel();
    let (release_flush_tx, release_flush_rx) = mpsc::channel();
    let release_flush_rx = Mutex::new(release_flush_rx);
    engine.core.hooks.before_flush_build.once(move |()| {
        flush_started_tx.send(()).unwrap();
        let _ = release_flush_rx.lock().unwrap().recv();
    });
    {
        let mut parts = engine.core.write_all_partitions();
        engine.core.freeze_cohort(&mut parts, false);
    }
    flush_started_rx.recv().unwrap();

    let (c1_at_stripe1_tx, c1_at_stripe1_rx) = mpsc::channel();
    let (c1_resume_tx, c1_resume_rx) = mpsc::channel();
    let (c2_started_tx, c2_started_rx) = mpsc::channel();
    let (c2_at_last_tx, c2_at_last_rx) = mpsc::channel();
    let (c2_returned_tx, c2_returned_rx) = mpsc::channel();

    let first = engine.clone();
    let second = engine.clone();
    let reopen_dir = dir.clone();

    let (returned_early, first_result, second_result) = std::thread::scope(|scope| {
        let first_handle = scope.spawn(move || {
            first.close_with(|stripe| {
                if stripe == 1 {
                    c1_at_stripe1_tx.send(()).unwrap();
                    c1_resume_rx.recv().unwrap();
                }
            })
        });
        c1_at_stripe1_rx.recv().unwrap();
        // Stripe 0 is held exclusively and the later ones are still open.
        assert!(matches!(
            engine.shared.open[0].0.try_read(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        assert!(*engine.shared.open[OPEN_STRIPES - 1].0.try_read().unwrap());
        assert!(!engine.shared.is_closed());

        let second_handle = scope.spawn(move || {
            second.close_with(|stripe| {
                if stripe == 0 {
                    c2_started_tx.send(()).unwrap();
                } else if stripe == OPEN_STRIPES - 1 {
                    c2_at_last_tx.send(()).unwrap();
                }
            })?;
            let _ = c2_returned_tx.send(());
            let reopened = Engine::open(&reopen_dir, Options::default())?;
            reopened.close()
        });

        c2_started_rx.recv().unwrap();
        c1_resume_tx.send(()).unwrap();
        c2_at_last_rx.recv().unwrap();
        drop(engine.shared.open[0].0.read().unwrap());
        let returned_early = c2_returned_rx.try_recv().is_ok();
        release_flush_tx.send(()).unwrap();

        (
            returned_early,
            first_handle.join().unwrap(),
            second_handle.join().unwrap(),
        )
    });

    assert!(engine.shared.is_closed());
    for stripe in engine.shared.open.iter() {
        assert!(!*stripe.0.read().unwrap());
    }
    assert_eq!(
        engine.shared.enter().unwrap_err().kind(),
        ErrorKind::Stopped
    );
    drop(engine);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        !returned_early,
        "second close returned before workers stopped and lock was released"
    );
    first_result.unwrap();
    second_result.unwrap();
}
