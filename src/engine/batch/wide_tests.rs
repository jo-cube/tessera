use super::*;
use crate::test_support::HANG_GUARD;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

fn setup() -> (Engine, Keyspace, Vec<Vec<u8>>) {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        // Limited catalog writes run alone and do not form helper groups.
        memory_limit: (!crate::engine::waves::enabled()).then_some(64 << 20),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let keys = partition_keys(&ks);
    (engine, ks, keys)
}

fn partition_keys(ks: &Keyspace) -> Vec<Vec<u8>> {
    let mut keys = BTreeMap::new();
    for i in 0..1000u32 {
        let key = i.to_le_bytes().to_vec();
        keys.entry(ks.partition_of(&key)).or_insert(key);
        if keys.len() == 4 {
            break;
        }
    }
    assert_eq!(keys.len(), 4);
    keys.into_values().collect()
}

fn batch(ks: &Keyspace, keys: &[Vec<u8>], value: u8) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for round in 0..16 {
        for key in keys {
            batch.put(ks, key, &[value, round]);
        }
    }
    batch
}

// Keep the first writer outside the locks until the chosen followers
// are queued. The first group of followers is therefore deterministic.
fn pause(
    engine: &Engine,
    f: impl Fn(Event) + Send + Sync + 'static,
) -> (Receiver<Event>, Sender<()>) {
    let (events, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let once = AtomicBool::new(true);
    *engine.core.wide.hook.lock().unwrap() = Some(Arc::new(move |e| match e {
        Event::Leading if once.swap(false, Ordering::Relaxed) => {
            events.send(e).unwrap();
            wait.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        Event::Queued => events.send(e).unwrap(),
        _ => f(e),
    }));
    (rx, release)
}

fn expect(rx: &Receiver<Event>, event: Event) {
    assert_eq!(rx.recv_timeout(HANG_GUARD).unwrap(), event);
}

/// While a batch is in some of its partitions and not yet in others, every
/// read answers without waiting, as if the batch did not exist; once the
/// write returns, every read sees all of it.
#[test]
fn reads_beside_a_half_written_batch_neither_wait_nor_see_it() {
    let options = Options {
        partitions: Some(4),
        background_threads: 2,
        ..Options::default()
    };
    let mut core = Core::new(&options);
    core.enable_waves();
    let engine = Engine::start(core, &options, None, None).unwrap();
    let ks = engine.ks();
    let keys = partition_keys(&ks);
    // One key is in a run, the others are in the active tables.
    ks.put(&keys[1], b"packed").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let mut old = BTreeMap::from([(keys[1].clone(), b"packed".to_vec())]);
    for key in [&keys[0], &keys[2], &keys[3]] {
        ks.put(key, b"active").unwrap();
        old.insert(key.clone(), b"active".to_vec());
    }
    let new: BTreeMap<_, _> = keys.iter().map(|key| (key.clone(), vec![2, 15])).collect();
    let check = |expected: &BTreeMap<Vec<u8>, Vec<u8>>| {
        for key in &keys {
            assert_eq!(ks.get(key).unwrap().as_ref(), expected.get(key));
        }
        let snapshot = engine.snapshot();
        let (mut latest, mut pinned) = (engine.reader(), snapshot.reader());
        for reader in [&mut latest, &mut pinned] {
            let mut scan = reader.range(&ks, ..);
            for (key, value) in expected {
                let found = scan.next().unwrap().unwrap();
                assert_eq!((found.0, found.1), (&key[..], &value[..]));
            }
            assert!(scan.next().unwrap().is_none());
        }
        drop((latest, pinned));
        snapshot
    };

    let update = batch(&ks, &keys, 2);
    let (events, seen) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    let first = AtomicBool::new(true);
    *engine.core.wide.hook.lock().unwrap() = Some(Arc::new(move |event| {
        if event == Event::Between && first.swap(false, Ordering::Relaxed) {
            events.send(event).unwrap();
            let _ = go.lock().unwrap().recv();
        }
    }));
    let before = thread::scope(|s| {
        let release = resume;
        let writer = s.spawn(|| engine.write(&update).unwrap());
        assert_eq!(seen.recv().unwrap(), Event::Between);
        // This thread is the only one that can let the writer go on.
        let before = check(&old);
        release.send(()).unwrap();
        writer.join().unwrap();
        before
    });
    check(&new);
    let mut reader = before.reader();
    for (key, value) in &old {
        assert_eq!(reader.get(&ks, key).unwrap(), Some(&value[..]));
    }
}

#[test]
fn leveled_wide_only_pre_group_point_hits_can_pass_a_partial_insert() {
    let (engine, ks, keys) = setup();
    engine.write(&batch(&ks, &keys, 1)).unwrap();
    let update = batch(&ks, &keys, 2);
    let dir = std::env::temp_dir().join(format!("wide-{}", checkpoint::new_run_id()));
    let (events, seen) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    let first = AtomicBool::new(true);
    let notify = events.clone();
    *engine.core.wide.hook.lock().unwrap() = Some(Arc::new(move |event| match event {
        Event::Between if first.swap(false, Ordering::Relaxed) => {
            notify.send(Some(event)).unwrap();
            let _ = go.lock().unwrap().recv();
        }
        Event::ReadBlocked => notify.send(Some(event)).unwrap(),
        _ => {}
    }));
    thread::scope(|s| {
        let release = resume;
        let writer = s.spawn(|| engine.write(&update).unwrap());
        let next = || seen.recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(next(), Some(Event::Between));
        // The first job has returned its mutex, but the second has not begun.
        let old = s.spawn(|| {
            let result = ks.get(&keys[1]).unwrap();
            events.send(None).unwrap();
            result
        });
        assert_eq!(next(), None);
        assert_eq!(old.join().unwrap(), Some(vec![1, 15]));

        let point = s.spawn(|| {
            let result = ks.get(&keys[0]).unwrap();
            events.send(None).unwrap();
            result
        });
        assert_eq!(next(), Some(Event::ReadBlocked));
        let multi = s.spawn(|| {
            let mut r = engine.reader();
            let values = r.multi_get(&ks, &keys).unwrap();
            for i in 0..keys.len() {
                assert_eq!(values[i], Some([2, 15].as_slice()));
            }
        });
        let scan = s.spawn(|| {
            let mut r = engine.reader();
            let mut scan = r.range(&ks, ..);
            for _ in &keys {
                assert_eq!(scan.next().unwrap().unwrap().1, &[2, 15]);
            }
        });
        let snapshot = s.spawn(|| engine.snapshot());
        for _ in 0..3 {
            assert_eq!(next(), Some(Event::ReadBlocked));
        }
        let checkpoint = s.spawn(|| engine.checkpoint_to(&dir).unwrap());
        let rotate = s.spawn(|| engine.core.rotate_all(None, 0, true));
        crate::test_support::wait_until(|| {
            engine
                .core
                .partition_at(0)
                .waiting_writers
                .load(Ordering::Acquire)
                == 2
        });
        release.send(()).unwrap();
        assert_eq!(point.join().unwrap(), Some(vec![2, 15]));
        assert_eq!(ks.get(&keys[1]).unwrap(), Some(vec![2, 15]));
        writer.join().unwrap();
        multi.join().unwrap();
        scan.join().unwrap();
        let view = snapshot.join().unwrap();
        for key in &keys {
            assert_eq!(
                view.reader().get(&ks, key).unwrap(),
                Some([2, 15].as_slice())
            );
        }
        checkpoint.join().unwrap();
        rotate.join().unwrap();
    });
    *engine.core.wide.hook.lock().unwrap() = None;
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    for key in &keys {
        assert_eq!(ks.get(key).unwrap(), Some(vec![2, 15]));
        assert_eq!(recovered.ks().get(key).unwrap(), Some(vec![2, 15]));
    }
    recovered.close().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn wide_snapshot_cannot_cut_a_helper_group() {
    let (engine, ks, keys) = setup();
    let (leader, follower) = (batch(&ks, &keys, 1), batch(&ks, &keys, 2));
    engine.write(&leader).unwrap();
    let before = engine.snapshot();
    let (inserted, arrived) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    let once = AtomicBool::new(true);
    let (rx, release) = pause(&engine, move |e| {
        if e == Event::Published || (e == Event::Inserted && once.swap(false, Ordering::Relaxed)) {
            inserted.send(e).unwrap();
            go.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
    });
    thread::scope(|scope| {
        let a = scope.spawn(|| engine.write(&leader).unwrap());
        expect(&rx, Event::Leading);
        let b = scope.spawn(|| engine.write(&follower).unwrap());
        expect(&rx, Event::Queued);
        release.send(()).unwrap();
        let x = arrived.recv_timeout(HANG_GUARD).unwrap();
        let y = arrived.recv_timeout(HANG_GUARD).unwrap();
        assert_ne!(x, y);
        let (started, ready) = mpsc::channel();
        let shared = &engine;
        let snap = scope.spawn(move || {
            started.send(()).unwrap();
            shared.snapshot()
        });
        ready.recv_timeout(HANG_GUARD).unwrap();
        for part in &engine.core.partitions {
            assert!(matches!(
                part.state.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
        let snap = if engine.core.waves.is_some() {
            // A catalog snapshot can finish before either writer commits.
            let pinned = snap.join().unwrap();
            for key in &keys {
                assert_eq!(
                    pinned.reader().get(&ks, key).unwrap(),
                    Some([1, 15].as_slice())
                );
            }
            None
        } else {
            Some(snap)
        };
        resume.send(()).unwrap();
        resume.send(()).unwrap();
        a.join().unwrap();
        b.join().unwrap();
        let after = snap.map_or_else(|| engine.snapshot(), |t| t.join().unwrap());
        for key in &keys {
            assert_eq!(
                before.reader().get(&ks, key).unwrap(),
                Some([1, 15].as_slice())
            );
            assert_eq!(
                after.reader().get(&ks, key).unwrap(),
                Some([2, 15].as_slice())
            );
        }
    });
}

#[test]
fn wide_overlapping_updates_follow_returned_ranges() {
    let (engine, ks, keys) = setup();
    let batches = [1, 2, 3].map(|v| batch(&ks, &keys, v));
    let (rx, release) = pause(&engine, |_| {});
    let first = engine.core.current_seq();
    thread::scope(|s| {
        let mut handles = Vec::new();
        for (i, b) in batches.iter().enumerate() {
            handles.push(s.spawn(|| engine.write_seq(b).unwrap()));
            expect(
                &rx,
                if i == 0 {
                    Event::Leading
                } else {
                    Event::Queued
                },
            );
        }
        release.send(()).unwrap();
        for (i, h) in handles.into_iter().enumerate() {
            assert_eq!(h.join().unwrap(), first + (i as u64 + 1) * 64);
        }
    });
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(
            engine.get_seq(key),
            Some((first + 189 + i as u64, vec![3, 15]))
        );
    }
}

#[test]
fn wide_dropped_member_consumes_no_range_or_live_update() {
    let (engine, ks, keys) = setup();
    let doomed = engine.keyspace("doomed").unwrap();
    let mut rejected = batch(&ks, &keys, 9);
    rejected.put(&doomed, b"drop", b"v");
    rejected.put(&ks, b"only-in-rejected", b"v");
    let good = batch(&ks, &keys, 1);
    let (rx, release) = pause(&engine, |_| {});
    thread::scope(|s| {
        let leader = s.spawn(|| engine.write_seq(&good));
        expect(&rx, Event::Leading);
        let bad = s.spawn(|| engine.write_seq(&rejected));
        expect(&rx, Event::Queued);
        let sibling = s.spawn(|| engine.write_seq(&good));
        expect(&rx, Event::Queued);
        engine.drop_keyspace("doomed").unwrap();
        let start = engine.core.current_seq();
        release.send(()).unwrap();
        let mut seqs = [
            leader.join().unwrap().unwrap(),
            sibling.join().unwrap().unwrap(),
        ];
        seqs.sort_unstable();
        assert_eq!(seqs, [start + 64, start + 128]);
        assert!(matches!(
            bad.join().unwrap(),
            Err(UpdateError::KeyspaceDropped)
        ));
        assert_eq!(engine.core.current_seq(), start + 128);
        assert_eq!(ks.get(b"only-in-rejected").unwrap(), None);
        assert_eq!(ks.get(&keys[0]).unwrap(), Some(vec![1, 15]));
    });
}

#[test]
fn wide_participant_panic_returns_all_claims_and_releases_queue() {
    for fault in [Event::Claimed, Event::Published] {
        let (engine, ks, keys) = setup();
        let (first, second) = (batch(&ks, &keys, 1), batch(&ks, &keys, 2));
        let (tx, claimed) = mpsc::channel();
        let claimed = Mutex::new(claimed);
        let (rx, release) = pause(&engine, move |e| {
            if e == Event::Claimed {
                tx.send(()).unwrap();
            }
            if e == Event::Published {
                claimed.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            }
            if e == fault {
                panic!("injected participant panic");
            }
        });
        thread::scope(|s| {
            let leader = s.spawn(|| engine.write(&first));
            expect(&rx, Event::Leading);
            let helper = s.spawn(|| engine.write(&second));
            expect(&rx, Event::Queued);
            release.send(()).unwrap();
            for (result, event) in [
                (leader.join(), Event::Published),
                (helper.join(), Event::Claimed),
            ] {
                if event == fault {
                    assert!(result.is_err());
                } else {
                    result.unwrap().unwrap();
                }
            }
        });
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), Some(vec![2, 15]));
        }
        *engine.core.wide.hook.lock().unwrap() = None;
        engine.write(&first).unwrap();
        assert!(!engine.core.wide.lock().busy);
    }
}

#[test]
fn wide_late_helper_joins_leaders_own_group_beside_a_snapshot() {
    let (engine, ks, keys) = setup();
    let (init, first, late_batch) = (
        batch(&ks, &keys, 1),
        batch(&ks, &keys, 2),
        batch(&ks, &keys, 3),
    );
    engine.write(&init).unwrap();
    let before = engine.snapshot();
    let (pub_tx, pub_rx) = mpsc::channel();
    let (ins_tx, ins_rx) = mpsc::channel();
    let (lgo_tx, lgo_rx) = mpsc::channel();
    let (hgo_tx, hgo_rx) = mpsc::channel();
    let lgo_rx = Mutex::new(lgo_rx);
    let hgo_rx = Mutex::new(hgo_rx);
    let pub_once = AtomicBool::new(true);
    let ins_once = AtomicBool::new(true);
    *engine.core.wide.hook.lock().unwrap() = Some(Arc::new(move |e| match e {
        Event::Published if pub_once.swap(false, Ordering::Relaxed) => {
            pub_tx.send(()).unwrap();
            lgo_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        Event::Inserted if ins_once.swap(false, Ordering::Relaxed) => {
            ins_tx.send(()).unwrap();
            hgo_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        _ => {}
    }));
    thread::scope(|scope| {
        let leader = scope.spawn(|| engine.write_seq(&first).unwrap());
        pub_rx.recv_timeout(HANG_GUARD).unwrap();
        let late = scope.spawn(|| engine.write_seq(&late_batch).unwrap());
        ins_rx.recv_timeout(HANG_GUARD).unwrap();
        let (started, ready) = mpsc::channel();
        let shared = &engine;
        let snap = scope.spawn(move || {
            started.send(()).unwrap();
            shared.snapshot()
        });
        ready.recv_timeout(HANG_GUARD).unwrap();
        for part in &engine.core.partitions {
            assert!(matches!(
                part.state.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
        let snap = if engine.core.waves.is_some() {
            // A catalog snapshot can finish before either writer commits.
            let pinned = snap.join().unwrap();
            for key in &keys {
                assert_eq!(
                    pinned.reader().get(&ks, key).unwrap(),
                    Some([1, 15].as_slice())
                );
            }
            None
        } else {
            Some(snap)
        };
        lgo_tx.send(()).unwrap();
        hgo_tx.send(()).unwrap();
        let leader_seq = leader.join().unwrap();
        let late_seq = late.join().unwrap();
        assert_eq!(late_seq, leader_seq + 64);
        let after = snap.map_or_else(|| engine.snapshot(), |t| t.join().unwrap());
        let seen: Vec<_> = keys
            .iter()
            .map(|k| after.reader().get(&ks, k).unwrap().map(<[u8]>::to_vec))
            .collect();
        let all_first = seen.iter().all(|v| v.as_deref() == Some(&[2, 15][..]));
        let all_late = seen.iter().all(|v| v.as_deref() == Some(&[3, 15][..]));
        assert!(all_first || all_late, "snapshot tore wide group: {seen:?}");
        for key in &keys {
            assert_eq!(
                before.reader().get(&ks, key).unwrap(),
                Some([1, 15].as_slice())
            );
            assert_eq!(ks.get(key).unwrap(), Some(vec![3, 15]));
        }
    });
    assert!(!engine.core.wide.lock().busy);
}

// A leader panic fails its helpers only while none of the group is applied.
// Once the group is applied and visible, helpers receive their sequences.
#[test]
fn wide_leader_panic_fails_helpers_only_before_the_group_applies() {
    for fault in [Event::Grouped, Event::Applied] {
        let (engine, ks, keys) = setup();
        let (first, second, third) = (
            batch(&ks, &keys, 1),
            batch(&ks, &keys, 2),
            batch(&ks, &keys, 3),
        );
        engine.write(&batch(&ks, &keys, 0)).unwrap();
        let (tx, claimed) = mpsc::channel();
        let claimed = Mutex::new(claimed);
        let (rx, release) = pause(&engine, move |e| match e {
            Event::Claimed => {
                let _ = tx.send(());
            }
            Event::Published => {
                claimed.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            }
            e if e == fault => panic!("injected leader panic"),
            _ => {}
        });
        let start = engine.core.current_seq();
        thread::scope(|s| {
            let leader = s.spawn(|| engine.write_seq(&first));
            expect(&rx, Event::Leading);
            let helper = s.spawn(|| engine.write_seq(&second));
            expect(&rx, Event::Queued);
            release.send(()).unwrap();
            assert!(leader.join().is_err());
            let helper = helper.join().unwrap();
            if fault == Event::Applied {
                assert_eq!(helper.unwrap(), start + 128);
            } else {
                assert!(matches!(helper, Err(UpdateError::ApplierPanicked)));
            }
        });
        let applied = fault == Event::Applied;
        assert_eq!(
            engine.core.current_seq(),
            start + if applied { 128 } else { 0 }
        );
        for key in &keys {
            let expected = Some(vec![if applied { 2 } else { 0 }, 15]);
            assert_eq!(ks.get(key).unwrap(), expected);
        }
        assert!(!engine.core.wide.lock().busy);
        *engine.core.wide.hook.lock().unwrap() = None;
        engine.write(&third).unwrap();
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), Some(vec![3, 15]));
        }
        assert!(!engine.core.wide.lock().busy);
    }
}

#[test]
fn leveled_wide_waiters_back_off_when_a_group_starts_during_a_reader_wait() {
    let (engine, ks, keys) = setup();
    let queue = &engine.core.wide;
    let write = batch(&ks, &keys, 1);
    engine.write(&write).unwrap();
    assert!(!queue.skip_poll());
    queue.with_waiting_reader(|| {
        assert!(!queue.skip_poll());
        engine.write(&write).unwrap();
        assert!(queue.skip_poll());
    });
    assert!(!queue.skip_poll());
}

#[test]
fn wide_parked_waiter_wakes_and_oversubscribed_writers_complete() {
    // Deterministically exercise the park -> notify_one wake path on WaitSlot.
    let (sender, slot) = wait_pair();
    #[cfg(feature = "diagnostics")]
    let wakes_before = leader_wakes_this_thread();
    thread::scope(|s| {
        let waiter = s.spawn(|| slot.recv(&Queue::default()));
        let deadline = Instant::now() + HANG_GUARD;
        while !slot.state.lock().unwrap().parked {
            assert!(Instant::now() < deadline, "waiter failed to park");
            thread::yield_now();
        }
        assert!(sender.send(Reply::Done(Ok(42), None)));
        assert!(matches!(waiter.join().unwrap(), Ok(Reply::Done(Ok(42), _))));
    });
    #[cfg(feature = "diagnostics")]
    assert_eq!(leader_wakes_this_thread() - wakes_before, 1);

    // Oversubscribe with 3x more writers than cores across mixed small and
    // helper-eligible multi-partition batches.
    let (engine, ks, keys) = setup();
    let threads = (thread::available_parallelism().map_or(4, std::num::NonZero::get) * 3).max(16);
    let barrier = std::sync::Barrier::new(threads);
    let rounds = 20u8;
    let total_ops = AtomicUsize::new(0);
    thread::scope(|s| {
        let handles: Vec<_> = (0..threads)
            .map(|tid| {
                let (engine, ks, keys, barrier, total_ops) =
                    (&engine, &ks, &keys, &barrier, &total_ops);
                s.spawn(move || {
                    let mut small = WriteBatch::new();
                    let mut large = WriteBatch::new();
                    let mut own_keys = Vec::with_capacity(keys.len());
                    for (p, base_key) in keys.iter().enumerate() {
                        let mut k = Vec::with_capacity(16);
                        k.extend_from_slice(&(tid as u32).to_le_bytes());
                        k.extend_from_slice(base_key);
                        let mut salt = 0u32;
                        while ks.partition_of(&k) != p {
                            salt += 1;
                            k.truncate(4);
                            k.extend_from_slice(&salt.to_le_bytes());
                            k.extend_from_slice(base_key);
                        }
                        own_keys.push(k);
                    }
                    barrier.wait();
                    let mut prev_seq = 0u64;
                    for r in 0..rounds {
                        let b = if r.is_multiple_of(2) {
                            small.clear();
                            for round in 0..4u8 {
                                for (p, k) in own_keys.iter().enumerate() {
                                    small.put(ks, k, &[tid as u8, r, round, p as u8]);
                                }
                            }
                            &small
                        } else {
                            large.clear();
                            for round in 0..16u8 {
                                for (p, k) in own_keys.iter().enumerate() {
                                    large.put(ks, k, &[tid as u8, r, round, p as u8]);
                                }
                            }
                            &large
                        };
                        let seq = engine.write_seq(b).unwrap();
                        assert!(seq > prev_seq);
                        prev_seq = seq;
                        total_ops.fetch_add(b.len(), Ordering::Relaxed);
                    }
                    own_keys
                })
            })
            .collect();
        for (tid, h) in handles.into_iter().enumerate() {
            let own_keys = h.join().unwrap();
            let last_round = rounds - 1;
            let last_inner = if last_round.is_multiple_of(2) {
                3u8
            } else {
                15u8
            };
            for (p, k) in own_keys.iter().enumerate() {
                assert_eq!(
                    ks.get(k).unwrap(),
                    Some(vec![tid as u8, last_round, last_inner, p as u8])
                );
            }
        }
    });
    assert_eq!(
        engine.core.current_seq(),
        total_ops.load(Ordering::Relaxed) as u64
    );
    assert!(!engine.core.wide.lock().busy);
}
