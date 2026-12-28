use super::*;
use crate::test_support::HANG_GUARD;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

fn setup() -> (Engine, Keyspace, Vec<Vec<u8>>) {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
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
    engine.core.hooks.wide.set(move |e| match e {
        Event::Leading if once.swap(false, Ordering::Relaxed) => {
            events.send(e).unwrap();
            wait.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        Event::Queued => events.send(e).unwrap(),
        _ => f(e),
    });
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
    let core = Core::new(&options);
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
    engine.core.hooks.wide.set(move |event| {
        if event == Event::Between && first.swap(false, Ordering::Relaxed) {
            events.send(event).unwrap();
            let _ = go.lock().unwrap().recv();
        }
    });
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
fn a_snapshot_cannot_cut_a_helper_group() {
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
        for part in &engine.core.partitions {
            assert!(matches!(
                part.state.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
        // A snapshot waits for neither writer.
        let pinned = engine.snapshot();
        for key in &keys {
            let found = pinned.reader().get(&ks, key).unwrap().map(<[u8]>::to_vec);
            assert_eq!(found, Some(vec![1, 15]));
        }
        resume.send(()).unwrap();
        resume.send(()).unwrap();
        a.join().unwrap();
        b.join().unwrap();
        let after = engine.snapshot();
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
fn a_flush_failure_before_a_wide_group_applies_reaches_its_writers() {
    let (engine, ks, keys) = setup();
    ks.put(b"earlier", b"safe").unwrap();
    let (leader, follower) = (batch(&ks, &keys, 1), batch(&ks, &keys, 2));
    let (rx, release) = pause(&engine, |_| {});
    thread::scope(|scope| {
        let first = scope.spawn(|| engine.write(&leader));
        expect(&rx, Event::Leading);
        let second = scope.spawn(|| engine.write(&follower));
        expect(&rx, Event::Queued);
        engine
            .core
            .waves
            .hooks
            .before
            .set(|_| Err(CompactionError::Stale));
        assert!(matches!(engine.flush(), Err(BackgroundError::Failed(_))));
        engine.core.waves.hooks.before.clear();
        release.send(()).unwrap();
        for writer in [first, second] {
            let refused = writer.join().unwrap().unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::Background);
        }
    });
    assert_eq!(engine.core.current_seq(), 1);
    for key in &keys {
        assert_eq!(ks.get(key).unwrap(), None);
    }
    engine.write(&leader).unwrap();
    engine.flush().unwrap();
    assert_eq!(ks.get(b"earlier").unwrap().unwrap(), b"safe");
}

/// Small batches that queue behind a small one form a group of their own once
/// it is applied.
#[test]
fn a_flush_failure_behind_a_small_batch_reaches_only_those_that_follow_it() {
    let (engine, ks, keys) = setup();
    let hooks = (&engine.core.hooks, &engine.core.waves.hooks);
    let [first, second, third] = [1, 2, 3].map(|value| {
        let mut batch = WriteBatch::new();
        for key in &keys {
            batch.put(&ks, key, &[value]);
        }
        batch
    });
    let flush = hooks.1.fail_next();
    ks.put(b"earlier", b"safe").unwrap();
    assert_eq!(engine.core.freeze_if(|_| true), Some(true));
    flush.reached();
    let half = hooks.0.after_multi_batch_partition.stop();
    let (events, queued) = mpsc::channel();
    hooks.0.wide.set(move |event| {
        if event == Event::Queued {
            events.send(event).unwrap();
        }
    });
    thread::scope(|scope| {
        let leader = scope.spawn(|| engine.write(&first));
        half.reached();
        let followers = [&second, &third].map(|batch| scope.spawn(|| engine.write(batch)));
        for _ in &followers {
            expect(&queued, Event::Queued);
        }
        flush.release();
        crate::test_support::wait_until(|| engine.core.waves.failure().is_some());
        half.release();
        leader.join().unwrap().unwrap();
        for follower in followers {
            let refused = follower.join().unwrap().unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::Background);
        }
    });
    for key in &keys {
        assert_eq!(ks.get(key).unwrap().unwrap(), [1]);
    }
    engine.flush().unwrap();
    assert_eq!(ks.get(b"earlier").unwrap().unwrap(), b"safe");
}

#[test]
fn overlapping_updates_follow_returned_ranges() {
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
    for key in &keys {
        assert_eq!(engine.ks().get(key).unwrap().unwrap(), [3, 15]);
    }
}

#[test]
fn a_dropped_member_consumes_no_range_or_live_update() {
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
fn a_participant_panic_returns_all_claims_and_releases_queue() {
    for faults in [
        &[Event::Claimed][..],
        &[Event::Published],
        &[Event::Claimed, Event::Published],
        &[Event::Inserted, Event::Published],
    ] {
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
            if faults.contains(&e) {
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
                if faults.contains(&event)
                    || event == Event::Claimed && faults.contains(&Event::Inserted)
                {
                    assert!(result.is_err());
                } else {
                    result.unwrap().unwrap();
                }
            }
        });
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), Some(vec![2, 15]));
        }
        engine.core.hooks.wide.clear();
        engine.write(&first).unwrap();
        assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
    }
}

#[test]
fn a_late_helper_joins_the_group_of_its_leader_beside_a_snapshot() {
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
    engine.core.hooks.wide.set(move |e| match e {
        Event::Published if pub_once.swap(false, Ordering::Relaxed) => {
            pub_tx.send(()).unwrap();
            lgo_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        Event::Inserted if ins_once.swap(false, Ordering::Relaxed) => {
            ins_tx.send(()).unwrap();
            hgo_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        _ => {}
    });
    thread::scope(|scope| {
        let leader = scope.spawn(|| engine.write_seq(&first).unwrap());
        pub_rx.recv_timeout(HANG_GUARD).unwrap();
        let late = scope.spawn(|| engine.write_seq(&late_batch).unwrap());
        ins_rx.recv_timeout(HANG_GUARD).unwrap();
        for part in &engine.core.partitions {
            assert!(matches!(
                part.state.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
        // A snapshot waits for neither writer.
        let pinned = engine.snapshot();
        for key in &keys {
            let found = pinned.reader().get(&ks, key).unwrap().map(<[u8]>::to_vec);
            assert_eq!(found, Some(vec![1, 15]));
        }
        lgo_tx.send(()).unwrap();
        hgo_tx.send(()).unwrap();
        let leader_seq = leader.join().unwrap();
        let late_seq = late.join().unwrap();
        assert_eq!(late_seq, leader_seq + 64);
        let after = engine.snapshot();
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
    assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
}

// A leader panic fails its helpers only while none of the group is applied.
// Once the group is applied and visible, helpers receive their sequences.
#[test]
fn a_leader_panic_fails_helpers_only_before_the_group_applies() {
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
        assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
        engine.core.hooks.wide.clear();
        engine.write(&third).unwrap();
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), Some(vec![3, 15]));
        }
        assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
    }
}

#[test]
fn a_parked_waiter_wakes_and_diagnostics_count_it() {
    let (sender, slot) = wait_pair();
    #[cfg(feature = "diagnostics")]
    let wakes_before = leader_wakes_this_thread();
    thread::scope(|s| {
        let waiter = s.spawn(|| slot.recv());
        crate::test_support::wait_until(|| slot.state.lock().unwrap().parked);
        assert!(sender.send(Reply::Done(Ok(42), None)));
        assert!(matches!(waiter.join().unwrap(), Ok(Reply::Done(Ok(42), _))));
    });
    #[cfg(feature = "diagnostics")]
    assert_eq!(leader_wakes_this_thread() - wakes_before, 1);
}

/// Three times as many writers as cores mix small batches with ones that
/// helpers can join.
#[test]
fn oversubscribed_writers_complete() {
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
    assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
}

#[test]
fn limited_wide_writers_share_a_group_and_split_at_the_reserve() {
    for pinned in [false, true] {
        let engine = Engine::in_memory(Options {
            partitions: Some(4),
            memory_limit: Some(64 << 20),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let keys = partition_keys(&ks);
        let puts = batch(&ks, &keys, 1);
        engine.write(&puts).unwrap();
        let mut deletes = WriteBatch::new();
        for key in &keys {
            deletes.delete(&ks, key);
        }
        let ledger = engine.core.chunks.ledger();
        let (ceiling, reserve) = ledger.writer_limits();
        let _pin = pinned.then(|| {
            ledger.charge(
                crate::ledger::Account::Runs,
                ceiling + reserve / 2 - ledger.used(),
            )
        });
        let (rx, release) = pause(&engine, |_| {});
        thread::scope(|scope| {
            let first = scope.spawn(|| engine.write_seq(&puts));
            expect(&rx, Event::Leading);
            let next = scope.spawn(|| engine.write_seq(&deletes));
            expect(&rx, Event::Queued);
            release.send(()).unwrap();
            let result = first.join().unwrap();
            if pinned {
                assert!(matches!(result, Err(UpdateError::MemoryLimit { .. })));
                assert_eq!(next.join().unwrap(), Ok(68));
            } else {
                assert_eq!(result, Ok(128));
                assert_eq!(next.join().unwrap(), Ok(132));
            }
        });
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), None);
        }
    }
}

/// Two batches this size do not fit together. A parked caller can work
/// on the first without publishing its own updates or losing its turn.
#[test]
fn a_waiter_beyond_the_group_can_help_and_pass_on_leadership() {
    for panic in [false, true] {
        let (engine, ks, keys) = setup();
        let make = |value| {
            let mut b = WriteBatch::new();
            for k in keys.iter().cycle().take(MAX_OPS / 2 + 1) {
                b.put(&ks, k, &[value]);
            }
            b
        };
        let [first, second, third] = [1, 2, 3].map(make);
        let (tx, claimed) = mpsc::channel();
        let claimed = Mutex::new(claimed);
        let once = AtomicBool::new(true);
        let (events, release) = pause(&engine, move |e| match e {
            Event::Published if once.swap(false, Ordering::Relaxed) => {
                claimed.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            }
            Event::Claimed => {
                tx.send(()).unwrap();
                if panic {
                    panic!("helper stopped before insertion");
                }
            }
            _ => {}
        });
        thread::scope(|s| {
            let a = s.spawn(|| engine.write_seq(&first));
            expect(&events, Event::Leading);
            let b = s.spawn(|| engine.write_seq(&second));
            expect(&events, Event::Queued);
            crate::test_support::wait_until(|| {
                engine.core.wide.lock().waiting[0]
                    .reply
                    .slot
                    .state
                    .lock()
                    .unwrap()
                    .parked
            });
            release.send(()).unwrap();
            let len = first.len() as u64;
            assert_eq!(a.join().unwrap(), Ok(len));
            if panic {
                assert!(b.join().is_err());
                assert_eq!(engine.core.current_seq(), len);
            } else {
                assert_eq!(b.join().unwrap(), Ok(2 * len));
            }
            for k in &keys {
                assert_eq!(ks.get(k).unwrap(), Some(vec![if panic { 1 } else { 2 }]));
            }
            assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
            engine.write(&third).unwrap();
        });
    }
}

#[test]
fn closing_wakes_wide_waiters_before_the_leader_resumes() {
    let (engine, ks, keys) = setup();
    let writes = batch(&ks, &keys, 1);
    let (events, release) = pause(&engine, |_| {});
    thread::scope(|s| {
        let a = s.spawn(|| engine.write_seq(&writes));
        expect(&events, Event::Leading);
        let b = s.spawn(|| engine.write_seq(&writes));
        expect(&events, Event::Queued);
        engine.core.stop_writers();
        assert_eq!(b.join().unwrap(), Err(UpdateError::Stopped));
        release.send(()).unwrap();
        assert_eq!(a.join().unwrap(), Err(UpdateError::Stopped));
    });
    assert_eq!(engine.core.current_seq(), 0);
    assert!(matches!(engine.core.wide.lock().phase, Phase::Idle));
}

/// The first group must stop at an uncopied ticket. The writer behind
/// that ticket can then help the large batch while retaining its own turn.
#[test]
fn a_large_batch_waits_without_a_copy_then_lends_partitions() {
    let (engine, ks, keys) = setup();
    let first = batch(&ks, &keys, 1);
    let mut large = WriteBatch::new();
    // Skew the work and overwrite one key across all three commits.
    for _ in 0..MAX_OPS {
        large.put(&ks, &keys[0], b"initial");
    }
    for k in &keys {
        large.put(&ks, k, b"large");
    }
    let last = batch(&ks, &keys, 3);
    let successors = AtomicUsize::new(0);
    let (sent, inserted) = mpsc::channel();
    let inserted = Mutex::new(inserted);
    let (arrived, paused) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    let (events, release) = pause(&engine, move |e| match e {
        Event::Leading => {
            successors.fetch_add(1, Ordering::Relaxed);
        }
        Event::Inserted if successors.load(Ordering::Relaxed) == 1 => sent.send(()).unwrap(),
        Event::Published if successors.load(Ordering::Relaxed) == 1 => {
            inserted.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            arrived.send(()).unwrap();
            go.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        _ => {}
    });
    thread::scope(|s| {
        let a = s.spawn(|| engine.write_seq(&first));
        expect(&events, Event::Leading);
        let b = s.spawn(|| engine.write_seq(&large));
        expect(&events, Event::Queued);
        let c = s.spawn(|| engine.write_seq(&last));
        expect(&events, Event::Queued);
        assert!(engine.core.wide.lock().waiting[0].batch.is_none());
        release.send(()).unwrap();
        paused.recv_timeout(HANG_GUARD).unwrap();
        let snapshot = engine.snapshot();
        resume.send(()).unwrap();
        let end = (first.len() + large.len()) as u64;
        assert_eq!(a.join().unwrap(), Ok(first.len() as u64));
        assert_eq!(b.join().unwrap(), Ok(end));
        assert_eq!(c.join().unwrap(), Ok(end + last.len() as u64));
        for k in &keys {
            assert_eq!(snapshot.reader().get(&ks, k).unwrap(), Some(&[1, 15][..]));
            assert_eq!(ks.get(k).unwrap(), Some(vec![3, 15]));
        }
    });
}

#[test]
fn a_late_helper_keeps_the_lent_batch_charged() {
    let limit = 256 << 20;
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        memory_limit: Some(limit),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let keys = partition_keys(&ks);
    let small = batch(&ks, &keys, 1);
    let mut large = WriteBatch::new();
    for k in keys.iter().cycle().take(MAX_OPS + 1) {
        large.put(&ks, k, b"value");
    }
    let charge = |b: &WriteBatch| b.validate(engine.core.memtable_budget).unwrap().charge;
    let ledger = engine.core.chunks.ledger();
    let (events, release) = pause(&engine, |_| {});
    thread::scope(|s| {
        let first = s.spawn(|| engine.write_seq(&small));
        expect(&events, Event::Leading);
        let next = s.spawn(|| engine.write_seq(&large));
        expect(&events, Event::Queued);
        let (sent, published) = mpsc::channel();
        let (go, wait) = mpsc::channel();
        let wait = Mutex::new(wait);
        let groups = AtomicUsize::new(0);
        engine.core.hooks.wide.set(move |event| {
            if event == Event::Published && groups.fetch_add(1, Ordering::Relaxed) == 1 {
                sent.send(()).unwrap();
                wait.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            }
        });
        release.send(()).unwrap();
        published.recv_timeout(HANG_GUARD).unwrap();
        // A new arrival has the group but has yet to claim a partition.
        let delayed = engine.core.hooks.wide.stop();
        let helper = s.spawn(|| engine.write_seq(&small));
        delayed.reached();
        go.send(()).unwrap();
        assert_eq!(first.join().unwrap(), Ok(small.len() as u64));
        let end = (small.len() + large.len()) as u64;
        assert_eq!(next.join().unwrap(), Ok(end));
        let free = limit / 64 - charge(&small) - charge(&large);
        let extra = ledger.reserve_copy(Some(limit), free + 1);
        delayed.release();
        assert_eq!(helper.join().unwrap(), Ok(end + small.len() as u64));
        assert!(extra.is_none());
        assert!(ledger.reserve_copy(Some(limit), limit / 64).is_some());
    });
}

#[test]
fn a_large_batch_releases_leadership_before_seeking_memory() {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        memory_limit: Some(256 << 20),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let keys = partition_keys(&ks);
    let mut large = WriteBatch::new();
    for k in keys.iter().cycle().take(MAX_OPS + 1) {
        large.put(&ks, k, b"value");
    }
    let core = &engine.core;
    let charge = large.validate(core.memtable_budget).unwrap().charge;
    assert!(!core.needs_large_turn(charge));
    let ledger = core.chunks.ledger();
    let _pin = ledger.charge(crate::ledger::Account::Runs, ledger.writer_limits().0);
    let admission = core.hooks.after_admit_sample.stop();
    thread::scope(|s| {
        let writer = s.spawn(|| engine.write_seq(&large));
        admission.reached();
        assert!(matches!(core.wide.lock().phase, Phase::Idle));
        for part in &core.partitions {
            assert!(part.state.try_write().is_ok());
        }
        admission.release();
        assert!(matches!(
            writer.join().unwrap(),
            Err(UpdateError::MemoryLimit { .. })
        ));
    });
    assert_eq!(core.current_seq(), 0);
    for k in &keys {
        assert_eq!(ks.get(k).unwrap(), None);
    }
}
