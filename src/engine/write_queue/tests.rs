use super::*;
use crate::test_support::HANG_GUARD;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::mpsc;

/// One partition, so every key meets the one write queue these tests watch.
fn one_partition() -> Options {
    Options {
        partitions: Some(1),
        ..Options::default()
    }
}

fn wait_for_queued(core: &Core, expected: usize) {
    crate::test_support::wait_until(|| core.partition_at(0).write_queue.queued_len() >= expected);
}

fn pause_before_drain(core: &Core) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let fired = AtomicBool::new(false);
    core.hooks.before_queue_drain.set(move |()| {
        if fired.swap(true, Ordering::SeqCst) {
            return;
        }
        entered_tx.send(()).unwrap();
        release_rx
            .lock()
            .unwrap()
            .recv_timeout(HANG_GUARD)
            .expect("applier release");
    });
    (entered_rx, release_tx)
}

#[test]
fn uncontended_writes_take_no_queue() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    for i in 0..200u32 {
        ks.put(&i.to_be_bytes(), b"value").unwrap();
    }
    for i in 0..50u32 {
        ks.delete(&i.to_be_bytes()).unwrap();
    }
    let mut batch = WriteBatch::new();
    for i in 0..50u32 {
        batch.clear();
        batch.put(&ks, &i.to_be_bytes(), b"a");
        batch.put(&ks, &(i + 1000).to_be_bytes(), b"b");
        engine.write(&batch).unwrap();
    }
    assert_eq!(
        engine.core.resources.write_groups.load(Ordering::Relaxed),
        0
    );
    assert_eq!(
        engine.core.resources.grouped_writes.load(Ordering::Relaxed),
        0
    );
    for bucket in &engine.core.resources.write_group_sizes {
        assert_eq!(bucket.load(Ordering::Relaxed), 0);
    }
    assert_eq!(engine.core.partition_at(0).write_queue.phase(), Phase::Idle);
}

#[test]
fn concurrent_batches_are_atomic_and_contiguous_under_snapshot_oracle() {
    // Two batches fit in the active table. The group must wait for
    // the oldest flush to publish before it can finish rotating.
    let engine = Engine::in_memory(Options {
        partitions: Some(1),
        memtable_size: 2048,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    // Force another rotation after both frozen slots fill.
    let writers = 8;
    let rounds = 4u8;
    let ops_per_batch = 4usize;

    let check_oracle = |snap: &Snapshot,
                        expected_new: &[u8],
                        expected_prev: Option<&[u8]>,
                        require_partial: bool| {
        let mut reader = snap.reader();
        let mut at_new = 0usize;
        let mut at_prev = 0usize;
        for w in 0..writers {
            let mut seen = None;
            for slot in 0..ops_per_batch {
                let key = format!("w{w:02}/k{slot}");
                let val = reader.get(&ks, key.as_bytes()).unwrap().map(<[u8]>::to_vec);
                if let Some(expected) = &seen {
                    assert_eq!(
                        &val, expected,
                        "partial batch observed for writer {w} slot {slot}"
                    );
                } else {
                    seen = Some(val);
                }
            }
            match seen.unwrap().as_deref() {
                Some(v) if v == expected_new => at_new += 1,
                v if v == expected_prev => at_prev += 1,
                other => panic!("unexpected value for writer {w}: {other:?}"),
            }
        }
        if require_partial {
            assert!(
                at_new > 0 && at_prev > 0,
                "expected mid-group snapshot to split round (new={at_new}, prev={at_prev})"
            );
        } else {
            assert_eq!(at_new, writers);
        }
    };

    let mut ends = Vec::with_capacity(writers * usize::from(rounds));
    for round in 1..=rounds {
        let payload = [round; 128];
        let prev_payload = (round > 1).then_some([round - 1; 128]);
        let (flush_entered_tx, flush_entered_rx) = mpsc::channel();
        let (flush_release_tx, flush_release_rx) = mpsc::channel();
        let flush_release_rx = Mutex::new(flush_release_rx);
        engine.core.hooks.before_flush_build.once(move |()| {
            flush_entered_tx.send(()).unwrap();
            flush_release_rx
                .lock()
                .unwrap()
                .recv_timeout(HANG_GUARD)
                .expect("flush release");
        });

        let waits_before = engine.core.cohorts.waits.load(Ordering::SeqCst);
        let groups_before = engine.core.resources.write_groups.load(Ordering::Relaxed);
        let grouped_before = engine.core.resources.grouped_writes.load(Ordering::Relaxed);
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let round_ends: Vec<u64> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(writers);
            for w in 0..writers {
                let (engine, ks) = (&engine, &ks);
                handles.push(scope.spawn(move || {
                    let mut batch = WriteBatch::new();
                    for slot in 0..ops_per_batch {
                        let key = format!("w{w:02}/k{slot}");
                        batch.put(ks, key.as_bytes(), &payload);
                    }
                    engine.write_seq(&batch).unwrap()
                }));
                if w == 0 {
                    entered_rx.recv_timeout(HANG_GUARD).unwrap();
                } else {
                    wait_for_queued(&engine.core, w);
                }
            }

            release_tx.send(()).unwrap();

            flush_entered_rx.recv_timeout(HANG_GUARD).unwrap();
            crate::test_support::wait_until(|| {
                engine.core.cohorts.waits.load(Ordering::SeqCst) > waits_before
            });
            let mid = engine.snapshot();
            check_oracle(&mid, &payload, prev_payload.as_ref().map(|p| &p[..]), true);
            drop(mid);

            flush_release_tx.send(()).unwrap();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            groups_before + 1
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            grouped_before + writers as u64
        );
        ends.extend(round_ends);
        let post = engine.snapshot();
        check_oracle(
            &post,
            &payload,
            prev_payload.as_ref().map(|p| &p[..]),
            false,
        );
        drop(post);
        engine.flush().unwrap();
    }

    ends.sort_unstable();
    let total_batches = writers * usize::from(rounds);
    assert_eq!(ends.len(), total_batches);
    for (i, &end) in ends.iter().enumerate() {
        assert_eq!(
            end,
            ((i + 1) * ops_per_batch) as u64,
            "batch sequences must be contiguous with no gaps or overlap"
        );
    }
    assert_eq!(
        engine.engine_stats().last_seq,
        (total_batches * ops_per_batch) as u64
    );
    let final_payload = [rounds; 128];
    for w in 0..writers {
        for slot in 0..ops_per_batch {
            let key = format!("w{w:02}/k{slot}");
            assert_eq!(
                ks.get(key.as_bytes()).unwrap().as_deref(),
                Some(&final_payload[..])
            );
        }
    }
    engine.close().unwrap();
}

#[test]
fn limited_writers_share_a_turn_and_only_eligible_deletes_use_the_reserve() {
    for pinned in [false, true] {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        ks.put(b"k", b"v").unwrap();
        let ledger = engine.core.chunks.ledger();
        let (ceiling, reserve) = ledger.writer_limits();
        let _pin = pinned.then(|| {
            ledger.charge(
                crate::ledger::Account::Runs,
                ceiling + reserve / 2 - ledger.used(),
            )
        });
        let (entered, resume) = pause_before_drain(&engine.core);
        let (a, b, c) = std::thread::scope(|scope| {
            let a = scope.spawn(|| ks.delete_seq(b"k"));
            entered.recv().unwrap();
            let b = scope.spawn(|| ks.put_seq(b"b", b"new"));
            wait_for_queued(&engine.core, 1);
            let c = scope.spawn(|| ks.delete_seq(b"c"));
            wait_for_queued(&engine.core, 2);
            resume.send(()).unwrap();
            (a.join().unwrap(), b.join().unwrap(), c.join().unwrap())
        });
        assert_eq!(a, Ok(2));
        if pinned {
            assert!(matches!(b, Err(UpdateError::MemoryLimit { .. })));
            assert_eq!(c, Ok(3));
            assert_eq!(ks.get(b"b").unwrap(), None);
        } else {
            assert_eq!((b, c), (Ok(3), Ok(4)));
        }
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            3
        );
    }
}

#[test]
fn waiting_puts_share_the_copy_allowance_and_return_it_after_their_turn() {
    for (limit, occupied, expect_copy) in [
        (256 << 20, 0, true),
        (64 << 20, (1 << 20) - (32 << 10), false),
        (2 << 20, 0, false),
    ] {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(limit),
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        let core = &engine.core;
        let ledger = core.chunks.ledger();
        let held = ledger.reserve_copy(Some(limit), occupied).unwrap();
        let (entered, resume) = pause_before_drain(core);
        let value = [7; 32 << 10];
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| ks.put_seq(b"first", b""));
            entered.recv().unwrap();
            let next = scope.spawn(|| ks.put_seq(b"next", &value));
            wait_for_queued(core, 1);
            let copied = core.partition_at(0).write_queue.lock_waiting()[0]
                .request
                .is_some();
            let room = ledger.reserve_copy(Some(limit), limit / 64 - occupied);
            resume.send(()).unwrap();
            assert_eq!(leader.join().unwrap(), Ok(1));
            assert_eq!(next.join().unwrap(), Ok(2));
            assert_eq!(copied, expect_copy);
            assert_eq!(room.is_none(), copied);
        });
        drop(held);
        assert!(ledger.reserve_copy(Some(limit), limit / 64).is_some());
        assert_eq!(ks.get(b"next").unwrap().as_deref(), Some(&value[..]));
    }
}

#[test]
fn one_full_store_decision_covers_the_waiting_puts_but_not_a_delete() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    ks.put(b"held", b"value").unwrap();
    let core = &engine.core;
    let ledger = core.chunks.ledger();
    let (ceiling, reserve) = ledger.writer_limits();
    let _pin = ledger.charge(
        crate::ledger::Account::Runs,
        ceiling + reserve / 2 - ledger.used(),
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    core.hooks.after_admit_sample.set(move |()| {
        count.fetch_add(1, Ordering::Relaxed);
    });
    let (entered, resume) = pause_before_drain(core);
    std::thread::scope(|scope| {
        let put = || ks.put_seq(b"new", b"value");
        let leader = scope.spawn(put);
        entered.recv().unwrap();
        let followers: Vec<_> = (0..GROUP_MAX_REQUESTS - 2)
            .map(|_| scope.spawn(put))
            .collect();
        wait_for_queued(core, followers.len());
        let delete = scope.spawn(|| ks.delete_seq(b"held"));
        wait_for_queued(core, GROUP_MAX_REQUESTS - 1);
        resume.send(()).unwrap();
        for handle in std::iter::once(leader).chain(followers) {
            assert!(matches!(
                handle.join().unwrap(),
                Err(UpdateError::MemoryLimit { .. })
            ));
        }
        assert_eq!(delete.join().unwrap(), Ok(2));
    });
    assert_eq!(ks.get(b"held").unwrap(), None);
    assert_eq!(ks.get(b"new").unwrap(), None);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn admission_at_capacity_reserves_deletes_per_request() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        ..one_partition()
    })
    .unwrap();
    let live = engine.keyspace("live").unwrap();
    let empty = engine.keyspace("empty").unwrap();
    live.put(b"k", b"v").unwrap();
    let ledger = engine.core.chunks.ledger();
    let (ceiling, reserve) = ledger.writer_limits();
    assert!(reserve > 0);
    // Stay above W even if replacing the value reduces charged slack.
    let _pin = ledger.charge(
        crate::ledger::Account::Runs,
        ceiling + reserve / 2 - ledger.used(),
    );
    let (entered, resume) = pause_before_drain(&engine.core);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| live.delete(b"k"));
        entered.recv().unwrap();
        let second = scope.spawn(|| empty.delete(b"k"));
        wait_for_queued(&engine.core, 1);
        resume.send(()).unwrap();
        first.join().unwrap().unwrap();
        assert_eq!(
            second.join().unwrap().unwrap_err().kind(),
            ErrorKind::MemoryLimit
        );
    });
    assert!(live.get(b"k").unwrap().is_none());
}

#[test]
fn dropped_keyspace_error_inside_group_affects_only_that_writer() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let live = engine.keyspace("live").unwrap();
    let doomed = engine.keyspace("doomed").unwrap();
    assert!(engine.drop_keyspace("doomed").unwrap());

    let (entered_rx, release_tx) = pause_before_drain(&engine.core);

    let (r1, r2, r3) = std::thread::scope(|scope| {
        let t1 = scope.spawn(|| live.put(b"k1", b"v1"));
        entered_rx.recv_timeout(HANG_GUARD).unwrap();

        let t2 = scope.spawn(|| doomed.put(b"k2", b"v2"));
        wait_for_queued(&engine.core, 1);
        let t3 = scope.spawn(|| live.put(b"k3", b"v3"));
        wait_for_queued(&engine.core, 2);

        release_tx.send(()).unwrap();
        (t1.join().unwrap(), t2.join().unwrap(), t3.join().unwrap())
    });

    assert!(r1.is_ok(), "{r1:?}");
    let err = r2.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::KeyspaceDropped);
    assert!(err.to_string().contains("doomed"), "{err}");
    assert!(r3.is_ok(), "{r3:?}");

    assert_eq!(live.get(b"k1").unwrap().as_deref(), Some(&b"v1"[..]));
    assert_eq!(live.get(b"k3").unwrap().as_deref(), Some(&b"v3"[..]));
    assert_eq!(engine.engine_stats().last_seq, 2);
    assert_eq!(
        engine.core.resources.write_groups.load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        engine.core.resources.grouped_writes.load(Ordering::Relaxed),
        3
    );
}

/// A gated write steps out of its group and lands after the ingest
/// publishes, while writes of other keys in the same group complete
/// before the ingest publishes.
#[test]
fn a_gated_write_waits_for_the_ingest_while_other_keys_proceed() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    engine.ks().put(b"k", b"old").unwrap();
    let gated_writer = Arc::new(Mutex::new(None));
    let ungated_seqs = Arc::new(Mutex::new(Vec::new()));
    let gated_finished_early = Arc::new(AtomicBool::new(true));
    let drains = AtomicUsize::new(0);
    let (hook_engine, hook_gated, hook_ungated, hook_early) = (
        engine.clone(),
        Arc::clone(&gated_writer),
        Arc::clone(&ungated_seqs),
        Arc::clone(&gated_finished_early),
    );
    engine.core.hooks.after_ingest_drain.set(move |()| {
        let engine = &hook_engine;
        match drains.fetch_add(1, Ordering::SeqCst) {
            // Rewriting a batch key after the first drain closes the gate.
            0 => engine.ks().put(b"k", b"again").unwrap(),
            1 => {
                let (entered_rx, release_tx) = pause_before_drain(&engine.core);
                let spawn = |key: &'static [u8]| {
                    let engine = engine.clone();
                    std::thread::spawn(move || engine.ks().put_seq(key, b"group").unwrap())
                };
                let u1 = spawn(b"u1");
                entered_rx.recv_timeout(HANG_GUARD).unwrap();
                let gated = spawn(b"k");
                wait_for_queued(&engine.core, 1);
                let u2 = spawn(b"u2");
                wait_for_queued(&engine.core, 2);
                let waits = engine.core.hooks.ingest_gate_waits.load(Ordering::SeqCst);
                release_tx.send(()).unwrap();
                // Both ungated writes complete while the ingest is still
                // paused before publishing.
                let s1 = u1.join().unwrap();
                let s2 = u2.join().unwrap();
                crate::test_support::wait_until(|| {
                    engine.core.hooks.ingest_gate_waits.load(Ordering::SeqCst) > waits
                });
                hook_early.store(gated.is_finished(), Ordering::SeqCst);
                hook_ungated.lock().unwrap().extend([s1, s2]);
                *hook_gated.lock().unwrap() = Some(gated);
            }
            _ => {}
        }
    });
    let mut batch = WriteBatch::new();
    batch.put(&engine.ks(), b"k", b"batch");
    let seq = engine.ingest_sorted(&batch).unwrap();
    engine.core.hooks.after_ingest_drain.clear();
    assert!(!gated_finished_early.load(Ordering::SeqCst));
    let ungated = std::mem::take(&mut *ungated_seqs.lock().unwrap());
    assert_eq!(ungated.len(), 2);
    assert!(ungated[0] < seq, "u1 {} vs batch {seq}", ungated[0]);
    assert!(ungated[1] < seq, "u2 {} vs batch {seq}", ungated[1]);
    let gated_seq = gated_writer.lock().unwrap().take().unwrap().join().unwrap();
    assert!(seq < gated_seq, "gated {gated_seq} vs batch {seq}");
    assert_eq!(
        engine.ks().get(b"k").unwrap().as_deref(),
        Some(&b"group"[..])
    );
    assert_eq!(
        engine.ks().get(b"u1").unwrap().as_deref(),
        Some(&b"group"[..])
    );
    assert_eq!(
        engine.ks().get(b"u2").unwrap().as_deref(),
        Some(&b"group"[..])
    );
    assert_eq!(
        engine.core.resources.write_groups.load(Ordering::Relaxed),
        1
    );
}

#[test]
fn a_flush_failure_during_the_first_put_reaches_the_writer_needing_rotation() {
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        background_threads: 1,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    let core = &engine.core;
    let (fail, proceed) = mpsc::channel();
    let proceed = Mutex::new(Some(proceed));
    core.waves.hooks.before.set(move |_| {
        if let Some(rx) = proceed.lock().unwrap().take() {
            rx.recv().unwrap();
            return Err(CompactionError::Stale);
        }
        Ok(())
    });
    ks.put(b"earlier", b"safe").unwrap();
    core.rotate_all(None, 0, true);

    let (entered, resume) = pause_before_drain(core);
    let weak = Arc::downgrade(core);
    core.hooks.before_queue_write.set(move |()| {
        let core = weak.upgrade().unwrap();
        if fail.send(()).is_ok() {
            crate::test_support::wait_until(|| core.cohorts.failed());
        }
    });
    std::thread::scope(|scope| {
        let first = scope.spawn(|| ks.put(b"first", &[1; 10000]));
        entered.recv().unwrap();
        let next = scope.spawn(|| ks.put(b"next", &[2; 10000]));
        wait_for_queued(core, 1);
        resume.send(()).unwrap();
        first.join().unwrap().unwrap();
        let refused = next.join().unwrap().unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Background);
    });
    assert_eq!(ks.get(b"earlier").unwrap().unwrap(), b"safe");
    assert_eq!(ks.get(b"first").unwrap().unwrap(), [1; 10000]);
    assert_eq!(ks.get(b"next").unwrap(), None);
    assert_eq!(ks.put_seq(b"next", b"retry").unwrap(), 3);
    engine.flush().unwrap();
}

#[test]
fn group_hitting_memtable_full_mid_group_rotates_and_loses_nothing() {
    let engine = Engine::in_memory(Options {
        partitions: Some(1),
        memtable_size: 16 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let writers = 12usize;
    let payload = vec![b'x'; 2048];

    let (entered_rx, release_tx) = pause_before_drain(&engine.core);

    let results: Vec<Result<u64, UpdateError>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(writers);
        let (core, ks, payload) = (&engine.core, &ks, &payload);
        handles.push(scope.spawn(move || {
            core.update(
                0,
                ks.id(),
                &ks.shared_live(),
                b"k00",
                Value::Bytes(payload.as_slice()),
            )
        }));
        entered_rx.recv_timeout(HANG_GUARD).unwrap();

        for i in 1..writers {
            let key = format!("k{i:02}");
            handles.push(scope.spawn(move || {
                core.update(
                    0,
                    ks.id(),
                    &ks.shared_live(),
                    key.as_bytes(),
                    Value::Bytes(payload.as_slice()),
                )
            }));
            wait_for_queued(core, i);
        }

        release_tx.send(()).unwrap();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut seqs: Vec<u64> = results.into_iter().map(Result::unwrap).collect();
    seqs.sort_unstable();
    assert_eq!(seqs, (1..=writers as u64).collect::<Vec<_>>());
    assert_eq!(
        engine.core.resources.write_groups.load(Ordering::Relaxed),
        1
    );
    assert_eq!(
        engine.core.resources.grouped_writes.load(Ordering::Relaxed),
        writers as u64
    );
    let stats = engine.engine_stats();
    assert!(
        stats.frozen_tables > 0 || stats.flushes > 0,
        "mid-group full memtable must rotate the active memtable"
    );
    for i in 0..writers {
        let key = format!("k{i:02}");
        assert_eq!(
            ks.get(key.as_bytes()).unwrap().as_deref(),
            Some(payload.as_slice())
        );
    }
    engine.close().unwrap();
}

#[test]
fn close_wakes_waiting_followers_with_stopped() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    ks.put(b"acknowledged", b"before").unwrap();
    let (entered_rx, release_tx) = pause_before_drain(&engine.core);
    let (applied_tx, applied_rx) = mpsc::channel();
    let (finish_tx, finish_rx) = mpsc::channel();
    let finish_rx = Mutex::new(finish_rx);
    let once = AtomicBool::new(false);
    engine.core.hooks.before_queue_handoff.set(move |()| {
        if !once.swap(true, Ordering::SeqCst) {
            applied_tx.send(()).unwrap();
            finish_rx.lock().unwrap().recv().unwrap();
        }
    });
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"l0", b"applying");
    batch.put(&ks, b"l1", b"applying");
    let (closing_tx, closing_rx) = mpsc::channel();
    let closed_before_drain = std::thread::scope(|scope| {
        let leader = scope.spawn(|| engine.write(&batch));
        entered_rx.recv().unwrap();
        let grouped = scope.spawn(|| ks.put(b"grouped", b"acknowledged"));
        wait_for_queued(&engine.core, 1);
        release_tx.send(()).unwrap();
        applied_rx.recv().unwrap();
        grouped.join().unwrap().unwrap();

        let mut followers = Vec::new();
        for i in 0..4usize {
            let key = format!("f{i}");
            let ks = &ks;
            followers.push(scope.spawn(move || ks.put(key.as_bytes(), b"waiting")));
            wait_for_queued(&engine.core, i + 1);
        }
        let closer = engine.clone();
        let closer_handle = scope.spawn(move || {
            closer.close_with(|stripe| {
                if stripe == 0 {
                    closing_tx.send(()).unwrap();
                }
            })
        });
        closing_rx.recv().unwrap();
        let closed = engine.core.partition_at(0).write_queue.phase() == Phase::Closed;
        finish_tx.send(()).unwrap();
        leader.join().unwrap().unwrap();
        for follower in followers {
            assert_eq!(
                follower.join().unwrap().unwrap_err().kind(),
                ErrorKind::Stopped
            );
        }
        closer_handle.join().unwrap().unwrap();
        closed
    });
    assert!(closed_before_drain);
    assert_eq!(engine.core.current_seq(), 4);
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    for (key, value) in [
        (&b"acknowledged"[..], &b"before"[..]),
        (b"l0", b"applying"),
        (b"l1", b"applying"),
        (b"grouped", b"acknowledged"),
    ] {
        assert_eq!(reader.get(&ks, key).unwrap(), Some(value));
    }
    for i in 0..4 {
        assert_eq!(reader.get(&ks, format!("f{i}").as_bytes()).unwrap(), None);
    }
    assert_eq!(
        ks.put(b"after", b"payload").unwrap_err().kind(),
        ErrorKind::Stopped
    );
}

#[test]
fn applier_panic_fails_its_group_and_leaves_the_queue_usable() {
    // Sequence exhaustion panics the applier inside the state lock while
    // applying a three-writer group.
    let engine = Engine::in_memory(Options {
        partitions: Some(1),
        last_seq: u64::MAX - 1,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    let (entered_rx, release_tx) = pause_before_drain(&engine.core);

    let (r1, r2, r3) = std::thread::scope(|scope| {
        let t1 = scope.spawn(|| ks.put(b"k1", b"v1"));
        entered_rx.recv_timeout(HANG_GUARD).unwrap();

        let t2 = scope.spawn(|| ks.put(b"k2", b"v2"));
        wait_for_queued(&engine.core, 1);
        let t3 = scope.spawn(|| ks.put(b"k3", b"v3"));
        wait_for_queued(&engine.core, 2);

        release_tx.send(()).unwrap();
        (t1.join(), t2.join().unwrap(), t3.join().unwrap())
    });

    assert!(r1.is_err(), "applier must panic on sequence exhaustion");
    assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
    assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
    engine.close().unwrap();

    // A panic after draining fails only its drained group and promotes
    // later arrivals without stranding or poisoning the queue.
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
    let (apply_tx, apply_rx) = mpsc::channel();
    let (panic_tx, panic_rx) = mpsc::channel();
    let panic_rx = Mutex::new(panic_rx);
    let fired = AtomicBool::new(false);
    engine.core.hooks.before_queue_apply.set(move |()| {
        if fired.swap(true, Ordering::SeqCst) {
            return;
        }
        apply_tx.send(()).unwrap();
        panic_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        panic!("injected applier failure");
    });

    let (r1, r2, r3, r4) = std::thread::scope(|scope| {
        let t1 = scope.spawn(|| ks.put(b"p1", b"v1"));
        drain_rx.recv_timeout(HANG_GUARD).unwrap();

        let t2 = scope.spawn(|| ks.put(b"p2", b"v2"));
        wait_for_queued(&engine.core, 1);
        let t3 = scope.spawn(|| ks.put(b"p3", b"v3"));
        wait_for_queued(&engine.core, 2);

        // Let t1 drain t2 and t3, then pause before applying.
        drain_tx.send(()).unwrap();
        apply_rx.recv_timeout(HANG_GUARD).unwrap();

        // Queue t4 after the drain: t4 is not in t1's group and must be
        // promoted when t1 unwinds.
        let t4 = scope.spawn(|| ks.put(b"p4", b"v4"));
        wait_for_queued(&engine.core, 1);

        panic_tx.send(()).unwrap();
        (
            t1.join(),
            t2.join().unwrap(),
            t3.join().unwrap(),
            t4.join().unwrap(),
        )
    });

    assert!(r1.is_err());
    assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
    assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
    assert!(r4.is_ok(), "{r4:?}");
    assert_eq!(ks.get(b"p4").unwrap().as_deref(), Some(&b"v4"[..]));
    ks.put(b"after", b"ok").unwrap();
    assert_eq!(ks.get(b"after").unwrap().as_deref(), Some(&b"ok"[..]));
    engine.close().unwrap();
}

/// A drained ticket has its reply by the time the applier has unwound,
/// also when applying that ticket's own request is what panicked: in a
/// group admitted at once, and in one at capacity whose deletes are
/// admitted one by one.
#[test]
fn a_panic_writing_a_queued_request_fails_it_and_the_rest_of_its_group() {
    for at_capacity in [false, true] {
        let engine = Engine::in_memory(Options {
            memory_limit: at_capacity.then_some(64 << 20),
            ..one_partition()
        })
        .unwrap();
        let live = engine.keyspace("live").unwrap();
        let empty = engine.keyspace("empty").unwrap();
        live.put(b"k1", b"v").unwrap();
        live.put(b"k2", b"v").unwrap();
        let ledger = engine.core.chunks.ledger();
        let (ceiling, reserve) = ledger.writer_limits();
        let _pin = at_capacity.then(|| {
            ledger.charge(
                crate::ledger::Account::Runs,
                ceiling + reserve / 2 - ledger.used(),
            )
        });
        let writes = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&writes);
        engine.core.hooks.before_queue_write.set(move |()| {
            assert!(seen.fetch_add(1, Ordering::SeqCst) == 0, "injected failure");
        });

        let (entered, resume) = pause_before_drain(&engine.core);
        let waiters = std::thread::scope(|scope| {
            let applier = scope.spawn(|| live.delete(b"k1"));
            entered.recv_timeout(HANG_GUARD).unwrap();
            // Tickets no thread waits on, so that a missing reply shows.
            let waiters = [(&live, b"k2"), (&empty, b"k3")].map(|(ks, key)| {
                let waiter = Arc::new(Waiter::new());
                let ticket = Ticket {
                    request: Some(Request::single(
                        ks.id(),
                        &ks.shared_live(),
                        key,
                        Value::Tombstone,
                    )),
                    reply: Arc::clone(&waiter),
                };
                let queue = &engine.core.partition_at(0).write_queue;
                match queue.enqueue_or_enter(ticket, waiter) {
                    Submit::Wait(waiter) => waiter,
                    _ => panic!("the applier holds the queue"),
                }
            });
            resume.send(()).unwrap();
            assert!(applier.join().is_err(), "the applier panics");
            waiters
        });
        assert_eq!(writes.load(Ordering::SeqCst), 2, "the second write panics");
        for (i, waiter) in waiters.iter().enumerate() {
            let reply = &waiter.state.lock().unwrap().reply;
            assert!(
                matches!(
                    reply,
                    Reply::Finished(Outcome::Done(Err(UpdateError::ApplierPanicked)))
                ),
                "ticket {i}, at capacity: {at_capacity}"
            );
        }
        assert_eq!(engine.core.partition_at(0).write_queue.phase(), Phase::Idle);
    }
}

struct ModelRng(u64);

impl ModelRng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        (self.next_u64() as usize) % upper
    }
}

#[derive(Clone)]
enum ModelOp {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    Batch {
        batch_id: usize,
        value: Vec<u8>,
        len: usize,
    },
    DroppedPut {
        key: Vec<u8>,
    },
}

impl ModelOp {
    fn op_count(&self) -> u64 {
        match self {
            Self::Put { .. } | Self::Delete { .. } | Self::DroppedPut { .. } => 1,
            Self::Batch { len, .. } => *len as u64,
        }
    }
}

fn run_write_queue_model(seed: u64, waves: usize) {
    use std::sync::atomic::AtomicU64;

    let mut rng = ModelRng(seed ^ 0x9e37_79b9_7f4a_7c15);
    let engine = Engine::in_memory(Options {
        partitions: Some(1),
        memtable_size: 16 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let doomed = engine.keyspace("doomed").unwrap();
    assert!(engine.drop_keyspace("doomed").unwrap());

    let max_acked_seq = Arc::new(AtomicU64::new(0));
    let mut expected_ops = 0u64;
    let mut allocated_ranges: Vec<(u64, u64)> = Vec::new();
    let mut batch_meta: Vec<(usize, usize)> = Vec::new(); // (batch_id, len)
    let mut next_batch_id = 0usize;

    let check_snapshot_batches = |snap: &Snapshot, batches: &[(usize, usize)]| {
        let mut reader = snap.reader();
        for &(bid, len) in batches {
            let mut first: Option<Option<Vec<u8>>> = None;
            for slot in 0..len {
                let key = format!("b{bid:04}/s{slot}");
                let val = reader.get(&ks, key.as_bytes()).unwrap().map(<[u8]>::to_vec);
                if let Some(expected) = &first {
                    assert_eq!(
                        &val, expected,
                        "seed {seed}: partial batch {bid} observed at slot {slot}"
                    );
                } else {
                    first = Some(val);
                }
            }
        }
    };

    let panic_wave = waves / 2;
    let gate_wave = (waves / 3).max(1);

    for wave in 0..waves {
        let writer_count = 3 + rng.gen_range(4); // 3..=6 writers
        let mut ops = Vec::with_capacity(writer_count);
        for w in 0..writer_count {
            let op = if wave != panic_wave && w == writer_count - 1 && rng.gen_range(4) == 0 {
                ModelOp::DroppedPut {
                    key: format!("drop/{wave}/{w}").into_bytes(),
                }
            } else {
                match rng.gen_range(4) {
                    0 => {
                        let len = 2 + rng.gen_range(3); // 2..=4 records
                        let bid = next_batch_id;
                        next_batch_id += 1;
                        batch_meta.push((bid, len));
                        let val_len = 64 + rng.gen_range(192);
                        ModelOp::Batch {
                            batch_id: bid,
                            value: vec![(wave as u8).wrapping_add(w as u8 + 1); val_len],
                            len,
                        }
                    }
                    1 => ModelOp::Delete {
                        key: format!("k/{}", rng.gen_range(8)).into_bytes(),
                    },
                    _ => {
                        let val_len = 256 + rng.gen_range(1536);
                        ModelOp::Put {
                            key: format!("k/{}", rng.gen_range(8)).into_bytes(),
                            value: vec![(wave as u8).wrapping_add(w as u8 + 1); val_len],
                        }
                    }
                }
            };
            ops.push(op);
        }

        if wave == panic_wave {
            // Inject one applier panic after draining, with one extra writer
            // queued behind the drained group to prove handoff does not strand.
            let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
            let (apply_tx, apply_rx) = mpsc::channel();
            let (panic_tx, panic_rx) = mpsc::channel();
            let panic_rx = Mutex::new(panic_rx);
            let fired = AtomicBool::new(false);
            engine.core.hooks.before_queue_apply.set(move |()| {
                if fired.swap(true, Ordering::SeqCst) {
                    return;
                }
                apply_tx.send(()).unwrap();
                panic_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(HANG_GUARD)
                    .expect("panic release");
                panic!("model injected applier panic");
            });

            let (handoff_tx, handoff_rx) = mpsc::channel();
            let handoff_fired = AtomicBool::new(false);
            engine.core.hooks.before_queue_handoff.set(move |()| {
                if !handoff_fired.swap(true, Ordering::SeqCst) {
                    let _ = handoff_tx.send(());
                }
            });

            let (done_tx, done_rx) = mpsc::channel();
            let floor = max_acked_seq.load(Ordering::SeqCst);
            let (leader_res, drained_res, successor_res) = std::thread::scope(|scope| {
                let ks = &ks;
                let t0 = scope.spawn(|| ks.put_seq(b"panic/0", b"v0"));
                drain_rx.recv_timeout(HANG_GUARD).unwrap();

                let t1 = scope.spawn(|| ks.put_seq(b"panic/1", b"v1"));
                wait_for_queued(&engine.core, 1);

                // Let t0 drain t1, then pause before applying.
                drain_tx.send(()).unwrap();
                apply_rx.recv_timeout(HANG_GUARD).unwrap();

                // Queue t2 behind the drained group.
                let done_tx_c = done_tx.clone();
                let t2 = scope.spawn(move || {
                    let res = ks.put_seq(b"panic/2", b"v2");
                    done_tx_c.send(()).unwrap();
                    res
                });
                wait_for_queued(&engine.core, 1);

                panic_tx.send(()).unwrap();
                handoff_rx
                    .recv_timeout(HANG_GUARD)
                    .expect("handoff after panic");
                done_rx
                    .recv_timeout(HANG_GUARD)
                    .expect("writer stranded without reply after panic");
                (t0.join(), t1.join().unwrap(), t2.join().unwrap())
            });

            engine.core.hooks.before_queue_drain.clear();
            engine.core.hooks.before_queue_apply.clear();
            engine.core.hooks.before_queue_handoff.clear();

            assert!(leader_res.is_err(), "seed {seed}: applier must panic");
            assert_eq!(
                drained_res,
                Err(UpdateError::ApplierPanicked),
                "seed {seed}: drained follower must see ApplierPanicked"
            );
            let seq = successor_res.unwrap();
            assert!(seq > floor, "seed {seed}: successor seq {seq} <= {floor}");
            max_acked_seq.fetch_max(seq, Ordering::SeqCst);
            expected_ops += 1;
            allocated_ranges.push((seq, seq));
            assert_eq!(engine.core.partition_at(0).write_queue.phase(), Phase::Idle);
            assert_eq!(engine.core.partition_at(0).write_queue.queued_len(), 0);
            continue;
        }

        if wave == gate_wave {
            // Seed a key, start an ingest that closes its gate, and run a
            // group with both a gated write and an ungated write.
            let gate_key = b"model/gated";
            let seed_seq = ks.put_seq(gate_key, b"seed").unwrap();
            assert!(seed_seq > max_acked_seq.load(Ordering::SeqCst));
            max_acked_seq.fetch_max(seed_seq, Ordering::SeqCst);
            expected_ops += 1;
            allocated_ranges.push((seed_seq, seed_seq));

            let (gate_closed_tx, gate_closed_rx) = mpsc::channel();
            let (release_ingest_tx, release_ingest_rx) = mpsc::channel();
            let release_ingest_rx = Mutex::new(release_ingest_rx);
            let drains = AtomicUsize::new(0);
            let hook_engine = engine.clone();
            let rewrite_seq = Arc::new(AtomicU64::new(0));
            let hook_rewrite_seq = Arc::clone(&rewrite_seq);
            engine.core.hooks.after_ingest_drain.set(move |()| {
                match drains.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        let s = hook_engine.ks().put_seq(gate_key, b"rewritten").unwrap();
                        hook_rewrite_seq.store(s, Ordering::SeqCst);
                    }
                    1 => {
                        gate_closed_tx.send(()).unwrap();
                        release_ingest_rx
                            .lock()
                            .unwrap()
                            .recv_timeout(HANG_GUARD)
                            .expect("ingest release");
                    }
                    _ => {}
                }
            });

            let (ingest_seq, ungated_seq, gated_seq) = std::thread::scope(|scope| {
                let (engine, ks) = (&engine, &ks);
                let ingest_handle = scope.spawn(|| {
                    let mut batch = WriteBatch::new();
                    batch.put(ks, gate_key, b"ingested");
                    engine.ingest_sorted(&batch).unwrap()
                });
                gate_closed_rx.recv_timeout(HANG_GUARD).unwrap();

                // Group a gated write and an ungated write together.
                let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
                let (ungated_tx, ungated_rx) = mpsc::channel();
                let gated_handle = scope.spawn(|| ks.put_seq(gate_key, b"after_gate").unwrap());
                drain_rx.recv_timeout(HANG_GUARD).unwrap();
                let ungated_handle = scope.spawn(move || {
                    let s = ks.put_seq(b"model/ungated", b"fast").unwrap();
                    ungated_tx.send(s).unwrap();
                    s
                });
                wait_for_queued(&engine.core, 1);
                let waits_before = engine.core.hooks.ingest_gate_waits.load(Ordering::SeqCst);
                drain_tx.send(()).unwrap();

                // Ungated write must complete BEFORE ingest publishes!
                let ungated_seq = ungated_rx
                    .recv_timeout(HANG_GUARD)
                    .expect("ungated write must complete while ingest gate is closed");
                crate::test_support::wait_until(|| {
                    engine.core.hooks.ingest_gate_waits.load(Ordering::SeqCst) > waits_before
                });
                assert!(
                    !gated_handle.is_finished(),
                    "seed {seed}: gated write must wait for ingest"
                );

                release_ingest_tx.send(()).unwrap();
                let ingest_seq = ingest_handle.join().unwrap();
                let gated_seq = gated_handle.join().unwrap();
                let _ = ungated_handle.join().unwrap();
                (ingest_seq, ungated_seq, gated_seq)
            });
            engine.core.hooks.after_ingest_drain.clear();
            engine.core.hooks.before_queue_drain.clear();

            let rw_seq = rewrite_seq.load(Ordering::SeqCst);
            assert!(
                ungated_seq < ingest_seq,
                "seed {seed}: ungated must precede ingest"
            );
            assert!(
                ingest_seq < gated_seq,
                "seed {seed}: gated must follow ingest"
            );
            assert_eq!(
                ks.get(gate_key).unwrap().as_deref(),
                Some(&b"after_gate"[..])
            );
            for s in [rw_seq, ungated_seq, ingest_seq, gated_seq] {
                max_acked_seq.fetch_max(s, Ordering::SeqCst);
                expected_ops += 1;
                allocated_ranges.push((s, s));
            }
        }

        // General concurrent wave with hooks, snapshots, handoff, and
        // sequence-order / exactly-once reply checking.
        let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
        let (apply_tx, apply_rx) = mpsc::channel();
        let (apply_go_tx, apply_go_rx) = mpsc::channel();
        let apply_go_rx = Mutex::new(apply_go_rx);
        let apply_fired = AtomicBool::new(false);
        engine.core.hooks.before_queue_apply.set(move |()| {
            if apply_fired.swap(true, Ordering::SeqCst) {
                return;
            }
            apply_tx.send(()).unwrap();
            apply_go_rx
                .lock()
                .unwrap()
                .recv_timeout(HANG_GUARD)
                .expect("apply release");
        });

        let (enq_tx, enq_rx) = mpsc::channel();
        engine.core.hooks.after_queue_enqueue.set(move |()| {
            let _ = enq_tx.send(());
        });

        let (done_tx, done_rx) = mpsc::channel();
        type ModelReply = (u64, Result<u64, UpdateError>, u64);
        let replies: Vec<Mutex<Option<ModelReply>>> =
            (0..writer_count).map(|_| Mutex::new(None)).collect();

        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(writer_count);
            // Split writers: first batch enters group 1 (before drain),
            // last writer enqueues after drain (forcing a handoff!).
            let first_group = writer_count - 1;
            for (w, op) in ops.iter().enumerate() {
                if w == first_group {
                    drain_tx.send(()).unwrap();
                    apply_rx.recv_timeout(HANG_GUARD).unwrap();
                }
                let (engine, ks, doomed) = (&engine, &ks, &doomed);
                let max_acked = Arc::clone(&max_acked_seq);
                let done_tx = done_tx.clone();
                let slot = &replies[w];
                let op = op.clone();
                handles.push(scope.spawn(move || {
                    let floor = max_acked.load(Ordering::SeqCst);
                    let res = match &op {
                        ModelOp::Put { key, value } => ks.put_seq(key, value),
                        ModelOp::Delete { key } => ks.delete_seq(key),
                        ModelOp::Batch {
                            batch_id,
                            value,
                            len,
                        } => {
                            let mut batch = WriteBatch::new();
                            for s in 0..*len {
                                let key = format!("b{batch_id:04}/s{s}");
                                batch.put(ks, key.as_bytes(), value);
                            }
                            engine.write_seq(&batch)
                        }
                        ModelOp::DroppedPut { key } => doomed.put_seq(key, b"nope"),
                    };
                    if let Ok(seq) = res {
                        max_acked.fetch_max(seq, Ordering::SeqCst);
                    }
                    let mut guard = slot.lock().unwrap();
                    assert!(
                        guard.is_none(),
                        "seed {seed}: writer {w} replied more than once"
                    );
                    *guard = Some((floor, res, op.op_count()));
                    done_tx.send(w).unwrap();
                }));
                if w == 0 {
                    drain_rx.recv_timeout(HANG_GUARD).unwrap();
                } else {
                    enq_rx
                        .recv_timeout(HANG_GUARD)
                        .expect("follower enqueue hook");
                }
            }

            // Take a snapshot while group 1 is paused before apply.
            let mid_snap = engine.snapshot();
            check_snapshot_batches(&mid_snap, &batch_meta);
            drop(mid_snap);

            apply_go_tx.send(()).unwrap();

            // Every writer must reply; timeout catches stranding bugs.
            for _ in 0..writer_count {
                done_rx
                    .recv_timeout(HANG_GUARD)
                    .expect("writer stranded without reply");
            }
            for h in handles {
                h.join().unwrap();
            }
        });

        engine.core.hooks.before_queue_drain.clear();
        engine.core.hooks.before_queue_apply.clear();
        engine.core.hooks.after_queue_enqueue.clear();

        for (w, slot) in replies.iter().enumerate() {
            let (floor, res, count) = slot
                .lock()
                .unwrap()
                .take()
                .expect("every writer must return exactly once");
            match (&ops[w], res) {
                (ModelOp::DroppedPut { .. }, Err(err)) => {
                    assert_eq!(err, UpdateError::KeyspaceDropped);
                }
                (ModelOp::DroppedPut { .. }, Ok(seq)) => {
                    panic!("seed {seed}: dropped keyspace write succeeded at {seq}");
                }
                (_, Ok(end_seq)) => {
                    let start_seq = end_seq - count + 1;
                    assert!(
                        start_seq > floor,
                        "seed {seed}: seq {start_seq} violated ack order (floor {floor})"
                    );
                    expected_ops += count;
                    allocated_ranges.push((start_seq, end_seq));
                }
                (_, Err(err)) => panic!("seed {seed}: unexpected write error: {err}"),
            }
        }

        let snap = engine.snapshot();
        check_snapshot_batches(&snap, &batch_meta);
        drop(snap);

        assert_eq!(engine.core.partition_at(0).write_queue.phase(), Phase::Idle);
        assert_eq!(engine.core.partition_at(0).write_queue.queued_len(), 0);
    }

    // Verify exact sequence accounting: every sequence in 1..=last_seq is
    // covered once, with no gaps and no sequences consumed by failures.
    let last_seq = engine.engine_stats().last_seq;
    assert_eq!(
        last_seq, expected_ops,
        "seed {seed}: last_seq {last_seq} != expected ops {expected_ops}"
    );
    allocated_ranges.sort_unstable();
    let mut cursor = 1u64;
    for (start, end) in allocated_ranges {
        assert_eq!(
            start, cursor,
            "seed {seed}: sequence gap or overlap at {cursor} (got {start}..={end})"
        );
        cursor = end + 1;
    }
    assert_eq!(cursor - 1, last_seq);

    let stats = engine.engine_stats();
    assert!(
        stats.frozen_tables > 0 || stats.flushes > 0,
        "seed {seed}: model must exercise memtable rotations"
    );
    engine.close().unwrap();
}

#[test]
fn concurrent_write_queue_model() {
    let seed = std::env::var("TESSERA_TEST_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0x65_0001);
    run_write_queue_model(seed, 12);
}

#[test]
#[ignore = "long correctness campaign"]
fn long_concurrent_write_queue_model() {
    let base = std::env::var("TESSERA_TEST_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0x65_1000);
    for offset in 0..8u64 {
        run_write_queue_model(base.wrapping_add(offset), 24);
    }
}
