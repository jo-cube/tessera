use super::*;
use crate::ledger::{Account, Charge};
use crate::test_support::{Rng, campaign_seed, wait_until};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;
use std::thread;

impl WriteQueue {
    pub(in crate::engine) fn phase(&self) -> Phase {
        self.phase.load(Ordering::Acquire)
    }

    pub(in crate::engine) fn queued_len(&self) -> usize {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// One partition, so every key meets the one write queue these tests watch.
fn one_partition() -> Options {
    Options {
        partitions: Some(1),
        ..Options::default()
    }
}

fn wait_for_queued(core: &Core, expected: usize) {
    wait_until(|| core.partition_at(0).write_queue.queued_len() >= expected);
}

/// Leaves no room for puts and half of the reserve for deletes.
fn fill_to_the_delete_reserve(engine: &Engine) -> Charge {
    let ledger = engine.core.chunks.ledger();
    let (ceiling, reserve) = ledger.writer_limits();
    assert!(reserve > 0);
    ledger.charge(Account::Runs, ceiling + reserve / 2 - ledger.used())
}

type Write<'a> = Box<dyn FnOnce() -> Result<u64, UpdateError> + Send + 'a>;

/// Runs `writes` as one group in their order: the first takes the turn and
/// the others queue behind it before it drains the queue.
fn as_one_group(engine: &Engine, writes: Vec<Write<'_>>) -> Vec<Result<u64, UpdateError>> {
    let resources = &engine.core.resources;
    let before = resources.grouped_writes.load(Ordering::Relaxed);
    let count = writes.len();
    let turn = engine.core.hooks.before_queue_drain.stop();
    let results = thread::scope(|scope| {
        let mut writers = Vec::new();
        for (queued, write) in writes.into_iter().enumerate() {
            writers.push(scope.spawn(write));
            if queued == 0 {
                turn.reached();
            } else {
                wait_for_queued(&engine.core, queued);
            }
        }
        turn.release();
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let grouped = resources.grouped_writes.load(Ordering::Relaxed) - before;
    assert_eq!(grouped, count as u64);
    results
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

/// A group that fills the table waits for a flush part way. A snapshot taken
/// then sees the batches written so far whole and nothing of the others.
#[test]
fn a_snapshot_cuts_a_group_only_between_its_batches() {
    let engine = Engine::in_memory(Options {
        memtable_size: 2048,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    let core = &engine.core;
    let key = |writer: usize, slot: usize| format!("w{writer}/{slot}").into_bytes();
    let batches: Vec<_> = (0..8)
        .map(|writer| {
            let mut batch = WriteBatch::new();
            for slot in 0..4 {
                batch.put(&ks, &key(writer, slot), &[7; 128]);
            }
            batch
        })
        .collect();
    let flush = core.hooks.before_flush_build.stop();
    let written = |snapshot: &Snapshot| -> Vec<bool> {
        let mut reader = snapshot.reader();
        let mut found =
            |writer, slot| reader.get(&ks, &key(writer, slot)).unwrap() == Some(&[7; 128][..]);
        (0..8)
            .map(|writer| {
                let first = found(writer, 0);
                assert!((1..4).all(|slot| found(writer, slot) == first), "{writer}");
                first
            })
            .collect()
    };
    thread::scope(|scope| {
        let group = scope.spawn(|| {
            let mut writes = Vec::<Write<'_>>::new();
            for batch in &batches {
                writes.push(Box::new(|| engine.write_seq(batch)));
            }
            as_one_group(&engine, writes)
        });
        flush.reached();
        wait_until(|| core.cohorts.waits.load(Ordering::SeqCst) > 0);
        let written = written(&engine.snapshot());
        assert!(written[0] && !written[7], "{written:?}");
        assert!(written.is_sorted_by(|a, b| a >= b), "{written:?}");
        flush.release();
        let ends: Vec<u64> = group
            .join()
            .unwrap()
            .into_iter()
            .map(Result::unwrap)
            .collect();
        assert_eq!(ends, [4, 8, 12, 16, 20, 24, 28, 32]);
    });
    assert_eq!(written(&engine.snapshot()), [true; 8]);
}

/// The room kept for deletes admits those that remove something, whichever
/// puts they share a group with.
#[test]
fn only_deletes_in_filled_keyspaces_use_the_room_kept_for_them() {
    for full in [false, true] {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        let empty = engine.keyspace("empty").unwrap();
        ks.put(b"k", b"v").unwrap();
        let _pin = full.then(|| fill_to_the_delete_reserve(&engine));
        let results = as_one_group(
            &engine,
            vec![
                Box::new(|| ks.delete_seq(b"k")),
                Box::new(|| ks.put_seq(b"b", b"new")),
                Box::new(|| empty.delete_seq(b"c")),
                Box::new(|| ks.delete_seq(b"c")),
            ],
        );
        if full {
            assert_eq!((&results[0], &results[3]), (&Ok(2), &Ok(3)));
            for refused in &results[1..3] {
                assert!(matches!(refused, Err(UpdateError::MemoryLimit { .. })));
            }
        } else {
            assert_eq!(results, [Ok(2), Ok(3), Ok(4), Ok(5)]);
        }
        assert_eq!(ks.get(b"k").unwrap(), None);
        assert_eq!(ks.get(b"b").unwrap().is_none(), full);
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
        let turn = core.hooks.before_queue_drain.stop();
        let value = [7; 32 << 10];
        thread::scope(|scope| {
            let leader = scope.spawn(|| ks.put_seq(b"first", b""));
            turn.reached();
            let next = scope.spawn(|| ks.put_seq(b"next", &value));
            wait_for_queued(core, 1);
            let copied = core.partition_at(0).write_queue.lock_waiting()[0]
                .request
                .is_some();
            let room = ledger.reserve_copy(Some(limit), limit / 64 - occupied);
            turn.release();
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
fn one_look_at_a_full_store_refuses_every_put_of_a_group_and_no_delete() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    ks.put(b"held", b"value").unwrap();
    let _pin = fill_to_the_delete_reserve(&engine);
    let looks = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&looks);
    engine.core.hooks.after_admit_sample.set(move |()| {
        count.fetch_add(1, Ordering::Relaxed);
    });
    let put = || -> Write<'_> { Box::new(|| ks.put_seq(b"new", b"value")) };
    let mut writes: Vec<_> = (1..GROUP_MAX_REQUESTS).map(|_| put()).collect();
    writes.push(Box::new(|| ks.delete_seq(b"held")));
    let mut results = as_one_group(&engine, writes);
    assert_eq!(results.pop(), Some(Ok(2)));
    for refused in results {
        assert!(matches!(refused, Err(UpdateError::MemoryLimit { .. })));
    }
    assert_eq!(ks.get(b"held").unwrap(), None);
    assert_eq!(ks.get(b"new").unwrap(), None);
    assert_eq!(looks.load(Ordering::Relaxed), 1);
}

/// A write of a key that an ingest holds steps out of its group and lands
/// after the ingest, while the others of its group land before.
#[test]
fn a_write_held_by_an_ingest_lets_the_rest_of_its_group_pass() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    engine.ks().put(b"k", b"old").unwrap();
    let writers = Arc::new(Mutex::new(None));
    let drains = AtomicUsize::new(0);
    let (hook_engine, hook_writers) = (engine.clone(), Arc::clone(&writers));
    engine.core.hooks.after_ingest_drain.set(move |()| {
        let engine = &hook_engine;
        match drains.fetch_add(1, Ordering::SeqCst) {
            // Rewriting a key of the ingest after its first drain makes it
            // hold later writes of its keys.
            0 => engine.ks().put(b"k", b"again").unwrap(),
            1 => {
                let turn = engine.core.hooks.before_queue_drain.stop();
                let spawn = |key: &'static [u8]| {
                    let engine = engine.clone();
                    thread::spawn(move || engine.ks().put_seq(key, b"group").unwrap())
                };
                let first = spawn(b"u1");
                turn.reached();
                let held = spawn(b"k");
                wait_for_queued(&engine.core, 1);
                let last = spawn(b"u2");
                wait_for_queued(&engine.core, 2);
                let waits = &engine.core.hooks.ingest_gate_waits;
                let before = waits.load(Ordering::SeqCst);
                turn.release();
                // Both land while the ingest is still to be published.
                let passed = [first.join().unwrap(), last.join().unwrap()];
                wait_until(|| waits.load(Ordering::SeqCst) > before);
                assert!(!held.is_finished());
                *hook_writers.lock().unwrap() = Some((passed, held));
            }
            _ => {}
        }
    });
    let mut batch = WriteBatch::new();
    batch.put(&engine.ks(), b"k", b"batch");
    let ingested = engine.ingest_sorted(&batch).unwrap();
    engine.core.hooks.after_ingest_drain.clear();
    let (passed, held) = writers.lock().unwrap().take().unwrap();
    assert!(passed.iter().all(|&seq| seq < ingested), "{passed:?}");
    assert!(ingested < held.join().unwrap());
    for key in [b"k".as_slice(), b"u1", b"u2"] {
        assert_eq!(engine.ks().get(key).unwrap().unwrap(), b"group");
    }
}

/// The first writer of a group is written while a flush fails. The next one
/// needs the room of that flush, so it is the one to be told.
#[test]
fn a_flush_that_fails_beside_a_group_refuses_the_writer_that_needs_its_room() {
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        background_threads: 1,
        ..one_partition()
    })
    .unwrap();
    let ks = engine.ks();
    let core = &engine.core;
    let (fail, proceed) = std::sync::mpsc::channel();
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
    let weak = Arc::downgrade(core);
    core.hooks.before_queue_write.set(move |()| {
        let core = weak.upgrade().unwrap();
        if fail.send(()).is_ok() {
            wait_until(|| core.cohorts.failed());
        }
    });
    let results = as_one_group(
        &engine,
        vec![
            Box::new(|| ks.put_seq(b"first", &[1; 10000])),
            Box::new(|| ks.put_seq(b"next", &[2; 10000])),
        ],
    );
    assert_eq!(results[0], Ok(2));
    let refused = crate::Error::from(results[1].clone().unwrap_err());
    assert_eq!(refused.kind(), ErrorKind::Background);
    assert_eq!(ks.get(b"earlier").unwrap().unwrap(), b"safe");
    assert_eq!(ks.get(b"first").unwrap().unwrap(), [1; 10000]);
    assert_eq!(ks.get(b"next").unwrap(), None);
    assert_eq!(ks.put_seq(b"next", b"retry").unwrap(), 3);
    engine.flush().unwrap();
}

#[test]
fn close_finishes_the_group_being_written_and_refuses_the_writers_behind_it() {
    let engine = Engine::in_memory(one_partition()).unwrap();
    let ks = engine.ks();
    let core = &engine.core;
    let turn = core.hooks.before_queue_drain.stop();
    let written = core.hooks.before_queue_handoff.stop();
    thread::scope(|scope| {
        let leader = scope.spawn(|| ks.put_seq(b"leader", b"v"));
        turn.reached();
        let grouped = scope.spawn(|| ks.put_seq(b"grouped", b"v"));
        wait_for_queued(core, 1);
        turn.release();
        written.reached();
        assert_eq!(grouped.join().unwrap(), Ok(2));

        let mut behind = Vec::new();
        for queued in 1..=4 {
            behind.push(scope.spawn(|| ks.put(b"behind", b"v")));
            wait_for_queued(core, queued);
        }
        let (closing, closed) = std::sync::mpsc::channel();
        let closer = engine.clone();
        let closer = scope.spawn(move || closer.close_with(|p| closing.send(p).unwrap()));
        closed.recv().unwrap();
        assert_eq!(core.partition_at(0).write_queue.phase(), Phase::Closed);
        written.release();
        assert_eq!(leader.join().unwrap(), Ok(1));
        for writer in behind {
            let refused = writer.join().unwrap().unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::Stopped);
        }
        closer.join().unwrap().unwrap();
    });
    assert_eq!(core.current_seq(), 2);
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    for (key, value) in [
        (&b"leader"[..], Some(&b"v"[..])),
        (b"grouped", Some(b"v")),
        (b"behind", None),
    ] {
        assert_eq!(reader.get(&ks, key).unwrap(), value);
    }
    let after = ks.put(b"after", b"v").unwrap_err();
    assert_eq!(after.kind(), ErrorKind::Stopped);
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
        let _pin = at_capacity.then(|| fill_to_the_delete_reserve(&engine));
        let writes = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&writes);
        engine.core.hooks.before_queue_write.set(move |()| {
            assert!(seen.fetch_add(1, Ordering::SeqCst) == 0, "injected failure");
        });

        let turn = engine.core.hooks.before_queue_drain.stop();
        let waiters = std::thread::scope(|scope| {
            let applier = scope.spawn(|| live.delete(b"k1"));
            turn.reached();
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
            turn.release();
            assert!(applier.join().is_err(), "the applier panics");
            waiters
        });
        assert_eq!(writes.load(Ordering::SeqCst), 2, "the second write panics");
        // The write before it is whole, so it is committed.
        assert_eq!(engine.snapshot().last_seq(), 3);
        assert_eq!(live.get(b"k1").unwrap(), None);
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

/// What one writer of the model writes: an update, a batch, or a put in a
/// keyspace that was dropped.
#[derive(Clone)]
struct Writer {
    updates: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    dropped: bool,
}

impl Writer {
    /// Large batches that go through the queue, but are not copied into a
    /// group. Beyond a table in size, or half of one and sorted, they would be
    /// ingested beside the queue.
    fn draw(rng: &mut Rng) -> Self {
        let updates = [1, 1, 1, 2 + rng.below(3)][rng.below(4)];
        let longest = [64, 1024, 3900][rng.below(3)];
        let mut updates: Vec<_> = (0..updates)
            .map(|_| {
                let len = rng.below(longest);
                let value = (rng.below(4) != 0).then(|| vec![rng.next() as u8; len]);
                (format!("k{}", rng.below(12)).into_bytes(), value)
            })
            .collect();
        if updates.is_sorted_by(|a, b| a.0 < b.0) {
            updates.reverse();
        }
        let dropped = rng.below(6) == 0;
        Self { updates, dropped }
    }

    fn write(&self, engine: &Engine, ks: &Keyspace) -> Result<u64, UpdateError> {
        match &self.updates[..] {
            [(key, Some(value))] => ks.put_seq(key, value),
            [(key, None)] => ks.delete_seq(key),
            updates => {
                let mut batch = WriteBatch::new();
                for (key, value) in updates {
                    match value {
                        Some(value) => batch.put(ks, key, value),
                        None => batch.delete(ks, key),
                    }
                }
                engine.write_seq(&batch)
            }
        }
    }
}

/// Rounds of two to seven writers that queue in a known order: some before
/// the first drains the queue, the others after. So every reply is known in
/// advance, and what the store then holds. In some rounds the first group
/// panics before it is written: all of it fails, and the writers behind it
/// go on.
fn queue_model(seed: u64, rounds: usize, memory_limit: Option<usize>) {
    let mut rng = Rng(seed);
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        memory_limit,
        ..one_partition()
    })
    .unwrap();
    let core = &engine.core;
    let live = engine.ks();
    let dropped = engine.keyspace("dropped").unwrap();
    engine.drop_keyspace("dropped").unwrap();
    let mut map = BTreeMap::new();
    let mut seq = 0;
    let holds = |map: &BTreeMap<Vec<u8>, Vec<u8>>, seq: u64| {
        let snapshot = engine.snapshot();
        assert_eq!(snapshot.last_seq(), seq);
        let mut reader = snapshot.reader();
        let mut scan = reader.range(&live, ..);
        for (key, value) in map {
            assert_eq!(scan.next().unwrap(), Some((&key[..], &value[..])));
        }
        assert_eq!(scan.next().unwrap(), None);
    };
    // Groups that filled the table, writers behind a group, writers in a
    // dropped keyspace, writers that a panic failed, and writers that a write
    // too large to copy kept out of the group.
    let mut reached = [0; 5];
    for round in 0..rounds {
        let writers: Vec<_> = (0..2 + rng.below(6))
            .map(|_| Writer::draw(&mut rng))
            .collect();
        let first = 1 + rng.below(writers.len());
        let panics = rng.below(4) == 0;
        let epoch = core.cohorts.current_epoch();
        let turn = core.hooks.before_queue_drain.stop();
        let fail = move || assert!(!panics, "injected failure");
        let apply = core.hooks.before_queue_apply.stop_then(1, fail);
        let (group, replies): (_, Vec<_>) = thread::scope(|scope| {
            let mut handles = Vec::new();
            let mut spawn = |writer: &Writer| {
                let (writer, engine) = (writer.clone(), &engine);
                let ks = if writer.dropped { &dropped } else { &live };
                handles.push(scope.spawn(move || writer.write(engine, ks)));
            };
            spawn(&writers[0]);
            turn.reached();
            for (queued, writer) in writers[1..first].iter().enumerate() {
                spawn(writer);
                wait_for_queued(core, queued + 1);
            }
            turn.release();
            apply.reached();
            holds(&map, seq);
            // From a write too large to copy on, the queue stays as it is.
            let left = core.partition_at(0).write_queue.queued_len();
            for (queued, writer) in writers[first..].iter().enumerate() {
                spawn(writer);
                wait_for_queued(core, left + queued + 1);
            }
            apply.release();
            let replies = handles.into_iter().map(|handle| handle.join()).collect();
            (first - left, replies)
        });

        for (i, (writer, reply)) in writers.iter().zip(replies).enumerate() {
            let expected = if panics && i < group {
                reached[3] += 1;
                Err(UpdateError::ApplierPanicked)
            } else if writer.dropped {
                reached[2] += 1;
                Err(UpdateError::KeyspaceDropped)
            } else {
                seq += writer.updates.len() as u64;
                for (key, value) in &writer.updates {
                    match value {
                        Some(value) => map.insert(key.clone(), value.clone()),
                        None => map.remove(key),
                    };
                }
                Ok(seq)
            };
            match reply {
                Ok(reply) => assert_eq!(reply, expected, "seed {seed}, round {round}, {i}"),
                // The first writer writes for its whole group.
                Err(_) => assert!(i == 0 && panics, "round {round}, writer {i}"),
            }
        }
        reached[0] += usize::from(core.cohorts.current_epoch() > epoch);
        reached[1] += writers.len() - group;
        reached[4] += first - group;
        assert_eq!(core.partition_at(0).write_queue.phase(), Phase::Idle);
        holds(&map, seq);
    }
    assert!(reached.iter().all(|&n| n > 0), "{reached:?}");
    engine.close().unwrap();
}

#[test]
fn queued_writers_land_in_their_order_with_the_replies_that_belong_to_them() {
    queue_model(0x65_0001, 200, None);
    queue_model(0x65_0002, 200, Some(64 << 20));
}

#[test]
#[ignore = "long correctness campaign"]
fn long_queued_writers_land_in_their_order_with_the_replies_that_belong_to_them() {
    for seed in 0..8 {
        let limit = (seed % 2 == 0).then_some(64 << 20);
        queue_model(campaign_seed(0x65_1000 + seed), 500, limit);
    }
}
