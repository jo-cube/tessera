use super::*;
use std::sync::mpsc;

type Stored = (Vec<u8>, u64, Option<Vec<u8>>);
type Tickets = BTreeMap<u32, Vec<(u64, usize, Vec<Stored>)>>;

fn tickets(engine: &Engine) -> Tickets {
    let shared = engine.core.read_shared();
    shared
        .keyspaces
        .iter()
        .map(|(&id, space)| {
            let mut groups = BTreeMap::<u64, Vec<Stored>>::new();
            for (level, tag, run) in space.levels.checkpoint_runs() {
                assert_eq!(level, 0);
                let mut workspace = crate::run::ReadWorkspace::new();
                let mut cursor = run.run.cursor(&mut workspace);
                while let Some(record) = cursor.next_record().unwrap() {
                    let value = match record.value {
                        Value::Bytes(bytes) => Some(bytes.to_vec()),
                        Value::Tombstone => None,
                    };
                    groups
                        .entry(tag)
                        .or_default()
                        .push((record.key.to_vec(), record.seq, value));
                }
            }
            let groups = groups
                .into_iter()
                .map(|(tag, mut records)| {
                    records.sort();
                    let ticket = space.levels.tickets()[&tag];
                    assert!(!ticket.timing);
                    (tag, ticket.accepted, records)
                })
                .collect();
            (id, groups)
        })
        .collect()
}

fn drain_group(
    core: &Core,
    ready: &mpsc::Receiver<()>,
    release: &mpsc::Sender<()>,
    from: u64,
    to: u64,
) {
    for _ in from..to {
        ready.recv().unwrap();
        release.send(()).unwrap();
    }
    let _ = core.cohorts.wait_released(to);
}

fn replay(threads: usize, pattern: usize, ingestion: bool) -> Tickets {
    let engine = Engine::in_memory(Options {
        memtable_size: 2048,
        partitions: Some(2),
        background_threads: threads,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let spaces: Vec<_> = ["left", "right"]
        .into_iter()
        .map(|name| engine.keyspace(name).unwrap())
        .collect();
    let mut keys = [Vec::new(), Vec::new()];
    for n in 0..1000u32 {
        let key = n.to_be_bytes().to_vec();
        let p = spaces[0].partition_of(&key);
        if keys[p].len() < 16 {
            keys[p].push(key);
        }
    }
    assert!(keys.iter().all(|k| k.len() == 16));
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *engine.core.before_flush_select.lock().unwrap() = Some(Arc::new(move || {
        ready_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
    }));
    let mut expected = BTreeMap::<u64, BTreeMap<u32, usize>>::new();
    let mut completed = 0;
    let mut group = 0;
    let width = |group: usize| {
        if pattern == 1 || (pattern == 2 && group % 2 == 1) {
            2
        } else {
            1
        }
    };
    for i in 0..1536usize {
        let ks = &spaces[i % 2];
        // Long single-partition stretches leave the other partition empty at
        // some boundaries, while updates and tombstones recur across tickets.
        let key = &keys[(i / 60) % 2][(i / 2) % 16];
        let value = [i as u8; 48];
        let payload = if i % 7 == 0 {
            ks.delete(key).unwrap();
            Value::Tombstone
        } else {
            ks.put(key, &value).unwrap();
            Value::Bytes(&value)
        };
        let epoch = engine.core.cohorts.current_epoch();
        *expected
            .entry(epoch)
            .or_default()
            .entry(ks.id())
            .or_default() += accepted_bytes(ks.id(), key, payload);
        if epoch == completed + width(group) {
            drain_group(&engine.core, &ready_rx, &release_tx, completed, epoch);
            completed = epoch;
            group += 1;
        }
    }
    let rotations = engine.core.cohorts.current_epoch();
    assert!(rotations >= 40);
    let mut extra_mass = BTreeMap::<u32, usize>::new();
    if ingestion {
        // Both batches exceed the memtable, while each record still fits it.
        let mut disjoint = WriteBatch::new();
        for key in [b"x", b"y"] {
            disjoint.put(&spaces[0], key, &[9; 1536]);
            *extra_mass.entry(spaces[0].id()).or_default() +=
                accepted_bytes(spaces[0].id(), key, Value::Bytes(&[9; 1536]));
        }
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write(&disjoint).unwrap());
            drain_group(&engine.core, &ready_rx, &release_tx, completed, rotations);
            writer.join().unwrap();
        });
        let mut overlapping = WriteBatch::new();
        let last_key = &keys[(1535 / 60) % 2][(1535 / 2) % 16];
        for key in [last_key.as_slice(), b"z"] {
            overlapping.put(&spaces[1], key, &[8; 1536]);
            *extra_mass.entry(spaces[1].id()).or_default() +=
                accepted_bytes(spaces[1].id(), key, Value::Bytes(&[8; 1536]));
        }
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write(&overlapping).unwrap());
            drain_group(
                &engine.core,
                &ready_rx,
                &release_tx,
                rotations,
                rotations + 1,
            );
            writer.join().unwrap();
        });
        assert_eq!(engine.core.cohorts.current_epoch(), rotations + 1);
        eprintln!(
            "threads={threads}, pattern={pattern}: disjoint waited {}, overlapping waited 1 flush",
            rotations - completed
        );
    } else {
        drain_group(&engine.core, &ready_rx, &release_tx, completed, rotations);
    }
    *engine.core.before_flush_select.lock().unwrap() = None;
    engine.flush().unwrap();
    assert_eq!(engine.engine_stats().flushes, rotations + 1);
    let actual = tickets(&engine);
    for ks in &spaces {
        let masses: Vec<_> = expected
            .values()
            .filter_map(|cohort| cohort.get(&ks.id()).copied())
            .collect();
        let got: Vec<_> = actual[&ks.id()]
            .iter()
            .map(|(tag, mass, _)| (*tag, *mass))
            .collect();
        if ingestion {
            assert_eq!(
                got.iter().map(|(_, mass)| mass).sum::<usize>(),
                masses.iter().sum::<usize>() + extra_mass[&ks.id()]
            );
        } else {
            assert_eq!(
                got,
                masses
                    .into_iter()
                    .enumerate()
                    .map(|(i, mass)| (i as u64, mass))
                    .collect::<Vec<_>>()
            );
        }
    }
    actual
}

#[test]
fn flush_tickets_are_deterministic_across_delays_and_thread_counts() {
    let reference = replay(1, 0, false);
    for threads in [1, 2, 4] {
        for pattern in 0..3 {
            assert_eq!(
                replay(threads, pattern, false),
                reference,
                "threads={threads}, pattern={pattern}"
            );
        }
    }
}

#[test]
fn timing_determined_rotations_are_flagged() {
    let engine = Engine::in_memory(Options {
        memtable_size: 4096,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("tail").unwrap();
    ks.put(b"key", &[7; 1024]).unwrap();
    let activity = engine.core.write_activity(&engine.core.read_shared());
    assert!(engine.core.flush_quiet_tail(activity).is_some());
    ks.put(b"key", b"pressure").unwrap();
    engine.core.rotate_all(None, 0, true, true);
    let _ = engine.core.cohorts.wait_released(2);
    ks.delete(b"key").unwrap();
    engine.flush().unwrap();
    let shared = engine.core.read_shared();
    let tickets = &shared.keyspaces[&ks.id()].levels.tickets();
    assert!(tickets[&0].timing);
    assert!(tickets[&1].timing);
    assert!(!tickets[&2].timing);
    assert_eq!(engine.core.cohorts.counts().1, 2);
}

#[test]
fn accepted_mass_counts_batches_before_absorption_and_excludes_rejections() {
    for ingest in [false, true] {
        let engine = Engine::in_memory(Options {
            partitions: Some(2),
            memtable_size: if ingest { 1024 } else { 1 << 20 },
            bulk_ingest_min: Some(if ingest { 1 } else { usize::MAX }),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let a = engine.keyspace("a").unwrap();
        let b = engine.keyspace("b").unwrap();
        let mut batch = WriteBatch::new();
        let mut expected = BTreeMap::<u32, usize>::new();
        for n in 0..16u32 {
            for ks in [&a, &b] {
                let key = n.to_be_bytes();
                batch.put(ks, &key, b"old");
                batch.put(ks, &key, b"new");
                batch.delete(ks, &key);
                *expected.entry(ks.id()).or_default() += 3 * (1 + key.len() + ENTRY_OVERHEAD) + 6;
            }
        }
        engine.write(&batch).unwrap();
        // Rejecting an overlong key must add no accepted mass.
        assert!(a.put(&vec![0; MAX_KEY_LEN + 1], b"bad").is_err());
        engine.flush().unwrap();
        let shared = engine.core.read_shared();
        for (id, mass) in expected {
            assert_eq!(shared.keyspaces[&id].levels.tickets()[&0].accepted, mass);
        }
    }
}

#[test]
fn automatic_rotations_with_shared_snapshots_are_timing_flagged() {
    let engine = Engine::in_memory(Options {
        memtable_size: 512,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("pinned").unwrap();
    ks.put(b"k", &[0; 100]).unwrap();
    let snapshot = engine.snapshot();
    for i in 0..8u8 {
        ks.put(&[i], &[i; 100]).unwrap();
    }
    engine.flush().unwrap();
    assert!(
        engine.core.read_shared().keyspaces[&ks.id()]
            .levels
            .tickets()[&0]
            .timing
    );
    drop(snapshot);
}

#[test]
fn recovery_keeps_tags_and_starts_with_no_accepted_mass() {
    let options = Options {
        background_compaction: None,
        ..Options::default()
    };
    let dir =
        std::env::temp_dir().join(format!("tessera-tickets-{:032x}", checkpoint::new_run_id()));
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.keyspace("image").unwrap();
    for value in [b"old", b"new"] {
        ks.put(b"key", value).unwrap();
        engine.flush().unwrap();
    }
    engine.checkpoint_to(&dir).unwrap();
    let recovered = Engine::open(&dir, options).unwrap();
    let image = recovered.keyspace("image").unwrap();
    {
        let shared = recovered.core.read_shared();
        let levels = &shared.keyspaces[&image.id()].levels;
        assert_eq!(levels.next_flush(), 2);
        assert!(levels.tickets().is_empty());
    }
    image.delete(b"key").unwrap();
    recovered.flush().unwrap();
    {
        let shared = recovered.core.read_shared();
        let levels = &shared.keyspaces[&image.id()].levels;
        assert_eq!(levels.tickets().len(), 1);
        assert_eq!(levels.tickets()[&2].accepted, 1 + 3 + ENTRY_OVERHEAD);
    }
    drop(image);
    recovered.close().unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ingestion_tickets_are_deterministic_across_delays_and_thread_counts() {
    let reference = replay(1, 0, true);
    for threads in [1, 2, 4] {
        for pattern in 0..3 {
            assert_eq!(
                replay(threads, pattern, true),
                reference,
                "threads={threads}, pattern={pattern}"
            );
        }
    }
}

#[test]
fn disjoint_ingestion_keeps_ticket_order_with_flusher_delay() {
    fn trace(delayed: bool, pending: u64) -> Tickets {
        let engine = Engine::in_memory(Options {
            memtable_size: ENTRY_OVERHEAD + 1 + 1 + 100,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("image").unwrap();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        *engine.core.before_flush_select.lock().unwrap() = Some(Arc::new(move || {
            ready_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
        }));
        for key in 0..=pending as u8 {
            ks.put(&[b'a' + key], &[key + 1; 100]).unwrap();
        }
        if !delayed {
            drain_group(&engine.core, &ready_rx, &release_tx, 0, pending);
        }
        let mut batch = WriteBatch::new();
        batch.put(&ks, b"x", &[3; 100]);
        batch.put(&ks, b"y", &[4; 100]);
        let before = engine.engine_stats().flushes;
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write(&batch).unwrap());
            if delayed {
                crate::test_support::wait_until(|| {
                    engine.core.cohorts.waits.load(Ordering::SeqCst) > 0
                });
                assert_eq!(engine.core.current_seq(), pending + 1);
                drain_group(&engine.core, &ready_rx, &release_tx, 0, pending);
            }
            writer.join().unwrap();
        });
        let waited = engine.engine_stats().flushes - before;
        assert_eq!(waited, if delayed { pending } else { 0 });
        eprintln!("delayed={delayed}, pending={pending}: ingestion waited {waited} flushes");
        *engine.core.before_flush_select.lock().unwrap() = None;
        engine.flush().unwrap();
        let image = tickets(&engine);
        let keys: Vec<_> = image[&ks.id()]
            .iter()
            .map(|(tag, _, records)| {
                (
                    *tag,
                    records.iter().map(|r| r.0.clone()).collect::<Vec<_>>(),
                )
            })
            .collect();
        let mut expected: Vec<_> = (0..pending)
            .map(|i| (i, vec![vec![b'a' + i as u8]]))
            .collect();
        expected.push((pending, vec![b"x".to_vec(), b"y".to_vec()]));
        expected.push((pending + 1, vec![vec![b'a' + pending as u8]]));
        assert_eq!(keys, expected);
        image
    }
    for pending in 1..=MAX_FROZEN_MEMTABLES as u64 {
        assert_eq!(trace(false, pending), trace(true, pending));
    }
}

#[test]
fn ingestion_drains_cohorts_outside_its_partitions() {
    let engine = Engine::in_memory(Options {
        partitions: Some(2),
        memtable_size: 512,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("image").unwrap();
    let key = |p| {
        (0..1000u32)
            .map(u32::to_be_bytes)
            .find(|key| ks.partition_of(key) == p)
            .unwrap()
    };
    let earlier = key(0);
    let ingested = key(1);
    ks.put(&earlier, b"earlier").unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *engine.core.before_flush_select.lock().unwrap() = Some(Arc::new(move || {
        ready_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
    }));
    engine.core.rotate_all(Some(0), 0, true, false);
    ready_rx.recv().unwrap();
    let mut batch = WriteBatch::new();
    batch.put(&ks, &ingested, &[1; 300]);
    batch.put(&ks, &ingested, &[2; 300]);
    std::thread::scope(|scope| {
        let ingest = scope.spawn(|| engine.write_seq(&batch).unwrap());
        crate::test_support::wait_until(|| engine.core.cohorts.waits.load(Ordering::SeqCst) > 0);
        let later = ks.put_seq(&earlier, b"later").unwrap();
        release_tx.send(()).unwrap();
        assert!(later < ingest.join().unwrap());
    });
    assert_eq!(engine.engine_stats().flushes, 1);
    *engine.core.before_flush_select.lock().unwrap() = None;
    engine.flush().unwrap();
    let image = tickets(&engine);
    assert_eq!(image[&ks.id()].len(), 3);
    assert_eq!(image[&ks.id()][0].2[0].0, earlier);
    assert_eq!(image[&ks.id()][1].2[0].0, ingested);
}

#[test]
fn memory_limited_ingestion_publishes_while_writers_wait_for_build_memory() {
    let engine = Engine::in_memory(Options {
        memtable_size: 512,
        memory_limit: Some(2 << 20),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("image").unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let core = Arc::clone(&engine.core);
    *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
        // Admission can wait for this build without holding a publication lock.
        assert!(core.usage_all().used > core.memory_limit.unwrap());
        ready_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
    }));
    let mut batch = WriteBatch::new();
    for key in 0..8192u32 {
        batch.put(&ks, &key.to_be_bytes(), &[7; 300]);
    }
    std::thread::scope(|scope| {
        let ingestion = scope.spawn(|| engine.write_seq(&batch).unwrap());
        ready_rx.recv().unwrap();
        let later = scope.spawn(|| ks.put_seq(b"later", b"admitted").unwrap());
        release_tx.send(()).unwrap();
        ingestion.join().unwrap();
        later.join().unwrap();
    });
    assert_eq!(ks.get(b"later").unwrap(), Some(b"admitted".to_vec()));
}

/// Finished runs are charged as runs, so between its build and publication an
/// ingestion holds only its workspace and key scratch. A writer at the
/// ceiling meanwhile waits for that charge to return rather than failing.
#[test]
fn a_full_writer_waits_for_an_ingestion_between_build_and_publication() {
    let engine = Engine::in_memory(Options {
        memtable_size: 512,
        memory_limit: Some(2 << 20),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("image").unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let core = Arc::clone(&engine.core);
    *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
        let ledger = core.chunks.ledger();
        assert_eq!(ledger.held(crate::ledger::Account::BuildOutput), 0);
        assert_eq!(ledger.parallel_workspace(), 0);
        assert!(core.usage_all().used > core.memory_limit.unwrap());
        ready_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
    }));
    let mut batch = WriteBatch::new();
    for key in 0..8192u32 {
        batch.put(&ks, &key.to_be_bytes(), &[7; 300]);
    }
    let ledger = Arc::clone(engine.core.chunks.ledger());
    std::thread::scope(|scope| {
        let ingestion = scope.spawn(|| engine.write_seq(&batch).unwrap());
        ready_rx.recv().unwrap();
        let waits = ledger.wait_count();
        let later = scope.spawn(|| ks.put_seq(b"later", b"admitted"));
        // The writer either parks on the ledger or returns while the
        // ingestion is held after its build.
        crate::test_support::wait_until(|| ledger.wait_count() > waits || later.is_finished());
        release_tx.send(()).unwrap();
        let ingested = ingestion.join().unwrap();
        let written = later.join().unwrap().unwrap();
        assert!(ingested < written);
    });
    assert_eq!(ks.get(b"later").unwrap(), Some(b"admitted".to_vec()));
}

fn ingestion_with_continuous_writers(memory_limit: Option<usize>) {
    for threads in [1, 2, 4] {
        for pending in 1..=MAX_FROZEN_MEMTABLES as u64 {
            let engine = Engine::in_memory(Options {
                partitions: Some(4),
                memtable_size: 4096,
                memory_limit,
                background_threads: threads,
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.keyspace("image").unwrap();
            let (ready_tx, ready_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let release_rx = Mutex::new(release_rx);
            *engine.core.before_flush_select.lock().unwrap() = Some(Arc::new(move || {
                ready_tx.send(()).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
            }));
            for cohort in 0..pending {
                ks.put(b"z-earlier", &[cohort as u8; 300]).unwrap();
                engine.core.rotate_all(Some(cohort), 0, true, false);
            }
            ready_rx.recv().unwrap();
            let accepted = engine.core.cohorts.current_epoch();
            let mut batch = WriteBatch::new();
            for key in 0..32u8 {
                batch.put(&ks, &[b'a', key], &[7; 300]);
            }
            let start = std::sync::Barrier::new(5);
            let stop = AtomicBool::new(false);
            let (written_tx, written_rx) = mpsc::channel();
            std::thread::scope(|scope| {
                let mut writers = Vec::new();
                for writer in 0..4u8 {
                    let written = written_tx.clone();
                    let (ks, start, stop) = (&ks, &start, &stop);
                    writers.push(scope.spawn(move || {
                        start.wait();
                        let mut writes = 0u64;
                        loop {
                            let mut key = [0; 10];
                            key[..2].copy_from_slice(&[b'z', writer]);
                            key[2..].copy_from_slice(&writes.to_be_bytes());
                            ks.put(&key, &[writer; 300]).unwrap();
                            writes += 1;
                            written.send(writer).unwrap();
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                        }
                        writes
                    }));
                }
                let waits = engine.core.cohorts.waits.load(Ordering::SeqCst);
                let ingestion = scope.spawn(|| engine.write_seq(&batch).unwrap());
                crate::test_support::wait_until(|| {
                    engine.core.cohorts.waits.load(Ordering::SeqCst) > waits
                });
                start.wait();
                // This write completes while an accepted cohort is still held.
                written_rx.recv().unwrap();
                for _ in 1..pending {
                    release_tx.send(()).unwrap();
                    ready_rx.recv().unwrap();
                }
                crate::test_support::wait_until(|| engine.core.cohorts.current_epoch() > accepted);
                release_tx.send(()).unwrap();
                // Hold the first later cohort: ingestion must finish without it.
                ready_rx.recv().unwrap();
                ingestion.join().unwrap();
                let later = engine.core.cohorts.current_epoch() - accepted;
                assert!(later > 0);
                assert_eq!(engine.engine_stats().flushes, accepted);
                assert!(
                    engine
                        .core
                        .cohorts
                        .visible()
                        .iter()
                        .any(|cohort| cohort.epoch > accepted)
                );
                stop.store(true, Ordering::Release);
                *engine.core.before_flush_select.lock().unwrap() = None;
                release_tx.send(()).unwrap();
                let writes: u64 = writers
                    .into_iter()
                    .map(|writer| {
                        let writes = writer.join().unwrap();
                        assert!(writes > 0);
                        writes
                    })
                    .sum();
                assert!(writes > 0);
                eprintln!(
                    "memory_limit={}, threads={threads}, accepted={accepted}: waited {accepted} cohorts, later frozen={later}, later waited=0, writer completions={writes}",
                    memory_limit.is_some()
                );
            });
            engine.flush().unwrap();
            for key in 0..32u8 {
                assert_eq!(ks.get(&[b'a', key]).unwrap(), Some(vec![7; 300]));
            }
        }
    }
}

#[test]
fn disjoint_ingestion_bounds_its_epoch_with_continuous_writers() {
    ingestion_with_continuous_writers(None);
}

#[test]
fn memory_limited_disjoint_ingestion_bounds_its_epoch_with_continuous_writers() {
    ingestion_with_continuous_writers(Some(64 << 20));
}
