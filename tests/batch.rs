use crate::engine::{
    Engine, ErrorKind, Keyspace, Options, Reader, Snapshot, UpdateError, WriteBatch,
};

/// `keys` through one multi-get, as owned values.
fn multi(
    reader: &mut Reader<'_>,
    ks: &Keyspace,
    keys: &[impl AsRef<[u8]>],
) -> Vec<Option<Vec<u8>>> {
    let values = reader.multi_get(ks, keys).unwrap();
    assert_eq!(values.len(), keys.len());
    values
        .iter()
        .map(|value| value.map(<[u8]>::to_vec))
        .collect()
}

fn value(snapshot: &Snapshot, ks: &Keyspace, key: &[u8]) -> Option<Vec<u8>> {
    snapshot.reader().get(ks, key).unwrap().map(<[u8]>::to_vec)
}

#[test]
fn batches_are_ordered_atomic_and_reusable() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"first");
    batch.put(&ks, b"b", b"second");
    batch.delete(&ks, b"a");
    batch.put(&ks, b"a", b"last");
    assert_eq!(batch.len(), 4);
    assert_eq!(engine.write_seq(&batch), Ok(4));
    let snapshot = engine.snapshot();
    batch.clear();
    assert!(batch.is_empty());
    assert_eq!(engine.write_seq(&batch), Ok(4));
    engine.write(&batch).unwrap();
    batch.delete(&ks, b"b");
    batch.put(&ks, b"c", b"new");
    assert_eq!(engine.write_seq(&batch), Ok(6));
    assert_eq!(value(&snapshot, &ks, b"a").unwrap(), b"last");
    assert!(ks.get(b"b").unwrap().is_none());
    assert_eq!(value(&snapshot, &ks, b"b").unwrap(), b"second");
}

#[test]
#[should_panic(expected = "sequence numbers are exhausted")]
fn a_batch_after_the_last_sequence_number_panics() {
    let engine = Engine::in_memory(Options {
        last_seq: u64::MAX - 1,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"a");
    batch.put(&ks, b"b", b"b");
    let _ = engine.write(&batch);
}

#[test]
fn readers_and_snapshots_see_whole_batches() {
    let engine = Engine::in_memory(Options {
        memtable_size: 1024,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut batch = WriteBatch::new();
            for round in 0..500u64 {
                batch.clear();
                for key in [b"a", b"b", b"c"] {
                    batch.put(&ks, key, &round.to_le_bytes());
                }
                engine.write(&batch).unwrap();
            }
        });
        let mut reader = engine.reader();
        for _ in 0..500 {
            let values = multi(&mut reader, &ks, &[b"a", b"b", b"c"]);
            assert!(values.windows(2).all(|pair| pair[0] == pair[1]));
            let snapshot = engine.snapshot();
            let a = value(&snapshot, &ks, b"a");
            let b = value(&snapshot, &ks, b"b");
            let c = value(&snapshot, &ks, b"c");
            assert_eq!(a, b);
            assert_eq!(b, c);
        }
        writer.join().unwrap();
    });
}

#[test]
fn ingestion_drains_overlapping_tables_and_keeps_snapshots() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"a", b"old").unwrap();
    ks.put(b"c", b"old").unwrap();
    let snapshot = engine.snapshot();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"ingested");
    batch.delete(&ks, b"c");
    assert_eq!(engine.ingest_sorted(&batch), Ok(3));
    assert_eq!(engine.engine_stats().active.charged, 0);
    assert!(engine.engine_stats().frozen.is_none());
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"ingested");
    assert!(ks.get(b"c").unwrap().is_none());
    assert_eq!(value(&snapshot, &ks, b"a").unwrap(), b"old");
    ks.put(b"a", b"after").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"after");
}

#[test]
fn nonoverlapping_ingestion_leaves_the_active_table_alone() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"z", b"active").unwrap();
    let before = engine.engine_stats().active;
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"one");
    batch.put(&ks, b"b", b"two");
    engine.ingest_sorted(&batch).unwrap();
    assert_eq!(engine.engine_stats().active, before);
    assert_eq!(engine.engine_stats().flushes, 0);
    assert_eq!(ks.get(b"z").unwrap().unwrap(), b"active");
    assert_eq!(ks.get(b"b").unwrap().unwrap(), b"two");
}

#[test]
fn a_sorted_batch_above_the_ingestion_threshold_is_ingested() {
    let engine = Engine::in_memory(Options {
        bulk_ingest_min: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"v");
    batch.put(&ks, b"b", b"w");
    assert_eq!(engine.write_seq(&batch), Ok(1));
    assert_eq!(engine.engine_stats().active.charged, 0);
    assert_eq!(engine.engine_stats().runs, 1);
    // Unsorted or duplicate keys go through the memtable.
    for keys in [[b"d", b"c"], [b"e", b"e"]] {
        batch.clear();
        for key in keys {
            batch.put(&ks, key, b"v");
        }
        engine.write(&batch).unwrap();
        assert!(engine.engine_stats().active.charged > 0);
        engine.flush().unwrap();
    }
    assert_eq!(ks.get(b"c").unwrap().unwrap(), b"v");
    assert_eq!(ks.get(b"e").unwrap().unwrap(), b"v");
}

#[test]
fn a_small_batch_keeps_snapshot_history_when_the_active_table_is_nearly_full() {
    let engine = Engine::in_memory(Options {
        memtable_size: 1024,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let old = [7; 750];
    ks.put(b"a", &old).unwrap();
    let snapshot = engine.snapshot();

    // The batch itself fits in the remaining budget, but copying the
    // snapshot's page would not. It must still apply as a single batch.
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"new");
    batch.put(&ks, b"b", b"added");
    assert_eq!(engine.write_seq(&batch), Ok(3));
    assert_eq!(ks.get(b"a").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(ks.get(b"b").unwrap().as_deref(), Some(&b"added"[..]));
    let mut reader = snapshot.reader();
    assert_eq!(reader.get(&ks, b"a").unwrap(), Some(old.as_slice()));
    assert_eq!(reader.get(&ks, b"b").unwrap(), None);
}

#[test]
fn oversized_unsorted_batches_keep_the_last_duplicate_and_publish_atomically() {
    let engine = Engine::in_memory(Options {
        memtable_size: 256,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    for index in 1..129 {
        engine.keyspace(&format!("unused-{index}")).unwrap();
    }
    let other = engine.keyspace("other").unwrap();
    for index in 130..256 {
        engine.keyspace(&format!("unused-{index}")).unwrap();
    }
    let third = engine.keyspace("third").unwrap();
    assert_eq!((ks.id(), other.id(), third.id()), (0, 129, 256));
    // ID 256 sorts before 129 by prefix. Its overlapping memtable key
    // must be found and drained before the new runs are published.
    third.put(&7u64.to_be_bytes(), b"before").unwrap();
    let mut batch = WriteBatch::new();
    for index in (0..40u64).rev() {
        batch.put(&ks, &index.to_be_bytes(), &index.to_le_bytes());
    }
    batch.put(&other, &7u64.to_be_bytes(), b"first");
    batch.put(&other, &3u64.to_be_bytes(), b"deleted");
    batch.put(&third, &7u64.to_be_bytes(), b"after");
    batch.delete(&other, &7u64.to_be_bytes());
    batch.delete(&other, &3u64.to_be_bytes());
    batch.put(&other, &7u64.to_be_bytes(), b"other");
    batch.delete(&ks, &7u64.to_be_bytes());
    batch.put(&ks, &3u64.to_be_bytes(), b"last");
    assert_eq!(engine.write_seq(&batch), Ok(2));
    assert_eq!(engine.engine_stats().active.charged, 0);
    assert!(ks.get(&7u64.to_be_bytes()).unwrap().is_none());
    assert_eq!(ks.get(&3u64.to_be_bytes()).unwrap().unwrap(), b"last");
    assert_eq!(other.get(&7u64.to_be_bytes()).unwrap().unwrap(), b"other");
    assert!(other.get(&3u64.to_be_bytes()).unwrap().is_none());
    assert_eq!(third.get(&7u64.to_be_bytes()).unwrap().unwrap(), b"after");
}

#[test]
fn multi_get_preserves_order_duplicates_misses_and_deletes_in_every_view() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    for (key, value) in [(b"a", b"old"), (b"b", b"old"), (b"c", b"old")] {
        ks.put(key, value).unwrap();
    }
    engine.flush().unwrap();
    ks.delete(b"b").unwrap();
    ks.put(b"c", b"new").unwrap();
    let snapshot = engine.snapshot();
    ks.put(b"a", b"later").unwrap();
    let keys: &[&[u8]] = &[b"c", b"missing", b"a", b"b", b"c", b"", b"a"];
    let expected: Vec<_> = keys.iter().map(|key| ks.get(key).unwrap()).collect();
    let mut reader = engine.reader();
    assert_eq!(multi(&mut reader, &ks, keys), expected);
    let expected: Vec<_> = keys.iter().map(|key| value(&snapshot, &ks, key)).collect();
    assert_eq!(multi(&mut snapshot.reader(), &ks, keys), expected);
    let before = reader.counters().blocks_loaded;
    assert!(
        multi(&mut reader, &ks, &[b"a"; 100])
            .iter()
            .all(|value| value.as_deref() == Some(&b"later"[..]))
    );
    assert_eq!(
        reader.counters().blocks_loaded,
        before,
        "memtable hits read no runs"
    );
    engine.flush().unwrap();
    let before = reader.counters().blocks_loaded;
    assert!(
        multi(&mut reader, &ks, &[b"c"; 100])
            .iter()
            .all(|value| value.as_deref() == Some(&b"new"[..]))
    );
    assert_eq!(
        reader.counters().blocks_loaded - before,
        1,
        "duplicate probes decode a block only once"
    );
    assert!(reader.multi_get::<&[u8]>(&ks, &[]).unwrap().is_empty());
}

#[test]
fn random_batches_ingestion_snapshots_and_multi_get_match_a_map() {
    use crate::engine::{CompactionPolicy, Compression, MergeWorkspace};
    use std::collections::BTreeMap;
    for seed in 1..=12u64 {
        let mut rng = seed;
        let mut next = |bound: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % bound
        };
        let engine = Engine::in_memory(Options {
            memtable_size: 2048,
            target_run_len: 512,
            bulk_ingest_min: Some(512),
            compression: if seed % 2 == 0 {
                Compression::Zstd
            } else {
                Compression::Uncompressed
            },
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let mut model = BTreeMap::<Vec<u8>, Vec<u8>>::new();
        let mut snapshots = Vec::new();
        let mut merge = MergeWorkspace::new();
        for round in 0..250u64 {
            match next(9) {
                0 => {
                    let key = next(80).to_be_bytes().to_vec();
                    let value = round.to_le_bytes().to_vec();
                    ks.put(&key, &value).unwrap();
                    model.insert(key, value);
                }
                1 => {
                    let key = next(80).to_be_bytes().to_vec();
                    ks.delete(&key).unwrap();
                    model.remove(&key);
                }
                2..=4 => {
                    let mut operations = Vec::new();
                    for _ in 0..2 + next(18) {
                        let key = next(80).to_be_bytes().to_vec();
                        let value =
                            (next(4) != 0).then(|| vec![round as u8; (next(160) + 1) as usize]);
                        operations.push((key, value));
                    }
                    let sorted = next(2) == 0;
                    if sorted {
                        operations.sort_by(|a, b| a.0.cmp(&b.0));
                        operations.dedup_by(|a, b| a.0 == b.0);
                    }
                    let mut batch = WriteBatch::new();
                    for (key, value) in &operations {
                        match value {
                            Some(value) => batch.put(&ks, key, value),
                            None => batch.delete(&ks, key),
                        }
                    }
                    if sorted {
                        engine.ingest_sorted(&batch).unwrap();
                    } else {
                        engine.write(&batch).unwrap();
                    }
                    for (key, value) in operations {
                        match value {
                            Some(value) => {
                                model.insert(key, value);
                            }
                            None => {
                                model.remove(&key);
                            }
                        }
                    }
                }
                5 => {
                    if snapshots.len() == 4 {
                        snapshots.remove(0);
                    }
                    snapshots.push((engine.snapshot(), model.clone()));
                }
                6 => {
                    engine.flush().unwrap();
                }
                7 => {
                    engine
                        .core
                        .compact(CompactionPolicy::default(), &mut merge)
                        .unwrap();
                }
                _ => {}
            }
            let mut keys: Vec<_> = (0..20).map(|_| next(100).to_be_bytes().to_vec()).collect();
            keys.push(keys[0].clone());
            keys.push(Vec::new());
            if round % 2 == 0 {
                keys.sort();
            }
            let expected: Vec<_> = keys.iter().map(|key| model.get(key).cloned()).collect();
            let gets: Vec<_> = keys.iter().map(|key| ks.get(key).unwrap()).collect();
            assert_eq!(gets, expected, "seed {seed} round {round}");
            assert_eq!(
                multi(&mut engine.reader(), &ks, &keys),
                expected,
                "seed {seed} round {round}"
            );
            for (snapshot, model) in &snapshots {
                let expected: Vec<_> = keys.iter().map(|key| model.get(key).cloned()).collect();
                assert_eq!(multi(&mut snapshot.reader(), &ks, &keys), expected);
            }
            if round % 25 == 0 {
                let snapshot = engine.snapshot();
                let mut reader = snapshot.reader();
                let mut scan = reader.range(&ks, ..);
                let mut actual = BTreeMap::new();
                while let Some((key, value)) = scan.next().unwrap() {
                    actual.insert(key.to_vec(), value.to_vec());
                }
                assert_eq!(actual, model);
            }
        }
        engine.flush().unwrap();
        engine.wait_for_compaction().unwrap();
    }
}

#[test]
fn rejected_batches_and_memory_limited_ingestion_leave_no_partial_data_or_sequences() {
    use crate::engine::MAX_KEY_LEN;
    // A limit of 0, below the minimum option, set on the core: every write
    // and ingestion is refused.
    let options = Options {
        background_compaction: None,
        ..Options::default()
    };
    let mut core = crate::engine::Core::new(&options);
    core.memory_limit = Some(0);
    core.policy = crate::engine::CompactionPolicy::for_memory(Some(0));
    core.configure_ledger();
    let engine = Engine::start(core, &options, None, None).unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", b"value");
    batch.put(&ks, b"b", b"value");
    assert!(matches!(
        engine.ingest_sorted(&batch),
        Err(UpdateError::MemoryLimit { .. })
    ));
    assert_eq!(
        engine.write(&batch).unwrap_err().kind(),
        ErrorKind::MemoryLimit
    );
    assert_eq!(engine.engine_stats().last_seq, 0);
    assert!(ks.get(b"a").unwrap().is_none());
    batch.put(&ks, &vec![b'x'; MAX_KEY_LEN + 1], b"bad");
    assert_eq!(
        engine.write(&batch).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(engine.engine_stats().last_seq, 0);
    assert!(ks.get(b"a").unwrap().is_none());
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    batch.clear();
    batch.put(&ks, b"a", b"value");
    batch.put(&ks, b"b", b"value");
    assert_eq!(engine.ingest_sorted(&batch), Ok(1));
}

mod write_each {
    use super::*;
    use crate::engine::each::MAX_SLICED_OPS;
    use crate::engine::{Error, MAX_KEY_LEN};
    use crate::test_support::{HANG_GUARD, Scratch};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;

    /// Four partitions and no background work, so a batch spans partitions
    /// and only the calls under test write.
    fn engine() -> Engine {
        Engine::in_memory(Options {
            partitions: Some(4),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap()
    }

    /// The same on the keys-first path, which splits batches of every size.
    fn keys_first_engine() -> Engine {
        let options = Options {
            partitions: Some(4),
            ..Options::default()
        };
        let mut core = crate::engine::Core::new(&options);
        core.enable_waves();
        Engine::start(core, &options, None, None).unwrap()
    }

    fn key(i: usize) -> [u8; 4] {
        (i as u32).to_be_bytes()
    }

    /// Holds the `nth` write-queue application (from 1) at its start until
    /// released, after signalling that it got there.
    fn pause_at_apply(engine: &Engine, nth: usize) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        let seen = AtomicUsize::new(0);
        *engine.core.before_queue_apply.lock().unwrap() = Some(Arc::new(move || {
            if seen.fetch_add(1, Ordering::SeqCst) + 1 == nth {
                entered_tx.send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(HANG_GUARD)
                    .expect("release");
            }
        }));
        (entered_rx, release_tx)
    }

    /// Counts write-queue applications.
    fn count_applies(engine: &Engine) -> Arc<AtomicUsize> {
        let count = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&count);
        *engine.core.before_queue_apply.lock().unwrap() = Some(Arc::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        count
    }

    fn unapplied(error: &Error) -> Vec<usize> {
        error.unapplied_indices().collect()
    }

    #[test]
    fn operations_on_one_key_apply_in_input_order_across_writers() {
        let engine = engine();
        let ks = engine.ks();
        let _other = engine.core.each_caller();
        // Alone: every key is put and deleted several times in one batch.
        let mut batch = WriteBatch::new();
        let mut model = BTreeMap::new();
        for i in 0..MAX_SLICED_OPS {
            let k = key(i * 7 % 10);
            if i % 5 == 4 {
                batch.delete(&ks, &k);
                model.remove(&k);
            } else {
                let value = format!("solo/{i}").into_bytes();
                batch.put(&ks, &k, &value);
                model.insert(k, value);
            }
        }
        let applies = count_applies(&engine);
        engine.write_each(&batch).unwrap();
        assert!(applies.load(Ordering::SeqCst) > 1, "the batch was sliced");
        for i in 0..10 {
            assert_eq!(ks.get(&key(i)).unwrap(), model.get(&key(i)).cloned(), "{i}");
        }
        // Four writers on the same keys: the last change of a key is the
        // last operation on it of one writer's last batch.
        const KEYS: usize = 12;
        const ROUNDS: usize = 40;
        const OPS: usize = MAX_SLICED_OPS;
        let position = |w: usize, i: usize| (i * 7 + w) % KEYS;
        thread::scope(|scope| {
            for w in 0..4 {
                let (engine, ks) = (&engine, &ks);
                scope.spawn(move || {
                    let mut batch = WriteBatch::new();
                    for round in 0..ROUNDS {
                        batch.clear();
                        for i in 0..OPS {
                            let value = format!("{w}/{round}/{i}");
                            batch.put(ks, &key(position(w, i)), value.as_bytes());
                        }
                        engine.write_each(&batch).unwrap();
                    }
                });
            }
        });
        for k in 0..KEYS {
            let lasts: Vec<_> = (0..4)
                .map(|w| {
                    let i = (0..OPS).rev().find(|&i| position(w, i) == k).unwrap();
                    format!("{w}/{}/{i}", ROUNDS - 1).into_bytes()
                })
                .collect();
            let value = ks.get(&key(k)).unwrap().unwrap();
            assert!(lasts.contains(&value), "key {k}");
        }
    }

    #[test]
    fn a_keyspace_dropped_mid_call_stops_it_with_the_exact_unapplied_positions() {
        drop_mid_call(engine(), MAX_SLICED_OPS);
        drop_mid_call(keys_first_engine(), 1_000);
    }

    fn drop_mid_call(engine: Engine, operations: usize) {
        let kept = engine.keyspace("kept").unwrap();
        let doomed = engine.keyspace("doomed").unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..operations {
            let ks = if i % 2 == 0 { &kept } else { &doomed };
            batch.put(ks, &key(i), b"value");
        }
        let _other = engine.core.each_caller();
        let (entered, release) = pause_at_apply(&engine, 2);
        let error = thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write_each(&batch));
            entered.recv_timeout(HANG_GUARD).unwrap();
            assert!(engine.drop_keyspace("doomed").unwrap());
            release.send(()).unwrap();
            writer.join().unwrap().unwrap_err()
        });
        assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
        let unapplied = unapplied(&error);
        assert!(
            !unapplied.is_empty() && unapplied.len() < operations,
            "{unapplied:?}"
        );
        assert!(unapplied.is_sorted());
        for i in (0..operations).step_by(2) {
            let applied = kept.get(&key(i)).unwrap().is_some();
            assert_eq!(applied, !unapplied.contains(&i), "position {i}");
        }
    }

    /// A slice that queues behind another writer of its partition applies its
    /// puts and deletes to each of its keyspaces in input order, or, if one
    /// of them is dropped while it waits, not at all.
    #[test]
    fn a_queued_slice_of_mixed_operations_applies_whole_or_is_reported_unapplied() {
        const KEYS: usize = MAX_SLICED_OPS.div_ceil(4);
        for drop_one in [false, true] {
            let engine = engine();
            let kept = engine.keyspace("kept").unwrap();
            let other = engine.keyspace("other").unwrap();
            let spaces = [&kept, &other];
            let mut model = BTreeMap::new();
            for i in 0..KEYS {
                for (s, ks) in spaces.iter().enumerate() {
                    ks.put(&key(i), b"old").unwrap();
                    model.insert((s, key(i)), b"old".to_vec());
                }
            }
            // Each key is changed twice in both keyspaces.
            let ops: Vec<_> = (0..MAX_SLICED_OPS)
                .map(|i| {
                    let value = (i % 3 != 2).then(|| format!("new/{i}").into_bytes());
                    (i % 2, key(i / 4), value)
                })
                .collect();
            let mut batch = WriteBatch::new();
            for (s, key, value) in &ops {
                match value {
                    Some(value) => batch.put(spaces[*s], key, value),
                    None => batch.delete(spaces[*s], key),
                }
            }

            // Another writer holds the partition of the first key.
            let held = engine.core.partition_of(&key(0));
            let blocker = (KEYS..)
                .map(key)
                .find(|key| engine.core.partition_of(key) == held)
                .unwrap();
            let (entered, release) = pause_at_apply(&engine, 1);
            let (queued_tx, queued) = mpsc::channel();
            *engine.core.after_queue_enqueue.lock().unwrap() = Some(Arc::new(move || {
                queued_tx.send(()).unwrap();
            }));
            let _other = engine.core.each_caller();
            let result = thread::scope(|scope| {
                let holder = scope.spawn(|| kept.put(&blocker, b"blocker"));
                entered.recv_timeout(HANG_GUARD).unwrap();
                let writer = scope.spawn(|| engine.write_each(&batch));
                queued.recv_timeout(HANG_GUARD).unwrap();
                if drop_one {
                    assert!(engine.drop_keyspace("other").unwrap());
                }
                release.send(()).unwrap();
                holder.join().unwrap().unwrap();
                writer.join().unwrap()
            });
            let grouped = engine.core.resources.grouped_writes.load(Ordering::SeqCst);
            assert_eq!(grouped, 2, "the holder applied the queued slice");

            let unapplied = match &result {
                Ok(()) => Vec::new(),
                Err(error) => {
                    assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
                    unapplied(error)
                }
            };
            assert_eq!(result.is_err(), drop_one);
            for (i, (s, key, value)) in ops.iter().enumerate() {
                if engine.core.partition_of(key) == held {
                    assert_eq!(unapplied.contains(&i), drop_one, "position {i}");
                }
                if !unapplied.contains(&i) {
                    match value {
                        Some(value) => model.insert((*s, *key), value.clone()),
                        None => model.remove(&(*s, *key)),
                    };
                }
            }
            // Positions of the dropped keyspace cannot be read back, but
            // they share their slice's fate with the kept keyspace's.
            for i in (0..MAX_SLICED_OPS - 1).step_by(2) {
                assert_eq!(unapplied.contains(&i), unapplied.contains(&(i + 1)), "{i}");
            }
            assert_eq!(kept.get(&blocker).unwrap().unwrap(), b"blocker");
            for (s, ks) in spaces.iter().enumerate().take(if drop_one { 1 } else { 2 }) {
                for i in 0..KEYS {
                    let expected = model.get(&(s, key(i))).cloned();
                    assert_eq!(ks.get(&key(i)).unwrap(), expected, "keyspace {s}, key {i}");
                }
            }
        }
    }

    #[test]
    fn a_memory_refusal_mid_call_stops_it_with_the_exact_unapplied_positions() {
        let engine = Engine::in_memory(Options {
            partitions: Some(4),
            memory_limit: Some(64 << 20),
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let mut batch = WriteBatch::new();
        for i in 0..MAX_SLICED_OPS {
            batch.put(&ks, &key(i), b"value");
        }
        let _other = engine.core.each_caller();
        // From the second slice on, usage sits above every writer limit.
        let ledger = Arc::clone(engine.core.chunks.ledger());
        let pin = Arc::new(Mutex::new(None));
        let pinned = Arc::clone(&pin);
        let seen = AtomicUsize::new(0);
        *engine.core.before_queue_apply.lock().unwrap() = Some(Arc::new(move || {
            if seen.fetch_add(1, Ordering::SeqCst) == 1 {
                let (ceiling, reserve) = ledger.writer_limits();
                let over = (ceiling + reserve).saturating_sub(ledger.used()) + 1;
                *pinned.lock().unwrap() = Some(ledger.charge(crate::ledger::Account::Runs, over));
            }
        }));
        let error = engine.write_each(&batch).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        drop(pin.lock().unwrap().take());
        let unapplied = unapplied(&error);
        assert!(
            !unapplied.is_empty() && unapplied.len() < MAX_SLICED_OPS,
            "{unapplied:?}"
        );
        for i in 0..MAX_SLICED_OPS {
            let applied = ks.get(&key(i)).unwrap().is_some();
            assert_eq!(applied, !unapplied.contains(&i), "position {i}");
        }
    }

    #[test]
    fn a_failed_check_before_writing_applies_nothing() {
        let engine = engine();
        let ks = engine.ks();
        let doomed = engine.keyspace("doomed").unwrap();
        let other = Engine::in_memory(Options::default()).unwrap();
        let foreign = other.keyspace("foreign").unwrap();
        let _other = engine.core.each_caller();
        let before = engine.engine_stats().last_seq;
        let with_last = |last: &dyn Fn(&mut WriteBatch)| {
            let mut batch = WriteBatch::new();
            for i in 0..MAX_SLICED_OPS - 1 {
                batch.put(&ks, &key(i), b"value");
            }
            last(&mut batch);
            batch
        };
        let too_long = with_last(&|b| b.put(&ks, &vec![b'k'; MAX_KEY_LEN + 1], b"v"));
        let in_foreign = with_last(&|b| b.put(&foreign, b"k", b"v"));
        let in_doomed = with_last(&|b| b.put(&doomed, b"k", b"v"));
        assert!(engine.drop_keyspace("doomed").unwrap());
        for (batch, kind) in [
            (&too_long, ErrorKind::InvalidInput),
            (&in_foreign, ErrorKind::UnknownKeyspace),
            (&in_doomed, ErrorKind::KeyspaceDropped),
        ] {
            let error = engine.write_each(batch).unwrap_err();
            assert_eq!(error.kind(), kind);
            assert_eq!(unapplied(&error), (0..MAX_SLICED_OPS).collect::<Vec<_>>());
        }
        assert_eq!(engine.engine_stats().last_seq, before);
        for i in 0..MAX_SLICED_OPS - 1 {
            assert!(ks.get(&key(i)).unwrap().is_none());
        }
        // Errors of other calls name no positions.
        let error = engine.write(&in_doomed).unwrap_err();
        assert_eq!(unapplied(&error), Vec::<usize>::new());
    }

    #[test]
    fn a_snapshot_taken_mid_call_holds_whole_slices() {
        let engine = engine();
        let ks = engine.ks();
        let mut batch = WriteBatch::new();
        for i in 0..MAX_SLICED_OPS {
            batch.put(&ks, &key(i), b"old");
        }
        engine.write(&batch).unwrap();
        batch.clear();
        for i in 0..MAX_SLICED_OPS {
            batch.put(&ks, &key(i), b"new");
        }
        let _other = engine.core.each_caller();
        let (entered, release) = pause_at_apply(&engine, 3);
        let snapshot = thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write_each(&batch));
            entered.recv_timeout(HANG_GUARD).unwrap();
            let snapshot = engine.snapshot();
            release.send(()).unwrap();
            writer.join().unwrap().unwrap();
            snapshot
        });
        let mut by_partition = BTreeMap::<usize, Vec<bool>>::new();
        for i in 0..MAX_SLICED_OPS {
            let new = value(&snapshot, &ks, &key(i)).unwrap() == b"new";
            by_partition
                .entry(engine.core.partition_of(&key(i)))
                .or_default()
                .push(new);
        }
        assert_eq!(by_partition.len(), 4);
        let whole: Vec<bool> = by_partition
            .values()
            .map(|seen| {
                assert!(seen.iter().all(|&new| new == seen[0]), "a torn slice");
                seen[0]
            })
            .collect();
        assert_eq!(whole.iter().filter(|&&new| new).count(), 2, "{whole:?}");
        for i in 0..MAX_SLICED_OPS {
            assert_eq!(ks.get(&key(i)).unwrap().as_deref(), Some(&b"new"[..]));
        }
    }

    #[test]
    fn a_checkpoint_after_success_holds_every_operation() {
        let engine = engine();
        let a = engine.keyspace("a").unwrap();
        let b = engine.keyspace("b").unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..MAX_SLICED_OPS {
            let ks = if i % 3 == 0 { &a } else { &b };
            batch.put(ks, &key(i), format!("v{i}").as_bytes());
        }
        {
            let _other = engine.core.each_caller();
            engine.write_each(&batch).unwrap();
        }
        let scratch = Scratch::new("write-each");
        engine.checkpoint_to(&scratch.0).unwrap();
        drop(engine);
        let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
        let (a, b) = (
            reopened.keyspace("a").unwrap(),
            reopened.keyspace("b").unwrap(),
        );
        for i in 0..MAX_SLICED_OPS {
            let ks = if i % 3 == 0 { &a } else { &b };
            assert_eq!(
                ks.get(&key(i)).unwrap(),
                Some(format!("v{i}").into_bytes()),
                "{i}"
            );
        }
    }

    #[test]
    fn an_empty_batch_changes_nothing() {
        let engine = engine();
        let _other = engine.core.each_caller();
        let before = engine.engine_stats().last_seq;
        engine.write_each(&WriteBatch::new()).unwrap();
        assert_eq!(engine.engine_stats().last_seq, before);
    }

    #[test]
    fn lone_and_concurrent_calls_agree_with_write() {
        let mut results = Vec::new();
        for how in ["write", "alone", "sliced"] {
            let engine = engine();
            let a = engine.keyspace("a").unwrap();
            let b = engine.keyspace("b").unwrap();
            let mut batch = WriteBatch::new();
            for i in 0..MAX_SLICED_OPS {
                let ks = if i % 2 == 0 { &a } else { &b };
                let k = key(i % 9);
                if i % 7 == 3 {
                    batch.delete(ks, &k);
                } else {
                    batch.put(ks, &k, format!("v{i}").as_bytes());
                }
            }
            let applies = count_applies(&engine);
            match how {
                "write" => engine.write(&batch).unwrap(),
                "alone" => engine.write_each(&batch).unwrap(),
                _ => {
                    let _other = engine.core.each_caller();
                    engine.write_each(&batch).unwrap();
                }
            }
            let applies = applies.load(Ordering::SeqCst);
            let sliced = how == "sliced" || (how == "alone" && engine.core.waves.is_some());
            assert_eq!(applies > 0, sliced, "{how}: {applies}");
            let contents: Vec<_> = (0..9)
                .map(|i| (a.get(&key(i)).unwrap(), b.get(&key(i)).unwrap()))
                .collect();
            results.push((engine.engine_stats().last_seq, contents));
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0], results[2]);
    }

    /// On the keys-first path a lone call splits its batch too, whatever its
    /// size, and the result is that of the operations in order.
    #[test]
    fn a_large_batch_is_split_without_another_caller() {
        let engine = keys_first_engine();
        let ks = engine.ks();
        let mut model = BTreeMap::new();
        let mut batch = WriteBatch::new();
        for i in 0..5_000 {
            let k = key(i * 7 % 900);
            if i % 5 == 4 {
                batch.delete(&ks, &k);
                model.remove(&k);
            } else {
                let value = format!("{i}").into_bytes();
                batch.put(&ks, &k, &value);
                model.insert(k, value);
            }
        }
        let applies = count_applies(&engine);
        engine.write_each(&batch).unwrap();
        assert_eq!(applies.load(Ordering::SeqCst), 4, "once per partition");
        for i in 0..900 {
            assert_eq!(ks.get(&key(i)).unwrap(), model.get(&key(i)).cloned(), "{i}");
        }
    }

    #[test]
    fn a_batch_at_the_slicing_boundary_respects_the_partition_policy() {
        let engine = engine();
        let ks = engine.ks();
        let _other = engine.core.each_caller();
        let applies = count_applies(&engine);
        for (ops, sliced) in [(MAX_SLICED_OPS, true), (MAX_SLICED_OPS + 1, false)] {
            let mut batch = WriteBatch::new();
            for i in 0..ops {
                batch.put(&ks, &key(i), format!("{ops}").as_bytes());
            }
            engine.write_each(&batch).unwrap();
            assert_eq!(
                applies.swap(0, Ordering::SeqCst) > 0,
                sliced || engine.core.waves.is_some(),
                "{ops}"
            );
            for i in 0..ops {
                let value = format!("{ops}").into_bytes();
                assert_eq!(ks.get(&key(i)).unwrap(), Some(value), "{ops}: {i}");
            }
        }
    }
}
