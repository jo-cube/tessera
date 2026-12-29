use crate::engine::{
    Clock, Engine, ErrorKind, Keyspace, Options, Reader, Snapshot, UpdateError, WriteBatch,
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
        last_seq: Clock::MAX - 1,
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
fn a_multi_get_decodes_a_block_once_and_none_for_keys_in_tables() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"a", b"old").unwrap();
    ks.put(b"c", b"in a run").unwrap();
    engine.flush().unwrap();
    ks.put(b"a", b"in a table").unwrap();
    let mut reader = engine.reader();
    for (key, value, blocks) in [(b"a", &b"in a table"[..], 0), (b"c", b"in a run", 1)] {
        let found = multi(&mut reader, &ks, &[key; 100]);
        assert!(found.iter().all(|found| found.as_deref() == Some(value)));
        assert_eq!(reader.counters().blocks_loaded, blocks);
    }
    assert!(reader.multi_get::<&[u8]>(&ks, &[]).unwrap().is_empty());
}

#[test]
fn rejected_batches_and_memory_limited_ingestion_leave_no_partial_data_or_sequences() {
    use crate::engine::MAX_KEY_LEN;
    // A limit of 0, below the minimum option, set on the core: every write
    // and ingestion is refused.
    let options = Options::default();
    let mut core = crate::engine::Core::new(&options);
    core.memory_limit = Some(0);
    core.chunks.ledger().configure_limits(0, 0, Some(0), 0, 0);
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
    use crate::engine::MAX_KEY_LEN;
    const OPS: usize = 256;
    use std::collections::BTreeMap;
    use std::thread;

    fn engine() -> Engine {
        Engine::in_memory(Options::default()).unwrap()
    }

    fn key(i: usize) -> [u8; 4] {
        (i as u32).to_be_bytes()
    }

    #[test]
    fn the_last_operation_on_a_key_wins_within_each_call_of_concurrent_writers() {
        let engine = engine();
        let ks = engine.ks();
        // Four writers on the same keys: the last change of a key is the
        // last operation on it of one writer's last batch.
        const KEYS: usize = 12;
        const ROUNDS: usize = 40;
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
        drop_mid_call(engine(), OPS);
        drop_mid_call(
            Engine::in_memory(Options {
                memtable_size: 8192,
                ..Options::default()
            })
            .unwrap(),
            1_000,
        );
    }

    fn drop_mid_call(engine: Engine, operations: usize) {
        let kept = engine.keyspace("kept").unwrap();
        let doomed = engine.keyspace("doomed").unwrap();
        let mut batch = WriteBatch::new();
        for i in 0..operations {
            let ks = if i % 2 == 0 { &kept } else { &doomed };
            batch.put(ks, &key(i), b"value");
        }
        let partial = operations > OPS;
        let stop = engine
            .core
            .hooks
            .before_admit
            .stop_at(if partial { 2 } else { 1 });
        let error = thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write_each(&batch));
            stop.reached();
            assert!(engine.drop_keyspace("doomed").unwrap());
            let replacement = engine.keyspace("doomed").unwrap();
            stop.release();
            let error = writer.join().unwrap().unwrap_err();
            assert!(
                engine
                    .reader()
                    .range(&replacement, ..)
                    .next()
                    .unwrap()
                    .is_none()
            );
            error
        });
        assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
        let unapplied = error.unapplied_indices();
        assert_eq!(unapplied.len() < operations, partial);
        assert!(
            unapplied
                .iter()
                .copied()
                .eq((operations - unapplied.len())..operations)
        );
        assert!(unapplied.is_sorted());
        for i in (0..operations).step_by(2) {
            let applied = kept.get(&key(i)).unwrap().is_some();
            assert_eq!(applied, !unapplied.contains(&i), "position {i}");
        }
    }

    #[test]
    fn a_memory_refusal_mid_call_stops_it_with_the_exact_unapplied_positions() {
        let engine = Engine::in_memory(Options {
            memtable_size: 8 << 10,
            memory_limit: Some(64 << 20),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let mut batch = WriteBatch::new();
        for i in 0..OPS {
            batch.put(&ks, &key(i), b"value");
        }
        let ledger = engine.core.chunks.ledger();
        let (ceiling, reserve) = ledger.writer_limits();
        let stop = engine.core.hooks.before_admit.stop_at(2);
        let error = thread::scope(|scope| {
            let writer = scope.spawn(|| engine.write_each(&batch));
            stop.reached();
            let _pin = ledger.charge(crate::ledger::Account::Runs, ceiling + reserve);
            stop.release();
            writer.join().unwrap().unwrap_err()
        });
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);

        let unapplied = error.unapplied_indices();
        assert!(!unapplied.is_empty() && unapplied.len() < OPS);
        assert!(unapplied.iter().copied().eq((OPS - unapplied.len())..OPS));
        for i in 0..OPS {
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
        let before = engine.engine_stats().last_seq;
        let with_last = |last: &dyn Fn(&mut WriteBatch)| {
            let mut batch = WriteBatch::new();
            for i in 0..OPS - 1 {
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
            assert!(error.unapplied_indices().iter().copied().eq(0..OPS));
        }
        assert_eq!(engine.engine_stats().last_seq, before);
        for i in 0..OPS - 1 {
            assert!(ks.get(&key(i)).unwrap().is_none());
        }
        // Errors of other calls name no positions.
        let error = engine.write(&in_doomed).unwrap_err();
        assert!(error.unapplied_indices().is_empty());
    }

    #[test]
    fn a_batch_of_any_size_is_applied_once_in_input_order() {
        let engine = engine();
        let ks = engine.ks();
        engine.write_each(&WriteBatch::new()).unwrap();
        assert_eq!(engine.engine_stats().last_seq, 0);
        let mut model = BTreeMap::new();
        for operations in [OPS, OPS + 1, 5_000] {
            let mut batch = WriteBatch::new();
            for i in 0..operations {
                let k = key(i * 7 % 900);
                if i % 5 == 4 {
                    batch.delete(&ks, &k);
                    model.remove(&k);
                } else {
                    let value = format!("{operations}/{i}").into_bytes();
                    batch.put(&ks, &k, &value);
                    model.insert(k, value);
                }
            }
            engine.write_each(&batch).unwrap();
            for i in 0..900 {
                assert_eq!(ks.get(&key(i)).unwrap(), model.get(&key(i)).cloned(), "{i}");
            }
        }
    }
}
