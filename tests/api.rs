//! The public handles end to end: keyspaces, batches, readers and their
//! range scans against a `BTreeMap` oracle, pooled buffers, error kinds,
//! directories and their lock, checkpoints and close.

use std::collections::BTreeMap;
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crate::engine::{Engine, ErrorKind, Keyspace, Options, WriteBatch};
use crate::{MAX_KEY_LEN, MAX_METADATA_LEN, MAX_VALUE_LEN};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// What a scan found, and the bounds the oracle applies.
type Case<'a> = (Model, Bound<&'a [u8]>, Bound<&'a [u8]>);

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("tessera-api-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn collect(mut scan: crate::Scan<'_>) -> Model {
    let mut out = Model::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.insert(key.to_vec(), value.to_vec());
    }
    out
}

fn oracle(model: &Model, start: Bound<&[u8]>, end: Bound<&[u8]>) -> Model {
    let inverted = match (start, end) {
        (Included(a) | Excluded(a), Included(b) | Excluded(b)) => {
            a > b || (a == b && !matches!((start, end), (Included(_), Included(_))))
        }
        _ => false,
    };
    if inverted {
        return Model::new();
    }
    model
        .range::<[u8], _>((start, end))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Keys of two to five bytes from a small alphabet, so that bounds often
/// equal, neighbour or fall between stored keys.
fn random_key(state: &mut u64) -> Vec<u8> {
    let mut next = || {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    };
    let len = 2 + next() % 4;
    (0..len).map(|_| b"abcde"[(next() % 5) as usize]).collect()
}

/// An engine whose keys spread over flushed runs of many small blocks, a
/// frozen-then-flushed table with deletes, and the active memtable.
fn layered() -> (Engine, Keyspace, Model) {
    let engine = Engine::in_memory(Options {
        block_size: 64,
        target_run_len: 64,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("data").unwrap();
    let mut model = Model::new();
    let mut state = 0x2545_f491_4f6c_dd1d;
    for round in 0..4u8 {
        for _ in 0..300 {
            let key = random_key(&mut state);
            if state % 7 == 0 {
                ks.delete(&key).unwrap();
                model.remove(&key);
            } else {
                let value = [&key[..], &[round]].concat();
                ks.put(&key, &value).unwrap();
                model.insert(key, value);
            }
        }
        if round < 3 {
            engine.flush().unwrap();
        }
    }
    assert!(engine.engine_stats().runs >= 3);
    (engine, ks, model)
}

#[test]
fn every_range_form_matches_the_oracle_across_blocks_runs_and_memtables() {
    let (engine, ks, model) = layered();
    let snapshot = engine.snapshot();
    let mut state = 0x9e37_79b9_7f4a_7c15;
    for latest in [true, false] {
        let mut reader = if latest {
            engine.reader()
        } else {
            snapshot.reader()
        };
        assert_eq!(collect(reader.range(&ks, ..)), model);
        assert_eq!(collect(reader.prefix(&ks, b"")), model);
        for _ in 0..150 {
            let (a, b) = (random_key(&mut state), random_key(&mut state));
            let (a, b) = (&a[..], &b[..]);
            let cases: [Case<'_>; 9] = [
                (collect(reader.range(&ks, a..b)), Included(a), Excluded(b)),
                (collect(reader.range(&ks, a..=b)), Included(a), Included(b)),
                (collect(reader.range(&ks, a..)), Included(a), Unbounded),
                (collect(reader.range(&ks, ..b)), Unbounded, Excluded(b)),
                (collect(reader.range(&ks, ..=b)), Unbounded, Included(b)),
                (
                    collect(reader.range(&ks, (Excluded(a), Excluded(b)))),
                    Excluded(a),
                    Excluded(b),
                ),
                (
                    collect(reader.range(&ks, (Excluded(a), Included(b)))),
                    Excluded(a),
                    Included(b),
                ),
                (
                    collect(reader.range(&ks, (Excluded(a), Unbounded))),
                    Excluded(a),
                    Unbounded,
                ),
                (collect(reader.range(&ks, a..a)), Included(a), Excluded(a)),
            ];
            for (found, start, end) in cases {
                assert_eq!(found, oracle(&model, start, end), "{start:?}..{end:?}");
            }
            let prefix = &a[..2];
            let expected: Model = model
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            assert_eq!(collect(reader.prefix(&ks, prefix)), expected);
        }
    }
}

#[test]
fn empty_inverted_and_owned_ranges() {
    let (engine, ks, model) = layered();
    let mut reader = engine.reader();
    assert!(collect(reader.range(&ks, &b"c"[..]..&b"b"[..])).is_empty());
    assert!(collect(reader.range(&ks, &b"c"[..]..=&b"b"[..])).is_empty());
    assert!(collect(reader.range(&ks, (Excluded(&b"cc"[..]), Excluded(&b"cc"[..])))).is_empty());
    assert!(collect(reader.range(&ks, (Excluded(&b"cc"[..]), Included(&b"cc"[..])))).is_empty());
    assert!(collect(reader.range(&ks, &b"f"[..]..)).is_empty());
    assert!(collect(reader.range(&ks, ..&b""[..])).is_empty());
    assert!(collect(reader.prefix(&ks, b"z")).is_empty());
    // Owned bounds, and an upper bound longer than any key.
    let long = vec![b'e'; MAX_KEY_LEN + 10];
    assert_eq!(collect(reader.range(&ks, b"a".to_vec()..long)), model);
    let first = model.keys().next().unwrap().clone();
    assert_eq!(
        collect(reader.range(&ks, first.clone()..=first.clone())).len(),
        1
    );
    // A scan that has ended keeps ending.
    let mut scan = reader.range(&ks, &b"f"[..]..);
    assert_eq!(scan.next().unwrap(), None);
    assert_eq!(scan.next().unwrap(), None);
    drop(scan);
    // An empty keyspace scans empty.
    let other = Engine::in_memory(Options::default()).unwrap();
    let empty = other.keyspace("empty").unwrap();
    assert!(collect(other.reader().range(&empty, ..)).is_empty());
}

/// Each batch writes `a/i` and `b/i` together; every scan of the latest
/// state sees both or neither, and reads one state from start to end even
/// while writers run.
#[test]
fn a_latest_state_scan_pins_one_state_while_writers_run() {
    let engine = Engine::in_memory(Options {
        memtable_size: 64 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("pairs").unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let writer = {
        let (engine, ks, done) = (engine.clone(), ks.clone(), Arc::clone(&done));
        thread::spawn(move || {
            let mut batch = WriteBatch::new();
            for i in 0..4_000u32 {
                batch.clear();
                let value = i.to_be_bytes();
                batch.put(&ks, format!("a/{i:05}").as_bytes(), &value);
                batch.put(&ks, format!("b/{i:05}").as_bytes(), &value);
                engine.write(&batch).unwrap();
                if i % 1_000 == 999 {
                    engine.flush().unwrap();
                }
            }
            done.store(true, Ordering::Release);
        })
    };
    let mut reader = engine.reader();
    let mut scans = 0;
    loop {
        let finished = done.load(Ordering::Acquire);
        let seen = collect(reader.range(&ks, ..));
        let a: Vec<_> = seen.keys().filter(|key| key.starts_with(b"a/")).collect();
        let b: Vec<_> = seen.keys().filter(|key| key.starts_with(b"b/")).collect();
        assert_eq!(a.len(), b.len(), "scan {scans}");
        for (a, b) in a.iter().zip(&b) {
            assert_eq!(a[2..], b[2..]);
        }
        scans += 1;
        if finished {
            assert_eq!(seen.len(), 8_000);
            break;
        }
    }
    writer.join().unwrap();
    assert!(scans > 1);
}

#[test]
fn multi_get_keeps_input_order_and_reuses_its_result_vector() {
    let (engine, ks, model) = layered();
    let mut keys: Vec<Vec<u8>> = model.keys().rev().take(50).cloned().collect();
    keys.push(b"missing".to_vec());
    keys.push(keys[0].clone());
    let expected: Vec<Option<Vec<u8>>> = keys.iter().map(|key| model.get(key).cloned()).collect();
    let snapshot = engine.snapshot();
    for latest in [true, false] {
        let mut reader = if latest {
            engine.reader()
        } else {
            snapshot.reader()
        };
        let found: Vec<_> = reader
            .multi_get(&ks, &keys)
            .unwrap()
            .iter()
            .map(|value| value.map(<[u8]>::to_vec))
            .collect();
        assert_eq!(found, expected);
        let capacity = reader.result_capacity();
        assert!(capacity >= keys.len());
        for _ in 0..3 {
            assert_eq!(reader.multi_get(&ks, &keys).unwrap().len(), keys.len());
            assert_eq!(reader.result_capacity(), capacity);
        }
        assert!(reader.multi_get(&ks, &[] as &[&[u8]]).unwrap().is_empty());
        assert_eq!(reader.result_capacity(), capacity);
    }
}

#[test]
fn readers_return_their_buffers_to_the_pool() {
    let (engine, ks, _) = layered();
    let pool = &engine.core.reader_pool;
    let free = pool.len();
    let mut reader = engine.reader();
    assert_eq!(pool.len(), free.saturating_sub(1));
    reader.get(&ks, b"zzzz").unwrap();
    for key in [&b"aa"[..], b"bb", b"cc"] {
        reader.get(&ks, key).unwrap();
    }
    let buffer = reader.value_buffer();
    drop(reader);
    let after = pool.len();
    assert!(after >= 1);
    // The next reader takes the buffers the last one returned.
    let reader = engine.reader();
    assert_eq!(reader.value_buffer(), buffer);
    assert_eq!(pool.len(), after - 1);
    drop(reader);
    // Snapshot readers share the engine's pool.
    let snapshot = engine.snapshot();
    let reader = snapshot.reader();
    assert_eq!(reader.value_buffer(), buffer);
    drop(reader);
    // `Keyspace::get` uses a pooled reader and leaves the pool as it was.
    let before = pool.len();
    ks.get(b"aa").unwrap();
    assert_eq!(pool.len(), before);
}

#[test]
fn error_kinds_by_failure() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("one").unwrap();
    let kind = |result: crate::Result<()>| result.unwrap_err().kind();

    for name in [
        "",
        "has space",
        "slash/",
        &"n".repeat(crate::MAX_KEYSPACE_NAME_LEN + 1),
    ] {
        assert_eq!(
            engine.keyspace(name).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            engine
                .keyspace_with(name, crate::KeyspaceOptions::default())
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            engine.drop_keyspace(name).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let max_name = "n".repeat(crate::MAX_KEYSPACE_NAME_LEN);
    let longest = engine.keyspace(&max_name).unwrap();
    assert_eq!(longest.name(), max_name);

    let long_key = vec![0; MAX_KEY_LEN + 1];
    assert_eq!(kind(ks.put(&long_key, b"")), ErrorKind::InvalidInput);
    assert_eq!(kind(ks.delete(&long_key)), ErrorKind::InvalidInput);
    assert_eq!(
        kind(ks.put(b"k", &vec![0; MAX_VALUE_LEN + 1])),
        ErrorKind::InvalidInput
    );
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"fine", b"");
    batch.put(&ks, &long_key, b"");
    assert_eq!(kind(engine.write(&batch)), ErrorKind::InvalidInput);
    assert_eq!(ks.get(b"fine").unwrap(), None);

    // A keyspace of another engine.
    let other = Engine::in_memory(Options::default()).unwrap();
    let foreign = other.keyspace("one").unwrap();
    let mut reader = engine.reader();
    assert_eq!(
        reader.get(&foreign, b"k").unwrap_err().kind(),
        ErrorKind::UnknownKeyspace
    );
    assert_eq!(
        reader.multi_get(&foreign, &[b"k"]).unwrap_err().kind(),
        ErrorKind::UnknownKeyspace
    );
    assert_eq!(
        reader.range(&foreign, ..).next().unwrap_err().kind(),
        ErrorKind::UnknownKeyspace
    );
    drop(reader);
    let snapshot = engine.snapshot();
    assert_eq!(
        snapshot.reader().get(&foreign, b"k").unwrap_err().kind(),
        ErrorKind::UnknownKeyspace
    );
    batch.clear();
    batch.put(&foreign, b"k", b"v");
    assert_eq!(kind(engine.write(&batch)), ErrorKind::UnknownKeyspace);

    // Options outside their range.
    for options in [
        Options {
            block_size: 0,
            ..Options::default()
        },
        Options {
            background_threads: 0,
            ..Options::default()
        },
    ] {
        assert_eq!(
            Engine::in_memory(options).unwrap_err().kind(),
            ErrorKind::Config
        );
    }

    // Checkpoints need a directory, and metadata has a limit.
    assert_eq!(kind(engine.checkpoint()), ErrorKind::Config);
    assert_eq!(kind(engine.checkpoint_with(b"m")), ErrorKind::Config);
    assert_eq!(engine.path(), None);
    let scratch = Scratch::new("errors");
    let on_disk = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(
        kind(on_disk.checkpoint_with(&vec![0; MAX_METADATA_LEN + 1])),
        ErrorKind::InvalidInput
    );
    assert_eq!(on_disk.metadata(), None);
}

#[test]
fn a_dropped_keyspace_refuses_its_handles_and_its_name_can_be_reused() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let users = engine.keyspace("users").unwrap();
    users.put(b"k", b"v1").unwrap();
    assert_eq!(
        engine.keyspace("users").unwrap().get(b"k").unwrap(),
        Some(b"v1".to_vec())
    );
    let before = engine.snapshot();
    assert!(engine.drop_keyspace("users").unwrap());
    assert!(!engine.drop_keyspace("users").unwrap());
    assert!(!engine.drop_keyspace("never").unwrap());
    assert!(engine.keyspaces().is_empty());

    let dropped = |result: crate::Result<()>| result.unwrap_err().kind();
    assert_eq!(dropped(users.put(b"k", b"v")), ErrorKind::KeyspaceDropped);
    assert_eq!(dropped(users.delete(b"k")), ErrorKind::KeyspaceDropped);
    assert_eq!(
        users.get(b"k").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(
        users.stats().unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    let mut batch = WriteBatch::new();
    batch.put(&users, b"k", b"v");
    assert_eq!(dropped(engine.write(&batch)), ErrorKind::KeyspaceDropped);
    assert_eq!(
        engine.reader().range(&users, ..).next().unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    // A snapshot taken before the drop still reads it.
    assert_eq!(before.reader().get(&users, b"k").unwrap(), Some(&b"v1"[..]));

    // The name is free again, for a keyspace that starts empty; a snapshot
    // older than it sees it empty.
    let again = engine.keyspace("users").unwrap();
    assert_eq!(again.get(b"k").unwrap(), None);
    again.put(b"k", b"v2").unwrap();
    assert_eq!(before.reader().get(&again, b"k").unwrap(), None);
    assert!(collect(before.reader().range(&again, ..)).is_empty());
    assert!(before.reader().multi_get(&again, &[b"k"]).unwrap()[0].is_none());
    assert_eq!(dropped(users.put(b"k", b"v")), ErrorKind::KeyspaceDropped);
    assert_eq!(engine.keyspaces(), ["users"]);
    engine.keyspace("orders").unwrap();
    assert_eq!(engine.keyspaces(), ["orders", "users"]);
}

#[test]
fn existing_keyspace_finds_a_keyspace_and_never_creates_one() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    assert!(engine.existing_keyspace("users").unwrap().is_none());
    assert!(engine.keyspaces().is_empty());

    let users = engine.keyspace("users").unwrap();
    users.put(b"k", b"v").unwrap();
    let found = engine.existing_keyspace("users").unwrap().unwrap();
    assert_eq!(found.name(), "users");
    assert_eq!(found.get(b"k").unwrap(), Some(b"v".to_vec()));
    found.put(b"j", b"w").unwrap();
    assert_eq!(users.get(b"j").unwrap(), Some(b"w".to_vec()));

    // Names compare exactly, and a bad name is refused rather than missing.
    assert!(engine.existing_keyspace("Users").unwrap().is_none());
    let long = "n".repeat(crate::MAX_KEYSPACE_NAME_LEN + 1);
    for name in ["", "a b", "ü", &long] {
        assert_eq!(
            engine.existing_keyspace(name).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    assert_eq!(engine.keyspaces(), ["users"]);
}

#[test]
fn existing_keyspace_misses_a_dropped_keyspace_until_it_is_recreated() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let users = engine.keyspace("users").unwrap();
    users.put(b"k", b"v1").unwrap();
    assert!(engine.drop_keyspace("users").unwrap());
    assert!(engine.existing_keyspace("users").unwrap().is_none());
    assert!(engine.keyspaces().is_empty());

    engine.keyspace("users").unwrap();
    let again = engine.existing_keyspace("users").unwrap().unwrap();
    assert_eq!(again.get(b"k").unwrap(), None);
    assert_eq!(
        users.get(b"k").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
}

#[test]
fn existing_keyspace_finds_checkpointed_keyspaces_after_reopening() {
    let scratch = Scratch::new("existing");
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    engine.keyspace("kept").unwrap().put(b"k", b"v").unwrap();
    engine.keyspace("empty").unwrap();
    engine.checkpoint().unwrap();
    engine.keyspace("unsaved").unwrap();
    engine.close().unwrap();

    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    let kept = engine.existing_keyspace("kept").unwrap().unwrap();
    assert_eq!(kept.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert!(engine.existing_keyspace("empty").unwrap().is_some());
    assert!(engine.existing_keyspace("unsaved").unwrap().is_none());
    assert_eq!(engine.keyspaces(), ["empty", "kept"]);
    engine.close().unwrap();
}

#[test]
fn existing_keyspace_returns_a_keyspace_an_older_snapshot_reads_as_empty() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let before = engine.snapshot();
    engine.keyspace("late").unwrap().put(b"k", b"v").unwrap();

    let late = engine.existing_keyspace("late").unwrap().unwrap();
    assert_eq!(late.get(b"k").unwrap(), Some(b"v".to_vec()));
    assert_eq!(before.reader().get(&late, b"k").unwrap(), None);
    assert!(collect(before.reader().range(&late, ..)).is_empty());
    assert_eq!(
        engine.snapshot().reader().get(&late, b"k").unwrap(),
        Some(&b"v"[..])
    );
}

#[test]
fn stats_cover_each_live_keyspace() {
    let (engine, ks, _) = layered();
    let stats = engine.stats();
    assert_eq!(stats.memory_limit, None);
    assert!(stats.memory_used >= stats.stored_bytes);
    assert_eq!(stats.keyspaces.len(), 1);
    assert_eq!(stats.keyspaces[0].name, "data");
    assert_eq!(stats.keyspaces[0].stored_bytes, stats.stored_bytes);
    assert_eq!(stats.keyspaces[0].logical_bytes, stats.logical_bytes);
    assert_eq!(ks.stats().unwrap(), stats.keyspaces[0]);
    assert!(stats.stored_bytes > 0);
    assert!(stats.logical_bytes > 0);

    // Exact logical_bytes through memtables, updates, tombstones, compaction,
    // bulk ingestion, checkpoint/recovery and a dropped keyspace.
    let scratch = Scratch::new("logical_bytes");
    let options = Options {
        memtable_size: 4 << 10,
        ..Options::default()
    };
    let engine = Engine::open(&scratch.0, options).unwrap();
    let a = engine.keyspace("a").unwrap();
    let b = engine.keyspace("b").unwrap();

    // Memtable writes are excluded from stored_bytes and logical_bytes.
    a.put(b"k1", b"alpha").unwrap();
    a.put(b"k2", b"bravo").unwrap();
    assert_eq!(engine.stats().logical_bytes, 0);
    assert_eq!(a.stats().unwrap().logical_bytes, 0);

    // Flushing moves records into runs: exact key + value bytes.
    engine.flush().unwrap();
    let run1 = (2 + 5) + (2 + 5);
    assert_eq!(a.stats().unwrap().logical_bytes, run1);
    assert_eq!(engine.stats().logical_bytes, run1);

    // A second flush keeps both versions and the tombstone's key.
    a.put(b"k1", b"updated").unwrap();
    a.delete(b"k2").unwrap();
    engine.flush().unwrap();
    let run2 = (2 + 7) + 2;
    assert_eq!(a.stats().unwrap().logical_bytes, run1 + run2);
    assert_eq!(engine.stats().logical_bytes, run1 + run2);

    // Compaction drops the overwritten version and the tombstone.
    engine.wait_for_compaction().unwrap();
    let live_a = 2 + 7;
    assert_eq!(a.stats().unwrap().logical_bytes, live_a);
    assert_eq!(engine.stats().logical_bytes, live_a);

    // Bulk ingestion publishes directly as a run.
    let mut batch = WriteBatch::new();
    let mut ingested_b = 0usize;
    for i in 0..100u32 {
        let key = format!("ing/{i:03}");
        let val = format!("value-{i:03}-padding-for-bulk-ingest-threshold");
        ingested_b += key.len() + val.len();
        batch.put(&b, key.as_bytes(), val.as_bytes());
    }
    engine.write(&batch).unwrap();
    assert_eq!(b.stats().unwrap().logical_bytes, ingested_b);
    assert_eq!(engine.stats().logical_bytes, live_a + ingested_b);

    // Checkpoint and recovery preserve exact logical_bytes.
    engine.checkpoint().unwrap();
    drop(a);
    drop(b);
    engine.close().unwrap();
    let recovered = Engine::open(&scratch.0, options).unwrap();
    let a = recovered.keyspace("a").unwrap();
    let b = recovered.keyspace("b").unwrap();
    assert_eq!(a.stats().unwrap().logical_bytes, live_a);
    assert_eq!(b.stats().unwrap().logical_bytes, ingested_b);
    assert_eq!(recovered.stats().logical_bytes, live_a + ingested_b);

    // Dropping a keyspace removes its logical_bytes from Stats.
    drop(b);
    assert!(recovered.drop_keyspace("b").unwrap());
    assert_eq!(recovered.stats().logical_bytes, live_a);
    assert_eq!(a.stats().unwrap().logical_bytes, live_a);
    drop(a);
    recovered.close().unwrap();
}

#[test]
fn a_snapshot_clone_reads_the_same_state_after_the_original_is_dropped() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("data").unwrap();
    ks.put(b"k", b"old").unwrap();
    let snapshot = engine.snapshot();
    let clone = snapshot.clone();
    drop(snapshot);
    ks.put(b"k", b"newer").unwrap();
    engine.flush().unwrap();
    let held = thread::spawn(move || clone.reader().get(&ks, b"k").unwrap().map(<[u8]>::to_vec))
        .join()
        .unwrap();
    assert_eq!(held, Some(b"old".to_vec()));
}

#[test]
fn open_takes_the_directory_lock_until_close() {
    let scratch = Scratch::new("lock");
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(engine.path(), Some(scratch.0.as_path()));
    let locked = Engine::open(&scratch.0, Options::default()).unwrap_err();
    assert_eq!(locked.kind(), ErrorKind::Locked, "{locked}");
    assert_eq!(locked.path(), Some(scratch.0.as_path()));
    // Another handle keeps the lock; closing any handle releases it.
    let clone = engine.clone();
    drop(engine);
    assert_eq!(
        Engine::open(&scratch.0, Options::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Locked
    );
    clone.close().unwrap();
    Engine::open(&scratch.0, Options::default())
        .unwrap()
        .close()
        .unwrap();
    // Dropping the last handle releases it as well.
    drop(Engine::open(&scratch.0, Options::default()).unwrap());
    Engine::open(&scratch.0, Options::default()).unwrap();
}

#[test]
fn plain_checkpoints_carry_metadata_forward() {
    let scratch = Scratch::new("metadata");
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    let ks = engine.keyspace("data").unwrap();
    ks.put(b"a", b"1").unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(engine.metadata(), None);
    engine.checkpoint_with(b"schema=1").unwrap();
    ks.put(b"b", b"2").unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(engine.metadata(), Some(b"schema=1".to_vec()));
    engine.close().unwrap();

    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(engine.metadata(), Some(b"schema=1".to_vec()));
    assert_eq!(engine.keyspaces(), ["data"]);
    let ks = engine.keyspace("data").unwrap();
    assert_eq!(ks.get(b"b").unwrap(), Some(b"2".to_vec()));
    engine.checkpoint_with(b"").unwrap();
    engine.close().unwrap();
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(engine.metadata(), Some(Vec::new()));
}

#[test]
fn close_stops_every_handle_but_snapshots_keep_reading() {
    let scratch = Scratch::new("close");
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    let ks = engine.keyspace("data").unwrap();
    ks.put(b"k", b"v").unwrap();
    let other = engine.clone();
    let snapshot = engine.snapshot();
    engine.close().unwrap();

    let stopped = |result: crate::Result<()>| result.unwrap_err().kind();
    assert_eq!(stopped(ks.put(b"k", b"w")), ErrorKind::Stopped);
    assert_eq!(stopped(ks.delete(b"k")), ErrorKind::Stopped);
    assert_eq!(ks.get(b"k").unwrap_err().kind(), ErrorKind::Stopped);
    assert_eq!(ks.stats().unwrap_err().kind(), ErrorKind::Stopped);
    assert_eq!(
        other.keyspace("data").unwrap_err().kind(),
        ErrorKind::Stopped
    );
    assert_eq!(
        other
            .keyspace_with("data", crate::KeyspaceOptions::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Stopped
    );
    assert_eq!(
        other.drop_keyspace("data").unwrap_err().kind(),
        ErrorKind::Stopped
    );
    assert_eq!(
        other.existing_keyspace("data").unwrap_err().kind(),
        ErrorKind::Stopped
    );
    assert_eq!(stopped(other.checkpoint()), ErrorKind::Stopped);
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"k", b"w");
    assert_eq!(stopped(other.write(&batch)), ErrorKind::Stopped);
    let mut reader = other.reader();
    assert_eq!(
        reader.get(&ks, b"k").unwrap_err().kind(),
        ErrorKind::Stopped
    );
    assert_eq!(
        reader.multi_get(&ks, &[b"k"]).unwrap_err().kind(),
        ErrorKind::Stopped
    );
    let mut scan = reader.range(&ks, ..);
    for _ in 0..2 {
        assert_eq!(scan.next().unwrap_err().kind(), ErrorKind::Stopped);
    }
    drop(scan);
    drop(reader);

    assert_eq!(snapshot.reader().get(&ks, b"k").unwrap(), Some(&b"v"[..]));
    assert_eq!(collect(snapshot.reader().prefix(&ks, b"")).len(), 1);
    // Calls that only describe the state keep answering: a snapshot taken
    // now reads the state at close.
    assert_eq!(other.keyspaces(), ["data"]);
    assert_eq!(other.stats().keyspaces.len(), 1);
    assert_eq!(other.metadata(), None);
    let late = other.snapshot();
    assert_eq!(late.reader().get(&ks, b"k").unwrap(), Some(&b"v"[..]));
    // Closing again does nothing; the lock is free.
    other.close().unwrap();
    drop(Engine::open(&scratch.0, Options::default()).unwrap());
}

#[test]
fn a_latest_scan_opened_before_close_keeps_its_sources() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"a", b"old").unwrap();
    engine.flush().unwrap();
    ks.put(b"b", b"new").unwrap();
    let mut reader = engine.reader();
    let mut scan = reader.range(&ks, ..);
    engine.clone().close().unwrap();
    assert_eq!(scan.next().unwrap(), Some((&b"a"[..], &b"old"[..])));
    assert_eq!(scan.next().unwrap(), Some((&b"b"[..], &b"new"[..])));
    assert_eq!(scan.next().unwrap(), None);
    drop(scan);
    let mut rejected = reader.range(&ks, ..);
    assert_eq!(rejected.next().unwrap_err().kind(), ErrorKind::Stopped);
}

#[test]
fn background_compaction_runs_for_a_handle_and_stops_with_it() {
    let engine = Engine::in_memory(Options {
        memtable_size: 32 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("data").unwrap();
    for i in 0..20_000u32 {
        ks.put(&i.to_be_bytes(), &[7; 16]).unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert_eq!(collect(engine.reader().range(&ks, ..)).len(), 20_000);
    drop(ks);
    engine.close().unwrap();
}

#[test]
fn a_lock_file_error_shows_the_path_and_system_error() {
    let scratch = Scratch::new("lock-file");
    std::fs::create_dir_all(scratch.0.join("LOCK")).unwrap();
    let error = Engine::open(&scratch.0, Options::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Io);
    assert_eq!(error.path(), Some(scratch.0.as_path()));
    let message = error.to_string();
    assert!(
        message.contains(&scratch.0.display().to_string()),
        "{error}"
    );
    let cause = std::error::Error::source(&error).unwrap();
    assert!(message.contains(&cause.to_string()), "{error}");
}

/// Converted to [`std::io::Error`], an error keeps the kind of an underlying
/// I/O failure, maps every other kind to the closest I/O kind, and carries
/// itself as the inner error.
#[test]
fn errors_convert_to_io_errors_of_the_closest_kind() {
    use std::io;
    let check = |error: crate::Error, expected: io::ErrorKind| {
        let kind = error.kind();
        let converted = io::Error::from(error);
        assert_eq!(converted.kind(), expected, "{kind:?}");
        let inner = converted.get_ref().unwrap();
        assert_eq!(inner.downcast_ref::<crate::Error>().unwrap().kind(), kind);
    };
    let scratch = Scratch::new("io-errors");
    std::fs::create_dir_all(&scratch.0).unwrap();
    let file = scratch.0.join("file");
    std::fs::write(&file, b"not a directory").unwrap();
    let failed = Engine::open(file.join("engine"), Options::default()).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Io);
    let cause = std::error::Error::source(&failed).unwrap();
    assert!(failed.to_string().contains(&cause.to_string()), "{failed}");
    let underlying = cause.downcast_ref::<io::Error>().unwrap().kind();
    check(failed, underlying);

    let dir = scratch.0.join("engine");
    let engine = Engine::open(&dir, Options::default()).unwrap();
    check(
        Engine::open(&dir, Options::default()).unwrap_err(),
        io::ErrorKind::ResourceBusy,
    );
    let ks = engine.keyspace("data").unwrap();
    check(
        ks.put(&vec![0; MAX_KEY_LEN + 1], b"").unwrap_err(),
        io::ErrorKind::InvalidInput,
    );
    let foreign = Engine::in_memory(Options::default())
        .unwrap()
        .keyspace("data")
        .unwrap();
    check(
        engine.reader().get(&foreign, b"k").unwrap_err(),
        io::ErrorKind::InvalidInput,
    );
    let zero_blocks = Options {
        block_size: 0,
        ..Options::default()
    };
    check(
        Engine::in_memory(zero_blocks).unwrap_err(),
        io::ErrorKind::InvalidInput,
    );
    engine.drop_keyspace("data").unwrap();
    check(ks.put(b"k", b"v").unwrap_err(), io::ErrorKind::NotFound);
    engine.clone().close().unwrap();
    check(engine.checkpoint().unwrap_err(), io::ErrorKind::Other);
}

/// A custom rule names each key's partition key by its length: keys of one
/// tenant share a partition and scan together, keys the rule does not fit
/// hash whole, and a reopen under another rule reads everything.
#[test]
fn a_custom_partition_key_routes_each_tenant_to_one_partition() {
    /// The tenant before the first `/` of keys that start with `t`.
    fn tenant(key: &[u8]) -> Option<usize> {
        if key.first() != Some(&b't') {
            return None;
        }
        key.iter().position(|&byte| byte == b'/')
    }
    let scratch = Scratch::new("custom-partition-key");
    let options = Options {
        partitions: Some(4),
        partition_key: crate::PartitionKey::Custom(tenant),
        ..Options::default()
    };
    let engine = Engine::open(&scratch.0, options).unwrap();
    let ks = engine.keyspace("data").unwrap();
    let mut model = Model::new();
    for tenant in 0..8 {
        for item in 0..20 {
            let key = format!("t{tenant}/item{item:02}").into_bytes();
            ks.put(&key, &key).unwrap();
            model.insert(key.clone(), key);
        }
    }
    for other in ["shared", "t-without-slash"] {
        ks.put(other.as_bytes(), b"whole").unwrap();
        model.insert(other.as_bytes().to_vec(), b"whole".to_vec());
    }
    for tenant in 0..8 {
        let prefix = format!("t{tenant}/");
        let partitions: std::collections::BTreeSet<usize> = model
            .keys()
            .filter(|key| key.starts_with(prefix.as_bytes()))
            .map(|key| ks.partition_of(key))
            .collect();
        assert_eq!(partitions.len(), 1, "{prefix}");
        let found = collect(engine.reader().prefix(&ks, prefix.as_bytes()));
        assert_eq!(found, oracle_prefix(&model, prefix.as_bytes()));
    }
    let tenants: std::collections::BTreeSet<usize> = (0..8)
        .map(|tenant| ks.partition_of(format!("t{tenant}/").as_bytes()))
        .collect();
    assert!(tenants.len() > 1, "every tenant in one partition");
    engine.flush().unwrap();
    assert_eq!(collect(engine.reader().range(&ks, ..)), model);
    engine.checkpoint().unwrap();
    engine.close().unwrap();

    let engine = Engine::open(
        &scratch.0,
        Options {
            partitions: Some(2),
            ..Options::default()
        },
    )
    .unwrap();
    let ks = engine.keyspace("data").unwrap();
    assert_eq!(collect(engine.reader().range(&ks, ..)), model);
    assert_eq!(
        collect(engine.reader().prefix(&ks, b"t3/")),
        oracle_prefix(&model, b"t3/")
    );
}

fn oracle_prefix(model: &Model, prefix: &[u8]) -> Model {
    model
        .iter()
        .filter(|(key, _)| key.starts_with(prefix))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Every block records how it is stored, so an engine reads runs built
/// under any compression setting, and compaction merges them.
#[test]
fn an_engine_reads_runs_built_under_every_compression_setting() {
    use crate::Compression::{Uncompressed, Zstd, ZstdFastDecode};
    let scratch = Scratch::new("compression-settings");
    let mut model = Model::new();
    for (round, compression) in [ZstdFastDecode, Zstd, Uncompressed, ZstdFastDecode]
        .into_iter()
        .enumerate()
    {
        let options = Options {
            compression,
            block_size: 256,
            ..Options::default()
        };
        let engine = Engine::open(&scratch.0, options).unwrap();
        let ks = engine.keyspace("data").unwrap();
        assert_eq!(
            collect(engine.reader().range(&ks, ..)),
            model,
            "{compression:?}"
        );
        for i in 0..400u32 {
            let key = format!("key{:05}", i * 7 % 1000).into_bytes();
            let value = format!("{{\"round\":{round},\"item\":{i},\"note\":\"shared words\"}}");
            ks.put(&key, value.as_bytes()).unwrap();
            model.insert(key, value.into_bytes());
        }
        engine.flush().unwrap();
        if round == 2 {
            engine.wait_for_compaction().unwrap();
        }
        assert_eq!(
            collect(engine.reader().range(&ks, ..)),
            model,
            "{compression:?}"
        );
        engine.checkpoint().unwrap();
        engine.close().unwrap();
    }
}

/// A stored run damaged in memory fails, with `Corruption`, only the reads
/// that must open its damaged block. Point reads and multi-gets of other
/// keys, keys a newer value hides, other keyspaces and scans that stop short
/// of the block still read; a scan that reaches it fails and keeps failing;
/// a snapshot reads alike.
#[test]
fn damage_fails_only_the_reads_that_touch_it() {
    let engine = Engine::in_memory(Options {
        block_size: 256,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("data").unwrap();
    let other = engine.keyspace("other").unwrap();
    let key = |i: u32| format!("key{i:05}").into_bytes();
    let value =
        |i: u32| format!("value {i:05} padded to spread keys over many blocks").into_bytes();
    for i in 0..2000 {
        ks.put(&key(i), &value(i)).unwrap();
        other.put(&key(i), &value(i)).unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    // Newer values in the active memtable hide every fiftieth key.
    let hidden = |i: u32| i.is_multiple_of(50);
    for i in (0..2000).filter(|&i| hidden(i)) {
        ks.put(&key(i), b"newer").unwrap();
    }
    let expected = |i: u32| {
        if hidden(i) {
            b"newer".to_vec()
        } else {
            value(i)
        }
    };
    engine.damage_largest_run(&ks);

    let mut failed = Vec::new();
    for i in 0..2000 {
        match ks.get(&key(i)) {
            Ok(found) => assert_eq!(found, Some(expected(i)), "{i}"),
            Err(error) => {
                assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
                assert_eq!(
                    std::io::Error::from(error).kind(),
                    std::io::ErrorKind::InvalidData
                );
                failed.push(i);
            }
        }
        assert_eq!(other.get(&key(i)).unwrap(), Some(value(i)));
    }
    // One block: every key between the first and last failure that no
    // newer value hides.
    let (first, last) = (failed[0], *failed.last().unwrap());
    assert!(last - first < 100, "{failed:?}");
    let block: Vec<u32> = (first..=last).filter(|&i| !hidden(i)).collect();
    assert_eq!(failed, block);

    let snapshot = engine.snapshot();
    for mut reader in [engine.reader(), snapshot.reader()] {
        for i in [first, last] {
            let error = reader.get(&ks, &key(i)).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Corruption);
        }
        let clean = [key(0), key(first - 2), key(last + 2), key(1999)];
        let values = reader.multi_get(&ks, &clean).unwrap();
        let found: Vec<_> = values.iter().map(|v| v.map(<[u8]>::to_vec)).collect();
        drop(values);
        assert_eq!(
            found,
            [0, first - 2, last + 2, 1999].map(|i| Some(expected(i)))
        );
        let error = reader.multi_get(&ks, &[key(0), key(first)]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption);
        // Scans that stop short of the block, on either side, read cleanly.
        let wanted = |range: std::ops::Range<u32>| -> Model {
            range.map(|i| (key(i), expected(i))).collect()
        };
        let before = collect(reader.range(&ks, ..key(first - 2)));
        assert_eq!(before, wanted(0..first - 2));
        let after = collect(reader.range(&ks, key(last + 2)..));
        assert_eq!(after, wanted(last + 2..2000));
        // A scan that reaches it fails there, and again on every later call.
        let mut scan = reader.range(&ks, ..);
        let mut next = 0;
        let error = loop {
            match scan.next() {
                Ok(Some((found, found_value))) => {
                    assert_eq!((found, found_value), (&key(next)[..], &expected(next)[..]));
                    next += 1;
                }
                Ok(None) => panic!("the scan passed the damaged block"),
                Err(error) => break error,
            }
        };
        assert!(next <= first, "{next} past {first}");
        assert_eq!(error.kind(), ErrorKind::Corruption);
        assert_eq!(scan.next().unwrap_err().kind(), ErrorKind::Corruption);
        drop(scan);
        assert_eq!(collect(reader.range(&other, ..)).len(), 2000);
    }
}
