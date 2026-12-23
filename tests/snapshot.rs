//! What snapshots cost and keep alive: they take no lock and copy nothing,
//! and what only they hold is counted until the last of them goes. That they
//! read one state for ever is proved in `model.rs` and `engine/pins_tests.rs`.

use crate::test_support::wait_until;
use std::thread;

use crate::engine::{Engine, Keyspace, Options, Snapshot};

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn scanned(snapshot: &Snapshot, ks: &Keyspace, prefix: &[u8]) -> Pairs {
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(ks, prefix);
    let mut out = Pairs::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.push((key.to_vec(), value.to_vec()));
    }
    out
}

fn value(snapshot: &Snapshot, ks: &Keyspace, key: &[u8]) -> Option<Vec<u8>> {
    let mut reader = snapshot.reader();
    reader.get(ks, key).unwrap().map(<[u8]>::to_vec)
}

/// Compacts until no key is in more than one run, returning how many
/// compactions that took.
fn compact_all(engine: &Engine) -> usize {
    let pool = &engine.core.waves;
    pool.tidy(&engine.core);
    let stats = engine.engine_stats();
    assert_eq!((stats.waiting_files, stats.max_stripes), (0, 1));
    pool.status().compactions as usize
}

#[test]
fn a_long_scan_lets_writes_flushes_and_compactions_publish() {
    const KEYS: usize = 200;
    let key = |i: usize| format!("k{i:03}").into_bytes();
    let engine = Engine::in_memory(Options::default()).unwrap();
    for round in [b"0", b"1"] {
        for i in 0..KEYS {
            engine.ks().put(&key(i), round).unwrap();
        }
        engine.flush().unwrap();
    }
    engine.ks().put(&key(0), b"2").unwrap();

    let snapshot = engine.snapshot();
    let ks = engine.ks();
    let mut reader = snapshot.reader();
    let mut scan = reader.range(&ks, ..);
    assert_eq!(scan.next().unwrap().unwrap().1, b"2");

    // With the scan part way, writes, flushes and compactions run to
    // completion on another thread.
    thread::scope(|scope| {
        scope
            .spawn(|| {
                for i in 0..KEYS {
                    engine.ks().put(&key(i), b"3").unwrap();
                }
                engine.ks().delete(&key(1)).unwrap();
                engine.flush().unwrap();
                assert!(compact_all(&engine) > 0);
            })
            .join()
            .unwrap();
    });
    let stats = engine.engine_stats();
    assert_eq!((stats.runs, stats.frozen_tables), (1, 0));
    // The wave planner can gather the two versions before the scan
    // starts. In either layout the scan pins a table and replaced files.
    assert!(stats.retained_sources >= 2 && stats.retained_run_bytes > 0);

    let mut rest = 0;
    while let Some((_, value)) = scan.next().unwrap() {
        assert_eq!(value, b"1");
        rest += 1;
    }
    assert_eq!(rest, KEYS - 1);
}

#[test]
fn released_sources_are_freed_after_the_last_snapshot_holding_them() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"a", b"1").unwrap();
    engine.flush().unwrap();
    ks.put(b"a", b"2").unwrap();
    let first = engine.snapshot();
    // Nothing written since: the second shares the first's view.
    let second = engine.snapshot();
    wait_until(|| engine.engine_stats().retained_sources == 0);
    let stats = engine.engine_stats();
    assert_eq!((stats.snapshots, stats.frozen_tables), (2, 0));
    assert_eq!((stats.retained_sources, stats.retained_bytes), (0, 0));

    // The value the snapshots see stays in the active table, which is
    // charged for it with or without them.
    ks.put(b"a", b"3").unwrap();
    let table_bytes = engine.engine_stats().active.charged;
    assert_eq!(engine.engine_stats().retained_bytes, 0);
    let report = engine.flush().unwrap();
    assert_eq!(report.tables, 1);
    assert!(compact_all(&engine) > 0);
    wait_until(|| engine.engine_stats().retained_sources == 2);
    let held = engine.engine_stats();
    // The snapshots' table and the run it shadowed, since merged away.
    // The compaction freed the run flushed after the snapshots.
    assert_eq!(held.retained_sources, 2);
    assert!(held.retained_run_bytes > 0);
    assert_eq!(
        held.retained_bytes,
        table_bytes + held.retained_run_bytes + held.retained_held_bytes
    );

    drop(first);
    let stats = engine.engine_stats();
    assert_eq!(stats.snapshots, 1);
    assert_eq!(
        (stats.retained_sources, stats.retained_bytes),
        (held.retained_sources, held.retained_bytes)
    );
    assert_eq!(value(&second, &ks, b"a").unwrap(), b"2");

    drop(second);
    wait_until(|| engine.engine_stats().retained_sources == 0);
    let stats = engine.engine_stats();
    assert_eq!((stats.snapshots, stats.retained_sources), (0, 0));
    assert_eq!((stats.retained_bytes, stats.retained_run_bytes), (0, 0));
}

/// A snapshot of one early record holds all of a table once that is flushed,
/// and never more than the table's budget.
#[test]
fn a_released_table_is_charged_whole_until_its_last_snapshot_goes() {
    const BUDGET: usize = 256 << 10;
    let engine = Engine::in_memory(Options {
        memtable_size: BUDGET,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    ks.put(b"seen", b"1").unwrap();
    let small = engine.snapshot();
    // Nearly full: a write that found no room would flush.
    let mut key = 0u32;
    while engine.engine_stats().active.charged + (4 << 10) <= BUDGET {
        ks.put(&key.to_be_bytes(), &[7; 100]).unwrap();
        key += 1;
    }
    let full = engine.engine_stats().active.charged;
    engine.flush().unwrap();
    wait_until(|| engine.engine_stats().retained_sources == 1);
    assert_eq!(engine.engine_stats().retained_bytes, full);

    ks.put(b"seen", b"2").unwrap();
    let pause = engine.core.waves.hooks.pause_flushes();
    assert_eq!(engine.core.freeze_if(|_| true), Some(true));
    let whole = engine.snapshot();
    let frozen = engine.engine_stats().frozen.unwrap().charged;
    drop(pause);
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let held = engine.engine_stats();
    assert_eq!(
        held.retained_bytes,
        full + frozen + held.retained_run_bytes + held.retained_held_bytes
    );

    assert_eq!(value(&small, &ks, b"seen").unwrap(), b"1");
    assert_eq!(value(&whole, &ks, b"seen").unwrap(), b"2");
    drop((small, whole));
    wait_until(|| engine.engine_stats().retained_bytes == 0);
}

/// Snapshots after every write cost no generation: nothing is frozen or
/// flushed for them, and they add nothing to the table's charge.
#[test]
fn frequent_snapshots_freeze_and_flush_nothing() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    let key = |i: usize| format!("k{i:05}").into_bytes();
    for i in 0..2_000 {
        ks.put(&key(i), b"0").unwrap();
    }
    let mut batch = crate::WriteBatch::new();
    for i in 0..2_000 {
        let snapshot = engine.snapshot();
        if i % 2 == 0 {
            ks.put(&key(i * 7 % 2_000), b"1").unwrap();
        } else {
            batch.clear();
            batch.put(&engine.ks(), &key(i * 7 % 2_000), b"1");
            batch.put(&engine.ks(), &key(i), b"0");
            engine.write(&batch).unwrap();
        }
        assert_eq!(value(&snapshot, &ks, &key(i * 7 % 2_000)).unwrap(), b"0");
    }
    let stats = engine.engine_stats();
    assert_eq!((stats.frozen_tables, stats.runs), (0, 0));
    assert_eq!(stats.snapshots, 0);
    assert_eq!(stats.retained_bytes, 0);
}

/// A table is charged for every value it replaced, and what links the new
/// one to it, whether or not a snapshot sees the old one.
#[test]
fn replaced_values_are_charged_the_same_with_and_without_a_snapshot() {
    const BUDGET: usize = 80 << 10;
    let key = |i: usize| format!("k{i:03}").into_bytes();
    let filled = |held: bool| {
        // One partition, so the charge is exact rather than rolled up per partition.
        let engine = Engine::in_memory(Options {
            memtable_size: BUDGET,
            partitions: Some(1),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        for i in 0..200 {
            ks.put(&key(i), &[0; 100]).unwrap();
        }
        let live = engine.engine_stats().active.charged;
        let snapshot = held.then(|| engine.snapshot());
        let (mut written, mut full) = (0, engine.engine_stats());
        loop {
            ks.put(&key(written % 200), &[1; 100]).unwrap();
            let stats = engine.engine_stats();
            if stats.frozen_tables > 0 || stats.runs > 0 {
                break;
            }
            (written, full) = (written + 1, stats);
        }
        assert!(full.active.charged <= BUDGET);
        // Each write: a 1-byte keyspace prefix, a 4-byte key, 100 bytes and
        // 36 bytes for its place in the key's versions.
        assert_eq!(full.active.charged, live + written * 141);
        if let Some(snapshot) = snapshot {
            engine.flush().unwrap();
            assert_eq!(scanned(&snapshot, &ks, b"k").len(), 200);
            assert!(
                scanned(&snapshot, &ks, b"k")
                    .iter()
                    .all(|(_, v)| v == &[0; 100])
            );
            drop(snapshot);
            wait_until(|| engine.engine_stats().retained_bytes == 0);
        }
        written
    };
    assert_eq!(filled(true), filled(false));
}

/// A point read takes the runs it reads without the lock, and lets go of
/// them before it returns, so a reader kept between reads holds nothing a
/// compaction has replaced.
#[test]
fn a_point_read_keeps_no_replaced_run_alive_after_it_returns() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    // Overlapping ranges, so that compaction replaces both runs.
    for keys in [[b"a", b"z"], [b"b", b"y"]] {
        for key in keys {
            engine.ks().put(key, b"1").unwrap();
        }
        engine.flush().unwrap();
    }
    let ks = engine.ks();
    let picture = std::sync::Arc::downgrade(&engine.core.waves.picture(ks.id()).unwrap());
    let mut reader = engine.reader();
    assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"1"[..]));
    assert_eq!(reader.get(&ks, b"c").unwrap(), None);
    assert!(compact_all(&engine) > 0);
    wait_until(|| engine.engine_stats().retained_sources == 0);
    wait_until(|| picture.upgrade().is_none());
    let stats = engine.engine_stats();
    assert_eq!(
        (stats.runs, stats.retained_sources, stats.retained_bytes),
        (1, 0, 0)
    );
    assert_eq!(reader.get(&ks, b"b").unwrap(), Some(&b"1"[..]));
}
