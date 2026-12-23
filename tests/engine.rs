//! One engine and its numbers: sequence numbers, flushes, budgets, what a read
//! decodes, and concurrent use. `model.rs` proves what all reads return.

use std::sync::Barrier;
use std::thread;

use crate::engine::{
    Compression, ENTRY_OVERHEAD, Engine, EngineStats, ErrorKind, Keyspace, MAX_KEY_LEN, Options,
    Snapshot,
};

type Live = (Vec<u8>, Vec<u8>);

fn engine() -> Engine {
    Engine::in_memory(Options::default()).unwrap()
}

fn value_of(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
    engine.ks().get(key).unwrap()
}

/// The live records with `prefix` in `snapshot`.
fn scan_prefix(snapshot: &Snapshot, ks: &Keyspace, prefix: &[u8]) -> Vec<Live> {
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(ks, prefix);
    let mut out = Vec::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.push((key.to_vec(), value.to_vec()));
    }
    out
}

fn scanned(engine: &Engine, prefix: &[u8]) -> Vec<Live> {
    scan_prefix(&engine.snapshot(), &engine.ks(), prefix)
}

fn no_frozen(stats: EngineStats) -> bool {
    stats.frozen.is_none()
}

// Sequence numbers.

#[test]
fn a_rejected_write_uses_no_sequence_number_and_changes_nothing() {
    let engine = Engine::in_memory(Options {
        memtable_size: 200,
        ..Options::default()
    })
    .unwrap();
    engine.ks().put(b"a", b"v").unwrap();
    let before = engine.engine_stats();

    let long = vec![b'k'; MAX_KEY_LEN + 1];
    let error = engine.ks().put(&long, b"v").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(error.to_string().contains("key of 65537 bytes"), "{error}");
    // The configured size is reported, whatever the active table's.
    let error = engine.ks().put(b"b", &[0; 300]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(
        error.to_string().ends_with("memtable size of 200"),
        "{error}"
    );
    assert_eq!(engine.engine_stats(), before);

    assert_eq!(engine.ks().put_seq(b"b", &[0; 40]), Ok(2));
    assert_eq!(engine.ks().put_seq(b"c", &[0; 40]), Ok(3));
    engine.flush().unwrap();
    assert_eq!(engine.engine_stats().frozen_tables, 0);
}

#[test]
fn the_last_sequence_number_is_used_once() {
    let engine = Engine::in_memory(Options {
        last_seq: u64::MAX - 1,
        ..Options::default()
    })
    .unwrap();
    assert_eq!(engine.ks().put_seq(b"a", b"v"), Ok(u64::MAX));
    assert_eq!(value_of(&engine, b"a"), Some(b"v".to_vec()));
    engine.flush().unwrap();
    assert_eq!(value_of(&engine, b"a"), Some(b"v".to_vec()));
}

#[test]
#[should_panic(expected = "sequence numbers are exhausted")]
fn a_write_after_the_largest_sequence_number_panics() {
    let engine = Engine::in_memory(Options {
        last_seq: u64::MAX,
        ..Options::default()
    })
    .unwrap();
    let _ = engine.ks().put(b"a", b"v");
}

// Precedence across sources.

#[test]
fn a_newer_update_in_a_table_spares_a_get_the_block_of_an_older_one() {
    let engine = engine();
    let ks = engine.ks();
    ks.put(b"a", b"old").unwrap();
    engine.flush().unwrap();
    let mut reader = engine.reader();
    assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"old"[..]));
    assert_eq!(reader.counters().blocks_loaded, 1);
    ks.put(b"a", b"new").unwrap();
    assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"new"[..]));
    assert_eq!(reader.counters().blocks_loaded, 1);
}

// Flush stages.

#[test]
fn a_flush_publishes_a_table_once_and_an_empty_one_never() {
    let engine = engine();
    let _idle = (engine.keyspace("idle").unwrap(), engine.snapshot());
    assert_eq!(engine.flush().unwrap().tables, 0);
    assert_eq!(engine.engine_stats().pool_in_use_bytes, 0);
    engine.ks().put(b"a", b"v").unwrap();
    assert_eq!(engine.flush().unwrap().tables, 1);
    assert_eq!(engine.flush().unwrap().tables, 0);
    assert_eq!(engine.engine_stats().runs, 1);
}

#[test]
fn a_flush_splits_output_at_the_configured_run_length() {
    let engine = Engine::in_memory(Options {
        target_run_len: 1,
        ..Options::default()
    })
    .unwrap();
    engine.ks().put(b"a", b"v").unwrap();
    engine.ks().put(b"b", b"v").unwrap();
    assert_eq!(engine.flush().unwrap().runs, 2);
    assert_eq!(scanned(&engine, b"").len(), 2);
}

#[test]
fn a_report_describes_what_was_published() {
    // One partition: both keys in one table.
    let engine = Engine::in_memory(Options {
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    engine.ks().put(b"a", b"v").unwrap();
    engine.ks().delete(b"b").unwrap();
    let report = engine.flush().unwrap();
    let stats = engine.engine_stats();
    assert_eq!((report.tables, report.records, report.runs), (1, 2, 1));
    assert_eq!(report.run_bytes, stats.run_bytes);
    assert!(report.run_bytes > 0);
}
/// Writers that fill the table together share its flushes: the tables that
/// are flushed are full, and each record is published once.
#[test]
fn concurrent_writers_flush_full_tables_once() {
    const WRITERS: u8 = 4;
    const EACH: u32 = 1_500;
    const BUDGET: usize = 128 << 10;
    let engine = Engine::in_memory(Options {
        memtable_size: BUDGET,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let ks = &ks;
            scope.spawn(move || {
                for at in 0..EACH {
                    let key = [&[writer][..], &at.to_be_bytes()].concat();
                    ks.put(&key, &[writer; 100]).unwrap();
                }
            });
        }
    });
    engine.flush().unwrap();
    let total = u64::from(WRITERS) * u64::from(EACH);
    let stats = engine.engine_stats();
    assert_eq!((stats.last_seq, stats.frozen_tables), (total, 0));
    assert_eq!(engine.core.read_shared().flush_totals.records as u64, total);
    // A table is flushed when one of its partitions is full, and the last
    // may be anything.
    let charge = (5 + 100 + ENTRY_OVERHEAD) as u64;
    let full_tables = total * charge / BUDGET as u64;
    assert!(stats.flushes >= full_tables.div_ceil(2), "{stats:?}");
    assert!(stats.flushes <= 2 * full_tables + 2, "{stats:?}");
    engine.wait_for_compaction().unwrap();
    assert_eq!(engine.stats().logical_bytes as u64, total * 105);
}

// Scans.

#[test]
fn a_prefix_scan_of_a_table_only_key_decodes_no_unrelated_run() {
    let engine = engine();
    engine.ks().put(b"a1", b"run").unwrap();
    engine.flush().unwrap();
    engine.ks().put(b"b1", b"table").unwrap();
    let mut reader = engine.reader();
    let mut scan = reader.prefix(&engine.ks(), b"b");
    assert_eq!(scan.next().unwrap().unwrap().0, b"b1");
    assert_eq!(scan.next().unwrap(), None);
    drop(scan);
    assert_eq!(reader.counters().blocks_loaded, 0);
}

// Concurrent use.

#[test]
fn engines_keyspaces_and_snapshots_can_be_shared_between_threads() {
    fn shareable<T: Send + Sync>() {}
    shareable::<Engine>();
    shareable::<Keyspace>();
    shareable::<Snapshot>();
}

#[test]
fn concurrent_flushes_each_complete_and_lose_nothing() {
    let engine = engine();
    let start = Barrier::new(2);
    engine.ks().put(b"a", b"v").unwrap();
    thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                start.wait();
                engine.flush().unwrap();
            });
        }
    });
    assert_eq!(engine.engine_stats().runs, 1);
    assert!(no_frozen(engine.engine_stats()));
    assert_eq!(value_of(&engine, b"a").unwrap(), b"v");
}

// Configuration.

/// The defaults are valid, run a worker with the default compaction
/// options, and keep the overlap within its allowance with no explicit
/// compaction step.
#[test]
fn the_defaults_compact_in_the_background() {
    let defaults = Options::default();
    assert!(defaults.background_threads > 0);
    assert_eq!(
        (defaults.compression, defaults.block_size),
        (Compression::Zstd, 1024)
    );
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        ..defaults
    })
    .unwrap();
    assert!(engine.background_status().running);
    // Eight flushes of the same keys form one generation and compact.
    for round in 0..8u32 {
        for i in 0..50u32 {
            engine
                .ks()
                .put(&i.to_be_bytes(), &round.to_be_bytes())
                .unwrap();
        }
        engine.flush().unwrap();
    }
    engine.wait_for_compaction().unwrap();
    let status = engine.background_status();
    assert!(status.compactions >= 1, "{status:?}");
    assert!(
        engine.engine_stats().max_overlap <= 8,
        "{:?}",
        engine.engine_stats()
    );
    for i in 0..50u32 {
        let found = engine.ks().get(&i.to_be_bytes()).unwrap();
        assert_eq!(found.unwrap(), 7u32.to_be_bytes());
    }
}

/// The smallest budget admits an empty record behind the longest, 5-byte
/// keyspace prefix: in a keyspace with a 1-byte prefix, a 4-byte key.
#[test]
fn the_smallest_budget_admits_the_smallest_record() {
    let engine = Engine::in_memory(Options {
        memtable_size: ENTRY_OVERHEAD + 5,
        ..Options::default()
    })
    .unwrap();
    engine.ks().delete(b"").unwrap();
    engine.ks().delete(b"kkkk").unwrap();
    let error = engine.ks().put(b"kkkkk", b"").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
}

// Background work.

#[test]
fn waiting_for_compaction_returns_once_none_is_due() {
    let engine = Engine::in_memory(Options {
        memtable_size: 32 << 10,
        ..Options::default()
    })
    .unwrap();
    let spaces = [engine.keyspace("a").unwrap(), engine.keyspace("b").unwrap()];
    for round in 0..7u32 {
        for (n, ks) in spaces.iter().enumerate() {
            for i in 0..200u32 {
                let key = (i * 13 % 400 + 1000 * n as u32).to_be_bytes();
                ks.put(&key, &round.to_be_bytes()).unwrap();
            }
        }
        engine.flush().unwrap();
    }
    engine.wait_for_compaction().unwrap();
    for detail in engine.core.keyspace_stats() {
        assert!(detail.waiting_files <= 1, "{}: {detail:?}", detail.name);
    }
    let pool = &engine.core.waves;
    let status = pool.status();
    assert!(status.running && !status.busy);
    assert_eq!(engine.engine_stats().waiting_files, 0);
    for (n, ks) in spaces.iter().enumerate() {
        let mut reader = engine.reader();
        let mut scan = reader.range(ks, ..);
        let mut count = 0;
        while let Some((key, value)) = scan.next().unwrap() {
            let i = u32::from_be_bytes(key.try_into().unwrap()) - 1000 * n as u32;
            assert!(i < 400);
            assert_eq!(value, 6u32.to_be_bytes());
            count += 1;
        }
        assert_eq!(count, 200);
    }
}

// Lifecycle.

/// Snapshots outlive the engine: readers on other threads keep reading
/// what they saw while the engine is closed beside them, including during
/// a background compaction it waits for.
#[test]
fn snapshots_stay_readable_while_and_after_the_engine_closes() {
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        ..Options::default()
    })
    .unwrap();
    for round in 0..4u32 {
        for i in 0..50u32 {
            engine
                .ks()
                .put(&i.to_be_bytes(), &round.to_be_bytes())
                .unwrap();
        }
        engine.flush().unwrap();
    }
    let ks = engine.ks();
    let snapshots: Vec<_> = (0..3).map(|_| engine.snapshot()).collect();
    let start = Barrier::new(snapshots.len() + 1);
    thread::scope(|scope| {
        let readers: Vec<_> = snapshots
            .iter()
            .map(|snapshot| {
                let (start, ks) = (&start, &ks);
                scope.spawn(move || {
                    start.wait();
                    let mut reader = snapshot.reader();
                    for _ in 0..20 {
                        let mut scan = reader.range(ks, ..);
                        let mut seen = 0u32;
                        while let Some((_, value)) = scan.next().unwrap() {
                            assert_eq!(value, 3u32.to_be_bytes());
                            seen += 1;
                        }
                        assert_eq!(seen, 50);
                    }
                })
            })
            .collect();
        start.wait();
        engine.close().unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
    });
    let found = snapshots[0]
        .reader()
        .get(&ks, &7u32.to_be_bytes())
        .unwrap()
        .map(<[u8]>::to_vec);
    assert_eq!(found.unwrap(), 3u32.to_be_bytes());
}
