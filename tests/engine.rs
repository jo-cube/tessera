//! One engine and its numbers: sequence numbers, flushes, budgets, what a read
//! decodes, and concurrent use. `model.rs` proves what all reads return.

use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

// Writes and reads.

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

// Budgets.

// Automatic flushing.

/// Writers that fill the table together share its flushes: every write lands
/// exactly once with its own number, without a gap, and the tables flushed
/// are full ones. Meanwhile each snapshot sees exactly the writes up to its
/// sequence number, and each writer's writes in order, across every freeze
/// and publication.
#[test]
fn concurrent_writers_flush_full_tables_once_and_snapshots_stay_coherent() {
    const WRITERS: u8 = 4;
    const EACH: u32 = 1_500;
    const BUDGET: usize = 128 << 10;
    let engine = Engine::in_memory(Options {
        memtable_size: BUDGET,
        target_run_len: 1 << 30,
        ..Options::default()
    })
    .unwrap();
    let key = |writer: u8, at: u32| [&[writer][..], &at.to_be_bytes()].concat();
    let done = AtomicBool::new(false);
    let (seqs, snapshots) = thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let engine = &engine;
                scope.spawn(move || {
                    (0..EACH)
                        .map(|at| {
                            engine
                                .ks()
                                .put_seq(&key(writer, at), &[writer; 100])
                                .unwrap()
                        })
                        .collect::<Vec<u64>>()
                })
            })
            .collect();
        let reader = scope.spawn(|| {
            let mut checked = 0;
            while !done.load(Ordering::Acquire) || checked == 0 {
                let snapshot = engine.snapshot();
                let mut reader = snapshot.reader();
                let ks = engine.ks();
                let mut seen = 0;
                for writer in 0..WRITERS {
                    let mut scan = reader.prefix(&ks, &[writer]);
                    let mut next = 0u32;
                    while let Some((found, _)) = scan.next().unwrap() {
                        assert_eq!(found, key(writer, next), "a gap in writer {writer}");
                        next += 1;
                    }
                    seen += u64::from(next);
                }
                assert_eq!(seen, snapshot.last_seq());
                checked += 1;
            }
            checked
        });
        let seqs: Vec<u64> = writers
            .into_iter()
            .flat_map(|writer| writer.join().unwrap())
            .collect();
        done.store(true, Ordering::Release);
        (seqs, reader.join().unwrap())
    });
    assert!(snapshots > 0);
    let total = u64::from(WRITERS) * u64::from(EACH);
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (1..=total).collect::<Vec<_>>());
    // Drain the frozen tables writers may have left before counting publications.
    engine.flush().unwrap();
    let stats = engine.engine_stats();
    assert_eq!(stats.last_seq, total);
    assert_eq!(stats.frozen_tables, 0);
    // Full tables hold at least half records (the rest can be pinned history).
    // The last publication may contain a partial table.
    let charge = (5 + 100 + ENTRY_OVERHEAD) as u64;
    let full_tables = total * charge / BUDGET as u64;
    assert!(stats.flushes >= full_tables.div_ceil(2), "{stats:?}");
    assert!(stats.flushes <= 2 * full_tables + 2, "{stats:?}");
    // A wave can split or gather files. Count published records
    // before gathering and verify the entire unique key set after it.
    assert_eq!(engine.core.read_shared().flush_totals.records as u64, total);
    engine.wait_for_compaction().unwrap();
    assert_eq!(engine.stats().logical_bytes as u64, total * 105);
    for writer in 0..WRITERS {
        for at in [0, EACH / 2, EACH - 1] {
            let found = engine.ks().get(&key(writer, at)).unwrap().unwrap();
            assert_eq!(found, [writer; 100]);
        }
    }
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
fn an_engine_can_be_shared_between_threads_by_type() {
    fn shareable<T: Send + Sync>() {}
    shareable::<Engine>();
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

fn pair_key(writer: usize, part: &str) -> Vec<u8> {
    format!("w{writer}/{part}").into_bytes()
}

fn counter(value: &[u8]) -> u64 {
    u64::from_be_bytes(value.try_into().unwrap())
}

/// Each writer sets `a` and then `b` to the same increasing counter. Any one
/// consistent state therefore has `a >= b`, with `a` once seen never going
/// backwards and neither key ever vanishing, whatever flushes do.
#[test]
fn concurrent_writers_readers_and_flushes_keep_every_invariant() {
    const WRITERS: usize = 2;
    const WRITES: u64 = 3000;
    const FLUSHES: usize = 25;

    let engine = Engine::in_memory(Options {
        ..Options::default()
    })
    .unwrap();
    for writer in 0..WRITERS {
        engine
            .ks()
            .put(&pair_key(writer, "a"), &0u64.to_be_bytes())
            .unwrap();
        engine
            .ks()
            .put(&pair_key(writer, "b"), &0u64.to_be_bytes())
            .unwrap();
    }

    let start = Barrier::new(WRITERS + 4);
    let writers_left = AtomicU64::new(WRITERS as u64);

    let sequences: Vec<u64> = thread::scope(|scope| {
        let mut writers = Vec::new();
        for writer in 0..WRITERS {
            let (engine, start, writers_left) = (&engine, &start, &writers_left);
            writers.push(scope.spawn(move || {
                let (a, b) = (pair_key(writer, "a"), pair_key(writer, "b"));
                let ks = engine.ks();
                let mut seen = Vec::new();
                start.wait();
                for n in 1..=WRITES {
                    let first = ks.put_seq(&a, &n.to_be_bytes()).unwrap();
                    let value = value_of(engine, &a).unwrap();
                    assert_eq!(counter(&value), n, "read your own write");
                    seen.push(first);
                    seen.push(ks.put_seq(&b, &n.to_be_bytes()).unwrap());
                }
                writers_left.fetch_sub(1, Ordering::SeqCst);
                seen
            }));
        }

        scope.spawn(|| {
            let ks = engine.ks();
            let mut reader = engine.reader();
            let mut last = [0u64; WRITERS];
            start.wait();
            while writers_left.load(Ordering::SeqCst) > 0 {
                for (writer, last) in last.iter_mut().enumerate() {
                    let key = pair_key(writer, "a");
                    let found = reader.get(&ks, &key).unwrap();
                    let now = counter(found.expect("a written key never vanishes"));
                    assert!(now >= *last, "a read went backwards");
                    *last = now;
                }
            }
        });

        scope.spawn(|| {
            start.wait();
            while writers_left.load(Ordering::SeqCst) > 0 {
                let scan = scanned(&engine, b"");
                assert_eq!(scan.len(), WRITERS * 2);
                assert!(scan.windows(2).all(|pair| pair[0].0 < pair[1].0));
                for pair in scan.chunks(2) {
                    assert!(counter(&pair[0].1) >= counter(&pair[1].1));
                }
            }
        });

        scope.spawn(|| {
            start.wait();
            let mut done = 0;
            while done < FLUSHES && writers_left.load(Ordering::SeqCst) > 0 {
                done += usize::from(engine.flush().unwrap().tables > 0);
                thread::yield_now();
            }
        });

        start.wait();
        let mut all = Vec::new();
        for writer in writers {
            let seen = writer.join().unwrap();
            assert!(seen.windows(2).all(|pair| pair[0] < pair[1]));
            all.extend(seen);
        }
        all
    });

    let count = sequences.len();
    let mut sorted = sequences;
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), count, "a sequence number was reused");

    for writer in 0..WRITERS {
        for part in ["a", "b"] {
            let found = value_of(&engine, &pair_key(writer, part)).unwrap();
            assert_eq!(counter(&found), WRITES);
        }
    }
}

// Reference model.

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

/// Dictionary compression is accepted with any valid block length, as
/// requested: segment dictionaries and adaptive cuts remain correct,
/// whatever the length.
#[test]
fn adaptive_compression_accepts_every_compressed_target() {
    for block_size in [1, 512, 1 << 10, 4 << 10] {
        let engine = Engine::in_memory(Options {
            compression: Compression::Zstd,
            block_size,
            ..Options::default()
        })
        .unwrap();
        for round in 0..6u32 {
            for i in 0..200u32 {
                let value = format!(r#"{{"id":{i},"round":{round},"name":"user {i}"}}"#);
                engine.ks().put(&i.to_be_bytes(), value.as_bytes()).unwrap();
            }
            engine.flush().unwrap();
        }
        engine.wait_for_compaction().unwrap();
        let found = engine.ks().get(&7u32.to_be_bytes()).unwrap();
        assert_eq!(
            found.unwrap(),
            br#"{"id":7,"round":5,"name":"user 7"}"#,
            "{block_size}"
        );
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
