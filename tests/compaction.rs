//! Compare concurrent writes, flushes, compactions and reads with a map.

use std::collections::BTreeMap;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crate::engine::{Engine, Options};

fn everything(engine: &Engine) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut reader = engine.reader();
    let mut scan = reader.range(&engine.ks(), ..);
    let mut out = Vec::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.push((key.to_vec(), value.to_vec()));
    }
    out
}

fn compact_fully(engine: &Engine) {
    let pool = &engine.core.waves;
    pool.tidy(&engine.core);
}

fn flush_waiting(engine: &Engine) {
    engine.flush().unwrap();
}

#[test]
fn concurrent_compaction_loses_and_resurrects_nothing() {
    const WRITERS: usize = 2;
    const KEYS: usize = 48;
    const ROUNDS: u64 = 400;

    let engine = Engine::in_memory(Options {
        target_run_len: 4 << 10,

        ..Options::default()
    })
    .unwrap();
    let key = |writer: usize, i: usize| format!("w{writer}/{i:03}").into_bytes();
    let barrier = Barrier::new(WRITERS + 3);
    let writing = AtomicBool::new(true);
    let compactions = std::sync::atomic::AtomicUsize::new(0);

    thread::scope(|scope| {
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (engine, barrier) = (&engine, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    for round in 1..=ROUNDS {
                        for i in 0..KEYS {
                            if round == ROUNDS && i % 2 == 1 {
                                engine.ks().delete(&key(writer, i)).unwrap();
                            } else {
                                engine
                                    .ks()
                                    .put(&key(writer, i), &round.to_be_bytes())
                                    .unwrap();
                            }
                        }
                        // Overlapping runs accumulate while writing goes on.
                        if round % 10 == 0 {
                            flush_waiting(engine);
                        }
                    }
                })
            })
            .collect();
        scope.spawn(|| {
            barrier.wait();
            while writing.load(Ordering::Acquire) {
                flush_waiting(&engine);
            }
        });
        scope.spawn(|| {
            barrier.wait();
            while writing.load(Ordering::Acquire) {
                if engine.core.waves.eager(&engine.core).unwrap() {
                    compactions.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        scope.spawn(|| {
            barrier.wait();
            // Per key: the last round seen, and whether it was deleted.
            let mut seen: BTreeMap<Vec<u8>, (u64, bool)> = BTreeMap::new();
            let ks = engine.ks();
            let mut reader = engine.reader();
            while writing.load(Ordering::Acquire) {
                let mut scan = reader.range(&ks, ..);
                let mut present = Vec::new();
                while let Some((key, value)) = scan.next().unwrap() {
                    let round = u64::from_be_bytes(value.try_into().unwrap());
                    present.push((key.to_vec(), round));
                }
                drop(scan);
                for (key, round) in &present {
                    let (last, deleted) = seen.entry(key.clone()).or_insert((0, false));
                    assert!(!*deleted, "{key:?} returned after its delete");
                    assert!(*round >= *last, "{key:?} went back to round {round}");
                    *last = *round;
                }
                for (key, (_, deleted)) in &mut seen {
                    if !present.iter().any(|(k, _)| k == key) {
                        *deleted = true;
                    }
                }
            }
        });
        // Every writer is joined before any failure is raised, so that the
        // other threads stop rather than spin on.
        let joined: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        writing.store(false, Ordering::Release);
        for result in joined {
            result.unwrap();
        }
    });

    flush_waiting(&engine);
    // Give the worker work after the manual compactor has stopped, so its
    // participation does not depend on winning their mutex race.
    for _ in 0..3 {
        engine.ks().put(&key(0, 0), &ROUNDS.to_be_bytes()).unwrap();
        flush_waiting(&engine);
    }
    engine.wait_for_compaction().unwrap();
    assert!(engine.engine_stats().max_overlap <= 2);
    assert!(engine.background_status().unwrap().compactions > 0);
    compact_fully(&engine);
    let expected: Vec<_> = (0..WRITERS)
        .flat_map(|writer| (0..KEYS).step_by(2).map(move |i| (writer, i)))
        .map(|(writer, i)| (key(writer, i), ROUNDS.to_be_bytes().to_vec()))
        .collect::<BTreeMap<_, _>>()
        .into_iter()
        .collect();
    assert_eq!(everything(&engine), expected);
    assert_eq!(engine.engine_stats().runs, 1);
    // The compactor is not guaranteed a turn; record whether it had one.
    eprintln!(
        "manual compactions during writing: {}; background: {:?}",
        compactions.into_inner(),
        engine.background_status()
    );
}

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
        assert!(detail.level0_runs <= 1, "{}: {detail:?}", detail.name);
    }
    let pool = &engine.core.waves;
    let status = pool.status();
    assert!(status.running && !status.busy);
    assert_eq!(engine.engine_stats().level0_runs, 0);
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

    let single = Engine::in_memory(Options::default()).unwrap();
    single.ks().put(b"k", b"v").unwrap();
    single.flush().unwrap();
    single.wait_for_compaction().unwrap();
    assert_eq!(single.engine_stats().runs, 1);
}
