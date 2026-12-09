//! Flushes built in key-range slices on the builder pool.

use super::*;
use crate::block::Value;
use crate::run::ReadWorkspace;
use std::sync::atomic::Ordering::{Relaxed, SeqCst};
use std::sync::mpsc;
use std::time::Duration;

/// Keys per keyspace: three keyspaces of about 1 MiB of input each.
const KEYS: u32 = 4000;
const SPACES: [&str; 3] = ["a", "b", "c"];

/// Raw blocks of at most 4 KiB, so that a slice needs 512 KiB of input.
fn options(background_threads: usize) -> Options {
    Options {
        memtable_size: 16 << 20,
        block_size: 64,
        background_threads,
        background_compaction: None,
        ..Options::default()
    }
}

fn value(key: u32, round: u32) -> Vec<u8> {
    format!(
        "{{\"key\":{key},\"round\":{round},\"pad\":\"{}\"}}",
        "x".repeat(key as usize % 180)
    )
    .into_bytes()
}

/// Writes every keyspace, overwriting and deleting some keys.
fn write(engine: &Engine) {
    for name in SPACES {
        let space = engine.keyspace(name).unwrap();
        for key in 0..KEYS {
            space.put(&key.to_be_bytes(), &value(key, 0)).unwrap();
        }
        for key in (0..KEYS).step_by(7) {
            space.delete(&key.to_be_bytes()).unwrap();
        }
        for key in (0..KEYS).step_by(5) {
            space.put(&key.to_be_bytes(), &value(key, 1)).unwrap();
        }
    }
}

type Entry = (Vec<u8>, u64, Option<Vec<u8>>);

/// Each keyspace's records over its runs in order, its logical input and
/// how many runs hold them.
fn contents(built: &BuiltFlush<'_>) -> Vec<(u32, Vec<Entry>, usize, usize)> {
    let mut workspace = ReadWorkspace::new();
    let mut out = Vec::new();
    for (id, space) in &built.spaces {
        let mut records = Vec::new();
        for run in &space.runs {
            let mut cursor = run.cursor(&mut workspace);
            while let Some(record) = cursor.next_record().unwrap() {
                let value = match record.value {
                    Value::Bytes(bytes) => Some(bytes.to_vec()),
                    Value::Tombstone => None,
                };
                records.push((record.key.to_vec(), record.seq, value));
            }
        }
        out.push((*id, records, space.logical, space.runs.len()));
    }
    out
}

fn expect_all(engine: &Engine) {
    for name in SPACES {
        let space = engine.keyspace(name).unwrap();
        for key in 0..KEYS {
            let expected = if key % 5 == 0 {
                Some(value(key, 1))
            } else if key % 7 == 0 {
                None
            } else {
                Some(value(key, 0))
            };
            assert_eq!(
                space.get(&key.to_be_bytes()).unwrap(),
                expected,
                "{name} {key}"
            );
        }
    }
}

#[test]
fn builder_count_does_not_change_flush_records_or_blocks() {
    let built: Vec<_> = [1, 4]
        .into_iter()
        .map(|threads| {
            let engine = Engine::in_memory(options(threads)).unwrap();
            write(&engine);
            let built = engine.core.begin_flush().unwrap().build();
            let bytes: Vec<_> = built.runs().map(|r| r.as_bytes().into_owned()).collect();
            let contents = contents(&built);
            assert_eq!(engine.core.builders.spawns.load(Relaxed), threads);
            (contents, bytes)
        })
        .collect();
    assert_eq!(built[0].1, built[1].1);
    let (one, sliced) = (&built[0].0, &built[1].0);
    assert_eq!(one.len(), SPACES.len());
    for (one, sliced) in one.iter().zip(sliced) {
        assert_eq!((one.0, &one.1, one.2), (sliced.0, &sliced.1, sliced.2));
        assert!(one.1.iter().any(|(_, _, value)| value.is_none()));
        assert_eq!(one.3, sliced.3);
    }
    let runs: usize = sliced.iter().map(|space| space.3).sum();
    assert!(runs > SPACES.len(), "{runs} runs: the flush was sliced");
}

#[test]
fn a_panicking_slice_publishes_nothing_and_the_flush_can_be_retried() {
    let engine = Engine::in_memory(options(4)).unwrap();
    let failed = Arc::new(AtomicBool::new(false));
    let fail = Arc::clone(&failed);
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 1 && !fail.swap(true, SeqCst) {
            panic!("injected slice failure");
        }
        Box::new(())
    }));
    write(&engine);
    assert!(matches!(engine.flush(), Err(BackgroundError::Panicked(_))));
    assert!(failed.load(SeqCst));
    assert!(
        engine
            .core
            .read_shared()
            .keyspaces
            .values()
            .all(|space| space.runs.is_empty())
    );
    assert!(engine.core.cohorts.has_frozen());
    expect_all(&engine);
    // The cohort is frozen again, so a synchronous flush builds all of it.
    assert!(engine.core.flush_synchronously_up_to(u64::MAX));
    assert!(!engine.core.cohorts.has_frozen());
    let runs: usize = (engine.core.read_shared().keyspaces.values())
        .map(|space| space.runs.len())
        .sum();
    assert!(runs > SPACES.len());
    expect_all(&engine);
    assert!(engine.close().is_err());
}

/// Starts a flush whose first slice waits; returns once it is building,
/// with the sender that lets it go on.
fn hold_first_slice(engine: &Engine) -> mpsc::Sender<()> {
    let (started, building) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 0 {
            started.send(()).unwrap();
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        }
        Box::new(())
    }));
    write(engine);
    let mut parts = engine.core.write_all_partitions();
    engine.core.freeze_cohort(&mut parts, false, false).unwrap();
    drop(parts);
    building.recv_timeout(Duration::from_secs(10)).unwrap();
    release
}

#[test]
fn close_waits_for_slices_being_built() {
    let engine = Engine::in_memory(options(4)).unwrap();
    let release = hold_first_slice(&engine);
    std::thread::scope(|scope| {
        let closer = engine.clone();
        let closing = scope.spawn(move || closer.close());
        release.send(()).unwrap();
        closing.join().unwrap().unwrap();
    });
    assert_eq!(engine.core.builders.spawns.load(Relaxed), 4);
    assert!(engine.core.read_shared().flushes >= 1);
}

#[test]
fn dropping_the_engine_waits_for_slices_being_built() {
    let engine = Engine::in_memory(options(4)).unwrap();
    let release = hold_first_slice(&engine);
    let core = Arc::clone(&engine.core);
    std::thread::scope(|scope| {
        scope.spawn(move || release.send(()).unwrap());
        drop(engine);
    });
    // The last handle's drop stopped the flusher after it published.
    assert!(!core.cohorts.has_frozen());
    assert!(core.read_shared().flushes >= 1);
}

/// A checkpoint neither waits for a flush being built nor includes its
/// runs: it holds the cohort's records, which recovery flushes again.
#[test]
fn a_checkpoint_during_a_sliced_flush_recovers_every_record() {
    let engine = Engine::in_memory(options(4)).unwrap();
    let scratch = crate::test_support::Scratch::new("sliced-flush-checkpoint");
    let release = hold_first_slice(&engine);
    let report = engine.checkpoint_to(&scratch.0).unwrap();
    assert_eq!(report.runs, 0);
    release.send(()).unwrap();
    let recovered = Engine::open(&scratch.0, options(4)).unwrap();
    expect_all(&recovered);
    recovered.flush().unwrap();
    expect_all(&recovered);
    let runs: usize = (recovered.core.read_shared().keyspaces.values())
        .map(|space| space.runs.len())
        .sum();
    assert!(runs > SPACES.len(), "the whole sliced cohort, {runs} runs");
}

#[test]
fn a_tight_memory_limit_builds_fewer_slices_at_once() {
    let workspace = crate::run::workspace_estimate_for([], 64);
    // A workspace allowance of one and a half slice builders.
    let engine = Engine::in_memory(Options {
        memory_limit: Some(workspace * 12),
        ..options(4)
    })
    .unwrap();
    let allowance = engine.core.policy.max_workspace_bytes;
    assert!(allowance < 2 * workspace);
    /// Counts a slice as building until it ends.
    struct Building(Arc<AtomicUsize>);
    impl Drop for Building {
        fn drop(&mut self) {
            self.0.fetch_sub(1, SeqCst);
        }
    }
    let (active, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let most = Arc::clone(&peak);
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |_| {
        most.fetch_max(active.fetch_add(1, SeqCst) + 1, SeqCst);
        Box::new(Building(Arc::clone(&active)))
    }));
    write(&engine);
    let report = engine.flush().unwrap();
    assert!(report.runs > SPACES.len(), "{} runs: sliced", report.runs);
    assert_eq!(peak.load(SeqCst), 1);
    assert!(engine.core.resources.peak_workspace.load(SeqCst) <= allowance);
    expect_all(&engine);
}

#[test]
fn slice_count_bounds_short_runs_even_with_a_small_block_target() {
    let engine = Engine::in_memory(Options {
        block_size: 1,
        compression: Compression::Uncompressed,
        ..options(1)
    })
    .unwrap();
    let space = engine.keyspace("data").unwrap();
    for key in 0..12_000u32 {
        space.put(&key.to_be_bytes(), &[0; 64]).unwrap();
    }
    let built = engine.core.begin_flush().unwrap().build();
    let runs = built.runs().count();
    assert!(
        (2..=32).contains(&runs),
        "a single keyspace produced {runs} short runs"
    );
    assert_eq!(
        contents(&built)
            .iter()
            .map(|space| space.1.len())
            .sum::<usize>(),
        12_000
    );
}
