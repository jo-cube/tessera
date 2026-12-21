//! Dropping a keyspace while a flush or compaction of it is in progress:
//! the drop does not wait, and the job publishes nothing of the keyspace.

use super::*;
use crate::test_support::{Scratch, wait_until};
use std::sync::Barrier;
use std::sync::atomic::Ordering;

#[test]
fn a_full_store_still_reports_a_dropped_keyspace() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        partitions: Some(2),
        ..Options::default()
    })
    .unwrap();
    let old = engine.keyspace("rows").unwrap();
    engine.drop_keyspace("rows").unwrap();
    let new = engine.keyspace("rows").unwrap();
    let ledger = engine.core.chunks.ledger();
    let pin = ledger.charge(crate::ledger::Account::Retained, ledger.writer_limits().0);
    let mut batch = WriteBatch::new();
    batch.put(&new, b"a", b"uncommitted");
    batch.delete(&old, b"a");
    let dropped = |error: crate::Error| assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
    dropped(engine.write(&batch).unwrap_err());
    dropped(old.put(b"a", b"x").unwrap_err());
    dropped(old.delete(b"a").unwrap_err());
    let other = (0..=255u8)
        .find(|k| new.partition_of(&[*k]) != new.partition_of(b"a"))
        .unwrap();
    batch.put(&new, &[other], b"x");
    dropped(engine.write(&batch).unwrap_err());
    let err = engine.write_each(&batch).unwrap_err();
    assert!(err.unapplied_indices().eq(0..3));
    dropped(err);
    let mut sorted = WriteBatch::new();
    sorted.put(&old, b"a", b"x");
    dropped(engine.ingest_sorted(&sorted).unwrap_err().into());
    assert_eq!(engine.core.current_seq(), 0);
    assert_eq!(new.get(b"a").unwrap(), None);
    drop(pin);
    new.put(b"a", b"live").unwrap();
}

fn fill_runs(engine: &Engine) -> (Keyspace, Keyspace) {
    let doomed = engine.keyspace("doomed").unwrap();
    let kept = engine.keyspace("kept").unwrap();
    kept.put(b"k", b"kept").unwrap();
    for value in [&b"1"[..], b"2", b"3"] {
        doomed.put(b"a", value).unwrap();
        doomed.put(b"z", value).unwrap();
        engine.flush().unwrap();
    }
    (doomed, kept)
}

type Hook = Arc<dyn Fn() + Send + Sync>;

struct Pause {
    hook: Hook,
    paused: Arc<Barrier>,
    release: Arc<Barrier>,
    calls: Arc<AtomicUsize>,
}

/// A hook that pauses at its first call until released, and counts calls.
fn pause_first() -> Pause {
    let (paused, release) = (Arc::new(Barrier::new(2)), Arc::new(Barrier::new(2)));
    let calls = Arc::new(AtomicUsize::new(0));
    let (p, r, c) = (
        Arc::clone(&paused),
        Arc::clone(&release),
        Arc::clone(&calls),
    );
    let hook = Arc::new(move || {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            p.wait();
            r.wait();
        }
    });
    Pause {
        hook,
        paused,
        release,
        calls,
    }
}

fn retirements(engine: &Engine, id: u32) -> Vec<Weak<dyn Send + Sync>> {
    let pool = &engine.core.waves;
    pool.picture(id)
        .unwrap()
        .packed_runs()
        .iter()
        .map(|run| run.retirement())
        .collect()
}

/// No reader, cached directory or snapshot reaches the dropped keyspace,
fn assert_invisible(engine: &Engine, handle: &Keyspace, cached: &mut Reader<'_>) {
    let dropped = |error: crate::Error| assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
    dropped(handle.get(b"a").unwrap_err());
    dropped(cached.get(handle, b"a").unwrap_err());
    dropped(engine.snapshot().reader().get(handle, b"a").unwrap_err());
    let shared = engine.core.read_shared();
    assert!(!shared.keyspaces.contains_key(&handle.id()));
    assert!(!shared.live_ids.contains(&handle.id()));
    assert!(engine.core.waves.picture(handle.id()).is_none());
}

/// Checks in-memory invisibility and that a checkpoint omits the dropped keyspace.
fn assert_gone(engine: &Engine, handle: &Keyspace, cached: &mut Reader<'_>) {
    assert_invisible(engine, handle, cached);
    let scratch = Scratch::new("drop-during-job");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, Options::default()).unwrap();
    let names = engine.keyspaces();
    assert_eq!(recovered.keyspaces(), names);
    // Only a keyspace re-created under the name is there, with its own data.
    if names.iter().any(|name| name == "doomed") {
        let read = |e: &Engine| e.keyspace("doomed").unwrap().get(b"a").unwrap();
        assert_eq!(read(&recovered), read(engine));
    }
}

/// Once the discarded job ends, its output, workspace and the inputs it
/// held are released.
fn assert_settled(engine: &Engine, retired: &[Weak<dyn Send + Sync>]) {
    wait_until(|| {
        let stats = engine.engine_stats();
        stats.build_output_bytes == 0
            && stats.build_workspace_bytes == 0
            && stats.retained_run_bytes == 0
            && retired.iter().all(|run| run.strong_count() == 0)
    });
}

#[test]
fn a_drop_returns_while_a_compaction_build_is_paused() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let Pause {
        hook,
        paused,
        release,
        calls: builds,
    } = pause_first();
    *engine.core.after_build.lock().unwrap() = Some(hook);
    let (doomed, kept) = fill_runs(&engine);
    let retired = retirements(&engine, doomed.id());
    let mut cached = engine.reader();
    assert_eq!(cached.get(&doomed, b"a").unwrap(), Some(&b"3"[..]));
    let pool = &engine.core.waves;
    // Sealing the overlapping wave starts the gather.
    pool.quiet_now();
    paused.wait();
    assert!(engine.drop_keyspace("doomed").unwrap());
    assert!(
        engine.background_status().unwrap().busy,
        "the drop returned before the build"
    );
    assert_gone(&engine, &doomed, &mut cached);
    *engine.core.after_build.lock().unwrap() = None;
    release.wait();
    engine.wait_for_compaction().unwrap();
    let status = engine.background_status().unwrap();
    assert_eq!(
        (status.failures, status.last_failure, status.panic),
        (0, None, None)
    );
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    assert_settled(&engine, &retired);
    assert_gone(&engine, &doomed, &mut cached);
    assert_eq!(kept.get(b"k").unwrap().as_deref(), Some(&b"kept"[..]));
}

#[test]
fn a_drop_returns_while_a_flush_build_is_paused() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let doomed = engine.keyspace("doomed").unwrap();
    let kept = engine.keyspace("kept").unwrap();
    doomed.put(b"a", b"flushed").unwrap();
    engine.flush().unwrap();
    let retired = retirements(&engine, doomed.id());
    doomed.put(b"a", b"in memory").unwrap();
    kept.put(b"k", b"kept").unwrap();
    let mut cached = engine.reader();
    assert_eq!(cached.get(&doomed, b"a").unwrap(), Some(&b"in memory"[..]));
    let Pause {
        hook,
        paused,
        release,
        ..
    } = pause_first();
    *engine.core.before_flush_build.lock().unwrap() = Some(hook);
    std::thread::scope(|scope| {
        let flush = scope.spawn(|| engine.flush());
        paused.wait();
        assert!(engine.drop_keyspace("doomed").unwrap());
        assert!(!flush.is_finished(), "the drop returned before the build");
        assert_invisible(&engine, &doomed, &mut cached);
        release.wait();
        flush.join().unwrap().unwrap();
    });
    assert_settled(&engine, &retired);
    assert_gone(&engine, &doomed, &mut cached);
    assert_eq!(kept.get(b"k").unwrap().as_deref(), Some(&b"kept"[..]));
    let shared = engine.core.read_shared();
    let kept_space = &shared.keyspaces[&kept.id()];
    assert_eq!(
        engine.core.storage(kept.id(), kept_space).0,
        1,
        "the flush published the live keyspace"
    );
    assert_eq!(shared.keyspaces.len(), 1);
    drop(shared);
    assert!(!engine.core.cohorts.has_frozen());
}

/// A scan that cannot start returns its error at every step, never an end.
#[test]
fn a_scan_of_a_dropped_keyspace_fails_at_every_step() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let (doomed, _kept) = fill_runs(&engine);
    let snapshot = engine.snapshot();
    assert!(engine.drop_keyspace("doomed").unwrap());
    let later = engine.snapshot();
    let (mut latest, mut before, mut after) = (engine.reader(), snapshot.reader(), later.reader());
    let mut latest = latest.range(&doomed, ..);
    let mut after = after.range(&doomed, ..);
    for _ in 0..3 {
        for scan in [&mut latest, &mut after] {
            let error = scan.next().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::KeyspaceDropped, "{error}");
        }
    }
    // A snapshot taken before the drop keeps reading the keyspace.
    assert_eq!(
        before.range(&doomed, ..).next().unwrap(),
        Some((&b"a"[..], &b"3"[..]))
    );
}

/// A scan that fails because its keyspace was dropped holds no view, so an
/// idle reader does not keep sources the engine has since replaced.
#[test]
fn a_failed_scan_pins_nothing() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let (doomed, kept) = fill_runs(&engine);
    kept.put(b"m", &[7; 4096]).unwrap();
    let mut reader = engine.reader();
    assert!(engine.drop_keyspace("doomed").unwrap());
    let error = reader.range(&doomed, ..).next().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
    engine.flush().unwrap();
    assert_eq!(engine.engine_stats().snapshot_bytes, 0);
    drop(reader);
}
