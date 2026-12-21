//! Dropping a keyspace while a flush or compaction of it is in progress:
//! the drop does not wait, and the job publishes nothing of the keyspace.

use super::*;
use crate::test_support::{Scratch, wait_until};
use std::sync::Barrier;
use std::sync::atomic::Ordering;

fn manual() -> Options {
    Options {
        background_compaction: None,
        ..Options::default()
    }
}

fn policy() -> CompactionPolicy {
    CompactionPolicy {
        max_overlap: 1,
        ..CompactionPolicy::default()
    }
}

fn background(policy: CompactionPolicy) -> Options {
    Options {
        background_compaction: Some(policy),
        ..manual()
    }
}

/// Three overlapping level-0 runs in "doomed", one run in "kept".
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

/// Releases a paused hook when dropped.
struct ReleaseOnDrop(Arc<Barrier>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.wait();
    }
}

fn retirements(engine: &Engine, id: u32) -> Vec<Weak<dyn Send + Sync>> {
    if let Some(pool) = &engine.core.waves {
        return pool
            .picture(id)
            .unwrap()
            .packed_runs()
            .iter()
            .map(|run| run.retirement())
            .collect();
    }
    let shared = engine.core.read_shared();
    let runs = &shared.keyspaces[&id].runs;
    physical_runs(runs)
        .map(|run| run.run.retirement())
        .collect()
}

/// No reader, cached directory or snapshot reaches the dropped keyspace,
/// and the level-0 mirror matches the live keyspaces.
fn assert_invisible(engine: &Engine, handle: &Keyspace, cached: &mut Reader<'_>) {
    let dropped = |error: crate::Error| assert_eq!(error.kind(), ErrorKind::KeyspaceDropped);
    dropped(handle.get(b"a").unwrap_err());
    dropped(cached.get(handle, b"a").unwrap_err());
    dropped(engine.snapshot().reader().get(handle, b"a").unwrap_err());
    let shared = engine.core.read_shared();
    assert!(!shared.keyspaces.contains_key(&handle.id()));
    assert!(keyspaces::directory_of(&shared.directories, handle.id()).is_none());
    assert_eq!(
        engine.core.gates.level0_flushes.load(Ordering::Acquire),
        shared.level0_flushes
    );
}

/// Checks in-memory invisibility and that a checkpoint omits the dropped keyspace.
fn assert_gone(engine: &Engine, handle: &Keyspace, cached: &mut Reader<'_>) {
    assert_invisible(engine, handle, cached);
    let scratch = Scratch::new("drop-during-job");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, manual()).unwrap();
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
    let engine = Engine::in_memory(background(policy())).unwrap();
    let Pause {
        hook,
        paused,
        release,
        calls: builds,
    } = pause_first();
    *engine.core.after_build.lock().unwrap() = Some(hook);
    let slot = engine.core.compacting.lock().unwrap();
    let (doomed, kept) = fill_runs(&engine);
    let retired = retirements(&engine, doomed.id());
    let mut cached = engine.reader();
    assert_eq!(cached.get(&doomed, b"a").unwrap(), Some(&b"3"[..]));
    drop(slot);
    if engine.core.waves.is_some() {
        // Sealing the overlapping wave starts the gather.
        let pool = engine.core.waves.as_ref().unwrap();
        pool.quiet_now();
    }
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
    let engine = Engine::in_memory(manual()).unwrap();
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

/// A keyspace created under the same name while the old one's job is
/// paused keeps its own runs when the job ends.
#[test]
fn leveled_a_keyspace_recreated_during_a_paused_compaction_is_untouched() {
    let engine = Engine::in_memory(manual()).unwrap();
    let (doomed, _kept) = fill_runs(&engine);
    let retired = retirements(&engine, doomed.id());
    let mut cached = engine.reader();
    let Pause {
        hook,
        paused,
        release,
        ..
    } = pause_first();
    *engine.core.after_build.lock().unwrap() = Some(hook);
    std::thread::scope(|scope| {
        let job = scope.spawn(|| {
            let job = engine
                .core
                .begin_job(CompactionPolicy {
                    max_overlap: 2,
                    ..policy()
                })
                .unwrap()
                .unwrap();
            assert_eq!(job.keyspace, doomed.id());
            job.execute(&mut MergeWorkspace::new())
        });
        paused.wait();
        assert!(engine.drop_keyspace("doomed").unwrap());
        assert!(!job.is_finished(), "the drop returned before the build");
        let again = engine.keyspace("doomed").unwrap();
        assert_ne!(again.id(), doomed.id());
        for value in [&b"new1"[..], b"new2"] {
            again.put(b"a", value).unwrap();
            engine.flush().unwrap();
        }
        let before: Vec<SharedRun> = engine.core.read_shared().keyspaces[&again.id()]
            .runs
            .to_vec();
        assert_eq!(before.len(), 2);
        assert_gone(&engine, &doomed, &mut cached);
        release.wait();
        let report = job.join().unwrap().unwrap();
        assert_eq!(report.output_bytes, 0);
        let shared = engine.core.read_shared();
        let after = &shared.keyspaces[&again.id()].runs;
        assert_eq!(after.len(), before.len());
        assert!(after.iter().zip(&before).all(|(a, b)| Arc::ptr_eq(a, b)));
        drop(shared);
        assert_eq!(again.get(b"a").unwrap().as_deref(), Some(&b"new2"[..]));
    });
    *engine.core.after_build.lock().unwrap() = None;
    assert_settled(&engine, &retired);
    assert_gone(&engine, &doomed, &mut cached);
}

/// Dropping a keyspace while a compaction or quiet flush is paused
/// updates the level-0 mirror immediately and leaves level-0 waits and
/// quiet settle neither hung nor failed.
#[test]
fn leveled_a_drop_unblocks_level0_wait_and_quiet_settle_when_job_is_discarded() {
    // 1) Level-0 writer wait across a discarded compaction.
    let engine = Engine::in_memory(Options {
        memtable_size: 4096,
        background_compaction: Some(policy()),
        ..manual()
    })
    .unwrap();
    let Pause {
        hook,
        paused,
        release,
        ..
    } = pause_first();
    *engine.core.after_build.lock().unwrap() = Some(hook);
    let slot = engine.core.compacting.lock().unwrap();
    let (doomed, kept) = fill_runs(&engine);
    let retired = retirements(&engine, doomed.id());
    engine.set_level0_stop(2);
    drop(slot);
    paused.wait();
    *engine.core.after_build.lock().unwrap() = None;
    // "doomed" still has 2 level-0 runs (one moved to level 1), at the stop.
    assert!(engine.core.level0_full());
    let written = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        // Ends the pause even when an assertion below fails, so the writer,
        // held again once its own flushes fill level 0, can finish.
        let release = ReleaseOnDrop(release);
        let writer = scope.spawn(|| {
            for i in 0..256u32 {
                kept.put(format!("w{i:03}").as_bytes(), &[7; 128]).unwrap();
                written.fetch_add(1, Ordering::SeqCst);
            }
        });
        wait_until(|| engine.core.level0_waits.load(Ordering::SeqCst) > 0);
        assert_eq!(written.load(Ordering::SeqCst), 0);
        assert!(engine.drop_keyspace("doomed").unwrap());
        {
            let shared = engine.core.read_shared();
            let level0 = shared.level0_flushes;
            assert_eq!(
                engine.core.gates.level0_flushes.load(Ordering::Acquire),
                level0,
                "the level-0 mirror updated"
            );
            assert_eq!(level0, shared.keyspaces[&kept.id()].levels.level0_flushes());
        }
        // The drop alone lifts the stop: the writer resumes while the
        // discarded compaction is still paused, and its flushes then fill
        // level 0 of "kept" up to the stop, which only compaction lifts.
        wait_until(|| written.load(Ordering::SeqCst) > 0);
        wait_until(|| engine.core.level0_full());
        drop(release);
        writer.join().unwrap();
    });
    engine.wait_for_compaction().unwrap();
    assert_settled(&engine, &retired);
    assert_eq!(kept.get(b"w255").unwrap().as_deref(), Some(&[7; 128][..]));

    // 2) Quiet tail flush + quiet compaction when the keyspace drops mid-flush.
    let engine = Engine::in_memory(Options {
        memtable_size: 4096,
        ..manual()
    })
    .unwrap();
    let doomed = engine.keyspace("doomed").unwrap();
    for i in 0..8u32 {
        doomed
            .put(format!("q{i:02}").as_bytes(), &[9; 128])
            .unwrap();
    }
    let activity = engine.core.idle_activity().expect("quiet tail is ready");
    let Pause {
        hook,
        paused,
        release,
        ..
    } = pause_first();
    *engine.core.before_flush_build.lock().unwrap() = Some(hook);
    std::thread::scope(|scope| {
        let settle = scope.spawn(|| {
            let next = engine.core.flush_quiet_tail(activity).unwrap();
            engine
                .core
                .compact_when(
                    CompactionPolicy::default(),
                    &mut MergeWorkspace::new(),
                    Some(next),
                )
                .unwrap()
        });
        paused.wait();
        assert!(engine.drop_keyspace("doomed").unwrap());
        assert!(!settle.is_finished(), "the drop returned before the build");
        release.wait();
        assert_eq!(settle.join().unwrap(), None);
    });
    assert_settled(&engine, &[]);
    assert_eq!(engine.core.gates.level0_flushes.load(Ordering::Acquire), 0);
}

/// A scan that cannot start returns its error at every step, never an end.
#[test]
fn a_scan_of_a_dropped_keyspace_fails_at_every_step() {
    let engine = Engine::in_memory(manual()).unwrap();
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
    let engine = Engine::in_memory(manual()).unwrap();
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
