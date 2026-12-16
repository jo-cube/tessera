use super::*;
use crate::test_support::{HANG_GUARD, Scratch};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

mod admission;
mod boundary;

const KEYS: u16 = 256;
fn options() -> Options {
    Options {
        memtable_size: 1 << 20,
        target_run_len: 64 << 10,
        background_threads: 1,
        background_compaction: None,
        ..Options::default()
    }
}
fn fixture() -> Engine {
    fixture_with_threads(1)
}
fn fixture_with_threads(background_threads: usize) -> Engine {
    fixture_with_options(Options {
        background_threads,
        ..options()
    })
}
fn fixture_with_options(options: Options) -> Engine {
    let engine = Engine::in_memory(options).unwrap();
    let runs: Vec<_> = (0..8)
        .map(|group| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::Zstd, 128, &engine.core.chunks);
            for key in group * 32..(group + 1) * 32u16 {
                builder
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[0; 128]))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(runs).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    for key in 0..KEYS {
        engine.ks().put(&key.to_be_bytes(), &[1; 128]).unwrap();
    }
    engine.flush().unwrap();
    engine.core.piece_budget.store(1, Ordering::Relaxed);
    engine
}
fn check(snapshot: &Snapshot, ks: &Keyspace, expected: impl Fn(u16) -> Option<Vec<u8>>) {
    let mut reader = snapshot.reader();
    let mut scan = reader.range(ks, ..);
    for key in 0..KEYS {
        if let Some(value) = expected(key) {
            let record = scan.next().unwrap().unwrap();
            assert_eq!(record, (&key.to_be_bytes()[..], value.as_slice()));
        }
    }
    assert!(scan.next().unwrap().is_none());
    drop(scan);
    let keys: Vec<_> = (0..KEYS).map(u16::to_be_bytes).collect();
    for (at, value) in reader.multi_get(ks, &keys).unwrap().iter().enumerate() {
        assert_eq!(*value, expected(at as u16).as_deref());
    }
    for key in 0..KEYS {
        assert_eq!(
            reader.get(ks, &key.to_be_bytes()).unwrap(),
            expected(key).as_deref()
        );
    }
    for prefix in [vec![], vec![0], vec![0, 31], vec![255]] {
        let mut scan = reader.prefix(ks, &prefix);
        let mut expected = (0..KEYS)
            .filter(|k| k.to_be_bytes().starts_with(&prefix))
            .filter_map(|k| expected(k).map(|v| (k, v)));
        while let Some(record) = scan.next().unwrap() {
            let (key, value) = expected.next().unwrap();
            assert_eq!(record, (&key.to_be_bytes()[..], value.as_slice()));
        }
        assert!(expected.next().is_none());
    }
}
fn ones(_: u16) -> Option<Vec<u8>> {
    Some(vec![1; 128])
}

#[test]
fn admission_at_capacity_waits_for_the_last_piece_to_release_inputs() {
    use crate::ledger::Account;
    let engine = fixture_with_options(Options {
        memory_limit: Some(64 << 20),
        // Each piece fills more than half a run, leaving no neighbour merge.
        target_run_len: 6 << 10,
        ..options()
    });
    let (published, ready) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    *engine.core.after_piece_publish.lock().unwrap() = Some(Arc::new(move || {
        published.send(()).unwrap();
        go.lock().unwrap().recv().unwrap();
    }));
    let engine = &engine;
    std::thread::scope(move |scope| {
        let job = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap());
        crate::test_support::wait_until(|| ready.try_recv().is_ok() || job.is_finished());
        assert!(!job.is_finished());
        let ledger = engine.core.chunks.ledger();
        let ceiling = ledger.writer_limits().0;
        // Returning the publication charge alone cannot make room.
        let _pin = ledger.charge(Account::Runs, ceiling + 1 - ledger.used());
        let waits = ledger.wait_count();
        let writer = scope.spawn(|| engine.ks().put(b"after", b"v"));
        crate::test_support::wait_until(|| writer.is_finished() || ledger.wait_count() > waits);
        resume.send(()).unwrap();
        job.join().unwrap();
        writer.join().unwrap().unwrap();
        assert!(ledger.wait_count() > waits);
    });
}

#[test]
fn readers_snapshots_and_checkpoints_cross_piece_publications() {
    let engine = fixture();
    let before = engine.snapshot();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Mutex::new(resume_rx);
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        ready_tx.send(()).unwrap();
        resume_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
    }));
    let scratch = Scratch::new("piece-checkpoint");
    let mut pins = Vec::new();
    std::thread::scope(|scope| {
        let job = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap());
        ready_rx.recv_timeout(HANG_GUARD).unwrap();
        let held = engine.snapshot();
        let guard = engine.core.read_shared();
        resume_tx.send(()).unwrap();
        crate::test_support::wait_until(|| engine.core.shared_waiters.load(Ordering::Acquire) > 0);
        assert!(
            ready_rx.try_recv().is_err(),
            "publication waits for the state lock"
        );
        drop(guard);
        let ks = engine.ks();
        let mut reader = held.reader();
        let mut scan = reader.range(&ks, ..);
        for key in 0..KEYS {
            assert_eq!(scan.next().unwrap().unwrap().0, key.to_be_bytes());
        }
        assert!(scan.next().unwrap().is_none());
        drop(scan);
        ready_rx.recv_timeout(HANG_GUARD).unwrap();
        let middle = engine.snapshot();
        check(&middle, &engine.ks(), ones);
        assert_eq!(before.get_seq(&0u16.to_be_bytes()).unwrap().0, 1);
        assert_eq!(middle.get_seq(&0u16.to_be_bytes()).unwrap().0, 0);
        assert_eq!(middle.get_seq(&32u16.to_be_bytes()).unwrap().0, 33);
        let state = engine.core.read_state();
        assert_eq!(
            state.only().directory.group_count(),
            deepest_overlap(&state.only().runs)
        );
        assert_eq!(state.only().directory.group_count(), 2);
        drop(state);
        assert!(
            engine.core.read_state().only().levels.runs()[0]
                .iter()
                .any(|r| r.run.slice().is_some())
        );
        engine.checkpoint_to(&scratch.0).unwrap();
        let recovered = Engine::open(&scratch.0, options()).unwrap();
        check(&recovered.snapshot(), &recovered.ks(), ones);
        assert_eq!(
            recovered
                .core
                .read_state()
                .only()
                .levels
                .checkpoint_runs()
                .iter()
                .map(|(_, _, r)| r.run.slice().map(|(a, b)| (a.to_vec(), b.to_vec())))
                .collect::<Vec<_>>(),
            engine
                .core
                .read_state()
                .only()
                .levels
                .checkpoint_runs()
                .iter()
                .map(|(_, _, r)| r.run.slice().map(|(a, b)| (a.to_vec(), b.to_vec())))
                .collect::<Vec<_>>()
        );
        let reader = scope.spawn(|| {
            for _ in 0..20 {
                check(&engine.snapshot(), &engine.ks(), ones);
            }
        });
        resume_tx.send(()).unwrap();
        for _ in 2..8 {
            ready_rx.recv_timeout(HANG_GUARD).unwrap();
            resume_tx.send(()).unwrap();
        }
        let report = job.join().unwrap();
        assert_eq!(report.stats.records_written, usize::from(KEYS));
        reader.join().unwrap();
        pins.push(middle);
    });
    let after = engine.snapshot();
    assert_eq!(after.get_seq(&0u16.to_be_bytes()).unwrap().0, 0);
    assert_eq!(engine.engine_stats().max_overlap, 1);
    for pin in [&before, &pins[0], &after] {
        check(pin, &engine.ks(), ones);
    }
    assert!(engine.engine_stats().retained_run_bytes > 0);
    drop((pins, before, after));
    assert_eq!(engine.engine_stats().retained_run_bytes, 0);
}

#[test]
fn a_middle_piece_refusal_keeps_published_ranges_and_releases_charges() {
    let engine = fixture();
    let retired = engine.core.read_state().only().levels.runs()[1][0]
        .run
        .retirement();
    let original_ids: Vec<_> = engine.core.read_state().only().levels.runs()[1]
        .iter()
        .map(|r| r.id)
        .collect();
    engine.core.fail_piece.store(3, Ordering::Relaxed);
    assert_eq!(
        engine.compact(&mut MergeWorkspace::new()),
        Err(CompactionError::Stale)
    );
    assert_eq!(
        retired.strong_count(),
        0,
        "completed bottom input was freed"
    );
    let state = engine.core.read_state();
    assert!(
        state.only().levels.runs()[1]
            .iter()
            .all(|r| !original_ids[..2].contains(&r.id))
    );
    assert!(
        state.only().levels.runs()[1]
            .iter()
            .any(|r| r.id == original_ids[2])
    );
    drop(state);
    check(&engine.snapshot(), &engine.ks(), ones);
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    let scratch = Scratch::new("piece-refused");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, options()).unwrap();
    check(&recovered.snapshot(), &recovered.ks(), ones);
    engine.core.fail_piece.store(0, Ordering::Relaxed);
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    check(&engine.snapshot(), &engine.ks(), ones);
}

#[test]
fn interleaved_skipped_run_contests_erasure_in_every_piece() {
    let engine = fixture();
    // A skipped, interleaved L0 update is older than a selected update but
    // newer than bottom. It contests only its present keys through its filter.
    for key in (0..KEYS).step_by(3) {
        engine.ks().put(&key.to_be_bytes(), b"skipped").unwrap();
    }
    engine.flush().unwrap();
    for key in (0..KEYS).step_by(2) {
        engine.ks().put(&key.to_be_bytes(), b"newest").unwrap();
    }
    engine.flush().unwrap();
    let state = engine.core.read_state();
    let l0 = state.only().levels.runs()[0].clone();
    drop(state);
    let mut job = engine
        .core
        .begin_job(CompactionPolicy {
            max_overlap: 3,
            ..CompactionPolicy::default()
        })
        .unwrap()
        .unwrap();
    // Explicitly select the first and third sources, leaving the second.
    job.inputs.retain(|r| !Arc::ptr_eq(r, &l0[1]));
    job.source_count = 2;
    job.others.push(l0[1].clone());
    let before = engine.snapshot();
    job.execute(&mut MergeWorkspace::new()).unwrap();
    let expected = |key| {
        if key % 2 == 0 {
            Some(b"newest".to_vec())
        } else if key % 3 == 0 {
            Some(b"skipped".to_vec())
        } else {
            ones(key)
        }
    };
    check(&engine.snapshot(), &engine.ks(), expected);
    check(&before, &engine.ks(), expected);
    let state = engine.core.read_state();
    for run in &state.only().levels.runs()[1] {
        let mut ws = crate::run::ReadWorkspace::new();
        let mut cursor = run.run.cursor(&mut ws);
        while let Some(record) = cursor.next_record().unwrap() {
            let key = u16::from_be_bytes(record.key.try_into().unwrap());
            if key % 6 == 0 {
                assert!(record.seq > 0, "older skipped version must contest");
            }
            if key % 2 == 0 && key % 3 != 0 {
                assert_eq!(record.seq, 0);
            }
        }
    }
}

#[test]
fn randomized_model_forces_many_pieces_per_job() {
    randomized_pieces(1);
}
#[test]
fn randomized_model_forces_many_concurrent_pieces_per_job() {
    randomized_pieces(4);
}
fn randomized_pieces(threads: usize) {
    let engine = fixture_with_threads(threads);
    engine
        .core
        .piece_output_budget
        .store(32 << 10, Ordering::Relaxed);
    let publications = Arc::new(AtomicUsize::new(0));
    let count = publications.clone();
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        count.fetch_add(1, Ordering::Relaxed);
    }));
    let mut model = vec![Some(vec![1; 128]); usize::from(KEYS)];
    let mut rng = super::super::compaction_model_tests::Rng(0x32);
    for round in 0..12u8 {
        for _ in 0..100 {
            let key = rng.below(u64::from(KEYS)) as u16;
            if rng.below(4) == 0 {
                engine.ks().delete(&key.to_be_bytes()).unwrap();
                model[usize::from(key)] = None;
            } else {
                let value = vec![round; 128];
                engine.ks().put(&key.to_be_bytes(), &value).unwrap();
                model[usize::from(key)] = Some(value);
            }
        }
        engine.flush().unwrap();
        while engine
            .compact(&mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
        check(&engine.snapshot(), &engine.ks(), |key| {
            model[usize::from(key)].clone()
        });
    }
    assert!(publications.load(Ordering::Relaxed) > 20);
}

#[test]
fn corruption_in_a_middle_piece_preserves_completed_publications() {
    let engine = fixture();
    let (clean, damaged, first) = {
        let state = engine.core.read_state();
        let clean = state.only().levels.runs()[1][2].clone();
        let damaged = published(vec![clean.run.damaged_at(12)]).next().unwrap();
        let first = state.only().levels.runs()[1][0].run.retirement();
        (clean, damaged, first)
    };
    let replace = |old: &SharedRun, new: &SharedRun| {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space
            .levels
            .replace(
                std::slice::from_ref(old),
                std::slice::from_ref(new),
                Dest::Level(1),
            )
            .unwrap();
        space.runs.remove_named(std::slice::from_ref(old));
        space.runs.extend([new.clone()]);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
    };
    replace(&clean, &damaged);
    assert!(matches!(
        engine.compact(&mut MergeWorkspace::new()),
        Err(CompactionError::Read(_))
    ));
    assert_eq!(first.strong_count(), 0);
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    // Newer source records still hide the damaged older versions in point reads.
    for key in 0..KEYS {
        assert_eq!(engine.get_seq(&key.to_be_bytes()).unwrap().1, &[1; 128]);
    }
    // Repair only the damaged fixture, then verify scans and a resumed job.
    replace(&damaged, &clean);
    check(&engine.snapshot(), &engine.ks(), ones);
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    check(&engine.snapshot(), &engine.ks(), ones);
}

#[test]
fn pieces_publish_out_of_order_and_recover_holes_with_shared_storage() {
    let engine = fixture_with_threads(4);
    engine
        .core
        .piece_output_budget
        .store(32 << 10, Ordering::Relaxed);
    let before = engine.snapshot();
    let permission = Arc::new((Mutex::new(1u64 << 1), std::sync::Condvar::new()));
    let permits = permission.clone();
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        let (lock, changed) = &*permits;
        let mut allowed = lock.lock().unwrap();
        while *allowed & (1 << index) == 0 {
            allowed = changed.wait(allowed).unwrap();
        }
    }));
    let scratch = Scratch::new("out-of-order-piece-holes");
    // Only the coordinator publishes, so it must not build a held piece:
    // with every builder idle it leaves all of them to the pool.
    crate::test_support::wait_until(|| engine.core.builders.quiet());
    std::thread::scope(|scope| {
        let job = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap());
        crate::test_support::wait_until(|| engine.get_seq(&32u16.to_be_bytes()).unwrap().0 == 0);
        let middle = engine.snapshot();
        assert_eq!(middle.get_seq(&0u16.to_be_bytes()).unwrap().0, 1);
        check(&middle, &engine.ks(), ones);
        let expected_bytes = engine.engine_stats().run_bytes;
        {
            let state = engine.core.read_state();
            assert_eq!(state.only().levels.runs()[0].len(), 7);
            assert_eq!(
                physical_runs(&state.only().levels.runs()[0].to_vec()).count(),
                1
            );
            assert_eq!(
                state.only().directory.group_count(),
                deepest_overlap(&state.only().runs)
            );
        }
        engine.checkpoint_to(&scratch.0).unwrap();
        let recovered = Engine::open(&scratch.0, options()).unwrap();
        assert_eq!(
            recovered.engine_stats().run_bytes,
            expected_bytes,
            "recovery shares one physical file among views"
        );
        check(&recovered.snapshot(), &recovered.ks(), ones);
        while recovered
            .compact(&mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
        check(&recovered.snapshot(), &recovered.ks(), ones);
        // A flush remains independent while all remaining builders are paused.
        engine.ks().put(&10u16.to_be_bytes(), b"late").unwrap();
        engine.flush().unwrap();
        *permission.0.lock().unwrap() = u64::MAX;
        permission.1.notify_all();
        assert_eq!(job.join().unwrap().stats.records_written, usize::from(KEYS));
        check(&before, &engine.ks(), ones);
        check(&middle, &engine.ks(), ones);
    });
    check(&engine.snapshot(), &engine.ks(), |key| {
        if key == 10 {
            Some(b"late".to_vec())
        } else {
            ones(key)
        }
    });
    drop(before);
    assert_eq!(engine.engine_stats().retained_run_bytes, 0);
    #[cfg(feature = "diagnostics")]
    {
        let m = diagnostics::maintenance(&engine);
        assert_eq!(m.unpublished_bytes, 0);
        assert!(m.peak_active_pieces >= 2 && m.peak_active_pieces <= 4);
        assert!(m.peak_unpublished_bytes <= m.output_limit);
        assert!(m.peak_reserved_bytes <= m.output_limit);
    }
}

#[test]
fn an_underestimated_concurrent_piece_retries_alone_instead_of_failing() {
    let engine = fixture_with_threads(4);
    // Every first request is far below the output, and no allowance is forced.
    engine.core.piece_request.store(1, Ordering::Relaxed);
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    check(&engine.snapshot(), &engine.ks(), ones);
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    #[cfg(feature = "diagnostics")]
    {
        let m = diagnostics::maintenance(&engine);
        assert!(m.piece_retries > 0);
        assert_eq!(m.unpublished_bytes, 0);
    }
}

#[test]
fn concurrent_output_refusal_keeps_every_view_readable_and_checkpointable() {
    let engine = fixture_with_threads(4);
    engine.core.piece_output_budget.store(1, Ordering::Relaxed);
    assert!(matches!(
        engine.compact(&mut MergeWorkspace::new()),
        Err(CompactionError::OutputLimit { limit: 4, .. })
    ));
    check(&engine.snapshot(), &engine.ks(), ones);
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    let scratch = Scratch::new("concurrent-piece-refusal");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, options()).unwrap();
    assert_eq!(
        recovered.engine_stats().run_bytes,
        engine.engine_stats().run_bytes
    );
    check(&recovered.snapshot(), &recovered.ks(), ones);
    while recovered
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    check(&recovered.snapshot(), &recovered.ks(), ones);
}

#[test]
fn one_builder_publishes_small_bottom_ranges_before_building_the_next() {
    let engine = fixture_with_options(Options {
        target_run_len: 4 << 10,
        ..options()
    });
    // Use the real planner estimate, rather than the forced-piece test mode.
    engine.core.piece_budget.store(0, Ordering::Relaxed);
    let first = engine.core.read_state().only().levels.runs()[1][0]
        .run
        .retirement();
    let builds = Arc::new(AtomicUsize::new(0));
    let count = builds.clone();
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        if count.fetch_add(1, Ordering::Relaxed) > 0 {
            assert_eq!(first.strong_count(), 0, "the prior small range has retired");
        }
    }));
    engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert!(builds.load(Ordering::Relaxed) > 1);
    check(&engine.snapshot(), &engine.ks(), ones);
}

#[cfg(feature = "diagnostics")]
#[test]
fn piecewise_compaction_and_ingestion_record_diagnostics() {
    let engine = fixture_with_threads(1);
    let bottom_runs = engine.core.read_state().only().levels.runs()[1].clone();
    let expected_blocks: u64 = bottom_runs
        .iter()
        .map(|r| r.run.view().block_count() as u64)
        .sum();
    let expected_raw: u64 = bottom_runs
        .iter()
        .map(|r| r.run.merged_raw_len() as u64)
        .sum();
    let expected_segments: u64 = bottom_runs
        .iter()
        .map(|r| r.run.view().segment_count() as u64)
        .sum();

    engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    let copy = engine.core.chunks.copy_counters();
    assert_eq!(copy.input_blocks, expected_blocks);
    assert_eq!(copy.input_raw, expected_raw);
    assert_eq!(copy.input_segments, expected_segments);

    let before = engine.core.chunks.work_counters()[0];
    let mut batch = WriteBatch::new();
    batch.put(&engine.ks(), b"ingest-a", b"value-a");
    batch.put(&engine.ks(), b"ingest-b", b"value-b");
    engine.ingest_sorted(&batch).unwrap();
    let after = engine.core.chunks.work_counters()[0];
    assert!(after[1] > before[1], "ingestion should record raw output");
    assert!(
        after[2] > before[2],
        "ingestion should record stored output"
    );
}

/// Levels and the run set agree, every key reads once with its newest
/// value, and no build charge is left behind.
fn assert_valid_after_abandon(engine: &Engine) {
    {
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
        assert_eq!(
            state.level0_flushes,
            state.only().levels.level0_flushes(),
            "the published level-0 count follows the levels"
        );
    }
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    check(&engine.snapshot(), &engine.ks(), ones);
}

#[test]
fn a_panic_after_two_serial_pieces_keeps_them_and_the_next_job_completes() {
    let engine = fixture();
    let before = engine.snapshot();
    let builds = Arc::new(AtomicUsize::new(0));
    let counted = builds.clone();
    // The third build panics outside the state lock, after two publications.
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        if counted.fetch_add(1, Ordering::SeqCst) == 2 {
            panic!("injected piece build failure");
        }
    }));
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.compact(&mut MergeWorkspace::new())
    }));
    assert!(unwound.is_err());
    assert_eq!(builds.load(Ordering::SeqCst), 3);
    *engine.core.after_build.lock().unwrap() = None;
    {
        let state = engine.core.read_state();
        // Two bottom inputs were replaced; the source remains as one sliced view.
        assert!(state.only().levels.runs()[0].iter().any(|r| {
            r.run
                .slice()
                .is_some_and(|(min, _)| min == 64u16.to_be_bytes())
        }));
    }
    assert_valid_after_abandon(&engine);
    check(&before, &engine.ks(), ones);
    // The state lock is not poisoned and the next jobs finish the range.
    engine.ks().put(&7u16.to_be_bytes(), &[1; 128]).unwrap();
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    assert_valid_after_abandon(&engine);
}

#[test]
fn a_panicking_concurrent_piece_leaves_a_valid_tree_and_the_next_job_completes() {
    let engine = fixture_with_threads(4);
    engine
        .core
        .piece_output_budget
        .store(32 << 10, Ordering::Relaxed);
    let before = engine.snapshot();
    // Whichever other pieces publish first, the outcome below is the same.
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(|index| {
        if index == 2 {
            panic!("injected concurrent piece failure");
        }
    }));
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        engine.compact(&mut MergeWorkspace::new())
    }));
    assert!(unwound.is_err());
    *engine.core.before_piece.lock().unwrap() = None;
    assert_valid_after_abandon(&engine);
    check(&before, &engine.ks(), ones);
    let scratch = Scratch::new("panicked-concurrent-piece");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, options()).unwrap();
    check(&recovered.snapshot(), &recovered.ks(), ones);
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    assert_valid_after_abandon(&engine);
}

/// The charge held while sources are split covers what bounding them keeps.
#[test]
fn a_read_charge_covers_bounding_every_input() {
    let engine = fixture();
    let job = engine
        .core
        .begin_job(CompactionPolicy {
            max_overlap: 1,
            ..CompactionPolicy::default()
        })
        .unwrap()
        .unwrap();
    let charge = job.read_charge(&job.inputs);
    let charged = engine.engine_stats().build_workspace_bytes;
    let mut reader = crate::run::ReadWorkspace::new();
    for run in &job.inputs {
        for key in (0..KEYS).step_by(17) {
            let key = key.to_be_bytes();
            run.run.bounded(Some(&key), None, &mut reader).unwrap();
            run.run.bounded(None, Some(&key), &mut reader).unwrap();
        }
    }
    let held = reader.capacity() + reader.context_bytes();
    assert!(
        0 < held && held <= charged,
        "held {held}, charged {charged}"
    );
    drop(charge);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
}

/// What `pinned` alone keeps, each storage once, equals what the state
/// counts as retained.
fn assert_retained_exact(engine: &Engine, pinned: &[SharedRun]) {
    let state = engine.core.read_state();
    let live: HashSet<_> = state
        .only()
        .runs
        .iter()
        .map(|run| run.run.storage_id())
        .collect();
    let expected = physical_runs(pinned)
        .filter(|run| !live.contains(&run.run.storage_id()))
        .fold((0, 0), |(stored, held), run| {
            (stored + run.run.stored_len(), held + run.run.held_bytes())
        });
    let retained = state.retained();
    assert_eq!((retained.run_bytes, retained.held_bytes), expected);
}

/// Concurrent pieces publish aliases of each source, sharing its storage,
/// without retiring it. A snapshot holding the sources and every bottom run
/// is counted exactly at each piece and after the job.
#[test]
fn retained_bytes_stay_exact_while_split_aliases_and_a_snapshot_coexist() {
    enum Step {
        Piece,
        Done,
    }
    struct SendsDone(mpsc::Sender<Step>);
    impl Drop for SendsDone {
        fn drop(&mut self) {
            let _ = self.0.send(Step::Done);
        }
    }
    let engine = fixture_with_threads(4);
    let pinned = engine.core.read_state().only().runs.to_vec();
    let before = engine.snapshot();
    let (step, steps) = mpsc::channel();
    let (go, gate) = mpsc::channel::<()>();
    let gate = std::sync::Mutex::new(gate);
    let piece = step.clone();
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |_| {
        piece.send(Step::Piece).unwrap();
        gate.lock().unwrap().recv().unwrap();
    }));
    let pieces = std::thread::scope(|scope| {
        let done = SendsDone(step);
        let engine = &engine;
        scope.spawn(move || {
            let _done = done;
            engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
        });
        let mut pieces = 0;
        while let Step::Piece = steps.recv().unwrap() {
            pieces += 1;
            if pieces == 1 {
                let state = engine.core.read_state();
                let runs = &state.only().runs;
                assert!(
                    physical_runs(runs).count() < runs.len(),
                    "aliases share storage"
                );
            }
            assert_retained_exact(engine, &pinned);
            go.send(()).unwrap();
        }
        pieces
    });
    assert!(pieces > 1, "the job ran in {pieces} pieces");
    assert_retained_exact(&engine, &pinned);
    assert!(engine.engine_stats().retained_run_bytes > 0);
    drop((before, pinned));
    assert_eq!(engine.engine_stats().retained_run_bytes, 0);
}

#[test]
fn split_views_count_physical_input_bytes_once() {
    let engine = fixture_with_threads(4);
    engine.core.piece_output_budget.store(1, Ordering::Relaxed);
    assert!(matches!(
        engine.compact(&mut MergeWorkspace::new()),
        Err(CompactionError::OutputLimit { .. })
    ));
    engine.core.piece_output_budget.store(0, Ordering::Relaxed);
    let before_second = engine.engine_stats();
    engine.ks().put(&0u16.to_be_bytes(), &[2; 128]).unwrap();
    engine
        .ks()
        .put(&(KEYS - 1).to_be_bytes(), &[2; 128])
        .unwrap();
    engine.flush().unwrap();
    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert_eq!(
        report.input_bytes, before_second.run_bytes,
        "split views of one physical run must not be counted repeatedly"
    );
    assert_eq!(
        report.input_held_bytes, before_second.held_bytes,
        "split views of one physical run must not count held bytes repeatedly"
    );
}

fn piece_retirements(engine: &Engine, id: u32) -> Vec<Weak<dyn Send + Sync>> {
    let shared = engine.core.read_shared();
    physical_runs(&shared.keyspaces[&id].runs)
        .map(|run| run.run.retirement())
        .collect()
}

/// Dropped between piece publications, a job publishes nothing more, builds
/// no further piece and ends without an error; the drop retired the pieces
/// already published, and everything the job held is released when it ends.
/// `paused` returns once a piece is published and the job is held; `resume`
/// lets it go on.
fn assert_drop_between_pieces(
    engine: &Engine,
    builds: &AtomicUsize,
    expected_builds: usize,
    paused: impl FnOnce(),
    resume: impl FnOnce(),
) {
    let ks = engine.ks();
    let id = ks.id();
    let originals = piece_retirements(engine, id);
    let mut cached = engine.reader();
    assert_eq!(
        cached.get(&ks, &0u16.to_be_bytes()).unwrap(),
        Some(&[1; 128][..])
    );
    std::thread::scope(|scope| {
        let job = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()));
        paused();
        let published = piece_retirements(engine, id);
        assert!(
            published
                .iter()
                .any(|run| !originals.iter().any(|o| o.ptr_eq(run))),
            "a piece was published before the drop"
        );
        assert!(engine.drop_keyspace("test").unwrap());
        assert!(!job.is_finished(), "the drop returned before the job ended");
        let check_gone = |cached: &mut Reader<'_>| {
            assert_eq!(
                ks.get(&0u16.to_be_bytes()).unwrap_err().kind(),
                ErrorKind::KeyspaceDropped
            );
            assert_eq!(
                cached.get(&ks, &0u16.to_be_bytes()).unwrap_err().kind(),
                ErrorKind::KeyspaceDropped
            );
            assert_eq!(
                engine
                    .snapshot()
                    .reader()
                    .get(&ks, &0u16.to_be_bytes())
                    .unwrap_err()
                    .kind(),
                ErrorKind::KeyspaceDropped
            );
            let shared = engine.core.read_shared();
            assert!(!shared.keyspaces.contains_key(&id));
            assert!(keyspaces::directory_of(&shared.directories, id).is_none());
            assert_eq!(
                engine.core.gates.level0_flushes.load(Ordering::Acquire),
                shared.level0_flushes
            );
            drop(shared);
            let scratch = Scratch::new("drop-between-pieces");
            engine.checkpoint_to(&scratch.0).unwrap();
            let recovered = Engine::open(&scratch.0, options()).unwrap();
            assert!(recovered.keyspaces().is_empty());
        };
        check_gone(&mut cached);
        resume();
        let report = job.join().unwrap().unwrap().unwrap();
        assert!(report.outputs >= 1, "{report:?}");
        check_gone(&mut cached);
        crate::test_support::wait_until(|| {
            let stats = engine.engine_stats();
            stats.build_output_bytes == 0
                && stats.build_workspace_bytes == 0
                && stats.retained_run_bytes == 0
                && originals
                    .iter()
                    .chain(&published)
                    .all(|run| run.strong_count() == 0)
        });
    });
    *engine.core.after_build.lock().unwrap() = None;
    *engine.core.before_piece.lock().unwrap() = None;
    assert_eq!(builds.load(Ordering::SeqCst), expected_builds);
}

#[test]
fn a_drop_between_sequential_pieces_stops_the_job() {
    let engine = fixture();
    let builds = Arc::new(AtomicUsize::new(0));
    let (held, release) = (
        Arc::new(std::sync::Barrier::new(2)),
        Arc::new(std::sync::Barrier::new(2)),
    );
    let (count, h, r) = (builds.clone(), held.clone(), release.clone());
    // The second piece is built after the first is published, and is held
    // before its own publication.
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        if count.fetch_add(1, Ordering::SeqCst) == 1 {
            h.wait();
            r.wait();
        }
    }));
    assert_drop_between_pieces(
        &engine,
        &builds,
        2,
        || {
            held.wait();
        },
        || {
            release.wait();
        },
    );
}

#[test]
fn a_drop_between_concurrent_pieces_stops_the_job() {
    let engine = fixture_with_threads(4);
    engine
        .core
        .piece_output_budget
        .store(32 << 10, Ordering::Relaxed);
    let builds = Arc::new(AtomicUsize::new(0));
    let count = builds.clone();
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
    }));
    // Every piece but the first waits for the gate.
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let held = gate.clone();
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        let (open, changed) = &*held;
        let mut open = open.lock().unwrap();
        while index != 0 && !*open {
            open = changed.wait(open).unwrap();
        }
    }));
    assert_drop_between_pieces(
        &engine,
        &builds,
        1,
        || {
            crate::test_support::wait_until(|| engine.get_seq(&0u16.to_be_bytes()).unwrap().0 == 0);
        },
        || {
            *gate.0.lock().unwrap() = true;
            gate.1.notify_all();
        },
    );
}

#[test]
fn pieces_within_the_bound_build_at_once_on_every_builder() {
    let engine = Engine::in_memory(Options {
        memtable_size: 2 << 20,
        target_run_len: 64 << 10,
        background_threads: 3,
        compression: Compression::Uncompressed,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    // Three bottom runs of ~110 KiB each, so each forms its own piece and
    // each piece's estimate plus L0 updates exceeds MIN_PIECE_BUDGET (128 KiB).
    let keys_per_run = 400u16;
    let total_keys = keys_per_run * 3;
    let runs: Vec<_> = (0..3u16)
        .map(|group| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::None, 4096, &engine.core.chunks);
            for key in group * keys_per_run..(group + 1) * keys_per_run {
                builder
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[0; 256]))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(runs).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    for round in 1..=2u8 {
        for key in (0..total_keys).step_by(2) {
            engine.ks().put(&key.to_be_bytes(), &[round; 256]).unwrap();
        }
        engine.flush().unwrap();
    }
    let rendezvous = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let gate = Arc::clone(&rendezvous);
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        if index < 3 {
            let (arrived, changed) = &*gate;
            let mut count = arrived.lock().unwrap();
            *count += 1;
            changed.notify_all();
            let (count, timed_out) = changed
                .wait_timeout_while(count, HANG_GUARD, |c| *c < 3)
                .unwrap();
            assert!(
                !timed_out.timed_out() && *count >= 3,
                "all 3 pieces must build at once at 3 threads; saw {count}"
            );
        }
    }));
    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert_eq!(report.stats.records_written, usize::from(total_keys));
    assert!(
        engine.core.resources.peak_active.load(Ordering::Relaxed) >= 3,
        "peak active pieces must reach 3"
    );
    for key in 0..total_keys {
        let expected = if key % 2 == 0 { [2; 256] } else { [0; 256] };
        assert_eq!(
            engine.ks().get(&key.to_be_bytes()).unwrap().as_deref(),
            Some(&expected[..])
        );
    }
}

#[test]
fn concurrent_piece_reservations_stay_within_the_memory_limit() {
    let limit = 4 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        memtable_size: 2 << 20,
        target_run_len: 1 << 20,
        background_threads: 8,
        compression: Compression::Uncompressed,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    // Six bottom runs of ~150 KiB each, forced into separate pieces. After
    // flushing > 1 MiB, the segment estimate is ~1 MiB, so 6 unconstrained
    // pieces would reserve ~6 MiB > 4 MiB memory_limit.
    let keys_per_run = 300u16;
    let total_keys = keys_per_run * 6;
    let runs: Vec<_> = (0..6u16)
        .map(|group| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::None, 4096, &engine.core.chunks);
            for key in group * keys_per_run..(group + 1) * keys_per_run {
                builder
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[0; 512]))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(runs).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    for key in 0..total_keys {
        engine.ks().put(&key.to_be_bytes(), &[3; 600]).unwrap();
    }
    engine.flush().unwrap();
    engine.core.piece_budget.store(1, Ordering::Relaxed);
    engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    let peak = engine.core.resources.peak_reserved.load(Ordering::Relaxed);
    assert!(peak > 0, "concurrent pieces must record reservations");
    assert!(
        peak <= limit,
        "peak reserved {peak} exceeded memory_limit {limit}"
    );
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    for key in (0..total_keys).step_by(17) {
        assert_eq!(
            engine.ks().get(&key.to_be_bytes()).unwrap().as_deref(),
            Some(&[3; 600][..])
        );
    }
}

#[test]
fn large_level0_ranges_around_sub_budget_bottom_runs_build_concurrently() {
    let engine = Engine::in_memory(Options {
        memtable_size: 4 << 20,
        target_run_len: 128 << 10,
        background_threads: 4,
        compression: Compression::Uncompressed,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    // Two bottom runs (~110 KiB and ~34 KiB) whose sum exceeds the 130 KiB
    // budget while the first alone sits below it, surrounded by level-0 keys
    // below, between, and above them.
    let bottom_ranges: [(u16, u16); 2] = [(1_000, 1_400), (2_000, 2_120)];
    let runs: Vec<_> = bottom_ranges
        .iter()
        .map(|&(lo, hi)| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::None, 4096, &engine.core.chunks);
            for key in lo..hi {
                builder
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[1; 256]))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(runs).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    let total_keys = 4_200u16;
    for key in 0..total_keys {
        let in_bottom = bottom_ranges
            .iter()
            .any(|&(lo, hi)| (lo..hi).contains(&key));
        if !in_bottom || key % 2 == 0 {
            engine.ks().put(&key.to_be_bytes(), &[2; 256]).unwrap();
        }
    }
    engine.flush().unwrap();
    engine.core.piece_budget.store(130 << 10, Ordering::Relaxed);

    let rendezvous = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let gate = Arc::clone(&rendezvous);
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        if index < 4 {
            let (arrived, changed) = &*gate;
            let mut count = arrived.lock().unwrap();
            *count += 1;
            changed.notify_all();
            let (count, timed_out) = changed
                .wait_timeout_while(count, HANG_GUARD, |c| *c < 4)
                .unwrap();
            assert!(
                !timed_out.timed_out() && *count >= 4,
                "all 4 builders must run concurrently; saw {count}"
            );
        }
    }));

    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert_eq!(report.stats.records_written, usize::from(total_keys));
    assert!(
        engine.core.resources.peak_active.load(Ordering::Relaxed) >= 4,
        "peak active pieces must reach 4"
    );
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    {
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
    }
    for key in (0..total_keys).step_by(7) {
        let in_bottom = bottom_ranges
            .iter()
            .any(|&(lo, hi)| (lo..hi).contains(&key));
        let expected = if in_bottom && key % 2 == 1 {
            [1; 256]
        } else {
            [2; 256]
        };
        assert_eq!(
            engine.ks().get(&key.to_be_bytes()).unwrap().as_deref(),
            Some(&expected[..])
        );
    }
}

#[test]
fn level0_heavy_merge_above_small_bottom_run_respects_memory_limit() {
    let limit = 4 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        memtable_size: 2 << 20,
        target_run_len: 128 << 10,
        background_threads: 4,
        compression: Compression::Uncompressed,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let mut builder = crate::run::RunBuilder::in_pool(Codec::None, 4096, &engine.core.chunks);
    for key in 0..100u16 {
        builder
            .add(&key.to_be_bytes(), 0, Value::Bytes(&[1; 512]))
            .unwrap();
    }
    let bottom_run = builder.finish();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(vec![bottom_run]).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    let total_keys = 2_100u16;
    for key in 90..total_keys {
        engine.ks().put(&key.to_be_bytes(), &[3; 512]).unwrap();
    }
    engine.flush().unwrap();
    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert_eq!(report.stats.records_written, usize::from(total_keys));
    let peak_reserved = engine.core.resources.peak_reserved.load(Ordering::Relaxed);
    assert!(
        peak_reserved > 0,
        "concurrent pieces must record reservations"
    );
    assert!(
        peak_reserved <= limit,
        "peak reserved {peak_reserved} exceeded memory_limit {limit}"
    );
    assert!(
        peak_reserved < 512 << 10,
        "expected 1 MiB level-0 tail to split into small budgeted pieces, got peak reserved {peak_reserved}"
    );
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    for key in (0..total_keys).step_by(19) {
        let expected = if key < 90 { [1; 512] } else { [3; 512] };
        assert_eq!(
            engine.ks().get(&key.to_be_bytes()).unwrap().as_deref(),
            Some(&expected[..])
        );
    }
}

/// All level-0 keys lie inside one bottom range. Even when its size requires
/// an output reservation, several builders can share that range. When that
/// shared reservation refuses the output, the whole range builds again on
/// several builders with a larger one.
#[test]
fn level0_inside_one_bottom_run_builds_on_several_builders() {
    // (piece budget, forced first output request; 0 keeps the estimate)
    for (budget, request) in [(130 << 10, 0), (64 << 10, 0), (64 << 10, 1)] {
        check_parallel_bottom_range(budget, request);
    }
}

fn check_parallel_bottom_range(budget: usize, request: usize) {
    let engine = Engine::in_memory(Options {
        memtable_size: 4 << 20,
        target_run_len: 128 << 10,
        background_threads: 4,
        compression: Compression::Uncompressed,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    // One ~100 KiB bottom run and ~1.4 MiB of level-0 keys between its keys.
    let last_key = 6_000u16;
    let mut builder = crate::run::RunBuilder::in_pool(Codec::None, 4096, &engine.core.chunks);
    for key in (0..=last_key).step_by(16) {
        builder
            .add(&key.to_be_bytes(), 0, Value::Bytes(&[1; 256]))
            .unwrap();
    }
    let bottom_run = builder.finish();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(vec![bottom_run]).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    let kept_bottom = |key: u16| key % 32 == 16;
    for key in (0..=last_key).filter(|&key| !kept_bottom(key)) {
        engine.ks().put(&key.to_be_bytes(), &[2; 256]).unwrap();
    }
    engine.flush().unwrap();
    engine.core.piece_budget.store(budget, Ordering::Relaxed);
    engine.core.piece_request.store(request, Ordering::Relaxed);

    let rendezvous = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let gate = Arc::clone(&rendezvous);
    *engine.core.before_parallel_piece.lock().unwrap() = Some(Arc::new(move |index| {
        if index < 2 {
            let (arrived, changed) = &*gate;
            let mut count = arrived.lock().unwrap();
            *count += 1;
            changed.notify_all();
            // Each attempt's first two parts meet here.
            let (count, timed_out) = changed
                .wait_timeout_while(count, HANG_GUARD, |c| *c % 2 != 0)
                .unwrap();
            assert!(
                !timed_out.timed_out(),
                "two builders must run at once; saw {count}"
            );
        }
    }));

    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    *engine.core.before_parallel_piece.lock().unwrap() = None;
    let retries = engine.core.resources.piece_retries.load(Ordering::Relaxed);
    assert_eq!(retries > 0, request != 0);
    assert_eq!(
        *rendezvous.0.lock().unwrap(),
        2 * (1 + retries),
        "every attempt builds on two builders at once"
    );
    let reserved = engine.core.resources.peak_reserved.load(Ordering::Relaxed);
    assert_eq!(reserved > 0, budget == 64 << 10);
    assert_eq!(report.stats.records_written, usize::from(last_key) + 1);
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    {
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
    }
    for key in 0..=last_key {
        let expected = if kept_bottom(key) { [1; 256] } else { [2; 256] };
        assert_eq!(
            engine.ks().get(&key.to_be_bytes()).unwrap().as_deref(),
            Some(&expected[..])
        );
    }
}

/// Pieces 0 and 1 build at once and wait for orders: one panics while the
/// other still builds. With no pool thread free, the coordinator runs a piece
/// itself and sees no result until that piece ends, so the panicking piece is
/// the coordinator's if it runs one: the coordinator then unwinds while its
/// peer builds on the pool.
#[test]
fn a_panicking_piece_keeps_running_peers_charged_until_they_finish() {
    let engine = fixture_with_threads(2);
    let (started, entered) = mpsc::channel();
    let (orders, gates): (Vec<_>, Vec<_>) = (0..2).map(|_| mpsc::channel()).unzip();
    let gates: Vec<_> = gates.into_iter().map(Mutex::new).collect();
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |at| {
        started.send((at, std::thread::current().id())).unwrap();
        // A closed gate lets the piece finish, so a failed check cannot hang.
        if let Some(gate) = gates.get(at)
            && gate.lock().unwrap().recv() == Ok(true)
        {
            panic!("injected concurrent piece failure");
        }
    }));
    let charged = std::thread::scope(|scope| {
        let orders = orders;
        let task = scope.spawn(|| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                engine.compact(&mut MergeWorkspace::new())
            }))
        });
        let mut running = [entered.recv().unwrap(), entered.recv().unwrap()];
        running.sort_unstable_by_key(|&(at, _)| at);
        assert_eq!(running.map(|(at, _)| at), [0, 1]);
        let coordinator = task.thread().id();
        let failing = running
            .iter()
            .position(|&(_, thread)| thread == coordinator)
            .unwrap_or(0);
        orders[failing].send(true).unwrap();
        crate::test_support::wait_until(|| engine.core.builders.drains.load(Ordering::SeqCst) > 0);
        let charged = engine.engine_stats().build_workspace_bytes;
        orders[1 - failing].send(false).unwrap();
        assert!(task.join().unwrap().is_err());
        charged
    });
    assert!(charged > 0, "a running peer must retain its build charge");
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    *engine.core.before_piece.lock().unwrap() = None;
    while engine
        .compact(&mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    check(&engine.snapshot(), &engine.ks(), ones);
}

#[test]
fn pacing_credit_returns_before_the_last_source_slice() {
    let engine = fixture();
    engine.core.pacing.reset();
    let builds = Arc::new(AtomicUsize::new(0));
    let counted = builds.clone();
    let weak = Arc::downgrade(&engine.core);
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        if counted.fetch_add(1, Ordering::SeqCst) == 2 {
            let core = weak.upgrade().unwrap();
            assert_eq!(core.stats().level0_flushes, 1);
            assert_eq!(
                core.pacing.available(),
                64 * (2 + 128 + crate::run::RECORD_INPUT_OVERHEAD)
            );
        }
    }));
    engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    *engine.core.after_build.lock().unwrap() = None;
    assert!(builds.load(Ordering::SeqCst) > 2);
    assert_eq!(
        engine.core.pacing.available(),
        usize::from(KEYS) * (2 + 128 + crate::run::RECORD_INPUT_OVERHEAD)
    );
}

#[test]
fn untouched_bottom_runs_with_an_outdated_dictionary_or_prefix_filter_are_rewritten() {
    let train_dict = |ledger: Arc<crate::ledger::Ledger>, tag: &str| {
        let mut samples = Vec::new();
        let mut sizes = Vec::new();
        for i in 0..300u32 {
            let s = format!(
                "{{\"tag\":\"{tag}\",\"id\":{i},\"payload\":\"repeated-{tag}-vocabulary-{}\"}}",
                i % 16
            );
            samples.extend_from_slice(s.as_bytes());
            sizes.push(s.len());
        }
        crate::run::SharedDictionary::train(&samples, &sizes, crate::run::MIN_DICTIONARY, ledger)
            .expect("trained dictionary")
    };
    let build_with_dict = |pool: &crate::chunk::ChunkPool,
                           dict: Option<Arc<crate::run::SharedDictionary>>,
                           start: u16| {
        let mut builder = crate::run::RunBuilder::in_pool(Codec::Zstd, 128, pool);
        builder.limit_filter_build_bytes(0);
        builder.set_dictionary(dict.as_ref());
        for key in start..start + 32 {
            builder
                .add(&key.to_be_bytes(), 0, Value::Bytes(&[b'x'; 96]))
                .unwrap();
        }
        builder.finish()
    };

    for threads in [1usize, 3] {
        let engine = Engine::in_memory(Options {
            memtable_size: 1 << 20,
            target_run_len: 4 << 20,
            background_threads: threads,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ledger = Arc::clone(engine.core.chunks.ledger());
        let old_dict = train_dict(Arc::clone(&ledger), "old");
        let cur_dict = train_dict(ledger, "cur");
        engine.ks();
        let runs = vec![
            build_with_dict(&engine.core.chunks, Some(Arc::clone(&cur_dict)), 0),
            build_with_dict(&engine.core.chunks, None, 100),
            build_with_dict(&engine.core.chunks, Some(Arc::clone(&old_dict)), 200),
            build_with_dict(&engine.core.chunks, Some(Arc::clone(&cur_dict)), 300),
            build_with_dict(&engine.core.chunks, Some(Arc::clone(&cur_dict)), 400),
        ];
        let original_runs: Vec<SharedRun>;
        {
            let mut state = engine.core.write_state();
            let id = state.only_id();
            let space = state.only_mut();
            space.dictionaries.state.lock().unwrap().active = Some(Arc::clone(&cur_dict));
            space.runs = published(runs).collect();
            original_runs = space.runs.iter().cloned().collect();
            let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
            space.levels = Levels::recovered(&recovered, 1, 10);
            state.published(
                [id],
                &engine.core.gates.level0_flushes,
                &engine.core.gates.dir_version,
            );
            state.split_flushes = false;
        }
        // Single flush touching only B0 (key 5) and B4 (key 405).
        engine.ks().put(&5u16.to_be_bytes(), b"new0").unwrap();
        engine.ks().put(&405u16.to_be_bytes(), b"new4").unwrap();
        engine.flush().unwrap();
        let eager = CompactionPolicy {
            max_overlap: 1,
            ..CompactionPolicy::default()
        };
        let report = engine
            .core
            .compact(eager, &mut MergeWorkspace::new())
            .unwrap()
            .unwrap();
        // 1 L0 source + 4 bottom runs (B0 touched, B1 dict=None, B2 dict=old, B4 touched);
        // only B3 (untouched + cur_dict) is skipped.
        assert_eq!(report.inputs, 5, "threads={threads}: {report:?}");
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
        let bottom = &state.only().levels.runs()[1];
        let has = |orig: &SharedRun| bottom.iter().any(|r| Arc::ptr_eq(r, orig));
        assert!(
            has(&original_runs[3]),
            "untouched run on active dictionary must stay shared"
        );
        assert!(
            !has(&original_runs[1]),
            "untouched run with no dictionary must be upgraded"
        );
        assert!(
            !has(&original_runs[2]),
            "untouched run with older dictionary must be upgraded"
        );
        for run in bottom {
            assert_eq!(
                run.run.dictionary().map(|d| d.id),
                Some(cur_dict.id),
                "every bottom run must use the active dictionary"
            );
        }
        drop(state);
        drop(original_runs);

        // Retiring the active dictionary to None rewrites untouched runs holding
        // the retired dictionary while leaving untouched dict-None runs shared.
        let retired_runs: Vec<SharedRun>;
        {
            let mut state = engine.core.write_state();
            let id = state.only_id();
            let space = state.only_mut();
            space.dictionaries.state.lock().unwrap().active = None;
            let r0 = build_with_dict(&engine.core.chunks, None, 0);
            let r1 = build_with_dict(&engine.core.chunks, Some(Arc::clone(&cur_dict)), 100);
            let r2 = build_with_dict(&engine.core.chunks, None, 200);
            let r3 = build_with_dict(&engine.core.chunks, None, 300);
            space.runs = published(vec![r0, r1, r2, r3]).collect();
            retired_runs = space.runs.iter().cloned().collect();
            let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
            space.levels = Levels::recovered(&recovered, 1, 10);
            state.published(
                [id],
                &engine.core.gates.level0_flushes,
                &engine.core.gates.dir_version,
            );
        }
        engine.ks().put(&5u16.to_be_bytes(), b"ret0").unwrap();
        engine.ks().put(&305u16.to_be_bytes(), b"ret3").unwrap();
        engine.flush().unwrap();
        let report = engine
            .core
            .compact(eager, &mut MergeWorkspace::new())
            .unwrap()
            .unwrap();
        // L0 + r0 (touched) + r1 (retired dict) + r3 (touched); r2 (None) skipped.
        assert_eq!(report.inputs, 4, "threads={threads}: {report:?}");
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
        let bottom = &state.only().levels.runs()[1];
        let has = |orig: &SharedRun| bottom.iter().any(|r| Arc::ptr_eq(r, orig));
        assert!(has(&retired_runs[2]));
        assert!(!has(&retired_runs[1]));
        for run in bottom {
            assert!(run.run.dictionary().is_none());
        }
        drop(state);
        drop(retired_runs);

        // Turning on a prefix filter rule rewrites untouched runs that have no
        // filter. Each run holds one prefix of 32 records.
        let rule = crate::PrefixFilter::Prefix(1);
        let items = engine
            .keyspace_with(
                engine.ks().name(),
                crate::KeyspaceOptions::default().prefix_filter(rule),
            )
            .unwrap();
        {
            let mut state = engine.core.write_state();
            let id = state.only_id();
            let space = state.only_mut();
            let runs = (1..5u16)
                .map(|prefix| build_with_dict(&engine.core.chunks, None, prefix << 8))
                .collect();
            space.runs = published(runs).collect();
            let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
            space.levels = Levels::recovered(&recovered, 1, 10);
            state.published(
                [id],
                &engine.core.gates.level0_flushes,
                &engine.core.gates.dir_version,
            );
        }
        items.put(&0x0105u16.to_be_bytes(), b"first").unwrap();
        items.put(&0x0405u16.to_be_bytes(), b"last").unwrap();
        engine.flush().unwrap();
        let report = engine
            .core
            .compact(eager, &mut MergeWorkspace::new())
            .unwrap()
            .unwrap();
        assert_eq!(report.inputs, 5, "threads={threads}: {report:?}");
        let filtered: Vec<SharedRun>;
        {
            let state = engine.core.read_state();
            state.only().levels.check(&state.only().runs);
            filtered = state.only().levels.runs()[1].iter().cloned().collect();
        }
        for run in &filtered {
            assert_eq!(
                run.run.prefix_filter().map(|pf| pf.tag()),
                Some(rule.tag()),
                "every bottom run must carry the current rule's filter"
            );
        }

        // The next merge spanning those runs leaves them shared.
        items.put(&0u16.to_be_bytes(), b"below").unwrap();
        items.put(&u16::MAX.to_be_bytes(), b"above").unwrap();
        engine.flush().unwrap();
        let report = engine
            .core
            .compact(eager, &mut MergeWorkspace::new())
            .unwrap()
            .unwrap();
        assert_eq!(report.inputs, 1, "threads={threads}: {report:?}");
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
        let bottom = &state.only().levels.runs()[1];
        for run in &filtered {
            assert!(bottom.iter().any(|r| Arc::ptr_eq(r, run)));
        }
    }
}

#[test]
fn piece_failure_across_skipped_bottom_runs_keeps_published_windows_and_recovers() {
    let engine = Engine::in_memory(Options {
        memtable_size: 1 << 20,
        target_run_len: 4 << 20,
        background_threads: 1,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let runs: Vec<_> = (0..6u16)
        .map(|g| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::Zstd, 128, &engine.core.chunks);
            builder.limit_filter_build_bytes(0);
            for k in g * 100..g * 100 + 32 {
                builder
                    .add(&k.to_be_bytes(), 0, Value::Bytes(&[b'v'; 96]))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    let skipped_runs: Vec<SharedRun>;
    let last_run: SharedRun;
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(runs).collect();
        skipped_runs = space.runs.iter().skip(1).take(4).cloned().collect();
        last_run = Arc::clone(&space.runs[5]);
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    engine.ks().put(&5u16.to_be_bytes(), b"first").unwrap();
    engine.ks().put(&505u16.to_be_bytes(), b"last").unwrap();
    engine.flush().unwrap();

    // Fail the second window after the first window publishes.
    let eager = CompactionPolicy {
        max_overlap: 1,
        ..CompactionPolicy::default()
    };
    engine.core.fail_piece.store(2, Ordering::Relaxed);
    assert_eq!(
        engine.core.compact(eager, &mut MergeWorkspace::new()),
        Err(CompactionError::Stale)
    );
    {
        let state = engine.core.read_state();
        state.only().levels.check(&state.only().runs);
        let bottom = &state.only().levels.runs()[1];
        for orig in &skipped_runs {
            assert!(bottom.iter().any(|r| Arc::ptr_eq(r, orig)));
        }
        assert!(bottom.iter().any(|r| Arc::ptr_eq(r, &last_run)));
    }
    assert_eq!(engine.engine_stats().build_output_bytes, 0);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    let scratch = Scratch::new("skipped-piece-refused");
    engine.checkpoint_to(&scratch.0).unwrap();
    let recovered = Engine::open(&scratch.0, options()).unwrap();
    assert_eq!(
        recovered.ks().get(&5u16.to_be_bytes()).unwrap().as_deref(),
        Some(&b"first"[..])
    );
    assert_eq!(
        recovered
            .ks()
            .get(&505u16.to_be_bytes())
            .unwrap()
            .as_deref(),
        Some(&b"last"[..])
    );
    assert_eq!(
        recovered
            .ks()
            .get(&210u16.to_be_bytes())
            .unwrap()
            .as_deref(),
        Some(&[b'v'; 96][..])
    );
    recovered.close().unwrap();

    engine.core.fail_piece.store(0, Ordering::Relaxed);
    let report = engine
        .core
        .compact(eager, &mut MergeWorkspace::new())
        .unwrap()
        .unwrap();
    assert_eq!(report.kind, CompactionKind::Merge);
    assert_eq!(report.inputs, 2);
    let state = engine.core.read_state();
    state.only().levels.check(&state.only().runs);
    assert!(state.only().levels.runs()[0].is_empty());
    let bottom = &state.only().levels.runs()[1];
    for orig in &skipped_runs {
        assert!(
            bottom.iter().any(|r| Arc::ptr_eq(r, orig)),
            "skipped bottom runs remain shared after recovery"
        );
    }
    assert!(!bottom.iter().any(|r| Arc::ptr_eq(r, &last_run)));
}
