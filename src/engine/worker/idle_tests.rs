use super::*;
use crate::engine::{Compression, Engine, Options, WriteBatch};
use std::sync::mpsc::{self, Receiver, Sender};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

fn advance_clock(signal: &Signal, elapsed: Duration) {
    let mut progress = signal.lock();
    *progress.clock.as_mut().unwrap() += elapsed;
    signal.changed.notify_all();
}

fn wait_for(signal: &Signal, ready: impl Fn(&Progress) -> bool) {
    let (progress, _) = signal
        .changed
        .wait_timeout_while(signal.lock(), TEST_TIMEOUT, |progress| !ready(progress))
        .unwrap();
    assert!(ready(&progress), "worker did not reach the expected state");
}

fn signal_for(engine: &Engine) -> &Signal {
    signal(&engine.core)
}

/// One background pass, which leaves level 0's tail for the quiet period.
fn wait_pass(engine: &Engine) {
    signal_for(engine).wait().unwrap();
}

fn drain(engine: &Engine) {
    engine.flush().unwrap();
    wait_pass(engine);
}

fn settle(engine: &Engine) {
    let signal = signal_for(engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    wait_for(signal, |progress| progress.status.passes > passes);
    assert_eq!(engine.engine_stats().level0_runs, 0);
}

fn pause_build(engine: &Engine) -> (Receiver<()>, Sender<()>) {
    let (started, built) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(Some(resume));
    *engine.core.after_build.lock().unwrap() = Some(Arc::new(move || {
        if let Some(resume) = resume.lock().unwrap().take() {
            started.send(()).unwrap();
            resume.recv_timeout(TEST_TIMEOUT).unwrap();
        }
    }));
    (built, release)
}

fn pause_flush(engine: &Engine) -> (Receiver<()>, Sender<()>) {
    let (started, paused) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(Some(resume));
    *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
        if let Some(resume) = resume.lock().unwrap().take() {
            started.send(()).unwrap();
            resume.recv_timeout(TEST_TIMEOUT).unwrap();
        }
    }));
    (paused, release)
}

fn assert_accounting(engine: &Engine) {
    let s = engine.engine_stats();
    assert_eq!(
        engine.stats().memory_used,
        s.memtable_bytes
            + s.run_bytes
            + s.held_bytes
            + s.snapshot_bytes
            + s.pool_unaccounted_bytes
            + s.build_output_bytes
            + s.build_workspace_bytes
            + s.directory_bytes
            + s.reader_bytes
    );
}

#[test]
fn level_0_settles_once_after_each_quiet_period() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);
    for value in [b"alpha", b"bravo"] {
        ks.put(b"key", value).unwrap();
        drain(&engine);
        let passes = signal.status().passes;
        assert_eq!(engine.engine_stats().level0_runs, 1);
        advance_clock(signal, QUIET_PERIOD - Duration::from_millis(1));
        {
            let progress = signal.lock();
            assert!(progress.quiet.unwrap().0 > progress.now());
            assert_eq!(progress.status.passes, passes);
        }
        assert_eq!(engine.engine_stats().level0_runs, 1);
        advance_clock(signal, Duration::from_millis(1));
        wait_for(signal, |progress| progress.status.passes > passes);
        assert_eq!(engine.engine_stats().level0_runs, 0);
        assert_eq!(engine.engine_stats().filter_bytes, 0);
        assert_eq!(ks.get(b"key").unwrap().as_deref(), Some(value.as_slice()));
        let done = signal.status();
        advance_clock(signal, QUIET_PERIOD * 3);
        assert!(signal.lock().quiet.is_none());
        assert_eq!(signal.status(), done);
    }
}

#[test]
fn successful_writes_defer_level_0_settling_without_a_flush() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"base", b"value").unwrap();
    drain(&engine);
    let signal = signal_for(&engine);
    let compactions = signal.status().compactions;

    for index in 0..6u8 {
        advance_clock(signal, QUIET_PERIOD - Duration::from_millis(1));
        if index % 2 == 0 {
            ks.put(b"point", &[index]).unwrap();
        } else {
            let mut batch = WriteBatch::new();
            batch.put(&ks, b"point", &[index]);
            batch.put(&ks, b"second", &[index]);
            engine.write(&batch).unwrap();
        }
        let passes = signal.status().passes;
        advance_clock(signal, Duration::from_millis(1));
        wait_for(signal, |progress| progress.status.passes > passes);
        assert_eq!(signal.status().compactions, compactions);
        assert_eq!(engine.engine_stats().level0_runs, 1);
    }

    settle(&engine);
    assert_eq!(engine.engine_stats().flushes, 1);
    assert!(engine.engine_stats().active.charged > 0);
    assert_eq!(ks.get(b"point").unwrap().unwrap(), [5]);
}

#[test]
fn frozen_tables_defer_idle_compaction_until_they_publish() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"key", b"base").unwrap();
    drain(&engine);
    ks.put(b"key", b"tail").unwrap();
    wait_pass(&engine);

    let signal = signal_for(&engine);
    let flush = engine.core.begin_flush().unwrap();
    let before = signal.status();
    advance_clock(signal, QUIET_PERIOD);
    wait_for(signal, |progress| progress.status.passes > before.passes);
    assert!(signal.lock().quiet.is_none());
    assert_eq!(signal.status().compactions, before.compactions);

    flush.build().publish();
    wait_pass(&engine);
    settle(&engine);
    assert_eq!(ks.get(b"key").unwrap().unwrap(), b"tail");
}

#[test]
fn close_wakes_a_worker_waiting_for_quiet() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"key", b"value").unwrap();
    drain(&engine);
    let core = Arc::clone(&engine.core);
    let signal = signal(&core);
    let before = signal.status();
    assert!(signal.lock().quiet.is_some());
    engine.close().unwrap();
    let after = signal.status();
    assert!(!after.running);
    assert_eq!(after.passes, before.passes);
    assert_eq!(after.compactions, before.compactions);
}

#[test]
fn close_finishes_the_selected_idle_job_and_stops() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    for name in ["left", "right"] {
        engine
            .keyspace(name)
            .unwrap()
            .put(b"key", b"value")
            .unwrap();
    }
    drain(&engine);
    assert_eq!(engine.engine_stats().level0_runs, 2);
    let core = Arc::clone(&engine.core);
    let signal = signal(&core);
    let (built, release) = pause_build(&engine);
    advance_clock(signal, QUIET_PERIOD);
    built.recv_timeout(TEST_TIMEOUT).unwrap();
    thread::scope(|scope| {
        let close = scope.spawn(|| engine.close());
        wait_for(signal, |progress| progress.stop);
        release.send(()).unwrap();
        close.join().unwrap().unwrap();
    });
    assert_eq!(signal.status().compactions, 1);
    assert!(!signal.status().running);
}

#[test]
fn a_write_during_an_idle_job_defers_the_next_job() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let left = engine.keyspace("left").unwrap();
    let right = engine.keyspace("right").unwrap();
    left.put(b"key", b"value").unwrap();
    right.put(b"key", b"value").unwrap();
    drain(&engine);
    let signal = signal_for(&engine);
    let (built, release) = pause_build(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    built.recv_timeout(TEST_TIMEOUT).unwrap();
    left.put(b"key", b"overwritten").unwrap();
    release.send(()).unwrap();
    wait_for(signal, |progress| progress.status.passes > passes);
    assert_eq!(signal.status().compactions, 1);
    assert_eq!(engine.engine_stats().level0_runs, 1);
    assert_eq!(left.get(b"key").unwrap().unwrap(), b"overwritten");
    settle(&engine);
}

#[test]
fn dropping_a_keyspace_during_idle_compaction_retires_its_runs() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let dropped = engine.keyspace("discard").unwrap();
    dropped.put(b"key", b"value").unwrap();
    drain(&engine);
    let snapshot = engine.snapshot();
    let (built, release) = pause_build(&engine);
    advance_clock(signal_for(&engine), QUIET_PERIOD);
    built.recv_timeout(TEST_TIMEOUT).unwrap();
    // Drop returns without waiting for the paused idle compaction.
    assert!(engine.drop_keyspace("discard").unwrap());
    assert!(engine.background_status().unwrap().busy);
    release.send(()).unwrap();
    wait_pass(&engine);
    assert_eq!(engine.engine_stats().runs, 0);
    let replacement = engine.keyspace("discard").unwrap();
    assert!(replacement.get(b"key").unwrap().is_none());
    assert_eq!(
        snapshot.reader().get(&dropped, b"key").unwrap(),
        Some(b"value".as_slice())
    );
}

#[test]
fn idle_compaction_keeps_snapshot_inputs_charged_until_release() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"key", b"initial").unwrap();
    ks.put(b"deleted", b"visible").unwrap();
    drain(&engine);
    let initial = engine.snapshot();
    ks.put(b"key", b"replacement").unwrap();
    ks.delete(b"deleted").unwrap();
    drain(&engine);
    let before = engine.engine_stats();
    let pending = engine.snapshot();
    let (built, release) = pause_build(&engine);
    let signal = signal_for(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    built.recv_timeout(TEST_TIMEOUT).unwrap();
    assert!(engine.engine_stats().build_output_bytes > 0);
    assert_accounting(&engine);
    release.send(()).unwrap();
    wait_for(signal, |progress| progress.status.passes > passes);
    let after = engine.engine_stats();
    assert_eq!(after.level0_runs, 0);
    assert_eq!(after.build_output_bytes + after.build_workspace_bytes, 0);
    // A flushed table stays charged until the flusher drops its job, which
    // can be after `flush` returns, so wait for that charge to go.
    crate::test_support::wait_until(|| {
        engine.stats().snapshot_bytes == before.run_bytes + before.held_bytes
    });
    assert_accounting(&engine);
    assert_eq!(
        initial.reader().get(&ks, b"deleted").unwrap(),
        Some(b"visible".as_slice())
    );
    assert_eq!(
        pending.reader().get(&ks, b"key").unwrap(),
        Some(b"replacement".as_slice())
    );
    assert!(ks.get(b"deleted").unwrap().is_none());
    drop(initial);
    drop(pending);
    crate::test_support::wait_until(|| engine.stats().snapshot_bytes == 0);
    assert_accounting(&engine);
}

#[test]
fn a_checkpoint_during_idle_compaction_recovers_its_captured_runs() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    ks.put(b"key", b"value").unwrap();
    drain(&engine);
    let dir = crate::test_support::Scratch::new("checkpoint-during-idle");
    let (built, release) = pause_build(&engine);
    advance_clock(signal_for(&engine), QUIET_PERIOD);
    built.recv_timeout(TEST_TIMEOUT).unwrap();
    ks.put(b"tail", b"checkpointed").unwrap();
    // Flushed beside the paused build, so that the checkpoint captures a
    // level 0 the build has not yet replaced.
    engine.flush().unwrap();
    engine.checkpoint_to(&dir.0).unwrap();
    release.send(()).unwrap();

    wait_pass(&engine);
    assert_eq!(engine.engine_stats().level0_runs, 1);
    settle(&engine);
    let recovered = Engine::open(&dir.0, Options::default()).unwrap();
    let ks = recovered.ks();
    assert_eq!(recovered.engine_stats().level0_runs, 2);
    assert_eq!(ks.get(b"key").unwrap().unwrap(), b"value");
    assert_eq!(ks.get(b"tail").unwrap().unwrap(), b"checkpointed");
    crate::test_support::wait_until(|| signal_for(&recovered).lock().quiet.is_some());
    settle(&recovered);
    recovered.close().unwrap();
}

#[test]
fn quiet_compaction_reclaims_split_flush_remainders_at_each_builder_count() {
    let run = |background_threads| {
        let engine = Engine::in_memory(Options {
            target_run_len: 4 << 10,
            background_threads,
            compression: Compression::Uncompressed,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let mut workspace = MergeWorkspace::new();
        for keys in [b"abcdef", b"pqrstz"] {
            for &key in keys {
                ks.put(&[key], &[key; 400]).unwrap();
            }
            drain(&engine);
            assert!(engine.core.compact_step(&mut workspace).unwrap().is_some());
        }
        for value in [3, 4] {
            for &key in b"bcdqrs" {
                ks.put(&[key], &[value; 200]).unwrap();
            }
            ks.delete(b"t").unwrap();
            drain(&engine);
        }
        assert_eq!(engine.engine_stats().level0_runs, 2);
        let step = engine.core.compact_step(&mut workspace).unwrap().unwrap();
        assert_eq!(step.level, 0);
        assert_eq!(
            (
                engine.engine_stats().level0_runs,
                engine.engine_stats().level0_flushes
            ),
            (1, 1)
        );
        wait_pass(&engine);
        settle(&engine);

        let actual: Vec<_> = b"abcdefpqrstz"
            .iter()
            .map(|&key| ks.get(&[key]).unwrap())
            .collect();
        let expected: Vec<_> = b"abcdefpqrstz"
            .iter()
            .map(|&key| {
                if key == b't' {
                    None
                } else if b"bcdqrs".contains(&key) {
                    Some(vec![4; 200])
                } else {
                    Some(vec![key; 400])
                }
            })
            .collect();
        assert_eq!(actual, expected);
        let stats = engine.engine_stats();
        assert_eq!(stats.filter_bytes, 0);
        assert_accounting(&engine);
        (stats.runs, stats.run_bytes)
    };
    let expected = run(1);
    assert_eq!(run(2), expected);
    assert_eq!(run(4), expected);
}

#[test]
fn quiet_tail_at_or_above_threshold_flushes_and_settles_in_one_period() {
    let engine = Engine::in_memory(Options {
        memtable_size: 8 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);

    // Cold start with no level-0 runs: crossing 1/8 of the budget arms quiet.
    let mut batch = WriteBatch::new();
    let value_a = vec![b'a'; 450];
    let value_b = vec![b'b'; 450];
    batch.put(&ks, b"k1", &value_a);
    batch.put(&ks, b"k2", &value_b);
    engine.write(&batch).unwrap();
    assert_eq!(engine.engine_stats().flushes, 0);
    assert!(engine.engine_stats().active.charged >= 1 << 10);
    assert!(signal.lock().quiet.is_some());

    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD - Duration::from_millis(1));
    assert_eq!(signal.status().passes, passes);
    assert_eq!(engine.engine_stats().flushes, 0);

    advance_clock(signal, Duration::from_millis(1));
    wait_for(signal, |progress| progress.status.passes > passes);
    let stats = engine.engine_stats();
    assert_eq!(stats.flushes, 1);
    assert_eq!(stats.active.charged, 0);
    assert_eq!(stats.level0_runs, 0);
    assert!(stats.runs >= 1);
    assert!(signal.lock().quiet.is_none());
    assert_eq!(ks.get(b"k1").unwrap().as_deref(), Some(value_a.as_slice()));
    assert_eq!(ks.get(b"k2").unwrap().as_deref(), Some(value_b.as_slice()));

    // With level-0 residue already present, one quiet period covers both.
    ks.put(b"k1", b"intermediate").unwrap();
    drain(&engine);
    assert_eq!(engine.engine_stats().level0_runs, 1);
    let value_c = vec![b'c'; 500];
    let value_d = vec![b'd'; 500];
    batch.clear();
    batch.put(&ks, b"k1", &value_c);
    batch.put(&ks, b"k3", &value_d);
    engine.write(&batch).unwrap();
    wait_pass(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    wait_for(signal, |progress| progress.status.passes > passes);
    let stats = engine.engine_stats();
    assert_eq!(stats.flushes, 3);
    assert_eq!(stats.active.charged, 0);
    assert_eq!(stats.level0_runs, 0);
    assert_eq!(ks.get(b"k1").unwrap().as_deref(), Some(value_c.as_slice()));
    assert_eq!(ks.get(b"k2").unwrap().as_deref(), Some(value_b.as_slice()));
    assert_eq!(ks.get(b"k3").unwrap().as_deref(), Some(value_d.as_slice()));
}

#[test]
fn quiet_tail_below_threshold_stays_in_active_memtable() {
    let engine = Engine::in_memory(Options {
        memtable_size: 8 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);

    ks.put(b"small", b"trickle").unwrap();
    assert!(engine.engine_stats().active.charged < (1 << 10));
    assert!(signal.lock().quiet.is_none());
    let before = signal.status();
    advance_clock(signal, QUIET_PERIOD * 3);
    assert_eq!(signal.status(), before);
    assert_eq!(engine.engine_stats().flushes, 0);
    assert!(engine.engine_stats().active.charged > 0);
    assert_eq!(ks.get(b"small").unwrap().unwrap(), b"trickle");

    // Level-0 residue still settles while a below-threshold tail stays active.
    drain(&engine);
    ks.put(b"tiny", b"stays").unwrap();
    wait_pass(&engine);
    assert!(engine.engine_stats().active.charged < (1 << 10));
    settle(&engine);
    assert_eq!(engine.engine_stats().flushes, 1);
    assert!(engine.engine_stats().active.charged > 0);
    assert!(signal.lock().quiet.is_none());
    assert_eq!(ks.get(b"small").unwrap().unwrap(), b"trickle");
    assert_eq!(ks.get(b"tiny").unwrap().unwrap(), b"stays");
}

#[test]
fn a_write_during_a_quiet_tail_flush_defers_settling() {
    let engine = Engine::in_memory(Options {
        memtable_size: 8 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);

    let mut batch = WriteBatch::new();
    let value = vec![b'x'; 500];
    batch.put(&ks, b"a", &value);
    batch.put(&ks, b"b", &value);
    engine.write(&batch).unwrap();

    let (paused, release) = pause_flush(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    paused.recv_timeout(TEST_TIMEOUT).unwrap();
    // Building holds no state lock, so writes proceed and defer the settle.
    ks.put(b"a", b"overwritten").unwrap();
    release.send(()).unwrap();
    wait_for(signal, |progress| progress.status.passes > passes);

    assert_eq!(engine.engine_stats().flushes, 1);
    assert_eq!(signal.status().compactions, 0);
    assert_eq!(engine.engine_stats().level0_runs, 1);
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"overwritten");
    assert_eq!(ks.get(b"b").unwrap().as_deref(), Some(value.as_slice()));

    settle(&engine);
    assert_eq!(ks.get(b"a").unwrap().unwrap(), b"overwritten");
    assert_eq!(ks.get(b"b").unwrap().as_deref(), Some(value.as_slice()));
}

#[test]
fn close_during_a_quiet_tail_flush_stops_cleanly() {
    let engine = Engine::in_memory(Options {
        memtable_size: 8 << 10,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"a", &[b'v'; 500]);
    batch.put(&ks, b"b", &[b'w'; 500]);
    engine.write(&batch).unwrap();

    let core = Arc::clone(&engine.core);
    let signal = signal(&core);
    let (paused, release) = pause_flush(&engine);
    advance_clock(signal, QUIET_PERIOD);
    paused.recv_timeout(TEST_TIMEOUT).unwrap();
    thread::scope(|scope| {
        let close = scope.spawn(|| engine.close());
        wait_for(signal, |progress| progress.stop);
        release.send(()).unwrap();
        close.join().unwrap().unwrap();
    });
    let status = signal.status();
    assert!(!status.running);
    assert_eq!(status.compactions, 0);
    assert!(status.panic.is_none());
    assert_eq!(core.stats().flushes, 1);
}

#[test]
fn quiet_tail_flush_clears_active_charge_and_lowers_memory_used() {
    // One partition, so the warm-up fills the chunk the batch then uses.
    let engine = Engine::in_memory(Options {
        memtable_size: 2 << 20,
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);
    let value = br#"{"group":"quiet","status":"active","payload":"repeated-json-fields"}"#;

    // Warm the chunk pool so the build borrows from reserve rather than
    // adding a fresh 1 MiB chunk to the reserve during this measurement.
    ks.put(b"warm", value).unwrap();
    drain(&engine);
    settle(&engine);

    let mut batch = WriteBatch::new();
    for i in 0..4000u32 {
        batch.put(&ks, format!("k{i:04}").as_bytes(), value);
    }
    engine.write(&batch).unwrap();
    let before_stats = engine.stats();
    assert!(engine.engine_stats().active.charged >= (256 << 10));
    assert_accounting(&engine);

    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    wait_for(signal, |progress| progress.status.passes > passes);

    let after_engine = engine.engine_stats();
    let after_stats = engine.stats();
    assert_eq!(after_engine.active.charged, 0);
    assert_eq!(after_engine.level0_runs, 0);
    assert!(
        after_stats.memory_used < before_stats.memory_used,
        "memory_used did not fall: before={}, after={}",
        before_stats.memory_used,
        after_stats.memory_used
    );
    assert_accounting(&engine);
    assert_eq!(ks.get(b"k0000").unwrap().as_deref(), Some(value.as_slice()));
    assert_eq!(ks.get(b"k3999").unwrap().as_deref(), Some(value.as_slice()));
}

#[test]
fn quiet_tail_flush_aligns_cuts_to_oldest_level_0_flush_group() {
    let engine = Engine::in_memory(Options {
        memtable_size: 16 << 10,
        target_run_len: 4 << 10,
        compression: Compression::Uncompressed,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    // Build three disjoint bottom runs so subsequent flushes split on them.
    for prefix in *b"amz" {
        for i in 0..8u8 {
            ks.put(&[prefix, i], &[prefix; 500]).unwrap();
        }
        drain(&engine);
        settle(&engine);
    }
    assert_eq!(engine.engine_stats().level0_runs, 0);
    assert!(engine.engine_stats().runs >= 3);

    // Flush one level-0 group cut into multiple runs by `target_run_len`, then
    // write a tail above the 1/8 threshold spanning the same key range.
    let mut batch = WriteBatch::new();
    for prefix in *b"amz" {
        for i in 0..4u8 {
            batch.put(&ks, &[prefix, i], &[1u8; 450]);
        }
    }
    engine.write(&batch).unwrap();
    drain(&engine);
    let l0_before = engine.engine_stats().level0_runs;
    assert!(
        l0_before >= 2,
        "expected multi-run L0 flush, got {l0_before}"
    );

    batch.clear();
    for prefix in *b"amz" {
        batch.put(&ks, &[prefix, 0], &[2u8; 700]);
    }
    engine.write(&batch).unwrap();
    wait_pass(&engine);
    assert!(engine.engine_stats().active.charged >= (2 << 10));

    let (paused, release) = pause_build(&engine);
    let signal = signal_for(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    paused.recv_timeout(TEST_TIMEOUT).unwrap();
    // Quiet tail flush has published aligned slices before the first merge.
    assert_eq!(engine.engine_stats().active.charged, 0);
    assert!(engine.engine_stats().level0_runs >= l0_before * 2);
    release.send(()).unwrap();
    wait_for(signal, |progress| progress.status.passes > passes);

    assert_eq!(engine.engine_stats().level0_runs, 0);
    for prefix in *b"amz" {
        assert_eq!(ks.get(&[prefix, 0]).unwrap().unwrap(), vec![2u8; 700]);
        assert_eq!(ks.get(&[prefix, 1]).unwrap().unwrap(), vec![1u8; 450]);
    }
}

#[test]
fn rotation_during_quiet_tail_flush_re_signals_flusher_and_loses_nothing() {
    // One partition, so each rotation freezes exactly one table.
    let engine = Engine::in_memory(Options {
        memtable_size: 4 << 10,
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);

    let quiet_val = vec![b'q'; 600];
    ks.put(b"q1", &quiet_val).unwrap();
    assert!(signal.lock().quiet.is_some());

    let (paused, release) = pause_flush(&engine);
    let passes = signal.status().passes;
    advance_clock(signal, QUIET_PERIOD);
    paused.recv_timeout(TEST_TIMEOUT).unwrap();

    // Fill and rotate `active` into `frozen[1]` while `flush_quiet_tail` holds `flushing`.
    let val = vec![b'w'; 1200];
    for i in 0..4u8 {
        ks.put(format!("k{i}").as_bytes(), &val).unwrap();
    }
    assert_eq!(engine.engine_stats().frozen_tables, 2);

    release.send(()).unwrap();
    wait_for(signal, |progress| progress.status.passes > passes);
    crate::test_support::wait_until(|| engine.engine_stats().frozen_tables == 0);

    assert_eq!(engine.engine_stats().flushes, 2);
    assert_eq!(
        ks.get(b"q1").unwrap().as_deref(),
        Some(quiet_val.as_slice())
    );
    for i in 0..4u8 {
        assert_eq!(
            ks.get(format!("k{i}").as_bytes()).unwrap().as_deref(),
            Some(val.as_slice())
        );
    }
    engine.close().unwrap();
}

#[test]
fn rotate_all_progresses_after_quiet_tail_flush_panic() {
    let engine = Engine::in_memory(Options {
        memtable_size: 4 << 10,
        max_frozen_memtables: 1,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let signal = signal_for(&engine);

    let quiet_val = vec![b'q'; 600];
    ks.put(b"q1", &quiet_val).unwrap();
    assert!(signal.lock().quiet.is_some());

    *engine.core.before_flush_build.lock().unwrap() =
        Some(Arc::new(|| panic!("injected quiet flush panic")));
    advance_clock(signal, QUIET_PERIOD);
    wait_for(signal, |progress| progress.status.panic.is_some());

    // Fill active until rotation must free the frozen slot left behind by the
    // panicked quiet tail flush.
    let (done_tx, done_rx) = mpsc::channel();
    let val = vec![b'w'; 1200];
    std::thread::scope(|scope| {
        let ks_ref = &ks;
        let val_ref = &val;
        scope.spawn(move || {
            for i in 0..5u8 {
                ks_ref.put(format!("k{i}").as_bytes(), val_ref).unwrap();
            }
            done_tx.send(()).unwrap();
        });
        assert!(
            done_rx.recv_timeout(TEST_TIMEOUT).is_ok(),
            "writer deadlocked in rotate_all after quiet tail flush panic"
        );
    });
    assert_eq!(
        ks.get(b"q1").unwrap().as_deref(),
        Some(quiet_val.as_slice())
    );
    let _ = engine.close();
}

/// One level-0 flush of `records` records into `space`: JSON with a shared
/// vocabulary, enough at 6,000 for a keyspace to train a dictionary.
fn ingest_json(engine: &Engine, space: &crate::engine::Keyspace, flush: u32, records: u32) {
    let mut batch = WriteBatch::new();
    for i in 0..records {
        let mut rng = crate::test_support::Rng(u64::from(i) + (u64::from(flush) << 32));
        let mut val = format!("{{\"flush\":{flush},\"id\":{i},");
        for f in 0..24 {
            val.push_str(&format!(
                "\"field-{f}\":\"vocabulary-{:04}-shared-content\",",
                rng.next() % 2048
            ));
        }
        val.push('}');
        batch.put(space, &i.to_be_bytes(), val.as_bytes());
    }
    engine.ingest_sorted(&batch).unwrap();
}

/// Holds the next dictionary training attempt where it starts, on whichever
/// thread runs it, until the returned sender releases it.
fn hold_training(engine: &Engine) -> (Receiver<usize>, Sender<()>) {
    let (started, held) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(Some(resume));
    let core = Arc::clone(&engine.core);
    *engine.core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        if let Some(resume) = resume.lock().unwrap().take() {
            let level0 = core
                .gates
                .level0_flushes
                .load(std::sync::atomic::Ordering::Acquire);
            started.send(level0).unwrap();
            resume.recv_timeout(TEST_TIMEOUT).unwrap();
        }
    }));
    (held, release)
}

#[test]
fn every_step_claims_dictionary_training_however_busy_level_0_is() {
    let engine = Engine::in_memory(Options {
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let data = engine.keyspace("data").unwrap();
    let busy = engine.keyspace("busy").unwrap();
    for flush in 0..4u32 {
        ingest_json(&engine, &data, flush, 6_000);
        let mut batch = WriteBatch::new();
        batch.put(&busy, b"key", &flush.to_be_bytes());
        engine.ingest_sorted(&batch).unwrap();
    }
    engine.set_level0_stop(2);
    let (started, release) = hold_training(&engine);
    // The pass publishes one step, then stops: one keyspace's level 0 is
    // still at the stop when training is claimed.
    let signal = Arc::new(Signal::new());
    let stop = Arc::clone(&signal);
    *engine.core.on_compaction_step.lock().unwrap() = Some(Arc::new(move |_| stop.stop()));
    let mut training = None;
    pass(&engine.core, &signal, None, &mut training).unwrap();
    assert_eq!(signal.status().compactions, 1);
    let attempt = training.expect("the step claims training");
    let level0 = started.recv_timeout(TEST_TIMEOUT).unwrap();
    assert!(level0 >= 2, "level 0 was busy when training ran: {level0}");
    release.send(()).unwrap();
    attempt.next().unwrap().unwrap();
    let context = engine.core.read_shared().keyspaces[&data.id()]
        .dictionaries
        .clone();
    assert!(
        context.active().is_some(),
        "the attempt adopts a dictionary"
    );
    assert_eq!(engine.engine_stats().level0_flushes, level0);
}

#[test]
fn flushes_and_compactions_go_on_while_training_runs() {
    let engine = Engine::in_memory(Options {
        background_threads: 1,
        ..Options::default()
    })
    .unwrap();
    let signal = signal_for(&engine);
    let data = engine.keyspace("data").unwrap();
    let (started, release) = hold_training(&engine);
    ingest_json(&engine, &data, 0, 24_000);
    signal.request();
    started.recv_timeout(TEST_TIMEOUT).unwrap();

    // The attempt holds the only builder thread. Ingest goes on, and once
    // level 0 reaches the compaction trigger the worker stops waiting for the
    // attempt and compacts, building its own tasks.
    let trigger = u32::try_from(engine.core.policy.max_overlap).unwrap();
    let compactions = signal.status().compactions;
    for round in 0..2u32 {
        let before = signal.status().compactions;
        let (done, flushed) = mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for flush in 0..trigger {
                    let key = (round * 1_000 + flush).to_be_bytes();
                    data.put(&key, b"value").unwrap();
                    engine.flush().unwrap();
                }
                done.send(()).unwrap();
            });
            flushed
                .recv_timeout(TEST_TIMEOUT)
                .expect("flushes go on while training runs");
        });
        wait_for(signal, |progress| progress.status.compactions > before);
    }
    assert!(signal.status().compactions >= compactions + 2);
    assert!(signal.lock().training, "the attempt is still held");

    // What the attempt adopts is in place once it ends.
    release.send(()).unwrap();
    wait_for(signal, |progress| !progress.training);
    let context = engine.core.read_shared().keyspaces[&data.id()]
        .dictionaries
        .clone();
    assert!(context.active().is_some());
    engine.close().unwrap();
}

#[test]
fn a_pass_with_nothing_due_does_not_wait_for_training() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let signal = signal_for(&engine);
    let data = engine.keyspace("data").unwrap();
    let (started, release) = hold_training(&engine);
    ingest_json(&engine, &data, 0, 24_000);
    signal.request();
    started.recv_timeout(TEST_TIMEOUT).unwrap();
    // No step would encode with what the attempt adopts, so waiters return
    // while it is held.
    wait_pass(&engine);
    assert!(signal.lock().training, "the attempt is still held");
    release.send(()).unwrap();
    wait_for(signal, |progress| !progress.training);
    let context = engine.core.read_shared().keyspaces[&data.id()]
        .dictionaries
        .clone();
    assert!(context.active().is_some());
    engine.close().unwrap();
}

#[test]
fn a_keyspace_dropped_during_pool_training_adopts_nothing() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let signal = signal_for(&engine);
    let doomed = engine.keyspace("doomed").unwrap();
    let (started, release) = hold_training(&engine);
    ingest_json(&engine, &doomed, 0, 6_000);
    let context = engine.core.read_shared().keyspaces[&doomed.id()]
        .dictionaries
        .clone();
    signal.request();
    started.recv_timeout(TEST_TIMEOUT).unwrap();
    engine.drop_keyspace("doomed").unwrap();
    let recreated = engine.keyspace("doomed").unwrap();
    recreated.put(b"key", b"new keyspace").unwrap();
    release.send(()).unwrap();
    wait_for(signal, |progress| !progress.training);
    assert!(!context.state.lock().unwrap().training);
    assert!(context.active().is_none());
    let current = engine.core.read_shared().keyspaces[&recreated.id()]
        .dictionaries
        .clone();
    assert!(current.active().is_none());
    engine.close().unwrap();
}
