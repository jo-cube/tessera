use super::builders::{Batch, Pool, Priority};
use super::*;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc;

/// Starts a pool of `threads` and occupies each with a task that waits for
/// the returned sender to drop. Returns once every thread runs one.
fn occupied(threads: usize) -> (Arc<Pool>, mpsc::Sender<()>) {
    let pool = Arc::new(Pool::default());
    pool.start(threads).unwrap();
    let (release, gate) = mpsc::channel::<()>();
    let gate = Arc::new(Mutex::new(gate));
    let (started, running) = mpsc::channel();
    let blockers = Batch::new(&pool, Priority::Flush);
    for _ in 0..threads {
        let (gate, started) = (Arc::clone(&gate), started.clone());
        blockers.submit(move || {
            started.send(()).unwrap();
            let _ = gate.lock().unwrap().recv();
        });
    }
    for _ in 0..threads {
        running.recv().unwrap();
    }
    // Every thread holds a blocker; dropping the batch would wait for them.
    std::mem::forget(blockers);
    (pool, release)
}

#[test]
fn a_busy_pool_leaves_the_coordinator_to_run_its_own_tasks() {
    let (pool, release) = occupied(1);
    let here = std::thread::current().id();
    let ran = pool.run_all(
        Priority::Compaction,
        4,
        (0..8).map(|at| move || (at, std::thread::current().id())),
    );
    assert_eq!(ran.len(), 8);
    for (at, (index, thread)) in ran.into_iter().enumerate() {
        assert_eq!((index, thread), (at, here));
    }
    drop(release);
    pool.stop();
    assert_eq!(pool.spawns.load(Relaxed), 1);
}

#[test]
fn a_stopped_or_unstarted_pool_still_finishes_jobs() {
    let unstarted = Pool::default();
    assert_eq!(
        unstarted.run_all(Priority::Flush, 2, (0..3).map(|n| move || n)),
        [0, 1, 2]
    );
    let pool = Arc::new(Pool::default());
    pool.start(2).unwrap();
    pool.stop();
    assert_eq!(
        pool.run_all(Priority::Flush, 2, (0..3).map(|n| move || n)),
        [0, 1, 2]
    );
}

#[test]
fn a_panicking_task_fails_its_job_and_the_pool_keeps_running() {
    let pool = Arc::new(Pool::default());
    pool.start(2).unwrap();
    for _ in 0..3 {
        let tasks = (0..4).map(|n| {
            move || {
                assert_ne!(n, 2, "injected task failure");
                n
            }
        });
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pool.run_all(Priority::Compaction, 4, tasks)
        }));
        assert!(failed.is_err());
        assert_eq!(
            pool.run_all(Priority::Compaction, 4, (0..4).map(|n| move || n)),
            [0, 1, 2, 3]
        );
    }
    pool.stop();
    assert_eq!(pool.spawns.load(Relaxed), 2);
}

#[test]
fn a_free_thread_takes_flush_tasks_before_compaction_tasks() {
    let (pool, release) = occupied(1);
    let (order, ran) = mpsc::channel();
    let compaction = Batch::new(&pool, Priority::Compaction);
    let flush = Batch::new(&pool, Priority::Flush);
    for (batch, kind) in [(&compaction, "compaction"), (&flush, "flush")] {
        for _ in 0..2 {
            let order = order.clone();
            batch.submit(move || order.send(kind).unwrap());
        }
    }
    drop(release);
    let ran: Vec<_> = (0..4).map(|_| ran.recv().unwrap()).collect();
    assert_eq!(ran, ["flush", "flush", "compaction", "compaction"]);
    drop((compaction, flush));
    pool.stop();
}

#[test]
fn dropping_a_batch_frees_results_nobody_collected() {
    let (pool, release) = occupied(1);
    let result = Arc::new(());
    let held = Arc::clone(&result);
    let (started, running) = mpsc::channel();
    let (finish, gate) = mpsc::channel::<()>();
    let batch = Batch::new(&pool, Priority::Compaction);
    batch.submit(|| None);
    batch.submit(move || {
        started.send(()).unwrap();
        let _ = gate.recv();
        Some(held)
    });
    // The only thread is busy, so the coordinator runs the first task itself
    // and that task's ticket stays queued with nothing left to run.
    assert!(batch.next().unwrap().is_none());
    drop(release);
    running.recv().unwrap();
    // A flush task queued now takes the thread before the idle ticket.
    let (flush_started, flush_running) = mpsc::channel();
    let (flush_finish, flush_gate) = mpsc::channel::<()>();
    let flush = Batch::new(&pool, Priority::Flush);
    flush.submit(move || {
        flush_started.send(()).unwrap();
        let _ = flush_gate.recv();
    });
    drop(finish);
    flush_running.recv().unwrap();
    drop(batch);
    let holders = Arc::strong_count(&result);
    drop(flush_finish);
    drop(flush);
    pool.stop();
    assert_eq!(holders, 1, "a dropped batch kept a finished result");
}

#[test]
fn leveled_jobs_run_on_the_threads_started_with_the_engine() {
    let engine = Engine::in_memory(Options {
        memtable_size: 256 << 10,
        target_run_len: 32 << 10,
        background_threads: 3,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    for round in 0..4u32 {
        for key in 0..2000u32 {
            let value = (key ^ round).to_be_bytes().repeat(32);
            engine.ks().put(&key.to_be_bytes(), &value).unwrap();
        }
        engine.flush().unwrap();
        while engine
            .compact(&mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
    }
    assert_eq!(engine.core.builders.spawns.load(Relaxed), 3);
    engine.close().unwrap();
}

#[test]
fn a_coordinator_runs_its_task_when_the_idle_thread_woke_for_another() {
    let pool = Arc::new(Pool::default());
    let (woke, woken) = mpsc::channel();
    let (resume, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    *pool.on_wake.lock().unwrap() = Some(Arc::new(move || {
        let _ = woke.send(());
        let _ = gate.lock().unwrap().recv();
    }));
    pool.start(1).unwrap();
    crate::test_support::wait_until(|| pool.idle() == 1);
    // The only thread wakes for a flush ticket and still counts as idle.
    let flush = Batch::new(&pool, Priority::Flush);
    flush.submit(|| ());
    woken.recv().unwrap();
    let compaction = Batch::new(&pool, Priority::Compaction);
    compaction.submit(|| std::thread::current().id());
    assert_eq!(compaction.next(), Some(std::thread::current().id()));
    assert_eq!(compaction.next(), None);
    drop(resume);
    assert_eq!(flush.next(), Some(()));
    drop((compaction, flush));
    pool.stop();
}

#[test]
fn a_coordinator_waiting_for_finished_tasks_leaves_queued_ones_to_the_pool() {
    let here = std::thread::current().id();
    let pool = Arc::new(Pool::default());
    pool.start(1).unwrap();
    let (log, order) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    let (started, running) = mpsc::channel();
    let batch = Batch::new(&pool, Priority::Compaction);
    let first = log.clone();
    batch.submit(move || {
        started.send(()).unwrap();
        let _ = gate.recv();
        first.send("first ends").unwrap();
        std::thread::current().id()
    });
    running.recv().unwrap();
    // The only thread builds the first task, so the second's ticket waits.
    batch.submit(move || {
        log.send("second starts").unwrap();
        std::thread::current().id()
    });
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        drop(release);
    });
    let ran = [batch.next_finished(), batch.next_finished()];
    assert_eq!(batch.next_finished(), None);
    releaser.join().unwrap();
    let order: Vec<_> = order.try_iter().collect();
    assert_eq!(order, ["first ends", "second starts"]);
    assert_ne!(ran[0], Some(here));
    drop(batch);
    pool.stop();

    // With none of its tasks running, it runs one itself as `next` does.
    let (pool, release) = occupied(1);
    let batch = Batch::new(&pool, Priority::Compaction);
    batch.submit(|| std::thread::current().id());
    assert_eq!(batch.next_finished(), Some(here));
    drop((batch, release));
    pool.stop();
}
