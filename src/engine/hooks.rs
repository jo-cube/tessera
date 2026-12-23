//! Points at which a test can wait in the engine, make it fail or look on.
//! Library builds have none of them.

use super::planner::Piece;
use super::{Arc, CompactionError, Mutex};
use crate::test_support::HANG_GUARD;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, mpsc};

enum Set<A, R> {
    Each(Arc<dyn Fn(A) -> R + Send + Sync>),
    Once(Box<dyn FnOnce(A) -> R + Send>),
}

/// What a test runs at one point, if anything.
pub(super) struct Hook<A = (), R = ()>(Mutex<Option<Set<A, R>>>);

impl<A, R> Default for Hook<A, R> {
    fn default() -> Self {
        Self(Mutex::new(None))
    }
}

impl<A, R> Hook<A, R> {
    /// Runs `hook` each time the engine comes to this point.
    pub(super) fn set(&self, hook: impl Fn(A) -> R + Send + Sync + 'static) {
        *self.0.lock().unwrap() = Some(Set::Each(Arc::new(hook)));
    }

    /// Runs `hook` the next time only.
    pub(super) fn once(&self, hook: impl FnOnce(A) -> R + Send + 'static) {
        *self.0.lock().unwrap() = Some(Set::Once(Box::new(hook)));
    }

    pub(super) fn clear(&self) {
        let hook = self.0.lock().unwrap().take();
        drop(hook);
    }

    /// Called by the engine. The hook may set or clear any other, and itself.
    pub(super) fn run(&self, argument: A) -> Option<R> {
        let mut slot = self.0.lock().unwrap();
        let hook = match &*slot {
            Some(Set::Each(hook)) => Set::Each(Arc::clone(hook)),
            _ => slot.take()?,
        };
        drop(slot);
        Some(match hook {
            Set::Each(hook) => hook(argument),
            Set::Once(hook) => hook(argument),
        })
    }
}

/// Holds one thread at a point until this is released or dropped.
pub(super) struct Stop {
    came: mpsc::Receiver<()>,
    _go: mpsc::Sender<()>,
}

impl Stop {
    /// Waits for the thread to come to the point.
    pub(super) fn reached(&self) {
        let came = self.came.recv_timeout(HANG_GUARD);
        came.expect("no thread came to the point");
    }

    pub(super) fn release(self) {}
}

impl<A: 'static> Hook<A> {
    /// Stops the next thread that comes to this point.
    pub(super) fn stop(&self) -> Stop {
        self.stop_at(1)
    }

    /// Stops the `nth` thread from now, counted from 1.
    pub(super) fn stop_at(&self, nth: usize) -> Stop {
        self.stop_then(nth, || {})
    }

    /// Stops the `nth` thread from now, which runs `then` once released.
    pub(super) fn stop_then(&self, nth: usize, then: impl Fn() + Send + Sync + 'static) -> Stop {
        let (come, came) = mpsc::channel();
        let (go, wait) = mpsc::channel::<()>();
        let wait = Mutex::new(wait);
        let threads = AtomicUsize::new(0);
        self.set(move |_| {
            if threads.fetch_add(1, Ordering::SeqCst) + 1 == nth {
                let _ = come.send(());
                let _ = wait.lock().unwrap().recv_timeout(HANG_GUARD);
                then();
            }
        });
        Stop { came, _go: go }
    }
}

/// The steps of a wide batch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Event {
    Between,
    Leading,
    Queued,
    Published,
    Claimed,
    Inserted,
    Grouped,
    Applied,
}

/// The points in reads, writes and what they share with the pool.
#[derive(Default)]
pub(super) struct Hooks {
    pub(super) before_dictionary: Hook,
    /// Between building the output of a compaction and publishing it.
    pub(super) after_build: Hook<Piece>,
    /// Before a get records what it read in the record cache.
    pub(super) before_record: Hook,
    pub(super) before_flush_build: Hook,
    /// After a flush released the state lock, while its job still holds the
    /// flushed tables.
    pub(super) after_flush_publish: Hook,
    /// At each step of pinning the latest state, with no lock held.
    pub(super) during_pin: Hook,
    pub(super) after_ingest_build: Hook,
    /// After each wait of an ingest's drain, with no lock held.
    pub(super) after_ingest_drain: Hook,
    pub(super) before_queue_drain: Hook,
    pub(super) before_queue_apply: Hook,
    /// Before each request of a write queue is written, under the lock of
    /// its partition.
    pub(super) before_queue_write: Hook,
    pub(super) after_queue_enqueue: Hook,
    pub(super) before_queue_handoff: Hook,
    /// When a writer over its ceiling has sampled usage.
    pub(super) after_admit_sample: Hook,
    pub(super) after_multi_batch_partition: Hook,
    /// At each step of a wide batch.
    pub(super) wide: Hook<Event>,
    /// Writers that have waited at an ingest's gate.
    pub(super) ingest_gate_waits: AtomicUsize,
}

/// The points in the background pool.
#[derive(Default)]
pub(super) struct PoolHooks {
    /// Before a piece is built. An error fails it.
    pub(super) before: Hook<Piece, Result<(), CompactionError>>,
    /// With the scheduler locked, as a table or an interval is about to be
    /// published or a keyspace removed.
    pub(super) under_lock: Hook,
    /// Once a whole table is built, before it is published.
    pub(super) before_flush_publish: Hook,
    pub(super) after_fold_publish: Hook,
    /// As a writer begins to wait for memory.
    pub(super) on_memory_wait: Hook,
    paused: Mutex<bool>,
    resumed: Condvar,
}

/// Keeps the pool from flushing until it is dropped.
pub(super) struct FlushPause<'a>(&'a PoolHooks);

impl PoolHooks {
    pub(super) fn pause_flushes(&self) -> FlushPause<'_> {
        *self.paused.lock().unwrap() = true;
        FlushPause(self)
    }

    /// Stops the pool before its next job, which fails once released. A pool
    /// that has come to this point needs no lock of a writer to fail.
    pub(super) fn fail_next(&self) -> Stop {
        let (come, came) = mpsc::channel();
        let (go, wait) = mpsc::channel::<()>();
        self.before.once(move |_| {
            let _ = come.send(());
            let _ = wait.recv_timeout(HANG_GUARD);
            Err(CompactionError::Stale)
        });
        Stop { came, _go: go }
    }

    /// Called by the pool before it takes a slice of a table to flush.
    pub(super) fn pass_flush_pause(&self) {
        let paused = self.paused.lock().unwrap();
        drop(self.resumed.wait_while(paused, |paused| *paused).unwrap());
    }
}

impl Drop for FlushPause<'_> {
    fn drop(&mut self) {
        *self.0.paused.lock().unwrap() = false;
        self.0.resumed.notify_all();
    }
}
