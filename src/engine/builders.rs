//! The builder pool: `background_threads` threads, started with the engine,
//! that build the tasks of flushes and compactions, flush tasks first, and
//! dictionary training attempts, queued with compaction tasks.
//!
//! A job's coordinator submits its tasks as a [`Batch`], collects the
//! results and publishes them. Whenever the idle pool threads cannot take
//! every queued ticket, because the pool is busy, stopped or never started,
//! a coordinator collecting with [`Batch::next`] runs its own unstarted
//! tasks, so a job never waits for a task nobody can start; one collecting
//! with [`Batch::next_finished`] does so only while none of its tasks runs.
//! Tasks own what they read: safe Rust lends nothing to a long-lived thread.

use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

/// Which queue a batch's tasks wait in. Writers wait on flushes, so a free
/// thread takes a flush task before a compaction task.
#[derive(Clone, Copy)]
pub(super) enum Priority {
    Flush = 0,
    Compaction = 1,
}

/// Runs one unstarted task of a batch, if its coordinator left one.
type Ticket = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Queues {
    tickets: [VecDeque<Ticket>; 2],
    /// Threads waiting for a ticket, including woken ones that have not yet
    /// taken one.
    idle: usize,
    stopped: bool,
    threads: Vec<JoinHandle<()>>,
}

#[derive(Default)]
pub(super) struct Pool {
    queues: Mutex<Queues>,
    wake: Condvar,
    /// Threads spawned, which stays `background_threads` once started.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) spawns: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(super) drains: std::sync::atomic::AtomicUsize,
    /// Runs on a thread woken from waiting, before it counts itself busy.
    #[cfg(test)]
    pub(super) on_wake: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

fn wait<'a, T>(changed: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    changed.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

impl Pool {
    fn lock(&self) -> MutexGuard<'_, Queues> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Spawns the threads; [`Pool::stop`] joins those spawned.
    pub(super) fn start(self: &Arc<Self>, threads: usize) -> std::io::Result<()> {
        for at in 0..threads {
            let pool = Arc::clone(self);
            let thread = std::thread::Builder::new().name(format!("tessera-build-{at}"));
            let thread = thread.spawn(move || pool.work())?;
            self.lock().threads.push(thread);
            #[cfg(any(test, feature = "diagnostics"))]
            self.spawns
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    /// Joins the threads once the queued tickets have run. Later batches run
    /// on their coordinators.
    pub(super) fn stop(&self) {
        let mut queues = self.lock();
        queues.stopped = true;
        let threads = std::mem::take(&mut queues.threads);
        drop(queues);
        self.wake.notify_all();
        for thread in threads {
            // Tasks run under `catch_unwind`, so a pool thread does not panic.
            let _ = thread.join();
        }
    }

    /// Runs `tasks`, at most `limit` at once, and returns their results in
    /// order. A task's panic resumes here once the running tasks end.
    pub(super) fn run_all<T: Send + 'static>(
        &self,
        priority: Priority,
        limit: usize,
        tasks: impl IntoIterator<Item = impl FnOnce() -> T + Send + 'static>,
    ) -> Vec<T> {
        let batch = Batch::new(self, priority);
        let mut out = Vec::new();
        let mut collect = |(at, result): (usize, T)| {
            out.resize_with(out.len().max(at + 1), || None);
            out[at] = Some(result);
        };
        for (at, task) in tasks.into_iter().enumerate() {
            if at >= limit.max(1) {
                collect(batch.next().expect("a task in flight"));
            }
            batch.submit(move || (at, task()));
        }
        while let Some(done) = batch.next() {
            collect(done);
        }
        out.into_iter()
            .map(|done| done.expect("collected"))
            .collect()
    }

    fn work(&self) {
        let mut queues = self.lock();
        loop {
            if let Some(ticket) = queues.tickets.iter_mut().find_map(VecDeque::pop_front) {
                drop(queues);
                ticket();
                queues = self.lock();
            } else if queues.stopped {
                return;
            } else {
                queues.idle += 1;
                queues = wait(&self.wake, queues);
                #[cfg(test)]
                {
                    queues = self.woken(queues);
                }
                queues.idle -= 1;
            }
        }
    }

    #[cfg(test)]
    fn woken<'a>(&'a self, queues: MutexGuard<'a, Queues>) -> MutexGuard<'a, Queues> {
        drop(queues);
        let hook = self.on_wake.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
        self.lock()
    }

    /// Threads waiting for a ticket.
    #[cfg(test)]
    pub(super) fn idle(&self) -> usize {
        self.lock().idle
    }

    /// Whether every thread waits and no ticket is queued. A woken thread
    /// counts as idle until it takes a ticket, so `idle` alone may count a
    /// thread that a queued ticket will occupy. From here, while at most one
    /// ticket per thread is queued, each has an idle thread, since taking a
    /// ticket lowers both counts together.
    #[cfg(test)]
    pub(super) fn quiet(&self) -> bool {
        let queues = self.lock();
        queues.idle == queues.threads.len() && queues.tickets.iter().all(VecDeque::is_empty)
    }
}

struct State<T> {
    unstarted: VecDeque<Box<dyn FnOnce() -> T + Send>>,
    running: usize,
    done: VecDeque<std::thread::Result<T>>,
}

type Shared<T> = Arc<(Mutex<State<T>>, Condvar)>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, State<T>> {
    shared.0.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The tasks of one job, built on the pool and collected by its coordinator.
/// Dropping it discards the unstarted tasks and uncollected results and waits
/// for the running ones, so that no build outlives the job that charged and
/// claimed it.
pub(super) struct Batch<'p, T> {
    pool: &'p Pool,
    priority: Priority,
    shared: Shared<T>,
}

impl<'p, T: Send + 'static> Batch<'p, T> {
    pub(super) fn new(pool: &'p Pool, priority: Priority) -> Self {
        let (unstarted, done) = (VecDeque::new(), VecDeque::new());
        let state = Mutex::new(State {
            unstarted,
            running: 0,
            done,
        });
        let shared = Arc::new((state, Condvar::new()));
        Self {
            pool,
            priority,
            shared,
        }
    }

    pub(super) fn submit(&self, task: impl FnOnce() -> T + Send + 'static) {
        self.submit_notifying(task, || {});
    }

    pub(super) fn submit_notifying(
        &self,
        task: impl FnOnce() -> T + Send + 'static,
        notify: impl FnOnce() + Send + 'static,
    ) {
        lock(&self.shared).unstarted.push_back(Box::new(task));
        let shared = Arc::clone(&self.shared);
        let ticket = Box::new(move || {
            let mut state = lock(&shared);
            let Some(task) = state.unstarted.pop_front() else {
                return;
            };
            state.running += 1;
            drop(state);
            let result = panic::catch_unwind(AssertUnwindSafe(task));
            let mut state = lock(&shared);
            state.running -= 1;
            state.done.push_back(result);
            drop(state);
            shared.1.notify_all();
            notify();
        });
        let mut queues = self.pool.lock();
        if !queues.stopped {
            queues.tickets[self.priority as usize].push_back(ticket);
            drop(queues);
            self.pool.wake.notify_one();
        }
    }

    /// Whether every submitted task has finished, without blocking.
    pub(super) fn is_done(&self) -> bool {
        let state = lock(&self.shared);
        state.unstarted.is_empty() && state.running == 0
    }

    /// The next finished result, in completion order, or `None` once every
    /// submitted task's result is taken. A task's panic resumes here.
    pub(super) fn next(&self) -> Option<T> {
        self.collect(true)
    }

    /// Like [`Batch::next`], but while any of this batch's tasks runs it
    /// waits for a result instead of running an unstarted task itself, so a
    /// coordinator that starts tasks as others finish stays free to start
    /// them. With none running it runs one as `next` does.
    pub(super) fn next_finished(&self) -> Option<T> {
        self.collect(false)
    }

    fn collect(&self, help_while_running: bool) -> Option<T> {
        let mut state = lock(&self.shared);
        loop {
            if let Some(done) = state.done.pop_front() {
                drop(state);
                return Some(done.unwrap_or_else(|payload| panic::resume_unwind(payload)));
            }
            // A woken thread takes the first ticket by priority, which may be
            // another batch's, and counts as idle until it does. So an idle
            // thread is left for this batch only while every queued ticket
            // has one.
            let pool = self.pool.lock();
            let queued: usize = pool.tickets.iter().map(VecDeque::len).sum();
            let free = !pool.stopped && pool.idle >= queued;
            drop(pool);
            if !free
                && (help_while_running || state.running == 0)
                && let Some(task) = state.unstarted.pop_front()
            {
                drop(state);
                return Some(task());
            }
            if state.unstarted.is_empty() && state.running == 0 {
                return None;
            }
            state = wait(&self.shared.1, state);
        }
    }
}

impl<T> Drop for Batch<'_, T> {
    fn drop(&mut self) {
        let mut state = lock(&self.shared);
        let unstarted = std::mem::take(&mut state.unstarted);
        #[cfg(test)]
        if state.running > 0 {
            self.pool
                .drains
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        while state.running > 0 {
            state = wait(&self.shared.1, state);
        }
        // A queued ticket with nothing left to run still shares this state,
        // so results nobody collected are freed here, outside the lock.
        let done = std::mem::take(&mut state.done);
        drop((state, unstarted, done));
    }
}
