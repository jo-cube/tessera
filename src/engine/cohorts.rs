//! Frozen cohorts, their IDs, and the waits for room and release.
//!
//! The planner dispatches builds. The queue keeps each frozen cohort
//! visible until the publisher installs its files, oldest cohort first.
//!
//! Invariants:
//! - Epochs count freezes. `visible` holds the last of them, oldest first:
//!   those not yet published. Of those published, `in_release` are still
//!   being dropped. The rest are released.
//! - Writers freeze only while fewer than `max_frozen` are visible; recovery
//!   may queue more before any writer starts.
//! - Each cohort takes the ID its tables had while active; the successors
//!   get a fresh one at the same freeze. A recovered cohort keeps the ID its
//!   table files name.
//! - Publication takes the oldest under `shared.write()` after installing
//!   its files and bumping `dir_version`.
//! - A [`ReleaseGuard`] tracks the drop of a published cohort's tables
//!   independently of flush worker health.

use super::*;
use std::sync::Condvar;

/// One frozen cohort of memtables across all partitions, shared without
/// cloning the inner `Arc<FrozenMemtable>`s.
pub(super) struct Cohort {
    pub(super) epoch: u64,
    /// Names the cohort's tables from their start as the active tables, in
    /// the run-ID space, so a checkpoint can tell them from any other's.
    pub(super) id: u128,
    tables: Box<[Option<Arc<FrozenMemtable>>]>,
    pub(super) accepted: BTreeMap<u32, usize>,
}

impl Cohort {
    pub(super) fn table(&self, p: usize) -> Option<&Arc<FrozenMemtable>> {
        self.tables[p].as_ref()
    }
    pub(super) fn tables(&self) -> impl Iterator<Item = &Arc<FrozenMemtable>> {
        self.tables.iter().flatten()
    }
}

#[derive(Default)]
struct QueueState {
    visible: Arc<[Arc<Cohort>]>,
    frozen_epoch: u64,
    timing_rotations: u64,
    draining: usize,
    in_release: Vec<u64>,
    /// The ID the active tables take when they freeze.
    active_id: u128,
    #[cfg(test)]
    stop: bool,
    #[cfg(test)]
    worker_paused: bool,
}

impl QueueState {
    fn published_epoch(&self) -> u64 {
        self.frozen_epoch - self.visible.len() as u64
    }

    fn released_epoch(&self) -> u64 {
        let first = self.in_release.first();
        first.map_or(self.published_epoch(), |epoch| epoch - 1)
    }
}

/// Padded so queue locking shares no line with reader loads of `has_frozen`.
#[repr(align(128))]
#[derive(Default)]
struct PaddedState(Mutex<QueueState>);

/// Single owner of frozen cohorts and their waits; aligned to its own lines.
#[repr(align(128))]
pub(super) struct CohortQueue {
    has_frozen: AtomicBool,
    /// The pool failed. Changes only with the queue locked, for its waits.
    failed: AtomicBool,
    max_frozen: usize,
    state: PaddedState,
    #[cfg(test)]
    unpaused_cv: Condvar,
    room_cv: Condvar,
    released_cv: Condvar,
    #[cfg(test)]
    pub(super) waits: AtomicUsize,
}

/// Once the ingest gate excludes every conflicting key, new freezes
/// must not keep extending the set of plans the ingest has to drain.
pub(super) struct Drain<'a>(&'a CohortQueue);

impl Drop for Drain<'_> {
    fn drop(&mut self) {
        self.0.lock().draining -= 1;
        self.0.room_cv.notify_all();
    }
}

impl CohortQueue {
    pub(super) fn drain(&self) -> Drain<'_> {
        self.lock().draining += 1;
        Drain(self)
    }

    pub(super) fn new(max_frozen: usize) -> Self {
        Self {
            has_frozen: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            max_frozen,
            state: PaddedState(Mutex::new(QueueState {
                active_id: super::checkpoint::new_run_id(),
                ..QueueState::default()
            })),
            #[cfg(test)]
            unpaused_cv: Condvar::new(),
            room_cv: Condvar::new(),
            released_cv: Condvar::new(),
            #[cfg(test)]
            waits: AtomicUsize::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, QueueState> {
        super::shared_writes::note(super::Scope::Global, 1);
        self.state.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn show(&self, s: &mut QueueState, visible: Arc<[Arc<Cohort>]>) {
        s.visible = visible;
        self.has_frozen
            .store(!s.visible.is_empty(), Ordering::Release);
    }

    fn push(
        &self,
        s: &mut QueueState,
        id: u128,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
    ) {
        s.frozen_epoch += 1;
        let cohort = Arc::new(Cohort {
            epoch: s.frozen_epoch,
            id,
            tables,
            accepted,
        });
        let older = s.visible.iter().cloned();
        self.show(s, older.chain([cohort]).collect());
    }

    fn wait_while(
        &self,
        cv: &Condvar,
        count: bool,
        mut check: impl FnMut(&QueueState) -> Option<bool>,
    ) -> bool {
        let mut s = self.lock();
        #[cfg(test)]
        let mut counted = !count;
        let _ = count;
        loop {
            if let Some(done) = check(&s) {
                return done;
            }
            #[cfg(test)]
            if !counted {
                counted = true;
                self.waits.fetch_add(1, Ordering::SeqCst);
            }
            s = cv.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(super) fn has_frozen(&self) -> bool {
        self.has_frozen.load(Ordering::Acquire)
    }
    pub(super) fn visible(&self) -> Arc<[Arc<Cohort>]> {
        if self.has_frozen() {
            Arc::clone(&self.lock().visible)
        } else {
            Arc::default()
        }
    }
    pub(super) fn current_epoch(&self) -> u64 {
        self.lock().frozen_epoch
    }
    /// The ID of the active tables' cohort-to-be; stable while the caller
    /// holds every partition lock, since freezing needs them all.
    pub(super) fn active_id(&self) -> u128 {
        self.lock().active_id
    }
    pub(super) fn has_room(&self) -> bool {
        let s = self.lock();
        s.draining == 0 && s.visible.len() < self.max_frozen
    }
    pub(super) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
    #[cfg(feature = "diagnostics")]
    pub(super) fn counts(&self) -> (u64, u64) {
        let s = self.lock();
        (s.frozen_epoch, s.timing_rotations)
    }

    /// Freezes tables into a new cohort that takes the active ID, and gives
    /// their successors a new one.
    pub(super) fn freeze(
        &self,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
        timing: bool,
    ) -> u64 {
        let mut s = self.lock();
        if cfg!(feature = "diagnostics") {
            s.timing_rotations += u64::from(timing);
        }
        let id = std::mem::replace(&mut s.active_id, super::checkpoint::new_run_id());
        self.push(&mut s, id, tables, accepted);
        let epoch = s.frozen_epoch;
        drop(s);
        self.room_cv.notify_all();
        epoch
    }

    /// Queues a recovered cohort as `Frozen` under the ID its tables had,
    /// before any writer starts; the active tables keep their ID.
    pub(super) fn restore(
        &self,
        id: u128,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
    ) {
        self.push(&mut self.lock(), id, tables, accepted);
    }

    /// Takes the oldest cohort off the queue under `shared.write()`, after
    /// its files are installed and `dir_version` has moved.
    pub(super) fn publish(&self, cohort: &Arc<Cohort>) -> ReleaseGuard<'_> {
        let mut s = self.lock();
        let (oldest, rest) = s.visible.split_first().expect("a frozen cohort");
        assert!(Arc::ptr_eq(oldest, cohort), "cohorts publish oldest first");
        let rest = rest.into();
        self.show(&mut s, rest);
        s.in_release.push(cohort.epoch);
        drop(s);
        self.room_cv.notify_all();
        ReleaseGuard(self, cohort.epoch)
    }

    /// Waits for room, `seen` epoch advance or cancellation; returns `false`
    /// if the worker failed with a frozen cohort still queued.
    pub(super) fn wait_room(&self, seen: Option<u64>, cancelled: impl Fn() -> bool) -> bool {
        self.wait_while(&self.room_cv, true, |s| {
            let room = s.draining == 0 && s.visible.len() < self.max_frozen;
            if cancelled() || seen.is_some_and(|e| s.frozen_epoch != e) || room {
                Some(true)
            } else {
                (self.failed() && !s.visible.is_empty()).then_some(false)
            }
        })
    }

    /// Waits until every cohort `<= target` is published and its tables drop;
    /// returns `false` only if an unpublished cohort remains after worker panic.
    pub(super) fn wait_released(&self, target: u64) -> bool {
        self.wait_released_until(target, || false)
    }

    /// As `wait_released`, also returning `true` when the caller cancels.
    pub(super) fn wait_released_until(&self, target: u64, cancelled: impl Fn() -> bool) -> bool {
        self.wait_while(&self.released_cv, true, |s| {
            if cancelled() || s.released_epoch() >= target {
                Some(true)
            } else {
                (s.published_epoch() < target && self.failed()).then_some(false)
            }
        })
    }

    #[cfg(test)]
    pub(super) fn stop(&self) {
        self.lock().stop = true;
        self.unpaused_cv.notify_all();
    }
    /// Pairs with the predicates checked under the queue mutex before parking.
    pub(super) fn wake_writers(&self) {
        drop(self.lock());
        self.room_cv.notify_all();
        self.released_cv.notify_all();
    }
    pub(super) fn set_failed(&self, failed: bool) {
        let s = self.lock();
        self.failed.store(failed, Ordering::Release);
        drop(s);
        if failed {
            self.room_cv.notify_all();
            self.released_cv.notify_all();
        }
    }
    #[cfg(test)]
    pub(super) fn wait_unpaused(&self) {
        self.wait_while(&self.unpaused_cv, false, |s| {
            (!s.worker_paused || s.stop).then_some(true)
        });
    }

    #[cfg(test)]
    pub(super) fn pause_worker(&self) -> WorkerPause<'_> {
        self.lock().worker_paused = true;
        WorkerPause(self)
    }
}

/// Marks a published cohort `Released` once its tables drop.
pub(super) struct ReleaseGuard<'a>(&'a CohortQueue, u64);
impl Drop for ReleaseGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().in_release.retain(|&epoch| epoch != self.1);
        self.0.released_cv.notify_all();
    }
}

#[cfg(test)]
pub(super) struct WorkerPause<'a>(&'a CohortQueue);
#[cfg(test)]
impl Drop for WorkerPause<'_> {
    fn drop(&mut self) {
        self.0.lock().worker_paused = false;
        self.0.unpaused_cv.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;
    use std::sync::mpsc;

    fn empty_cohort(q: &CohortQueue) -> u64 {
        q.freeze(Box::new([]), BTreeMap::new(), false)
    }

    fn publish(q: &CohortQueue) -> ReleaseGuard<'_> {
        q.publish(&q.visible()[0])
    }

    #[test]
    fn each_cohort_takes_the_active_id_and_its_successor_a_new_one() {
        let q = CohortQueue::new(2);
        let first = q.active_id();
        empty_cohort(&q);
        let second = q.active_id();
        assert_ne!(first, second);
        empty_cohort(&q);
        let visible = q.visible();
        assert_eq!(
            visible.iter().map(|c| c.id).collect::<Vec<_>>(),
            [first, second]
        );
        assert_ne!(q.active_id(), second);
    }

    #[test]
    fn wait_released_waits_for_published_tables_even_after_worker_failure() {
        let q = CohortQueue::new(2);
        let e1 = empty_cohort(&q);
        let release = publish(&q);
        q.set_failed(true);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let q_ref = &q;
            scope.spawn(move || {
                tx.send(q_ref.wait_released(e1)).unwrap();
            });
            crate::test_support::wait_until(|| q.waits.load(Ordering::SeqCst) == 1);
            assert!(rx.try_recv().is_err());
            drop(release);
            assert!(rx.recv_timeout(HANG_GUARD).unwrap());
        });
    }

    #[test]
    fn out_of_order_releases_advance_watermark_monotonically() {
        let q = CohortQueue::new(2);
        let e1 = empty_cohort(&q);
        let e2 = empty_cohort(&q);
        let (r1, r2) = (publish(&q), publish(&q));
        assert!(e1 < e2 && !q.has_frozen());
        // Dropping r2 first leaves e1 unreleased, so wait_released(e2) still waits.
        drop(r2);
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let q_ref = &q;
            scope.spawn(move || {
                tx.send(q_ref.wait_released(e2)).unwrap();
            });
            crate::test_support::wait_until(|| q.waits.load(Ordering::SeqCst) == 1);
            assert!(rx.try_recv().is_err());
            drop(r1);
            assert!(rx.recv_timeout(HANG_GUARD).unwrap());
        });
    }
}
