//! Single owner of frozen cohorts, flush scheduling, cohort IDs and
//! cohort-level waits.
//!
//! Lifecycle: `Active -> Frozen -> Building -> Published -> Released`.
//!
//! Invariants:
//! - `0 <= released_epoch <= published_epoch <= frozen_epoch`, and `entries`
//!   holds epochs `published_epoch + 1 ..= frozen_epoch` oldest first.
//! - Writers freeze only while `entries.len() < max_frozen`; recovery may
//!   queue more before any writer starts.
//! - Each cohort takes the ID its tables had while active; the successors
//!   get a fresh one at the same freeze. A recovered cohort keeps the ID its
//!   table files name.
//! - Every entry into `Frozen` (`freeze`, `restore` or unpublished
//!   [`FlushClaim::drop`]) wakes `work_cv`; publication wakes `work_cv` if
//!   another entry waits.
//! - Publication pops `entries.front()` (`epoch == published_epoch + 1`) under
//!   `shared.write()` after installing runs and bumping `dir_version`.
//! - `in_release` and `released_epoch` track table drops via [`ReleaseGuard`]
//!   independently of flush worker health.

use super::*;
use std::collections::VecDeque;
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
    pub(super) timing: bool,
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
    /// `(cohort, building)` oldest first.
    entries: VecDeque<(Arc<Cohort>, bool)>,
    visible: Arc<[Arc<Cohort>]>,
    frozen_epoch: u64,
    timing_rotations: u64,
    draining: usize,
    published_epoch: u64,
    in_release: Vec<u64>,
    released_epoch: u64,
    /// The ID the active tables take when they freeze.
    active_id: u128,
    stop: bool,
    failure: Option<BackgroundError>,
    #[cfg(test)]
    worker_paused: bool,
}

/// Padded so queue locking shares no line with reader loads of `has_frozen`.
#[repr(align(128))]
#[derive(Default)]
struct PaddedState(Mutex<QueueState>);

/// Single owner of frozen cohorts and their waits; aligned to its own lines.
#[repr(align(128))]
pub(super) struct CohortQueue {
    has_frozen: AtomicBool,
    max_frozen: usize,
    state: PaddedState,
    work_cv: Condvar,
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
            max_frozen,
            state: PaddedState(Mutex::new(QueueState {
                active_id: super::checkpoint::new_run_id(),
                ..QueueState::default()
            })),
            work_cv: Condvar::new(),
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

    fn sync_visible(&self, s: &mut QueueState) {
        s.visible = s
            .entries
            .iter()
            .map(|(c, _)| Arc::clone(c))
            .collect::<Vec<_>>()
            .into();
        self.has_frozen
            .store(!s.entries.is_empty(), Ordering::Release);
        debug_assert!(s.released_epoch <= s.published_epoch && s.published_epoch <= s.frozen_epoch);
        debug_assert_eq!(s.entries.len() as u64, s.frozen_epoch - s.published_epoch);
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
        s.draining == 0 && s.entries.len() < self.max_frozen
    }
    pub(super) fn failure(&self) -> Option<BackgroundError> {
        self.lock().failure.clone()
    }
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn counts(&self) -> (u64, u64) {
        let s = self.lock();
        (s.frozen_epoch, s.timing_rotations)
    }

    /// Freezes tables into a new cohort that takes the active ID, and gives
    /// their successors a new one. When `claim_now` is true and the queue is
    /// empty, claims it immediately in `Building`; otherwise wakes the flush
    /// worker if oldest is `Frozen`.
    pub(super) fn freeze(
        &self,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
        timing: bool,
        claim_now: bool,
    ) -> (u64, Option<FlushClaim<'_>>) {
        let mut s = self.lock();
        s.frozen_epoch += 1;
        s.timing_rotations += u64::from(timing);
        let epoch = s.frozen_epoch;
        let id = std::mem::replace(&mut s.active_id, super::checkpoint::new_run_id());
        let cohort = Arc::new(Cohort {
            epoch,
            id,
            tables,
            accepted,
            timing,
        });
        let claimed = claim_now && s.entries.is_empty();
        let claim = claimed.then(|| FlushClaim(self, Some(Arc::clone(&cohort))));
        s.entries.push_back((cohort, claimed));
        self.sync_visible(&mut s);
        let wake_work = s.entries.front().is_some_and(|(_, b)| !*b);
        drop(s);
        if wake_work {
            self.work_cv.notify_one();
        }
        self.room_cv.notify_all();
        (epoch, claim)
    }

    /// Queues a recovered cohort as `Frozen` under the ID its tables had,
    /// before any writer starts; the active tables keep their ID.
    pub(super) fn restore(
        &self,
        id: u128,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
    ) {
        let mut s = self.lock();
        s.frozen_epoch += 1;
        let cohort = Arc::new(Cohort {
            epoch: s.frozen_epoch,
            id,
            tables,
            accepted,
            timing: false,
        });
        s.entries.push_back((cohort, false));
        self.sync_visible(&mut s);
        drop(s);
        self.work_cv.notify_one();
    }

    /// Blocks the flush worker until the oldest cohort is `Frozen` or stopped.
    pub(super) fn wait_for_frozen(&self) -> bool {
        self.wait_while(&self.work_cv, false, |s| {
            if s.stop {
                return Some(false);
            }
            let ready = s.entries.front().is_some_and(|(_, b)| !*b);
            #[cfg(test)]
            let ready = ready && !s.worker_paused;
            ready.then_some(true)
        })
    }

    /// Claims the oldest `Frozen` cohort with `epoch <= max_epoch`.
    pub(super) fn claim(&self, max_epoch: u64, worker: bool) -> Option<FlushClaim<'_>> {
        let mut s = self.lock();
        #[cfg(test)]
        if worker && s.worker_paused {
            return None;
        }
        let _ = worker;
        let (cohort, building) = s.entries.front_mut()?;
        if cohort.epoch > max_epoch || *building {
            return None;
        }
        *building = true;
        Some(FlushClaim(self, Some(Arc::clone(cohort))))
    }

    /// Waits for room, `seen` epoch advance or cancellation; returns `false`
    /// if the worker failed with a frozen cohort still queued.
    pub(super) fn wait_room(&self, seen: Option<u64>, cancelled: impl Fn() -> bool) -> bool {
        self.wait_while(&self.room_cv, true, |s| {
            let room = s.draining == 0 && s.entries.len() < self.max_frozen;
            if cancelled() || seen.is_some_and(|e| s.frozen_epoch != e) || room {
                Some(true)
            } else {
                (s.failure.is_some() && !s.entries.is_empty()).then_some(false)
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
            if cancelled() || s.released_epoch >= target {
                Some(true)
            } else {
                (s.published_epoch < target && s.failure.is_some()).then_some(false)
            }
        })
    }

    /// The oldest queued cohort or, if none, the newest published cohort
    /// whose tables have not all dropped.
    pub(super) fn pending(&self) -> Option<u64> {
        let s = self.lock();
        s.entries
            .front()
            .map(|(c, _)| c.epoch)
            .or_else(|| (!s.in_release.is_empty()).then_some(s.published_epoch))
    }

    /// Whether the flush worker failed while a cohort `<= target` is still unpublished.
    pub(super) fn has_unpublished_failure(&self, target: u64) -> bool {
        let s = self.lock();
        s.published_epoch < target && s.failure.is_some()
    }

    pub(super) fn stop(&self) {
        self.lock().stop = true;
        self.work_cv.notify_all();
    }
    /// Pairs with the predicates checked under the queue mutex before parking.
    pub(super) fn wake_writers(&self) {
        drop(self.lock());
        self.room_cv.notify_all();
        self.released_cv.notify_all();
    }
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn resume(&self) {
        self.lock().failure = None;
    }
    pub(super) fn mark_failed(&self, error: BackgroundError) {
        self.lock().failure = Some(error);
        self.room_cv.notify_all();
        self.released_cv.notify_all();
    }
    #[cfg(test)]
    pub(super) fn wait_unpaused(&self) {
        self.wait_while(&self.work_cv, false, |s| {
            (!s.worker_paused || s.stop).then_some(true)
        });
    }

    #[cfg(test)]
    pub(super) fn pause_worker(&self) -> WorkerPause<'_> {
        self.lock().worker_paused = true;
        WorkerPause(self)
    }
}

/// Ownership of the oldest cohort while building; dropping unpublished returns
/// it to `Frozen` and wakes the flush worker.
pub(super) struct FlushClaim<'a>(&'a CohortQueue, Option<Arc<Cohort>>);
impl<'a> FlushClaim<'a> {
    pub(super) fn cohort(&self) -> &Arc<Cohort> {
        self.1.as_ref().expect("claim holds cohort")
    }
    /// Transitions `Building -> Published` under `shared.write()` after
    /// installing runs and bumping `dir_version`.
    pub(super) fn publish(mut self) -> (Arc<Cohort>, ReleaseGuard<'a>) {
        let cohort = self.1.take().expect("published once");
        let epoch = cohort.epoch;
        let wake_work = {
            let mut s = self.0.lock();
            let (front, building) = s.entries.pop_front().expect("claimed cohort is oldest");
            debug_assert!(Arc::ptr_eq(&front, &cohort) && building);
            assert_eq!(epoch, s.published_epoch + 1, "cohorts publish oldest first");
            s.published_epoch = epoch;
            s.in_release.push(epoch);
            self.0.sync_visible(&mut s);
            s.entries.front().is_some_and(|(_, b)| !*b)
        };
        self.0.room_cv.notify_all();
        if wake_work {
            self.0.work_cv.notify_one();
        }
        (cohort, ReleaseGuard(self.0, epoch))
    }
}
impl Drop for FlushClaim<'_> {
    fn drop(&mut self) {
        if let Some(cohort) = self.1.take() {
            let mut s = self.0.lock();
            if let Some((_, b)) = s.entries.iter_mut().find(|(c, _)| Arc::ptr_eq(c, &cohort)) {
                debug_assert!(*b);
                *b = false;
            }
            drop(s);
            self.0.work_cv.notify_all();
        }
    }
}

/// Marks a published cohort `Released` once its tables drop.
pub(super) struct ReleaseGuard<'a>(&'a CohortQueue, u64);
impl Drop for ReleaseGuard<'_> {
    fn drop(&mut self) {
        let mut s = self.0.lock();
        if let Some(pos) = s.in_release.iter().position(|&e| e == self.1) {
            s.in_release.remove(pos);
        }
        s.released_epoch = s
            .in_release
            .first()
            .map_or(s.published_epoch, |&first| first - 1);
        drop(s);
        self.0.released_cv.notify_all();
    }
}

#[cfg(test)]
pub(super) struct WorkerPause<'a>(&'a CohortQueue);
#[cfg(test)]
impl Drop for WorkerPause<'_> {
    fn drop(&mut self) {
        self.0.lock().worker_paused = false;
        self.0.work_cv.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;
    use std::sync::mpsc;

    fn empty_cohort(q: &CohortQueue) -> u64 {
        q.freeze(Box::new([]), BTreeMap::new(), false, false).0
    }

    #[test]
    fn abandoned_claim_requeues_cohort_and_wakes_worker() {
        let q = CohortQueue::new(1);
        assert_eq!(empty_cohort(&q), 1);
        let claim = q.claim(u64::MAX, false).expect("oldest frozen");
        assert!(q.claim(u64::MAX, false).is_none());
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let q_ref = &q;
            scope.spawn(move || {
                tx.send(q_ref.wait_for_frozen()).unwrap();
            });
            drop(claim);
            assert!(rx.recv_timeout(HANG_GUARD).unwrap());
        });
        assert!(q.claim(u64::MAX, false).is_some());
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
        let (_cohort, release) = q.claim(e1, false).unwrap().publish();
        q.mark_failed(BackgroundError::Panicked("boom".into()));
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
        let (_c1, r1) = q.claim(e1, false).unwrap().publish();
        let (_c2, r2) = q.claim(e2, false).unwrap().publish();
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
