//! Single owner of frozen cohorts, flush scheduling, checkpoint slot
//! reservation and cohort-level waits.
//!
//! Lifecycle: `Active -> Frozen -> Building -> Published -> Released`.
//!
//! Invariants:
//! - `0 <= released_epoch <= published_epoch <= frozen_epoch`, and `entries`
//!   holds epochs `published_epoch + 1 ..= frozen_epoch` oldest first.
//! - Non-checkpoint freezes require `entries.len() + reserved < max_frozen`;
//!   a checkpoint holding [`SlotGuard`] consumes its reservation on freeze.
//! - Every entry into `Frozen` (`freeze` or unpublished [`FlushClaim::drop`])
//!   wakes `work_cv`; publication wakes `work_cv` if another entry waits.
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
    tables: Box<[Option<Arc<FrozenMemtable>>]>,
    pub(super) accepted: BTreeMap<u32, usize>,
    pub(super) charged: usize,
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
    frozen_charged: usize,
    frozen_epoch: u64,
    timing_rotations: u64,
    published_epoch: u64,
    in_release: Vec<u64>,
    released_epoch: u64,
    checkpoint_reserved: bool,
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
    frozen_charged: AtomicUsize,
    max_frozen: usize,
    state: PaddedState,
    work_cv: Condvar,
    room_cv: Condvar,
    released_cv: Condvar,
    #[cfg(test)]
    pub(super) waits: AtomicUsize,
}

impl CohortQueue {
    pub(super) fn new(max_frozen: usize) -> Self {
        Self {
            has_frozen: AtomicBool::new(false),
            frozen_charged: AtomicUsize::new(0),
            max_frozen,
            state: PaddedState::default(),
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
        self.frozen_charged
            .store(s.frozen_charged, Ordering::Release);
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
    pub(super) fn frozen_charged(&self) -> usize {
        self.frozen_charged.load(Ordering::Acquire)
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
    pub(super) fn has_room(&self) -> bool {
        let s = self.lock();
        s.entries.len() + usize::from(s.checkpoint_reserved) < self.max_frozen
    }
    pub(super) fn failure(&self) -> Option<BackgroundError> {
        self.lock().failure.clone()
    }
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn counts(&self) -> (u64, u64) {
        let s = self.lock();
        (s.frozen_epoch, s.timing_rotations)
    }

    /// If at `max_frozen` cohorts, ensures `slot` holds a checkpoint
    /// reservation and returns `true`.
    pub(super) fn reserve_if_at_limit<'a>(&'a self, slot: &mut Option<SlotGuard<'a>>) -> bool {
        let mut s = self.lock();
        if s.entries.len() < self.max_frozen {
            return false;
        }
        if slot.is_none() {
            debug_assert!(!s.checkpoint_reserved);
            s.checkpoint_reserved = true;
            *slot = Some(SlotGuard(Some(self)));
        }
        true
    }

    /// Freezes tables into a new cohort, consuming any checkpoint `slot`. When
    /// `claim_now` is true and the queue is empty, claims it immediately in
    /// `Building`; otherwise wakes the flush worker if oldest is `Frozen`.
    pub(super) fn freeze(
        &self,
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
        timing: bool,
        mut slot: Option<SlotGuard<'_>>,
        claim_now: bool,
    ) -> (u64, Option<FlushClaim<'_>>) {
        let charged = tables
            .iter()
            .flatten()
            .fold(0usize, |sum, t| sum.saturating_add(t.memory().charged));
        let mut s = self.lock();
        if let Some(guard) = slot.as_mut() {
            debug_assert!(s.checkpoint_reserved);
            s.checkpoint_reserved = false;
            guard.0 = None;
        }
        s.frozen_epoch += 1;
        s.timing_rotations += u64::from(timing);
        let epoch = s.frozen_epoch;
        s.frozen_charged = s.frozen_charged.saturating_add(charged);
        let cohort = Arc::new(Cohort {
            epoch,
            tables,
            accepted,
            charged,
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

    /// Waits for room or `seen` epoch advance; returns `false` if the worker
    /// failed with a frozen cohort still queued.
    pub(super) fn wait_room(&self, seen: Option<u64>) -> bool {
        self.wait_while(&self.room_cv, true, |s| {
            let room = s.entries.len() + usize::from(s.checkpoint_reserved) < self.max_frozen;
            if seen.is_some_and(|e| s.frozen_epoch != e) || room {
                Some(true)
            } else {
                (s.failure.is_some() && !s.entries.is_empty()).then_some(false)
            }
        })
    }

    /// Waits until every cohort `<= target` is published and its tables drop;
    /// returns `false` only if an unpublished cohort remains after worker panic.
    pub(super) fn wait_released(&self, target: u64) -> bool {
        self.wait_while(&self.released_cv, true, |s| {
            if s.released_epoch >= target {
                Some(true)
            } else {
                (s.published_epoch < target && s.failure.is_some()).then_some(false)
            }
        })
    }

    /// Returns `(frozen_charged, frozen_epoch, pending_cohort)` where
    /// `pending_cohort` is the oldest queued cohort or an unreleased published one.
    pub(super) fn admission_state(&self) -> (usize, u64, Option<u64>) {
        let s = self.lock();
        let pending = s
            .entries
            .front()
            .map(|(c, _)| c.epoch)
            .or_else(|| (!s.in_release.is_empty()).then_some(s.published_epoch));
        (s.frozen_charged, s.frozen_epoch, pending)
    }

    pub(super) fn stop(&self) {
        self.lock().stop = true;
        self.work_cv.notify_all();
    }
    pub(super) fn mark_failed(&self, error: BackgroundError) {
        self.lock().failure = Some(error);
        self.room_cv.notify_all();
        self.released_cv.notify_all();
    }
    #[cfg(test)]
    pub(super) fn pause_worker(&self) -> WorkerPause<'_> {
        self.lock().worker_paused = true;
        WorkerPause(self)
    }
}

/// Reserves one frozen cohort slot for a checkpoint; cleared on freeze or drop.
pub(super) struct SlotGuard<'a>(Option<&'a CohortQueue>);
impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if let Some(queue) = self.0.take() {
            queue.lock().checkpoint_reserved = false;
            queue.room_cv.notify_all();
        }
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
            s.frozen_charged = s.frozen_charged.saturating_sub(cohort.charged);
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
    use std::sync::mpsc;
    use std::time::Duration;

    fn empty_cohort(q: &CohortQueue, slot: Option<SlotGuard<'_>>) -> u64 {
        q.freeze(Box::new([]), BTreeMap::new(), false, slot, false)
            .0
    }

    #[test]
    fn abandoned_claim_requeues_cohort_and_wakes_worker() {
        let q = CohortQueue::new(1);
        assert_eq!(empty_cohort(&q, None), 1);
        let claim = q.claim(u64::MAX, false).expect("oldest frozen");
        assert!(q.claim(u64::MAX, false).is_none());
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let q_ref = &q;
            scope.spawn(move || {
                tx.send(q_ref.wait_for_frozen()).unwrap();
            });
            drop(claim);
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
        });
        assert!(q.claim(u64::MAX, false).is_some());
    }

    #[test]
    fn slot_guard_blocks_room_until_consumed_or_dropped() {
        let q = CohortQueue::new(1);
        let e1 = empty_cohort(&q, None);
        let mut slot = None;
        assert!(q.reserve_if_at_limit(&mut slot));
        assert!(slot.is_some());
        let (_cohort, release) = q.claim(e1, false).unwrap().publish();
        drop(release);
        // Queue is empty, yet the reserved checkpoint slot keeps `has_room()` false.
        assert!(!q.has_room());
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let q_ref = &q;
            scope.spawn(move || {
                tx.send(q_ref.wait_room(None)).unwrap();
            });
            crate::test_support::wait_until(|| q.waits.load(Ordering::SeqCst) == 1);
            assert!(rx.try_recv().is_err());
            drop(slot);
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
        });
        assert!(q.has_room());
    }

    #[test]
    fn wait_released_waits_for_published_tables_even_after_worker_failure() {
        let q = CohortQueue::new(2);
        let e1 = empty_cohort(&q, None);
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
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
        });
    }

    #[test]
    fn out_of_order_releases_advance_watermark_monotonically() {
        let q = CohortQueue::new(2);
        let e1 = empty_cohort(&q, None);
        let e2 = empty_cohort(&q, None);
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
            assert!(rx.recv_timeout(Duration::from_secs(2)).unwrap());
        });
    }
}
