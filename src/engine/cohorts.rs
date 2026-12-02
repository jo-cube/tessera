//! Single owner of frozen cohorts, flush scheduling state, checkpoint slot
//! reservation and cohort-level waits.
//!
//! Cohort lifecycle:
//! `Active (in partitions) -> Frozen -> Building -> Published -> Released`.
//!
//! Invariants:
//! - `0 <= released_epoch <= published_epoch <= frozen_epoch`, and `entries`
//!   holds exactly epochs `published_epoch + 1 ..= frozen_epoch` oldest first.
//! - Non-checkpoint freezes require `entries.len() + reserved < max_frozen`;
//!   a checkpoint holding a [`SlotGuard`] consumes its reservation atomically
//!   on freeze.
//! - Every entry into `Frozen` (`freeze` or unpublished [`FlushClaim::drop`])
//!   notifies `work_cv`; publication notifies `work_cv` if another entry waits.
//! - Publication pops `entries.front()` (`epoch == published_epoch + 1`) under
//!   `shared.write()` after installing runs and bumping `dir_version`.
//! - `in_release` and `released_epoch` track table drops via [`ReleaseGuard`]
//!   independently of flush worker health.

use super::*;
use std::collections::VecDeque;
use std::sync::Condvar;

/// One frozen cohort of memtables across all partitions.
///
/// Immutable once frozen; shared by [`CohortQueue`], [`FlushJob`], and
/// per-reader cohort caches without cloning the inner table `Arc`s.
pub(super) struct Cohort {
    pub(super) epoch: u64,
    tables: Box<[Option<Arc<FrozenMemtable>>]>,
    pub(super) accepted: BTreeMap<u32, usize>,
    pub(super) charged: usize,
    pub(super) timing: bool,
}

impl Cohort {
    pub(super) fn new(
        tables: Box<[Option<Arc<FrozenMemtable>>]>,
        accepted: BTreeMap<u32, usize>,
        timing: bool,
    ) -> Self {
        let charged = tables.iter().flatten().fold(0usize, |sum, table| {
            sum.saturating_add(table.memory().charged)
        });
        Self {
            epoch: 0,
            tables,
            accepted,
            charged,
            timing,
        }
    }

    pub(super) fn table(&self, partition: usize) -> Option<&Arc<FrozenMemtable>> {
        self.tables[partition].as_ref()
    }

    pub(super) fn tables(&self) -> impl Iterator<Item = &Arc<FrozenMemtable>> {
        self.tables.iter().flatten()
    }

    pub(super) fn table_count(&self) -> usize {
        self.tables.iter().filter(|slot| slot.is_some()).count()
    }

    pub(super) fn records(&self) -> usize {
        self.tables().map(|table| table.len()).sum()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntryState {
    Frozen,
    Building,
}

struct Entry {
    cohort: Arc<Cohort>,
    state: EntryState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RoomWait {
    Ready,
    WorkerFailed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReleaseWait {
    Released,
    WorkerFailed,
}

#[derive(Clone, Copy)]
pub(super) struct AdmissionSnapshot {
    pub(super) frozen_charged: usize,
    pub(super) oldest_frozen_epoch: Option<u64>,
    pub(super) pending_release_epoch: Option<u64>,
}

/// Padded so reader-side atomic loads of `visible_version` share no cache line
/// with `CohortQueue`'s mutex or condvars.
#[repr(align(128))]
struct VisibleAtomics {
    /// `(visible_seq << 1) | u64::from(!entries.is_empty())`.
    visible_version: AtomicU64,
    /// Mirrors `QueueState::frozen_charged` for lock-free admission checks.
    frozen_charged: AtomicUsize,
}

struct QueueState {
    entries: VecDeque<Entry>,
    visible: Arc<[Arc<Cohort>]>,
    visible_seq: u64,
    frozen_charged: usize,
    frozen_epoch: u64,
    timing_rotations: u64,
    published_epoch: u64,
    /// Published cohorts whose tables are still being dropped, ascending.
    in_release: Vec<u64>,
    released_epoch: u64,
    checkpoint_reserved: bool,
    stop: bool,
    failure: Option<BackgroundError>,
    #[cfg(test)]
    worker_paused: bool,
}

impl QueueState {
    fn occupied(&self) -> usize {
        self.entries.len() + usize::from(self.checkpoint_reserved)
    }

    fn has_room(&self, max_frozen: usize) -> bool {
        self.occupied() < max_frozen
    }
}

/// Aligned so that queue locking and notifications share no cache line with
/// read-only engine settings.
#[repr(align(128))]
pub(super) struct CohortQueue {
    atomics: VisibleAtomics,
    max_frozen: usize,
    state: Mutex<QueueState>,
    work_cv: Condvar,
    room_cv: Condvar,
    released_cv: Condvar,
}

impl CohortQueue {
    pub(super) fn new(max_frozen: usize) -> Self {
        Self {
            atomics: VisibleAtomics {
                visible_version: AtomicU64::new(0),
                frozen_charged: AtomicUsize::new(0),
            },
            max_frozen,
            state: Mutex::new(QueueState {
                entries: VecDeque::new(),
                visible: Arc::from([]),
                visible_seq: 0,
                frozen_charged: 0,
                frozen_epoch: 0,
                timing_rotations: 0,
                published_epoch: 0,
                in_release: Vec::new(),
                released_epoch: 0,
                checkpoint_reserved: false,
                stop: false,
                failure: None,
                #[cfg(test)]
                worker_paused: false,
            }),
            work_cv: Condvar::new(),
            room_cv: Condvar::new(),
            released_cv: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, QueueState> {
        super::shared_writes::note(super::Scope::Global, 1);
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn sync_visible(&self, state: &mut QueueState) {
        state.visible = state
            .entries
            .iter()
            .map(|entry| Arc::clone(&entry.cohort))
            .collect::<Vec<_>>()
            .into();
        state.visible_seq += 1;
        let version = (state.visible_seq << 1) | u64::from(!state.entries.is_empty());
        self.atomics
            .frozen_charged
            .store(state.frozen_charged, Ordering::Release);
        self.atomics
            .visible_version
            .store(version, Ordering::Release);
        debug_assert!(state.released_epoch <= state.published_epoch);
        debug_assert!(state.published_epoch <= state.frozen_epoch);
        debug_assert_eq!(
            state.entries.len() as u64,
            state.frozen_epoch - state.published_epoch
        );
    }

    /// Packed `(seq << 1) | has_frozen` version for lock-free reader checks.
    pub(super) fn visible_version(&self) -> u64 {
        self.atomics.visible_version.load(Ordering::Acquire)
    }

    pub(super) fn has_frozen(&self) -> bool {
        self.visible_version() & 1 != 0
    }

    pub(super) fn frozen_charged(&self) -> usize {
        self.atomics.frozen_charged.load(Ordering::Acquire)
    }

    /// Current visible cohorts (oldest first) and their version.
    pub(super) fn visible_with_version(&self) -> (u64, Arc<[Arc<Cohort>]>) {
        let state = self.lock();
        let version = (state.visible_seq << 1) | u64::from(!state.entries.is_empty());
        (version, Arc::clone(&state.visible))
    }

    /// Current visible cohorts (oldest first); avoids locking when empty.
    pub(super) fn visible_snapshot(&self) -> Arc<[Arc<Cohort>]> {
        if !self.has_frozen() {
            return Arc::from([]);
        }
        Arc::clone(&self.lock().visible)
    }

    pub(super) fn current_epoch(&self) -> u64 {
        self.lock().frozen_epoch
    }

    pub(super) fn published_epoch(&self) -> u64 {
        self.lock().published_epoch
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn counts(&self) -> (u64, u64) {
        let state = self.lock();
        (state.frozen_epoch, state.timing_rotations)
    }

    #[cfg(test)]
    pub(super) fn frozen_count(&self) -> usize {
        self.lock().entries.len()
    }

    pub(super) fn has_room(&self) -> bool {
        self.lock().has_room(self.max_frozen)
    }

    /// Whether the queue is at `max_frozen` cohorts (ignoring the caller's own
    /// checkpoint reservation).
    pub(super) fn at_limit(&self) -> bool {
        self.lock().entries.len() >= self.max_frozen
    }

    /// Reserves one frozen slot for a checkpoint at the frozen limit.
    pub(super) fn reserve_slot(&self) -> SlotGuard<'_> {
        let mut state = self.lock();
        debug_assert!(!state.checkpoint_reserved);
        state.checkpoint_reserved = true;
        SlotGuard {
            queue: self,
            active: true,
        }
    }

    /// Appends a newly frozen cohort, consuming any checkpoint `slot`
    /// atomically, and always wakes the flush worker.
    pub(super) fn freeze(&self, mut cohort: Cohort, mut slot: Option<SlotGuard<'_>>) -> u64 {
        let mut state = self.lock();
        if let Some(guard) = slot.as_mut() {
            debug_assert!(state.checkpoint_reserved);
            state.checkpoint_reserved = false;
            guard.disarm();
        }
        state.frozen_epoch += 1;
        if cohort.timing {
            state.timing_rotations += 1;
        }
        let epoch = state.frozen_epoch;
        cohort.epoch = epoch;
        state.frozen_charged = state.frozen_charged.saturating_add(cohort.charged);
        state.entries.push_back(Entry {
            cohort: Arc::new(cohort),
            state: EntryState::Frozen,
        });
        self.sync_visible(&mut state);
        drop(state);
        self.work_cv.notify_one();
        self.room_cv.notify_all();
        epoch
    }

    /// Blocks the flush worker until the oldest cohort is `Frozen` (and not
    /// paused in tests) or stop is requested. Returns `false` when stopping.
    pub(super) fn wait_for_frozen(&self) -> bool {
        let mut state = self.lock();
        loop {
            if state.stop {
                return false;
            }
            let ready = state
                .entries
                .front()
                .is_some_and(|entry| entry.state == EntryState::Frozen);
            #[cfg(test)]
            let ready = ready && !state.worker_paused;
            if ready {
                return true;
            }
            state = self
                .work_cv
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Claims the oldest `Frozen` cohort for the background flush worker.
    pub(super) fn claim_for_worker(&self) -> Option<FlushClaim<'_>> {
        let mut state = self.lock();
        #[cfg(test)]
        if state.worker_paused {
            return None;
        }
        Self::claim_front(self, &mut state, u64::MAX)
    }

    /// Claims the oldest `Frozen` cohort for a synchronous flush caller.
    pub(super) fn claim_oldest(&self) -> Option<FlushClaim<'_>> {
        self.claim_oldest_up_to(u64::MAX)
    }

    /// Claims the oldest `Frozen` cohort if its epoch is at most `max_epoch`.
    pub(super) fn claim_oldest_up_to(&self, max_epoch: u64) -> Option<FlushClaim<'_>> {
        let mut state = self.lock();
        Self::claim_front(self, &mut state, max_epoch)
    }

    fn claim_front<'a>(
        queue: &'a CohortQueue,
        state: &mut QueueState,
        max_epoch: u64,
    ) -> Option<FlushClaim<'a>> {
        let front = state.entries.front_mut()?;
        if front.cohort.epoch > max_epoch || front.state != EntryState::Frozen {
            return None;
        }
        front.state = EntryState::Building;
        Some(FlushClaim {
            queue,
            cohort: Some(Arc::clone(&front.cohort)),
        })
    }

    /// Waits until frozen room opens, `seen` epoch advances, or the flush
    /// worker has failed with a frozen cohort still queued.
    pub(super) fn wait_room(
        &self,
        seen: Option<u64>,
        #[cfg(test)] waits: &AtomicUsize,
    ) -> RoomWait {
        let mut state = self.lock();
        #[cfg(test)]
        let mut counted = false;
        loop {
            if seen.is_some_and(|epoch| state.frozen_epoch != epoch) {
                return RoomWait::Ready;
            }
            if state.has_room(self.max_frozen) {
                return RoomWait::Ready;
            }
            if state.failure.is_some() && !state.entries.is_empty() {
                return RoomWait::WorkerFailed;
            }
            #[cfg(test)]
            if !counted {
                counted = true;
                waits.fetch_add(1, Ordering::SeqCst);
            }
            state = self
                .room_cv
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Waits until every cohort `<= target` is published and its tables have
    /// been dropped. Returns [`ReleaseWait::WorkerFailed`] only if an
    /// unpublished cohort `<= target` remains after a flush worker panic;
    /// already-published cohorts still wait for their [`ReleaseGuard`] drops.
    pub(super) fn wait_released(
        &self,
        target: u64,
        #[cfg(test)] waits: &AtomicUsize,
    ) -> ReleaseWait {
        let mut state = self.lock();
        #[cfg(test)]
        let mut counted = false;
        loop {
            if state.released_epoch >= target {
                return ReleaseWait::Released;
            }
            if state.published_epoch < target && state.failure.is_some() {
                return ReleaseWait::WorkerFailed;
            }
            #[cfg(test)]
            if !counted {
                counted = true;
                waits.fetch_add(1, Ordering::SeqCst);
            }
            state = self
                .released_cv
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Consistent snapshot of cohort state for admission decisions.
    pub(super) fn admission_snapshot(&self) -> AdmissionSnapshot {
        let state = self.lock();
        let oldest_frozen_epoch = state.entries.front().map(|entry| entry.cohort.epoch);
        let pending_release_epoch = (!state.in_release.is_empty()).then_some(state.published_epoch);
        AdmissionSnapshot {
            frozen_charged: state.frozen_charged,
            oldest_frozen_epoch,
            pending_release_epoch,
        }
    }

    /// Aggregated frozen memtable usage and table count for engine stats.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn frozen_stats(&self) -> (Option<MemoryUsage>, usize) {
        let state = self.lock();
        let mut tables = 0usize;
        let usage = state
            .entries
            .iter()
            .flat_map(|entry| entry.cohort.tables())
            .map(|table| {
                tables += 1;
                table.memory()
            })
            .reduce(|sum, table| MemoryUsage {
                payload: sum.payload + table.payload,
                arena_bytes: sum.arena_bytes + table.arena_bytes,
                charged: sum.charged + table.charged,
                pinned: sum.pinned + table.pinned,
                budget: sum.budget + table.budget,
            });
        (usage, tables)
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

    pub(super) fn failure(&self) -> Option<BackgroundError> {
        self.lock().failure.clone()
    }

    #[cfg(test)]
    pub(super) fn pause_worker(&self) -> WorkerPause<'_> {
        self.lock().worker_paused = true;
        WorkerPause(self)
    }
}

/// Reserves one frozen cohort slot for a checkpoint at the frozen limit.
///
/// Consumed atomically by [`CohortQueue::freeze`] or released on drop, waking
/// writers waiting for frozen room.
pub(super) struct SlotGuard<'a> {
    queue: &'a CohortQueue,
    active: bool,
}

impl SlotGuard<'_> {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let mut state = self.queue.lock();
        state.checkpoint_reserved = false;
        drop(state);
        self.queue.room_cv.notify_all();
    }
}

/// Ownership of the oldest cohort while its flush runs are built.
///
/// Dropping it without calling [`Self::publish`] transitions the cohort from
/// `Building` back to `Frozen` and wakes the flush worker.
pub(super) struct FlushClaim<'a> {
    queue: &'a CohortQueue,
    cohort: Option<Arc<Cohort>>,
}

impl<'a> FlushClaim<'a> {
    pub(super) fn cohort(&self) -> &Arc<Cohort> {
        self.cohort
            .as_ref()
            .expect("claim holds cohort until publish or drop")
    }

    /// Transitions `Building -> Published`, removing the cohort from visible
    /// cohorts and waking room waiters. Must be called under `shared.write()`
    /// after installing runs and bumping `dir_version`.
    pub(super) fn publish(mut self) -> (Arc<Cohort>, ReleaseGuard<'a>) {
        let cohort = self.cohort.take().expect("published once");
        let epoch = cohort.epoch;
        let wake_work = {
            let mut state = self.queue.lock();
            let front = state.entries.pop_front().expect("claimed cohort is oldest");
            debug_assert!(Arc::ptr_eq(&front.cohort, &cohort));
            debug_assert_eq!(front.state, EntryState::Building);
            assert_eq!(
                epoch,
                state.published_epoch + 1,
                "cohorts publish strictly oldest first"
            );
            state.published_epoch = epoch;
            state.in_release.push(epoch);
            state.frozen_charged = state.frozen_charged.saturating_sub(cohort.charged);
            self.queue.sync_visible(&mut state);
            state
                .entries
                .front()
                .is_some_and(|entry| entry.state == EntryState::Frozen)
        };
        self.queue.room_cv.notify_all();
        if wake_work {
            self.queue.work_cv.notify_one();
        }
        (
            cohort,
            ReleaseGuard {
                queue: self.queue,
                epoch,
            },
        )
    }
}

impl Drop for FlushClaim<'_> {
    fn drop(&mut self) {
        let Some(cohort) = self.cohort.take() else {
            return;
        };
        let mut state = self.queue.lock();
        if let Some(entry) = state
            .entries
            .iter_mut()
            .find(|entry| Arc::ptr_eq(&entry.cohort, &cohort))
        {
            debug_assert_eq!(entry.state, EntryState::Building);
            entry.state = EntryState::Frozen;
        }
        drop(state);
        self.queue.work_cv.notify_all();
    }
}

/// Marks a published cohort `Released` once its tables have been dropped.
pub(super) struct ReleaseGuard<'a> {
    queue: &'a CohortQueue,
    epoch: u64,
}

impl Drop for ReleaseGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.queue.lock();
        if let Some(pos) = state.in_release.iter().position(|&e| e == self.epoch) {
            state.in_release.remove(pos);
        }
        state.released_epoch = state
            .in_release
            .first()
            .map_or(state.published_epoch, |&first| first - 1);
        drop(state);
        self.queue.released_cv.notify_all();
    }
}

#[cfg(test)]
pub(super) struct WorkerPause<'a>(&'a CohortQueue);

#[cfg(test)]
impl Drop for WorkerPause<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.worker_paused = false;
        drop(state);
        self.0.work_cv.notify_all();
    }
}
