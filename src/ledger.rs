//! The engine's memory ledger: one total, kept per account. Each holder
//! carries a [`Charge`] that gives its bytes back when dropped, so nothing is
//! counted twice and nothing outlives its holder. Totals are read without a
//! lock. Writers that wait for memory wait in one place, [`Ledger::wait`],
//! and a returned charge wakes them.
//!
//! Pool slack is read from partitioned counters: changing used bytes shares
//! no cache line with writers in other partitions. Memtable families carry
//! their credit through rotation and the last snapshot's drop.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};
use std::time::Duration;

/// What a charge pays for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Account {
    /// Real output of builders in flight.
    BuildOutput,
    /// Estimated workspace of builds in flight, training included.
    BuildWorkspace,
    /// Dictionaries, with their prepared compression and decompression tables.
    Dictionaries,
    /// The record cache's entries and remembered misses.
    Cache,
    /// Chunks kept in the pool's free reserve.
    PoolReserve,
    /// Checked-out chunk capacity beyond its logically charged used bytes.
    PoolSlack,
    /// Immutable run backing, including metadata.
    Runs,
    /// Run backing removed from the live catalog but still referenced.
    Retained,
    /// Immutable directory pages, shared by catalog versions.
    Directory,
    /// Retained Rust buffer capacity in thread-local reader slots.
    Readers,
    /// Active credit and visible frozen tables, including pinned history.
    Memtables,
}

impl Account {
    const COUNT: usize = 11;
}

/// One account's total, on a cache line of its own.
#[repr(align(128))]
#[derive(Default, Debug)]
struct Held(AtomicUsize);

/// Writer admission state, computed from ledger totals at grant time rather
/// than stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriterState {
    /// Below the writer ceiling (`used < ceiling`).
    Open,
    /// At or above the ceiling with memory that can still be freed.
    Full,
    /// At or above the ceiling with nothing reclaimable.
    Refused,
}

/// Priority order for background build admission: lower discriminant wins.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum BuildClass {
    /// Frees writer memory; its first slice always has reserved room.
    Flush = 0,
    /// Compaction pieces reclaiming memory under pressure.
    Reclaim = 1,
    /// Ordinary compaction pieces.
    Piece = 2,
    /// Dictionary training, in its own single-slot lane outside the
    /// parallelism bound.
    Training = 3,
}

impl BuildClass {
    const COUNT: usize = 4;
}

/// Queue and accounting for background build admission.
#[derive(Debug)]
struct Admission {
    /// Engine-wide bound on parallel build workspace (`B`).
    bound: usize,
    /// Reserved room for one flush slice (`r_flush`), never taken by pieces.
    flush_reserve: usize,
    /// Optional engine memory limit (`L`), for the ledger ceiling check.
    limit: Option<usize>,
    /// Ceiling for optional training (`W - W / 10`), leaving writers headroom
    /// below the writer ceiling so training never pushes writers into `Full`
    /// on its own.
    training_ceiling: Option<usize>,
    /// Workspace currently charged to the parallelism lane (`Flush`, `Reclaim`, `Piece`).
    parallel_charged: usize,
    /// Whether a `Training` job currently holds the single training lane.
    training_active: bool,
    /// Next sequence number for FIFO ordering within each priority class.
    next_ticket: u64,
    /// Waiting blocking callers per class, in FIFO order.
    waiters: [VecDeque<u64>; BuildClass::COUNT],
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            bound: usize::MAX,
            flush_reserve: 0,
            limit: None,
            training_ceiling: None,
            parallel_charged: 0,
            training_active: false,
            next_ticket: 0,
            waiters: std::array::from_fn(|_| VecDeque::new()),
        }
    }
}

impl Admission {
    fn can_admit(
        &self,
        class: BuildClass,
        workspace: usize,
        ticket: Option<u64>,
        used: usize,
    ) -> bool {
        let rank = class as usize;
        // No overtaking: any higher-priority waiter blocks lower classes.
        if self.waiters[..rank].iter().any(|q| !q.is_empty()) {
            return false;
        }
        // Same-class FIFO: non-blocking callers cannot overtake queued waiters;
        // queued waiters run oldest-first.
        match ticket {
            None => {
                if !self.waiters[rank].is_empty() {
                    return false;
                }
            }
            Some(t) => {
                if self.waiters[rank].front() != Some(&t) {
                    return false;
                }
            }
        }
        // Training has its own single-slot lane outside the parallelism bound.
        if class == BuildClass::Training {
            if self.training_active {
                return false;
            }
            return self
                .training_ceiling
                .is_none_or(|ceiling| used.saturating_add(workspace) <= ceiling);
        }
        // Progress: when nothing else is charged in the parallelism lane, the
        // oldest highest-priority waiter runs, however large.
        if self.parallel_charged == 0 {
            return true;
        }
        // Parallelism bound: pieces never take the last flush slice's room.
        let cap = match class {
            BuildClass::Flush => self.bound,
            BuildClass::Reclaim | BuildClass::Piece => {
                self.bound.saturating_sub(self.flush_reserve)
            }
            BuildClass::Training => unreachable!(),
        };
        if self.parallel_charged.saturating_add(workspace) > cap {
            return false;
        }
        // Ledger ceiling: with a limit, stay within `L` when not alone.
        self.limit
            .is_none_or(|limit| used.saturating_add(workspace) <= limit)
    }

    fn claim(&mut self, class: BuildClass, workspace: usize) {
        if class == BuildClass::Training {
            self.training_active = true;
        } else {
            self.parallel_charged = self.parallel_charged.saturating_add(workspace);
        }
    }

    fn release(&mut self, class: BuildClass, workspace: usize) {
        if class == BuildClass::Training {
            self.training_active = false;
        } else {
            self.parallel_charged = self.parallel_charged.saturating_sub(workspace);
        }
    }

    fn has_waiters(&self) -> bool {
        self.waiters.iter().any(|q| !q.is_empty())
    }
}

/// Charged bytes per account, background admission, and the one wait for
/// charges to be returned.
#[derive(Default, Debug)]
pub(crate) struct Ledger {
    held: [Held; Account::COUNT],
    /// Shares counters, not the pool itself, so chunks can outlive the pool
    /// without a cycle or losing their final-drop accounting.
    pool_slots: OnceLock<Arc<[crate::chunk::UsageSlot]>>,
    /// Threads inside [`Ledger::wait`]; a returned charge notifies only
    /// while it is not zero.
    waiting: AtomicUsize,
    /// Number of times [`Ledger::wait`] parked on `freed`.
    #[cfg(test)]
    waits: AtomicUsize,
    /// Highest [`Ledger::within_shares`] seen after any charge grew.
    #[cfg(test)]
    peak: AtomicUsize,
    /// Background share `B`, for [`Ledger::take_peak`].
    #[cfg(test)]
    background_share: AtomicUsize,
    /// Writer admission ceiling (`W = L - B - D`), or `usize::MAX` without a
    /// limit.
    writer_ceiling: AtomicUsize,
    /// Engine-wide delete reserve (`D = min(memtable_size / 8, L / 16)`), used only above `W`.
    delete_reserve: AtomicUsize,
    /// Ingestions holding an [`IngestCharge`].
    ingests: AtomicUsize,
    room: Mutex<()>,
    freed: Condvar,
    background: Mutex<Admission>,
}

impl Ledger {
    pub(crate) fn new() -> Arc<Self> {
        let ledger = Self {
            writer_ceiling: AtomicUsize::new(usize::MAX),
            ..Self::default()
        };
        Arc::new(ledger)
    }

    pub(crate) fn track_pool(&self, slots: Arc<[crate::chunk::UsageSlot]>) {
        self.pool_slots.set(slots).expect("one pool per ledger");
    }

    pub(crate) fn return_chunk(&self, slot: usize, used: usize) {
        self.pool_slots.get().expect("pool is registered")[slot].returned(used);
    }

    fn pool_slack(&self) -> usize {
        self.pool_slots.get().map_or(0, |slots| {
            slots
                .iter()
                .fold(0usize, |sum, slot| sum.saturating_add(slot.slack()))
        })
    }

    /// Charges `bytes` to `account` until the returned charge drops.
    pub(crate) fn charge(self: &Arc<Self>, account: Account, bytes: usize) -> Charge {
        self.grow(account as usize, bytes);
        Charge {
            ledger: Arc::clone(self),
            account: AtomicUsize::new(account as usize),
            bytes,
        }
    }

    /// Charges an ingestion's build workspace and key scratch, returned when
    /// it publishes or fails.
    pub(crate) fn charge_ingest(self: &Arc<Self>, bytes: usize) -> IngestCharge {
        self.ingests.fetch_add(1, SeqCst);
        IngestCharge(self.charge(Account::BuildWorkspace, bytes))
    }

    /// Ingestions holding a charge, whose end returns writer memory.
    pub(crate) fn ingests(&self) -> usize {
        self.ingests.load(SeqCst)
    }

    /// Configures the engine-wide background and writer admission parameters.
    pub(crate) fn configure_limits(
        &self,
        bound: usize,
        flush_reserve: usize,
        limit: Option<usize>,
        delete_reserve: usize,
    ) {
        let (writer_ceiling, delete_reserve, training_ceiling) = match limit {
            Some(limit) => {
                // Background builds fit in `B` and deletes in `D` above `W`,
                // so the total charge stays within `L`.
                let writer_ceiling = limit.saturating_sub(bound).saturating_sub(delete_reserve);
                let training_ceiling = writer_ceiling.saturating_sub(writer_ceiling / 10);
                (writer_ceiling, delete_reserve, Some(training_ceiling))
            }
            None => (usize::MAX, 0, None),
        };
        self.writer_ceiling.store(writer_ceiling, SeqCst);
        self.delete_reserve.store(delete_reserve, SeqCst);
        #[cfg(test)]
        self.background_share.store(bound, SeqCst);
        let mut admission = self
            .background
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        admission.bound = bound;
        admission.flush_reserve = flush_reserve;
        admission.limit = limit;
        admission.training_ceiling = training_ceiling;
    }

    /// Writer ceiling `W` and engine-wide delete reserve `D`.
    pub(crate) fn writer_limits(&self) -> (usize, usize) {
        (
            self.writer_ceiling.load(SeqCst),
            self.delete_reserve.load(SeqCst),
        )
    }

    /// Whether `bytes` more fit at or below the writer ceiling `W`, counting
    /// the free pool reserve as free as writers do. Caches admit an entry
    /// only then, so they never hold memory that writers need. Without a
    /// limit this reads one atomic; with one, every account once.
    pub(crate) fn has_cache_room(&self, bytes: usize) -> bool {
        let ceiling = self.writer_ceiling.load(SeqCst);
        if ceiling == usize::MAX {
            return true;
        }
        let totals = self.totals();
        let held = totals
            .used()
            .saturating_sub(totals.held(Account::PoolReserve));
        held.saturating_add(bytes) <= ceiling
    }

    /// Ceiling for optional dictionary training (`W - W / 10`), or `None`
    /// without a memory limit.
    pub(crate) fn training_ceiling(&self) -> Option<usize> {
        self.background
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .training_ceiling
    }

    /// Pure writer state computed from accounted usage, the applicable
    /// ceiling (`W`, or `W + D` for a qualifying delete), and whether any
    /// memory can still be reclaimed.
    pub(crate) fn writer_state(used: usize, ceiling: usize, reclaimable: bool) -> WriterState {
        if used < ceiling {
            WriterState::Open
        } else if reclaimable {
            WriterState::Full
        } else {
            WriterState::Refused
        }
    }

    /// Number of times [`Ledger::wait`] has parked on `freed`.
    #[cfg(test)]
    pub(crate) fn wait_count(&self) -> usize {
        self.waits.load(SeqCst)
    }

    /// Highest [`Ledger::within_shares`] seen after any charge grew, and
    /// resets it to the current value.
    #[cfg(test)]
    pub(crate) fn take_peak(&self) -> usize {
        self.peak.swap(self.within_shares(), SeqCst)
    }

    /// The engine-wide bound on parallel build workspace (`B`).
    #[cfg(test)]
    pub(crate) fn workspace_bound(&self) -> usize {
        self.background
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .bound
    }

    /// The parallelism bound available to compaction pieces (`B - r_flush`).
    pub(crate) fn piece_bound(&self) -> usize {
        let admission = self
            .background
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        admission.bound.saturating_sub(admission.flush_reserve)
    }

    /// Workspace currently charged in the parallelism lane (`Flush`, `Reclaim`,
    /// `Piece`), excluding training's separate lane and direct charges such as
    /// ingest key scratch.
    pub(crate) fn parallel_workspace(&self) -> usize {
        self.background
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .parallel_charged
    }

    /// Number of threads currently queued in background admission for `class`.
    #[cfg(test)]
    pub(crate) fn background_waiters(&self, class: BuildClass) -> usize {
        self.background
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .waiters[class as usize]
            .len()
    }

    /// Admits a background build without waiting if the rules allow it now.
    pub(crate) fn try_admit(
        self: &Arc<Self>,
        class: BuildClass,
        workspace: usize,
    ) -> Option<Admitted> {
        let mut admission = self
            .background
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let used = self.totals().used();
        if !admission.can_admit(class, workspace, None, used) {
            return None;
        }
        admission.claim(class, workspace);
        let charge = self.charge(Account::BuildWorkspace, workspace);
        drop(admission);
        Some(Admitted {
            charge,
            class,
            workspace,
            released: false,
        })
    }

    /// Admits a background build, waiting on `freed` until the rules allow it.
    pub(crate) fn admit(self: &Arc<Self>, class: BuildClass, workspace: usize) -> Admitted {
        let ticket = {
            let mut admission = self
                .background
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let used = self.totals().used();
            if admission.can_admit(class, workspace, None, used) {
                admission.claim(class, workspace);
                let charge = self.charge(Account::BuildWorkspace, workspace);
                return Admitted {
                    charge,
                    class,
                    workspace,
                    released: false,
                };
            }
            let ticket = admission.next_ticket;
            admission.next_ticket = ticket.wrapping_add(1);
            admission.waiters[class as usize].push_back(ticket);
            ticket
        };
        let mut guard = WaiterGuard {
            ledger: self,
            class,
            ticket,
            active: true,
        };
        let mut admitted = None;
        let mut more_waiters = false;
        while admitted.is_none() {
            self.wait(
                |ledger| {
                    let mut admission = ledger
                        .background
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    let used = ledger.totals().used();
                    if !admission.can_admit(class, workspace, Some(ticket), used) {
                        return false;
                    }
                    let popped = admission.waiters[class as usize].pop_front();
                    debug_assert_eq!(popped, Some(ticket));
                    admission.claim(class, workspace);
                    let charge = self.charge(Account::BuildWorkspace, workspace);
                    more_waiters = admission.has_waiters();
                    admitted = Some(Admitted {
                        charge,
                        class,
                        workspace,
                        released: false,
                    });
                    true
                },
                None,
                || (),
            );
        }
        guard.active = false;
        if more_waiters {
            self.notify();
        }
        admitted.expect("admitted")
    }

    /// The bytes charged to `account`.
    pub(crate) fn held(&self, account: Account) -> usize {
        if account == Account::PoolSlack {
            return self.pool_slack();
        }
        self.held[account as usize].0.load(SeqCst)
    }

    /// The bytes charged to every account, each read once.
    pub(crate) fn totals(&self) -> Totals {
        let mut totals = self.held.each_ref().map(|held| held.0.load(SeqCst));
        totals[Account::PoolSlack as usize] = self.pool_slack();
        Totals(totals)
    }

    /// The bytes charged to every account.
    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.totals().used()
    }

    /// Waits until a charge is returned or [`Ledger::notify`] is called, or
    /// until `timeout` passes, unless `ready` holds once the wait is
    /// registered. `waiting` starts whatever the wait should hold while it
    /// blocks. Returns early on spurious wakeups: callers recheck.
    pub(crate) fn wait<T>(
        &self,
        ready: impl FnOnce(&Self) -> bool,
        timeout: Option<Duration>,
        waiting: impl FnOnce() -> T,
    ) {
        let room = self.room.lock().unwrap_or_else(PoisonError::into_inner);
        self.waiting.fetch_add(1, SeqCst);
        if !ready(self) {
            #[cfg(test)]
            self.waits.fetch_add(1, SeqCst);
            let _waiting = waiting();
            match timeout {
                Some(timeout) => drop(
                    self.freed
                        .wait_timeout(room, timeout)
                        .unwrap_or_else(PoisonError::into_inner),
                ),
                None => drop(
                    self.freed
                        .wait(room)
                        .unwrap_or_else(PoisonError::into_inner),
                ),
            }
        } else {
            drop(room);
        }
        self.waiting.fetch_sub(1, SeqCst);
    }

    /// Wakes every waiter, for a change that frees memory without returning
    /// a charge, such as a publication.
    pub(crate) fn notify(&self) {
        // Ordered after the caller's change: a waiter either sees it in its
        // `ready` check or is counted here and holds `room` until it waits.
        if self.waiting.load(SeqCst) > 0 {
            drop(self.room.lock().unwrap_or_else(PoisonError::into_inner));
            self.freed.notify_all();
        }
    }

    fn add(&self, account: usize, bytes: usize) {
        let _ = self.held[account]
            .0
            .fetch_update(SeqCst, SeqCst, |held| Some(held.saturating_add(bytes)));
    }

    /// Adds `bytes` to `account` as new charge (not a move between accounts).
    fn grow(&self, account: usize, bytes: usize) {
        self.add(account, bytes);
        #[cfg(test)]
        self.peak.fetch_max(self.within_shares(), SeqCst);
    }

    /// The total charge less the free pool reserve, which writers trim on
    /// demand and which briefly holds a released table's chunks before its
    /// credit returns, and less build charge above the background share.
    #[cfg(test)]
    fn within_shares(&self) -> usize {
        let totals = self.totals();
        let builds = totals.held(Account::BuildOutput) + totals.held(Account::BuildWorkspace);
        totals.used()
            - totals.held(Account::PoolReserve)
            - builds.saturating_sub(self.background_share.load(SeqCst))
    }

    fn sub(&self, account: usize, bytes: usize) {
        let _ = self.held[account]
            .0
            .fetch_update(SeqCst, SeqCst, |held| Some(held.saturating_sub(bytes)));
    }
}

/// One reading of every account of a ledger.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Totals([usize; Account::COUNT]);

impl Totals {
    pub(crate) fn held(&self, account: Account) -> usize {
        self.0[account as usize]
    }

    /// The sum of every account.
    pub(crate) fn used(&self) -> usize {
        self.0.iter().copied().fold(0, usize::saturating_add)
    }
}

/// Bytes charged to one account of a ledger, returned on drop.
///
/// Totals saturate, so a charge as large as an unlimited allowance stays
/// countable; returning it then also returns any smaller charge's bytes.
pub(crate) struct Charge {
    ledger: Arc<Ledger>,
    account: AtomicUsize,
    bytes: usize,
}

impl Charge {
    pub(crate) fn ledger(&self) -> &Arc<Ledger> {
        &self.ledger
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Moves shared immutable backing between accounts, once per transition.
    /// Callers serialize transitions; readers and final drop need no lock.
    pub(crate) fn move_to(&self, account: Account) {
        let next = account as usize;
        let old = self.account.swap(next, SeqCst);
        if old != next {
            self.ledger.add(next, self.bytes);
            self.ledger.sub(old, self.bytes);
        }
    }

    /// Changes the bytes charged to `bytes`. A shrink wakes waiters, as a
    /// drop does, so it may happen under any lock a drop may.
    pub(crate) fn resize(&mut self, bytes: usize) {
        if bytes == self.bytes {
            return;
        }
        if bytes > self.bytes {
            self.ledger
                .grow(*self.account.get_mut(), bytes - self.bytes);
            self.bytes = bytes;
        } else {
            self.ledger.sub(*self.account.get_mut(), self.bytes - bytes);
            self.bytes = bytes;
            self.ledger.notify();
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.ledger.sub(*self.account.get_mut(), self.bytes);
        self.ledger.notify();
    }
}

/// An ingestion's charge to [`Account::BuildWorkspace`], counted in
/// [`Ledger::ingests`] until its bytes are returned.
pub(crate) struct IngestCharge(Charge);

impl IngestCharge {
    pub(crate) fn resize(&mut self, bytes: usize) {
        self.0.resize(bytes);
    }
}

impl Drop for IngestCharge {
    /// Returns the bytes before the count, so a waiter that finds no
    /// ingestion in flight also finds its bytes returned.
    fn drop(&mut self) {
        self.0.resize(0);
        let ledger = self.0.ledger();
        ledger.ingests.fetch_sub(1, SeqCst);
        ledger.notify();
    }
}

/// Removes a queued background waiter if it unwinds before admission.
struct WaiterGuard<'a> {
    ledger: &'a Ledger,
    class: BuildClass,
    ticket: u64,
    active: bool,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut admission = self
                .ledger
                .background
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(pos) = admission.waiters[self.class as usize]
                .iter()
                .position(|&t| t == self.ticket)
            {
                admission.waiters[self.class as usize].remove(pos);
            }
            drop(admission);
            self.ledger.notify();
        }
    }
}

/// An admitted background build's workspace charge, returned on drop or
/// [`Admitted::release_workspace`].
#[derive(Debug)]
pub(crate) struct Admitted {
    charge: Charge,
    class: BuildClass,
    workspace: usize,
    released: bool,
}

impl Admitted {
    /// Releases the admitted workspace before the guard drops (for example,
    /// between encoding and publication) and wakes waiting builds or writers.
    pub(crate) fn release_workspace(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        {
            let mut admission = self
                .charge
                .ledger
                .background
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            admission.release(self.class, self.workspace);
        }
        self.charge.resize(0);
        self.charge.ledger.notify();
    }
}

impl Drop for Admitted {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            let mut admission = self
                .charge
                .ledger
                .background
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            admission.release(self.class, self.workspace);
        }
    }
}

impl fmt::Debug for Charge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Charge")
            .field("account", &self.account)
            .field("bytes", &self.bytes)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn charges_add_up_per_account_and_return_on_drop() {
        let ledger = Ledger::new();
        let mut output = ledger.charge(Account::BuildOutput, 100);
        let workspace = ledger.charge(Account::BuildWorkspace, 30);
        assert_eq!(ledger.held(Account::BuildOutput), 100);
        assert_eq!(ledger.used(), 130);
        output.resize(40);
        assert_eq!(ledger.used(), 70);
        output.resize(90);
        assert_eq!(ledger.held(Account::BuildOutput), 90);
        drop(output);
        assert_eq!(ledger.held(Account::BuildOutput), 0);
        drop(workspace);
        assert_eq!(ledger.used(), 0);
    }

    #[test]
    fn pieces_reserve_one_flush_slice_and_training_uses_its_own_lane() {
        let ledger = Ledger::new();
        ledger.configure_limits(100, 20, None, 0);
        // Pieces can fill up to `bound - flush_reserve = 80`.
        let p1 = ledger.try_admit(BuildClass::Piece, 50).unwrap();
        assert!(ledger.try_admit(BuildClass::Piece, 31).is_none());
        let p2 = ledger.try_admit(BuildClass::Piece, 30).unwrap();
        assert_eq!(ledger.parallel_workspace(), 80);
        // A flush's first slice fits in the reserved 20; a second slice does not.
        let f1 = ledger.try_admit(BuildClass::Flush, 20).unwrap();
        assert!(ledger.try_admit(BuildClass::Flush, 20).is_none());
        assert_eq!(ledger.parallel_workspace(), 100);
        // Training uses its own single-slot lane outside `bound`.
        let t1 = ledger.try_admit(BuildClass::Training, 240).unwrap();
        assert!(ledger.try_admit(BuildClass::Training, 10).is_none());
        assert_eq!(ledger.parallel_workspace(), 100);
        assert_eq!(ledger.held(Account::BuildWorkspace), 340);
        drop((p1, p2, f1, t1));
        assert_eq!(ledger.parallel_workspace(), 0);
        assert_eq!(ledger.used(), 0);
    }

    #[test]
    fn progress_admits_oversized_alone_and_waiting_flush_blocks_lower_classes() {
        let ledger = Ledger::new();
        ledger.configure_limits(100, 20, Some(120), 0);
        // An oversized piece runs alone via the progress rule.
        let big = ledger.try_admit(BuildClass::Piece, 150).unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = Arc::clone(&ledger);
            scope.spawn(move || {
                let flush = waiter.admit(BuildClass::Flush, 20);
                done_tx.send(waiter.parallel_workspace()).unwrap();
                drop(flush);
            });
            crate::test_support::wait_until(|| ledger.background_waiters(BuildClass::Flush) == 1);
            // While a flush waits, neither pieces nor training may overtake it.
            assert!(ledger.try_admit(BuildClass::Piece, 10).is_none());
            assert!(ledger.try_admit(BuildClass::Reclaim, 10).is_none());
            assert!(ledger.try_admit(BuildClass::Training, 10).is_none());
            drop(big);
            assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)), Ok(20));
        });
        assert_eq!(ledger.parallel_workspace(), 0);
        assert_eq!(ledger.used(), 0);
    }

    /// A thread waiting for memory wakes when the charge it waits on drops.
    #[test]
    fn a_dropped_charge_returns_its_bytes_and_wakes_a_waiter() {
        let ledger = Ledger::new();
        let charge = ledger.charge(Account::BuildOutput, 4096);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = Arc::clone(&ledger);
            scope.spawn(move || {
                // Wakeups can be spurious; the caller rechecks.
                while waiter.held(Account::BuildOutput) != 0 {
                    waiter.wait(|l| l.held(Account::BuildOutput) == 0, None, || ());
                }
                done_tx.send(waiter.held(Account::BuildOutput)).unwrap();
            });
            crate::test_support::wait_until(|| ledger.waiting.load(SeqCst) > 0);
            drop(charge);
            let seen = done_rx.recv_timeout(Duration::from_secs(5));
            // Release a waiter the drop did not wake, so the test fails
            // instead of hanging at the end of the scope.
            ledger.notify();
            assert_eq!(seen, Ok(0), "a dropped charge must wake the waiter");
        });
        assert_eq!(ledger.used(), 0);
    }

    /// A thread waiting for memory wakes when a charge shrinks.
    #[test]
    fn a_shrunk_charge_wakes_a_waiter() {
        let ledger = Ledger::new();
        let mut charge = ledger.charge(Account::Cache, 4096);
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let waiter = Arc::clone(&ledger);
            scope.spawn(move || {
                // Wakeups can be spurious; the caller rechecks.
                while waiter.held(Account::Cache) > 1024 {
                    waiter.wait(|l| l.held(Account::Cache) <= 1024, None, || ());
                }
                done_tx.send(waiter.held(Account::Cache)).unwrap();
            });
            crate::test_support::wait_until(|| ledger.waiting.load(SeqCst) > 0);
            charge.resize(1024);
            let seen = done_rx.recv_timeout(Duration::from_secs(5));
            // Release a waiter the shrink did not wake, so the test fails
            // instead of hanging at the end of the scope.
            ledger.notify();
            assert_eq!(seen, Ok(1024), "a shrunk charge must wake the waiter");
        });
    }
}
