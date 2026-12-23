//! The engine's memory ledger: one total, kept per account. Each holder
//! carries a [`Charge`] that gives its bytes back when dropped, so nothing is
//! counted twice and nothing outlives its holder. Totals are read without a
//! lock. Worker progress wakes writers waiting for memory.
//!
//! Pool slack is read from partitioned counters: changing used bytes shares
//! no cache line with writers in other partitions. Memtable families carry
//! their credit through rotation and the last snapshot's drop.

use std::fmt;
use std::sync::atomic::{
    AtomicUsize,
    Ordering::{Relaxed, SeqCst},
};
use std::sync::{Arc, OnceLock};
#[cfg(test)]
thread_local! { static THREAD_WAITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
/// What a charge pays for. Sample the source before the destination of
/// each transfer so a concurrent move cannot disappear from both.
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
    /// Checked-out chunk capacity beyond its logically charged used bytes.
    PoolSlack,
    /// Immutable run backing, including metadata.
    Runs,
    /// Active credit and visible frozen tables, including replaced values.
    Memtables,
    /// Retired tables still held by readers or publication cleanup.
    Retained,
    /// Immutable directory pages, shared by catalog versions.
    Directory,
    /// Retained Rust buffer capacity in thread-local reader slots.
    Readers,
}

impl Account {
    const COUNT: usize = 10;
}

/// One account's total, on a cache line of its own.
#[repr(align(128))]
#[derive(Default, Debug)]
struct Held(AtomicUsize);

/// Input a caller may lend to a queue until it receives its answer.
/// This counter publishes no data. The queues synchronize the copies.
pub(crate) struct QueueCopy<'a>(&'a AtomicUsize, usize);

impl Drop for QueueCopy<'_> {
    fn drop(&mut self) {
        if self.1 != 0 {
            self.0.fetch_sub(self.1, Relaxed);
        }
    }
}

/// Charged bytes per account and writer admission thresholds.
#[derive(Default, Debug)]
pub(crate) struct Ledger {
    held: [Held; Account::COUNT],
    queued: Held,
    /// Shares counters, not the pool itself, so chunks can outlive the pool
    /// without a cycle or losing their final-drop accounting.
    pool_slots: OnceLock<Arc<[crate::chunk::UsageSlot]>>,
    /// Highest [`Ledger::within_shares`] seen after any charge grew.
    #[cfg(test)]
    peak: AtomicUsize,
    #[cfg(test)]
    pub(crate) peak_used: AtomicUsize,
    /// Background share `B`, for [`Ledger::take_peak`].
    #[cfg(test)]
    background_share: AtomicUsize,
    /// Highest build workspace charged at once.
    #[cfg(feature = "diagnostics")]
    workspace_peak: AtomicUsize,
    /// Writer admission ceiling (`W = L - B - D - R`), or `usize::MAX`
    /// without a limit.
    writer_ceiling: AtomicUsize,
    /// Engine-wide delete reserve, used only above the writer ceiling.
    delete_reserve: AtomicUsize,
    training_cap: AtomicUsize,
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

    /// Bound the input copied for all waiting callers together. A caller
    /// that cannot copy still writes directly from its own buffers.
    pub(crate) fn reserve_copy(&self, limit: Option<usize>, bytes: usize) -> Option<QueueCopy<'_>> {
        let queued = &self.queued.0;
        let Some(limit) = limit else {
            return Some(QueueCopy(queued, 0));
        };
        queued
            .fetch_update(Relaxed, Relaxed, |n| {
                n.checked_add(bytes).filter(|&total| total <= limit / 64)
            })
            .ok()?;
        Some(QueueCopy(queued, bytes))
    }

    // The PoolSlack cell holds an upper bound, the entire checked-out
    // capacity. Only checkout and return write it. Exact samples replace
    // it with the sum of the slots, which change on every append.
    pub(crate) fn checked_out(&self) -> usize {
        self.held[Account::PoolSlack as usize].0.load(SeqCst)
    }

    pub(crate) fn checkout(&self, capacity: usize) {
        self.held[Account::PoolSlack as usize]
            .0
            .fetch_add(capacity, SeqCst);
    }

    pub(crate) fn return_chunk(&self, slot: usize, used: usize, capacity: usize) {
        self.pool_slots.get().expect("pool is registered")[slot].returned(used, capacity);
        self.held[Account::PoolSlack as usize]
            .0
            .fetch_sub(capacity, SeqCst);
    }

    pub(crate) fn pool_slack(&self) -> usize {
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

    /// Configures the engine-wide background and writer admission
    /// parameters. `free_reserve` is the bound `R` on the chunk pool's free
    /// reserve, which is not charged.
    pub(crate) fn configure_limits(
        &self,
        bound: usize,
        flush_reserve: usize,
        limit: Option<usize>,
        delete_reserve: usize,
        free_reserve: usize,
    ) {
        let (writer_ceiling, delete_reserve) = match limit {
            // Background builds fit in `B`, deletes in `D` above `W` and free
            // chunks in `R`, so charged and free memory stay within `L`.
            Some(limit) => (
                limit
                    .saturating_sub(bound)
                    .saturating_sub(delete_reserve)
                    .saturating_sub(free_reserve),
                delete_reserve,
            ),
            None => (usize::MAX, 0),
        };
        self.writer_ceiling.store(writer_ceiling, SeqCst);
        self.delete_reserve.store(delete_reserve, SeqCst);
        #[cfg(test)]
        self.background_share.store(bound, SeqCst);
        self.training_cap
            .store(bound.saturating_sub(flush_reserve), SeqCst);
    }

    /// Writer ceiling `W` and engine-wide delete reserve `D`.
    pub(crate) fn writer_limits(&self) -> (usize, usize) {
        (
            self.writer_ceiling.load(SeqCst),
            self.delete_reserve.load(SeqCst),
        )
    }

    /// Whether `bytes` more fit at or below the writer ceiling `W`. Caches
    /// admit an entry only then, so they never hold memory that writers
    /// need. Without a limit this reads only the ceiling.
    pub(crate) fn has_cache_room(&self, bytes: usize) -> bool {
        let ceiling = self.writer_ceiling.load(SeqCst);
        if ceiling == usize::MAX {
            return true;
        }
        self.admission_used(ceiling.saturating_sub(bytes))
            .saturating_add(bytes)
            <= ceiling
    }

    /// Resets the highest build workspace charged at once to the current
    /// charge and returns it.
    #[cfg(feature = "diagnostics")]
    pub(crate) fn take_workspace_peak(&self) -> usize {
        let current = self.held(Account::BuildWorkspace);
        self.workspace_peak.swap(current, SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn note_wait() {
        THREAD_WAITS.with(|w| w.set(w.get() + 1));
    }

    pub(crate) fn training_cap(&self) -> usize {
        self.training_cap.load(SeqCst)
    }
    /// The bytes charged to `account`.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn held(&self, account: Account) -> usize {
        if account == Account::PoolSlack {
            return self.pool_slack();
        }
        self.held[account as usize].0.load(SeqCst)
    }

    /// If counting checked-out chunks in full still leaves room, skip
    /// reading every partition's append counter. Only a result at or
    /// above the ceiling needs the exact slack.
    pub(crate) fn admission_used(&self, ceiling: usize) -> usize {
        let mut totals = self.sample(|held| held.0.load(SeqCst));
        let bound = totals.used();
        if bound < ceiling {
            return bound;
        }
        totals.0[Account::PoolSlack as usize] = self.pool_slack();
        totals.used()
    }

    /// The bytes charged to every account, each read once.
    pub(crate) fn totals(&self) -> Totals {
        let mut totals = self.sample(|held| held.0.load(SeqCst));
        totals.0[Account::PoolSlack as usize] = self.pool_slack();
        totals
    }

    fn sample(&self, load: impl FnMut(&Held) -> usize) -> Totals {
        Totals(self.held.each_ref().map(load))
    }

    fn add(&self, account: usize, bytes: usize) {
        let _held = self.held[account]
            .0
            .fetch_update(SeqCst, SeqCst, |held| Some(held.saturating_add(bytes)));
        #[cfg(feature = "diagnostics")]
        if account == Account::BuildWorkspace as usize
            && let Ok(held) = _held
        {
            self.workspace_peak
                .fetch_max(held.saturating_add(bytes), SeqCst);
        }
    }

    /// Adds `bytes` to `account` as new charge (not a move between accounts).
    fn grow(&self, account: usize, bytes: usize) {
        self.add(account, bytes);
        #[cfg(test)]
        self.observe_peak();
    }

    #[cfg(test)]
    fn observe_peak(&self) {
        self.peak.fetch_max(self.within_shares(), SeqCst);
        self.peak_used.fetch_max(self.totals().used(), SeqCst);
    }

    /// The total charge less build charge above the background share.
    #[cfg(test)]
    fn within_shares(&self) -> usize {
        let totals = self.totals();
        let builds = totals.held(Account::BuildOutput) + totals.held(Account::BuildWorkspace);
        totals.used() - builds.saturating_sub(self.background_share.load(SeqCst))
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

    /// Reserve idle reader capacity across all threads in one step. A
    /// failed increase leaves the old charge intact until the slot clears.
    pub(crate) fn retain_reader(&mut self, bytes: usize) -> bool {
        debug_assert_eq!(*self.account.get_mut(), Account::Readers as usize);
        let ceiling = self.ledger.writer_ceiling.load(SeqCst);
        if bytes <= self.bytes || ceiling == usize::MAX {
            self.resize(bytes);
            return true;
        }
        let extra = bytes - self.bytes;
        let held = &self.ledger.held[Account::Readers as usize].0;
        if held
            .fetch_update(SeqCst, SeqCst, |n| {
                n.checked_add(extra).filter(|&total| total <= ceiling / 16)
            })
            .is_err()
        {
            return false;
        }
        self.bytes = bytes;
        #[cfg(test)]
        self.ledger.observe_peak();
        true
    }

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
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.ledger.sub(*self.account.get_mut(), self.bytes);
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

    impl Ledger {
        pub(crate) fn thread_waits() -> usize {
            THREAD_WAITS.with(std::cell::Cell::get)
        }

        /// Highest [`Ledger::within_shares`] seen after any charge grew, and
        /// resets it to the current value.
        pub(crate) fn take_peak(&self) -> usize {
            self.peak.swap(self.within_shares(), SeqCst)
        }

        /// The engine-wide bound on parallel build workspace (`B`).
        pub(crate) fn workspace_bound(&self) -> usize {
            self.background_share.load(SeqCst)
        }

        /// The bytes charged to every account.
        pub(crate) fn used(&self) -> usize {
            self.totals().used()
        }
    }

    #[test]
    fn admission_never_loses_a_live_charge_during_publication() {
        for (from, to) in [
            (Account::Memtables, Account::Retained),
            (Account::BuildOutput, Account::Runs),
        ] {
            let ledger = Ledger::new();
            for after in 1..Account::COUNT {
                let charge = ledger.charge(from, 4096);
                let mut read = 0;
                let totals = ledger.sample(|held| {
                    let bytes = held.0.load(SeqCst);
                    read += 1;
                    if read == after {
                        charge.move_to(to);
                    }
                    bytes
                });
                assert!(totals.used() >= 4096, "{from:?} to {to:?} after {after}");
                assert_eq!(ledger.used(), 4096);
            }
        }
    }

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
}
