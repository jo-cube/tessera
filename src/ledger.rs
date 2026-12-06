//! The engine's memory ledger: one total, kept per account. Each holder
//! carries a [`Charge`] that gives its bytes back when dropped, so nothing is
//! counted twice and nothing outlives its holder. Totals are read without a
//! lock. Writers that wait for memory wait in one place, [`Ledger::wait`],
//! and a returned charge wakes them.
//!
//! Sources that change on every write (memtable usage and the pool's
//! checked-out slack) are not charges: the engine adds them when it reads
//! the total, so that a write shares no cache line with other writers.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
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
    /// Immutable run backing, including metadata.
    Runs,
    /// Run backing removed from the live catalog but still referenced.
    Retained,
    /// Immutable directory pages, shared by catalog versions.
    Directory,
    /// Retained Rust buffer capacity in thread-local reader slots.
    Readers,
}

impl Account {
    const COUNT: usize = 9;
}

/// One account's total, on a cache line of its own.
#[repr(align(128))]
#[derive(Default, Debug)]
struct Held(AtomicUsize);

/// Charged bytes per account, and the one wait for charges to be returned.
#[derive(Default, Debug)]
pub(crate) struct Ledger {
    held: [Held; Account::COUNT],
    /// Threads inside [`Ledger::wait`]; a returned charge notifies only
    /// while it is not zero.
    waiting: AtomicUsize,
    room: Mutex<()>,
    freed: Condvar,
}

impl Ledger {
    pub(crate) fn new() -> Arc<Self> {
        Arc::default()
    }

    /// Charges `bytes` to `account` until the returned charge drops.
    pub(crate) fn charge(self: &Arc<Self>, account: Account, bytes: usize) -> Charge {
        self.add(account as usize, bytes);
        Charge {
            ledger: Arc::clone(self),
            account: AtomicUsize::new(account as usize),
            bytes,
        }
    }

    /// Charges as [`Ledger::charge`] does if `account` stays within `bound`
    /// with it; otherwise charges nothing.
    pub(crate) fn charge_within(
        self: &Arc<Self>,
        account: Account,
        bytes: usize,
        bound: usize,
    ) -> Option<Charge> {
        self.held[account as usize]
            .0
            .fetch_update(SeqCst, SeqCst, |held| {
                let next = held.saturating_add(bytes);
                (next <= bound).then_some(next)
            })
            .ok()?;
        Some(Charge {
            ledger: Arc::clone(self),
            account: AtomicUsize::new(account as usize),
            bytes,
        })
    }

    /// The bytes charged to `account`.
    pub(crate) fn held(&self, account: Account) -> usize {
        self.held[account as usize].0.load(SeqCst)
    }

    /// The bytes charged to every account, each read once.
    pub(crate) fn totals(&self) -> Totals {
        Totals(self.held.each_ref().map(|held| held.0.load(SeqCst)))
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

    /// Changes the bytes charged to `bytes`, without waking waiters.
    pub(crate) fn resize(&mut self, bytes: usize) {
        if bytes == self.bytes {
            return;
        }
        if bytes > self.bytes {
            self.ledger.add(*self.account.get_mut(), bytes - self.bytes);
        } else {
            self.ledger.sub(*self.account.get_mut(), self.bytes - bytes);
        }
        self.bytes = bytes;
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.ledger.sub(*self.account.get_mut(), self.bytes);
        self.ledger.notify();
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
    fn a_bounded_charge_is_refused_past_its_bound() {
        let ledger = Ledger::new();
        let first = ledger.charge_within(Account::BuildWorkspace, 60, 100);
        assert!(first.is_some());
        assert!(
            ledger
                .charge_within(Account::BuildWorkspace, 41, 100)
                .is_none()
        );
        assert_eq!(ledger.held(Account::BuildWorkspace), 60);
        let second = ledger.charge_within(Account::BuildWorkspace, 40, 100);
        assert_eq!(ledger.held(Account::BuildWorkspace), 100);
        drop((first, second));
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
}
