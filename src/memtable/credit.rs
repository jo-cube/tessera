//! What a table owes the engine's ledger, from its first write until the last
//! reader lets go of it.

use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::ledger::{Account, Charge, Ledger};

/// Unused credit of a table that takes writes is less than this. Freezing
/// returns it.
pub(crate) const STEP: usize = 64 << 10;

pub(super) struct Credit(Mutex<Charge>);

impl Credit {
    pub(super) fn new(ledger: &Arc<Ledger>) -> Self {
        Self(Mutex::new(ledger.charge(Account::Memtables, 0)))
    }

    fn with<R>(&self, f: impl FnOnce(&mut Charge) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Charges whole steps for `used` bytes and returns how many bytes that
    /// allows.
    pub(super) fn grow(&self, used: usize) -> usize {
        self.with(|charge| {
            // Relief can leave the previous grant between step boundaries.
            let steps = (used - charge.bytes()).div_ceil(STEP);
            let bytes = charge.bytes().saturating_add(steps.saturating_mul(STEP));
            charge.resize(bytes);
            bytes
        })
    }

    /// Charges exactly `used` bytes.
    pub(super) fn settle(&self, used: usize) {
        self.with(|charge| charge.resize(used));
    }

    /// Moves the charge to the memory that only readers still hold.
    pub(super) fn retire(&self) {
        self.with(|charge| charge.move_to(Account::Retained));
    }

    pub(super) fn retained(self: &Arc<Self>) -> RetainedCredit {
        RetainedCredit(Arc::downgrade(self))
    }
}

/// Observes a retired table's charge without keeping the table.
pub(crate) struct RetainedCredit(Weak<Credit>);

impl RetainedCredit {
    pub(crate) fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }

    pub(crate) fn bytes(&self) -> usize {
        self.0
            .upgrade()
            .map_or(0, |credit| credit.with(|charge| charge.bytes()))
    }
}
