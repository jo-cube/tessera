//! Owned credit for a writable tree and the snapshot views sharing its family.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::ledger::{Account, Charge, Ledger};

/// Unused active credit is strictly less than this per partition. Freezing
/// returns it, so frozen and retired families hold no unused credit.
pub(crate) const STEP: usize = 64 << 10;

struct View {
    id: usize,
    mark: usize,
    live: usize,
}

struct Family {
    charge: Charge,
    base: usize,
    detached: usize,
    owner: bool,
    frozen: bool,
    next: usize,
    views: VecDeque<View>,
}

impl Family {
    fn used(&self) -> usize {
        if self.owner {
            self.base + self.views.front().map_or(0, |v| self.detached - v.mark)
        } else {
            self.views
                .front()
                .zip(self.views.back())
                .map_or(0, |(oldest, newest)| {
                    newest.live + (newest.mark - oldest.mark)
                })
        }
    }

    fn resize(&mut self, used: usize) {
        let bytes = if self.owner && !self.frozen {
            used.div_ceil(STEP).saturating_mul(STEP)
        } else {
            used
        };
        self.charge.resize(bytes);
    }
}

/// Observes a retired family's charge without keeping its allocations alive.
pub(crate) struct RetainedCredit(Weak<Mutex<Family>>);

impl RetainedCredit {
    pub(crate) fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }

    pub(crate) fn bytes(&self) -> usize {
        self.0.upgrade().map_or(0, |family| {
            family
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .charge
                .bytes()
        })
    }
}

/// The primary table or one snapshot view. Kept after the tree and arena so
/// its teardown returns credit only after those allocations are released.
pub(super) struct Credit {
    family: Arc<Mutex<Family>>,
    view: Option<usize>,
    #[cfg(test)]
    pub(super) after_drop: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl Credit {
    pub(super) fn new(ledger: &Arc<Ledger>) -> Self {
        Self {
            family: Arc::new(Mutex::new(Family {
                charge: ledger.charge(Account::Memtables, 0),
                base: 0,
                detached: 0,
                owner: true,
                frozen: false,
                next: 0,
                views: VecDeque::new(),
            })),
            view: None,
            #[cfg(test)]
            after_drop: None,
        }
    }

    fn update<T>(&mut self, f: impl FnOnce(&mut Family) -> T) -> T {
        if let Some(family) = Arc::get_mut(&mut self.family) {
            f(family.get_mut().unwrap_or_else(PoisonError::into_inner))
        } else {
            f(&mut self.family.lock().unwrap_or_else(PoisonError::into_inner))
        }
    }

    /// Reserve before allocation. `additional` includes the upper bound for
    /// nodes and arena storage copied for snapshots, as table admission does.
    pub(super) fn reserve(&mut self, additional: usize) {
        self.update(|family| {
            let needed = family.used() + additional;
            if needed > family.charge.bytes() {
                family.resize(needed);
            }
        });
    }

    pub(super) fn spent(&mut self, base: usize, detached: usize) {
        self.update(|family| {
            family.base = base;
            family.detached = detached;
            family.resize(family.used());
        });
    }

    /// A view of the family at `mark` holding `live` bytes. Needs only
    /// shared access, so concurrent snapshots meet at the family's lock.
    pub(super) fn view(&self, mark: usize, live: usize) -> Self {
        let id = {
            let mut family = self.family.lock().unwrap_or_else(PoisonError::into_inner);
            let id = family.next;
            family.next = id.checked_add(1).expect("snapshot ordinals are exhausted");
            family.views.push_back(View { id, mark, live });
            id
        };
        Self {
            family: Arc::clone(&self.family),
            view: Some(id),
            #[cfg(test)]
            after_drop: None,
        }
    }

    pub(super) fn freeze(&mut self) {
        self.update(|family| {
            family.frozen = true;
            family.resize(family.used());
        });
    }

    pub(super) fn retained(&self) -> RetainedCredit {
        RetainedCredit(Arc::downgrade(&self.family))
    }

    pub(super) fn retire(&self) {
        self.family
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .charge
            .move_to(Account::Retained);
    }
}

impl Drop for Credit {
    fn drop(&mut self) {
        let view = self.view;
        self.update(|family| {
            if let Some(id) = view {
                family.views.retain(|view| view.id != id);
            } else {
                family.owner = false;
                family.charge.move_to(Account::Retained);
            }
            family.resize(family.used());
        });
        #[cfg(test)]
        if let Some(after_drop) = self.after_drop.take() {
            after_drop();
        }
    }
}
