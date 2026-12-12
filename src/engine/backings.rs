//! Physical byte totals maintained by named alias acquisitions and releases.

use std::collections::BTreeMap;

use super::SharedRun;

#[derive(Default)]
pub(super) struct Backings {
    aliases: BTreeMap<usize, usize>,
    pub(super) stored: usize,
    pub(super) held: usize,
    pub(super) logical: usize,
}

impl Backings {
    pub(super) fn acquire(&mut self, run: &SharedRun) {
        super::pages::note(1);
        let count = self.aliases.entry(run.run.storage_id()).or_default();
        if *count == 0 {
            self.stored += run.run.stored_len();
            self.held += run.run.held_bytes();
            self.logical += run.run.payload_bytes();
        }
        *count += 1;
    }

    pub(super) fn release(&mut self, run: &SharedRun) {
        super::pages::note(1);
        let id = run.run.storage_id();
        let count = self.aliases.get_mut(&id).expect("a live backing");
        *count -= 1;
        if *count == 0 {
            self.aliases.remove(&id);
            self.stored -= run.run.stored_len();
            self.held -= run.run.held_bytes();
            self.logical -= run.run.payload_bytes();
        }
    }

    pub(super) fn contains(&self, id: usize) -> bool {
        self.aliases.contains_key(&id)
    }

    pub(super) fn total(&self) -> usize {
        self.stored + self.held
    }
}
