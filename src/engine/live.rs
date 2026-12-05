//! Named live-run membership and publication order. Backing counts belong to
//! this owner and change only when an entry is acquired or released.

use std::collections::{BTreeMap, BTreeSet};

use super::{SharedRun, backings::Backings};

#[derive(Default)]
pub(super) struct LiveRuns {
    order: BTreeMap<u64, SharedRun>,
    identities: BTreeMap<usize, u64>,
    next: u64,
    pub(super) backings: Backings,
}

fn identity(run: &SharedRun) -> usize {
    std::sync::Arc::as_ptr(run) as usize
}

impl LiveRuns {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.order.len()
    }
    pub(super) fn iter(&self) -> std::collections::btree_map::Values<'_, u64, SharedRun> {
        self.order.values()
    }
    pub(super) fn contains_all(&self, runs: &[SharedRun]) -> bool {
        let mut seen = BTreeSet::new();
        runs.iter().all(|run| {
            super::pages::note(1);
            let id = identity(run);
            seen.insert(id) && self.identities.contains_key(&id)
        })
    }
    pub(super) fn remove_named(&mut self, runs: &[SharedRun]) {
        for run in runs {
            super::pages::note(1);
            let ordinal = self
                .identities
                .remove(&identity(run))
                .expect("a live input");
            self.order.remove(&ordinal);
            self.backings.release(run);
        }
    }
    #[cfg(test)]
    pub(super) fn to_vec(&self) -> Vec<SharedRun> {
        self.iter().cloned().collect()
    }
    #[cfg(test)]
    pub(super) fn remove(&mut self, at: usize) -> SharedRun {
        let run = self.iter().nth(at).unwrap().clone();
        self.remove_named(std::slice::from_ref(&run));
        run
    }
}

impl Extend<SharedRun> for LiveRuns {
    fn extend<I: IntoIterator<Item = SharedRun>>(&mut self, runs: I) {
        for run in runs {
            super::pages::note(1);
            let ordinal = self.next;
            self.next = self
                .next
                .checked_add(1)
                .expect("publication ordinals are exhausted");
            assert!(
                self.identities.insert(identity(&run), ordinal).is_none(),
                "a run acquired twice"
            );
            self.backings.acquire(&run);
            self.order.insert(ordinal, run);
        }
    }
}
impl FromIterator<SharedRun> for LiveRuns {
    fn from_iter<I: IntoIterator<Item = SharedRun>>(runs: I) -> Self {
        let mut live = Self::default();
        live.extend(runs);
        live
    }
}
impl From<Vec<SharedRun>> for LiveRuns {
    fn from(runs: Vec<SharedRun>) -> Self {
        runs.into_iter().collect()
    }
}
impl<'a> IntoIterator for &'a LiveRuns {
    type Item = &'a SharedRun;
    type IntoIter = std::collections::btree_map::Values<'a, u64, SharedRun>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
#[cfg(test)]
impl std::ops::Index<usize> for LiveRuns {
    type Output = SharedRun;
    fn index(&self, at: usize) -> &SharedRun {
        self.iter().nth(at).expect("live run position")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::Value;
    use crate::run::{Codec, ReadWorkspace, RunBuilder};
    use std::sync::{Arc, OnceLock};

    #[test]
    fn alias_transitions_count_a_backing_until_its_last_live_entry() {
        let mut builder = RunBuilder::new(Codec::None);
        for key in [b"a", b"b", b"c", b"d"] {
            builder.add(key, 1, Value::Bytes(b"value")).unwrap();
        }
        let source = Arc::new(super::super::Published {
            id: 1,
            checkpoint_crc: OnceLock::new(),
            largest_block: 0,
            run: builder.finish(),
        });
        let mut workspace = ReadWorkspace::new();
        let alias = |lo, hi, ws: &mut ReadWorkspace| {
            Arc::new(super::super::Published {
                id: 1,
                checkpoint_crc: OnceLock::new(),
                largest_block: 0,
                run: source.run.bounded(lo, hi, ws).unwrap().unwrap(),
            })
        };
        let left = alias(None, Some(&b"c"[..]), &mut workspace);
        let right = alias(Some(&b"c"[..]), None, &mut workspace);
        let mut live: LiveRuns = vec![source.clone()].into();
        let bytes = live.backings.total();
        assert!(!live.contains_all(&[source.clone(), source.clone()]));
        assert!(!live.contains_all(std::slice::from_ref(&left)));
        live.remove_named(std::slice::from_ref(&source));
        live.extend([left.clone(), right.clone()]);
        assert_eq!(live.len(), 2);
        assert_eq!(live.backings.total(), bytes);
        live.remove_named(&[left]);
        assert_eq!(live.backings.total(), bytes);
        assert!(live.backings.contains(source.run.storage_id()));
        live.remove_named(&[right]);
        assert_eq!(live.backings.total(), 0);
        assert!(!live.backings.contains(source.run.storage_id()));
    }
}
