//! What a read of the latest state reads from, while readers take no
//! partition lock: the tables of every partition, active and frozen, and the
//! pictures of the keyspaces it asked for.
//!
//! These change only when the directory version does, so a reader keeps them
//! between calls, and a read mostly looks three things up: that the version
//! is the same, how much of each table is committed, and its keys.
//!
//! Soundness of a cut rests on the order of steps. A reader takes the
//! sources, then the cut, then looks at the version again. A freeze shows the
//! new tables and moves the version before anything is written to them, so a
//! cut that contains such a write comes with a newer version, and the reader
//! starts again. A publication moves the version between installing the runs
//! and removing the tables they came from, so that a reader that finds
//! neither starts again too.
use std::ops::Range;

use super::read::View;
use super::*;
use catalog::Picture;

/// Lets a test do something between two steps of a reader.
#[inline]
fn pause(_core: &Core) {
    #[cfg(test)]
    {
        let hook = _core.during_pin.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[derive(Default)]
pub(super) struct Pins {
    /// The directory version the rest belongs to.
    pub(super) version: u64,
    spaces: BTreeMap<u32, Option<Arc<Picture>>>,
    /// Every partition's tables, newest first in each, or none if no read
    /// has needed them.
    tables: Vec<TableView>,
    /// The part of `tables` of each partition.
    ranges: Vec<Range<usize>>,
    /// Whether the pictures hold all writes, so that no table counts.
    covered: bool,
}

impl Pins {
    /// Pins the latest state of keyspace `id` in the partitions `slots`, all
    /// as of one moment after the call began.
    pub(super) fn take(
        core: &Core,
        pool: &waves::Pool,
        cache: &ReaderCache,
        id: u32,
        slots: Range<usize>,
    ) -> Self {
        let pins = cache
            .pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        pins.unwrap_or_default().renew(core, pool, id, slots)
    }

    /// [`take`](Self::take), from these pins instead of a cache.
    pub(super) fn renew(
        mut self,
        core: &Core,
        pool: &waves::Pool,
        id: u32,
        slots: Range<usize>,
    ) -> Self {
        loop {
            // Before the version: pictures this new or newer hold every write.
            self.covered = pool.covers_tables(core);
            let version = core.dir_version();
            if self.version != version {
                self = Self {
                    version,
                    covered: self.covered,
                    ..Self::default()
                };
            }
            pause(core);
            self.spaces.entry(id).or_insert_with(|| pool.picture(id));
            if self.covered {
                return self;
            }
            self.load_tables(core);
            pause(core);
            self.cut(core, slots.clone());
            pause(core);
            if core.dir_version() == version {
                return self;
            }
        }
    }

    fn load_tables(&mut self, core: &Core) {
        if !self.ranges.is_empty() {
            return;
        }
        shared_writes::note(Scope::Global, 1);
        let actives = Arc::clone(&core.actives.lock().unwrap_or_else(PoisonError::into_inner));
        pause(core);
        // Later: a table that has left the active ones is among these.
        let frozen = core.cohorts.visible();
        for (p, active) in actives.iter().enumerate() {
            let start = self.tables.len();
            self.tables.push(active.clone());
            let frozen = frozen.iter().rev().filter_map(|cohort| cohort.table(p));
            self.tables.extend(frozen.map(|table| table.view()));
            self.ranges.push(start..self.tables.len());
        }
        shared_writes::note(Scope::Partition, self.tables.len() as u64);
    }

    /// Limits the tables of `slots` to what is committed now.
    #[inline]
    fn cut(&mut self, core: &Core, slots: Range<usize>) {
        let Self { tables, ranges, .. } = self;
        let mut set = |p: usize, seq| {
            for table in &mut tables[ranges[p].clone()] {
                table.set_bound(seq);
            }
        };
        if slots.len() == 1 {
            set(slots.start, core.partitions[slots.start].commits.latest());
        } else {
            let logs = core.partitions[slots.clone()].iter().map(|p| &p.commits);
            core.commits.cut(logs, |i, seq| set(slots.start + i, seq));
        }
    }

    /// The tables of one partition or of all, as of the last cut.
    #[inline]
    pub(super) fn tables(&self, partition: Option<usize>) -> &[TableView] {
        match partition {
            _ if self.covered => &[],
            Some(p) => &self.tables[self.ranges[p].clone()],
            None => &self.tables,
        }
    }

    pub(super) fn picture(&self, id: u32) -> Option<&Picture> {
        self.spaces[&id].as_deref()
    }

    /// Keeps these pins for the reader's next call unless they are out of
    /// date: a publication clears only the pins it finds.
    pub(super) fn put(self, core: &Core, cache: &ReaderCache) {
        let mut slot = cache.pins.lock().unwrap_or_else(PoisonError::into_inner);
        if self.version == core.dir_version() {
            *slot = Some(self);
        }
    }

    /// The state of every keyspace.
    pub(super) fn snapshot(core: &Core, pool: &waves::Pool) -> View {
        loop {
            #[cfg(test)]
            let started_at = core.current_seq();
            let covered = pool.covers_tables(core);
            let mut pins = Self {
                version: core.dir_version(),
                covered,
                ..Self::default()
            };
            pause(core);
            let pictures = pool.pictures();
            pause(core);
            if covered {
                pins.ranges = vec![0..0; core.partitions.len()];
            } else {
                pins.load_tables(core);
            }
            let shared = core.read_shared();
            let (directories, next_keyspace) =
                (Arc::clone(&shared.directories), shared.next_keyspace);
            drop(shared);
            if !covered {
                pins.cut(core, 0..core.partitions.len());
                pause(core);
            }
            if core.dir_version() != pins.version {
                continue;
            }
            // The last write in the cut, for tests that know each one's.
            #[cfg(test)]
            let last_seq = if covered {
                started_at
            } else {
                let actives = pins.ranges.iter().map(|range| &pins.tables[range.start]);
                actives.map(TableView::bound).max().unwrap()
            };
            #[cfg(test)]
            if covered && core.current_seq() != started_at {
                continue;
            }
            shared_writes::note(Scope::Global, 2);
            return View {
                tables: pins.tables,
                part_ranges: Some(pins.ranges.into_boxed_slice()),
                directories,
                pictures: Some(pictures),
                #[cfg(test)]
                last_seq,
                next_keyspace,
                _live: Arc::clone(&core.snapshots),
            };
        }
    }
}
