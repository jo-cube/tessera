//! Pin pictures first, then the active table and frozen predecessors.
//! Rotation shows the frozen table before replacing the active pointer.
//! Flush installs pictures and changes the version before retiring a table.
//! A final version check across the sequence load catches either move.
//! A cached pin needs only a new bound until the directory changes.
use super::read::View;
use super::*;
use catalog::Picture;

/// Lets a test do something between two steps of a reader.
#[inline]
fn pause(_core: &Core) {
    #[cfg(test)]
    _core.hooks.during_pin.run(());
}

#[derive(Default)]
pub(super) struct Pins {
    /// The directory version the rest belongs to.
    pub(super) version: u64,
    spaces: BTreeMap<u32, Option<Arc<Picture>>>,
    /// Newest first.
    tables: Vec<TableView>,
    /// Whether the pictures hold all writes, so that no table counts.
    covered: bool,
}

impl Pins {
    /// Resume a scan's pins directly, or take the idle set. Only the
    /// reader's own gate stays locked while collecting sources.
    #[inline]
    pub(super) fn take(core: &Core, cache: &ReaderCache, previous: Option<Self>, id: u32) -> Self {
        let mut pins = previous
            .or_else(|| {
                cache
                    .pins
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take()
            })
            .unwrap_or_default();
        let pool = &core.waves;
        loop {
            // Bracket both the coverage check and the picture with the version.
            // A disjoint bulk write can publish while an earlier put is active.
            let version = core.dir_version();
            pins.covered = pool.covered_through(core).is_some();
            if pins.version != version {
                pins = Self {
                    version,
                    covered: pins.covered,
                    ..Self::default()
                };
            }
            pause(core);
            pins.spaces.entry(id).or_insert_with(|| pool.picture(id));
            if !pins.covered {
                pins.load_tables(core);
                pause(core);
                pins.cut(core);
                pause(core);
            }
            if core.dir_version() == version {
                return pins;
            }
        }
    }

    fn load_tables(&mut self, core: &Core) {
        if !self.tables.is_empty() {
            return;
        }
        self.tables.push(core.active.lock().expect(LOCK).clone());
        pause(core);
        self.tables
            .extend(core.cohorts.visible().iter().rev().map(|c| c.table.view()));
    }

    fn cut(&mut self, core: &Core) {
        self.tables[0].set_bound(core.current_seq());
    }

    pub(super) fn tables(&self) -> &[TableView] {
        if self.covered { &[] } else { &self.tables }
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
            let version = core.dir_version();
            let published = pool.covered_through(core);
            let covered = published.is_some();
            pause(core);
            let mut pins = Self {
                version,
                covered,
                ..Self::default()
            };
            let shared = core.read_shared();
            let live_ids = Arc::clone(&shared.live_ids);
            let next_keyspace = shared.next_keyspace;
            drop(shared);
            pause(core);
            let pictures = pool.pictures();
            pause(core);
            if !covered {
                pins.load_tables(core);
                pins.cut(core);
                pause(core);
            }
            if core.dir_version() != pins.version {
                continue;
            }
            // The last write in the cut, for tests that know each one's.
            #[cfg(test)]
            let last_seq = if let Some(seq) = published {
                seq
            } else {
                pins.tables[0].bound()
            };
            shared_writes::note(Scope::Global, 2);
            return View {
                tables: pins.tables,
                live_ids,
                pictures,
                #[cfg(test)]
                last_seq,
                next_keyspace,
                _live: Arc::clone(&core.snapshots),
            };
        }
    }
}
