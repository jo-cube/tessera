//! Snapshots, pooled readers, multi-gets and scans.

use super::*;

use std::cell::{Cell, RefCell};
use std::marker::PhantomData;
use std::ops::{self, Bound, Deref};
use std::sync::LazyLock;

use crate::ledger::{Account, Charge, Ledger};

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;

/// The engine's state at one moment: what a [`Snapshot`] holds, and what a
/// latest-state scan pins for its life.
pub(super) struct View {
    /// Newest first within each partition.
    pub(super) tables: Vec<Arc<FrozenMemtable>>,
    /// Per-partition slices into `tables` for full-engine snapshots; `None` for
    /// single-partition views whose `tables` belong to one partition.
    pub(super) part_ranges: Option<Box<[ops::Range<usize>]>>,
    /// The directory of every keyspace live at that moment.
    pub(super) directories: Directories,
    pub(super) pictures: Option<BTreeMap<u32, Arc<catalog::Picture>>>,
    #[cfg(test)]
    pub(super) last_seq: u64,
    /// The ID the next keyspace created after that moment gets.
    pub(super) next_keyspace: u32,
    pub(super) _live: Arc<()>,
}

/// How a view sees a keyspace.
enum Visible<'v> {
    Live(&'v RunDirectory),
    /// Created after the view: empty.
    Later,
    Dropped,
}

impl View {
    pub(super) fn picture(&self, prefix: KeyPrefix) -> Option<&catalog::Picture> {
        let pictures = self.pictures.as_ref()?;
        let (id, _) = KeyPrefix::split(prefix.as_bytes())?;
        pictures.get(&id).map(Arc::as_ref)
    }

    pub(super) fn tables_for(&self, partition: usize) -> &[Arc<FrozenMemtable>] {
        match &self.part_ranges {
            Some(ranges) => &self.tables[ranges[partition].clone()],
            None => &self.tables,
        }
    }

    fn visible(&self, keyspace: u32) -> Visible<'_> {
        match keyspaces::directory_of(&self.directories, keyspace) {
            Some(directory) => Visible::Live(directory),
            None if keyspace >= self.next_keyspace => Visible::Later,
            None => Visible::Dropped,
        }
    }

    /// The value `key` had in live keyspace `keyspace`, or `None` if it was
    /// absent or deleted, without copying it.
    #[cfg(test)]
    pub(super) fn get<'r>(
        &'r self,
        keyspace: u32,
        key: &[u8],
        logical: &'r mut LogicalWorkspace,
    ) -> Result<Option<LiveValue<'r>>, ReadError> {
        let Visible::Live(runs) = self.visible(keyspace) else {
            return Ok(None);
        };
        self.get_in_tables(
            &self.tables,
            KeyPrefix::new(keyspace),
            runs,
            key,
            logical,
            &mut None,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn get_in<'r>(
        &'r self,
        partition: usize,
        prefix: KeyPrefix,
        runs: &'r RunDirectory,
        key: &[u8],
        logical: &'r mut LogicalWorkspace,
        point: &mut Option<Box<catalog::read::Point>>,
        blocks: Option<&BlockCache>,
    ) -> Result<Option<LiveValue<'r>>, ReadError> {
        self.get_in_tables(
            self.tables_for(partition),
            prefix,
            runs,
            key,
            logical,
            point,
            blocks,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn get_in_tables<'r>(
        &'r self,
        tables: &'r [Arc<FrozenMemtable>],
        prefix: KeyPrefix,
        runs: &'r RunDirectory,
        key: &[u8],
        logical: &'r mut LogicalWorkspace,
        point: &mut Option<Box<catalog::read::Point>>,
        blocks: Option<&BlockCache>,
    ) -> Result<Option<LiveValue<'r>>, ReadError> {
        let stored = prefix.key(key);
        let in_memory = tables.iter().find_map(|table| table.get_in(stored));
        if in_memory.is_none()
            && let Some(picture) = self.picture(prefix)
        {
            let point = point.get_or_insert_default();
            let Some(Version {
                seq,
                value: Value::Bytes(bytes),
            }) = point.get(picture, key)?
            else {
                return Ok(None);
            };
            logical.key.clear();
            logical.key.extend_from_slice(bytes);
            return Ok(Some(LiveValue {
                seq,
                value: &logical.key,
            }));
        }
        resolve(in_memory, runs, key, logical, blocks)
    }

    /// The one keyspace live in the view, for tests of one keyspace, or
    /// `None` if the view was taken before it was created.
    #[cfg(test)]
    pub(super) fn only(&self) -> Option<u32> {
        assert!(self.directories.len() <= 1, "at most one live keyspace");
        self.directories.first().map(|(id, _)| *id)
    }
}

/// Decides `key` from the newest table update, or else from the runs.
fn resolve<'r>(
    in_memory: Option<Version<'r>>,
    runs: &'r RunDirectory,
    key: &[u8],
    logical: &'r mut LogicalWorkspace,
    blocks: Option<&BlockCache>,
) -> Result<Option<LiveValue<'r>>, ReadError> {
    match in_memory {
        Some(Version {
            seq,
            value: Value::Bytes(value),
        }) => Ok(Some(LiveValue { seq, value })),
        Some(_) => Ok(None),
        None => latest_from(runs.lookup(), key, logical, blocks),
    }
}

/// A consistent view of every keyspace of an engine at one moment, from
/// [`Engine::snapshot`]. It holds no lock: writes, flushes and compactions
/// continue, and reads through it are unaffected by them. It keeps the
/// memtables and runs it sees, so drop it once read; see
/// [Snapshots](crate#snapshots).
///
/// A cheap clone shares the same view. `Send + Sync`, and it outlives its
/// engine: it stays readable after [`Engine::close`]. A keyspace created
/// after the snapshot reads as empty through it.
#[derive(Clone)]
pub struct Snapshot {
    pub(super) view: Arc<View>,
    engine: u64,
    pool: Arc<Pool>,
    /// The engine's block cache, which outlives the engine with its snapshots.
    blocks: Option<Arc<BlockCache>>,
}

impl Snapshot {
    pub(super) fn new(view: View, shared: &handle::Shared) -> Self {
        Self {
            view: Arc::new(view),
            engine: shared.id,
            pool: Arc::clone(&shared.pool),
            blocks: shared.core.blocks.clone(),
        }
    }

    /// A reader of this snapshot, reusing this thread's idle buffers. Take
    /// one per thread.
    pub fn reader(&self) -> Reader<'_> {
        Reader::new(Source::Snapshot(self), &self.pool)
    }

    /// The last sequence number this snapshot sees.
    #[cfg(test)]
    pub(crate) fn last_seq(&self) -> u64 {
        self.view.last_seq
    }

    /// The live records with `prefix`, with their sequence numbers, in
    /// the one keyspace live in the snapshot.
    #[cfg(test)]
    pub(crate) fn records(&self, prefix: &[u8]) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
        let (mut lower, mut upper) = (Vec::new(), Vec::new());
        let (mut logical, mut spare) = (LogicalWorkspace::default(), Vec::new());
        let Some(id) = self.view.only() else {
            return Vec::new();
        };
        let limit = Bounds::Prefix(prefix).copy_into(KeyPrefix::new(id), &mut lower, &mut upper);
        let Visible::Live(runs) = self.view.visible(id) else {
            unreachable!("the keyspace is live in the view")
        };
        let mut scratch = None;
        let mut scan = Scan::new(
            &self.view.tables,
            runs,
            self.view.picture(limit.prefix),
            (limit, None),
            &mut logical,
            &mut spare,
            &mut scratch,
        );
        let mut out = Vec::new();
        while let Some(record) = scan.next_record().unwrap() {
            out.push((record.key.to_vec(), record.seq, record.value.to_vec()));
        }
        out
    }

    /// The value of `key` in the one keyspace live in the snapshot.
    #[cfg(test)]
    pub(crate) fn value(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.get_seq(key).map(|(_, value)| value)
    }

    /// The value of `key` and its sequence number, in the one keyspace live
    /// in the snapshot.
    #[cfg(test)]
    pub(crate) fn get_seq(&self, key: &[u8]) -> Option<(u64, Vec<u8>)> {
        let mut logical = LogicalWorkspace::default();
        self.view
            .get(self.view.only()?, key, &mut logical)
            .unwrap()
            .map(|found| (found.seq, found.value.to_vec()))
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("tables", &self.view.tables.len())
            .field(
                "runs",
                &self
                    .view
                    .directories
                    .iter()
                    .map(|(_, directory)| directory.len())
                    .sum::<usize>(),
            )
            .finish_non_exhaustive()
    }
}

impl ReaderCache {
    pub(super) fn enter(&self, shared: &handle::Shared) -> Result<MutexGuard<'_, ()>> {
        let guard = self.reading.lock().unwrap_or_else(PoisonError::into_inner);
        if shared.is_closed() {
            return Err(Error::stopped());
        }
        Ok(guard)
    }
}

/// Only spaces this reader has touched. Move the pins, never clone them,
/// between the evictable slot and a read. A scan holds them until the
/// reader's next call, just like a scan over a full view.
pub(super) struct Pictures {
    pub(super) version: u64,
    spaces: BTreeMap<u32, Option<Arc<catalog::Picture>>>,
}

impl Pictures {
    pub(super) fn take(core: &Core, pool: &waves::Pool, cache: &ReaderCache, id: u32) -> Self {
        let pins = cache
            .pictures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        // Sample before pinning. A publication racing the miss can only
        // make the version too old, in which case put discards the pins.
        let version = core.dir_version();
        let mut pins = pins
            .filter(|p| p.version == version)
            .unwrap_or_else(|| Self {
                version,
                spaces: BTreeMap::new(),
            });
        pins.spaces.entry(id).or_insert_with(|| pool.picture(id));
        pins
    }

    pub(super) fn picture(&self, id: u32) -> Option<&catalog::Picture> {
        self.spaces[&id].as_deref()
    }

    pub(super) fn put(self, core: &Core, cache: &ReaderCache) {
        let mut slot = cache
            .pictures
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.version == core.dir_version() {
            *slot = Some(self);
        }
    }
}

/// The tables and picture used by a latest scan. Only the pictures may
/// return to an idle reader cache. A table pin can make a writer copy.
struct ScanPin {
    pictures: Pictures,
    slots: ops::Range<usize>,
    through: u64,
    tables: Vec<Arc<FrozenMemtable>>,
}

impl ScanPin {
    fn take(
        previous: Option<Self>,
        core: &Core,
        pool: &waves::Pool,
        cache: &ReaderCache,
        id: u32,
        partition: Option<usize>,
    ) -> Self {
        let slots = partition.map_or(0..core.partitions.len(), |p| p..p + 1);
        let mut tables = Vec::new();
        if let Some(old) = previous {
            // Reuse the entire cut, never pair old tables with a newer
            // picture. A write reserves its sequence under its partition lock.
            if old.slots == slots
                && old.through == core.current_seq()
                && old.pictures.version == core.dir_version()
                && old.pictures.spaces.contains_key(&id)
            {
                return old;
            }
            old.pictures.put(core, cache);
            tables = old.tables;
            tables.clear();
        }
        if pool.covers_tables(core) {
            return Self {
                pictures: Pictures::take(core, pool, cache, id),
                slots: 0..0,
                through: 0,
                tables,
            };
        }
        let guards: Vec<_> = slots.clone().map(|p| core.read_partition_at(p)).collect();
        tables.extend(
            guards
                .iter()
                .filter(|p| !p.active.is_empty())
                .map(|p| p.active.snapshot()),
        );
        // A freeze needs every partition. Only an already frozen cohort
        // can move below us, under the shared metadata write lock.
        let publication = core.cohorts.has_frozen().then(|| core.read_shared());
        if publication.is_some() {
            for cohort in core.cohorts.visible().iter().rev() {
                tables.extend(slots.clone().filter_map(|p| cohort.table(p).cloned()));
            }
        }
        shared_writes::note(Scope::Partition, tables.len() as u64);
        Self {
            pictures: Pictures::take(core, pool, cache, id),
            through: core.current_seq(),
            slots,
            tables,
        }
    }
}

/// Buffers a reader decodes and copies into, reused per thread and engine.
#[derive(Default)]
pub(super) struct Buffers {
    pub(super) logical: LogicalWorkspace,
    pub(super) value: Vec<u8>,
    pub(super) point: Option<Box<catalog::read::Point>>,
    pub(super) multi: multi::Workspace,
    /// Always empty outside a multi-get; keeps only the allocation.
    keys: Vec<&'static [u8]>,
    /// Always empty outside a multi-get; keeps only the allocation.
    results: Vec<Option<&'static [u8]>>,
    /// Always empty outside a scan; keeps only the allocation.
    pub(super) scan_tables: Vec<TableCursor<'static>>,
    scan_scratch: Option<Box<catalog::read::Scratch>>,
    lower: Vec<u8>,
    upper: Vec<u8>,
    /// Registered directory cache slot, cleared when its runs retire.
    pub(super) dir_cache: Option<Arc<ReaderCache>>,
}

/// Retained capacity above this is released when buffers return to the
/// pool, so one large value does not stay allocated in every reader.
const RETAINED_BYTES: usize = crate::run::RETAINED_BUFFER_BYTES;

impl Buffers {
    fn retained_bytes(&self) -> usize {
        self.logical.retained_bytes()
            + self.scan_scratch.as_ref().map_or(0, |s| s.retained_bytes())
            + self
                .point
                .as_ref()
                .map_or(0, |point| point.retained_bytes())
            + self.multi.retained_bytes()
            + self.value.capacity()
            + self.lower.capacity()
            + self.upper.capacity()
            + self.keys.capacity() * size_of::<&[u8]>()
            + self.results.capacity() * size_of::<Option<&[u8]>>()
            + self.scan_tables.capacity() * size_of::<TableCursor<'static>>()
    }

    fn trim(&mut self) {
        for buffer in [&mut self.value, &mut self.lower, &mut self.upper] {
            if buffer.capacity() > RETAINED_BYTES {
                *buffer = Vec::new();
            }
        }
        if self.keys.capacity() * size_of::<&'static [u8]>() > RETAINED_BYTES {
            self.keys = Vec::new();
        }
        if self.results.capacity() * size_of::<Option<&'static [u8]>>() > RETAINED_BYTES {
            self.results = Vec::new();
        }
        if let Some(point) = &mut self.point {
            point.trim(RETAINED_BYTES);
        }
        if self
            .scan_scratch
            .as_ref()
            .is_some_and(|s| s.retained_bytes() > RETAINED_BYTES)
        {
            self.scan_scratch = None;
        }
        self.logical.trim(RETAINED_BYTES);
        self.multi.trim(RETAINED_BYTES);
    }
}

/// Temporarily borrows `Buffers::keys` with the caller's key lifetime and
/// returns its allocation on drop, even on early return or panic.
struct ResolvedKeys<'k, 'b> {
    keys: Vec<&'k [u8]>,
    spare: &'b mut Vec<&'static [u8]>,
}

impl<'k, 'b> ResolvedKeys<'k, 'b> {
    fn new<K: AsRef<[u8]>>(keys: &'k [K], spare: &'b mut Vec<&'static [u8]>) -> Self {
        let resolved: Vec<&'k [u8]> = std::mem::take(spare)
            .into_iter()
            .map(|_| unreachable!("resolved keys are cleared"))
            .collect();
        let mut out = Self {
            keys: resolved,
            spare,
        };
        out.keys.reserve(keys.len());
        out.keys.extend(keys.iter().map(AsRef::as_ref));
        out
    }
}

impl Drop for ResolvedKeys<'_, '_> {
    fn drop(&mut self) {
        self.keys.clear();
        *self.spare = std::mem::take(&mut self.keys)
            .into_iter()
            .map(|_| unreachable!("resolved keys are cleared"))
            .collect();
    }
}

type BufferSlot = Mutex<IdleBuffers>;

struct IdleBuffers {
    buffers: Option<Buffers>,
    // Returned after the buffers are freed, also on thread exit.
    charge: Charge,
}

impl IdleBuffers {
    fn resize(&mut self, bytes: usize) {
        if self.charge.bytes() != bytes {
            shared_writes::note(Scope::Global, 1);
            self.charge.resize(bytes);
        }
    }

    fn take(&mut self) -> Option<Buffers> {
        let buffers = self.buffers.take();
        self.resize(0);
        buffers
    }
}

/// Reconcile capacity even if the lookup unwinds while borrowing its slot.
struct IdleReturn<'a>(&'a mut IdleBuffers);

impl Drop for IdleReturn<'_> {
    fn drop(&mut self) {
        if let Some(buffers) = &mut self.0.buffers {
            buffers.trim();
        }
        self.0
            .resize(self.0.buffers.as_ref().map_or(0, Buffers::retained_bytes));
    }
}

struct LocalBuffers {
    owner: Weak<()>,
    slot: Arc<BufferSlot>,
}

/// The panic of a pool access made while [`Pool::with_buffers`] lends this
/// thread's buffers.
const REENTERED: &str = "read buffers re-entered: nothing under a point lookup may use a reader or look up a key on its thread";

thread_local! {
    static LOCAL_BUFFERS: RefCell<Vec<LocalBuffers>> = const { RefCell::new(Vec::new()) };
}

/// Weak registrations let engine drop release idle buffers on living threads;
/// thread exit releases them without waiting for the engine to drop.
pub(super) struct Pool {
    owner: Arc<()>,
    slots: Mutex<Vec<Weak<BufferSlot>>>,
    ledger: Arc<Ledger>,
}

impl Pool {
    pub(super) fn new(ledger: &Arc<Ledger>) -> Self {
        Self {
            ledger: Arc::clone(ledger),
            owner: Arc::new(()),
            slots: Mutex::new(Vec::new()),
        }
    }

    fn local<R>(&self, f: impl FnOnce(&mut IdleBuffers) -> R) -> Option<R> {
        LOCAL_BUFFERS
            .try_with(|local| {
                let mut local = local.try_borrow_mut().expect(REENTERED);
                // A weak token prevents address reuse while a TLS entry exists,
                // so a live pool matches directly without pruning on the hot path.
                let index = local
                    .iter()
                    .position(|entry| entry.owner.as_ptr() == Arc::as_ptr(&self.owner))
                    .unwrap_or_else(|| {
                        local.retain(|entry| entry.owner.strong_count() != 0);
                        let slot = Arc::new(Mutex::new(IdleBuffers {
                            buffers: None,
                            charge: self.ledger.charge(Account::Readers, 0),
                        }));
                        shared_writes::note(Scope::Global, 1);
                        let mut slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
                        slots.retain(|slot| slot.strong_count() != 0);
                        slots.push(Arc::downgrade(&slot));
                        local.push(LocalBuffers {
                            owner: Arc::downgrade(&self.owner),
                            slot,
                        });
                        local.len() - 1
                    });
                shared_writes::note(Scope::Striped, 1);
                f(&mut local[index]
                    .slot
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner))
            })
            .ok()
    }

    /// Lends `f` this thread's idle buffers in place. `f` runs while this
    /// thread's buffer registry is borrowed: nothing under it may create,
    /// drop or use a [`Reader`], look up a key or drop an engine, through
    /// any engine on this thread. Such a call panics with [`REENTERED`]; the check is the
    /// borrow flag test that borrowing the registry always makes.
    fn with_buffers<R>(&self, f: impl FnOnce(&mut Buffers) -> R) -> R {
        let mut f = Some(f);
        if let Some(result) = self.local(|slot| {
            let returned = IdleReturn(slot);
            let buffers = returned.0.buffers.get_or_insert_with(Buffers::default);
            f.take().expect("called once")(buffers)
        }) {
            return result;
        }
        let mut buffers = Buffers::default();
        f.take().expect("called once")(&mut buffers)
    }

    fn take(&self) -> Buffers {
        self.local(IdleBuffers::take).flatten().unwrap_or_default()
    }

    fn give(&self, mut buffers: Buffers) {
        buffers.trim();
        self.local(|slot| {
            let bytes = buffers.retained_bytes();
            slot.buffers = Some(buffers);
            slot.resize(bytes);
        });
    }

    /// Idle buffer sets on this thread.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.local(|slot| usize::from(slot.buffers.is_some()))
            .unwrap_or(0)
    }

    /// Frees every thread's idle buffers. Under [`Pool::with_buffers`] on this
    /// thread it panics with [`REENTERED`] instead of waiting for the slot
    /// that call holds.
    pub(super) fn clear(&self) {
        // An exiting thread has no registry left to borrow.
        let _ = LOCAL_BUFFERS.try_with(|local| drop(local.try_borrow_mut().expect(REENTERED)));
        let slots = self.slots.lock().unwrap_or_else(PoisonError::into_inner);
        for slot in slots.iter().filter_map(Weak::upgrade) {
            slot.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.clear();
    }
}

enum Source<'a> {
    Latest(&'a handle::Shared),
    Snapshot(&'a Snapshot),
}

/// Zero-copy reads of the latest state, from [`Engine::reader`], or of a
/// snapshot, from [`Snapshot::reader`].
///
/// A reader owns buffers reused from the calling thread and engine. Dropping
/// it returns one idle set to that thread; engine drop or thread exit frees
/// idle buffers. Decoding storage, contexts and result vectors are reused
/// without allocation. Values borrow it until its next call. `Send`, not
/// `Sync`: use one per thread; a moved reader returns buffers on its new thread.
/// Point lookups memoize up to two decoded candidate blocks in
/// their existing buffers, using immutable run identities without owning runs.
/// Any block up to the retained scratch bound (1 MiB per buffer, at most 2 MiB
/// across both point-lookup buffers per idle thread/engine set) is memoized;
/// larger single-record buffers are neither memoized nor retained when the
/// reader is dropped.
///
/// ```compile_fail,E0277
/// fn shared<T: Sync>(_: &T) {}
/// # fn f(engine: &tessera::Engine) {
/// shared(&engine.reader());
/// # }
/// ```
///
/// On a snapshot every call reads the same state. On the latest state each
/// call reads the state of its moment; a scan pins that state, as a
/// snapshot does, from the call that starts it until the reader's next call
/// or drop.
///
/// A [`Scan`] borrows its reader for its whole life, so to look keys up
/// while scanning, take a second reader of the same snapshot: both read the
/// same state.
///
/// A borrowed value lives until the reader's next call:
///
/// ```compile_fail,E0499
/// # fn f(engine: &tessera::Engine, users: &tessera::Keyspace) -> tessera::Result<()> {
/// let mut reader = engine.reader();
/// let a = reader.get(users, b"a")?;
/// let b = reader.get(users, b"b")?;
/// assert_ne!(a, b);
/// # Ok(()) }
/// ```
///
/// A reader cannot outlive the snapshot it reads:
///
/// ```compile_fail,E0505
/// # fn f(engine: &tessera::Engine) {
/// let snapshot = engine.snapshot();
/// let reader = snapshot.reader();
/// drop(snapshot);
/// drop(reader);
/// # }
/// ```
pub struct Reader<'a> {
    source: Source<'a>,
    pool: &'a Pool,
    pub(super) buffers: Buffers,
    /// The state the current latest-state scan reads.
    pinned: Option<View>,
    pictures: Option<ScanPin>,
    /// The pooled buffers' cumulative counters when this reader took them.
    #[cfg(any(test, feature = "diagnostics"))]
    initial: ReaderCounters,
    _not_sync: PhantomData<Cell<()>>,
}

impl<'a> Reader<'a> {
    pub(super) fn latest(shared: &'a handle::Shared) -> Self {
        Self::new(Source::Latest(shared), &shared.pool)
    }

    fn new(source: Source<'a>, pool: &'a Pool) -> Self {
        let reader = Self {
            source,
            pool,
            buffers: pool.take(),
            pinned: None,
            pictures: None,
            #[cfg(any(test, feature = "diagnostics"))]
            initial: ReaderCounters::default(),
            _not_sync: PhantomData,
        };
        #[cfg(any(test, feature = "diagnostics"))]
        let reader = {
            let mut reader = reader;
            reader.initial = reader.cumulative();
            reader
        };
        reader
    }

    fn release_scan(&mut self) {
        self.pinned = None;
        if let Some(pins) = self.pictures.take()
            && let Source::Latest(shared) = self.source
        {
            pins.pictures
                .put(&shared.core, self.buffers.dir_cache.as_ref().unwrap());
        }
    }

    /// The value of `key` in `keyspace`, or `None` if it is absent or
    /// deleted. It borrows the reader until its next call; a snapshot
    /// reader returns it in place, a latest-state reader copies it once.
    ///
    /// # Errors
    /// [`ErrorKind::Corruption`] for damaged data the lookup touches;
    /// [`ErrorKind::KeyspaceDropped`]; [`ErrorKind::UnknownKeyspace`] for a
    /// keyspace of another engine; [`ErrorKind::Stopped`] for a latest-state
    /// reader after [`Engine::close`].
    ///
    /// # Panics
    /// A latest-state reader panics if the state lock is poisoned.
    pub fn get(&mut self, keyspace: &Keyspace, key: &[u8]) -> Result<Option<&[u8]>> {
        self.release_scan();
        match self.source {
            Source::Latest(shared) => {
                // Keep Stopped precedence without a second check on valid reads.
                if let Err(error) = own(shared.id, keyspace) {
                    let _open = shared.enter()?;
                    return Err(error);
                }
                let partition = shared.core.partition_of(key);
                shared
                    .core
                    .get(shared, partition, keyspace, key, &mut self.buffers)
                    .map_err(|error| keyspace.named(error))
            }
            Source::Snapshot(snapshot) => {
                own(snapshot.engine, keyspace)?;
                match snapshot.view.visible(keyspace.id()) {
                    Visible::Live(runs) => Ok(snapshot
                        .view
                        .get_in(
                            keyspace.partition_of(key),
                            KeyPrefix::new(keyspace.id()),
                            runs,
                            key,
                            &mut self.buffers.logical,
                            &mut self.buffers.point,
                            snapshot.blocks.as_deref(),
                        )?
                        .map(|found| found.value)),
                    Visible::Later => Ok(None),
                    Visible::Dropped => Err(Error::keyspace_dropped(keyspace.name())),
                }
            }
        }
    }

    /// The values of `keys` in `keyspace`, one per key in input order,
    /// duplicates and misses included, all from one state. The result
    /// derefs to a slice of `Option<&[u8]>` and borrows the reader until its
    /// next call; its vector is reused across calls.
    ///
    /// Keys are looked up in sorted order, so sorted input saves a sort.
    ///
    /// # Errors
    /// As [`Reader::get`].
    ///
    /// # Panics
    /// As [`Reader::get`].
    pub fn multi_get<K: AsRef<[u8]>>(
        &mut self,
        keyspace: &Keyspace,
        keys: &[K],
    ) -> Result<MultiGet<'_>> {
        self.release_scan();
        let Buffers {
            multi,
            keys: spare_keys,
            results,
            dir_cache,
            ..
        } = &mut self.buffers;
        // Validate engine/keyspace ownership before resolving keys so rejected
        // calls neither allocate scratch nor invoke caller `AsRef` code, while
        // still resolving keys outside the admission stripe.
        match self.source {
            Source::Latest(shared) => {
                if shared.is_closed() {
                    return Err(Error::stopped());
                }
                own(shared.id, keyspace)?;
                let resolved = ResolvedKeys::new(keys, spare_keys);
                multi.route_keys(
                    &resolved.keys,
                    shared.core.partition_key,
                    shared.core.partitions.len(),
                );
                let _open = shared.enter()?;
                shared
                    .core
                    .multi_get(
                        keyspace.id(),
                        keyspace.live(),
                        &resolved.keys,
                        dir_cache,
                        multi,
                    )
                    .map_err(|error| keyspace.named(error))?;
            }
            Source::Snapshot(snapshot) => {
                own(snapshot.engine, keyspace)?;
                match snapshot.view.visible(keyspace.id()) {
                    Visible::Live(runs) => {
                        let resolved = ResolvedKeys::new(keys, spare_keys);
                        multi.lookup_view(
                            &resolved.keys,
                            &snapshot.view,
                            keyspace.partition_key(),
                            KeyPrefix::new(keyspace.id()),
                            runs,
                        )?;
                    }
                    Visible::Later => multi.prepare_empty(keys.len()),
                    Visible::Dropped => return Err(Error::keyspace_dropped(keyspace.name())),
                }
            }
        }
        let multi: &multi::Workspace = multi;
        // The vector is empty; collecting in place reuses its allocation
        // while changing its element lifetime, in safe code.
        let mut values: Vec<Option<&[u8]>> = std::mem::take(results)
            .into_iter()
            .map(|_| unreachable!("multi-get results are cleared"))
            .collect();
        values.extend(multi.found());
        Ok(MultiGet {
            values,
            spare: results,
        })
    }

    /// A scan of the live keys of `keyspace` that start with `prefix`, in
    /// ascending bytewise order. An empty prefix selects every key.
    pub fn prefix(&mut self, keyspace: &Keyspace, prefix: &[u8]) -> Scan<'_> {
        self.scan(keyspace, Bounds::Prefix(prefix))
    }

    /// A scan of the live keys of `keyspace` within `range`, in ascending
    /// bytewise order: any std range of byte-string keys, `..`, or a pair of
    /// [`Bound`]s. An empty or inverted range yields nothing.
    ///
    /// ```
    /// # let engine = tessera::Engine::in_memory(Default::default())?;
    /// # let orders = engine.keyspace("orders")?;
    /// # for i in 0..10 { orders.put(format!("order/{i}").as_bytes(), b"")?; }
    /// use std::ops::Bound::{Excluded, Unbounded};
    /// let mut reader = engine.reader();
    /// let mut scan = reader.range(&orders, b"order/2"..b"order/5");
    /// let mut keys = Vec::new();
    /// while let Some((key, _value)) = scan.next()? {
    ///     keys.push(key.to_vec());
    /// }
    /// assert_eq!(keys, [b"order/2", b"order/3", b"order/4"]);
    /// drop(scan);
    /// let mut scan = reader.range(&orders, (Excluded(b"order/8"), Unbounded));
    /// assert_eq!(scan.next()?.map(|(key, _)| key.to_vec()), Some(b"order/9".to_vec()));
    /// # Ok::<(), tessera::Error>(())
    /// ```
    pub fn range(&mut self, keyspace: &Keyspace, range: impl KeyRange) -> Scan<'_> {
        self.scan(keyspace, Bounds::Range(range.start(), range.end()))
    }

    fn scan(&mut self, keyspace: &Keyspace, bounds: Bounds<'_>) -> Scan<'_> {
        self.pinned = None;
        let Self {
            source,
            buffers,
            pinned,
            pictures,
            ..
        } = self;
        let Buffers {
            dir_cache,
            logical,
            scan_tables,
            scan_scratch,
            lower,
            upper,
            ..
        } = buffers;
        let shared = bounds.shared_prefix();
        let single_part = keyspace.scan_partition(shared);
        // Every key in bounds shares this prefix under the keyspace's filter
        // rule, so runs carrying a matching filter that rules it out are skipped.
        let prefix_probe = shared.and_then(|shared| keyspace.prefix_filter().probe(shared));
        let limit = bounds.copy_into(KeyPrefix::new(keyspace.id()), lower, upper);
        let view = match *source {
            Source::Latest(shared) if shared.core.waves.is_some() => {
                let pool = shared.core.waves.as_ref().unwrap();
                let core = &shared.core;
                let cache = core.reader_cache(dir_cache);
                let previous = pictures.take();
                cache.enter(shared).and_then(|_open| {
                    own(shared.id, keyspace)?;
                    let id = keyspace.id();
                    let pins = ScanPin::take(previous, core, pool, cache, id, single_part);
                    if !keyspace.live().load(Ordering::Acquire) {
                        return Err(Error::keyspace_dropped(keyspace.name()));
                    }
                    let pins = pictures.insert(pins);
                    Ok(Some((&pins.tables[..], &*EMPTY, pins.pictures.picture(id))))
                })
            }
            Source::Latest(shared) => shared.enter().and_then(|_open| {
                own(shared.id, keyspace)?;
                let view = match single_part {
                    Some(p) => shared.core.snapshot_partition(p),
                    None => shared.core.snapshot(),
                };
                // Pin the view only for a scan that will read it.
                if !matches!(view.visible(keyspace.id()), Visible::Live(_)) {
                    return Err(Error::keyspace_dropped(keyspace.name()));
                }
                let view = pinned.insert(view);
                let Visible::Live(runs) = view.visible(keyspace.id()) else {
                    unreachable!("checked above")
                };
                Ok(Some((&view.tables[..], runs, view.picture(limit.prefix))))
            }),
            Source::Snapshot(snapshot) => own(snapshot.engine, keyspace).and_then(|()| {
                match snapshot.view.visible(keyspace.id()) {
                    Visible::Live(runs) => {
                        let tables = match single_part {
                            Some(p) => snapshot.view.tables_for(p),
                            None => &snapshot.view.tables[..],
                        };
                        Ok(Some((tables, runs, snapshot.view.picture(limit.prefix))))
                    }
                    Visible::Later => Ok(None),
                    Visible::Dropped => Err(Error::keyspace_dropped(keyspace.name())),
                }
            }),
        };
        match view {
            Ok(Some((tables, runs, picture))) => Scan::new(
                tables,
                runs,
                picture,
                (limit, prefix_probe.as_ref()),
                logical,
                scan_tables,
                scan_scratch,
            ),
            Ok(None) => Scan::new(
                &[],
                &EMPTY,
                None,
                (limit, None),
                logical,
                scan_tables,
                scan_scratch,
            ),
            Err(error) => {
                let mut scan = Scan::new(
                    &[],
                    &EMPTY,
                    None,
                    (limit, None),
                    logical,
                    scan_tables,
                    scan_scratch,
                );
                scan.error = Some(error);
                scan
            }
        }
    }

    /// Work done by this reader, and memory held by its buffers.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn reader_counters(&self) -> ReaderCounters {
        let total = self.cumulative();
        ReaderCounters {
            blocks_loaded: total.blocks_loaded - self.initial.blocks_loaded,
            values_loaded: total.values_loaded - self.initial.values_loaded,
            decoded_bytes: total.decoded_bytes - self.initial.decoded_bytes,
            filter_probes: total.filter_probes - self.initial.filter_probes,
            filter_false_positives: total.filter_false_positives
                - self.initial.filter_false_positives,
            crc_bytes: total.crc_bytes - self.initial.crc_bytes,
            ..total
        }
    }

    /// The buffers' counters since they were created.
    #[cfg(any(test, feature = "diagnostics"))]
    fn cumulative(&self) -> ReaderCounters {
        let Buffers { logical, multi, .. } = &self.buffers;
        ReaderCounters {
            blocks_loaded: logical.blocks_loaded() + multi.blocks_loaded(),
            values_loaded: logical.values_loaded() + multi.values_loaded(),
            decoded_bytes: logical.decoded_bytes() + multi.decoded_bytes(),
            #[cfg(feature = "diagnostics")]
            filter_probes: logical.filter_probes(),
            #[cfg(not(feature = "diagnostics"))]
            filter_probes: 0,
            #[cfg(feature = "diagnostics")]
            filter_false_positives: logical.filter_false_positives(),
            #[cfg(not(feature = "diagnostics"))]
            filter_false_positives: 0,
            #[cfg(feature = "diagnostics")]
            crc_bytes: logical.crc_bytes() + multi.crc_bytes(),
            #[cfg(not(feature = "diagnostics"))]
            crc_bytes: 0,
            capacity: logical.capacity() + multi.capacity(),
            context_bytes: logical.context_bytes() + multi.context_bytes(),
        }
    }

    /// As [`ReaderDiagnostics::counters`](super::diagnostics::ReaderDiagnostics::counters).
    #[cfg(test)]
    pub(crate) fn counters(&self) -> ReaderCounters {
        self.reader_counters()
    }

    /// This reader with fresh buffers instead of pooled ones, so that its
    /// capacity reflects only its own reads.
    #[cfg(test)]
    pub(crate) fn unpooled(mut self) -> Self {
        self.buffers = Buffers::default();
        self.initial = ReaderCounters::default();
        self
    }

    /// The capacity of the vector multi-get results are collected into.
    #[cfg(test)]
    pub(crate) fn result_capacity(&self) -> usize {
        self.buffers.results.capacity()
    }

    /// The address of the value buffer, which pooling keeps.
    #[cfg(test)]
    pub(crate) fn value_buffer(&self) -> (usize, usize) {
        (
            self.buffers.value.as_ptr().addr(),
            self.buffers.value.capacity(),
        )
    }

    #[cfg(test)]
    pub(crate) fn has_cached_dirs(&self) -> bool {
        self.buffers
            .dir_cache
            .as_ref()
            .is_some_and(|cache| cache.is_populated())
    }
}

impl Drop for Reader<'_> {
    fn drop(&mut self) {
        self.release_scan();
        self.pool.give(std::mem::take(&mut self.buffers));
    }
}

impl fmt::Debug for Reader<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field(
                "source",
                &match self.source {
                    Source::Latest(_) => "latest",
                    Source::Snapshot(_) => "snapshot",
                },
            )
            .finish_non_exhaustive()
    }
}

/// Latest-state point lookup borrowing this thread's idle buffers in place.
pub(super) fn get_latest(
    shared: &handle::Shared,
    keyspace: &Keyspace,
    key: &[u8],
) -> Result<Option<Vec<u8>>> {
    let partition = shared.core.partition_of(key);
    shared.pool.with_buffers(|buffers| {
        shared
            .core
            .get(shared, partition, keyspace, key, buffers)
            .map(|found| found.map(<[u8]>::to_vec))
            .map_err(|error| keyspace.named(error))
    })
}

/// Refuses a keyspace of another engine than `engine`.
fn own(engine: u64, keyspace: &Keyspace) -> Result<()> {
    if keyspace.engine_id() == engine {
        Ok(())
    } else {
        Err(Error::unknown_keyspace(keyspace.name()))
    }
}

/// Work a reader has done and memory its buffers hold, for tools and tests.
#[cfg(any(test, feature = "diagnostics"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReaderCounters {
    /// Run blocks loaded, each a decompression for a compressed run. Memo and
    /// block-cache hits do not load a block.
    pub blocks_loaded: u64,
    /// Blocks loaded or completed with their values, not their keys alone.
    pub values_loaded: u64,
    /// Raw bytes decoded by those loads, excluding memo and block-cache hits.
    pub decoded_bytes: u64,
    /// Bloom-filter probes by point reads, including probes that rule a run
    /// out. Scans and multi-gets are excluded.
    pub filter_probes: u64,
    /// Point-read filter probes that passed the Bloom filter yet found no
    /// matching key in the run.
    pub filter_false_positives: u64,
    /// Bytes hashed by CRC-32 checks while decoding compressed frames.
    pub crc_bytes: u64,
    /// Owned decoded-block capacity retained, excluding shared block bytes.
    /// Point lookups keep two blocks whatever the number of runs; scans keep
    /// one per group of key-disjoint runs.
    pub capacity: usize,
    /// Bytes held by Zstandard decompression contexts, outside the Rust heap.
    pub context_bytes: usize,
}

/// The values of one [`Reader::multi_get`], one per key in input order.
/// Derefs to `[Option<&[u8]>]`: index it, iterate it, take its `len`. It
/// borrows the reader, which takes no other call while it lives. It hands
/// its vector back to the reader when dropped, so the borrow lasts until it
/// goes out of scope, not just until its last use: drop it before the
/// reader's next call in the same scope.
///
/// ```compile_fail,E0499
/// # fn f(engine: &tessera::Engine, users: &tessera::Keyspace) -> tessera::Result<()> {
/// let mut reader = engine.reader();
/// let values = reader.multi_get(users, &[b"a", b"b"])?;
/// reader.get(users, b"c")?;
/// assert!(values[0].is_none());
/// # Ok(()) }
/// ```
pub struct MultiGet<'r> {
    values: Vec<Option<&'r [u8]>>,
    spare: &'r mut Vec<Option<&'static [u8]>>,
}

impl<'r> Deref for MultiGet<'r> {
    type Target = [Option<&'r [u8]>];

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl<'a, 'r> IntoIterator for &'a MultiGet<'r> {
    type Item = &'a Option<&'r [u8]>;
    type IntoIter = std::slice::Iter<'a, Option<&'r [u8]>>;

    fn into_iter(self) -> Self::IntoIter {
        self.values.iter()
    }
}

impl Drop for MultiGet<'_> {
    fn drop(&mut self) {
        self.values.clear();
        *self.spare = std::mem::take(&mut self.values)
            .into_iter()
            .map(|_| unreachable!("multi-get results were cleared"))
            .collect();
    }
}

impl fmt::Debug for MultiGet<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.values.iter()).finish()
    }
}

/// A key range for [`Reader::range`]: `a..b`, `a..=b`, `a..`, `..b`,
/// `..=b`, `..`, or a `(Bound, Bound)` pair, over any `K: AsRef<[u8]>`
/// such as byte-string literals, slices and vectors. Both ends of one range
/// have the same type, so mixed lengths of literals need slices:
/// `&b"a"[..]..&b"bc"[..]`. Sealed: no other type implements it.
///
/// ```compile_fail,E0277
/// struct Mine;
/// impl tessera::KeyRange for Mine {
///     fn start(&self) -> std::ops::Bound<&[u8]> { std::ops::Bound::Unbounded }
///     fn end(&self) -> std::ops::Bound<&[u8]> { std::ops::Bound::Unbounded }
/// }
/// ```
pub trait KeyRange: sealed::Sealed {
    /// The lower bound.
    fn start(&self) -> Bound<&[u8]>;
    /// The upper bound.
    fn end(&self) -> Bound<&[u8]>;
}

mod sealed {
    #[allow(unnameable_types)]
    pub trait Sealed {}
}

macro_rules! key_range {
    ($($ty:ty => |$r:ident| $start:expr, $end:expr;)*) => {$(
        impl<K: AsRef<[u8]>> sealed::Sealed for $ty {}
        impl<K: AsRef<[u8]>> KeyRange for $ty {
            #[allow(unused_variables)]
            fn start(&self) -> Bound<&[u8]> {
                let $r = self;
                $start
            }
            #[allow(unused_variables)]
            fn end(&self) -> Bound<&[u8]> {
                let $r = self;
                $end
            }
        }
    )*};
}

key_range! {
    ops::Range<K> => |r| Bound::Included(r.start.as_ref()), Bound::Excluded(r.end.as_ref());
    ops::RangeInclusive<K> => |r| Bound::Included(r.start().as_ref()), Bound::Included(r.end().as_ref());
    ops::RangeFrom<K> => |r| Bound::Included(r.start.as_ref()), Bound::Unbounded;
    ops::RangeTo<K> => |r| Bound::Unbounded, Bound::Excluded(r.end.as_ref());
    ops::RangeToInclusive<K> => |r| Bound::Unbounded, Bound::Included(r.end.as_ref());
    (Bound<K>, Bound<K>) => |r| r.0.as_ref().map(AsRef::as_ref), r.1.as_ref().map(AsRef::as_ref);
}

impl sealed::Sealed for ops::RangeFull {}
impl KeyRange for ops::RangeFull {
    fn start(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
    fn end(&self) -> Bound<&[u8]> {
        Bound::Unbounded
    }
}

/// What a scan was asked for.
enum Bounds<'a> {
    Prefix(&'a [u8]),
    Range(Bound<&'a [u8]>, Bound<&'a [u8]>),
}

impl<'a> Bounds<'a> {
    /// Bytes every key within the bounds starts with: the prefix, or the
    /// longest common prefix of two range bounds, since any key ordered
    /// between two keys sharing a prefix shares it too.
    fn shared_prefix(&self) -> Option<&'a [u8]> {
        match *self {
            Bounds::Prefix(prefix) => Some(prefix),
            Bounds::Range(
                Bound::Included(lo) | Bound::Excluded(lo),
                Bound::Included(hi) | Bound::Excluded(hi),
            ) => {
                let shared = lo.iter().zip(hi).take_while(|(a, b)| a == b).count();
                Some(&lo[..shared])
            }
            Bounds::Range(..) => None,
        }
    }

    /// Copies the bounds into the reader's buffers, for the scan to borrow.
    /// An upper bound longer than any key is cut to [`MAX_KEY_LEN`] bytes,
    /// inclusive, which admits the same keys.
    fn copy_into<'r>(
        &self,
        keyspace: KeyPrefix,
        lower: &'r mut Vec<u8>,
        upper: &'r mut Vec<u8>,
    ) -> Limit<'r> {
        lower.clear();
        upper.clear();
        match *self {
            Bounds::Prefix(prefix) => {
                lower.extend_from_slice(prefix);
                Limit {
                    prefix: keyspace,
                    start: lower,
                    after: false,
                    end: End::Prefix,
                    upper,
                }
            }
            Bounds::Range(start, end) => {
                let after = matches!(start, Bound::Excluded(_));
                if let Bound::Included(key) | Bound::Excluded(key) = start {
                    lower.extend_from_slice(key);
                }
                let end = match end {
                    Bound::Unbounded => End::Unbounded,
                    Bound::Included(key) | Bound::Excluded(key) if key.len() > MAX_KEY_LEN => {
                        upper.extend_from_slice(&key[..MAX_KEY_LEN]);
                        End::Through
                    }
                    Bound::Included(key) => {
                        upper.extend_from_slice(key);
                        End::Through
                    }
                    Bound::Excluded(key) => {
                        upper.extend_from_slice(key);
                        End::Below
                    }
                };
                Limit {
                    prefix: keyspace,
                    start: lower,
                    after,
                    end,
                    upper,
                }
            }
        }
    }
}

/// Where a scan ends, beside its start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// Keys starting with the start key.
    Prefix,
    Unbounded,
    /// Keys below the upper key.
    Below,
    /// Keys up to and including the upper key.
    Through,
}

/// A scan's bounds, borrowed from the reader's buffers.
#[derive(Clone, Copy)]
struct Limit<'r> {
    /// The keyspace's prefix of the memtables' keys.
    prefix: KeyPrefix,
    /// The first key, or the prefix.
    start: &'r [u8],
    /// Whether `start` itself is excluded.
    after: bool,
    end: End,
    upper: &'r [u8],
}

impl Limit<'_> {
    fn admits(&self, key: &[u8]) -> bool {
        match self.end {
            End::Prefix => key.starts_with(self.start),
            End::Unbounded => true,
            End::Below => key < self.upper,
            End::Through => key <= self.upper,
        }
    }
}

/// A directory with no runs, for scans that read nothing.
static EMPTY: LazyLock<RunDirectory> = LazyLock::new(RunDirectory::empty);

/// The next memtable record in `limit`, with the keyspace prefix removed.
fn next_within<'a>(records: &mut Records<'a>, limit: &Limit<'_>) -> Option<Record<'a>> {
    let record = records.next()?;
    let key = record.key.strip_prefix(limit.prefix.as_bytes())?;
    limit.admits(key).then_some(Record { key, ..record })
}

type TableCursor<'a> = (Records<'a>, Record<'a>);

/// A lending scan of live keys in ascending order, each once with its
/// latest value, from [`Reader::prefix`] or [`Reader::range`]. Each record
/// borrows the scan until the next step:
///
/// ```compile_fail,E0499
/// # fn f(engine: &tessera::Engine, users: &tessera::Keyspace) -> tessera::Result<()> {
/// let mut reader = engine.reader();
/// let mut scan = reader.prefix(users, b"");
/// let first = scan.next()?;
/// let second = scan.next()?;
/// assert_ne!(first, second);
/// # Ok(()) }
/// ```
///
/// It merges the memtables with the runs: a memtable's update beats older
/// tables and the runs, so a deletion there hides the key, and no value is
/// copied.
pub struct Scan<'r> {
    /// Each table's records and the next of them, newest table first.
    pub(super) tables: Vec<TableCursor<'r>>,
    spare_tables: &'r mut Vec<TableCursor<'static>>,
    runs: Lower<'r>,
    /// Whether the record the runs stand on has been used.
    runs_stale: bool,
    limit: Limit<'r>,
    /// An excluded start the runs have not passed yet.
    skip: Option<&'r [u8]>,
    /// A failure found before the first step, returned by every step.
    error: Option<Error>,
}

enum Lower<'a> {
    Runs(LogicalCursor<'a>),
    Picture(catalog::read::Scan<'a>),
    Empty,
}

impl Lower<'_> {
    fn advance(&mut self) -> Result<(), ReadError> {
        match self {
            Self::Runs(r) => r.advance(),
            Self::Picture(scan) => {
                while scan.advance()? && scan.head().is_some_and(|(_, _, delete)| delete) {}
                Ok(())
            }
            Self::Empty => Ok(()),
        }
    }
    fn live_key(&self, limit: &Limit<'_>) -> Option<&[u8]> {
        match self {
            Self::Runs(r) => r.live_key(),
            Self::Picture(scan) => scan.head().map(|h| h.0).filter(|key| limit.admits(key)),
            Self::Empty => None,
        }
    }
    fn live(&mut self) -> Result<Option<LiveRecord<'_>>, ReadError> {
        match self {
            Self::Runs(r) => r.live(),
            Self::Picture(scan) => {
                let Record {
                    key,
                    seq,
                    value: Value::Bytes(value),
                } = scan.record()?
                else {
                    unreachable!("deletions skipped")
                };
                Ok(Some(LiveRecord { key, seq, value }))
            }
            Self::Empty => Ok(None),
        }
    }
}

impl<'r> Scan<'r> {
    /// Starts a scan of `tables`, newest first, and `runs` within `limit`,
    /// where every key matches `prefix_probe`, if known.
    fn new(
        tables: &'r [Arc<FrozenMemtable>],
        runs: &'r RunDirectory,
        picture: Option<&'r catalog::Picture>,
        (limit, prefix_probe): (Limit<'r>, Option<&crate::run::PrefixProbe>),
        logical: &'r mut LogicalWorkspace,
        spare_tables: &'r mut Vec<TableCursor<'static>>,
        scratch: &'r mut Option<Box<catalog::read::Scratch>>,
    ) -> Self {
        let mut error = None;
        let cursor = if let Some(pic) = picture {
            match catalog::read::Scan::new(
                pic,
                limit.start,
                &mut logical.merge,
                scratch.get_or_insert_default(),
            ) {
                Ok(scan) => Lower::Picture(scan),
                Err(e) => {
                    error = Some(ReadError::from(e).into());
                    Lower::Empty
                }
            }
        } else {
            let mut cursor = LogicalCursor::grouped(runs, runs.groups(), logical);
            // A failed seek is repeated by the first read of the cursor.
            let _ = match limit.end {
                End::Prefix => cursor.seek_prefix(limit.start, prefix_probe),
                End::Unbounded => cursor.seek_range(limit.start, Bound::Unbounded, prefix_probe),
                End::Below => {
                    cursor.seek_range(limit.start, Bound::Excluded(limit.upper), prefix_probe)
                }
                End::Through => {
                    cursor.seek_range(limit.start, Bound::Included(limit.upper), prefix_probe)
                }
            };
            Lower::Runs(cursor)
        };
        let skip = limit.after.then_some(limit.start);
        let mut cursors: Vec<TableCursor<'r>> = std::mem::take(spare_tables);
        cursors.extend(tables.iter().filter_map(|table| {
            let mut records = table.iter_from_in(limit.prefix.key(limit.start));
            let mut head = next_within(&mut records, &limit);
            if head.is_some_and(|record| Some(record.key) == skip) {
                head = next_within(&mut records, &limit);
            }
            head.map(|record| (records, record))
        }));
        Self {
            tables: cursors,
            spare_tables,
            runs: cursor,
            runs_stale: true,
            limit,
            skip,
            error,
        }
    }

    /// The next live key and its value, or `None` at the end; after the end
    /// it keeps returning `None`.
    ///
    /// # Errors
    /// [`ErrorKind::Corruption`] for damaged data the scan touches;
    /// [`ErrorKind::KeyspaceDropped`], [`ErrorKind::UnknownKeyspace`] or
    /// [`ErrorKind::Stopped`] as for [`Reader::get`], from every step.
    /// Discard the scan after an error.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<(&[u8], &[u8])>> {
        if let Some(error) = &self.error {
            return Err(Error::new(error.kind(), error.to_string()));
        }
        Ok(self.next_record()?.map(|record| (record.key, record.value)))
    }

    /// The next live record, with its sequence number.
    pub(super) fn next_record(&mut self) -> Result<Option<LiveRecord<'_>>, ReadError> {
        loop {
            if self.runs_stale {
                self.runs.advance()?;
                if let Some(skip) = self.skip.take()
                    && self.runs.live_key(&self.limit) == Some(skip)
                {
                    self.runs.advance()?;
                }
                self.runs_stale = false;
            }
            let run_key = self.runs.live_key(&self.limit);
            let smallest = self
                .tables
                .iter()
                .map(|(_, head)| head.key)
                .chain(run_key)
                .min();
            let Some(key) = smallest else {
                return Ok(None);
            };

            self.runs_stale = run_key == Some(key);
            // The newest table holding the key decides it; every table
            // holding it moves past it, and exhausted tables drop out.
            let mut decided = None;
            self.tables.retain_mut(|(records, head)| {
                if head.key == key {
                    decided.get_or_insert(*head);
                    match next_within(records, &self.limit) {
                        Some(next) => {
                            *head = next;
                            true
                        }
                        None => false,
                    }
                } else {
                    true
                }
            });

            match decided {
                Some(Record {
                    key,
                    seq,
                    value: Value::Bytes(value),
                }) => return Ok(Some(LiveRecord { key, seq, value })),
                Some(_) => {}
                None => return self.runs.live(),
            }
        }
    }
}

impl Drop for Scan<'_> {
    fn drop(&mut self) {
        self.tables.clear();
        // All borrowed cursors are gone. Vec's in-place collection reuses the
        // empty allocation while changing its element lifetime, in safe code.
        *self.spare_tables = std::mem::take(&mut self.tables)
            .into_iter()
            .map(|_| unreachable!("scan cursors were cleared"))
            .collect();
    }
}

impl fmt::Debug for Scan<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan").finish_non_exhaustive()
    }
}

const _: () = {
    const fn send_sync<T: Send + Sync>() {}
    const fn send<T: Send>() {}
    send_sync::<Snapshot>();
    send::<Reader<'static>>();
    send::<MultiGet<'static>>();
};
