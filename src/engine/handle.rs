//! Engine and keyspace handles: lifecycle, the directory lock, keyspaces,
//! writes, checkpoints and statistics.

use super::*;

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::thread::JoinHandle;

/// The largest checkpoint metadata, 16 MiB.
pub const MAX_METADATA_LEN: usize = 16 << 20;

/// The longest keyspace name, in bytes.
pub const MAX_KEYSPACE_NAME_LEN: usize = 64;

/// Engines in this process, numbered so that a handle can tell its own.
static ENGINE_IDS: AtomicU64 = AtomicU64::new(1);

/// Number of cache-line-isolated open-state stripes so concurrent operations do
/// not bounce a single `RwLock<bool>` cache line across CPU clusters.
pub(super) const OPEN_STRIPES: usize = 16;

static NEXT_OPEN_STRIPE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    static THREAD_OPEN_STRIPE: usize =
        NEXT_OPEN_STRIPE.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % OPEN_STRIPES;
}

/// The calling thread's stripe, fixed for its lifetime.
pub(super) fn open_stripe() -> usize {
    THREAD_OPEN_STRIPE.with(|&stripe| stripe)
}

/// 128-byte aligned to avoid false sharing on both 64-byte and 128-byte cache
/// line architectures (such as Apple Silicon).
#[repr(align(128))]
struct OpenStripe(RwLock<bool>);

/// Everything the handles of one engine share. Dropping it, when the last
/// [`Engine`] and [`Keyspace`] handle is dropped, stops the workers and
/// releases the directory lock.
pub(super) struct Shared {
    pub(super) core: Arc<Core>,
    pub(super) id: u64,
    dir: Option<PathBuf>,
    /// Holds `dir/LOCK` until the engine closes.
    lock: Mutex<Option<DirectoryLock>>,
    workers: Mutex<Vec<JoinHandle<()>>>,
    /// Writes, keyspace operations and checkpoints hold one stripe until
    /// they finish, including time spent outside the partition locks.
    /// Close takes them all exclusively before draining latest readers.
    open: Box<[OpenStripe; OPEN_STRIPES]>,
    /// Latest readers check this under their own gates. Close sets it
    /// while holding all stripes.
    closed: std::sync::atomic::AtomicBool,
    /// The metadata of the latest committed checkpoint.
    metadata: Mutex<Option<Vec<u8>>>,
    #[cfg(feature = "diagnostics")]
    pub(super) last_checkpoint: Mutex<Option<CheckpointReport>>,
}

/// Unlock explicitly: a forked child can still share the file description.
struct DirectoryLock(File);

impl DirectoryLock {
    fn open(dir: &Path, create: bool) -> Result<Option<Self>> {
        let file = OpenOptions::new()
            .create(create)
            .truncate(false)
            .write(true)
            .open(dir.join(checkpoint::LOCK));
        match file {
            Err(e) if !create && e.kind() == io::ErrorKind::NotFound => Ok(None),
            result => Self::take(dir, result).map(Some),
        }
    }

    fn take(dir: &Path, file: io::Result<File>) -> Result<Self> {
        let locked = || {
            let message = format!("{} is locked by another engine or process", dir.display());
            Error::new(ErrorKind::Locked, message).at(dir)
        };
        let failed = |e| Error::io("cannot lock", e).at(dir);
        let file = match file {
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => return Err(locked()),
            result => result.map_err(failed)?,
        };
        match file.try_lock() {
            Ok(()) => Ok(Self(file)),
            Err(TryLockError::WouldBlock) => Err(locked()),
            Err(TryLockError::Error(error)) => Err(failed(error)),
        }
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

impl Shared {
    /// Reports whether [`Engine::close`] has already committed the closed state.
    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Route before admission: a custom rule can wait for close, which
    /// needs every stripe. Enter afterwards to observe a racing close.
    pub(super) fn enter_key(&self, key: &[u8]) -> Result<(usize, RwLockReadGuard<'_, bool>)> {
        let partition = self.core.partition_of(key);
        Ok((partition, self.enter()?))
    }

    /// Admits an operation while the engine is open, until the guard drops.
    pub(super) fn enter(&self) -> Result<RwLockReadGuard<'_, bool>> {
        super::shared_writes::note(super::Scope::Striped, 1);
        let open = self.open[open_stripe()]
            .0
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if *open {
            Ok(open)
        } else {
            Err(Error::stopped())
        }
    }

    fn enter_name(&self, name: &str) -> Result<RwLockReadGuard<'_, bool>> {
        let open = self.enter()?;
        if !valid_name(name) {
            return Err(invalid_name(name));
        }
        Ok(open)
    }

    fn stop_workers(&self) -> Result<(), BackgroundError> {
        let mut workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        self.core.waves.stop();
        for handle in workers.drain(..) {
            let _ = handle.join();
        }
        self.core.waves.verdict()
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.core.stop_writers();
        let _ = self.stop_workers();
        self.core.reader_pool.clear();
        let caches = self
            .core
            .reader_caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for cache in caches.iter().filter_map(Weak::upgrade) {
            *cache.pins.lock().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }
}

/// An engine: a cheap, cloneable handle to one RAM-first store of
/// keyspaces. All clones share it; it runs until [`Engine::close`] or until
/// the last `Engine` and [`Keyspace`] handle is dropped. `Send + Sync`.
///
/// Only [`Engine::checkpoint`] and [`Engine::checkpoint_with`] save user
/// data. Closing or dropping the engine discards unsaved changes.
///
/// Methods that take the engine's state lock panic if a panic poisoned it;
/// see [Panics](crate#panics).
#[derive(Clone)]
pub struct Engine {
    pub(super) core: Arc<Core>,
    pub(super) shared: Arc<Shared>,
}

impl Engine {
    /// Opens a store or starts empty. Use [`Engine::open_existing`] if the
    /// store must already have a committed checkpoint.
    ///
    /// Creates `dir` if needed and holds its exclusive `LOCK` until close.
    /// Keep the path stable. Recovery checks the generation named by
    /// `CURRENT` and never falls back to an earlier one. **Without `CURRENT`
    /// the engine starts empty**, even if data files remain in the directory.
    /// A later checkpoint can remove those files.
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for invalid options (checked before touching
    /// `dir`);
    /// [`ErrorKind::MemoryLimit`] if the checkpoint and the buffers to read
    /// it do not fit the memory limit;
    /// [`ErrorKind::Locked`] if another engine or process holds the lock;
    /// [`ErrorKind::Corruption`] if a checkpoint file fails its checks or has
    /// a format this version does not read, or if a referenced file is missing;
    /// [`ErrorKind::Io`] for other filesystem errors or if a
    /// worker thread cannot start. A failed open leaves no worker running
    /// and releases the lock.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Engine> {
        Self::open_dir(dir.as_ref(), options, true)
    }

    /// Opens a store only if it has a committed checkpoint. Opening and
    /// closing a new store without taking a checkpoint leaves no `CURRENT`.
    ///
    /// # Errors
    /// [`ErrorKind::NotFound`] if `dir` is missing, is a file or has no
    /// `CURRENT`. In that case nothing is created. Otherwise the same errors
    /// as [`Engine::open`], including [`ErrorKind::Corruption`] for a damaged
    /// checkpoint.
    pub fn open_existing(dir: impl AsRef<Path>, options: Options) -> Result<Engine> {
        Self::open_dir(dir.as_ref(), options, false)
    }

    fn open_dir(dir: &Path, options: Options, create: bool) -> Result<Engine> {
        options.validate()?;
        let missing = || {
            let message = format!("no committed checkpoint in {}", dir.display());
            Error::new(ErrorKind::NotFound, message).at(dir)
        };
        if create {
            checkpoint::create_dir(dir)
                .map_err(|error| Error::io("cannot create or sync", error).at(dir))?;
        } else {
            let current = dir.join(checkpoint::CURRENT);
            match current.try_exists() {
                Ok(true) => {}
                Ok(false) => return Err(missing()),
                Err(e) if e.kind() == io::ErrorKind::NotADirectory => return Err(missing()),
                Err(e) => return Err(Error::io("cannot read", e).at(current)),
            }
        }
        let lock = DirectoryLock::open(dir, create)?;
        let (core, metadata) = match checkpoint::recover(dir, &options)? {
            Some(recovered) => recovered,
            None if create => (Core::new(&options), None),
            None => return Err(missing()),
        };
        let engine = Self::start(core, &options, Some(dir.to_owned()), metadata)?;
        // A copy can omit LOCK. Create it only after recovery and startup
        // succeed. If another opener got there first, discard our view.
        let lock = match lock {
            Some(lock) => lock,
            None => DirectoryLock::take(dir, File::create_new(dir.join(checkpoint::LOCK)))?,
        };
        *engine.shared.lock.lock().unwrap() = Some(lock);
        Ok(engine)
    }

    /// Starts an empty engine with no directory. [`Engine::checkpoint`]
    /// fails with [`ErrorKind::Config`].
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for invalid options; [`ErrorKind::Io`] if a
    /// worker thread cannot start.
    pub fn in_memory(options: Options) -> Result<Engine> {
        options.validate()?;
        let core = Core::new(&options);
        Self::start(core, &options, None, None)
    }

    /// Starts the workers of `core`. On failure nothing is left running.
    pub(super) fn start(
        core: Core,
        _options: &Options,
        dir: Option<PathBuf>,
        metadata: Option<Vec<u8>>,
    ) -> Result<Engine> {
        let core = Arc::new(core);
        let shared = Arc::new(Shared {
            core: Arc::clone(&core),
            id: ENGINE_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dir,
            lock: Mutex::new(None),
            workers: Mutex::default(),
            open: Box::new(std::array::from_fn(|_| OpenStripe(RwLock::new(true)))),
            closed: std::sync::atomic::AtomicBool::new(false),
            metadata: Mutex::new(metadata),
            #[cfg(feature = "diagnostics")]
            last_checkpoint: Mutex::new(None),
        });
        // On failure, dropping `shared` stops what has started.
        let mut workers = shared.workers.lock().unwrap();
        for index in 0..core.background_threads {
            let worker = waves::start(core.clone(), index)
                .map_err(|error| Error::io("cannot start a background worker", error))?;
            workers.push(worker);
        }
        drop(workers);
        Ok(Engine { core, shared })
    }

    /// Returns the keyspace `name`, creating it with default [`KeyspaceOptions`]
    /// if it does not exist. If it already exists (including after reopen),
    /// its [`KeyspaceOptions`] stay unchanged. Names are 1 to
    /// [`MAX_KEYSPACE_NAME_LEN`] bytes of ASCII letters, digits, `_`, `.` and
    /// `-`, compared exactly. An engine holds at most 4096 live keyspaces. A
    /// checkpoint saves the keyspaces live at the instant it captures.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a name outside the rules, or when
    /// creating the keyspace would exceed the limit; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    pub fn keyspace(&self, name: &str) -> Result<Keyspace> {
        self.open_keyspace(name, None)
    }

    /// Returns the keyspace `name` with `options`, creating it if it does not
    /// exist or replacing its options if it does.
    ///
    /// Replacing [`KeyspaceOptions::prefix_filter`] applies to later builds
    /// and scans; runs built under an earlier rule keep their filters, ignored
    /// under the new rule, until compaction rewrites them. The options are
    /// saved with the keyspace in checkpoints. Read them back with
    /// [`Keyspace::options`].
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for an invalid name, invalid options (such
    /// as [`PrefixFilter::Segments`] or [`PrefixFilter::SegmentsUpTo`] with
    /// `count == 0`), or when creating the
    /// keyspace would exceed the limit; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    pub fn keyspace_with(&self, name: &str, options: KeyspaceOptions) -> Result<Keyspace> {
        self.open_keyspace(name, Some(options.prefix_filter))
    }

    fn lookup(&self, name: &str) -> Option<Keyspace> {
        let state = self.core.read_shared();
        let &id = state.names.get(name)?;
        Some(self.handle(id, &state.keyspaces[&id]))
    }

    fn open_keyspace(&self, name: &str, filter: Option<PrefixFilter>) -> Result<Keyspace> {
        let _open = self.shared.enter_name(name)?;
        if let Some(rule) = filter {
            rule.validate()?;
        } else if let Some(space) = self.lookup(name) {
            return Ok(space);
        }

        // Another caller may have created the name since the lookup.
        let mut state = self.core.write_shared();
        if let Some(&id) = state.names.get(name) {
            let space = &state.keyspaces[&id];
            if let Some(rule) = filter {
                space.prefix_filter.store(rule.tag(), Ordering::Release);
            }
            return Ok(self.handle(id, space));
        }
        let id = state.create_keyspace(
            name,
            filter.unwrap_or_default(),
            &self.core.gates.dir_version,
        )?;
        Ok(self.handle(id, &state.keyspaces[&id]))
    }

    /// Returns the keyspace `name` if it exists, and `None` otherwise; unlike
    /// [`Engine::keyspace`], it never creates one. A keyspace exists from its
    /// creation until it is dropped, and after a reopen if the recovered
    /// checkpoint holds it. Names follow the rules of [`Engine::keyspace`].
    ///
    /// ```
    /// # use tessera::{Engine, Options};
    /// let engine = Engine::in_memory(Options::default())?;
    /// assert!(engine.existing_keyspace("users")?.is_none());
    /// engine.keyspace("users")?;
    /// assert!(engine.existing_keyspace("users")?.is_some());
    /// # Ok::<(), tessera::Error>(())
    /// ```
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a name outside the rules;
    /// [`ErrorKind::Stopped`] after [`Engine::close`].
    pub fn existing_keyspace(&self, name: &str) -> Result<Option<Keyspace>> {
        let _open = self.shared.enter_name(name)?;
        Ok(self.lookup(name))
    }

    fn handle(&self, id: u32, space: &KeyspaceState) -> Keyspace {
        Keyspace {
            shared: Arc::clone(&self.shared),
            id,
            name: Arc::clone(&space.name),
            live: Arc::clone(&space.live),
            prefix_filter: Arc::clone(&space.prefix_filter),
        }
    }

    /// The names of the live keyspaces, in bytewise order.
    pub fn keyspaces(&self) -> Vec<String> {
        let state = self.core.read_shared();
        state.names.keys().map(|name| name.to_string()).collect()
    }

    /// Drops keyspace `name` and its data, and returns whether it existed.
    ///
    /// Its handles, and batches naming it, then fail with
    /// [`ErrorKind::KeyspaceDropped`]; snapshots taken before keep reading
    /// it. The name can be created again, as a distinct keyspace that
    /// handles of the dropped one do not reach. A checkpoint that already
    /// captured the keyspace keeps it. Save another checkpoint to persist the drop.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a name outside the rules;
    /// [`ErrorKind::Stopped`] after [`Engine::close`].
    pub fn drop_keyspace(&self, name: &str) -> Result<bool> {
        let _open = self.shared.enter_name(name)?;
        Ok(self.core.drop_keyspace(name))
    }

    /// Applies every operation of `batch` atomically: a read sees all of it
    /// or none, and a failed write applies none. Later operations on one key
    /// win. An empty batch changes nothing.
    ///
    /// A large batch of strictly ascending keys, or any batch charged over
    /// [`Options::memtable_size`], is built into runs outside partition locks,
    /// though publication can wait for earlier writes and block overlapping keys.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a key over [`MAX_KEY_LEN`], a value
    /// over [`MAX_VALUE_LEN`] or a record charged more than
    /// [`Options::memtable_size`]; [`ErrorKind::MemoryLimit`] when admission
    /// cannot reclaim memory; [`ErrorKind::KeyspaceDropped`] or
    /// [`ErrorKind::UnknownKeyspace`] for a keyspace of the batch;
    /// [`ErrorKind::Corruption`] if a worker reports damaged runs during
    /// admission. [`ErrorKind::Background`] indicates a worker failure such
    /// as a repeated panic, or a panic in the writer applying this group.
    /// Returns [`ErrorKind::Stopped`] after [`Engine::close`].
    ///
    /// # Panics
    /// Panics if the state lock is poisoned or a synchronous build panics.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        let _open = self.shared.enter()?;
        batch.check_engine(self.shared.id)?;
        self.core.write_batch(batch)?;
        Ok(())
    }

    /// Applies independent operations in parts. Each part is atomic.
    /// Operations on one key apply in batch order. Other writes may run
    /// between parts. A read, [`Snapshot`] or checkpoint can see a later
    /// operation without an earlier one on another key. Use [`Engine::write`]
    /// when operations must become visible together.
    ///
    /// Success means all operations applied. An empty batch changes nothing.
    /// On failure the applied operations need not form a prefix. Retrying
    /// the whole batch could overwrite intervening writes.
    ///
    /// # Errors
    /// As [`Engine::write`]. The call stops at the first part that fails;
    /// [`Error::unapplied_indices`] gives the positions in `batch` it did
    /// not apply, every one if the batch failed its checks of keys, values,
    /// records and keyspaces, which precede any write.
    ///
    /// # Panics
    /// As [`Engine::write`].
    ///
    /// ```
    /// use tessera::{Engine, Options, WriteBatch};
    ///
    /// let engine = Engine::in_memory(Options::default())?;
    /// let events = engine.keyspace("events")?;
    /// let mut batch = WriteBatch::new();
    /// let mut retry = Vec::new();
    /// for i in 0..16u32 {
    ///     batch.put(&events, &i.to_be_bytes(), b"seen");
    /// }
    /// if let Err(error) = engine.write_each(&batch) {
    ///     retry.extend_from_slice(error.unapplied_indices());
    /// }
    /// assert!(retry.is_empty());
    /// # Ok::<(), tessera::Error>(())
    /// ```
    pub fn write_each(&self, batch: &WriteBatch) -> Result<()> {
        let all = |error: Error| error.with_unapplied((0..batch.len()).collect());
        if batch.multi_partition {
            let _open = self.shared.enter().map_err(all)?;
            batch.check_engine(self.shared.id).map_err(all)?;
            if let Some(result) = self.core.write_each(batch) {
                return result
                    .map_err(|(error, unapplied)| Error::from(error).with_unapplied(unapplied));
            }
        }
        self.write(batch).map_err(all)
    }

    /// A reader of the latest state: each call sees the state of its moment.
    /// Use a [`Snapshot`] when several calls must agree. Take one per thread.
    pub fn reader(&self) -> Reader<'_> {
        Reader::latest(&self.shared)
    }

    /// A consistent view of every keyspace now, holding no lock. Writes,
    /// flushes and compactions continue; the snapshot keeps the sources it
    /// sees until it is dropped. See [Snapshots](crate#snapshots).
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot::new(self.core.snapshot(), &self.shared)
    }

    /// Commits a checkpoint of every keyspace into [`Engine::path`], keeping
    /// the metadata of the committed checkpoint on disk, if it had any. See
    /// [Checkpoints](crate#checkpoints). A checkpoint can omit writes
    /// that finish during its file I/O. It never advances application
    /// offsets on its own.
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for an in-memory engine, [`ErrorKind::Stopped`]
    /// after [`Engine::close`], [`ErrorKind::Corruption`] for a damaged
    /// `CURRENT` or committed manifest, or [`ErrorKind::Background`] if an
    /// earlier panic stopped background work. Filesystem errors give
    /// [`ErrorKind::Io`]. See [`Error::checkpoint_committed`] for the commit
    /// outcome.
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn checkpoint(&self) -> Result<()> {
        self.commit(None)
    }

    /// Commits a checkpoint as [`Engine::checkpoint`] does, with
    /// `metadata`, at most [`MAX_METADATA_LEN`] bytes, in the same atomic
    /// commit. An empty slice saves `Some(empty)`. See [`Engine::metadata`]
    /// for the effect of a failed checkpoint.
    ///
    /// To match an input offset to the saved state, pause relevant writers
    /// from before choosing the offset until this call returns. The engine
    /// captures the state during the call. With concurrent writers, store
    /// each offset in the same [`WriteBatch`] as the data it describes.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for metadata over the limit; otherwise
    /// as [`Engine::checkpoint`].
    ///
    /// # Panics
    /// As [`Engine::checkpoint`].
    pub fn checkpoint_with(&self, metadata: &[u8]) -> Result<()> {
        self.commit(Some(metadata))
    }

    fn commit(&self, metadata: Option<&[u8]>) -> Result<()> {
        let _open = self.shared.enter()?;
        let Some(dir) = &self.shared.dir else {
            return Err(Error::new(
                ErrorKind::Config,
                "an in-memory engine has no directory to checkpoint into",
            ));
        };
        let _serial = self.core.lock_checkpointing();
        // A plain checkpoint carries the metadata on disk, not this engine's
        // copy, which a commit of unknown outcome may have left behind.
        let mut carried = None;
        let request = match metadata {
            Some(metadata) => checkpoint::Metadata::New(metadata),
            None => checkpoint::Metadata::Carried(&mut carried),
        };
        let result = self.core.checkpoint_into(dir, request);
        let committed_report = match &result {
            Ok(report) => Some(*report),
            Err(error) => error.committed_report(),
        };
        if let Some(_report) = committed_report {
            *self
                .shared
                .metadata
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = match metadata {
                Some(metadata) => Some(metadata.to_vec()),
                None => carried,
            };
            #[cfg(feature = "diagnostics")]
            {
                *self
                    .shared
                    .last_checkpoint
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(_report);
            }
        }
        result.map(|_| ())
    }

    /// Metadata of the last checkpoint recovered or confirmed by this engine,
    /// or `None` if absent. After an unconfirmed commit this can lag the
    /// metadata on disk. See [`Error::checkpoint_committed`].
    pub fn metadata(&self) -> Option<Vec<u8>> {
        self.shared
            .metadata
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Samples memory and storage. Charges can change while sampling.
    /// Storage figures cover published files and exclude memtables. Shared
    /// files count once, including records outside the visible ranges.
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn stats(&self) -> Stats {
        let state = self.core.read_shared();
        let usage = self.core.usage_stats(&state);
        let keyspaces: Vec<_> = state
            .names
            .values()
            .map(|&id| self.core.space_stats(id, &state.keyspaces[&id]))
            .collect();
        let stored_bytes = keyspaces.iter().map(|ks| ks.stored_bytes).sum();
        let logical_bytes = keyspaces.iter().map(|ks| ks.logical_bytes).sum();
        let blocks = self.core.blocks.as_ref().map(|cache| cache.stats());
        Stats {
            memory_used: usage.used,
            memory_limit: self.core.memory_limit,
            stored_bytes,
            logical_bytes,
            snapshot_bytes: usage.snapshots + self.core.waves.retained().bytes,
            block_cache_hits: blocks.map_or(0, |b| b.hits),
            block_cache_misses: blocks.map_or(0, |b| b.misses),
            block_cache_bytes: blocks.map_or(0, |b| b.bytes),
            keyspaces,
        }
    }

    /// The path passed to [`Engine::open`], or `None` for an in-memory engine.
    pub fn path(&self) -> Option<&Path> {
        self.shared.dir.as_deref()
    }

    /// Cancels waiting writers, drains admitted operations, stops workers
    /// and releases the directory lock. Closing takes no checkpoint.
    ///
    /// New writes, latest reads, keyspace lookups and changes,
    /// [`Keyspace::stats`] and checkpoints fail with [`ErrorKind::Stopped`].
    /// Existing scans and snapshots keep working. [`Engine::snapshot`],
    /// [`Engine::stats`], [`Engine::keyspaces`] and [`Engine::metadata`]
    /// remain available through other handles.
    ///
    /// # Errors
    /// Only the first close reports worker errors. [`ErrorKind::Background`]
    /// indicates a worker panic, [`ErrorKind::Corruption`] a failed
    /// compaction still awaiting a report. The engine closes in either case.
    pub fn close(self) -> Result<()> {
        self.close_with(|_| {})
    }

    pub(super) fn close_with(self, mut on_stripe: impl FnMut(usize)) -> Result<()> {
        self.core.stop_writers();
        let first = {
            let mut guards = std::array::from_fn::<_, OPEN_STRIPES, _>(|i| {
                on_stripe(i);
                self.shared.open[i]
                    .0
                    .write()
                    .unwrap_or_else(PoisonError::into_inner)
            });
            if *guards[0] {
                self.shared
                    .closed
                    .store(true, std::sync::atomic::Ordering::Release);
                for guard in &mut guards {
                    **guard = false;
                }
                true
            } else {
                false
            }
        };
        // Registration precedes checking closed under the reader's
        // own gate. Registrations missed here therefore see closed.
        for cache in self.core.live_readers() {
            drop(cache.reading.lock().unwrap_or_else(PoisonError::into_inner));
        }
        let stopped = self.shared.stop_workers();
        drop(
            self.shared
                .lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        if first { Ok(stopped?) } else { Ok(()) }
    }
}

impl fmt::Debug for Engine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = f.debug_struct("Engine");
        out.field("path", &self.shared.dir);
        match self.core.shared.try_read() {
            Ok(state) => {
                let names: Vec<&str> = state
                    .keyspaces
                    .values()
                    .map(|space| space.name.as_ref())
                    .collect();
                out.field("keyspaces", &names);
            }
            Err(std::sync::TryLockError::WouldBlock) => {
                out.field("keyspaces", &"<locked>");
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                out.field("keyspaces", &"<poisoned>");
            }
        }
        out.finish_non_exhaustive()
    }
}

/// Whether `name` follows the keyspace name rules.
pub(super) fn valid_name(name: &str) -> bool {
    (1..=MAX_KEYSPACE_NAME_LEN).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

fn invalid_name(name: &str) -> Error {
    Error::new(
        ErrorKind::InvalidInput,
        format!(
            "keyspace name {name:?} must be 1 to {MAX_KEYSPACE_NAME_LEN} bytes of ASCII \
             letters, digits, '_', '.' and '-'"
        ),
    )
}

/// A named keyspace of an [`Engine`]: a cheap, cloneable handle. Keys are
/// independent across keyspaces. A handle keeps its engine running, as an
/// [`Engine`] handle does. `Send + Sync`.
#[derive(Clone)]
pub struct Keyspace {
    shared: Arc<Shared>,
    id: u32,
    name: Arc<str>,
    live: Arc<std::sync::atomic::AtomicBool>,
    prefix_filter: Arc<std::sync::atomic::AtomicU64>,
}

impl Keyspace {
    /// The keyspace's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns a copy of the keyspace's current options, including changes
    /// made through other handles with [`Engine::keyspace_with`]. Prefix
    /// lengths and segment counts above `u32::MAX` are stored at that limit.
    pub fn options(&self) -> KeyspaceOptions {
        KeyspaceOptions {
            prefix_filter: self.prefix_filter(),
        }
    }

    pub(super) fn id(&self) -> u32 {
        self.id
    }

    /// The engine's partition rule.
    pub(super) fn partition_key(&self) -> PartitionKey {
        self.shared.core.partition_key
    }

    /// The keyspace's current prefix filter rule.
    pub(super) fn prefix_filter(&self) -> PrefixFilter {
        PrefixFilter::from_tag(
            self.prefix_filter
                .load(std::sync::atomic::Ordering::Acquire),
        )
        .expect("valid keyspace prefix filter tag")
    }

    pub(super) fn partition_of(&self, key: &[u8]) -> usize {
        self.shared.core.partition_of(key)
    }

    pub(super) fn scan_partition(&self, prefix: Option<&[u8]>) -> Option<usize> {
        self.shared.core.scan_partition(prefix)
    }

    pub(super) fn engine_id(&self) -> u64 {
        self.shared.id
    }

    pub(super) fn shared_name(&self) -> Arc<str> {
        Arc::clone(&self.name)
    }

    pub(super) fn live(&self) -> &std::sync::atomic::AtomicBool {
        &self.live
    }

    pub(super) fn shared_live(&self) -> Arc<std::sync::atomic::AtomicBool> {
        Arc::clone(&self.live)
    }

    /// Names this keyspace in a dropped-keyspace error.
    fn named(&self, error: UpdateError) -> Error {
        match error {
            UpdateError::KeyspaceDropped => Error::keyspace_dropped(&self.name),
            other => other.into(),
        }
    }

    /// Sets `key` to `value`.
    ///
    /// # Errors
    /// As [`Engine::write`].
    ///
    /// # Panics
    /// As [`Engine::write`].
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.update(key, Value::Bytes(value))
    }

    /// Deletes `key`. Deleting a missing key succeeds.
    ///
    /// # Errors
    /// As [`Engine::write`].
    ///
    /// # Panics
    /// As [`Engine::write`].
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.update(key, Value::Tombstone)
    }

    fn update(&self, key: &[u8], value: Value<'_>) -> Result<()> {
        let (partition, _open) = self.shared.enter_key(key)?;
        self.shared
            .core
            .update(partition, self.id, &self.live, key, value)
            .map_err(|error| self.named(error))?;
        Ok(())
    }

    /// The latest value of `key`, copied, or `None` if it is absent or
    /// deleted. Reuses this thread's [`Reader`] buffers; take a reader to borrow
    /// without allocating a result.
    ///
    /// # Errors
    /// [`ErrorKind::Corruption`] for damaged data the lookup touches;
    /// [`ErrorKind::KeyspaceDropped`]; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        read::get_latest(&self.shared, self, key)
    }

    /// This keyspace's figures.
    ///
    /// # Errors
    /// [`ErrorKind::KeyspaceDropped`]; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    pub fn stats(&self) -> Result<KeyspaceStats> {
        let _open = self.shared.enter()?;
        let state = self.shared.core.read_shared();
        let space = state.keyspace(self.id).map_err(|error| self.named(error))?;
        Ok(self.shared.core.space_stats(self.id, space))
    }
}

impl Core {
    fn space_stats(&self, id: u32, space: &KeyspaceState) -> KeyspaceStats {
        let (_, stored_bytes, logical_bytes) = self.storage(id, space);
        KeyspaceStats {
            name: space.name.to_string(),
            stored_bytes,
            logical_bytes,
        }
    }
}

impl fmt::Debug for Keyspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keyspace")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Memory and storage figures an application acts on, from
/// [`Engine::stats`]. Fields may be added.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Bytes charged to writer admission: memtables, runs and their filters
    /// and indexes, shared dictionaries and prepared tables, retired
    /// sources, build output, workspace (including dictionary
    /// training), unused checked-out pool capacity, record- and block-cache
    /// entries, catalog pages and idle reader buffers, including unused
    /// active memtable credit. The limit reserves space separately for free
    /// pool chunks. Measure process memory separately.
    pub memory_used: usize,
    /// [`Options::memory_limit`].
    pub memory_limit: Option<usize>,
    /// Stored bytes of every keyspace's runs, after compression, plus live
    /// keyspace dictionary bytes.
    pub stored_bytes: usize,
    /// Uncompressed key and value bytes of the records held in every
    /// keyspace's runs, including every retained version and tombstone
    /// (tombstones count their key) and excluding memtables; the sum of
    /// [`KeyspaceStats::logical_bytes`].
    pub logical_bytes: usize,
    /// Retired runs and memtables held outside the live catalog (by snapshots,
    /// scans, dropped keyspaces and transient publication cleanup); excludes
    /// retired dictionaries.
    pub snapshot_bytes: usize,
    /// Shared block cache hits. Local reuse makes no shared probe.
    pub block_cache_hits: u64,
    /// Shared block cache probes that missed.
    pub block_cache_misses: u64,
    /// The part of `memory_used` the block cache is charged.
    pub block_cache_bytes: usize,
    /// One entry per live keyspace, by name.
    pub keyspaces: Vec<KeyspaceStats>,
}

/// One keyspace's figures. Fields may be added.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct KeyspaceStats {
    /// Its name.
    pub name: String,
    /// Stored bytes of its runs, after compression, plus its live dictionary
    /// bytes; the keyspaces' figures sum to [`Stats::stored_bytes`].
    pub stored_bytes: usize,
    /// Uncompressed key and value bytes of the records held in its runs,
    /// including every retained version and tombstone (tombstones count their
    /// key) and excluding memtables; the keyspaces' figures sum to
    /// [`Stats::logical_bytes`].
    pub logical_bytes: usize,
}

const _: () = {
    const fn bounds<T: Send + Sync>() {}
    bounds::<Engine>();
    bounds::<Keyspace>();
    bounds::<PartitionKey>();
    bounds::<WriteBatch>();
    bounds::<Stats>();
};

#[cfg(test)]
mod close_tests;
#[cfg(test)]
mod fixtures;
