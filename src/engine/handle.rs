//! Engine and keyspace handles: lifecycle, the directory lock, keyspaces,
//! writes, checkpoints and statistics.

use super::*;

use std::fs::File;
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
    workers: Mutex<Workers>,
    /// Whether the engine is open. Operations hold their thread's stripe
    /// shared for their duration; closing locks every stripe exclusively to
    /// wait for in-flight operations and mark the engine closed.
    open: Box<[OpenStripe; OPEN_STRIPES]>,
    /// Set once every stripe is locked exclusively during [`Engine::close`],
    /// allowing cheap lock-free pre-checks before running caller callbacks.
    closed: std::sync::atomic::AtomicBool,
    pub(super) pool: Arc<read::Pool>,
    /// The metadata of the latest committed checkpoint.
    metadata: Mutex<Option<Vec<u8>>>,
    #[cfg(feature = "diagnostics")]
    pub(super) last_checkpoint: Mutex<Option<CheckpointReport>>,
}

/// Unlock explicitly: a forked child can still share the file description.
pub(super) struct DirectoryLock(File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

#[derive(Default)]
struct Workers {
    pool: Vec<JoinHandle<()>>,
    compaction: Option<JoinHandle<()>>,
    flush: Option<JoinHandle<()>>,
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

    /// Joins both workers, then the builder pool, reporting a worker's panic.
    fn stop_workers(&self) -> Result<(), BackgroundError> {
        let mut workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(pool) = &self.core.waves {
            pool.stop();
            for handle in workers.pool.drain(..) {
                let _ = handle.join();
            }
        }
        self.core.cohorts.stop();
        if let Some(signal) = &self.core.background {
            signal.stop();
            // Relief may be waiting on the ledger for a flush.
            self.core.resources.changed();
        }
        if let Some(handle) = workers.flush.take() {
            let _ = handle.join();
        }
        let flush_error = self.core.cohorts.failure();
        if let Some(handle) = workers.compaction.take() {
            // The thread catches its own panics, so joining cannot fail.
            let _ = handle.join();
        }
        self.core.builders.stop();
        if let Some(message) = self
            .core
            .background
            .as_ref()
            .and_then(|signal| signal.status().panic)
            .or_else(|| self.core.waves.as_ref()?.panic_message())
        {
            return Err(BackgroundError::Panicked(message));
        }
        flush_error.map_or(Ok(()), Err)
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.core.stop_writers();
        let _ = self.stop_workers();
        self.pool.clear();
        let caches = self
            .core
            .reader_caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for cache in caches.iter().filter_map(Weak::upgrade) {
            *cache.cached.lock().unwrap_or_else(PoisonError::into_inner) = None;
            *cache.pins.lock().unwrap_or_else(PoisonError::into_inner) = None;
        }
    }
}

/// An engine: a cheap, cloneable handle to one RAM-first store of
/// keyspaces. All clones share it; it runs until [`Engine::close`] or until
/// the last `Engine` and [`Keyspace`] handle is dropped. `Send + Sync`.
///
/// Nothing is written to disk except by [`Engine::checkpoint`] and
/// [`Engine::checkpoint_with`]: closing or dropping the engine loses every
/// write since the last checkpoint.
///
/// Methods that take the engine's state lock panic if a panic poisoned it;
/// see [Panics](crate#panics).
#[derive(Clone)]
pub struct Engine {
    pub(super) core: Arc<Core>,
    pub(super) shared: Arc<Shared>,
}

impl Engine {
    /// Opens the engine stored in `dir`, creating the directory and syncing
    /// its parent if it is missing: recovers the checkpoint its `CURRENT`
    /// file names, or starts empty if there is none. The engine holds
    /// `dir/LOCK` until it closes.
    ///
    /// Recovery reads and checks every file of exactly that checkpoint
    /// before it returns, and never falls back to an older one. Run, table and
    /// dictionary files left by an interrupted first checkpoint are removed by
    /// the next one.
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for invalid options (checked before touching
    /// `dir`) or a checkpoint from a different storage layout.
    /// Wave recovery can return [`ErrorKind::MemoryLimit`] if the catalog
    /// and recovery buffers exceed the limit.
    /// [`ErrorKind::Locked`] if another engine or process holds the lock;
    /// [`ErrorKind::Corruption`] if a checkpoint file fails its checks;
    /// [`ErrorKind::Io`] if the directory or a file cannot be read or a
    /// worker thread cannot start. A failed open leaves no worker running
    /// and releases the lock.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> Result<Engine> {
        let dir = dir.as_ref();
        options.validate()?;
        checkpoint::create_dir(dir)
            .map_err(|error| Error::io(dir, error, format!("cannot create {}", dir.display())))?;
        let lock = match checkpoint::lock(dir) {
            Ok(Ok(file)) => DirectoryLock(file),
            Ok(Err(())) => return Err(OpenError::Locked(dir.to_owned()).into()),
            Err(error) => {
                return Err(Error::io(
                    dir,
                    error,
                    format!("cannot lock {}", dir.display()),
                ));
            }
        };
        let (core, metadata) = match checkpoint::recover(dir, &options)? {
            Some((core, metadata)) => {
                if core.waves.is_some() != waves::enabled() {
                    return Err(OpenError::Layout.into());
                }
                (core, metadata)
            }
            None => {
                let mut core = Core::new(&options);
                if waves::enabled() {
                    core.enable_waves();
                }
                (core, None)
            }
        };
        Self::start(core, &options, Some((dir.to_owned(), lock)), metadata)
    }

    /// Starts an empty engine with no directory. [`Engine::checkpoint`]
    /// fails with [`ErrorKind::Config`].
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for invalid options; [`ErrorKind::Io`] if a
    /// worker thread cannot start.
    pub fn in_memory(options: Options) -> Result<Engine> {
        options.validate()?;
        let enabled = waves::enabled();
        let mut core = Core::new(&options);
        if enabled {
            core.enable_waves();
        }
        Self::start(core, &options, None, None)
    }

    /// Starts the workers of `core`. On failure nothing is left running.
    pub(super) fn start(
        core: Core,
        options: &Options,
        dir: Option<(PathBuf, DirectoryLock)>,
        metadata: Option<Vec<u8>>,
    ) -> Result<Engine> {
        #[cfg(test)]
        let enabled = options.background_compaction.is_some();
        #[cfg(not(test))]
        let enabled = {
            let _ = options;
            true
        };
        let core = Arc::new(core);
        let (dir, lock) = dir.unzip();
        let shared = Arc::new(Shared {
            core: Arc::clone(&core),
            id: ENGINE_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            dir,
            lock: Mutex::new(lock),
            workers: Mutex::default(),
            open: Box::new(std::array::from_fn(|_| OpenStripe(RwLock::new(true)))),
            closed: std::sync::atomic::AtomicBool::new(false),
            pool: Arc::new(read::Pool::new(core.chunks.ledger())),
            metadata: Mutex::new(metadata),
            #[cfg(feature = "diagnostics")]
            last_checkpoint: Mutex::new(None),
        });
        // On failure, dropping `shared` stops what has started.
        let mut workers = shared.workers.lock().unwrap();
        if core.waves.is_some() {
            for index in 0..core.background_threads {
                workers
                    .pool
                    .push(waves::start(core.clone(), index).map_err(OpenError::Worker)?);
            }
        } else {
            core.builders
                .start(core.background_threads)
                .map_err(OpenError::Worker)?;
            if enabled {
                workers.compaction =
                    Some(worker::start(Arc::clone(&core)).map_err(OpenError::Worker)?);
            }
            workers.flush = Some(flusher::start(Arc::clone(&core)).map_err(OpenError::Worker)?);
        }
        drop(workers);
        Ok(Engine { core, shared })
    }

    /// Returns the keyspace `name`, creating it with default [`KeyspaceOptions`]
    /// if it does not exist. If it already exists (including after reopen),
    /// its [`KeyspaceOptions`] stay unchanged. Names are 1 to
    /// [`MAX_KEYSPACE_NAME_LEN`] bytes of ASCII letters, digits, `_`, `.` and
    /// `-`, compared exactly. An engine holds at most 4096 live keyspaces. A
    /// created keyspace is durable from the next checkpoint that starts after
    /// creation returns.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a name outside the rules, or when
    /// creating the keyspace would exceed the limit; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    pub fn keyspace(&self, name: &str) -> Result<Keyspace> {
        Ok(self.open_keyspace(name, true)?.unwrap())
    }

    /// Returns the keyspace `name` with `options`, creating it if it does not
    /// exist or replacing its options if it does.
    ///
    /// Replacing [`KeyspaceOptions::prefix_filter`] applies to later builds
    /// and scans; runs built under an earlier rule keep their filters, ignored
    /// under the new rule, until compaction rewrites them. The options are
    /// saved with the keyspace in checkpoints.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for an invalid name, invalid options (such
    /// as [`PrefixFilter::Segments`] or [`PrefixFilter::SegmentsUpTo`] with
    /// `count == 0`), or when creating the
    /// keyspace would exceed the limit; [`ErrorKind::Stopped`] after
    /// [`Engine::close`].
    pub fn keyspace_with(&self, name: &str, options: KeyspaceOptions) -> Result<Keyspace> {
        let _open = self.shared.enter()?;
        if !valid_name(name) {
            return Err(invalid_name(name));
        }
        options.prefix_filter.validate()?;
        let mut state = self.core.write_shared();
        if let Some(&id) = state.names.get(name) {
            let space = state.space_mut(id);
            space.prefix_filter.store(
                options.prefix_filter.tag(),
                std::sync::atomic::Ordering::Release,
            );
            return Ok(self.handle(id, space));
        }
        let id = state.create_keyspace(
            name,
            self.core.level_ratio,
            options.prefix_filter,
            &self.core.gates.dir_version,
        )?;
        Ok(self.handle(id, &state.keyspaces[&id]))
    }

    fn open_keyspace(&self, name: &str, create: bool) -> Result<Option<Keyspace>> {
        let _open = self.shared.enter()?;
        if !valid_name(name) {
            return Err(invalid_name(name));
        }
        {
            let state = self.core.read_shared();
            match state.names.get(name) {
                None if !create => return Ok(None),
                None => {}
                Some(&id) => return Ok(Some(self.handle(id, &state.keyspaces[&id]))),
            }
        }
        let mut state = self.core.write_shared();
        if let Some(&id) = state.names.get(name) {
            return Ok(Some(self.handle(id, &state.keyspaces[&id])));
        }
        let id = state.create_keyspace(
            name,
            self.core.level_ratio,
            PrefixFilter::None,
            &self.core.gates.dir_version,
        )?;
        Ok(Some(self.handle(id, &state.keyspaces[&id])))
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
        self.open_keyspace(name, false)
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
    /// handles of the dropped one do not reach. Dropping is durable from the
    /// next checkpoint that starts after the drop returns (a checkpoint
    /// already past its cut keeps the keyspace at its cut).
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a name outside the rules;
    /// [`ErrorKind::Stopped`] after [`Engine::close`].
    pub fn drop_keyspace(&self, name: &str) -> Result<bool> {
        let _open = self.shared.enter()?;
        if !valid_name(name) {
            return Err(invalid_name(name));
        }
        Ok(self.core.drop_keyspace(name))
    }

    /// Applies every operation of `batch` atomically: a read sees all of it
    /// or none, and a failed write applies none. Later operations on one key
    /// win. An empty batch changes nothing.
    ///
    /// A large batch of strictly ascending keys, or any batch charged over
    /// [`Options::memtable_size`], is built into runs outside partition locks,
    /// so other writes and reads proceed meanwhile.
    ///
    /// # Errors
    /// [`ErrorKind::InvalidInput`] for a key over [`MAX_KEY_LEN`], a value
    /// over [`MAX_VALUE_LEN`] or a record charged more than
    /// [`Options::memtable_size`]; [`ErrorKind::MemoryLimit`] when admission
    /// cannot reclaim memory; [`ErrorKind::KeyspaceDropped`] or
    /// [`ErrorKind::UnknownKeyspace`] for a keyspace of the batch;
    /// [`ErrorKind::Corruption`] if a synchronous compaction during admission
    /// encounters damaged or conflicting runs; [`ErrorKind::Background`] if
    /// the write-queue applier running this write's group panicked;
    /// [`ErrorKind::Stopped`] after [`Engine::close`].
    ///
    /// # Panics
    /// Panics if the state lock is poisoned or a synchronous build panics.
    pub fn write(&self, batch: &WriteBatch) -> Result<()> {
        let _open = self.shared.enter()?;
        batch.check_engine(self.shared.id)?;
        self.core.write_batch(batch)?;
        Ok(())
    }

    /// Applies every operation of `batch`, but only part by part: for
    /// callers whose operations are independent, such as a replay, this
    /// lets concurrent callers proceed in parallel where [`Engine::write`]
    /// would serialize them. Operations on one key apply in batch order, and
    /// after success every operation is applied, as by [`Engine::write`].
    ///
    /// Each part, some operations of the batch that share a partition, is
    /// atomic and admitted like a write of its own. Other writes may apply
    /// between parts, and a read, [`Snapshot`] or checkpoint taken during
    /// the call may hold any parts applied so far: a later operation without
    /// an earlier one. Do not rely on a batch of any size applying whole; some
    /// do, where the engine finds [`Engine::write`]'s path cheaper. An empty
    /// batch changes nothing.
    ///
    /// Larger batches are faster than smaller ones here too.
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
    ///     retry.extend(error.unapplied_indices());
    /// }
    /// assert!(retry.is_empty());
    /// # Ok::<(), tessera::Error>(())
    /// ```
    pub fn write_each(&self, batch: &WriteBatch) -> Result<()> {
        let all = |error: Error| error.with_unapplied((0..batch.len()).collect());
        let _entered = match self.core.each_route(batch) {
            each::Route::Atomic(_entered) => return self.write(batch).map_err(all),
            each::Route::Sliced(entered) => entered,
        };
        {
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
    /// [Checkpoints](crate#checkpoints).
    ///
    /// # Errors
    /// [`ErrorKind::Config`] for an in-memory engine, [`ErrorKind::Stopped`]
    /// after [`Engine::close`], or [`ErrorKind::Corruption`] for a damaged
    /// `CURRENT` or committed manifest. On [`ErrorKind::Io`], see
    /// [`Error::checkpoint_committed`] for the commit outcome.
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn checkpoint(&self) -> Result<()> {
        self.commit(None)
    }

    /// Commits a checkpoint as [`Engine::checkpoint`] does, with
    /// `metadata`, at most [`MAX_METADATA_LEN`] bytes, in the same atomic
    /// commit. [`Engine::metadata`] returns it, then and after the engine
    /// is opened again.
    ///
    /// The metadata describes the checkpoint's state only if no write
    /// happened between choosing it and this call. To record a position in
    /// an input stream exactly under concurrent writes, write it into a
    /// keyspace in the same [`WriteBatch`] as the data.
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
            Err(CheckpointError::Io { committed, .. }) => committed.as_deref().copied(),
            Err(_) => None,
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
        result?;
        Ok(())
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

    /// Memory and storage figures an application acts on.
    ///
    /// # Panics
    /// Panics if the state lock is poisoned.
    pub fn stats(&self) -> Stats {
        let state = self.core.read_shared();
        let usage = self.core.usage_stats(&state);
        let keyspaces: Vec<_> = state
            .names
            .iter()
            .map(|(name, id)| {
                let space = &state.keyspaces[id];
                let (_, stored, logical_bytes) = self.core.storage(*id, space);
                KeyspaceStats {
                    name: name.to_string(),
                    stored_bytes: stored,
                    logical_bytes,
                }
            })
            .collect();
        let stored_bytes = keyspaces.iter().map(|ks| ks.stored_bytes).sum();
        let logical_bytes = keyspaces.iter().map(|ks| ks.logical_bytes).sum();
        let blocks = self.core.blocks.as_ref().map(|cache| cache.stats());
        Stats {
            memory_used: usage.used,
            memory_limit: self.core.memory_limit,
            stored_bytes,
            logical_bytes,
            snapshot_bytes: usage.snapshots
                + self
                    .core
                    .waves
                    .as_ref()
                    .map_or(0, |pool| pool.retained().bytes),
            block_cache_hits: blocks.map_or(0, |b| b.hits),
            block_cache_misses: blocks.map_or(0, |b| b.misses),
            block_cache_bytes: blocks.map_or(0, |b| b.bytes),
            keyspaces,
        }
    }

    /// The engine's directory, or `None` for an in-memory engine.
    pub fn path(&self) -> Option<&Path> {
        self.shared.dir.as_deref()
    }

    /// Closes the engine: cancels waiting writers, drains operations in progress,
    /// stops both workers and releases the directory lock. Writes, latest-state reads,
    /// keyspace changes and checkpoints through other handles then fail with
    /// [`ErrorKind::Stopped`]. Snapshots, and readers of them, keep working,
    /// and [`Engine::snapshot`], [`Engine::stats`], [`Engine::keyspaces`] and
    /// [`Engine::metadata`] keep answering with the state at close.
    /// It writes nothing, so writes since the last checkpoint are lost.
    /// Closing a closed engine does nothing.
    ///
    /// # Errors
    /// [`ErrorKind::Background`] if a worker panicked at any time; the
    /// engine is closed all the same.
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
        if self.core.waves.is_some() {
            // Registration precedes checking closed under the reader's
            // own gate. Registrations missed here therefore see closed.
            for cache in self.core.live_readers() {
                drop(cache.reading.lock().unwrap_or_else(PoisonError::into_inner));
            }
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
    pub(super) fn named(&self, error: Error) -> Error {
        if error.kind() == ErrorKind::KeyspaceDropped {
            Error::keyspace_dropped(&self.name)
        } else {
            error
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
            .map_err(|error| self.named(error.into()))?;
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
        let space = state
            .keyspace(self.id)
            .map_err(|error| self.named(error.into()))?;
        let (_, stored, logical_bytes) = self.shared.core.storage(self.id, space);
        Ok(KeyspaceStats {
            name: self.name.to_string(),
            stored_bytes: stored,
            logical_bytes,
        })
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
    /// and indexes, shared dictionaries and prepared tables, retained snapshot
    /// sources, real build output, admitted workspace (including dictionary
    /// training), unused checked-out pool capacity, record- and block-cache
    /// entries, directory pages and idle reader buffers, including unused
    /// active memtable credit. Free pool chunks are not charged: the limit
    /// sets a share aside for them. An admission budget, not a process
    /// memory figure.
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
    /// Point-read blocks found in the block cache, without decompressing.
    pub block_cache_hits: u64,
    /// Point-read blocks looked up in the block cache and decompressed.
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

/// Inherent forms of the diagnostics for the crate's own tests.
#[cfg(test)]
impl Engine {
    pub(crate) fn engine_stats(&self) -> EngineStats {
        self.core.stats()
    }

    pub(crate) fn flush(&self) -> Result<FlushReport, BackgroundError> {
        self.core.flush()
    }

    pub(crate) fn wait_for_compaction(&self) -> Result<(), BackgroundError> {
        self.core.complete_compaction()
    }

    pub(crate) fn background_status(&self) -> Option<BackgroundStatus> {
        self.core
            .waves
            .as_ref()
            .map(|p| p.status())
            .or_else(|| self.core.background.as_ref().map(|signal| signal.status()))
    }

    /// Writes `batch`, strictly sorted, directly into runs, returning its
    /// one publication sequence.
    pub(crate) fn ingest_sorted(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        assert!(batch.is_sorted(), "ingestion needs strictly sorted keys");
        if batch.is_empty() {
            let _parts = self.core.read_all_partitions();
            return Ok(self.core.current_seq());
        }
        let size = batch.validate(self.core.memtable_budget)?;
        self.core.ingest_batch(batch, true, size)
    }

    /// Opens or creates the keyspace the crate's tests write to.
    pub(crate) fn test_keyspace(&self) -> Keyspace {
        self.keyspace("test").unwrap()
    }

    /// Commits a checkpoint of this engine into `dir`, which nothing else
    /// holds, carrying the committed checkpoint's metadata, if any. Tests use it to move an
    /// in-memory engine onto disk; [`Engine::open`] then recovers it.
    pub(crate) fn checkpoint_to(&self, dir: &Path) -> Result<checkpoint::CheckpointReport> {
        self.checkpoint_to_with(dir, None)
    }

    /// [`Engine::checkpoint_to`] with application metadata.
    pub(crate) fn checkpoint_to_with(
        &self,
        dir: &Path,
        metadata: Option<&[u8]>,
    ) -> Result<checkpoint::CheckpointReport> {
        let _open = self.shared.enter()?;
        checkpoint::create_dir(dir)
            .map_err(|error| Error::io(dir, error, "creating the directory"))?;
        let _serial = self.core.lock_checkpointing();
        let mut carried = None;
        let request = match metadata {
            Some(metadata) => checkpoint::Metadata::New(metadata),
            None => checkpoint::Metadata::Carried(&mut carried),
        };
        Ok(self.core.checkpoint_into(dir, request)?)
    }

    /// [`Engine::write`], returning the batch's last sequence number.
    pub(crate) fn write_seq(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        self.core.write_batch(batch)
    }

    /// [`Engine::test_keyspace`], for short.
    pub(crate) fn ks(&self) -> Keyspace {
        self.test_keyspace()
    }

    /// The test keyspace's latest value of `key` and its sequence number.
    pub(crate) fn get_seq(&self, key: &[u8]) -> Option<(u64, Vec<u8>)> {
        let mut logical = LogicalWorkspace::default();
        let id = self.ks().id();
        self.core
            .snapshot()
            .get(id, key, &mut logical)
            .unwrap()
            .map(|found| (found.seq, found.value.to_vec()))
    }
}

/// Writes that return their sequence numbers, for the crate's own tests.
#[cfg(test)]
impl Keyspace {
    pub(crate) fn put_seq(&self, key: &[u8], value: &[u8]) -> Result<u64, UpdateError> {
        self.shared.core.update(
            self.partition_of(key),
            self.id,
            &self.live,
            key,
            Value::Bytes(value),
        )
    }

    pub(crate) fn delete_seq(&self, key: &[u8]) -> Result<u64, UpdateError> {
        self.shared.core.update(
            self.partition_of(key),
            self.id,
            &self.live,
            key,
            Value::Tombstone,
        )
    }
}

#[cfg(test)]
mod close_tests {
    use super::*;
    use crate::test_support::HANG_GUARD;

    #[test]
    fn custom_routing_leaves_close_stripes_free() {
        use std::cell::RefCell;

        thread_local! {
            static ENGINE: RefCell<Option<Engine>> = const { RefCell::new(None) };
            static CALLS: RefCell<Vec<(char, bool)>> = const { RefCell::new(Vec::new()) };
        }
        fn route(key: &[u8]) -> Option<usize> {
            ENGINE.with_borrow(|engine| {
                let engine = engine.as_ref().unwrap();
                let free = engine.shared.open[open_stripe()].0.try_write().is_ok();
                CALLS.with_borrow_mut(|calls| calls.push((char::from(key[0]), free)));
            });
            Some(1)
        }

        let engine = Engine::in_memory(Options {
            partitions: Some(2),
            partition_key: PartitionKey::Custom(route),
            bulk_ingest_min: Some(1),
            ..Options::default()
        })
        .unwrap();
        ENGINE.set(Some(engine.clone()));
        let ks = engine.ks();
        let mut reader = engine.reader();
        ks.get(b"a").unwrap();
        reader.get(&ks, b"b").unwrap();
        reader.multi_get(&ks, &[b"d", b"c"]).unwrap();
        ks.put(b"e", b"value").unwrap();
        ks.delete(b"f").unwrap();
        let mut batch = WriteBatch::new();
        batch.put(&ks, b"g", b"value");
        engine.write(&batch).unwrap();
        ENGINE.take();
        let expected: Vec<_> = "abdcefg".chars().map(|key| (key, true)).collect();
        assert_eq!(CALLS.take(), expected);
    }

    #[test]
    fn closing_or_dropping_unlocks_a_shared_file_description() {
        for close in [false, true] {
            let scratch = crate::test_support::Scratch::new("shared-lock-description");
            let engine = Engine::open(&scratch.0, Options::default()).unwrap();
            // Duplication shares the open file description, just as fork does
            // until the child closes it or executes another program.
            let inherited = engine
                .shared
                .lock
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .0
                .try_clone()
                .unwrap();
            assert_eq!(
                Engine::open(&scratch.0, Options::default())
                    .unwrap_err()
                    .kind(),
                ErrorKind::Locked
            );
            if close {
                engine.close().unwrap();
            } else {
                drop(engine);
            }
            let reopened = Engine::open(&scratch.0, Options::default());
            drop(inherited);
            reopened.unwrap().close().unwrap();
        }
    }
    use std::sync::mpsc;

    #[test]
    fn multi_get_resolves_keys_before_taking_open_stripe() {
        struct ClosingKey<'a> {
            bytes: &'a [u8],
            entered: mpsc::Sender<()>,
            closed: mpsc::Receiver<()>,
        }
        impl AsRef<[u8]> for ClosingKey<'_> {
            fn as_ref(&self) -> &[u8] {
                self.entered.send(()).unwrap();
                self.closed
                    .recv_timeout(HANG_GUARD)
                    .expect("close must not deadlock on multi_get key resolution");
                self.bytes
            }
        }

        let engine = Engine::in_memory(Options::default()).unwrap();
        let ks = engine.keyspace("test").unwrap();
        ks.put(b"k", b"v").unwrap();

        let (entered_tx, entered_rx) = mpsc::channel();
        let (closed_tx, closed_rx) = mpsc::channel();
        let closer_engine = engine.clone();
        let closer = std::thread::spawn(move || {
            entered_rx
                .recv_timeout(HANG_GUARD)
                .expect("multi_get should invoke AsRef before taking an open stripe");
            closer_engine.close().unwrap();
            closed_tx.send(()).unwrap();
        });

        let keys = [ClosingKey {
            bytes: b"k",
            entered: entered_tx,
            closed: closed_rx,
        }];
        let mut reader = engine.reader();
        let err = reader.multi_get(&ks, &keys).unwrap_err();
        drop(keys);
        assert_eq!(err.kind(), ErrorKind::Stopped);
        closer.join().unwrap();
    }

    #[test]
    fn rejected_multi_get_skips_key_conversion() {
        struct PanicKey;
        impl AsRef<[u8]> for PanicKey {
            fn as_ref(&self) -> &[u8] {
                panic!("key conversion should not run for a rejected multi_get");
            }
        }

        let engine = Engine::in_memory(Options::default()).unwrap();
        let other = Engine::in_memory(Options::default()).unwrap();
        let ks = engine.keyspace("test").unwrap();
        let foreign = other.keyspace("test").unwrap();
        let snap = engine.snapshot();
        engine.drop_keyspace("test").unwrap();
        let after_drop = engine.snapshot();
        let later_ks = engine.keyspace("later").unwrap();

        let mut reader = engine.reader();
        assert_eq!(
            reader.multi_get(&foreign, &[PanicKey]).unwrap_err().kind(),
            ErrorKind::UnknownKeyspace
        );

        let mut snap_reader = snap.reader();
        assert_eq!(
            snap_reader
                .multi_get(&foreign, &[PanicKey])
                .unwrap_err()
                .kind(),
            ErrorKind::UnknownKeyspace
        );
        assert_eq!(
            snap_reader.multi_get(&later_ks, &[PanicKey]).unwrap().len(),
            1
        );

        let mut dropped_reader = after_drop.reader();
        assert_eq!(
            dropped_reader
                .multi_get(&ks, &[PanicKey])
                .unwrap_err()
                .kind(),
            ErrorKind::KeyspaceDropped
        );

        drop(reader);
        engine.clone().close().unwrap();
        let mut closed_reader = engine.reader();
        assert_eq!(
            closed_reader
                .multi_get(&foreign, &[PanicKey])
                .unwrap_err()
                .kind(),
            ErrorKind::Stopped
        );
    }

    /// Close takes every open stripe in order before exposing `Stopped`,
    /// so calls meanwhile block rather than fail; a second close meanwhile
    /// returns only once the workers have stopped and the lock is released.
    #[test]
    fn concurrent_closes_hold_every_stripe_then_wait_for_workers_and_the_lock() {
        let dir = std::env::temp_dir().join(format!(
            "tessera-concurrent-close-{:032x}",
            checkpoint::new_run_id()
        ));
        let engine = Engine::open(
            &dir,
            Options {
                background_compaction: None,
                ..Options::default()
            },
        )
        .unwrap();
        let ks = engine.ks();
        ks.put(b"k", b"v").unwrap();
        drop(ks);

        let (flush_started_tx, flush_started_rx) = mpsc::channel();
        let (release_flush_tx, release_flush_rx) = mpsc::channel();
        let release_flush_rx = Mutex::new(release_flush_rx);
        *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
            flush_started_tx.send(()).unwrap();
            let _ = release_flush_rx.lock().unwrap().recv();
        }));
        {
            let mut parts = engine.core.write_all_partitions();
            engine.core.freeze_cohort(&mut parts, false, false);
        }
        flush_started_rx.recv().unwrap();

        let (c1_at_stripe1_tx, c1_at_stripe1_rx) = mpsc::channel();
        let (c1_resume_tx, c1_resume_rx) = mpsc::channel();
        let (c2_started_tx, c2_started_rx) = mpsc::channel();
        let (c2_at_last_tx, c2_at_last_rx) = mpsc::channel();
        let (c2_returned_tx, c2_returned_rx) = mpsc::channel();

        let first = engine.clone();
        let second = engine.clone();
        let reopen_dir = dir.clone();

        let (returned_early, first_result, second_result) = std::thread::scope(|scope| {
            let first_handle = scope.spawn(move || {
                first.close_with(|stripe| {
                    if stripe == 1 {
                        c1_at_stripe1_tx.send(()).unwrap();
                        c1_resume_rx.recv().unwrap();
                    }
                })
            });
            c1_at_stripe1_rx.recv().unwrap();
            // Stripe 0 is held exclusively and the later ones are still open.
            assert!(matches!(
                engine.shared.open[0].0.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
            assert!(*engine.shared.open[OPEN_STRIPES - 1].0.try_read().unwrap());
            assert!(!engine.shared.is_closed());

            let second_handle = scope.spawn(move || {
                second.close_with(|stripe| {
                    if stripe == 0 {
                        c2_started_tx.send(()).unwrap();
                    } else if stripe == OPEN_STRIPES - 1 {
                        c2_at_last_tx.send(()).unwrap();
                    }
                })?;
                let _ = c2_returned_tx.send(());
                let reopened = Engine::open(
                    &reopen_dir,
                    Options {
                        background_compaction: None,
                        ..Options::default()
                    },
                )?;
                reopened.close()
            });

            c2_started_rx.recv().unwrap();
            c1_resume_tx.send(()).unwrap();
            c2_at_last_rx.recv().unwrap();
            drop(engine.shared.open[0].0.read().unwrap());
            let returned_early = c2_returned_rx.try_recv().is_ok();
            release_flush_tx.send(()).unwrap();

            (
                returned_early,
                first_handle.join().unwrap(),
                second_handle.join().unwrap(),
            )
        });

        assert!(engine.shared.is_closed());
        for stripe in engine.shared.open.iter() {
            assert!(!*stripe.0.read().unwrap());
        }
        assert_eq!(
            engine.shared.enter().unwrap_err().kind(),
            ErrorKind::Stopped
        );
        drop(engine);
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(
            !returned_early,
            "second close returned before workers stopped and lock was released"
        );
        first_result.unwrap();
        second_result.unwrap();
    }
}
