//! Opening and validating a committed checkpoint.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A recovered engine core and the checkpoint's metadata.
pub(in crate::engine) type Recovered = (Core, Option<Vec<u8>>);

#[cfg(test)]
thread_local! {
    static FAIL_SPAWN: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

fn spawn_validator<'scope, 'env, F, T>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    path: &Path,
    f: F,
) -> Result<std::thread::ScopedJoinHandle<'scope, T>, OpenError>
where
    F: FnOnce() -> T + Send + 'scope,
    T: Send + 'scope,
{
    #[cfg(test)]
    if FAIL_SPAWN.with(|fail| match fail.get() {
        Some(0) => {
            fail.set(None);
            true
        }
        Some(n) => {
            fail.set(Some(n - 1));
            false
        }
        None => false,
    }) {
        return Err(OpenError::Io {
            path: path.to_owned(),
            error: io::Error::other("injected spawn failure"),
        });
    }
    std::thread::Builder::new()
        .spawn_scoped(scope, f)
        .map_err(|error| OpenError::Io {
            path: path.to_owned(),
            error,
        })
}

/// `read` of each item on up to `threads` workers, each holding one item at
/// a time, in item order. Once one fails, workers take no further items, so
/// every result is present up to the first failure, which is the lowest
/// failing item's, and some after it are `None`.
fn read_in_order<I: Sync, T: Send>(
    items: &[I],
    threads: usize,
    path: &Path,
    read: impl Fn(&I) -> Result<T, OpenError> + Sync,
) -> Result<Vec<Option<Result<T, OpenError>>>, OpenError> {
    let workers = threads.min(items.len());
    if workers <= 1 {
        let mut failed = false;
        return Ok(items
            .iter()
            .map(|item| {
                (!failed).then(|| {
                    let result = read(item);
                    failed = result.is_err();
                    result
                })
            })
            .collect());
    }
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let work = || {
        let mut done = Vec::new();
        while !failed.load(Ordering::Acquire) {
            let at = next.fetch_add(1, Ordering::AcqRel);
            let Some(item) = items.get(at) else { break };
            let result = read(item);
            if result.is_err() {
                failed.store(true, Ordering::Release);
            }
            done.push((at, result));
        }
        done
    };
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            handles.push(spawn_validator(scope, path, work)?);
        }
        let mut results: Vec<_> = items.iter().map(|_| None).collect();
        for handle in handles {
            for (at, result) in handle.join().unwrap() {
                results[at] = Some(result);
            }
        }
        Ok(results)
    })
}

/// Recovers the checkpoint `CURRENT` names in `dir`, which the caller has
/// locked, without rewriting checkpoint data and with no fallback; sequences
/// continue after its ceiling. Returns `None` if `dir` has no `CURRENT`.
pub(in crate::engine) fn recover(
    dir: &Path,
    options: &Options,
) -> Result<Option<Recovered>, OpenError> {
    let current = dir.join(CURRENT);
    match fs::metadata(&current) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(OpenError::Io {
                path: current,
                error,
            });
        }
    }
    let mut loaded = load(dir, options)?;
    let metadata = loaded.metadata.take();
    Ok(Some((loaded.into_core(options)?, metadata)))
}

fn read_error(path: &Path) -> impl FnOnce(io::Error) -> OpenError + '_ {
    move |error: io::Error| match error.kind() {
        io::ErrorKind::NotFound => OpenError::Corrupt {
            path: path.to_owned(),
            damage: Damage::Missing,
        },
        _ => OpenError::Io {
            path: path.to_owned(),
            error,
        },
    }
}

/// One recovered keyspace.
struct LoadedKeyspace {
    active_dictionary: Option<Arc<crate::run::SharedDictionary>>,
    prefix_filter: crate::PrefixFilter,
    id: u32,
    name: String,
    runs: Vec<(usize, u64, SharedRun)>,
}

/// A committed checkpoint, checked in full before starting any worker.
pub(super) struct Loaded {
    manifest_path: PathBuf,
    catalog: Vec<u8>,
    waiting: crate::run::waiting::persist::Files,
    pub(super) ceiling: u64,
    metadata: Option<Vec<u8>>,
    next_run_id: u64,
    next_keyspace: u32,
    keyspaces: Vec<LoadedKeyspace>,
    /// The table files' cohorts, oldest first.
    tables: Vec<RecoveredCohort>,
    pool: ChunkPool,
}

impl Loaded {
    pub(super) fn into_core(self, options: &Options) -> Result<Core, OpenError> {
        {
            let mut ids = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner);
            ids.1 = ids.1.max(self.next_run_id);
        }
        let core = Core::with_pool(options, self.pool);
        let mut stripes = Vec::new();
        let mut recovered = Vec::with_capacity(self.keyspaces.len());
        for keyspace in self.keyspaces {
            let name: Arc<str> = Arc::from(keyspace.name);
            let space = KeyspaceState::new(Arc::clone(&name), keyspace.prefix_filter);
            space.dictionaries.state.lock().unwrap().active = keyspace.active_dictionary;
            stripes.push((keyspace.id, keyspace.runs));
            recovered.push((keyspace.id, name, space));
        }
        {
            core.writes.last_seq.store(self.ceiling, Ordering::Release);
            let mut parts = core.write_all_partitions();
            for (slot, part) in parts.iter_mut().enumerate() {
                part.last_seq = self.ceiling;
                core.partitions[slot].commits.start_at(self.ceiling);
                part.active = crate::memtable::Memtable::in_pool_slot(
                    options.memtable_size,
                    Some(self.ceiling),
                    &core.chunks,
                    slot,
                );
            }
            let mut state = core.write_shared();
            state.next_keyspace = self.next_keyspace;
            for (id, name, space) in recovered {
                state.names.insert(name, id);
                state.keyspaces.insert(id, space);
            }
            state.live_ids = state.keyspaces.keys().copied().collect();

            drop(state);
            // The checkpoint's unflushed cohorts return frozen, under their
            // IDs, for the flush worker to publish once it starts.
            for cohort in self.tables {
                assert_eq!(cohort.tables.len(), parts.len(), "one table per partition");
                (core.cohorts).restore(
                    cohort.id,
                    cohort.tables.into_boxed_slice(),
                    cohort.accepted,
                );
            }
        }
        core.waves
            .restore(&core, &self.catalog, stripes, self.waiting)
            .ok_or_else(|| corrupt(&self.manifest_path, Damage::Order))?;
        room(&core.chunks, options, 0)?;
        Ok(core)
    }
}

pub(super) fn room(pool: &ChunkPool, options: &Options, extra: usize) -> Result<(), OpenError> {
    if let Some(limit) = options.memory_limit
        && pool.ledger().totals().used().saturating_add(extra) > limit
    {
        return Err(OpenError::MemoryLimit(limit));
    }
    Ok(())
}

pub(super) fn corrupt(path: &Path, damage: Damage) -> OpenError {
    OpenError::Corrupt {
        path: path.to_owned(),
        damage,
    }
}

/// Reads `path` if it holds at most `max` bytes. A longer file is damage,
/// found before anything is allocated for it.
pub(super) fn read_bounded(path: &Path, max: u64) -> Result<Vec<u8>, OpenError> {
    let file = File::open(path).map_err(read_error(path))?;
    let len = file.metadata().map_err(read_error(path))?.len();
    let too_long = |found| {
        corrupt(
            path,
            Damage::Length {
                expected: max,
                found,
            },
        )
    };
    if len > max {
        return Err(too_long(len));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    file.take(max.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(read_error(path))?;
    if bytes.len() as u64 > max {
        return Err(too_long(bytes.len() as u64));
    }
    Ok(bytes)
}

/// CURRENT's generation and checked manifest, bounded before allocation.
pub(super) fn committed_manifest(dir: &Path) -> Result<(PathBuf, PathBuf, Manifest), OpenError> {
    read_manifest(dir, None)
}

fn read_manifest(
    dir: &Path,
    limit: Option<usize>,
) -> Result<(PathBuf, PathBuf, Manifest), OpenError> {
    let current = dir.join(CURRENT);
    let bytes = read_bounded(&current, CURRENT_LEN as u64)?;
    let generation = decode_current(&bytes).map_err(|damage| corrupt(&current, damage))?;
    let path = checkpoint_dir(dir, generation);
    let manifest_path = path.join(MANIFEST);
    let mut file = File::open(&manifest_path).map_err(read_error(&manifest_path))?;
    let found = file.metadata().map_err(read_error(&manifest_path))?.len();
    // The version is checked first, so that a manifest of another version
    // reports its version rather than its length.
    let mut header = [0u8; MANIFEST_HEADER_LEN];
    let head = found.min(MANIFEST_HEADER_LEN as u64) as usize;
    file.read_exact(&mut header[..head])
        .map_err(read_error(&manifest_path))?;
    if head >= 16 {
        check_version(&header).map_err(|damage| corrupt(&manifest_path, damage))?;
    }
    if found < (MANIFEST_HEADER_LEN + 4) as u64 {
        return Err(corrupt(
            &manifest_path,
            Damage::Length {
                expected: (MANIFEST_HEADER_LEN + 4) as u64,
                found,
            },
        ));
    }
    let expected = Lengths::of(&header)
        .file_len()
        .map_err(|damage| corrupt(&manifest_path, damage))?;
    if found != expected {
        return Err(corrupt(&manifest_path, Damage::Length { expected, found }));
    }
    if let Some(limit) = limit
        && expected.saturating_mul(3) > limit as u64
    {
        return Err(OpenError::MemoryLimit(limit));
    }
    let mut bytes = Vec::with_capacity(usize::try_from(expected).map_err(|_| {
        corrupt(
            &manifest_path,
            Damage::Length {
                expected: usize::MAX as u64,
                found,
            },
        )
    })?);
    bytes.extend_from_slice(&header);
    file.take(expected - MANIFEST_HEADER_LEN as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(read_error(&manifest_path))?;
    let manifest = Manifest::decode(&bytes).map_err(|damage| corrupt(&manifest_path, damage))?;
    if manifest.generation != generation {
        return Err(corrupt(
            &manifest_path,
            Damage::Generation {
                expected: generation,
                found: manifest.generation,
            },
        ));
    }
    Ok((path, manifest_path, manifest))
}

fn read_run(
    dir: &Path,
    entry: &RunEntry,
    options: Option<&Options>,
    pool: &ChunkPool,
    dictionaries: &HashMap<u64, Arc<crate::run::SharedDictionary>>,
) -> Result<(Run<Vec<u8>>, u64), OpenError> {
    let file = dir.join(RUNS).join(run_name(entry.id));
    let mut data = read_bounded(&file, entry.len)?;
    if data.len() as u64 != entry.len {
        return Err(corrupt(
            &file,
            Damage::Length {
                expected: entry.len,
                found: data.len() as u64,
            },
        ));
    }
    // The manifest checked that the run leaves room for the trailer.
    let filter_at = entry.run_len as usize;
    let filter_end = data.len() - 4;
    let filters = &data[filter_at..filter_end];
    if crc(&[filters]).to_le_bytes() != data[filter_end..] {
        return Err(corrupt(&file, Damage::FilterChecksum));
    }
    if crc(&[&data]) != entry.sum {
        return Err(corrupt(&file, Damage::Checksum));
    }
    let (words, fixed) = filters.split_at(filters.len() - (super::write::FILTER_TRAILER_LEN - 4));
    let tag = u64::from_le_bytes(fixed[..8].try_into().unwrap());
    let key_filter_len = u32::from_le_bytes(fixed[8..].try_into().unwrap()) as usize;
    if key_filter_len > words.len() {
        return Err(corrupt(
            &file,
            Damage::Length {
                expected: words.len() as u64,
                found: key_filter_len as u64,
            },
        ));
    }
    let words = words.to_vec();
    data.truncate(filter_at);
    let dictionary = dictionaries.get(&entry.dictionary);
    if let Some(options) = options {
        // A tiny compressed file can contain a very large single record.
        // Checking frame headers also checks the dictionary ID.
        let largest = crate::run::RunView::open(&data)
            .and_then(|mut view| {
                view.dictionary = dictionary.map(Arc::as_ref);
                view.largest_block_len()
            })
            .map_err(|error| corrupt(&file, Damage::Run(error)))?;
        room(pool, options, data.capacity() + 2 * words.len() + largest)?;
    }
    let (keys, prefix) = words.split_at(key_filter_len);
    let filters = crate::run::PersistedFilters { keys, prefix, tag };
    Run::recover_persisted(data, filters, pool, dictionary.cloned())
        .map_err(|error| corrupt(&file, Damage::Run(error)))
}

fn validation_threads(options: &Options, cpus: usize) -> usize {
    if options.memory_limit.is_some() {
        1
    } else {
        options.background_threads.max(cpus.clamp(1, 4))
    }
}

/// Reads and checks exactly CURRENT's generation under LOCK.
pub(super) fn load(dir: &Path, options: &Options) -> Result<Loaded, OpenError> {
    let (_, manifest_path, manifest) = read_manifest(dir, options.memory_limit)?;
    let pool = ChunkPool::with_slots(
        free_reserve(options.memory_limit),
        options.partition_count() + 1,
    );
    if let Some(limit) = options.memory_limit {
        pool.limit_arena(limit, options.partition_count());
    }
    let _scratch = (options.memory_limit.is_some()).then(|| {
        let bytes = manifest.catalog.len()
            + manifest.runs.len() * (size_of::<RunEntry>() + size_of::<Published>())
            + manifest.waiting.len() * size_of::<WaitingEntry>()
            + manifest.metadata.as_ref().map_or(0, Vec::len);
        pool.ledger()
            .charge(crate::ledger::Account::BuildWorkspace, bytes)
    });
    let mut dictionaries = HashMap::new();
    for entry in manifest.keyspaces.iter().flat_map(|s| &s.dictionaries) {
        if dictionaries.contains_key(&entry.id) {
            return Err(corrupt(&manifest_path, Damage::Order));
        }
        let path = dir.join(DICTS).join(format!("{:016x}", entry.id));
        room(&pool, options, entry.len as usize * 2)?;
        let bytes = read_bounded(&path, entry.len as u64)?;
        if bytes.len() != entry.len as usize || crc(&[&bytes]) != entry.sum {
            return Err(corrupt(&path, Damage::Checksum));
        }
        let dictionary = recover_dictionary(&bytes, entry.id, Arc::clone(pool.ledger()))
            .ok_or_else(|| corrupt(&path, Damage::Dictionary))?;
        dictionaries.insert(entry.id, dictionary);
    }
    let mut runs_by_keyspace =
        vec![Vec::<(usize, u64, SharedRun)>::new(); manifest.keyspaces.len()];
    let mut records = 0u64;
    let mut backings: HashMap<u128, Run<Vec<u8>>> = HashMap::new();
    let threads = validation_threads(
        options,
        std::thread::available_parallelism().map_or(1, usize::from),
    );
    // Slices of one flush share a file: each file is read once, in parallel.
    let mut seen = HashSet::new();
    let files: Vec<&RunEntry> = (manifest.runs.iter())
        .filter(|entry| seen.insert(entry.id))
        .collect();
    let mut read = read_in_order(&files, threads, &manifest_path, |entry| {
        room(&pool, options, (entry.len as usize).saturating_mul(2))?;
        let bounded = (options.memory_limit.is_some()).then_some(options);
        read_run(dir, entry, bounded, &pool, &dictionaries)
    })?
    .into_iter();
    for entry in &manifest.runs {
        let file = dir.join(RUNS).join(run_name(entry.id));
        // Decoding checked that the keyspace is listed.
        let at = manifest
            .keyspaces
            .binary_search_by_key(&entry.keyspace, |keyspace| keyspace.id)
            .map_err(|_| {
                corrupt(
                    &manifest_path,
                    Damage::UnknownKeyspace { id: entry.keyspace },
                )
            })?;
        let runs = &mut runs_by_keyspace[at];
        let (mut run, max_seq) = if let Some(backing) = backings.get(&entry.id) {
            (backing.clone(), backing.max_seq())
        } else {
            // Results are consumed in order, so a failure returns first.
            let (run, max_seq) = read
                .next()
                .flatten()
                .expect("only files after a failure are skipped")?;
            records += run.len() as u64;
            backings.insert(entry.id, run.clone());
            (run, max_seq)
        };
        if max_seq > manifest.last_seq
            || entry
                .seq_override
                .is_some_and(|seq| seq > manifest.last_seq)
        {
            return Err(corrupt(
                &file,
                Damage::Sequence {
                    seq: max_seq.max(entry.seq_override.unwrap_or(0)),
                    ceiling: manifest.last_seq,
                },
            ));
        }
        if let Some(seq) = entry.seq_override {
            if max_seq != 0 {
                return Err(corrupt(&file, Damage::Order));
            }
            run.set_seq_override(seq);
        }
        if let Some((min, max)) = &entry.bounds {
            run.restore_slice(min.clone(), max.clone())
                .map_err(|error| corrupt(&file, Damage::Run(error)))?;
        }
        let Some(range) = run.key_range() else {
            return Err(corrupt(&file, Damage::Order));
        };
        if runs.last().is_some_and(|(level, tag, previous)| {
            *level == entry.level
                && (entry.level > 0 || *tag == entry.flush)
                && previous.run.key_range().unwrap().max >= range.min
        }) {
            return Err(corrupt(&file, Damage::Order));
        }
        let _ = run.checkpoint(|| entry.id).1.set(entry.sum);
        runs.push((
            entry.level,
            entry.flush,
            Arc::new(Published {
                id: entry.id,
                checkpoint_crc: OnceLock::from(entry.sum),
                run,
            }),
        ));
    }
    let mut waiting = crate::run::waiting::persist::Files::default();
    for w in &manifest.waiting {
        let path = dir.join(RUNS).join(run_name(w.id));
        room(&pool, options, (w.len as usize).saturating_mul(2))?;
        let bytes = read_bounded(&path, w.len)?;
        if bytes.len() as u64 != w.len || crc(&[&bytes]) != w.sum {
            return Err(corrupt(&path, Damage::Checksum));
        }
        waiting
            .restore(&pool, &dictionaries, w.id, w.records as usize, w.sum, bytes)
            .ok_or_else(|| corrupt(&path, Damage::Order))?;
        records += w.records;
    }
    // Validate independent streams once their shared value sources are
    // present. A limited open uses one decoder and no page cache.
    let streams: Vec<_> = manifest.waiting.iter().filter(|w| w.records != 0).collect();
    let available = options
        .memory_limit
        .map(|limit| limit.saturating_sub(pool.ledger().totals().used()));
    for result in read_in_order(&streams, threads, &manifest_path, |w| {
        use crate::run::waiting::persist::{ValidationError, validate};
        validate(&waiting.keys[&w.id], available).map_err(|e| match e {
            ValidationError::Memory => OpenError::MemoryLimit(options.memory_limit.unwrap()),
            ValidationError::Data => corrupt(&dir.join(RUNS).join(run_name(w.id)), Damage::Order),
        })
    })? {
        result.expect("only streams after a failure are skipped")?;
    }
    if records != manifest.records {
        return Err(corrupt(
            &manifest_path,
            Damage::Records {
                expected: manifest.records,
                found: records,
            },
        ));
    }
    let tables = recover_tables(dir, &manifest, options, &pool)?;
    let keyspaces = manifest
        .keyspaces
        .into_iter()
        .zip(runs_by_keyspace)
        .map(|(keyspace, runs)| LoadedKeyspace {
            active_dictionary: dictionaries.get(&keyspace.active_dictionary).cloned(),
            prefix_filter: keyspace.prefix_filter,
            id: keyspace.id,
            name: keyspace.name,

            runs,
        })
        .collect();
    Ok(Loaded {
        manifest_path,
        catalog: manifest.catalog,
        waiting,
        ceiling: manifest.last_seq,
        metadata: manifest.metadata,
        next_run_id: manifest.next_run_id,
        next_keyspace: manifest.next_keyspace,
        keyspaces,
        tables,
        pool,
    })
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;
