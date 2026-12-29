//! Opening a committed checkpoint: every file of the generation CURRENT names
//! is read and checked against the manifest before the engine
//! exists. Nothing on disk changes, and there is no fallback.

use super::*;
use crate::run::waiting::persist::Files;
#[cfg(test)]
use crate::run::waiting::persist::{ValidationError, consistent, validate};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A recovered engine core and the checkpoint's metadata.
pub(in crate::engine) type Recovered = (Core, Option<Vec<u8>>);

/// Recovers the checkpoint in `dir`. The caller holds `LOCK` or, if absent,
/// must create it exclusively before using the result. Sequence numbers
/// continue after its ceiling. Returns `None` if nothing has been committed.
pub(in crate::engine) fn recover(dir: &Path, options: &Options) -> Result<Option<Recovered>> {
    open_current(dir, options).map_err(|error| name_earlier(dir, options.memory_limit, error))
}

fn open_current(dir: &Path, options: &Options) -> Result<Option<Recovered>> {
    let Some((path, manifest)) = committed_manifest(dir, options.memory_limit)? else {
        return Ok(None);
    };
    let pool = ChunkPool::with_slots(
        free_reserve(options.memory_limit),
        options.partition_count() + 1,
    );
    if let Some(limit) = options.memory_limit {
        pool.limit_arena(limit, options.partition_count());
    }
    let generation = Generation {
        dir,
        path,
        manifest,
        options,
        pool,
    };
    let contents = generation.read()?;
    let core = generation.core(contents)?;
    Ok(Some((core, generation.manifest.metadata)))
}

/// Walk even checkpoints the test never reopens, before publishing them.
#[cfg(test)]
pub(super) fn check_written(dir: &Path, number: u64) -> Result<()> {
    let (path, manifest) = read_manifest(dir, number, None)?;
    let generation = Generation {
        dir,
        path,
        manifest,
        options: &Options::default(),
        pool: ChunkPool::new(0),
    };
    generation.read().map(drop)
}

type Dictionaries = HashMap<u64, Arc<SharedDictionary>>;

/// A committed generation being opened.
struct Generation<'a> {
    dir: &'a Path,
    /// The manifest's path, blamed when files disagree with each other.
    path: PathBuf,
    manifest: Manifest,
    options: &'a Options,
    pool: ChunkPool,
}

/// What a generation's data files hold.
struct Contents {
    dictionaries: Dictionaries,
    /// Each keyspace's packed runs, in the manifest's order of keyspaces.
    runs: Vec<catalog::Runs>,
    waiting: Files,
    /// The cohorts not yet flushed, oldest first.
    tables: Vec<RecoveredCohort>,
}

impl Generation<'_> {
    fn damaged(&self, damage: Damage) -> Error {
        corrupt(&self.path, damage)
    }

    /// Refuses to go on if `extra` more bytes would exceed the memory limit.
    fn room(&self, extra: usize) -> Result<()> {
        room(&self.pool, self.options, extra)
    }

    /// Workers for reading files. Each holds a file and its decoded form at a
    /// time, which a memory limit allows only once.
    fn threads(&self) -> usize {
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        validation_threads(self.options, cpus)
    }

    fn read(&self) -> Result<Contents> {
        let manifest = &self.manifest;
        let _scratch = (self.options.memory_limit.is_some()).then(|| {
            let bytes = manifest.catalog.len()
                + manifest.runs.len() * (size_of::<RunEntry>() + size_of::<Run>())
                + manifest.views.len() * (size_of::<View>() + size_of::<(u64, Run)>())
                + manifest.waiting.len() * size_of::<WaitingEntry>()
                + manifest.metadata.as_ref().map_or(0, Vec::len);
            (self.pool.ledger()).charge(crate::ledger::Account::BuildWorkspace, bytes)
        });
        let dictionaries = self.dictionaries()?;
        let (runs, packed) = self.runs(&dictionaries)?;
        let waiting = self.waiting(&dictionaries)?;
        let found = packed
            + manifest
                .waiting
                .iter()
                .map(|file| file.records)
                .sum::<u64>();
        if found != manifest.records {
            return Err(self.damaged(Damage::Inconsistent(
                "the runs hold another number of records than the manifest says",
            )));
        }
        let tables = recover_tables(self.dir, manifest, self.options, &self.pool)?;
        Ok(Contents {
            dictionaries,
            runs,
            waiting,
            tables,
        })
    }

    fn dictionaries(&self) -> Result<Dictionaries> {
        let mut dictionaries = HashMap::new();
        for entry in (self.manifest.keyspaces.iter()).flat_map(|space| &space.dictionaries) {
            let path = FileId::Dictionary(entry.id).path(self.dir);
            self.room(entry.len as usize * 2)?;
            let bytes = read_file(&path, (entry.len.into(), entry.sum))?;
            let ledger = Arc::clone(self.pool.ledger());
            let dictionary = recover_dictionary(&bytes, entry.id, ledger).ok_or_else(|| {
                corrupt(
                    &path,
                    Damage::Inconsistent("invalid trained dictionary file"),
                )
            })?;
            dictionaries.insert(entry.id, dictionary);
        }
        Ok(dictionaries)
    }

    /// The packed runs and how many records they hold. Views of parts of one
    /// run share its file, which is read once.
    fn runs(&self, dictionaries: &Dictionaries) -> Result<(Vec<catalog::Runs>, u64)> {
        let Manifest {
            keyspaces, runs, ..
        } = &self.manifest;
        let mut read = read_in_order(runs, self.threads(), |entry| {
            let run = self.read_run(entry, dictionaries.get(&entry.dictionary))?;
            let _ = run.checkpoint(|| entry.id).1.set((entry.len, entry.sum));
            Ok(run)
        });
        let mut whole = Vec::with_capacity(runs.len());
        let mut found = vec![catalog::Runs::new(); keyspaces.len()];
        let mut records = 0;
        for view in &self.manifest.views {
            let entry = &runs[view.run];
            if view.run == whole.len() {
                let run = read.next().expect("reading stops only at a failure")?;
                records += run.len() as u64;
                whole.push(run);
            }
            let mut run = whole[view.run].clone();
            if let Some((min, max)) = &view.bounds {
                run.restore_slice(min.clone(), max.clone())
                    .map_err(|error| {
                        corrupt(&FileId::Data(entry.id).path(self.dir), Damage::Run(error))
                    })?;
            }
            let at = keyspaces
                .binary_search_by_key(&entry.keyspace, |space| space.id)
                .expect("the manifest lists each run's keyspace");
            found[at].push((view.row, run));
        }
        Ok((found, records))
    }

    fn read_run(
        &self,
        entry: &RunEntry,
        dictionary: Option<&Arc<SharedDictionary>>,
    ) -> Result<Run> {
        let path = FileId::Data(entry.id).path(self.dir);
        let damaged = |damage| corrupt(&path, damage);
        self.room((entry.len as usize).saturating_mul(2))?;
        let mut data = read_file(&path, (entry.len, entry.sum))?;
        let (filters, tag, key_filter_len) = split_filters(&data, entry.run_len as usize);
        if key_filter_len > filters.len() {
            return Err(damaged(Damage::Length {
                expected: filters.len() as u64,
                found: key_filter_len as u64,
            }));
        }
        let filters = filters.to_vec();
        data.truncate(entry.run_len as usize);
        let (keys, prefix) = filters.split_at(key_filter_len);
        let filters = crate::run::PersistedFilters { keys, prefix, tag };
        let run = Run::open_checkpoint(data, filters, &self.pool, dictionary.cloned())
            .map_err(|error| damaged(Damage::Run(error)))?;
        self.room(run.largest_block())?;
        // The schedule is checked by the bounds of its files.
        if run.key_range().is_none() {
            return Err(damaged(Damage::ORDER));
        }
        Ok(run)
    }

    /// Read and sum independent files in parallel, then link the streams
    /// in manifest order. Under a limit, admit just one buffer at a time.
    fn waiting(&self, dictionaries: &Dictionaries) -> Result<Files> {
        let entries = &self.manifest.waiting;
        let path = |entry: &WaitingEntry| FileId::Data(entry.id).path(self.dir);
        let mut waiting = Files::default();
        let read = |entry: &WaitingEntry| read_file(&path(entry), (entry.len, entry.sum));
        let threads = self.threads();
        let mut reads = (threads > 1).then(|| read_in_order(entries, threads, read));
        for entry in entries {
            self.room((entry.len as usize).saturating_mul(2))?;
            let bytes = match &mut reads {
                Some(files) => files.next().expect("reading stops only at a failure")?,
                None => read(entry)?,
            };
            let records = entry.records as usize;
            waiting
                .restore(
                    &self.pool,
                    dictionaries,
                    entry.id,
                    records,
                    entry.sum,
                    bytes,
                )
                .ok_or_else(|| corrupt(&path(entry), Damage::ORDER))?;
        }
        #[cfg(test)]
        self.check_waiting(&waiting)?;
        Ok(waiting)
    }

    #[cfg(test)]
    fn check_waiting(&self, waiting: &Files) -> Result<()> {
        let entries = &self.manifest.waiting;
        let path = |entry: &WaitingEntry| FileId::Data(entry.id).path(self.dir);
        let (sources, scratch) = waiting.validation_space();
        self.room(scratch)?;
        let available = self.options.memory_limit.map(|limit| {
            limit
                .saturating_sub(self.pool.ledger().totals().used())
                .saturating_sub(scratch)
        });
        let streams: Vec<_> = entries.iter().filter(|entry| entry.records != 0).collect();
        let checked = read_in_order(&streams, self.threads(), |entry| {
            validate(&waiting.keys[&entry.id], available).map_err(|error| match error {
                ValidationError::Memory => over_limit(self.options.memory_limit.unwrap()),
                ValidationError::Data => corrupt(&path(entry), Damage::ORDER),
            })
        });
        let mut extents = Vec::with_capacity(sources);
        for pages in checked {
            extents.extend(pages?);
        }
        if !consistent(&mut extents) {
            return Err(self.damaged(Damage::ORDER));
        }
        Ok(())
    }

    /// The engine with these contents, before any worker starts.
    fn core(&self, contents: Contents) -> Result<Core> {
        let manifest = &self.manifest;
        let ceiling = manifest.last_seq;
        {
            let mut ids = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner);
            ids.1 = ids.1.max(manifest.next_run_id);
        }
        let core = Core::with_pool(self.options, self.pool.clone());
        let mut stripes = Vec::with_capacity(manifest.keyspaces.len());
        {
            core.writes.last_seq.store(ceiling, Ordering::Release);
            let mut parts = core.write_all_partitions();
            for (slot, part) in parts.iter_mut().enumerate() {
                part.last_seq = ceiling;
                core.partitions[slot].commits.start_at(ceiling);
                part.active = crate::memtable::Memtable::in_pool_slot(
                    self.options.memtable_size,
                    Some(ceiling),
                    &core.chunks,
                    slot,
                );
            }
            let mut state = core.write_shared();
            state.next_keyspace = manifest.next_keyspace;
            for (entry, runs) in manifest.keyspaces.iter().zip(contents.runs) {
                let name: Arc<str> = Arc::from(entry.name.as_str());
                let space = KeyspaceState::new(Arc::clone(&name), entry.prefix_filter);
                space.dictionaries.state.lock().unwrap().active =
                    contents.dictionaries.get(&entry.active_dictionary).cloned();
                state.names.insert(name, entry.id);
                state.keyspaces.insert(entry.id, space);
                stripes.push((entry.id, runs));
            }
            state.live_ids = state.keyspaces.keys().copied().collect();
            drop(state);
            // The unflushed cohorts return frozen, under their IDs, for the
            // flush worker to publish once it starts.
            for cohort in contents.tables {
                assert_eq!(cohort.tables.len(), parts.len(), "one table per partition");
                (core.cohorts).restore(
                    cohort.id,
                    cohort.tables.into_boxed_slice(),
                    cohort.accepted,
                );
            }
        }
        core.waves
            .restore(&core, &manifest.catalog, stripes, contents.waiting)
            .ok_or_else(|| self.damaged(Damage::ORDER))?;
        self.room(0)?;
        Ok(core)
    }
}

/// `read` of the items, in their order, up to and including the first that
/// fails. Up to `threads` threads take one item at a time, this one included:
/// if the system starts fewer, the others do the work.
fn read_in_order<I: Sync, T: Send>(
    items: &[I],
    threads: usize,
    read: impl Fn(&I) -> Result<T> + Sync,
) -> impl Iterator<Item = Result<T>> {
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
    let mut done = std::thread::scope(|scope| {
        let others: Vec<_> = (1..threads.min(items.len()))
            .map_while(|_| {
                let thread = std::thread::Builder::new();
                thread.spawn_scoped(scope, work).ok()
            })
            .collect();
        let mut done = work();
        for thread in others {
            done.extend(thread.join().unwrap());
        }
        done
    });
    // Items are taken in order and every taken item is finished, so nothing
    // is missing before the first failure.
    done.sort_unstable_by_key(|(at, _)| *at);
    let mut going = true;
    done.into_iter().map_while(move |(_, result)| {
        let item = going.then_some(result);
        going = item.as_ref().is_some_and(Result::is_ok);
        item
    })
}

fn validation_threads(options: &Options, cpus: usize) -> usize {
    if options.memory_limit.is_some() {
        1
    } else {
        options.background_threads.max(cpus.clamp(1, 4))
    }
}

/// The generation CURRENT names in `dir`, or `None` if `dir` has no CURRENT.
pub(super) fn current_generation(dir: &Path) -> Result<Option<(u64, u64)>> {
    let path = dir.join(CURRENT);
    if !path.try_exists().map_err(read_error(&path))? {
        return Ok(None);
    }
    let bytes = read_exactly(&path, CURRENT_LEN as u64)?;
    let generation = decode_current(&bytes).map_err(|damage| corrupt(&path, damage))?;
    Ok(Some(generation))
}

/// The manifest of the generation CURRENT names, and its path.
pub(super) fn committed_manifest(
    dir: &Path,
    limit: Option<usize>,
) -> Result<Option<(PathBuf, Manifest)>> {
    let Some((generation, identity)) = current_generation(dir)? else {
        return Ok(None);
    };
    let selected = marker(dir, generation, identity);
    if !selected.try_exists().map_err(read_error(&selected))? {
        return Err(corrupt(
            &dir.join(CURRENT),
            Damage::Inconsistent("CURRENT does not match the selected generation"),
        ));
    }
    let (path, manifest) = read_manifest(dir, generation, limit)?;
    if manifest.identity != identity {
        return Err(corrupt(
            &path,
            Damage::Inconsistent("manifest belongs to another checkpoint"),
        ));
    }
    Ok(Some((path, manifest)))
}

/// The manifest of `generation`, and its path. One that would take more than
/// `limit` bytes to load is refused before it is read.
fn read_manifest(dir: &Path, generation: u64, limit: Option<usize>) -> Result<(PathBuf, Manifest)> {
    let path = checkpoint_dir(dir, generation).join(MANIFEST);
    let file = File::open(&path).map_err(read_error(&path))?;
    let found = file.metadata().map_err(read_error(&path))?.len();
    let mut bytes = Vec::new();
    ((&file).take(MANIFEST_HEADER_LEN as u64))
        .read_to_end(&mut bytes)
        .map_err(read_error(&path))?;
    Header::check(&bytes, found).map_err(|damage| corrupt(&path, damage))?;
    if let Some(limit) = limit
        && found.saturating_mul(3) > limit as u64
    {
        return Err(over_limit(limit));
    }
    let rest = found - bytes.len() as u64;
    bytes.reserve_exact(rest as usize);
    (file.take(rest))
        .read_to_end(&mut bytes)
        .map_err(read_error(&path))?;
    let manifest = Manifest::decode(&bytes).map_err(|damage| corrupt(&path, damage))?;
    if manifest.generation != generation {
        let damage = Damage::Inconsistent("CURRENT names another generation than the manifest");
        return Err(corrupt(&path, damage));
    }
    Ok((path, manifest))
}

/// Adds to an error about damage which earlier generation is left, so that
/// nobody takes the whole directory for lost. A commit keeps one.
fn name_earlier(dir: &Path, limit: Option<usize>, error: Error) -> Error {
    if error.kind() != ErrorKind::Corruption {
        return error;
    }
    let refused = current_generation(dir).ok().flatten();
    let earlier = (generations(dir).unwrap_or_default().into_iter())
        .filter(|&generation| refused.is_none_or(|(refused, _)| generation < refused))
        .filter(|&generation| read_manifest(dir, generation, limit).is_ok())
        .max();
    match earlier {
        Some(generation) => error.with_note(&format!(
            ". The manifest of generation {generation} beside it is whole"
        )),
        None => error,
    }
}

pub(super) fn room(pool: &ChunkPool, options: &Options, extra: usize) -> Result<()> {
    if let Some(limit) = options.memory_limit
        && pool.ledger().totals().used().saturating_add(extra) > limit
    {
        return Err(over_limit(limit));
    }
    Ok(())
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;
