//! Committing checkpoints: run files, manifests, CURRENT and reclamation.

use super::super::keyspaces::KeyPrefix;
use super::*;
use crate::block::Record;
use crate::memtable::{Key, TableView};
use crate::run::waiting::persist::Object;

/// Places where a test can stop a checkpoint as a crash would: returning at
/// once, removing nothing.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Crash {
    PartialRun,
    AfterFirstRun,
    BeforeManifestSync,
    BeforeRename,
    AfterRename,
    BeforeReclaim,
}

#[cfg(test)]
thread_local! {
    pub(super) static CRASH_AT: std::cell::Cell<Option<Crash>> = const { std::cell::Cell::new(None) };
}

/// Whether a test asked to crash here, which also makes the caller skip all
/// cleanup.
#[cfg(test)]
pub(super) fn crash(at: Crash) -> bool {
    CRASH_AT.with(|crash| crash.get() == Some(at))
}

/// Stands for the crash a test asked for.
#[cfg(test)]
pub(super) fn crashed(path: &Path, committed: Option<Box<CheckpointReport>>) -> CheckpointError {
    CheckpointError::Io {
        path: path.to_owned(),
        error: io::Error::other("crash injected by a test"),
        committed,
    }
}

/// An error a test makes the rename of CURRENT report.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RenameFault {
    /// The rename fails and nothing changes.
    Fails,
    /// The rename takes effect, then reports an error.
    FailsAfterEffect,
    /// The rename fails and nothing changes, and CURRENT cannot be read back.
    FailsUnread,
    /// The rename takes effect, then reports an error, and CURRENT cannot be
    /// read back.
    FailsAfterEffectUnread,
}

#[cfg(test)]
thread_local! {
    pub(super) static RENAME_FAULT: std::cell::Cell<Option<RenameFault>> = const { std::cell::Cell::new(None) };
}

/// Renames `tmp` over CURRENT in `dir`.
fn rename_current(tmp: &Path, dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    if let Some(fault) = RENAME_FAULT.with(std::cell::Cell::get) {
        if matches!(
            fault,
            RenameFault::FailsAfterEffect | RenameFault::FailsAfterEffectUnread
        ) {
            fs::rename(tmp, dir.join(CURRENT))?;
        }
        return Err(io::Error::other("rename error injected by a test"));
    }
    fs::rename(tmp, dir.join(CURRENT))
}

/// The generation CURRENT in `dir` names, or `None` if it cannot be read.
fn current_generation(dir: &Path) -> Option<u64> {
    #[cfg(test)]
    if matches!(
        RENAME_FAULT.with(std::cell::Cell::get),
        Some(RenameFault::FailsUnread | RenameFault::FailsAfterEffectUnread)
    ) {
        return None;
    }
    let bytes = read_bounded(&dir.join(CURRENT), CURRENT_LEN as u64).ok()?;
    decode_current(&bytes).ok()
}

#[cfg(test)]
macro_rules! crash_point {
    ($at:expr, $path:expr) => {
        if crash($at) {
            return Err(Failure::Crashed(crashed($path, None)));
        }
    };
}

#[cfg(not(test))]
macro_rules! crash_point {
    ($at:expr, $path:expr) => {};
}

/// A failure while building the new checkpoint directory.
enum Failure {
    /// Clean up and report.
    Error(CheckpointError),
    /// A test's crash: report without cleaning up.
    #[cfg(test)]
    Crashed(CheckpointError),
}

impl From<CheckpointError> for Failure {
    fn from(error: CheckpointError) -> Self {
        Self::Error(error)
    }
}

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> CheckpointError + '_ {
    move |error| CheckpointError::Io {
        path: path.to_owned(),
        error,
        committed: None,
    }
}

/// Writes `bytes` to a new file at `path` and syncs it.
fn write_synced(path: &Path, bytes: &[u8]) -> Result<(), CheckpointError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(io_error(path))?;
    file.write_all(bytes).map_err(io_error(path))?;
    file.sync_all().map_err(io_error(path))
}

/// Generations of the `ckpt-*` directories present.
fn generations(dir: &Path) -> Result<Vec<u64>, CheckpointError> {
    let mut found = Vec::new();
    for entry in fs::read_dir(dir).map_err(io_error(dir))? {
        let entry = entry.map_err(io_error(dir))?;
        let name = entry.file_name();
        let Some(digits) = name.to_str().and_then(|name| name.strip_prefix(PREFIX)) else {
            continue;
        };
        if digits.len() == 20
            && digits.bytes().all(|b| b.is_ascii_digit())
            && let Ok(generation) = digits.parse()
        {
            found.push(generation);
        }
    }
    Ok(found)
}

/// GC runs only after the new CURRENT and its parent are durable. Run,
/// table and dictionary files and generations outside the new and previous
/// committed manifests are removed; the previous one is retained even if
/// abandoned attempts lie between it and the new generation.
fn reclaim(
    dir: &Path,
    found: &[u64],
    manifest: &Manifest,
    previous: Option<&Manifest>,
) -> (usize, usize, usize) {
    let manifests = || std::iter::once(manifest).chain(previous);
    let keep_runs: HashSet<_> = manifests()
        .flat_map(|m| &m.runs)
        .map(|r| run_name(r.id))
        .chain(manifests().flat_map(|m| &m.waiting).map(|w| run_name(w.id)))
        .collect();
    let keep_tables: HashSet<_> = manifests()
        .flat_map(|m| &m.tables)
        .map(|t| run_name(t.id))
        .collect();
    let (mut files, mut directories, mut failed) = (0, 0, 0);
    for (kind, keep) in [(RUNS, keep_runs), (TABLES, keep_tables)] {
        let Ok(entries) = fs::read_dir(dir.join(kind)) else {
            failed += 1;
            continue;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                failed += 1;
                continue;
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let digits = name.strip_suffix(".tmp").unwrap_or(name);
            if digits.len() == 32
                && digits.bytes().all(|b| b.is_ascii_hexdigit())
                && !keep.contains(name)
            {
                match fs::remove_file(entry.path()) {
                    Ok(()) => files += 1,
                    Err(_) => failed += 1,
                }
            }
        }
    }
    let keep_dicts: HashSet<_> = manifest
        .keyspaces
        .iter()
        .chain(previous.into_iter().flat_map(|m| &m.keyspaces))
        .flat_map(|s| &s.dictionaries)
        .map(|d| format!("{:016x}", d.id))
        .collect();
    if let Ok(entries) = fs::read_dir(dir.join(DICTS)) {
        for entry in entries {
            let Ok(entry) = entry else {
                failed += 1;
                continue;
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let digits = name.strip_suffix(".tmp").unwrap_or(name);
            if digits.len() == 16
                && digits.bytes().all(|b| b.is_ascii_hexdigit())
                && !keep_dicts.contains(name)
            {
                match fs::remove_file(entry.path()) {
                    Ok(()) => files += 1,
                    Err(_) => failed += 1,
                }
            }
        }
    } else {
        failed += 1;
    }
    for &generation in found {
        if generation != manifest.generation && generation != manifest.previous {
            match fs::remove_dir_all(checkpoint_dir(dir, generation)) {
                Ok(()) => directories += 1,
                Err(_) => failed += 1,
            }
        }
    }
    (files, directories, failed)
}

/// One keyspace of a checkpoint image.
struct ImageKeyspace {
    waiting: std::collections::BTreeMap<u128, Object>,
    active_dictionary: Option<Arc<crate::run::SharedDictionary>>,
    prefix_filter: crate::PrefixFilter,
    id: u32,
    name: Arc<str>,
    depth: usize,
    runs: Vec<(usize, u64, SharedRun)>,
}

/// A table of a checkpoint image and the last sequence number in it.
struct ImageTable {
    table: TableView,
    last: Option<u64>,
}

/// One unflushed cohort of a checkpoint image: its frozen tables, or
/// views of the active tables.
struct ImageCohort {
    id: u128,
    tables: Vec<ImageTable>,
}

struct Image {
    waves: Option<crate::engine::waves::Checkpoint>,
    /// The keyspaces live at the ceiling, by ID.
    keyspaces: Vec<ImageKeyspace>,
    /// The cohorts not yet flushed at the ceiling, oldest first, the active
    /// tables last.
    cohorts: Vec<ImageCohort>,
    next_keyspace: u32,
    ceiling: u64,
    _live: Arc<()>,
}

impl Core {
    /// The runs and unflushed tables at one sequence ceiling, taken in one
    /// section that writers, flush publication and ingestion cannot enter.
    /// Level 0 is left as it is.
    fn checkpoint_image(&self) -> Image {
        let parts = self.write_all_partitions();
        let shared = self.read_shared();
        // Freezing needs every partition lock and publication needs the
        // shared write lock, so the visible cohorts, the active tables and
        // the runs are one cut.
        let mut cohorts: Vec<ImageCohort> = self
            .cohorts
            .visible()
            .iter()
            .map(|cohort| ImageCohort {
                id: cohort.id,
                tables: (cohort.tables())
                    .map(|table| ImageTable {
                        table: table.view(),
                        last: table.last_seq(),
                    })
                    .collect(),
            })
            .collect();
        let active: Vec<_> = parts
            .iter()
            .filter(|part| !part.active.is_empty())
            .map(|part| ImageTable {
                table: part.active.view(),
                last: part.active.last_seq(),
            })
            .collect();
        if !active.is_empty() {
            cohorts.push(ImageCohort {
                id: self.cohorts.active_id(),
                tables: active,
            });
        }
        Image {
            waves: self.waves.as_ref().map(|pool| pool.checkpoint()),
            keyspaces: shared
                .keyspaces
                .iter()
                .map(|(&id, space)| ImageKeyspace {
                    waiting: Default::default(),
                    active_dictionary: space.dictionaries.active(),
                    prefix_filter: space.prefix_filter(),
                    id,
                    name: Arc::clone(&space.name),
                    depth: space.levels.depth(),
                    runs: space.levels.checkpoint_runs(),
                })
                .collect(),
            cohorts,
            next_keyspace: shared.next_keyspace,
            ceiling: self.current_seq(),
            _live: Arc::clone(&self.snapshots),
        }
    }
}

/// Visit the exact file bytes without allocating a contiguous serialization:
/// the run's chunks, then its filters and their trailer (see
/// [`FILTER_TRAILER_LEN`]).
pub(super) fn run_parts(
    run: &Run<Vec<u8>>,
    mut part: impl FnMut(&[u8]) -> io::Result<()>,
) -> io::Result<()> {
    for bytes in run.chunks() {
        part(bytes)?;
    }
    let mut filter_sum = Hasher::new();
    let mut filter_part = |bytes: &[u8]| {
        filter_sum.update(bytes);
        part(bytes)
    };
    for word in run.filter_words().chain(run.prefix_filter_words()) {
        filter_part(&word)?;
    }
    let tag = run.prefix_filter().map_or(0, |pf| pf.tag());
    filter_part(&tag.to_le_bytes())?;
    let key_filter_len = u32::try_from(run.filter_bytes()).expect("bounded filter");
    filter_part(&key_filter_len.to_le_bytes())?;
    part(&filter_sum.finalize().to_le_bytes())
}

/// The length of a run file beyond the run and its filters' words.
pub(super) const FILTER_TRAILER_LEN: usize = 16;

/// The length of `run`'s checkpoint file.
pub(super) fn run_file_len(run: &Run<Vec<u8>>) -> u64 {
    (run.stored_len() + run.filter_bytes() + run.prefix_filter_encoded_bytes() + FILTER_TRAILER_LEN)
        as u64
}

struct Written {
    manifest: Manifest,
    bytes: u64,
    bytes_reused: u64,
    runs_written: usize,
    runs_reused: usize,
    files_deleted: usize,
    largest_run_bytes: usize,
}

impl Written {
    fn report(
        &self,
        generation: u64,
        files_deleted: usize,
        reclaimed: usize,
        unreclaimed: usize,
    ) -> CheckpointReport {
        CheckpointReport {
            generation,
            last_seq: self.manifest.last_seq,
            records: self.manifest.records
                + self.manifest.tables.iter().map(|t| t.records).sum::<u64>(),
            runs: self.manifest.runs.len() + self.manifest.waiting.len(),
            bytes_written: self.bytes,
            bytes_reused: self.bytes_reused,
            runs_written: self.runs_written,
            runs_reused: self.runs_reused,
            files_deleted: files_deleted + self.files_deleted,
            largest_run_bytes: self.largest_run_bytes,
            reclaimed,
            unreclaimed,
        }
    }
}

/// Lists each image cohort's table files: the previous commit's for the
/// same cohort if all are intact, then a new one with the cohort's records
/// written since them, if any. A cohort whose earlier files are not all
/// intact is written again in full.
fn write_tables(
    image: &Image,
    dir: &Path,
    previous: Option<&Manifest>,
    written: &mut Written,
) -> Result<(), Failure> {
    let tables_dir = dir.join(TABLES);
    fs::create_dir_all(&tables_dir).map_err(io_error(&tables_dir))?;
    let live: HashSet<u32> = image.keyspaces.iter().map(|space| space.id).collect();
    for cohort in &image.cohorts {
        let mut carried: Vec<&TableEntry> = previous
            .into_iter()
            .flat_map(|manifest| &manifest.tables)
            .filter(|entry| entry.cohort == cohort.id)
            .collect();
        for entry in &carried {
            let path = tables_dir.join(run_name(entry.id));
            match fs::metadata(&path) {
                Ok(found) if found.len() == entry.len => {}
                Ok(_) => {
                    carried.clear();
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    carried.clear();
                    break;
                }
                Err(e) => return Err(io_error(&path)(e).into()),
            }
        }
        let from = carried.last().map_or(0, |entry| entry.to);
        for entry in carried {
            written.bytes_reused += entry.len;
            written.manifest.tables.push(entry.clone());
        }
        // A frozen cohort's files may already hold all its records.
        if cohort
            .tables
            .iter()
            .all(|table| table.last.is_none_or(|last| last <= from))
        {
            continue;
        }
        let listed = |record: &Record<'_>| {
            record.seq > from
                && KeyPrefix::split(record.key).is_some_and(|(id, _)| live.contains(&id))
        };
        let start = Key::plain(&[]);
        if !(cohort.tables.iter()).any(|image| {
            let found = image.table.find_from(start, |r| listed(&r).then_some(()));
            found.is_some()
        }) {
            continue;
        }
        let records = |write: &mut dyn FnMut(Record<'_>) -> io::Result<()>| {
            let failed = cohort.tables.iter().find_map(|image| {
                (image.table).find_from(start, |r| if listed(&r) { write(r).err() } else { None })
            });
            failed.map_or(Ok(()), Err)
        };
        let id = new_run_id();
        let file = tables_dir.join(run_name(id));
        let tmp = tables_dir.join(format!("{}.tmp", run_name(id)));
        let mut output = BufWriter::new(File::create_new(&tmp).map_err(io_error(&tmp))?);
        let entry = encode_table(&mut output, id, cohort.id, (from, image.ceiling), records)
            .map_err(io_error(&tmp))?;
        output.flush().map_err(io_error(&tmp))?;
        output.get_ref().sync_all().map_err(io_error(&tmp))?;
        fs::rename(&tmp, &file).map_err(io_error(&file))?;
        written.bytes += entry.len;
        written.manifest.tables.push(entry);
    }
    sync_dir(&tables_dir).map_err(io_error(&tables_dir))?;
    Ok(())
}

fn write_runs(
    image: &mut Image,
    dir: &Path,
    generation: u64,
    previous: Option<&Manifest>,
    metadata: Option<&[u8]>,
) -> Result<Written, Failure> {
    let catalog = image.waves.as_ref().map_or_else(Vec::new, |waves| {
        waves.encode(
            image
                .keyspaces
                .iter_mut()
                .map(|space| (space.id, &mut space.runs, &mut space.waiting)),
        )
    });
    let dicts_dir = dir.join(DICTS);
    fs::create_dir_all(&dicts_dir).map_err(io_error(&dicts_dir))?;
    let runs_dir = dir.join(RUNS);
    fs::create_dir_all(&runs_dir).map_err(io_error(&runs_dir))?;
    let image_runs = || {
        image.keyspaces.iter().flat_map(|space| {
            space
                .runs
                .iter()
                .map(move |(level, flush, run)| (space.id, *level, *flush, run))
        })
    };
    let mut written = Written {
        manifest: Manifest {
            catalog,
            waiting: Vec::new(),
            generation,
            last_seq: image.ceiling,
            records: {
                let mut seen = HashSet::new();
                image_runs()
                    .filter(|(_, _, _, r)| seen.insert(r.id))
                    .map(|(_, _, _, r)| r.run.len() as u64)
                    .sum()
            },
            next_run_id: image_runs()
                .map(|(_, _, _, run)| (run.id as u64) + 1)
                .chain(std::iter::once(
                    RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner).1,
                ))
                .max()
                .unwrap(),
            previous: previous.map_or(0, |m| m.generation),
            next_keyspace: image.next_keyspace,
            keyspaces: image
                .keyspaces
                .iter()
                .map(|space| KeyspaceEntry {
                    active_dictionary: space.active_dictionary.as_ref().map_or(0, |d| d.id),
                    prefix_filter: space.prefix_filter,
                    dictionaries: Vec::new(),
                    id: space.id,
                    name: space.name.to_string(),
                    depth: space.depth,
                })
                .collect(),
            metadata: metadata.map(<[u8]>::to_vec),
            runs: Vec::with_capacity(image_runs().count()),
            tables: Vec::new(),
        },
        bytes: 0,
        bytes_reused: 0,
        runs_written: 0,
        runs_reused: 0,
        files_deleted: 0,
        largest_run_bytes: 0,
    };
    for (space, entry) in image.keyspaces.iter().zip(&mut written.manifest.keyspaces) {
        let dictionaries: std::collections::BTreeMap<_, _> = space
            .active_dictionary
            .iter()
            .chain(space.runs.iter().filter_map(|(_, _, r)| r.run.dictionary()))
            .chain(
                space
                    .waiting
                    .values()
                    .filter_map(|obj| match obj {
                        Object::Keys(k) => Some(k),
                        _ => None,
                    })
                    .flat_map(|k| k.dictionaries()),
            )
            .map(|d| (d.id, d))
            .collect();
        for dictionary in dictionaries.values() {
            let bytes = dictionary_file(dictionary);
            let path = dicts_dir.join(format!("{:016x}", dictionary.id));
            let reuse = match fs::metadata(&path) {
                Ok(m) => m.len() == bytes.len() as u64,
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => return Err(io_error(&path)(e).into()),
            };
            if reuse {
                written.bytes_reused += bytes.len() as u64;
            } else {
                let tmp = path.with_extension("tmp");
                match fs::remove_file(&tmp) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(io_error(&tmp)(e).into()),
                }
                write_synced(&tmp, &bytes)?;
                fs::rename(&tmp, &path).map_err(io_error(&path))?;
                written.bytes += bytes.len() as u64;
            }
            entry.dictionaries.push(DictionaryEntry {
                id: dictionary.id,
                len: bytes.len() as u32,
                sum: crc(&[&bytes]),
            });
        }
    }
    sync_dir(&dicts_dir).map_err(io_error(&dicts_dir))?;
    let mut physical_sums = HashMap::new();
    for (keyspace, level, flush, published) in image_runs() {
        let run = &published.run;
        let len = run_file_len(run);
        if let Some(&sum) = physical_sums.get(&published.id) {
            written.manifest.runs.push(RunEntry {
                dictionary: run.dictionary().map_or(0, |d| d.id),
                id: published.id,
                keyspace,
                level,
                flush,
                seq_override: run.seq_override(),
                len,
                run_len: run.stored_len() as u64,
                sum,
                bounds: run.slice().map(|(a, b)| (a.to_vec(), b.to_vec())),
            });
            continue;
        }
        let file = runs_dir.join(run_name(published.id));
        let exists = match fs::metadata(&file) {
            Ok(found) if found.len() == len => true,
            // Memory holds the exact bytes, so a damaged file is replaced
            // through a temporary file and a rename, like a missing one.
            Ok(_) => false,
            Err(e) if e.kind() == io::ErrorKind::NotFound => false,
            Err(e) => return Err(io_error(&file)(e).into()),
        };
        let sum = if exists {
            written.bytes_reused += len;
            written.runs_reused += 1;
            *published.checkpoint_crc.get_or_init(|| {
                let mut sum = Hasher::new();
                run_parts(run, |bytes| {
                    sum.update(bytes);
                    Ok(())
                })
                .expect("hashing cannot fail");
                sum.finalize()
            })
        } else {
            let tmp = runs_dir.join(format!("{}.tmp", run_name(published.id)));
            // An interrupted temporary file is never a reusable final file.
            match fs::remove_file(&tmp) {
                Ok(()) => written.files_deleted += 1,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(io_error(&tmp)(e).into()),
            }
            let mut output = BufWriter::new(File::create_new(&tmp).map_err(io_error(&tmp))?);
            #[cfg(test)]
            if crash(Crash::PartialRun) {
                output
                    .write_all(&run.chunks().next().unwrap()[..1])
                    .map_err(io_error(&tmp))?;
                return Err(Failure::Crashed(crashed(&tmp, None)));
            }
            let mut sum = Hasher::new();
            run_parts(run, |bytes| {
                output.write_all(bytes)?;
                sum.update(bytes);
                Ok(())
            })
            .map_err(io_error(&tmp))?;
            output.flush().map_err(io_error(&tmp))?;
            output.get_ref().sync_all().map_err(io_error(&tmp))?;
            fs::rename(&tmp, &file).map_err(io_error(&file))?;
            written.bytes += len;
            written.runs_written += 1;
            let sum = sum.finalize();
            let _ = published.checkpoint_crc.set(sum);
            crash_point!(Crash::AfterFirstRun, &file);
            sum
        };
        if image.waves.is_some() {
            let _ = run.checkpoint(|| published.id).1.set(sum);
        }
        physical_sums.insert(published.id, sum);
        written.largest_run_bytes = written.largest_run_bytes.max(len as usize);
        written.manifest.runs.push(RunEntry {
            dictionary: run.dictionary().map_or(0, |d| d.id),
            id: published.id,
            keyspace,
            level,
            flush,
            seq_override: run.seq_override(),
            len,
            run_len: run.stored_len() as u64,
            sum,
            bounds: run.slice().map(|(a, b)| (a.to_vec(), b.to_vec())),
        });
    }
    // Value backings precede every stream referring to them.
    for values in [true, false] {
        for object in image
            .keyspaces
            .iter()
            .flat_map(|s| s.waiting.values())
            .filter(|o| (o.records() == 0) == values)
        {
            write_waiting(&runs_dir, object, &mut written)?;
        }
    }
    sync_dir(&runs_dir).map_err(io_error(&runs_dir))?;
    write_tables(image, dir, previous, &mut written)?;
    // Table files take IDs from the same counter as runs, and the counter
    // stays above every listed ID even after it starts a fresh namespace.
    let counter = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner).1;
    written.manifest.next_run_id = (written.manifest.tables.iter())
        .map(|table| table.id as u64 + 1)
        .chain(written.manifest.waiting.iter().map(|w| w.id as u64 + 1))
        .chain([written.manifest.next_run_id, counter])
        .max()
        .unwrap();
    let path = checkpoint_dir(dir, generation);
    let file = path.join(MANIFEST);
    let manifest = written.manifest.encode().map_err(io_error(&file))?;
    Manifest::decode(&manifest).map_err(|damage| {
        io_error(&file)(io::Error::other(OpenError::Corrupt {
            path: file.clone(),
            damage,
        }))
    })?;
    let total = written.bytes.saturating_add(manifest.len() as u64);
    write_synced(&file, &manifest)?;
    written.bytes = total;
    crash_point!(Crash::BeforeManifestSync, &file);
    sync_dir(&path).map_err(io_error(&path))?;
    sync_dir(dir).map_err(io_error(dir))?;
    Ok(written)
}

fn write_waiting(dir: &Path, object: &Object, written: &mut Written) -> Result<(), Failure> {
    let disk = object.disk();
    let id = disk.id();
    let path = dir.join(run_name(id));
    let stamp = disk.stamp.get().copied();
    let reuse = match fs::metadata(&path) {
        Ok(meta) => stamp.filter(|(len, _)| meta.len() == *len),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(io_error(&path)(e).into()),
    };
    let (len, sum) = if let Some((len, sum)) = reuse {
        written.runs_reused += 1;
        written.bytes_reused += len;
        (len, sum)
    } else {
        let (header, data) = object.parts();
        let tmp = path.with_extension("tmp");
        match fs::remove_file(&tmp) {
            Ok(()) => written.files_deleted += 1,
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(io_error(&tmp)(e).into()),
        }
        let mut file = File::create_new(&tmp).map_err(io_error(&tmp))?;
        file.write_all(&header).map_err(io_error(&tmp))?;
        crash_point!(Crash::PartialRun, &tmp);
        file.write_all(data).map_err(io_error(&tmp))?;
        file.sync_all().map_err(io_error(&tmp))?;
        fs::rename(&tmp, &path).map_err(io_error(&path))?;
        let stamp = ((header.len() + data.len()) as u64, crc(&[&header, data]));
        let _ = disk.stamp.set(stamp);
        written.runs_written += 1;
        written.bytes += stamp.0;
        crash_point!(Crash::AfterFirstRun, &path);
        stamp
    };
    written.largest_run_bytes = written.largest_run_bytes.max(len as usize);
    let records = object.records() as u64;
    written.manifest.records += records;
    written.manifest.waiting.push(WaitingEntry {
        id,
        len,
        records,
        sum,
    });
    Ok(())
}

/// The application metadata a checkpoint commits.
pub(in crate::engine) enum Metadata<'a> {
    /// These bytes.
    New(&'a [u8]),
    /// The committed checkpoint's, if any, which the commit also stores here
    /// once it has read them: they are on disk whatever the outcome.
    Carried(&'a mut Option<Vec<u8>>),
}

impl Core {
    /// Commits the state at one sequence ceiling into `dir`, with
    /// `metadata`, flushing nothing. Existing run and table files are
    /// reused; file I/O holds no state lock. Keeps one previous generation. The caller holds
    /// `dir`'s lock and the checkpoint serializer.
    pub(in crate::engine) fn checkpoint_into(
        &self,
        dir: &Path,
        metadata: Metadata<'_>,
    ) -> Result<CheckpointReport, CheckpointError> {
        if matches!(metadata, Metadata::New(bytes) if bytes.len() > MAX_METADATA_LEN) {
            return Err(CheckpointError::MetadataLimit);
        }
        let previous = match committed_manifest(dir) {
            Ok((_, _, manifest)) => Some(manifest),
            Err(OpenError::Corrupt {
                path,
                damage: Damage::Missing,
            }) if path == dir.join(CURRENT) => None,
            Err(error) => return Err(CheckpointError::Previous(error)),
        };
        let metadata = match metadata {
            Metadata::New(bytes) => Some(bytes),
            Metadata::Carried(carried) => {
                *carried = previous.as_ref().and_then(|m| m.metadata.clone());
                let carried: &Option<Vec<u8>> = carried;
                carried.as_deref()
            }
        };
        let found = generations(dir)?;
        let generation = found
            .iter()
            .copied()
            .chain(previous.iter().map(|m| m.generation))
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| io_error(dir)(io::Error::other("checkpoint generations exhausted")))?;
        let _ = fs::remove_file(dir.join(CURRENT_TMP));
        let path = checkpoint_dir(dir, generation);
        fs::create_dir(&path).map_err(io_error(&path))?;
        let mut image = self.checkpoint_image();
        #[cfg(test)]
        AFTER_IMAGE.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        let built = write_runs(&mut image, dir, generation, previous.as_ref(), metadata);
        let written = match built {
            Ok(written) => written,
            Err(Failure::Error(error)) => {
                let _ = fs::remove_dir_all(&path);
                return Err(error);
            }
            #[cfg(test)]
            Err(Failure::Crashed(error)) => return Err(error),
        };
        let tmp = dir.join(CURRENT_TMP);
        let current = encode_current(generation);
        #[cfg(test)]
        if crash(Crash::BeforeRename) {
            write_synced(&tmp, &current)?;
            return Err(crashed(&tmp, None));
        }
        write_synced(&tmp, &current).inspect_err(|_| {
            let _ = fs::remove_file(&tmp);
            let _ = fs::remove_dir_all(&path);
        })?;
        if let Err(error) = rename_current(&tmp, dir) {
            // A rename can report an error after it took effect. If CURRENT
            // names the new generation, the commit is done: removing that
            // generation would lose the checkpoint, and reclamation waits
            // for the next one. If CURRENT cannot be read back, the outcome
            // is unknown, so the new generation is kept and reported as not
            // committed; the next commit reclaims it unless CURRENT names it.
            let named = current_generation(dir);
            let after_commit_point = named == Some(generation);
            if after_commit_point {
                let _ = sync_dir(dir);
            } else {
                let _ = fs::remove_file(&tmp);
                if named.is_some() {
                    let _ = fs::remove_dir_all(&path);
                }
            }
            return Err(CheckpointError::Io {
                path: dir.to_owned(),
                error,
                committed: after_commit_point
                    .then(|| Box::new(written.report(generation, 0, 0, 0))),
            });
        }
        #[cfg(test)]
        if crash(Crash::AfterRename) {
            return Err(crashed(
                dir,
                Some(Box::new(written.report(generation, 0, 0, 0))),
            ));
        }
        if let Err(error) = sync_dir(dir) {
            return Err(CheckpointError::Io {
                path: dir.to_owned(),
                error,
                committed: Some(Box::new(written.report(generation, 0, 0, 0))),
            });
        }
        #[cfg(test)]
        if crash(Crash::BeforeReclaim) {
            return Err(crashed(
                dir,
                Some(Box::new(written.report(generation, 0, 0, 0))),
            ));
        }
        let (files_deleted, reclaimed, unreclaimed) =
            reclaim(dir, &found, &written.manifest, previous.as_ref());
        let _ = sync_dir(&dir.join(RUNS));
        let _ = sync_dir(&dir.join(TABLES));
        let _ = sync_dir(&dir.join(DICTS));
        let _ = sync_dir(dir);
        Ok(written.report(generation, files_deleted, reclaimed, unreclaimed))
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_IMAGE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}
