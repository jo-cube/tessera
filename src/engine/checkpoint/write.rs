//! Committing a checkpoint: the pinned state, the files, `CURRENT`, and the
//! removal of what is no longer needed.

use super::super::keyspaces::KeyPrefix;
use super::*;
use crate::memtable::{Key, Record, TableView};
use crate::run::waiting::persist::Object;

/// The boundaries of a commit, in the order they are reached. Production code
/// only passes them. A test can stop at one as a crash would, or change the
/// directory there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Step {
    /// The state is pinned and writers continue.
    Pinned,
    /// A data file is written under its temporary name.
    FileWritten,
    /// A data file has its final name.
    FileNamed,
    /// The manifest is synced, the directories that lead to it are not.
    Manifest,
    /// Only the rename of `CURRENT.tmp` is missing.
    Rename,
    /// `CURRENT` names the new generation.
    Renamed,
    /// The commit is durable. Older files can go.
    Reclaim,
    /// A failed commit is about to remove what it wrote.
    Discard,
}

#[cfg(not(test))]
pub(super) fn reached(_: Step) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
type Hook = Box<dyn FnMut(Step) -> io::Result<()>>;

#[cfg(test)]
thread_local! {
    pub(super) static ON_STEP: std::cell::RefCell<Option<Hook>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn reached(step: Step) -> io::Result<()> {
    ON_STEP.with(|hook| match hook.borrow_mut().as_mut() {
        Some(hook) => hook(step),
        None => Ok(()),
    })
}

/// Removes what a commit that did not reach the rename holds for itself. Its
/// data files stay: the next attempt reuses them or removes them.
fn discard(dir: &Path, generation: u64) {
    if reached(Step::Discard).is_ok() {
        let _ = fs::remove_file(dir.join(CURRENT_TMP));
        let _ = fs::remove_dir_all(checkpoint_dir(dir, generation));
    }
}

/// One keyspace of a checkpoint image.
struct ImageKeyspace {
    waiting: BTreeMap<u128, Object>,
    active_dictionary: Option<Arc<SharedDictionary>>,
    prefix_filter: crate::PrefixFilter,
    id: u32,
    name: Arc<str>,
    runs: catalog::Runs,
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
    waves: crate::engine::waves::Checkpoint,
    /// The keyspaces live at the ceiling, by ID.
    keyspaces: Vec<ImageKeyspace>,
    /// The cohorts not yet flushed at the ceiling, oldest first, the active
    /// tables last.
    cohorts: Vec<ImageCohort>,
    next_keyspace: u32,
    ceiling: u64,
    _live: Arc<()>,
}

impl Image {
    /// Fills in each keyspace's files and returns the encoded schedule that
    /// refers to them, or `None` if it fails the checks opening will make.
    fn catalog(&mut self) -> Option<Vec<u8>> {
        let files = (self.keyspaces.iter_mut())
            .map(|space| (space.id, &mut space.runs, &mut space.waiting));
        self.waves.encode(self.ceiling, files)
    }
}

impl Core {
    /// The runs and unflushed tables at one sequence ceiling, taken in one
    /// section that writers, flush publication and ingestion cannot enter.
    /// Refused once a panic has left the schedule half changed.
    fn checkpoint_image(&self) -> Result<Image> {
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
        let waves = self.waves.checkpoint().ok_or_else(|| {
            Error::new(
                ErrorKind::Background,
                "checkpoint refused: an earlier panic stopped background work",
            )
        })?;
        Ok(Image {
            waves,
            keyspaces: shared
                .keyspaces
                .iter()
                .map(|(&id, space)| ImageKeyspace {
                    waiting: Default::default(),
                    active_dictionary: space.dictionaries.active(),
                    prefix_filter: space.prefix_filter(),
                    id,
                    name: Arc::clone(&space.name),
                    runs: Vec::new(),
                })
                .collect(),
            cohorts,
            next_keyspace: shared.next_keyspace,
            ceiling: self.current_seq(),
            _live: Arc::clone(&self.snapshots),
        })
    }
}

/// A generation being written: its manifest, and what it took so far.
struct Commit<'a> {
    dir: &'a Path,
    manifest: Manifest,
    report: CheckpointReport,
}

struct Stored {
    id: FileId,
    stamp: Stamp,
    reused: bool,
}

impl<'a> Commit<'a> {
    fn new(
        dir: &'a Path,
        generation: u64,
        previous: Option<&Manifest>,
        image: &Image,
        metadata: Option<&[u8]>,
    ) -> Self {
        let keyspaces = image.keyspaces.iter().map(|space| KeyspaceEntry {
            active_dictionary: space.active_dictionary.as_ref().map_or(0, |d| d.id),
            prefix_filter: space.prefix_filter,
            dictionaries: Vec::new(),
            id: space.id,
            name: space.name.to_string(),
        });
        Self {
            dir,
            manifest: Manifest {
                identity: RandomState::new().hash_one(generation),
                generation,
                last_seq: image.ceiling,
                records: 0,
                next_run_id: 0,
                previous: previous.map_or(0, |manifest| manifest.generation),
                next_keyspace: image.next_keyspace,
                keyspaces: keyspaces.collect(),
                metadata: metadata.map(<[u8]>::to_vec),
                catalog: Vec::new(),
                waiting: Vec::new(),
                views: Vec::new(),
                runs: Vec::new(),
                tables: Vec::new(),
            },
            report: CheckpointReport {
                generation,
                last_seq: image.ceiling,
                records: 0,
                runs: 0,
                bytes_written: 0,
                bytes_reused: 0,
                runs_written: 0,
                runs_reused: 0,
                files_deleted: 0,
                largest_run_bytes: 0,
                reclaimed: 0,
                unreclaimed: 0,
            },
        }
    }

    /// Sync the data directory before writing the manifest.
    fn write(
        &mut self,
        image: &mut Image,
        previous: Option<&Manifest>,
        workers: usize,
    ) -> Result<()> {
        // A test stopping the writer at a file boundary owns its thread.
        #[cfg(test)]
        let workers = if ON_STEP.with(|hook| hook.borrow().is_some()) {
            1
        } else {
            workers
        };
        self.manifest.catalog = image.catalog().ok_or_else(|| {
            let error = io::Error::other("inconsistent checkpoint catalog");
            write_error(self.dir)(error)
        })?;
        let path = self.dir.join(DATA);
        fs::create_dir_all(&path).map_err(write_error(&path))?;
        self.dictionaries(image)?;
        self.runs(image, workers)?;
        self.waiting(image, workers)?;
        self.tables(image, previous)?;
        sync_dir(&path).map_err(write_error(&path))?;
        self.manifest()
    }

    /// Puts data file `id` in the data folder. Use the one there if its length is that of
    /// the `known` stamp, else a new one from `fill`, which returns its stamp.
    fn file(
        dir: &Path,
        id: FileId,
        known: Option<Stamp>,
        fill: impl FnOnce(&File) -> io::Result<Stamp>,
    ) -> Result<Stored> {
        let path = id.path(dir);
        let stored = match known {
            Some((len, _)) => is_stored(&path, len).map_err(write_error(&path))?,
            None => false,
        };
        let stamp = match known {
            Some(stamp) if stored => stamp,
            _ => write_file(&path, fill).map_err(write_error(&path))?,
        };
        Ok(Stored {
            id,
            stamp,
            reused: stored,
        })
    }

    fn account(&mut self, Stored { id, stamp, reused }: Stored) -> Stamp {
        let report = &mut self.report;
        let (bytes, runs) = if reused {
            (&mut report.bytes_reused, &mut report.runs_reused)
        } else {
            (&mut report.bytes_written, &mut report.runs_written)
        };
        *bytes += stamp.0;
        if matches!(id, FileId::Data(_)) {
            *runs += 1;
            report.runs += 1;
            report.largest_run_bytes = report.largest_run_bytes.max(stamp.0 as usize);
        }
        stamp
    }

    /// The dictionaries each keyspace's files and its next flush use.
    fn dictionaries(&mut self, image: &Image) -> Result<()> {
        for (at, space) in image.keyspaces.iter().enumerate() {
            let packed = space.runs.iter().filter_map(|(_, run)| run.dictionary());
            let waiting = space.waiting.values().filter_map(|object| match object {
                Object::Keys(keys) => Some(keys.dictionaries()),
                Object::Pages(_) => None,
            });
            let used: BTreeMap<u64, _> = (space.active_dictionary.iter())
                .chain(packed)
                .chain(waiting.flatten())
                .map(|dictionary| (dictionary.id, dictionary))
                .collect();
            for (id, dictionary) in used {
                let stamp = dictionary_stamp(dictionary);
                let file = Self::file(self.dir, FileId::Dictionary(id), Some(stamp), |mut out| {
                    out.write_all(&dictionary_file(dictionary))?;
                    Ok(stamp)
                })?;
                let (len, sum) = self.account(file);
                let len = len as u32;
                self.manifest.keyspaces[at]
                    .dictionaries
                    .push(DictionaryEntry { id, len, sum });
            }
        }
        Ok(())
    }

    /// The packed runs. Views of parts of one run share its file.
    fn runs(&mut self, image: &Image, workers: usize) -> Result<()> {
        let mut ordinals = HashMap::new();
        let mut runs = Vec::new();
        for space in &image.keyspaces {
            for (row, run) in &space.runs {
                let (id, stamp) = run.checkpoint(new_run_id);
                let index = *ordinals.entry(*id).or_insert_with(|| {
                    runs.push((space.id, run, *id, stamp));
                    runs.len() - 1
                });
                self.manifest.views.push(View {
                    run: index,
                    row: *row,
                    bounds: run.slice().map(|(a, b)| (a.to_vec(), b.to_vec())),
                });
            }
        }
        let dir = self.dir;
        let files = files_in_order(&runs, workers, |&(_, run, id, stamp)| {
            Self::file(dir, FileId::Data(id), stamp.get().copied(), |out| {
                encode_run(run, out)
            })
        });
        for ((keyspace, run, id, stamp), file) in runs.into_iter().zip(files) {
            let (len, sum) = self.account(file?);
            let _ = stamp.set((len, sum));
            self.manifest.records += run.len() as u64;
            self.manifest.runs.push(RunEntry {
                id,
                len,
                sum,
                keyspace,
                dictionary: run.dictionary().map_or(0, |d| d.id),
                run_len: (len - filter_len(run))
                    .try_into()
                    .map_err(|_| write_error(self.dir)(io::Error::other("run file too long")))?,
            });
        }
        Ok(())
    }

    /// Page identities are fixed when pinning the catalog. Files can be
    /// written independently, but the manifest always lists pages first.
    fn waiting(&mut self, image: &Image, workers: usize) -> Result<()> {
        let objects = || image.keyspaces.iter().flat_map(|s| s.waiting.values());
        let pages = objects().filter(|object| object.records() == 0);
        let ordered: Vec<_> = pages
            .chain(objects().filter(|object| object.records() != 0))
            .collect();
        let dir = self.dir;
        let files = files_in_order(&ordered, workers, |&object| {
            let disk = object.disk();
            let known = disk.stamp.get().copied();
            Self::file(dir, FileId::Data(disk.id()), known, |mut out| {
                let (header, data) = object.parts();
                let parts = match object {
                    Object::Pages(_) => [data, header.as_slice()],
                    Object::Keys(_) => [header.as_slice(), data],
                };
                for part in parts {
                    out.write_all(part)?;
                }
                let len = (header.len() + data.len()) as u64;
                Ok((len, checksum(&parts)))
            })
        });
        for (object, file) in ordered.into_iter().zip(files) {
            let disk = object.disk();
            let (len, sum) = self.account(file?);
            let _ = disk.stamp.set((len, sum));
            let records = object.records() as u64;
            self.manifest.records += records;
            self.manifest.waiting.push(WaitingEntry {
                id: disk.id(),
                len,
                records,
                sum,
            });
        }
        Ok(())
    }

    /// Each unflushed cohort's records: the files the previous commit lists
    /// for it if all are stored, then a new one with what was written since,
    /// if anything was. Otherwise one new file with everything.
    fn tables(&mut self, image: &Image, previous: Option<&Manifest>) -> Result<()> {
        let live: HashSet<u32> = image.keyspaces.iter().map(|space| space.id).collect();
        for cohort in &image.cohorts {
            let mut carried: Vec<&TableEntry> = previous
                .into_iter()
                .flat_map(|manifest| &manifest.tables)
                .filter(|entry| entry.cohort == cohort.id)
                .collect();
            for entry in &carried {
                let path = FileId::Data(entry.id).path(self.dir);
                if !is_stored(&path, entry.len).map_err(write_error(&path))? {
                    carried.clear();
                    break;
                }
            }
            let from = carried.last().map_or(0, |entry| entry.to);
            for entry in carried {
                self.report.bytes_reused += entry.len;
                self.report.records += entry.records;
                self.manifest.tables.push(entry.clone());
            }
            // A frozen cohort's files may already hold all its records.
            if (cohort.tables.iter()).all(|table| table.last.is_none_or(|last| last <= from)) {
                continue;
            }
            let listed = |record: &Record<'_>| {
                record.seq > from
                    && KeyPrefix::split(record.key).is_some_and(|(id, _)| live.contains(&id))
            };
            let start = Key::plain(&[]);
            let written_since = cohort.tables.iter().any(|image| {
                let found = image.table.find_from(start, |r| listed(&r).then_some(()));
                found.is_some()
            });
            if !written_since {
                continue;
            }
            let records = |write: &mut dyn FnMut(Record<'_>) -> io::Result<()>| {
                let failed = cohort.tables.iter().find_map(|image| {
                    (image.table)
                        .find_from(start, |r| if listed(&r) { write(r).err() } else { None })
                });
                failed.map_or(Ok(()), Err)
            };
            let id = new_run_id();
            let path = FileId::Data(id).path(self.dir);
            let range = (from, self.manifest.last_seq);
            let entry = write_file(&path, |out| {
                encode_table(out, id, cohort.id, range, records)
            })
            .map_err(write_error(&path))?;
            self.report.bytes_written += entry.len;
            self.report.records += entry.records;
            self.manifest.tables.push(entry);
        }
        Ok(())
    }

    /// The manifest, once it passes the checks that opening will make.
    fn manifest(&mut self) -> Result<()> {
        // The counter is above every ID it gave, unless it started a fresh
        // namespace since. Recovery takes it from here.
        let counter = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner).1;
        self.manifest.next_run_id = (self.manifest.files())
            .filter_map(|file| match file {
                FileId::Data(id) => Some(id as u64 + 1),
                FileId::Dictionary(_) => None,
            })
            .fold(counter, u64::max);
        let folder = checkpoint_dir(self.dir, self.manifest.generation);
        let path = folder.join(MANIFEST);
        let bytes = self.manifest.encode().map_err(write_error(&path))?;
        Manifest::decode(&bytes)
            .map_err(|damage| write_error(&path)(io::Error::other(damage.to_string())))?;
        write_synced(&path, |mut out| out.write_all(&bytes)).map_err(write_error(&path))?;
        self.report.bytes_written += bytes.len() as u64;
        self.report.records += self.manifest.records;
        let marker = self.manifest.marker(self.dir);
        File::create(&marker).map_err(write_error(&marker))?;
        #[cfg(test)]
        recover::check_written(self.dir, self.manifest.generation)?;
        reached(Step::Manifest).map_err(write_error(&path))?;
        sync_dir(&folder).map_err(write_error(&folder))?;
        sync_dir(self.dir).map_err(write_error(self.dir))
    }

    /// Removes what neither this generation nor the one before it needs, once
    /// the commit is durable. The removals are not synced: what a crash
    /// brings back, the next commit removes.
    fn reclaim(&mut self, found: &[u64], previous: Option<&Manifest>) {
        let kept = std::iter::once(&self.manifest).chain(previous);
        let keep = kept.flat_map(Manifest::files).collect();
        let (removed, mut failed) = remove_others(self.dir, &keep);
        // Only a durable successor can retire the old selection. Keep
        // the manifest itself for recovery from an independent backup.
        if let Some(previous) = previous
            && fs::remove_file(previous.marker(self.dir)).is_err()
        {
            failed += 1;
        }
        self.report.files_deleted = removed;
        for &generation in found {
            if generation != self.manifest.previous {
                match fs::remove_dir_all(checkpoint_dir(self.dir, generation)) {
                    Ok(()) => self.report.reclaimed += 1,
                    Err(_) => failed += 1,
                }
            }
        }
        self.report.unreclaimed = failed;
    }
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
    /// `metadata`, flushing nothing. File I/O holds no state lock. Keeps the
    /// generation before. The caller holds `dir`'s lock and the checkpoint
    /// serializer.
    pub(in crate::engine) fn checkpoint_into(
        &self,
        dir: &Path,
        metadata: Metadata<'_>,
    ) -> Result<CheckpointReport> {
        if matches!(metadata, Metadata::New(bytes) if bytes.len() > MAX_METADATA_LEN) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!("checkpoint metadata exceeds the limit of {MAX_METADATA_LEN} bytes"),
            ));
        }
        let previous = committed_manifest(dir, None)?.map(|(_, manifest)| manifest);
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
            .max()
            .unwrap_or(&0)
            .checked_add(1)
            .ok_or_else(|| {
                write_error(dir)(io::Error::other("checkpoint generations exhausted"))
            })?;
        let mut image = self.checkpoint_image()?;
        let folder = checkpoint_dir(dir, generation);
        fs::create_dir(&folder).map_err(write_error(&folder))?;
        reached(Step::Pinned).map_err(write_error(dir))?;
        let tmp = dir.join(CURRENT_TMP);
        let mut commit = Commit::new(dir, generation, previous.as_ref(), &image, metadata);
        let workers = if self.memory_limit.is_some() {
            1
        } else {
            self.background_threads
        };
        commit
            .write(&mut image, previous.as_ref(), workers)
            .and_then(|()| {
                write_synced(&tmp, |mut out| {
                    out.write_all(&encode_current(generation, commit.manifest.identity))
                })
                .and_then(|()| reached(Step::Rename))
                .map_err(write_error(&tmp))
            })
            .inspect_err(|_| discard(dir, generation))?;
        if let Err(error) = fs::rename(&tmp, dir.join(CURRENT)) {
            // A rename can report an error after it took effect, so CURRENT
            // decides. If it names the new generation, the commit is done.
            // If it cannot be read, the outcome is unknown: the generation
            // stays and is reported as not committed, and the next commit
            // removes it unless CURRENT names it.
            let failed = write_error(dir)(error);
            return Err(match current_generation(dir).ok().flatten() {
                Some((named, identity))
                    if named == generation && identity == commit.manifest.identity =>
                {
                    let _ = sync_dir(dir);
                    failed.with_committed(commit.report)
                }
                Some(_) => {
                    discard(dir, generation);
                    failed
                }
                None => failed,
            });
        }
        reached(Step::Renamed)
            .and_then(|()| sync_dir(dir))
            .and_then(|()| reached(Step::Reclaim))
            .map_err(|error| write_error(dir)(error).with_committed(commit.report))?;
        commit.reclaim(&found, previous.as_ref());
        Ok(commit.report)
    }
}
