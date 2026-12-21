//! Direct run ingestion builds once with placeholder sequences. Publication
//! assigns one effective sequence to the whole batch, after draining earlier
//! frozen cohorts, flushing an active cohort whose keys fall inside the
//! batch's `[lo, hi]` range (and any later table sharing a batch key), and
//! waiting for room in level 0. Keys rewritten after a drain close a gate on
//! the batch's keys until publication, so the next drain is the last.
//! Compaction materializes the override; checkpoints preserve it.
use super::batch::BatchSize;
use super::*;
use crate::run::RunBuilder;
use std::ops::Range;
use std::sync::Condvar;

/// Condition variable waking writers held at an ingest key gate when the gate
/// opens, a keyspace is dropped or the engine closes.
#[repr(align(128))]
pub(super) struct GateSignal(Mutex<u64>, Condvar);

impl GateSignal {
    pub(super) fn new() -> Self {
        Self(Mutex::new(0), Condvar::new())
    }
    pub(super) fn lock(&self) -> MutexGuard<'_, u64> {
        super::shared_writes::note(super::Scope::Global, 1);
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn generation(&self) -> u64 {
        *self.lock()
    }
    pub(super) fn wait(&self, guard: MutexGuard<'_, u64>, closing: &AtomicBool) {
        if !closing.load(Ordering::Acquire) {
            drop(self.1.wait(guard).unwrap_or_else(PoisonError::into_inner));
        }
    }
    pub(super) fn wait_since(&self, seen: u64, closing: &AtomicBool, on_wait: impl FnOnce()) {
        let mut generation = self.lock();
        let mut on_wait = Some(on_wait);
        while *generation == seen && !closing.load(Ordering::Acquire) {
            if let Some(f) = on_wait.take() {
                f();
            }
            generation = self
                .1
                .wait(generation)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
    pub(super) fn notify(&self) {
        let mut generation = self.lock();
        *generation = generation.wrapping_add(1);
        drop(generation);
        self.1.notify_all();
    }
}

/// Whether an ordered table shares any key with the sorted, unique batch keys.
/// Starting the table at the first batch key bounds the walk to their range.
fn overlaps<'k>(table: &TableView, lo: &[u8], keys: impl Iterator<Item = &'k [u8]>) -> bool {
    let mut keys = keys.peekable();
    let found = table.find_from(Key::plain(lo), |record| {
        while keys.peek().is_some_and(|key| *key < record.key) {
            keys.next();
        }
        match keys.peek() {
            Some(key) => (*key == record.key).then_some(true),
            None => Some(false),
        }
    });
    found == Some(true)
}

/// An operation's position in the batch and its prefixed key in scratch.
struct IndexedKey {
    operation: usize,
    span: Range<usize>,
}

/// A batch's prefixed keys, sorted and unique, in the ingest's key scratch.
/// Its gate shares them with the partitions it holds.
pub(super) struct BatchKeys {
    stored: Vec<u8>,
    indexed: Vec<IndexedKey>,
}

impl BatchKeys {
    fn stage(batch: &WriteBatch, sorted: bool, key_bytes: usize) -> Arc<Self> {
        let mut stored = Vec::with_capacity(key_bytes);
        let mut indexed_keys = Vec::with_capacity(batch.len());
        for (index, (keyspace, key, _)) in batch.records().enumerate() {
            let start = stored.len();
            stored.extend_from_slice(KeyPrefix::new(keyspace).as_bytes());
            stored.extend_from_slice(key);
            indexed_keys.push(IndexedKey {
                operation: index,
                span: start..stored.len(),
            });
        }
        if !sorted {
            let stored_key = |entry: &IndexedKey| &stored[entry.span.clone()];
            indexed_keys.sort_unstable_by(|a, b| {
                stored_key(a)
                    .cmp(stored_key(b))
                    .then_with(|| b.operation.cmp(&a.operation))
            });
            indexed_keys.dedup_by(|a, b| stored_key(a) == stored_key(b));
        }
        Arc::new(Self {
            stored,
            indexed: indexed_keys,
        })
    }

    fn key(&self, entry: &IndexedKey) -> &[u8] {
        &self.stored[entry.span.clone()]
    }

    fn keys(&self) -> impl Iterator<Item = &[u8]> {
        self.indexed.iter().map(|entry| self.key(entry))
    }

    /// Whether the batch writes `key` in `keyspace`.
    pub(super) fn contains(&self, keyspace: u32, key: &[u8]) -> bool {
        let prefix = KeyPrefix::new(keyspace);
        let prefix = prefix.as_bytes();
        self.indexed
            .binary_search_by(|entry| {
                let stored = self.key(entry);
                let (head, tail) = stored.split_at(prefix.len().min(stored.len()));
                head.cmp(&prefix[..head.len()]).then_with(|| {
                    if head.len() < prefix.len() {
                        std::cmp::Ordering::Less
                    } else {
                        tail.cmp(key)
                    }
                })
            })
            .is_ok()
    }
}

/// One keyspace's part of an ingested batch: its runs and their input.
struct Ingested {
    keyspace: u32,
    runs: Vec<Run<Vec<u8>>>,
    logical: usize,
}

/// Holds back writes of an ingest's keys, from when its drain has once
/// failed to clear them until it publishes or fails. Writes of other keys
/// proceed; held writers wait in [`Core::wait_for_ingest_gate`].
struct IngestGate<'a> {
    core: &'a Core,
    touched: &'a [usize],
    keys: &'a Arc<BatchKeys>,
    held: bool,
}

impl IngestGate<'_> {
    fn close(&mut self, guards: &mut [PartWriteGuard<'_>]) {
        for part in guards {
            part.ingest_gates.push(Arc::clone(self.keys));
        }
        self.held = true;
    }

    /// Opens the gate under the caller's locks of the touched partitions.
    /// Returns whether writers may be waiting, to wake once they are released.
    fn open(&mut self, guards: &mut [PartWriteGuard<'_>]) -> bool {
        if !self.held {
            return false;
        }
        for part in guards {
            part.ingest_gates
                .retain(|keys| !Arc::ptr_eq(keys, self.keys));
        }
        self.held = false;
        true
    }
}

impl Drop for IngestGate<'_> {
    /// An ingest that fails or unwinds first releases its partition locks,
    /// which are declared after the gate.
    fn drop(&mut self) {
        if !self.held {
            return;
        }
        let mut guards = self.core.write_partitions(self.touched);
        if self.open(&mut guards) {
            drop(guards);
            self.core.ingest_gate.notify();
        }
    }
}

impl Core {
    #[cfg(test)]
    fn after_ingest_drain(&self) {
        let hook = self.after_ingest_drain.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn ingest_room(&self, extra: usize) -> Result<(), UpdateError> {
        if let (Some(limit), Some(_)) = (self.memory_limit, &self.waves) {
            let ledger = self.chunks.ledger();
            let used = ledger.totals().used();
            if used.saturating_add(extra) > ledger.writer_limits().0 {
                return Err(UpdateError::MemoryLimit { used, limit });
            }
        }
        Ok(())
    }

    /// Builds sorted, unique records into runs of their own keyspace, with
    /// placeholder sequences.
    fn build_ingestion<'a>(
        &self,
        records: impl Iterator<Item = (u32, &'a [u8], Value<'a>)>,
    ) -> Result<Vec<Ingested>, UpdateError> {
        let mut built: Vec<Ingested> = Vec::new();
        let mut records = records.peekable();
        // Each pass builds one run, with the dictionary and prefix filter in
        // force when it begins.
        while let Some(&(keyspace, ..)) = records.peek() {
            let context = self
                .read_shared()
                .keyspace(keyspace)
                .ok()
                .map(|space| (space.dictionaries.capture(), space.prefix_filter()));
            let mut builder =
                RunBuilder::in_pool(self.encoding, self.target_block_compressed, &self.chunks);
            if let Some((dictionary, prefix_filter)) = &context {
                builder.set_captured(dictionary);
                builder.prefix_filter(*prefix_filter, false);
            }
            let mut target = self.target_run_len;
            if self.waves.is_some()
                && let Some(limit) = self.memory_limit
            {
                builder.limit_filter_build_bytes(0);
                target = target.min(limit / 64);
            }
            let mut bytes = 0;
            while let Some((_, key, value)) = records.next_if(|record| record.0 == keyspace) {
                let record = crate::run::input_len(key, value);
                if bytes == 0 || record > target {
                    self.ingest_room(target.saturating_add(record.saturating_mul(3)))?;
                }
                builder
                    .add(key, 0, value)
                    .expect("validated unique sorted records");
                bytes += record;
                if bytes >= target {
                    break;
                }
            }
            if built.last().is_none_or(|last| last.keyspace != keyspace) {
                built.push(Ingested {
                    keyspace,
                    runs: Vec::new(),
                    logical: 0,
                });
            }
            let space = built.last_mut().expect("a keyspace was begun");
            space.runs.push(builder.finish());
        }
        self.ingest_room(0)?;
        Ok(built)
    }

    fn drain_ingest<'a>(
        &'a self,
        gate: &mut IngestGate<'_>,
        mut guards: Vec<PartWriteGuard<'a>>,
        accepted_epoch: u64,
    ) -> Result<Vec<PartWriteGuard<'a>>, UpdateError> {
        let touched = gate.touched;
        let batch_keys = gate.keys;
        let keys = || batch_keys.keys();
        let lo = keys().next().expect("a nonempty batch");
        let hi = keys().last().expect("a nonempty batch");
        // Freeze the accepted active cohort before waiting without its locks.
        // A later rotation leaves only exact overlap checks to do below.
        let may_overlap = guards.iter().any(|part| {
            let first = |record: Record<'_>| Some(record.key <= hi);
            part.active.latest().find_from(Key::plain(lo), first) == Some(true)
        });
        let mut drained = false;
        let mut drain = None;
        if may_overlap && self.cohorts.current_epoch() == accepted_epoch {
            drop(guards);
            let mut all = self.write_all_partitions();
            let frozen_epoch = (self.cohorts.current_epoch() == accepted_epoch
                && self.cohorts.has_room())
            .then(|| self.freeze_cohort(&mut all, false, false))
            .flatten()
            .map(|(epoch, _)| epoch);
            drop(all);
            if let Some(epoch) = frozen_epoch {
                self.wait_for_cohort(epoch)?;
                drained = true;
                #[cfg(test)]
                self.after_ingest_drain();
            }
            guards = self.write_partitions(touched);
        }
        // Each drain freezes any active copy of a batch key and flushes every
        // cohort frozen so far. Batch keys found again after a drain were
        // rewritten meanwhile, so the gate holds back writes of the batch
        // keys and the next drain is the last.
        loop {
            self.check_writing()?;
            if self.level0_full() {
                drop(guards);
                self.wait_for_progress(Hold::Stop)?;
            } else {
                let visible = self.cohorts.visible();
                let active = guards
                    .iter()
                    .any(|part| overlaps(&part.active.latest(), lo, keys()));
                let frozen_epoch = if self.waves.is_some() {
                    // Even disjoint keys can already be encoded as a stripe extension.
                    visible.last().map(|cohort| cohort.epoch)
                } else {
                    visible
                        .iter()
                        .rev()
                        .find(|cohort| {
                            touched.iter().any(|&p| {
                                cohort
                                    .table(p)
                                    .is_some_and(|table| overlaps(&table.view(), lo, keys()))
                            })
                        })
                        .map(|cohort| cohort.epoch)
                };
                drop(visible);
                if frozen_epoch.is_none() && !active {
                    break;
                }
                if self.waves.is_some() && !active {
                    drain.get_or_insert_with(|| self.cohorts.drain());
                }
                if (drained || drain.is_some()) && !gate.held {
                    gate.close(&mut guards);
                }
                let seen = self.cohorts.current_epoch();
                drop(guards);
                if active {
                    self.rotate_all(Some(seen), 0, true);
                }
                let target = if active {
                    self.cohorts.current_epoch()
                } else {
                    frozen_epoch.unwrap_or(seen)
                };
                self.wait_for_cohort(target)?;
                drained = true;
            }
            #[cfg(test)]
            self.after_ingest_drain();
            guards = self.write_partitions(touched);
        }
        Ok(guards)
    }

    pub(super) fn ingest_batch(
        &self,
        batch: &WriteBatch,
        sorted: bool,
        size: BatchSize,
    ) -> Result<u64, UpdateError> {
        let _turn = self.large_write(usize::MAX);
        // Memory is admitted after the pacing wait, against usage at the
        // time the batch is built.
        let input = batch.records().fold(0usize, |sum, (_, key, value)| {
            sum.saturating_add(crate::run::input_len(key, value))
        });
        self.pace_input(input)?;
        self.admit_unlocked(resources::WriteKind::for_batch(batch))?;
        batch.check_live()?;
        let accepted_epoch = self.cohorts.current_epoch();
        let key_workspace = size
            .key_bytes
            .saturating_add(batch.len().saturating_mul(size_of::<IndexedKey>()));
        // A sorted batch is already in builder order. Delay copying its
        // keys until there really is an active or frozen table to check.
        let direct = self.waves.is_some() && sorted;
        let workspace = crate::run::workspace_estimate_for([], self.target_block_compressed)
            .saturating_add(if direct { 0 } else { key_workspace });
        self.ingest_room(workspace)?;
        let mut charge = self
            .chunks
            .ledger()
            .charge(crate::ledger::Account::BuildWorkspace, workspace);
        let mut batch_keys = (!direct).then(|| BatchKeys::stage(batch, sorted, size.key_bytes));
        let mut built = if let Some(keys) = &batch_keys {
            self.build_ingestion(
                keys.indexed
                    .iter()
                    .map(|entry| batch.record(entry.operation)),
            )?
        } else {
            self.build_ingestion(batch.records())?
        };
        let mut accepted: BTreeMap<u32, usize> = BTreeMap::new();
        if self.waves.is_none() {
            let mut logical: BTreeMap<u32, usize> = BTreeMap::new();
            for (keyspace, key, value) in batch.records() {
                *accepted.entry(keyspace).or_default() += accepted_bytes(keyspace, key, value);
                *logical.entry(keyspace).or_default() += crate::run::input_len(key, value);
            }
            for space in &mut built {
                space.logical = logical[&space.keyspace];
            }
        }
        #[cfg(test)]
        {
            let hook = self.after_ingest_build.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        #[cfg(feature = "diagnostics")]
        let bytes: usize = built
            .iter()
            .flat_map(|space| &space.runs)
            .map(Run::stored_len)
            .sum();
        #[cfg(feature = "diagnostics")]
        let raw: usize = built
            .iter()
            .flat_map(|space| &space.runs)
            .map(Run::raw_len)
            .sum();
        // Overlap checks still use the key scratch after the builders finish.
        charge.resize(if direct { 0 } else { key_workspace });
        let batches = self.waves.as_ref().map(|_| {
            built
                .drain(..)
                .map(|space| {
                    (
                        space.keyspace,
                        catalog::Batch::from_data(
                            &self.chunks,
                            space.runs.into_iter().map(catalog::Data::Packed),
                        ),
                    )
                })
                .collect()
        });
        let mut built: Vec<(u32, usize, Vec<SharedRun>)> = built
            .into_iter()
            .map(|space| {
                (
                    space.keyspace,
                    space.logical,
                    published(space.runs).collect(),
                )
            })
            .collect();
        self.wait_for_cohort(accepted_epoch)?;
        let touched = batch.partitions();
        let mut gate = None;
        let mut guards = self.write_partitions(&touched);
        batch.check_live()?;
        if !direct || self.cohorts.has_frozen() || guards.iter().any(|part| !part.active.is_empty())
        {
            if batch_keys.is_none() {
                drop(guards);
                self.ingest_room(key_workspace)?;
                charge.resize(key_workspace);
                batch_keys = Some(BatchKeys::stage(batch, true, size.key_bytes));
                guards = self.write_partitions(&touched);
            }
            let drain = gate.insert(IngestGate {
                core: self,
                touched: &touched,
                keys: batch_keys.as_ref().unwrap(),
                held: false,
            });
            guards = self.drain_ingest(drain, guards, accepted_epoch)?;
        }
        self.check_writing()?;
        // A keyspace dropped while the runs were built fails the batch.
        batch.check_live()?;
        self.ingest_room(0)?;
        let mut shared = self.write_shared();
        let seq = self.alloc_seqs(1);
        let retired = if let (Some(pool), Some(batches)) = (&self.waves, batches) {
            pool.ingest(self, &shared, batches, || {
                for part in &mut guards {
                    part.last_seq = seq;
                }
                self.commit_parts(&touched, &guards);
            })
        } else {
            for (keyspace, logical, runs) in &mut built {
                for run in runs.iter_mut() {
                    Arc::get_mut(run)
                        .expect("unpublished run is private")
                        .run
                        .set_seq_override(seq);
                }
                let space = shared.space_mut(*keyspace);
                space.levels.push_flush(runs, *logical);
                space.levels.record_ticket(accepted[keyspace], false);
                space.runs.extend(runs.drain(..));
            }
            shared.published(
                built.iter().map(|(keyspace, _, _)| *keyspace),
                &self.gates.level0_flushes,
                &self.gates.dir_version,
            );
            Vec::new()
        };
        #[cfg(feature = "diagnostics")]
        self.chunks.work(0, 0, raw, bytes);
        self.chunks.ingested(batch.payload_bytes());
        // The gate's partitions release the key scratch before its charge.
        let gated = gate.as_mut().is_some_and(|gate| gate.open(&mut guards));
        drop(gate);
        drop(batch_keys);
        drop(charge);
        drop(shared);
        drop(guards);
        if !retired.is_empty() {
            self.evict_reader_caches();
            drop(retired);
        }
        if gated {
            self.ingest_gate.notify();
        }
        self.resources.changed();
        self.notify_worker();
        Ok(seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    /// All writer waits coexist while neither worker can publish progress.
    #[test]
    fn leveled_close_stops_waiting_writers_without_background_progress() {
        let engine = Engine::in_memory(Options {
            partitions: Some(8),
            memtable_size: 4096,
            max_frozen_memtables: 1,
            bulk_ingest_min: Some(usize::MAX),
            memory_limit: Some(64 << 20),
            ..Options::default()
        })
        .unwrap();
        let ks = &engine.ks();
        let core = &engine.core;
        let ledger = core.chunks.ledger();
        let signal = core.background.as_ref().unwrap();
        let _flush_pause = core.cohorts.pause_worker();
        let (worker_tx, worker_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();
        let resume_rx = Mutex::new(resume_rx);
        let once = AtomicBool::new(false);
        *core.before_compaction_begin.lock().unwrap() = Some(Arc::new(move || {
            if !once.swap(true, Ordering::SeqCst) {
                worker_tx.send(()).unwrap();
                resume_rx.lock().unwrap().recv().unwrap();
            }
        }));
        signal.request();
        worker_rx.recv().unwrap();

        let keys: Vec<Vec<Vec<u8>>> = (0..8)
            .map(|p| {
                (0u32..)
                    .map(|i| i.to_be_bytes().to_vec())
                    .filter(|key| core.partition_of(key) == p)
                    .take(3)
                    .collect()
            })
            .collect();
        ks.put(&keys[0][0], b"frozen").unwrap();
        core.freeze_cohort(&mut core.write_all_partitions(), false, false);
        ks.put(&keys[0][0], &[1; 3072]).unwrap();

        // Install an ingest's key gate without asking its builder to progress.
        let mut stored = KeyPrefix::new(ks.id()).as_bytes().to_vec();
        stored.extend_from_slice(&keys[1][0]);
        let batch_keys = Arc::new(BatchKeys {
            indexed: vec![IndexedKey {
                operation: 0,
                span: 0..stored.len(),
            }],
            stored,
        });
        let touched = [1];
        let mut gate = IngestGate {
            core,
            touched: &touched,
            keys: &batch_keys,
            held: false,
        };
        gate.close(&mut core.write_partitions(&touched));
        let before_seq = core.current_seq();
        let (done_tx, done_rx) = mpsc::channel();
        let (pace_tx, pace_rx) = mpsc::channel();
        *core.pacing.before_wait.lock().unwrap() = Some(Arc::new(move || {
            let _ = pace_tx.send(());
        }));

        std::thread::scope(|scope| {
            let start = |name: &'static str, entries: &[(&[u8], &[u8])]| {
                let mut batch = WriteBatch::new();
                for (key, value) in entries {
                    batch.put(ks, key, value);
                }
                let tx = done_tx.clone();
                let engine = &engine;
                scope.spawn(move || {
                    tx.send((name, engine.write(&batch).map_err(|e| e.kind())))
                        .unwrap();
                });
            };
            start("cohort room", &[(&keys[0][1], &[2; 2048])]);
            crate::test_support::wait_until(|| core.cohorts.waits.load(Ordering::SeqCst) == 1);
            start("queue", &[(&keys[0][1], b"a"), (&keys[0][2], b"b")]);
            crate::test_support::wait_until(|| core.partition_at(0).write_queue.queued_len() == 1);
            start("gate", &[(&keys[1][0], b"after")]);
            start(
                "multi gate",
                &[(&keys[1][0], b"after"), (&keys[2][0], b"after")],
            );
            crate::test_support::wait_until(|| core.ingest_gate_waits.load(Ordering::SeqCst) >= 2);

            let tx = done_tx.clone();
            let engine = &engine;
            let mut ingest = WriteBatch::new();
            ingest.put(ks, &keys[2][1], b"ingest");
            scope.spawn(move || {
                let _open = engine.shared.enter().unwrap();
                tx.send((
                    "ingest drain",
                    engine
                        .ingest_sorted(&ingest)
                        .map(|_| ())
                        .map_err(|e| Error::from(e).kind()),
                ))
                .unwrap();
            });
            crate::test_support::wait_until(|| core.cohorts.waits.load(Ordering::SeqCst) == 2);

            core.gates.level0_flushes.store(13, Ordering::Release);
            core.pacing.reset();
            core.write_partition_at(3).pace_pending = crate::memtable::credit::STEP;
            start("pacing", &[(&keys[3][0], b"paced")]);
            pace_rx.recv().unwrap();

            let (ceiling, _) = ledger.writer_limits();
            let _full = ledger.charge(crate::ledger::Account::Runs, ceiling - ledger.used());
            let waits = ledger.wait_count();
            start("memory", &[(&keys[4][0], b"a"), (&keys[5][0], b"b")]);
            crate::test_support::wait_until(|| {
                signal.relief_counts().0 > 0 && ledger.wait_count() > waits
            });

            core.gates
                .level0_flushes
                .store(LEVEL0_STOP, Ordering::Release);
            start("level 0", &[(&keys[6][0], b"stopped")]);
            start("multi level 0", &[(&keys[6][1], b"a"), (&keys[7][0], b"b")]);
            crate::test_support::wait_until(|| core.level0_waits.load(Ordering::SeqCst) >= 2);
            assert!(done_rx.try_recv().is_err());

            let closer = engine.clone();
            let close = scope.spawn(move || closer.close());
            for _ in 0..9 {
                let (name, result) = done_rx.recv().unwrap();
                assert_eq!(result, Err(ErrorKind::Stopped), "{name}");
            }
            assert_eq!(core.current_seq(), before_seq);
            assert_eq!(signal.status().compactions, 0);
            assert_eq!(core.read_shared().flushes, 0);
            // Shutdown still joins a selected worker, after rejecting writers.
            crate::test_support::wait_until(|| signal.stop_requested());
            resume_tx.send(()).unwrap();
            close.join().unwrap().unwrap();
        });
        let snapshot = engine.snapshot();
        let mut reader = snapshot.reader();
        assert_eq!(reader.get(ks, &keys[0][0]).unwrap(), Some(&[1; 3072][..]));
        for partition in &keys {
            for key in partition {
                if key != &keys[0][0] {
                    assert_eq!(reader.get(ks, key).unwrap(), None);
                }
            }
        }
    }

    fn settle(engine: &Engine) {
        let options = CompactionPolicy {
            max_overlap: 1,
            ..CompactionPolicy::default()
        };
        let mut merge = MergeWorkspace::new();
        while engine.core.compact(options, &mut merge).unwrap().is_some() {}
    }

    fn check_snapshot(snapshot: &Snapshot, ks: &Keyspace, expected: [Option<&[u8]>; 3]) {
        check_reader(&mut snapshot.reader(), ks, expected);
    }

    /// Point reads, a multi-get and a scan of keys "a", "b" and "c" agree
    /// with `expected`.
    fn check_reader(reader: &mut Reader<'_>, ks: &Keyspace, expected: [Option<&[u8]>; 3]) {
        let keys: &[&[u8]] = &[b"a", b"b", b"c"];
        for (key, value) in keys.iter().zip(expected) {
            assert_eq!(reader.get(ks, key).unwrap(), value);
        }
        let probes = [b"c", b"a", b"b", b"c"];
        let values = [expected[2], expected[0], expected[1], expected[2]];
        assert_eq!(&*reader.multi_get(ks, &probes).unwrap(), &values);
        let mut scan = reader.range(ks, ..);
        for (key, value) in keys.iter().zip(expected) {
            if let Some(value) = value {
                assert_eq!(scan.next().unwrap().unwrap(), (*key, value));
            }
        }
        assert!(scan.next().unwrap().is_none());
    }

    #[test]
    fn ingestion_charges_key_scratch_through_overlap_checks() {
        for keys in [[b"a", b"b"], [b"b", b"a"]] {
            let engine = Engine::in_memory(Options {
                memtable_size: 4 << 10,
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.ks();
            ks.put(b"a", b"old").unwrap();

            let (sample, observed) = std::sync::mpsc::channel();
            let building = engine.clone();
            let build_sample = sample.clone();
            *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
                build_sample
                    .send(building.engine_stats().build_workspace_bytes)
                    .unwrap();
            }));
            let flushing = engine.clone();
            // This flush only starts when ingestion tries to publish over
            // the old key. Sample before the flush itself reserves memory.
            *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
                sample
                    .send(flushing.engine_stats().build_workspace_bytes)
                    .unwrap();
            }));

            let mut batch = WriteBatch::new();
            let value = [7; 3 << 10];
            for key in keys {
                batch.put(&ks, key, &value);
            }
            assert_eq!(engine.write_seq(&batch), Ok(2));
            let prefix_len = KeyPrefix::new(ks.id()).as_bytes().len();
            let key_workspace = keys.len() * (prefix_len + 1 + size_of::<IndexedKey>());
            assert_eq!(
                observed.try_iter().collect::<Vec<_>>(),
                [
                    crate::run::workspace_estimate([])
                        + if engine.core.waves.is_some() && keys[0] < keys[1] {
                            0
                        } else {
                            key_workspace
                        },
                    key_workspace
                ]
            );
            crate::test_support::wait_until(|| engine.engine_stats().build_workspace_bytes == 0);
        }
    }

    #[test]
    fn a_panicking_ingestion_build_publishes_nothing() {
        let engine = Engine::in_memory(Options::default()).unwrap();
        engine.ks().put(b"a", b"before").unwrap();
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"a", b"ingest");
        batch.put(&engine.ks(), b"b", b"ingest");
        *engine.core.after_ingest_build.lock().unwrap() =
            Some(Arc::new(|| panic!("injected ingestion failure")));
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                engine.ingest_sorted(&batch)
            }))
            .is_err()
        );
        assert_eq!(engine.engine_stats().last_seq, 1);
        check_snapshot(
            &engine.snapshot(),
            &engine.ks(),
            [Some(b"before"), None, None],
        );
        assert_eq!(engine.ingest_sorted(&batch), Ok(2));
        check_snapshot(
            &engine.snapshot(),
            &engine.ks(),
            [Some(b"ingest"), Some(b"ingest"), None],
        );
    }

    fn check_engine(engine: &Engine, expected: [Option<&[u8]>; 3]) {
        let ks = engine.ks();
        for (key, value) in [b"a", b"b", b"c"].iter().zip(expected) {
            assert_eq!(ks.get(*key).unwrap().as_deref(), value);
        }
        check_reader(&mut engine.reader(), &ks, expected);
        check_snapshot(&engine.snapshot(), &ks, expected);
    }

    #[test]
    fn leveled_effective_sequences_materialize_through_compaction_checkpoint_and_recovery() {
        for compression in [Compression::Uncompressed, Compression::Zstd] {
            for pinned in [false, true] {
                let options = Options {
                    compression,
                    target_run_len: 1,
                    background_compaction: None,
                    ..Options::default()
                };
                let engine = Engine::in_memory(options).unwrap();
                for key in [b"a", b"b", b"c"] {
                    engine.ks().put(key, b"old").unwrap();
                }
                engine.flush().unwrap();
                let mut batch = WriteBatch::new();
                batch.put(&engine.ks(), b"a", b"ingest");
                batch.delete(&engine.ks(), b"b");
                batch.put(&engine.ks(), b"c", b"ingest");
                let seq = engine.ingest_sorted(&batch).unwrap();
                assert_eq!(seq, 4);
                assert_eq!(
                    engine
                        .core
                        .read_state()
                        .only()
                        .runs
                        .iter()
                        .filter(|run| run.run.max_seq() == seq)
                        .count(),
                    3
                );
                let pin = pinned.then(|| engine.snapshot());
                // Export overrides before a compaction has materialized them,
                // then repeat after zeroing them; a pinned snapshot keeps its own.
                let dir = std::env::temp_dir().join(format!(
                    "tessera-effective-ingest-{}-{compression:?}-{pinned}",
                    std::process::id()
                ));
                for compacted in [false, true] {
                    if compacted {
                        settle(&engine);
                    }
                    let expected = if compacted { 0 } else { seq };
                    check_engine(&engine, [Some(b"ingest"), None, Some(b"ingest")]);
                    for key in [b"a", b"c"] {
                        assert_eq!(engine.get_seq(key).unwrap().0, expected);
                    }
                    engine.checkpoint_to(&dir).unwrap();
                    let recovered = Engine::open(&dir, options).unwrap();
                    assert_eq!(recovered.engine_stats().last_seq, seq);
                    check_engine(&recovered, [Some(b"ingest"), None, Some(b"ingest")]);
                    for key in [b"a", b"c"] {
                        assert_eq!(recovered.get_seq(key).unwrap().0, expected);
                    }
                    assert_eq!(recovered.ks().put_seq(b"b", b"after recovery"), Ok(seq + 1));
                    check_engine(
                        &recovered,
                        [Some(b"ingest"), Some(b"after recovery"), Some(b"ingest")],
                    );
                    recovered.close().unwrap();
                }
                if let Some(pin) = pin {
                    check_snapshot(&pin, &engine.ks(), [Some(b"ingest"), None, Some(b"ingest")]);
                }
                std::fs::remove_dir_all(&dir).unwrap();
            }
        }
    }

    #[test]
    fn ingestion_finishes_earlier_cohorts_after_a_flush_worker_failure() {
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        *engine.core.before_flush_build.lock().unwrap() =
            Some(Arc::new(|| panic!("flush build failed")));
        engine.ks().put(b"z", b"earlier").unwrap();
        engine.core.rotate_all(Some(0), 0, true);
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"a", b"ingest");
        assert_eq!(engine.ingest_sorted(&batch), Ok(2));
        assert_eq!(engine.engine_stats().flushes, 1);
        assert_eq!(engine.ks().get(b"z").unwrap(), Some(b"earlier".to_vec()));
        assert_eq!(engine.ks().get(b"a").unwrap(), Some(b"ingest".to_vec()));
    }

    fn last_sequence_engine() -> (Engine, WriteBatch) {
        let engine = Engine::in_memory(Options {
            last_seq: u64::MAX - 1,
            ..Options::default()
        })
        .unwrap();
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"a", b"ingest");
        batch.put(&engine.ks(), b"c", b"ingest");
        (engine, batch)
    }

    #[test]
    fn ingestion_uses_the_last_sequence_once() {
        let (engine, batch) = last_sequence_engine();
        assert_eq!(engine.ingest_sorted(&batch), Ok(u64::MAX));
        assert_eq!(engine.ingest_sorted(&WriteBatch::new()), Ok(u64::MAX));
        check_engine(&engine, [Some(b"ingest"), None, Some(b"ingest")]);
    }

    #[test]
    #[should_panic(expected = "sequence numbers are exhausted")]
    fn ingestion_after_the_last_sequence_panics() {
        let (engine, batch) = last_sequence_engine();
        engine.ingest_sorted(&batch).unwrap();
        let _ = engine.ingest_sorted(&batch);
    }

    #[test]
    #[should_panic(expected = "sequence numbers are exhausted")]
    fn ingestion_rechecks_exhaustion_at_publication() {
        let (engine, batch) = last_sequence_engine();
        let during = engine.clone();
        *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
            assert_eq!(during.ks().put_seq(b"b", b"last write"), Ok(u64::MAX));
        }));
        let _ = engine.ingest_sorted(&batch);
    }
}
