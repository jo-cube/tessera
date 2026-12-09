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
/// opens or a keyspace is dropped.
#[repr(align(128))]
pub(super) struct GateSignal(Mutex<()>, Condvar);

impl GateSignal {
    pub(super) fn new() -> Self {
        Self(Mutex::new(()), Condvar::new())
    }
    pub(super) fn lock(&self) -> MutexGuard<'_, ()> {
        super::shared_writes::note(super::Scope::Global, 1);
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn wait(&self, guard: MutexGuard<'_, ()>) {
        drop(self.1.wait(guard).unwrap_or_else(PoisonError::into_inner));
    }
    pub(super) fn notify(&self) {
        drop(self.lock());
        self.1.notify_all();
    }
}

/// Whether an ordered table shares any key with the sorted, unique batch keys.
/// Starting the table at the first batch key bounds the walk to their range.
fn overlaps<'a, 'k>(
    records: impl Iterator<Item = Record<'a>>,
    keys: impl Iterator<Item = &'k [u8]>,
) -> bool {
    let mut keys = keys.peekable();
    for record in records {
        while keys.peek().is_some_and(|key| *key < record.key) {
            keys.next();
        }
        match keys.peek() {
            Some(key) if *key == record.key => return true,
            None => return false,
            _ => {}
        }
    }
    false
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

    /// Builds sorted, unique records into runs of their own keyspace, with
    /// placeholder sequences.
    fn build_ingestion<'a>(
        &self,
        records: impl Iterator<Item = (u32, &'a [u8], Value<'a>)>,
    ) -> Vec<Ingested> {
        let mut built: Vec<Ingested> = Vec::new();
        let mut builder = None::<RunBuilder>;
        let mut bytes = 0;
        for (keyspace, key, value) in records {
            if built.last().is_none_or(|last| last.keyspace != keyspace) {
                if let Some(last) = built.last_mut() {
                    last.runs.extend(builder.take().map(RunBuilder::finish));
                }
                built.push(Ingested {
                    keyspace,
                    runs: Vec::new(),
                    logical: 0,
                });
                bytes = 0;
            }
            let space = built.last_mut().expect("a keyspace was begun");
            builder
                .get_or_insert_with(|| {
                    let mut builder = RunBuilder::in_pool(
                        self.encoding,
                        self.target_block_compressed,
                        &self.chunks,
                    );
                    if let Ok(space) = self.read_shared().keyspace(keyspace) {
                        builder.set_context(&space.dictionaries);
                    }
                    builder.partition_by(self.partition_key);
                    builder
                })
                .add(key, 0, value)
                .expect("validated unique sorted records");
            bytes += crate::run::input_len(key, value);
            if bytes >= self.target_run_len {
                space.runs.push(builder.take().unwrap().finish());
                bytes = 0;
            }
        }
        if let Some(last) = built.last_mut() {
            last.runs.extend(builder.map(RunBuilder::finish));
        }
        built
    }

    pub(super) fn ingest_batch(
        &self,
        batch: &WriteBatch,
        sorted: bool,
        size: BatchSize,
    ) -> Result<u64, UpdateError> {
        // Memory is admitted after the pacing wait, against usage at the
        // time the batch is built.
        let input = batch.records().fold(0usize, |sum, (_, key, value)| {
            sum.saturating_add(crate::run::input_len(key, value))
        });
        self.pace_input(input).map_err(UpdateError::Compaction)?;
        self.admit_unlocked(resources::WriteKind::for_batch(batch))?;
        batch.check_live()?;
        let accepted_epoch = self.cohorts.current_epoch();
        let key_workspace = size
            .key_bytes
            .saturating_add(batch.len().saturating_mul(size_of::<IndexedKey>()));
        // Charged as build workspace, which a full writer waits for: the
        // key scratch keeps it above zero until publication.
        let mut charge = self.chunks.ledger().charge(
            crate::ledger::Account::BuildWorkspace,
            crate::run::workspace_estimate_for([], self.target_block_compressed)
                .saturating_add(key_workspace),
        );
        // Sort the keys once for both run building and memtable overlap
        // checks. Keep the position of the last operation for each key so
        // the builder can borrow values directly from the batch.
        let mut stored = Vec::with_capacity(size.key_bytes);
        let mut indexed_keys = Vec::with_capacity(batch.len());
        let mut logical: BTreeMap<u32, usize> = BTreeMap::new();
        let mut accepted: BTreeMap<u32, usize> = BTreeMap::new();
        for (index, (keyspace, key, value)) in batch.records().enumerate() {
            *accepted.entry(keyspace).or_default() += accepted_bytes(keyspace, key, value);
            let start = stored.len();
            stored.extend_from_slice(KeyPrefix::new(keyspace).as_bytes());
            stored.extend_from_slice(key);
            indexed_keys.push(IndexedKey {
                operation: index,
                span: start..stored.len(),
            });
            *logical.entry(keyspace).or_default() += crate::run::input_len(key, value);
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
        // A closed gate shares the key scratch with writers, still charged.
        let batch_keys = Arc::new(BatchKeys {
            stored,
            indexed: indexed_keys,
        });
        let mut built = self.build_ingestion(
            batch_keys
                .indexed
                .iter()
                .map(|entry| batch.record(entry.operation)),
        );
        for space in &mut built {
            space.logical = logical.get(&space.keyspace).copied().unwrap_or(0);
        }
        drop(logical);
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
        charge.resize(key_workspace);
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
        self.wait_for_cohort(accepted_epoch);
        let keys = || batch_keys.keys();
        let lo = keys().next().expect("a nonempty batch");
        let hi = keys().last().expect("a nonempty batch");
        let touched = batch.partitions();
        let mut gate = IngestGate {
            core: self,
            touched: &touched,
            keys: &batch_keys,
            held: false,
        };
        let mut guards = self.write_partitions(&touched);
        batch.check_live()?;
        // Freeze the accepted active cohort before waiting without its locks.
        // A later rotation leaves only exact overlap checks to do below.
        let may_overlap = guards.iter().any(|part| {
            part.active
                .iter_from_in(Key::plain(lo))
                .next()
                .is_some_and(|record| record.key <= hi)
        });
        let mut drained = false;
        if may_overlap && self.cohorts.current_epoch() == accepted_epoch {
            drop(guards);
            let mut all = self.write_all_partitions();
            let frozen_epoch = (self.cohorts.current_epoch() == accepted_epoch
                && self.cohorts.has_room())
            .then(|| self.freeze_cohort(&mut all, false, None, false))
            .flatten()
            .map(|(epoch, _)| epoch);
            drop(all);
            if let Some(epoch) = frozen_epoch {
                self.wait_for_cohort(epoch);
                drained = true;
                #[cfg(test)]
                self.after_ingest_drain();
            }
            guards = self.write_partitions(&touched);
        }
        // Each drain freezes any active copy of a batch key and flushes every
        // cohort frozen so far. Batch keys found again after a drain were
        // rewritten meanwhile, so the gate holds back writes of the batch
        // keys and the next drain is the last.
        loop {
            if self.level0_full() {
                drop(guards);
                self.wait_for_progress(Hold::Stop)
                    .map_err(UpdateError::Compaction)?;
            } else {
                let visible = self.cohorts.visible();
                let frozen_epoch = visible
                    .iter()
                    .rev()
                    .find(|cohort| {
                        touched.iter().any(|&p| {
                            cohort.table(p).is_some_and(|table| {
                                overlaps(table.iter_from_in(Key::plain(lo)), keys())
                            })
                        })
                    })
                    .map(|cohort| cohort.epoch);
                let active = guards
                    .iter()
                    .any(|part| overlaps(part.active.iter_from_in(Key::plain(lo)), keys()));
                if frozen_epoch.is_none() && !active {
                    break;
                }
                if drained && !gate.held {
                    gate.close(&mut guards);
                }
                let seen = self.cohorts.current_epoch();
                drop(guards);
                if active {
                    self.rotate_all(Some(seen), 0, true, false);
                }
                let target = if active {
                    self.cohorts.current_epoch()
                } else {
                    frozen_epoch.unwrap_or(seen)
                };
                self.wait_for_cohort(target);
                drained = true;
            }
            #[cfg(test)]
            self.after_ingest_drain();
            guards = self.write_partitions(&touched);
        }
        // A keyspace dropped while the runs were built fails the batch.
        batch.check_live()?;
        let mut shared = self.write_shared();
        let seq = self.alloc_seqs(1);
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
        #[cfg(feature = "diagnostics")]
        self.chunks.work(0, 0, raw, bytes);
        self.chunks.ingested(batch.payload_bytes());
        // The gate's partitions release the key scratch before its charge.
        let gated = gate.open(&mut guards);
        drop(gate);
        drop(batch_keys);
        drop(charge);
        drop(shared);
        drop(guards);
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
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Barrier, mpsc};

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
                    crate::run::workspace_estimate([]) + key_workspace,
                    key_workspace
                ]
            );
            assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
        }
    }

    #[test]
    fn ingestion_orders_after_writes_and_compaction_completed_during_its_build() {
        for compression in [Compression::Uncompressed, Compression::Zstd] {
            let engine = Engine::in_memory(Options {
                compression,
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            engine.ks().put(b"a", b"base").unwrap();
            engine.ks().put(b"b", b"base").unwrap();
            engine.flush().unwrap();
            settle(&engine);
            let built = Arc::new(Barrier::new(2));
            let resume = Arc::new(Barrier::new(2));
            let (a, b) = (Arc::clone(&built), Arc::clone(&resume));
            *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
                a.wait();
                b.wait();
            }));
            let snapshot = std::thread::scope(|scope| {
                let ingest = scope.spawn(|| {
                    let mut batch = WriteBatch::new();
                    batch.put(&engine.ks(), b"a", b"ingest");
                    batch.put(&engine.ks(), b"b", b"ingest");
                    batch.put(&engine.ks(), b"c", b"ingest");
                    engine.ingest_sorted(&batch).unwrap();
                });
                built.wait();
                engine.ks().put(b"a", b"new").unwrap();
                engine.ks().delete(b"b").unwrap();
                engine.flush().unwrap();
                settle(&engine);
                // Compaction can settle earlier writes while ingestion builds;
                // its later publication sequence must still win.
                assert_eq!(engine.get_seq(b"a"), Some((0, b"new".to_vec())));
                // The newer deletion has also been physically discarded.
                for run in &engine.core.read_state().only().runs {
                    assert!(
                        run.run
                            .get(b"b", &mut crate::run::ReadWorkspace::new())
                            .unwrap()
                            .is_none()
                    );
                }
                let snapshot = engine.snapshot();
                check_snapshot(&snapshot, &engine.ks(), [Some(b"new"), None, None]);
                resume.wait();
                ingest.join().unwrap();
                snapshot
            });
            // One publication sequence orders the already-built ingestion
            // after those settled writes. All reader paths agree.
            for key in [b"a", b"b", b"c"] {
                assert_eq!(engine.ks().get(key).unwrap().unwrap(), b"ingest");
            }
            let mut reader = engine.reader();
            let values = reader.multi_get(&engine.ks(), &[b"a", b"b", b"c"]).unwrap();
            assert!(values.iter().all(|value| *value == Some(&b"ingest"[..])));
            drop(values);
            check_snapshot(&engine.snapshot(), &engine.ks(), [Some(b"ingest"); 3]);
            check_snapshot(&snapshot, &engine.ks(), [Some(b"new"), None, None]);
            drop(snapshot);
            settle(&engine);
            check_snapshot(&engine.snapshot(), &engine.ks(), [Some(b"ingest"); 3]);
            assert_eq!(engine.engine_stats().last_seq, 5);
        }
    }

    #[test]
    fn a_checkpoint_during_ingestion_recovers_without_the_unpublished_batch() {
        let engine = Arc::new(Engine::in_memory(Options::default()).unwrap());
        engine.ks().put(b"a", b"before").unwrap();
        let dir = std::env::temp_dir().join(format!(
            "tessera-inflight-ingest-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let checkpoint_dir = dir.clone();
        let checkpoint_engine = Arc::clone(&engine);
        *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
            checkpoint_engine.checkpoint_to(&checkpoint_dir).unwrap();
        }));
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"a", b"ingest");
        batch.put(&engine.ks(), b"b", b"ingest");
        assert_eq!(engine.ingest_sorted(&batch), Ok(2));
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(recovered.engine_stats().last_seq, 1);
        check_snapshot(
            &recovered.snapshot(),
            &recovered.ks(),
            [Some(b"before"), None, None],
        );
        assert_eq!(recovered.ks().put_seq(b"c", b"after recovery"), Ok(2));
        check_snapshot(
            &engine.snapshot(),
            &engine.ks(),
            [Some(b"ingest"), Some(b"ingest"), None],
        );
        recovered.close().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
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
    fn coarse_overlap_drains_after_earlier_cohorts_without_rebuilding() {
        for full in [false, true] {
            let engine = Arc::new(
                Engine::in_memory(Options {
                    max_frozen_memtables: 1,
                    background_compaction: None,
                    ..Options::default()
                })
                .unwrap(),
            );
            // Test both a free frozen slot and an already full queue.
            if full {
                engine.ks().put(b"b", b"old unrelated").unwrap();
                let mut parts = engine.core.write_all_partitions();
                engine.core.freeze_cohort(&mut parts, false, None, false);
            }
            let during = Arc::clone(&engine);
            *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
                during.ks().put(b"b", b"unrelated").unwrap();
                *during.core.after_ingest_build.lock().unwrap() =
                    Some(Arc::new(|| panic!("ingestion rebuilt")));
            }));
            let mut batch = WriteBatch::new();
            batch.put(&engine.ks(), b"a", b"ingest");
            batch.put(&engine.ks(), b"c", b"ingest");
            let seq = engine.ingest_sorted(&batch).unwrap();
            assert_eq!(seq, if full { 3 } else { 2 });
            assert!(
                engine
                    .core
                    .after_ingest_build
                    .lock()
                    .unwrap()
                    .take()
                    .is_some()
            );
            assert_eq!(engine.engine_stats().flushes, if full { 2 } else { 1 });
            check_engine(
                &engine,
                [Some(b"ingest"), Some(b"unrelated"), Some(b"ingest")],
            );
            engine.flush().unwrap();
            settle(&engine);
            check_engine(
                &engine,
                [Some(b"ingest"), Some(b"unrelated"), Some(b"ingest")],
            );
        }
    }

    #[test]
    fn same_key_writes_and_deletes_order_at_publication_in_every_reader() {
        for compression in [Compression::Uncompressed, Compression::Zstd] {
            let engine = Arc::new(
                Engine::in_memory(Options {
                    compression,
                    background_compaction: None,
                    ..Options::default()
                })
                .unwrap(),
            );
            for key in [b"a", b"b", b"c"] {
                engine.ks().put(key, b"before").unwrap();
            }
            let during = Arc::clone(&engine);
            *engine.core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
                during.ks().put(b"a", b"during build").unwrap();
                during.ks().delete(b"b").unwrap();
            }));
            let mut batch = WriteBatch::new();
            for key in [b"a", b"b", b"c"] {
                batch.put(&engine.ks(), key, b"ingest");
            }
            let seq = engine.ingest_sorted(&batch).unwrap();
            assert_eq!(seq, 6);
            check_engine(&engine, [Some(b"ingest"); 3]);
            for key in [b"a", b"b", b"c"] {
                assert_eq!(engine.get_seq(key).unwrap().0, seq);
            }
            let at_publication = engine.snapshot();
            assert_eq!(engine.ks().put_seq(b"a", b"after"), Ok(seq + 1));
            assert_eq!(engine.ks().delete_seq(b"b"), Ok(seq + 2));
            check_engine(&engine, [Some(b"after"), None, Some(b"ingest")]);
            engine.flush().unwrap();
            settle(&engine);
            check_engine(&engine, [Some(b"after"), None, Some(b"ingest")]);
            check_snapshot(&at_publication, &engine.ks(), [Some(b"ingest"); 3]);
        }
    }

    #[test]
    fn effective_sequences_materialize_through_compaction_checkpoint_and_recovery() {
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
    fn later_overlapping_frozen_and_active_tables_publish_before_ingestion() {
        for compression in [Compression::Uncompressed, Compression::Zstd] {
            let engine = Engine::in_memory(Options {
                compression,
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            engine.ks().put(b"a", b"before").unwrap();
            let during = engine.clone();
            *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
                during.ks().put(b"a", b"later frozen").unwrap();
                let epoch = during.core.cohorts.current_epoch();
                during.core.rotate_all(Some(epoch), 0, true, false);
                during.ks().put(b"a", b"later active").unwrap();
                during.ks().delete(b"b").unwrap();
            }));
            let mut batch = WriteBatch::new();
            for key in [b"a", b"b", b"c"] {
                batch.put(&engine.ks(), key, b"ingest");
            }
            assert_eq!(engine.ingest_sorted(&batch), Ok(5));
            assert_eq!(engine.engine_stats().flushes, 3);
            check_engine(&engine, [Some(b"ingest"); 3]);
            engine.flush().unwrap();
            settle(&engine);
            check_engine(&engine, [Some(b"ingest"); 3]);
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
        engine.core.rotate_all(Some(0), 0, true, false);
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

    /// A writer that rewrites a batch key after every drain is held back
    /// once the first drain has not cleared the key: the ingest publishes
    /// after a bounded number of drains, and the held write lands after it.
    #[test]
    fn ingestion_finishes_while_a_writer_keeps_rewriting_its_key() {
        const BOUND: usize = 8;
        let engine = Arc::new(
            Engine::in_memory(Options {
                background_compaction: None,
                ..Options::default()
            })
            .unwrap(),
        );
        engine.ks().put(b"k", b"old").unwrap();
        let (command_tx, command_rx) = mpsc::channel::<usize>();
        let (done_tx, done_rx) = mpsc::channel();
        let writer_engine = Arc::clone(&engine);
        let writer = std::thread::spawn(move || {
            for n in command_rx {
                let value = format!("w{n}");
                let seq = writer_engine.ks().put_seq(b"k", value.as_bytes()).unwrap();
                // The hook may be gone once the ingest has published.
                let _ = done_tx.send(seq);
            }
        });
        let drains = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&drains);
        let core = Arc::downgrade(&engine.core);
        let done_rx = Mutex::new(done_rx);
        let command_tx = Mutex::new(command_tx);
        *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            let n = counted.fetch_add(1, Ordering::SeqCst);
            if n >= BOUND {
                return;
            }
            let core = core.upgrade().unwrap();
            let waits = core.ingest_gate_waits.load(Ordering::SeqCst);
            command_tx.lock().unwrap().send(n).unwrap();
            // The writer either rewrites the key or waits at the gate.
            crate::test_support::wait_until(|| {
                done_rx.lock().unwrap().try_recv().is_ok()
                    || core.ingest_gate_waits.load(Ordering::SeqCst) > waits
            });
        }));
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"k", b"batch");
        let seq = engine.ingest_sorted(&batch).unwrap();
        let hook = engine.core.after_ingest_drain.lock().unwrap().take();
        drop(hook);
        writer.join().unwrap();
        let drains = drains.load(Ordering::SeqCst);
        assert!(drains <= 2, "ingestion drained {drains} times");
        assert!(engine.core.ingest_gate_waits.load(Ordering::SeqCst) > 0);
        // The held write follows the batch.
        let last = format!("w{}", drains - 1);
        assert_eq!(
            engine.ks().get(b"k").unwrap().as_deref(),
            Some(last.as_bytes())
        );
        assert!(engine.engine_stats().last_seq > seq);
    }

    /// What became of a write started while an ingest's gate was closed.
    enum Probe {
        /// It completed with this sequence number.
        Done(u64),
        /// It waited at the gate; joining returns its sequence number.
        Held(std::thread::JoinHandle<u64>),
    }

    impl Probe {
        fn done(self) -> u64 {
            match self {
                Self::Done(seq) => seq,
                Self::Held(_) => panic!("a write of another key waited at the gate"),
            }
        }

        fn held(self) -> std::thread::JoinHandle<u64> {
            match self {
                Self::Held(writer) => writer,
                Self::Done(seq) => panic!("a write of a batch key took sequence {seq}"),
            }
        }
    }

    /// Starts `write` on its own thread and returns once it has either
    /// completed or waited at an ingest's gate.
    fn probe(engine: &Engine, write: impl FnOnce(&Engine) -> u64 + Send + 'static) -> Probe {
        let waits = engine.core.ingest_gate_waits.load(Ordering::SeqCst);
        let (done_tx, done_rx) = mpsc::channel();
        let writer_engine = engine.clone();
        let writer = std::thread::spawn(move || {
            let seq = write(&writer_engine);
            let _ = done_tx.send(seq);
            seq
        });
        let mut done = None;
        crate::test_support::wait_until(|| {
            done = done_rx.try_recv().ok();
            done.is_some() || engine.core.ingest_gate_waits.load(Ordering::SeqCst) > waits
        });
        match done {
            Some(seq) => {
                writer.join().unwrap();
                Probe::Done(seq)
            }
            None => Probe::Held(writer),
        }
    }

    /// Ingests `batch`, running `rewrite` after the first drain so that a
    /// batch key is found again and the gate closes, then `during` while the
    /// gate is closed. Returns the batch's sequence and `during`'s result.
    fn ingest_with_gate_closed<T: Send + 'static>(
        engine: &Engine,
        batch: &WriteBatch,
        rewrite: impl FnOnce(&Engine) + Send + 'static,
        during: impl FnOnce(&Engine) -> T + Send + 'static,
    ) -> (u64, T) {
        type Step = Box<dyn FnOnce(&Engine) + Send>;
        let result = Arc::new(Mutex::new(None));
        let output = Arc::clone(&result);
        let steps: Mutex<Vec<Step>> = Mutex::new(vec![
            Box::new(move |engine: &Engine| {
                let gated = (0..engine.core.partitions.len())
                    .any(|p| !engine.core.write_partition_at(p).ingest_gates.is_empty());
                let value = gated.then(|| during(engine));
                *output.lock().unwrap() = Some(value);
            }),
            Box::new(rewrite),
        ]);
        let hook_engine = engine.clone();
        *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            let step = steps.lock().unwrap().pop();
            if let Some(step) = step {
                step(&hook_engine);
            }
        }));
        let seq = engine.ingest_sorted(batch).unwrap();
        let hook = engine.core.after_ingest_drain.lock().unwrap().take();
        drop(hook);
        let value = result.lock().unwrap().take().expect("a second drain");
        (seq, value.expect("the gate closed after the first drain"))
    }

    fn gate_engine(partitions: usize) -> Engine {
        Engine::in_memory(Options {
            background_compaction: None,
            partitions: Some(partitions),
            ..Options::default()
        })
        .unwrap()
    }

    /// Writes of keys outside the batch, in the gated partition and inside
    /// the batch's key range, proceed and land before the batch.
    #[test]
    fn writes_of_other_keys_proceed_while_the_gate_is_closed() {
        let engine = gate_engine(1);
        let ks = engine.ks();
        ks.put(b"b", b"old").unwrap();
        let mut batch = WriteBatch::new();
        for key in [b"a", b"b", b"c"] {
            batch.put(&ks, key, b"batch");
        }
        let (seq, seqs) = ingest_with_gate_closed(
            &engine,
            &batch,
            |engine| engine.ks().put(b"b", b"again").unwrap(),
            |engine| {
                [
                    probe(engine, |engine| engine.ks().put_seq(b"bb", b"put").unwrap()).done(),
                    probe(engine, |engine| engine.ks().delete_seq(b"a0").unwrap()).done(),
                    probe(engine, |engine| {
                        let mut writes = WriteBatch::new();
                        writes.put(&engine.ks(), b"0", b"batched");
                        writes.put(&engine.ks(), b"z", b"batched");
                        engine.write_seq(&writes).unwrap()
                    })
                    .done(),
                ]
            },
        );
        for written in seqs {
            assert!(written < seq);
        }
        assert_eq!(ks.get(b"bb").unwrap().as_deref(), Some(&b"put"[..]));
        assert_eq!(ks.get(b"z").unwrap().as_deref(), Some(&b"batched"[..]));
        assert_eq!(engine.core.ingest_gate_waits.load(Ordering::SeqCst), 0);
    }

    /// Writes touching a batch key wait at the gate and land after the
    /// batch, whole batches included.
    #[test]
    fn writes_of_batch_keys_wait_and_land_after_the_batch() {
        let engine = gate_engine(1);
        let ks = engine.ks();
        ks.put(b"b", b"old").unwrap();
        let mut batch = WriteBatch::new();
        for key in [b"a", b"b", b"c"] {
            batch.put(&ks, key, b"batch");
        }
        let (seq, probes) = ingest_with_gate_closed(
            &engine,
            &batch,
            |engine| engine.ks().put(b"b", b"again").unwrap(),
            |engine| {
                [
                    probe(engine, |engine| engine.ks().put_seq(b"c", b"put").unwrap()),
                    probe(engine, |engine| {
                        let mut writes = WriteBatch::new();
                        writes.put(&engine.ks(), b"0", b"batched");
                        writes.put(&engine.ks(), b"a", b"batched");
                        engine.write_seq(&writes).unwrap()
                    }),
                ]
            },
        );
        for probe in probes {
            assert!(probe.held().join().unwrap() > seq);
        }
        assert_eq!(ks.get(b"a").unwrap().as_deref(), Some(&b"batched"[..]));
        assert_eq!(ks.get(b"b").unwrap().as_deref(), Some(&b"batch"[..]));
        assert_eq!(ks.get(b"c").unwrap().as_deref(), Some(&b"put"[..]));
    }

    /// A batch spanning partitions proceeds unless it touches a batch key,
    /// in which case all of it lands after the ingested batch.
    #[test]
    fn partition_spanning_writes_wait_only_for_batch_keys() {
        let engine = gate_engine(2);
        let ks = engine.keyspace("spread").unwrap();
        let mut by_partition = [Vec::new(), Vec::new()];
        for n in 0..64u8 {
            let key = vec![b'k', n];
            by_partition[ks.partition_of(&key)].push(key);
        }
        let [left, right] = by_partition;
        let mut batch = WriteBatch::new();
        let mut ingested = vec![left[0].clone(), right[0].clone()];
        ingested.sort();
        for key in &ingested {
            batch.put(&ks, key, b"batch");
        }
        ks.put(&left[0], b"old").unwrap();
        let rewrite = (ks.clone(), left[0].clone());
        let (writer_ks, other, held) = (
            ks.clone(),
            [left[1].clone(), right[1].clone()],
            [left[2].clone(), right[0].clone()],
        );
        let (seq, (free, gated)) = ingest_with_gate_closed(
            &engine,
            &batch,
            move |_| rewrite.0.put(&rewrite.1, b"again").unwrap(),
            move |engine| {
                let ks = writer_ks.clone();
                let free = probe(engine, move |engine| {
                    let mut writes = WriteBatch::new();
                    writes.put(&ks, &other[0], b"spread");
                    writes.put(&ks, &other[1], b"spread");
                    engine.write_seq(&writes).unwrap()
                });
                let ks = writer_ks;
                let gated = probe(engine, move |engine| {
                    let mut writes = WriteBatch::new();
                    writes.put(&ks, &held[0], b"spread");
                    writes.put(&ks, &held[1], b"spread");
                    engine.write_seq(&writes).unwrap()
                });
                (free, gated)
            },
        );
        assert!(free.done() < seq);
        assert!(gated.held().join().unwrap() > seq);
        assert_eq!(ks.get(&right[0]).unwrap().as_deref(), Some(&b"spread"[..]));
        assert_eq!(ks.get(&left[0]).unwrap().as_deref(), Some(&b"batch"[..]));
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
