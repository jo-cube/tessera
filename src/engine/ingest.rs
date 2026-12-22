//! Build private packed files and publish all affected keyspaces together.
//! Drain earlier cohorts, overlapping active keys and pending extensions.
//! A gate on keys rewritten during the drain ensures the next drain is final.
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
}

/// Holds back writes of an ingest's keys, from when its drain has once
/// failed to clear them until it publishes or fails. Writes of other keys
/// proceed; held writers wait in [`Core::wait_for_ingest_gate_since`].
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

    /// Between private build steps, wait without partition locks. Bulk
    /// workspace may fill the writer share exactly but may not spend the
    /// delete reserve. Convert that inclusive bound to a strict ceiling.
    fn ingest_room(&self, extra: usize) -> Result<(), UpdateError> {
        if let Some(limit) = self.memory_limit {
            let ledger = self.chunks.ledger();
            let ceiling = ledger
                .writer_limits()
                .0
                .saturating_add(1)
                .saturating_sub(extra);
            self.admit_below(ledger.totals().used(), ceiling, limit, false)?;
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
                .map(|space| (space.dictionaries.active(), space.prefix_filter()));
            let mut builder =
                RunBuilder::in_pool(self.encoding, self.target_block_compressed, &self.chunks);
            if let Some((dictionary, prefix_filter)) = &context {
                builder.set_dictionary(dictionary.as_ref());
                builder.prefix_filter(*prefix_filter, false);
            }
            let mut target = self.target_run_len;
            if let Some(limit) = self.memory_limit {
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
            .then(|| self.freeze_cohort(&mut all, false))
            .flatten();
            drop(all);
            if let Some(epoch) = frozen_epoch {
                self.wait_for_cohort(epoch)?;
                drained = true;
                #[cfg(test)]
                self.after_ingest_drain();
            }
            guards = self.write_partitions(touched);
        }
        // Allow one drain while writers can still replace batch keys.
        // If a copy remains, close the key gate and freeze it once.
        // Once no active copy remains, stop new freezes while draining
        // even disjoint cohorts (their stripe plans precede ours).
        // With both gates closed neither kind of overlap can return.
        loop {
            self.check_writing()?;
            let visible = self.cohorts.visible();
            let active = guards
                .iter()
                .any(|part| overlaps(&part.active.latest(), lo, keys()));
            let frozen_epoch =
                    // Even disjoint keys can already be encoded as a stripe extension.
                    visible.last().map(|cohort| cohort.epoch);
            drop(visible);
            if frozen_epoch.is_none() && !active {
                break;
            }
            if !active {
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
        self.check_writing()?;
        batch.check_live()?;
        self.admit_unlocked(resources::WriteKind::for_batch(batch))?;
        let accepted_epoch = self.cohorts.current_epoch();
        let key_workspace = size
            .key_bytes
            .saturating_add(batch.len().saturating_mul(size_of::<IndexedKey>()));
        // A sorted batch is already in builder order. Delay copying its
        // keys until there really is an active or frozen table to check.
        let direct = sorted;
        let workspace = crate::run::builder_workspace(self.target_block_compressed)
            .saturating_add(if direct { 0 } else { key_workspace });
        self.ingest_room(workspace)?;
        let mut charge = self
            .chunks
            .ledger()
            .charge(crate::ledger::Account::BuildWorkspace, workspace);
        let mut batch_keys = (!direct).then(|| BatchKeys::stage(batch, sorted, size.key_bytes));
        let built = if let Some(keys) = &batch_keys {
            self.build_ingestion(
                keys.indexed
                    .iter()
                    .map(|entry| batch.record(entry.operation)),
            )?
        } else {
            self.build_ingestion(batch.records())?
        };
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
        let batches = built
            .into_iter()
            .map(|space| {
                (
                    space.keyspace,
                    catalog::Batch::from_data(
                        &self.chunks,
                        space.runs.into_iter().map(catalog::Data::Packed),
                    ),
                )
            })
            .collect();
        self.wait_for_cohort(accepted_epoch)?;
        let touched = batch.partitions();
        let (mut gate, mut guards) = loop {
            let mut gate = None;
            let mut guards = self.write_partitions(&touched);
            batch.check_live()?;
            if !direct
                || self.cohorts.has_frozen()
                || guards.iter().any(|part| !part.active.is_empty())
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
            let ledger = self.chunks.ledger();
            if self.memory_limit.is_none() || ledger.totals().used() <= ledger.writer_limits().0 {
                break (gate, guards);
            }
            // A concurrent charge consumed the room we had at build end.
            // Release the locks before relief and check overlaps again,
            // including keys written or frozen while we waited.
            drop(guards);
            drop(gate);
            self.ingest_room(0)?;
        };
        let shared = self.write_shared();
        let (seq, retired) = self.waves.ingest(self, &shared, batches, |seq| {
            for part in &mut guards {
                part.last_seq = seq;
            }
            self.commit_parts(&touched, &guards);
        })?;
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

        Ok(seq)
    }

    /// Waits until an ingest opens its gate or a keyspace is dropped after
    /// `seen`, the gate generation observed while holding the partition lock,
    /// or returns `Stopped` on shutdown.
    pub(super) fn wait_for_ingest_gate_since(&self, seen: u64) -> Result<(), UpdateError> {
        self.ingest_gate.wait_since(seen, &self.closing, || {
            #[cfg(test)]
            self.ingest_gate_waits.fetch_add(1, Ordering::SeqCst);
        });
        self.check_writing()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                    crate::run::builder_workspace(crate::run::TARGET_BLOCK_COMPRESSED)
                        + if keys[0] < keys[1] { 0 } else { key_workspace },
                    key_workspace
                ]
            );
            crate::test_support::wait_until(|| engine.engine_stats().build_workspace_bytes == 0);
        }
    }

    #[test]
    fn ingestion_recovers_unused_credit_after_draining_an_overlap() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(32 << 20),
            partitions: Some(1),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        ks.put(b"a", b"old").unwrap();
        let mut batch = WriteBatch::new();
        batch.put(&ks, b"a", b"new");

        // The build and key scratch already fit. A disjoint write leaves
        // pressure at the last check, with the partition locked.
        let after = engine.clone();
        let (send, held) = std::sync::mpsc::channel();
        *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            after.core.after_ingest_drain.lock().unwrap().take();
            after.wait_for_compaction().unwrap();
            after.ks().put(b"b", b"other").unwrap();
            let ledger = after.core.chunks.ledger();
            let remaining = ledger.writer_limits().0 - ledger.used();
            send.send(ledger.charge(crate::ledger::Account::Retained, remaining + 1))
                .unwrap();
        }));

        assert_eq!(engine.ingest_sorted(&batch), Ok(3));
        drop(held.try_recv().unwrap());
        check_snapshot(
            &engine.snapshot(),
            &ks,
            [Some(b"new"), Some(b"other"), None],
        );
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

    #[test]
    fn ingestion_finishes_earlier_cohorts_after_a_flush_worker_failure() {
        let engine = Engine::in_memory(Options::default()).unwrap();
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
        check_snapshot(
            &engine.snapshot(),
            &engine.ks(),
            [Some(b"ingest"), None, Some(b"ingest")],
        );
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
