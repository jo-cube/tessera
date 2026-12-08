//! Owned, reusable atomic write batches. Operations retain insertion order
//! and share a byte arena; complete preflight precedes any publication so
//! rejected batches consume no sequences and expose no partial writes.

use super::*;
use std::ops::Range;

#[derive(Clone, Debug)]
struct Operation {
    keyspace: u32,
    partition: u16,
    key: Range<usize>,
    value: Option<Range<usize>>,
}

/// A reusable list of puts and deletes in the keyspaces of one engine,
/// applied atomically and in insertion order by [`Engine::write`]: later
/// operations on a key win. Key and value bytes are copied into one
/// reusable buffer when appended; limits are checked when it is written.
///
/// ```
/// use tessera::{Engine, Options, WriteBatch};
///
/// let engine = Engine::in_memory(Options::default())?;
/// let users = engine.keyspace("users")?;
/// let mut batch = WriteBatch::new();
/// batch.put(&users, b"user/1", b"ada");
/// batch.put(&users, b"user/2", b"grace");
/// batch.delete(&users, b"user/1");
/// engine.write(&batch)?;
/// assert_eq!(users.get(b"user/1")?, None);
/// assert_eq!(users.get(b"user/2")?.as_deref(), Some(&b"grace"[..]));
/// # Ok::<(), tessera::Error>(())
/// ```
#[derive(Clone, Debug, Default)]
pub struct WriteBatch {
    bytes: Vec<u8>,
    operations: Vec<Operation>,
    /// The engine and name of the first keyspace appended.
    engine: Option<(u64, Arc<str>)>,
    /// The name of a keyspace of another engine, if one was appended.
    foreign: Option<Arc<str>>,
    /// Distinct keyspaces referenced by this batch and their live flags.
    live: Vec<(u32, Arc<std::sync::atomic::AtomicBool>)>,
    /// Whether operations name more than one keyspace.
    mixed: bool,
    /// Partition of the first operation, if any.
    first_partition: Option<u16>,
    /// Whether operations target more than one partition.
    multi_partition: bool,
    /// Whether any operation in this batch is a put.
    has_put: bool,
}

impl WriteBatch {
    /// Creates an empty batch without allocating.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a put of `key` in `keyspace`, copying the key and value.
    pub fn put(&mut self, keyspace: &Keyspace, key: &[u8], value: &[u8]) {
        let partition = self.note(keyspace, key);
        self.has_put = true;
        let key = self.append(key);
        let value = Some(self.append(value));
        self.operations.push(Operation {
            keyspace: keyspace.id(),
            partition,
            key,
            value,
        });
    }

    /// Appends a delete of `key` in `keyspace`, copying the key. Deleting a
    /// missing key succeeds.
    pub fn delete(&mut self, keyspace: &Keyspace, key: &[u8]) {
        let partition = self.note(keyspace, key);
        let key = self.append(key);
        self.operations.push(Operation {
            keyspace: keyspace.id(),
            partition,
            key,
            value: None,
        });
    }

    /// Returns the number of operations, including repeated keys.
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    /// Returns whether the batch has no operations.
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Removes all operations while keeping both buffers' capacity.
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.operations.clear();
        self.engine = None;
        self.foreign = None;
        self.live.clear();
        self.mixed = false;
        self.first_partition = None;
        self.multi_partition = false;
        self.has_put = false;
    }

    fn note(&mut self, keyspace: &Keyspace, key: &[u8]) -> u16 {
        let (engine, _) = self
            .engine
            .get_or_insert_with(|| (keyspace.engine_id(), keyspace.shared_name()));
        if *engine != keyspace.engine_id() && self.foreign.is_none() {
            self.foreign = Some(keyspace.shared_name());
        }
        let id = keyspace.id();
        self.mixed |= self
            .operations
            .first()
            .is_some_and(|first| first.keyspace != id);
        if !self.live.iter().any(|(seen, _)| *seen == id) {
            self.live.push((id, keyspace.shared_live()));
        }
        let partition = keyspace.partition_of(key) as u16;
        match self.first_partition {
            None => self.first_partition = Some(partition),
            Some(first) if first != partition => self.multi_partition = true,
            Some(_) => {}
        }
        partition
    }

    /// Distinct partitions touched by this batch, in ascending order.
    pub(super) fn partitions(&self) -> Vec<usize> {
        let Some(first) = self.first_partition else {
            return Vec::new();
        };
        if !self.multi_partition {
            return vec![usize::from(first)];
        }
        let mut parts = Vec::new();
        for op in &self.operations {
            let p = usize::from(op.partition);
            if !parts.contains(&p) {
                parts.push(p);
            }
        }
        parts.sort_unstable();
        parts
    }

    fn append(&mut self, bytes: &[u8]) -> Range<usize> {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(bytes);
        start..self.bytes.len()
    }

    /// Total key and value payload bytes held by the batch.
    pub(super) fn payload_bytes(&self) -> usize {
        self.bytes.len()
    }

    /// Whether the batch is non-empty and every operation is a delete.
    pub(super) fn is_all_deletes(&self) -> bool {
        !self.operations.is_empty() && !self.has_put
    }

    /// Distinct keyspace IDs referenced by this batch.
    pub(super) fn keyspace_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.live.iter().map(|(id, _)| *id)
    }

    /// Each operation's keyspace, key and value, in insertion order.
    pub(super) fn records(&self) -> impl ExactSizeIterator<Item = (u32, &[u8], Value<'_>)> + Clone {
        self.operations.iter().map(|op| self.operation_record(op))
    }

    /// The operation at this position, borrowing directly from the batch.
    pub(super) fn record(&self, index: usize) -> (u32, &[u8], Value<'_>) {
        self.operation_record(&self.operations[index])
    }

    fn operation_record(&self, op: &Operation) -> (u32, &[u8], Value<'_>) {
        (
            op.keyspace,
            &self.bytes[op.key.clone()],
            op.value.as_ref().map_or(Value::Tombstone, |range| {
                Value::Bytes(&self.bytes[range.clone()])
            }),
        )
    }

    /// Checks that every keyspace in the batch belongs to `engine`.
    pub(super) fn check_engine(&self, engine: u64) -> Result<(), Error> {
        let Some((first_engine, first_name)) = &self.engine else {
            return Ok(());
        };
        if *first_engine != engine {
            return Err(if self.foreign.is_some() {
                Error::unknown_keyspace(first_name)
            } else {
                Error::new(
                    ErrorKind::UnknownKeyspace,
                    "the batch's keyspaces belong to another engine",
                )
            });
        }
        if let Some(name) = &self.foreign {
            return Err(Error::unknown_keyspace(name));
        }
        Ok(())
    }

    /// Refuses the whole batch unless every keyspace it names is live.
    pub(super) fn check_live(&self) -> Result<(), UpdateError> {
        if self
            .live
            .iter()
            .all(|(_, live)| live.load(std::sync::atomic::Ordering::Acquire))
        {
            Ok(())
        } else {
            Err(UpdateError::KeyspaceDropped)
        }
    }
}

/// The batch's memtable charge and the bytes needed to stage its prefixed keys.
pub(super) struct BatchSize {
    pub(super) charge: usize,
    pub(super) key_bytes: usize,
}

impl WriteBatch {
    /// Whether the operations are strictly ascending in the memtables'
    /// order: by keyspace prefix, then key.
    pub(super) fn is_sorted(&self) -> bool {
        self.operations.windows(2).all(|pair| {
            let [a, b] = [&pair[0], &pair[1]]
                .map(|op| (KeyPrefix::new(op.keyspace), &self.bytes[op.key.clone()]));
            (a.0.as_bytes(), a.1) < (b.0.as_bytes(), b.1)
        })
    }

    pub(super) fn validate(&self, budget: usize) -> Result<BatchSize, UpdateError> {
        let mut charge = 0usize;
        let mut key_bytes = 0;
        for (keyspace, key, value) in self.records() {
            let len = match value {
                Value::Bytes(bytes) => bytes.len(),
                Value::Tombstone => 0,
            };
            if key.len() > MAX_KEY_LEN {
                return Err(UpdateError::Rejected(WriteError::KeyTooLong {
                    len: key.len(),
                }));
            }
            if len > MAX_VALUE_LEN {
                return Err(UpdateError::Rejected(WriteError::ValueTooLong { len }));
            }
            // As the memtable charges it: the key behind its keyspace prefix.
            let key_len = KeyPrefix::new(keyspace).as_bytes().len() + key.len();
            let record = key_len + len + ENTRY_OVERHEAD;
            if record > budget {
                return Err(UpdateError::Rejected(WriteError::RecordExceedsBudget {
                    charge: record,
                    budget,
                }));
            }
            charge = charge.saturating_add(record);
            key_bytes += key_len;
        }
        Ok(BatchSize { charge, key_bytes })
    }
}

impl Core {
    /// Applies `batch` atomically and returns its last sequence number, or
    /// the current one for an empty batch.
    pub(super) fn write_batch(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        if batch.is_empty() {
            let _parts = self.read_all_partitions();
            return Ok(self.current_seq());
        }
        let size = batch.validate(self.memtable_budget)?;
        let charge = size.charge;
        if charge >= self.bulk_ingest_min || charge > self.memtable_budget {
            let sorted = batch.is_sorted();
            if sorted || charge > self.memtable_budget {
                return self.ingest_batch(batch, sorted, size);
            }
        }
        if batch.multi_partition {
            return self.write_batch_multi(batch);
        }
        let p = usize::from(batch.first_partition.unwrap());
        if batch.len() == 1 {
            let (keyspace, key, value) = batch.records().next().unwrap();
            return self.combine_single(p, keyspace, &batch.live[0].1, key, value);
        }
        self.combine_batch(p, batch, charge)
    }

    pub(super) fn write_batch_direct(
        &self,
        p: usize,
        batch: &WriteBatch,
        charge: usize,
    ) -> Result<u64, UpdateError> {
        let part = self.admit_at(
            self.write_partition_at(p),
            p,
            resources::WriteKind::for_batch(batch),
        )?;
        self.apply_batch(p, part, batch, charge).0
    }

    /// The memtable charge of the operations of `batch` (those of partition
    /// `filter`, if given) in `part`, for admission against `room` bytes.
    /// While a view shares the table, an upper bound that descends no tree;
    /// only when it exceeds `room`, the sum of each operation's exact charge
    /// in the current tree, which bounds the batch's charge as well.
    fn batch_needed_for(
        part: &mut PartState,
        batch: &WriteBatch,
        filter: Option<usize>,
        base_charge: usize,
        room: usize,
    ) -> usize {
        if !part.active.has_shared_storage() {
            return base_charge;
        }
        let in_part = |op: &&Operation| filter.is_none_or(|p| usize::from(op.partition) == p);
        let ops = match filter {
            None => batch.operations.len(),
            Some(_) => batch.operations.iter().filter(in_part).count(),
        };
        let bound = base_charge.saturating_add(part.active.shared_write_bound(ops));
        if bound <= room {
            return bound;
        }
        let (ops, copy) =
            batch
                .operations
                .iter()
                .filter(in_part)
                .fold((0usize, 0usize), |(ops, copy), op| {
                    let (ks, key, val) = batch.operation_record(op);
                    let (op_c, chunk) = part.active.write_charge(KeyPrefix::new(ks).key(key), val);
                    (ops.saturating_add(op_c), copy.max(chunk))
                });
        ops.saturating_add(copy)
    }

    /// Writes `batch` under `part`, a lock `admit_at` returned, admitting
    /// again after any rotation.
    pub(super) fn apply_batch<'s>(
        &'s self,
        p: usize,
        mut part: PartWriteGuard<'s>,
        batch: &WriteBatch,
        charge: usize,
    ) -> (Result<u64, UpdateError>, Option<PartWriteGuard<'s>>) {
        loop {
            if let Err(error) = batch.check_live() {
                return (Err(error), Some(part));
            }
            if part.gated_batch(batch) {
                self.wait_for_ingest_gate(part);
            } else {
                let memory = part.active.memory();
                let est = self.est_active_charged(&part);
                let local_room = memory.budget.saturating_sub(memory.charged);
                let global_room = if est <= memory.charged {
                    usize::MAX
                } else {
                    self.memtable_budget.saturating_sub(est)
                };
                let room = local_room.min(global_room);
                let needed = Self::batch_needed_for(&mut part, batch, None, charge, room);
                let local_fits = needed <= local_room;
                let global_fits = needed <= global_room;
                if local_fits && global_fits {
                    let was_below = est < self.quiet_tail_min();
                    let start = self.alloc_seqs(batch.len() as u64);
                    let end = self.write_batch_into(p, &mut part, batch, start);
                    let after = self.note_active_charged(&mut part);
                    if was_below && after >= self.quiet_tail_min() {
                        self.arm_quiet_tail();
                    }
                    return (Ok(end), Some(part));
                }
                let seen = self.cohorts.current_epoch();
                let timing = part.active.has_shared_storage();
                drop(part);
                self.rotate_all(Some(seen), needed, !local_fits, timing);
            }
            match self.admit_at(
                self.write_partition_at(p),
                p,
                resources::WriteKind::for_batch(batch),
            ) {
                Ok(next) => part = next,
                Err(error) => return (Err(error), None),
            }
        }
    }

    /// Writes `batch` into `part` with pre-allocated sequences `[start, start + batch.len())`.
    pub(super) fn write_batch_into(
        &self,
        p: usize,
        part: &mut PartState,
        batch: &WriteBatch,
        start: u64,
    ) -> u64 {
        let single_prefix = (!batch.mixed)
            .then(|| {
                batch
                    .operations
                    .first()
                    .map(|op| KeyPrefix::new(op.keyspace))
            })
            .flatten();
        let mut seq = start;
        for (keyspace, key, value) in batch.records() {
            let prefix = single_prefix.unwrap_or_else(|| KeyPrefix::new(keyspace));
            part.active
                .write(prefix.key(key), seq, value)
                .expect("preflight admitted every batch operation");
            part.accept(keyspace, key, value);
            part.last_seq = seq;
            seq += 1;
        }
        self.chunks.ingested_in(p, batch.bytes.len());
        shared_writes::note(Scope::Partition, 1);
        seq - 1
    }

    /// Applies a batch spanning multiple partitions under ascending write locks,
    /// running every room check before allocating sequence numbers.
    fn write_batch_multi(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        let parts = batch.partitions();
        let mut base_charges = vec![0usize; parts.len()];
        let mut payload_bytes = vec![0usize; parts.len()];
        for op in &batch.operations {
            let idx = parts.binary_search(&usize::from(op.partition)).unwrap();
            let key_len = KeyPrefix::new(op.keyspace).as_bytes().len() + op.key.len();
            let val_len = op.value.as_ref().map_or(0, Range::len);
            base_charges[idx] =
                base_charges[idx].saturating_add(key_len + val_len + ENTRY_OVERHEAD);
            payload_bytes[idx] += op.key.len() + val_len;
        }
        let kind = resources::WriteKind::for_batch(batch);
        // The admission of `admit_at`, over every partition the batch
        // touches.
        let mut ceiling = None;
        loop {
            let mut guards = self.write_partitions(&parts);
            let hold = if self.level0_full() {
                Some(Hold::Stop)
            } else {
                guards
                    .iter_mut()
                    .find_map(|part| self.pacing_due(part))
                    .map(Hold::Credit)
            };
            if let Some(hold) = hold {
                drop(guards);
                self.wait_for_progress(hold)
                    .map_err(UpdateError::Compaction)?;
                continue;
            }
            if !self.memory_admits(&guards, kind, ceiling) {
                drop(guards);
                ceiling = Some(self.admit_unlocked(kind)?);
                continue;
            }
            if guards.iter().any(|part| !part.ingest_gates.is_empty())
                && batch.operations.iter().any(|op| {
                    let idx = parts.binary_search(&usize::from(op.partition)).unwrap();
                    let (keyspace, key, _) = batch.operation_record(op);
                    guards[idx].gated(keyspace, key)
                })
            {
                self.wait_for_ingest_gate(guards);
                continue;
            }
            batch.check_live()?;
            let est = self.est_active_charged_multi(&guards);
            let (mut local_full, mut global_full, mut total_needed) = (false, false, 0usize);
            // Bounds first; exact charges if their sum does not fit.
            for exact in [false, true] {
                (local_full, total_needed) = (false, 0);
                for (idx, (&p, guard)) in parts.iter().zip(&mut guards).enumerate() {
                    let mem = guard.active.memory();
                    let local_room = mem.budget.saturating_sub(mem.charged);
                    let room = if exact { 0 } else { local_room };
                    let needed =
                        Self::batch_needed_for(guard, batch, Some(p), base_charges[idx], room);
                    local_full |= needed > local_room;
                    total_needed = total_needed.saturating_add(needed);
                }
                global_full = est > 0 && est.saturating_add(total_needed) > self.memtable_budget;
                if !global_full {
                    break;
                }
            }
            if local_full || global_full {
                let seen = self.cohorts.current_epoch();
                let timing = guards.iter_mut().any(|p| p.active.has_shared_storage());
                drop(guards);
                self.rotate_all(Some(seen), total_needed, local_full, timing);
                continue;
            }
            let was_below = est < self.quiet_tail_min();
            let start = self.alloc_seqs(batch.len() as u64);
            let mut seq = start;
            #[cfg(test)]
            let mut first_written: Option<usize> = None;
            #[cfg(test)]
            let mut hooked = false;
            for op in &batch.operations {
                let target_part = usize::from(op.partition);
                #[cfg(test)]
                if !hooked && first_written.is_some_and(|first| first != target_part) {
                    hooked = true;
                    let hook = self.after_multi_batch_partition.lock().unwrap().clone();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                let idx = parts.binary_search(&target_part).unwrap();
                let (ks, key, value) = batch.operation_record(op);
                let prefix = KeyPrefix::new(ks);
                guards[idx]
                    .active
                    .write(prefix.key(key), seq, value)
                    .expect("preflight admitted every batch operation");
                guards[idx].accept(ks, key, value);
                guards[idx].last_seq = seq;
                #[cfg(test)]
                first_written.get_or_insert(target_part);
                seq += 1;
            }
            for (idx, (&p, guard)) in parts.iter().zip(&mut guards).enumerate() {
                self.note_active_charged(guard);
                self.chunks.ingested_in(p, payload_bytes[idx]);
                shared_writes::note(Scope::Partition, 1);
            }
            if was_below && self.est_active_charged_multi(&guards) >= self.quiet_tail_min() {
                self.arm_quiet_tail();
            }
            return Ok(seq - 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_engine_batch_names_the_foreign_keyspace() {
        let local_engine = Engine::in_memory(Options::default()).unwrap();
        let other_engine = Engine::in_memory(Options::default()).unwrap();
        let local = local_engine.keyspace("local").unwrap();
        let foreign = other_engine.keyspace("foreign").unwrap();

        let mut batch = WriteBatch::new();
        batch.put(&foreign, b"a", b"1");
        batch.put(&local, b"b", b"2");

        let error = local_engine.write(&batch).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnknownKeyspace);
        assert!(
            error.to_string().contains("\"foreign\""),
            "expected foreign keyspace in error, got: {error}"
        );

        let mut reversed = WriteBatch::new();
        reversed.put(&local, b"a", b"1");
        reversed.put(&foreign, b"b", b"2");
        let error = local_engine.write(&reversed).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnknownKeyspace);
        assert!(
            error.to_string().contains("\"foreign\""),
            "expected foreign keyspace in error, got: {error}"
        );
    }

    /// A batch written while a snapshot shares the active tables, in one
    /// partition and across several, descends a tree once per record.
    #[test]
    fn a_batch_under_a_snapshot_descends_once_per_record() {
        for partitions in [1, 4] {
            let engine = Engine::in_memory(Options {
                partitions: Some(partitions),
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.keyspace("data").unwrap();
            let mut batch = WriteBatch::new();
            for i in 0..4_000u32 {
                batch.put(&ks, &i.wrapping_mul(2_654_435_761).to_be_bytes(), b"old");
            }
            engine.write(&batch).unwrap();
            let snapshot = engine.snapshot();
            let mut batch = WriteBatch::new();
            for i in 0..256u32 {
                batch.put(
                    &ks,
                    &(i * 7).wrapping_mul(2_654_435_761).to_be_bytes(),
                    b"new",
                );
            }
            let before = crate::memtable::descents();
            engine.write(&batch).unwrap();
            assert_eq!(crate::memtable::descents() - before, 256, "{partitions}");
            assert_eq!(
                snapshot.reader().get(&ks, &0u32.to_be_bytes()).unwrap(),
                Some(&b"old"[..])
            );
        }
    }

    #[test]
    fn small_batch_under_snapshot_does_not_flush_partly_filled_memtable() {
        let engine = Engine::in_memory(Options {
            memtable_size: 1 << 20,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("data").unwrap();
        ks.put(b"seed", &[1u8; 64 << 10]).unwrap();
        let snapshot = engine.snapshot();
        let before = engine.engine_stats();

        let mut batch = WriteBatch::new();
        for i in 0..100u32 {
            batch.put(&ks, &i.to_be_bytes(), b"val");
        }
        engine.write(&batch).unwrap();

        let after = engine.engine_stats();
        assert_eq!(after.flushes, before.flushes);
        assert!(after.frozen.is_none());
        assert_eq!(after.runs, 0);
        assert_eq!(
            snapshot.reader().get(&ks, b"seed").unwrap(),
            Some(&[1u8; 64 << 10][..])
        );
        assert_eq!(
            ks.get(&99u32.to_be_bytes()).unwrap().as_deref(),
            Some(&b"val"[..])
        );
    }
}
