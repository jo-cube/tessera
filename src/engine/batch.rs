//! A batch owns its bytes and remembers insertion order. `write` commits
//! the whole list. Independent groups use the same admission and publication.

use super::*;
use resources::WriteKind;
use std::ops::Range;

#[derive(Clone, Debug)]
struct Operation {
    keyspace: u32,
    key: Range<usize>,
    value: Option<Range<usize>>,
}

/// A reusable list of puts and deletes in the keyspaces of one engine,
/// applied atomically and in insertion order by [`Engine::write`]: later
/// operations on a key win. For independent operations, see
/// [`Engine::write_each`]. Key and value bytes are copied into one reusable
/// buffer when appended; limits are checked when it is written.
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
        self.note(keyspace);
        self.has_put = true;
        let key = self.append(key);
        let value = Some(self.append(value));
        self.operations.push(Operation {
            keyspace: keyspace.id(),
            key,
            value,
        });
    }

    /// Appends a delete of `key` in `keyspace`, copying the key. Deleting a
    /// missing key succeeds.
    pub fn delete(&mut self, keyspace: &Keyspace, key: &[u8]) {
        self.note(keyspace);
        let key = self.append(key);
        self.operations.push(Operation {
            keyspace: keyspace.id(),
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
        self.has_put = false;
    }

    fn note(&mut self, keyspace: &Keyspace) {
        let (engine, _) = self
            .engine
            .get_or_insert_with(|| (keyspace.engine_id(), keyspace.shared_name()));
        if *engine != keyspace.engine_id() && self.foreign.is_none() {
            self.foreign = Some(keyspace.shared_name());
        }
        let id = keyspace.id();
        if !self.live.iter().any(|(seen, _)| *seen == id) {
            self.live.push((id, keyspace.shared_live()));
        }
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

    /// Checks every record against `budget` and sums the batch's charge.
    /// Inlined, so that `Engine::write` stays one function on its path.
    #[inline(always)]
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
            let _writers = self.lock_writers();
            return Ok(self.current_seq());
        }
        let size = batch.validate(self.memtable_budget)?;
        let charge = size.charge;
        if charge >= self.bulk_ingest_min || charge > self.memtable_budget.min(u32::MAX as usize) {
            let sorted = batch.is_sorted();
            if sorted || charge > self.memtable_budget.min(u32::MAX as usize) {
                return self.ingest_batch(batch, sorted, size);
            }
        }
        self.apply(batch.records(), charge, WriteKind::for_batch(batch), || {
            batch.check_live()
        })
    }

    /// Keep independent writes within the space one rotation can take.
    /// Check every record before admitting the first group. Only advance
    /// the retry position after a whole group has committed.
    pub(super) fn write_each(
        &self,
        batch: &WriteBatch,
        done: &mut usize,
    ) -> Result<(), UpdateError> {
        let total = batch.validate(self.memtable_budget)?.charge;
        let limit = self.rotation_budget().min(u32::MAX as usize);
        let kind = WriteKind::for_batch(batch);
        while *done < batch.len() {
            let (mut end, mut charge) = (batch.len(), total);
            if total > limit {
                end = *done;
                charge = 0;
                while end < batch.len() {
                    let (id, key, value) = batch.record(end);
                    let next = accepted_bytes(id, key, value);
                    if end != *done && next > limit.saturating_sub(charge) {
                        break;
                    }
                    charge += next;
                    end += 1;
                }
            }
            self.apply((*done..end).map(|i| batch.record(i)), charge, kind, || {
                batch.check_live()
            })?;
            *done = end;
        }
        Ok(())
    }

    pub(super) fn update(
        &self,
        keyspace: u32,
        live: &AtomicBool,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<u64, UpdateError> {
        self.validate_record(KeyPrefix::new(keyspace), key, value)?;
        self.apply(
            std::iter::once((keyspace, key, value)),
            accepted_bytes(keyspace, key, value),
            WriteKind::for_single(keyspace, value),
            || {
                live.load(Ordering::Acquire)
                    .then_some(())
                    .ok_or(UpdateError::KeyspaceDropped)
            },
        )
    }

    /// Every retry rechecks liveness and the ingest gate under its stripe.
    /// Release it before waiting for memory, an ingestion or a rotation.
    fn apply<'a>(
        &self,
        ops: impl ExactSizeIterator<Item = (u32, &'a [u8], Value<'a>)> + Clone,
        charge: usize,
        kind: WriteKind<'_>,
        live: impl Fn() -> Result<(), UpdateError>,
    ) -> Result<u64, UpdateError> {
        self.waves.pace(self, charge);
        #[cfg(test)]
        self.hooks.before_admit.run(());
        let _large = self.large_write(charge);
        let i = STRIPE.with(|s| *s);
        let mut ceiling = None;
        loop {
            let mut writer = self.writer(i);
            self.check_writing()?;
            live()?;
            if self.ingesting.load(Ordering::Acquire)
                && self
                    .overlaps
                    .lock()
                    .expect(LOCK)
                    .iter()
                    .any(|keys| ops.clone().any(|(id, key, _)| keys.contains(id, key)))
            {
                let gate = self.ingest_gate.generation();
                drop(writer);
                self.wait_for_ingest_gate_since(gate)?;
                continue;
            }
            if self.memory_limit.is_some()
                && !self.memory_admits(std::slice::from_ref(&writer), kind, ceiling, charge)
            {
                drop(writer);
                ceiling = Some(self.admit_sized(kind, charge)?);
                continue;
            }
            assert!(
                ops.len() as u64 <= Clock::MAX - self.current_seq(),
                "{SEQUENCES}"
            );
            let input = ops.clone().map(|(id, key, value)| {
                (
                    KeyPrefix::new(id),
                    key,
                    match value {
                        Value::Bytes(v) => Some(v),
                        Value::Tombstone => None,
                    },
                )
            });
            let Some(end) = writer
                .active
                .write_group(charge, self.rotation_budget(), input)
            else {
                let seen = self.cohorts.current_epoch();
                drop(writer);
                self.rotate_all(Some(seen), charge, true);
                continue;
            };
            let mut payload = 0;
            for (id, key, value) in ops {
                writer.has_deletes |= matches!(value, Value::Tombstone);
                *writer.accepted.entry(id).or_default() += accepted_bytes(id, key, value);
                payload += key.len()
                    + match value {
                        Value::Bytes(v) => v.len(),
                        Value::Tombstone => 0,
                    };
            }
            self.chunks.ingested_in(i, payload);
            self.crossed_quiet_tail(0, writer.active.used());
            return Ok(end);
        }
    }
}

impl AsRef<[u8]> for KeyPrefix {
    fn as_ref(&self) -> &[u8] {
        self.as_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_memtable_batch_can_use_the_last_sequence() {
        {
            let engine = Engine::in_memory(Options {
                last_seq: Clock::MAX - 8,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.ks();
            let mut batch = WriteBatch::new();
            for i in 0..8 {
                batch.put(&ks, &[i], &[i]);
            }
            assert_eq!(engine.write_seq(&batch), Ok(Clock::MAX));
            for i in 0..8 {
                assert_eq!(ks.get(&[i]).unwrap(), Some(vec![i]));
            }
        }
    }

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

    /// A batch overwriting keys a snapshot sees leaves the snapshot as it was.
    #[test]
    fn a_batch_under_a_snapshot_leaves_it_unchanged() {
        {
            let engine = Engine::in_memory(Options::default()).unwrap();
            let ks = engine.keyspace("data").unwrap();
            let key = |i: u32| i.wrapping_mul(2_654_435_761).to_be_bytes();
            let mut batch = WriteBatch::new();
            for i in 0..4_000u32 {
                batch.put(&ks, &key(i), b"old");
            }
            engine.write(&batch).unwrap();
            let snapshot = engine.snapshot();
            let mut batch = WriteBatch::new();
            for i in (0..4_000u32).step_by(7) {
                batch.put(&ks, &key(i), b"new");
            }
            engine.write(&batch).unwrap();
            let mut reader = snapshot.reader();
            for i in 0..4_000u32 {
                assert_eq!(reader.get(&ks, &key(i)).unwrap(), Some(&b"old"[..]));
                let now = if i % 7 == 0 { b"new" } else { b"old" };
                assert_eq!(ks.get(&key(i)).unwrap().unwrap(), now);
            }
        }
    }
}
