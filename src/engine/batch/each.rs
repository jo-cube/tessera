//! Split independent writes by partition. Each slice preserves input order
//! and commits through its partition's ordinary write queue.

use super::*;
use crate::engine::options::MAX_PARTITIONS;

/// Number of partition indices stored inline before allocating a vector.
pub(in crate::engine) const INLINE_OPS: usize = wide::PARALLEL_OPS - 1;

/// The operations of a batch that route to one partition, in input order,
/// borrowed from the batch.
#[derive(Clone, Copy)]
pub(in crate::engine) struct Slice<'a> {
    batch: &'a WriteBatch,
    /// Positions in `batch`, ascending.
    indices: &'a [usize],
    /// The distinct keyspaces of these operations.
    keyspaces: &'a [u32],
    charge: usize,
    payload: usize,
    all_deletes: bool,
}

impl<'a> Slice<'a> {
    fn operations(self) -> impl Iterator<Item = &'a Operation> + Clone {
        self.indices.iter().map(|&i| &self.batch.operations[i])
    }

    pub(in crate::engine) fn charge(self) -> usize {
        self.charge
    }

    pub(in crate::engine) fn payload_bytes(self) -> usize {
        self.payload
    }

    pub(in crate::engine) fn len(self) -> usize {
        self.indices.len()
    }

    pub(in crate::engine) fn keyspaces(self) -> &'a [u32] {
        self.keyspaces
    }

    pub(in crate::engine) fn write_kind(self) -> resources::WriteKind<'a> {
        if self.all_deletes {
            resources::WriteKind::DeleteKeyspaces(self.keyspaces)
        } else {
            resources::WriteKind::Put
        }
    }

    pub(in crate::engine) fn check_live(self) -> Result<(), UpdateError> {
        if self
            .keyspaces
            .iter()
            .all(|&id| self.batch.live_flag(id).load(Ordering::Acquire))
        {
            Ok(())
        } else {
            Err(UpdateError::KeyspaceDropped)
        }
    }

    pub(in crate::engine) fn gated(self, part: &PartState) -> bool {
        !part.ingest_gates.is_empty()
            && self.operations().any(|op| {
                let (keyspace, key, _) = self.batch.operation_record(op);
                part.gated(keyspace, key)
            })
    }

    /// Writes these operations into partition `p` with consecutive
    /// sequences from `start`; returns the last.
    pub(in crate::engine) fn write_into(
        self,
        core: &Core,
        p: usize,
        part: &mut PartState,
        start: u64,
    ) -> u64 {
        core.write_ops_into(p, part, self.batch, self.operations(), self.payload, start)
    }

    /// A batch of just these operations, for a write queue to own.
    pub(in crate::engine) fn to_batch(self) -> WriteBatch {
        let mut out = WriteBatch {
            operations: Vec::with_capacity(self.indices.len()),
            bytes: Vec::with_capacity(self.payload),
            ..WriteBatch::default()
        };
        for op in self.operations() {
            let key = out.append(&self.batch.bytes[op.key.clone()]);
            let value = op
                .value
                .as_ref()
                .map(|value| out.append(&self.batch.bytes[value.clone()]));
            out.operations.push(Operation {
                keyspace: op.keyspace,
                partition: op.partition,
                key,
                value,
            });
        }
        out.live = self
            .keyspaces
            .iter()
            .map(|&id| (id, Arc::clone(self.batch.live_flag(id))))
            .collect();
        out.mixed = self.keyspaces.len() > 1;
        out.first_partition = out.operations.first().map(|op| op.partition);
        out.has_put = !self.all_deletes;
        out
    }
}

impl WriteBatch {
    /// The live flag of keyspace `id`, which this batch names.
    fn live_flag(&self, id: u32) -> &Arc<AtomicBool> {
        &self
            .live
            .iter()
            .find(|(seen, _)| *seen == id)
            .expect("the batch names the keyspace")
            .1
    }
}

/// Per-partition totals of a batch.
#[derive(Clone, Copy, Default)]
struct Share {
    start: usize,
    end: usize,
    charge: usize,
    payload: usize,
    puts: bool,
}

thread_local! {
    static VISIT_STATE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

static VISIT_SEED: AtomicU64 = AtomicU64::new(0x9e37_79b9_7f4a_7c15);

/// The first `k` partitions in an order drawn per call. Writers that meet on
/// one partition's queue then part on the next instead of moving in step.
fn visit_order(k: usize) -> [u8; MAX_PARTITIONS] {
    let mut state = VISIT_STATE.with(std::cell::Cell::get);
    if state == 0 {
        state = VISIT_SEED.fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed) | 1;
    }
    let mut order = [0u8; MAX_PARTITIONS];
    for (p, slot) in order.iter_mut().enumerate().take(k) {
        *slot = p as u8;
    }
    for i in (1..k).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        order.swap(i, (state % (i as u64 + 1)) as usize);
    }
    VISIT_STATE.with(|cell| cell.set(state));
    order
}

impl Core {
    /// Checks `batch` as `write` does, then applies it slice by slice. On
    /// failure, the error and the positions not applied. `None`, with
    /// nothing applied, for a batch large enough that `write` may build it
    /// into runs.
    pub(in crate::engine) fn write_each(
        &self,
        batch: &WriteBatch,
    ) -> Option<Result<(), (UpdateError, Vec<usize>)>> {
        let all = || (0..batch.len()).collect();
        let size = match batch.validate(self.memtable_budget) {
            Ok(size) => size,
            Err(error) => return Some(Err((error, all()))),
        };
        if let Err(error) = batch.check_live() {
            return Some(Err((error, all())));
        }
        if size.charge >= self.bulk_ingest_min || size.charge > self.memtable_budget {
            return None;
        }
        Some(self.write_slices(batch))
    }

    fn write_slices(&self, batch: &WriteBatch) -> Result<(), (UpdateError, Vec<usize>)> {
        let k = self.partitions.len();
        assert!(k <= MAX_PARTITIONS);
        let order = visit_order(k);
        let (mut few, mut many) = ([0usize; INLINE_OPS], Vec::new());
        let indices = if batch.len() <= INLINE_OPS {
            &mut few[..]
        } else {
            many.resize(batch.len(), 0);
            &mut many[..]
        };
        let mut mixed_keyspaces = Vec::new();
        let mut shares = [Share::default(); MAX_PARTITIONS];
        for op in &batch.operations {
            let share = &mut shares[usize::from(op.partition)];
            let payload = op.key.len() + op.value.as_ref().map_or(0, Range::len);
            share.end += 1;
            share.payload += payload;
            share.charge += KeyPrefix::new(op.keyspace).as_bytes().len() + payload + ENTRY_OVERHEAD;
            share.puts |= op.value.is_some();
        }
        let mut next = 0;
        for share in &mut shares[..k] {
            share.start = next;
            next += share.end;
            share.end = share.start;
        }
        for (i, op) in batch.operations.iter().enumerate() {
            let share = &mut shares[usize::from(op.partition)];
            indices[share.end] = i;
            share.end += 1;
        }
        for (applied, &p) in order[..k].iter().enumerate() {
            let p = usize::from(p);
            let share = shares[p];
            let indices = &indices[share.start..share.end];
            let result = match indices {
                [] => continue,
                &[i] => {
                    let (keyspace, key, value) = batch.record(i);
                    self.write_single(p, keyspace, batch.live_flag(keyspace), key, value)
                }
                _ => {
                    let single;
                    let keyspaces = if batch.mixed {
                        mixed_keyspaces.clear();
                        for &i in indices {
                            let id = batch.operations[i].keyspace;
                            if !mixed_keyspaces.contains(&id) {
                                mixed_keyspaces.push(id);
                            }
                        }
                        &mixed_keyspaces[..]
                    } else {
                        single = [batch.operations[indices[0]].keyspace];
                        &single[..]
                    };
                    self.write_slice(
                        p,
                        Slice {
                            batch,
                            indices,
                            keyspaces,
                            charge: share.charge,
                            payload: share.payload,
                            all_deletes: !share.puts,
                        },
                    )
                }
            };
            if let Err(error) = result {
                let applied = &order[..applied];
                let left = |i: &usize| !applied.contains(&(batch.operations[*i].partition as u8));
                return Err((error, (0..batch.len()).filter(left).collect()));
            }
        }
        Ok(())
    }
}
