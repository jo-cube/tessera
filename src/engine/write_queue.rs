//! Per-partition FIFO write queue and single-partition group applier.
//!
//! Every single-partition write (put, delete, or batch) enters its partition's
//! [`WriteQueue`]. When the queue is [`Phase::Idle`], the caller transitions it
//! to [`Phase::Applying`] and applies its borrowed request directly without
//! copying or allocating a ticket. When the queue is already
//! [`Phase::Applying`], the caller enqueues a FIFO [`Ticket`] and waits on its
//! [`Waiter`]; the current applier drains up to [`GROUP_MAX_REQUESTS`]
//! groupable tickets (capped at [`GROUP_MAX_BYTES`] of payload), admits the
//! group once, applies every live, ungated request in one sequence range per
//! fitting run, and hands [`Reply::Lead`] to the next waiting ticket (or
//! returns to [`Phase::Idle`]). Requests larger than [`GROUP_MAX_BYTES`] (or
//! batches at or above `bulk_ingest_min`) queue without a copy and apply only
//! when promoted to [`Reply::Lead`]. A request held by an ingest gate receives
//! [`Reply::Held`] with the observed gate generation, waits outside the queue
//! until the gate advances, and resubmits while other keys proceed.

use super::*;
use std::collections::VecDeque;
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, Ordering};

/// Maximum requests applied in one combined group (applier plus drained
/// tickets). Bounds exclusive state-lock hold time for waiting readers and
/// tail latency for queued writers.
pub(super) const GROUP_MAX_REQUESTS: usize = 64;

/// Maximum key and value payload bytes in one combined group, and the largest
/// single request copied into a queued ticket.
pub(super) const GROUP_MAX_BYTES: usize = 1 << 20;

/// Number of group-size histogram buckets: exact counts for sizes 1..=8,
/// then 9..=16 and 17+.
#[cfg(any(test, feature = "diagnostics"))]
pub(super) const GROUP_SIZE_BUCKETS: usize = 10;

#[cfg(any(test, feature = "diagnostics"))]
pub(super) fn group_size_bucket(size: usize) -> usize {
    match size {
        0 | 1 => 0,
        2..=8 => size - 1,
        9..=16 => 8,
        _ => 9,
    }
}

/// Explicit state of one partition's write queue.
///
/// Invariants (checked under the queue mutex at every transition):
/// - `Phase::Idle` implies `waiting.is_empty()`.
/// - `Phase::Closed` implies `waiting.is_empty()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Idle,
    Applying,
    Closed,
}

struct Queue {
    phase: Phase,
    waiting: VecDeque<Ticket>,
}

/// Per-partition write queue. Leaf lock in the engine lock order: taken under
/// a partition lock or alone, never while holding any other leaf lock, and no
/// engine lock is ever taken while holding it.
pub(super) struct WriteQueue {
    queue: Mutex<Queue>,
    /// Read-only hint updated under `queue` so an uncontended applier skips
    /// locking `queue` when draining. Never used for handoff or close.
    has_waiters: AtomicBool,
}

impl Default for WriteQueue {
    fn default() -> Self {
        Self {
            queue: Mutex::new(Queue {
                phase: Phase::Idle,
                waiting: VecDeque::new(),
            }),
            has_waiters: AtomicBool::new(false),
        }
    }
}

enum Reply {
    Waiting,
    Lead,
    Held { gate: u64 },
    Done(Result<u64, UpdateError>),
}

enum Outcome {
    Done(Result<u64, UpdateError>),
    Held { gate: u64 },
}

impl Outcome {
    fn into_reply(self) -> Reply {
        match self {
            Self::Done(res) => Reply::Done(res),
            Self::Held { gate } => Reply::Held { gate },
        }
    }
}

struct Waiter {
    state: Mutex<Reply>,
    ready: Condvar,
}

impl Waiter {
    fn new() -> Self {
        Self {
            state: Mutex::new(Reply::Waiting),
            ready: Condvar::new(),
        }
    }

    fn wait(&self) -> Reply {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match std::mem::replace(&mut *guard, Reply::Waiting) {
                Reply::Waiting => {
                    guard = self
                        .ready
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                reply => return reply,
            }
        }
    }

    fn complete(&self, reply: Reply) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        debug_assert!(
            matches!(*guard, Reply::Waiting),
            "ticket reply written more than once"
        );
        *guard = reply;
        drop(guard);
        self.ready.notify_one();
    }
}

struct Ticket {
    /// `None` for requests above [`GROUP_MAX_BYTES`] or `bulk_ingest_min`,
    /// which are never drained into another applier's group and apply only
    /// when promoted to [`Reply::Lead`].
    request: Option<Request>,
    reply: Arc<Waiter>,
}

struct DrainedTicket {
    request: Request,
    reply: Arc<Waiter>,
}

enum Submit {
    Lead,
    Wait(Arc<Waiter>),
    Closed,
}

enum Request {
    Single {
        keyspace: u32,
        live: Arc<AtomicBool>,
        bytes: Vec<u8>,
        key_len: usize,
        tombstone: bool,
    },
    Batch {
        batch: WriteBatch,
        charge: usize,
    },
}

impl Request {
    fn single(keyspace: u32, live: &Arc<AtomicBool>, key: &[u8], value: Value<'_>) -> Self {
        let (value_bytes, tombstone) = match value {
            Value::Bytes(bytes) => (bytes, false),
            Value::Tombstone => (&[][..], true),
        };
        let mut bytes = Vec::with_capacity(key.len() + value_bytes.len());
        bytes.extend_from_slice(key);
        bytes.extend_from_slice(value_bytes);
        Self::Single {
            keyspace,
            live: Arc::clone(live),
            bytes,
            key_len: key.len(),
            tombstone,
        }
    }

    fn as_op(&self) -> OpRef<'_> {
        match self {
            Self::Single {
                keyspace,
                live,
                bytes,
                key_len,
                tombstone,
            } => OpRef::Single {
                keyspace: *keyspace,
                live,
                key: &bytes[..*key_len],
                value: if *tombstone {
                    Value::Tombstone
                } else {
                    Value::Bytes(&bytes[*key_len..])
                },
            },
            Self::Batch { batch, charge } => OpRef::Batch {
                batch,
                charge: *charge,
            },
        }
    }

    fn payload_bytes(&self) -> usize {
        self.as_op().payload_bytes()
    }
}

#[derive(Clone, Copy)]
enum OpRef<'a> {
    Single {
        keyspace: u32,
        live: &'a AtomicBool,
        key: &'a [u8],
        value: Value<'a>,
    },
    Batch {
        batch: &'a WriteBatch,
        charge: usize,
    },
}

impl<'a> OpRef<'a> {
    fn write_kind(self) -> resources::WriteKind<'a> {
        match self {
            Self::Single {
                keyspace, value, ..
            } => resources::WriteKind::for_single(keyspace, value),
            Self::Batch { batch, .. } => resources::WriteKind::for_batch(batch),
        }
    }

    fn push_delete_keyspaces(self, out: &mut Vec<u32>) {
        match self {
            Self::Single { keyspace, .. } => {
                if !out.contains(&keyspace) {
                    out.push(keyspace);
                }
            }
            Self::Batch { batch, .. } => {
                for ks in batch.keyspace_ids() {
                    if !out.contains(&ks) {
                        out.push(ks);
                    }
                }
            }
        }
    }

    fn payload_bytes(self) -> usize {
        match self {
            Self::Single { key, value, .. } => {
                key.len()
                    + match value {
                        Value::Bytes(b) => b.len(),
                        Value::Tombstone => 0,
                    }
            }
            Self::Batch { batch, .. } => batch.payload_bytes(),
        }
    }

    fn base_charge(self) -> usize {
        match self {
            Self::Single { keyspace, .. } => {
                KeyPrefix::new(keyspace).as_bytes().len() + self.payload_bytes() + ENTRY_OVERHEAD
            }
            Self::Batch { charge, .. } => charge,
        }
    }

    fn op_count(self) -> u64 {
        match self {
            Self::Single { .. } => 1,
            Self::Batch { batch, .. } => batch.len() as u64,
        }
    }

    fn check_live(self) -> Result<(), UpdateError> {
        match self {
            Self::Single { live, .. } => {
                if live.load(Ordering::Acquire) {
                    Ok(())
                } else {
                    Err(UpdateError::KeyspaceDropped)
                }
            }
            Self::Batch { batch, .. } => batch.check_live(),
        }
    }

    fn gated(self, part: &PartState) -> bool {
        match self {
            Self::Single { keyspace, key, .. } => part.gated(keyspace, key),
            Self::Batch { batch, .. } => part.gated_batch(batch),
        }
    }
}

/// Ensures every drained ticket receives a reply and the queue hands off (or
/// returns to `Idle`) even if the applier unwinds.
struct ApplierGuard<'a> {
    core: &'a Core,
    queue: &'a WriteQueue,
    pending: VecDeque<DrainedTicket>,
    completed: Vec<(Arc<Waiter>, Reply)>,
    active: bool,
}

impl<'a> ApplierGuard<'a> {
    fn new(core: &'a Core, queue: &'a WriteQueue) -> Self {
        Self {
            core,
            queue,
            pending: VecDeque::new(),
            completed: Vec::new(),
            active: true,
        }
    }

    fn finish(&mut self) {
        for (waiter, reply) in self.completed.drain(..) {
            waiter.complete(reply);
        }
        self.queue.finish_group(self.core);
        self.active = false;
    }
}

impl Drop for ApplierGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        for (waiter, reply) in self.completed.drain(..) {
            waiter.complete(reply);
        }
        for ticket in self.pending.drain(..) {
            ticket
                .reply
                .complete(Reply::Done(Err(UpdateError::ApplierPanicked)));
        }
        self.queue.finish_group(self.core);
    }
}

impl WriteQueue {
    fn lock_queue(&self) -> MutexGuard<'_, Queue> {
        shared_writes::note(Scope::Partition, 1);
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn submit(&self, can_group: bool, to_owned: impl FnOnce() -> Request) -> Submit {
        let mut q = self.lock_queue();
        match q.phase {
            Phase::Closed => {
                debug_assert!(q.waiting.is_empty());
                Submit::Closed
            }
            Phase::Idle => {
                debug_assert!(q.waiting.is_empty());
                q.phase = Phase::Applying;
                Submit::Lead
            }
            Phase::Applying => {
                let waiter = Arc::new(Waiter::new());
                q.waiting.push_back(Ticket {
                    request: can_group.then(to_owned),
                    reply: Arc::clone(&waiter),
                });
                self.has_waiters.store(true, Ordering::Relaxed);
                Submit::Wait(waiter)
            }
        }
    }

    fn drain(&self, requests: &mut usize, bytes: &mut usize, out: &mut VecDeque<DrainedTicket>) {
        if !self.has_waiters.load(Ordering::Relaxed) || *requests >= GROUP_MAX_REQUESTS {
            return;
        }
        let mut q = self.lock_queue();
        while *requests < GROUP_MAX_REQUESTS {
            let Some(front) = q.waiting.front() else {
                break;
            };
            let Some(req) = front.request.as_ref() else {
                // Un-groupable request (oversized or above bulk_ingest_min):
                // stop draining so it runs alone as `Lead` in FIFO order.
                break;
            };
            let next_bytes = req.payload_bytes();
            if bytes.saturating_add(next_bytes) > GROUP_MAX_BYTES {
                break;
            }
            *bytes += next_bytes;
            *requests += 1;
            let ticket = q.waiting.pop_front().unwrap();
            out.push_back(DrainedTicket {
                request: ticket.request.unwrap(),
                reply: ticket.reply,
            });
        }
        if q.waiting.is_empty() {
            self.has_waiters.store(false, Ordering::Relaxed);
        }
    }

    fn finish_group(&self, core: &Core) {
        #[cfg(test)]
        {
            let hook = core.before_queue_handoff.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let _ = core;
        let next = {
            let mut q = self.lock_queue();
            match q.phase {
                Phase::Closed => {
                    debug_assert!(q.waiting.is_empty());
                    None
                }
                Phase::Applying => {
                    if let Some(ticket) = q.waiting.pop_front() {
                        if q.waiting.is_empty() {
                            self.has_waiters.store(false, Ordering::Relaxed);
                        }
                        Some(ticket.reply)
                    } else {
                        q.phase = Phase::Idle;
                        self.has_waiters.store(false, Ordering::Relaxed);
                        debug_assert!(q.waiting.is_empty());
                        None
                    }
                }
                Phase::Idle => unreachable!("finish_group called while Idle"),
            }
        };
        if let Some(waiter) = next {
            waiter.complete(Reply::Lead);
        }
    }

    /// Marks the queue closed and wakes every queued ticket with `Stopped`.
    pub(super) fn close(&self) {
        let waiting: Vec<Ticket> = {
            let mut q = self.lock_queue();
            q.phase = Phase::Closed;
            self.has_waiters.store(false, Ordering::Relaxed);
            let drained = q.waiting.drain(..).collect();
            debug_assert!(q.waiting.is_empty());
            drained
        };
        for ticket in waiting {
            ticket
                .reply
                .complete(Reply::Done(Err(UpdateError::Stopped)));
        }
    }

    #[cfg(test)]
    pub(super) fn phase(&self) -> Phase {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .phase
    }

    #[cfg(test)]
    pub(super) fn queued_len(&self) -> usize {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .waiting
            .len()
    }
}

impl Core {
    pub(super) fn write_single(
        &self,
        p: usize,
        keyspace: u32,
        live: &Arc<AtomicBool>,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<u64, UpdateError> {
        let op = OpRef::Single {
            keyspace,
            live,
            key,
            value,
        };
        let can_group = op.payload_bytes() <= GROUP_MAX_BYTES;
        self.submit_single_partition(p, op, can_group, || {
            Request::single(keyspace, live, key, value)
        })
    }

    pub(super) fn write_batch_single_partition(
        &self,
        p: usize,
        batch: &WriteBatch,
        charge: usize,
    ) -> Result<u64, UpdateError> {
        let op = OpRef::Batch { batch, charge };
        let can_group = charge < self.bulk_ingest_min && batch.payload_bytes() <= GROUP_MAX_BYTES;
        self.submit_single_partition(p, op, can_group, || Request::Batch {
            batch: batch.clone(),
            charge,
        })
    }

    fn submit_single_partition(
        &self,
        p: usize,
        op: OpRef<'_>,
        can_group: bool,
        to_owned: impl Fn() -> Request,
    ) -> Result<u64, UpdateError> {
        let queue = &self.partition_at(p).write_queue;
        loop {
            match queue.submit(can_group, &to_owned) {
                Submit::Closed => return Err(UpdateError::Stopped),
                Submit::Lead => match self.apply_group(p, op, can_group, false) {
                    Outcome::Done(result) => return result,
                    Outcome::Held { gate } => self.wait_for_ingest_gate_since(gate),
                },
                Submit::Wait(waiter) => {
                    #[cfg(test)]
                    {
                        let hook = self.after_queue_enqueue.lock().unwrap().clone();
                        if let Some(hook) = hook {
                            hook();
                        }
                    }
                    match waiter.wait() {
                        Reply::Done(result) => return result,
                        Reply::Held { gate } => self.wait_for_ingest_gate_since(gate),
                        Reply::Lead => match self.apply_group(p, op, can_group, true) {
                            Outcome::Done(result) => return result,
                            Outcome::Held { gate } => self.wait_for_ingest_gate_since(gate),
                        },
                        Reply::Waiting => unreachable!("waiter returned Waiting"),
                    }
                }
            }
        }
    }

    /// The one write function for every single-partition write (a single write
    /// is a group of one). Drains up to [`GROUP_MAX_REQUESTS`] /
    /// [`GROUP_MAX_BYTES`] queued tickets, admits the group once, applies each
    /// run of fitting live ungated requests in one sequence range, rotates on
    /// misfits, and hands off to the next waiting ticket.
    fn apply_group(
        &self,
        p: usize,
        first: OpRef<'_>,
        groupable: bool,
        was_contended: bool,
    ) -> Outcome {
        let queue = &self.partition_at(p).write_queue;
        let mut guard = ApplierGuard::new(self, queue);
        #[cfg(test)]
        {
            let hook = self.before_queue_drain.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut group_requests = 1usize;
        let mut group_bytes = first.payload_bytes();
        if groupable {
            queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
        }
        #[cfg(test)]
        {
            let hook = self.before_queue_apply.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let part = self.write_partition_at(p);
        if groupable {
            queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
        }

        let mut first_outcome: Option<Outcome> = None;
        let mut part_opt = self.admit_remaining(p, part, first, &mut first_outcome, &mut guard);

        while let Some(mut part) = part_opt.take() {
            if first_outcome.is_some() && guard.pending.is_empty() {
                drop(part);
                break;
            }
            let has_gates = !part.ingest_gates.is_empty();
            // Complete any leading non-live or gated items without touching room
            // or allocating sequence numbers.
            loop {
                let op = if first_outcome.is_none() {
                    first
                } else if let Some(front) = guard.pending.front() {
                    front.request.as_op()
                } else {
                    break;
                };
                let outcome = if let Err(error) = op.check_live() {
                    Some(Outcome::Done(Err(error)))
                } else if has_gates && op.gated(&part) {
                    Some(Outcome::Held {
                        gate: self.ingest_gate.generation(),
                    })
                } else {
                    None
                };
                let Some(outcome) = outcome else {
                    break;
                };
                if first_outcome.is_none() {
                    first_outcome = Some(outcome);
                } else {
                    let ticket = guard.pending.pop_front().unwrap();
                    guard.completed.push((ticket.reply, outcome.into_reply()));
                }
            }
            if first_outcome.is_some() && guard.pending.is_empty() {
                drop(part);
                break;
            }

            let mem = part.active.memory();
            let est = self.est_active_charged(&part);
            let local_room = mem.budget.saturating_sub(mem.charged);
            let global_room = if est <= mem.charged {
                usize::MAX
            } else {
                self.memtable_budget.saturating_sub(est)
            };
            let room = local_room.min(global_room);
            let shared = part.active.has_shared_storage();

            let front_op = if first_outcome.is_none() {
                first
            } else {
                guard.pending.front().unwrap().request.as_op()
            };
            let needed = Self::op_needed(&mut part, front_op, room);
            if needed > room {
                let force = needed > local_room;
                let seen = self.cohorts.current_epoch();
                drop(part);
                self.rotate_all(Some(seen), needed, force, shared);
                part_opt = self.admit_remaining(
                    p,
                    self.write_partition_at(p),
                    first,
                    &mut first_outcome,
                    &mut guard,
                );
                continue;
            }

            let mut remaining = room - needed;
            let mut run_ops = front_op.op_count();
            let mut run_count = 1usize;
            if !shared {
                let start_idx = usize::from(first_outcome.is_some());
                for ticket in guard.pending.iter().skip(start_idx) {
                    let op = ticket.request.as_op();
                    if op.check_live().is_err() || (has_gates && op.gated(&part)) {
                        break;
                    }
                    let need = op.base_charge();
                    if need > remaining {
                        break;
                    }
                    remaining -= need;
                    run_ops += op.op_count();
                    run_count += 1;
                }
            }

            let mut next_seq = self.alloc_seqs(run_ops);
            if first_outcome.is_none() {
                let end = self.write_preallocated(p, &mut part, first, &mut next_seq);
                first_outcome = Some(Outcome::Done(Ok(end)));
                run_count -= 1;
            }
            for _ in 0..run_count {
                let ticket = guard.pending.pop_front().unwrap();
                let end =
                    self.write_preallocated(p, &mut part, ticket.request.as_op(), &mut next_seq);
                guard.completed.push((ticket.reply, Reply::Done(Ok(end))));
            }
            let after = self.note_active_charged(&mut part);
            self.crossed_quiet_tail(est, after);
            part_opt = Some(part);
        }

        #[cfg(any(test, feature = "diagnostics"))]
        if group_requests > 1 || was_contended {
            self.resources.record_write_group(group_requests);
        }
        #[cfg(not(any(test, feature = "diagnostics")))]
        let _ = (group_requests, was_contended);

        guard.finish();
        first_outcome.expect("applier request always produces an outcome")
    }

    /// Admits the remaining items of a group under `part`. If `MemoryLimit`
    /// refuses a put-containing group, non-delete items fail with `MemoryLimit`
    /// and any delete-only items re-admit once.
    fn admit_remaining<'s>(
        &'s self,
        p: usize,
        part: PartWriteGuard<'s>,
        first: OpRef<'_>,
        first_outcome: &mut Option<Outcome>,
        guard: &mut ApplierGuard<'_>,
    ) -> Option<PartWriteGuard<'s>> {
        let mut ks_buf = Vec::new();
        let kind = Self::group_write_kind(
            first_outcome.is_none().then_some(first),
            &guard.pending,
            &mut ks_buf,
        );
        match self.admit_at(part, p, kind) {
            Ok(admitted) => Some(admitted),
            Err(error) => {
                if matches!(error, UpdateError::MemoryLimit { .. }) && !kind.is_delete() {
                    if first_outcome.is_none() && !first.write_kind().is_delete() {
                        *first_outcome = Some(Outcome::Done(Err(error.clone())));
                    }
                    let mut remaining_deletes = VecDeque::new();
                    for ticket in guard.pending.drain(..) {
                        if ticket.request.as_op().write_kind().is_delete() {
                            remaining_deletes.push_back(ticket);
                        } else {
                            guard
                                .completed
                                .push((ticket.reply, Reply::Done(Err(error.clone()))));
                        }
                    }
                    guard.pending = remaining_deletes;
                    if first_outcome.is_some() && guard.pending.is_empty() {
                        return None;
                    }
                    ks_buf.clear();
                    let del_kind = Self::group_write_kind(
                        first_outcome.is_none().then_some(first),
                        &guard.pending,
                        &mut ks_buf,
                    );
                    match self.admit_at(self.write_partition_at(p), p, del_kind) {
                        Ok(admitted) => return Some(admitted),
                        Err(del_err) => {
                            let del_count =
                                usize::from(first_outcome.is_none()) + guard.pending.len();
                            if matches!(del_err, UpdateError::MemoryLimit { .. }) && del_count > 1 {
                                // A delete for an empty keyspace must not fail
                                // a delete for a populated keyspace in the same
                                // group: re-admit each delete on its own.
                                self.admit_deletes_individually(p, first, first_outcome, guard);
                                return None;
                            }
                            Self::fail_remaining(first_outcome, guard, del_err);
                            return None;
                        }
                    }
                }
                Self::fail_remaining(first_outcome, guard, error);
                None
            }
        }
    }

    /// Fallback when a multi-keyspace delete group is refused under
    /// `MemoryLimit`: admits and applies each delete item individually so an
    /// empty keyspace's refusal reaches only its own writer.
    fn admit_deletes_individually(
        &self,
        p: usize,
        first: OpRef<'_>,
        first_outcome: &mut Option<Outcome>,
        guard: &mut ApplierGuard<'_>,
    ) {
        if first_outcome.is_none() {
            *first_outcome = Some(self.apply_single_admitted_delete(p, first));
        }
        while let Some(ticket) = guard.pending.pop_front() {
            let outcome = self.apply_single_admitted_delete(p, ticket.request.as_op());
            guard.completed.push((ticket.reply, outcome.into_reply()));
        }
    }

    fn apply_single_admitted_delete(&self, p: usize, op: OpRef<'_>) -> Outcome {
        let mut part = match self.admit_at(self.write_partition_at(p), p, op.write_kind()) {
            Ok(admitted) => admitted,
            Err(error) => return Outcome::Done(Err(error)),
        };
        loop {
            if let Err(error) = op.check_live() {
                return Outcome::Done(Err(error));
            }
            if !part.ingest_gates.is_empty() && op.gated(&part) {
                return Outcome::Held {
                    gate: self.ingest_gate.generation(),
                };
            }
            let mem = part.active.memory();
            let est = self.est_active_charged(&part);
            let local_room = mem.budget.saturating_sub(mem.charged);
            let global_room = if est <= mem.charged {
                usize::MAX
            } else {
                self.memtable_budget.saturating_sub(est)
            };
            let room = local_room.min(global_room);
            let needed = Self::op_needed(&mut part, op, room);
            if needed <= room {
                let mut next_seq = self.alloc_seqs(op.op_count());
                let end = self.write_preallocated(p, &mut part, op, &mut next_seq);
                let after = self.note_active_charged(&mut part);
                self.crossed_quiet_tail(est, after);
                return Outcome::Done(Ok(end));
            }
            let force = needed > local_room;
            let shared = part.active.has_shared_storage();
            let seen = self.cohorts.current_epoch();
            drop(part);
            self.rotate_all(Some(seen), needed, force, shared);
            part = match self.admit_at(self.write_partition_at(p), p, op.write_kind()) {
                Ok(admitted) => admitted,
                Err(error) => return Outcome::Done(Err(error)),
            };
        }
    }

    fn fail_remaining(
        first_outcome: &mut Option<Outcome>,
        guard: &mut ApplierGuard<'_>,
        error: UpdateError,
    ) {
        if first_outcome.is_none() {
            *first_outcome = Some(Outcome::Done(Err(error.clone())));
        }
        for ticket in guard.pending.drain(..) {
            guard
                .completed
                .push((ticket.reply, Reply::Done(Err(error.clone()))));
        }
    }

    fn group_write_kind<'a>(
        first: Option<OpRef<'a>>,
        pending: &VecDeque<DrainedTicket>,
        ks_buf: &'a mut Vec<u32>,
    ) -> resources::WriteKind<'a> {
        if let Some(op) = first
            && !op.write_kind().is_delete()
        {
            return resources::WriteKind::Put;
        }
        for ticket in pending {
            if !ticket.request.as_op().write_kind().is_delete() {
                return resources::WriteKind::Put;
            }
        }
        if pending.is_empty()
            && let Some(op) = first
        {
            return op.write_kind();
        }
        if let Some(op) = first {
            op.push_delete_keyspaces(ks_buf);
        }
        for ticket in pending {
            ticket.request.as_op().push_delete_keyspaces(ks_buf);
        }
        resources::WriteKind::DeleteKeyspaces(ks_buf)
    }

    fn op_needed(part: &mut PartState, op: OpRef<'_>, room: usize) -> usize {
        match op {
            OpRef::Single {
                keyspace,
                key,
                value,
                ..
            } => {
                let base = op.base_charge();
                if !part.active.has_shared_storage() {
                    return base;
                }
                let bound = base.saturating_add(part.active.shared_write_bound(1));
                if bound <= room {
                    return bound;
                }
                let (op_c, chunk) = part
                    .active
                    .write_charge(KeyPrefix::new(keyspace).key(key), value);
                op_c.saturating_add(chunk)
            }
            OpRef::Batch { batch, charge } => {
                Self::batch_needed_for(part, batch, None, charge, room)
            }
        }
    }

    fn write_preallocated(
        &self,
        p: usize,
        part: &mut PartState,
        op: OpRef<'_>,
        next_seq: &mut u64,
    ) -> u64 {
        match op {
            OpRef::Single {
                keyspace,
                key,
                value,
                ..
            } => {
                let seq = *next_seq;
                *next_seq = next_seq.wrapping_add(1);
                part.active
                    .write(KeyPrefix::new(keyspace).key(key), seq, value)
                    .expect("preflight admitted write-queue op");
                part.accept(keyspace, key, value);
                part.last_seq = seq;
                self.chunks.ingested_in(p, op.payload_bytes());
                shared_writes::note(Scope::Partition, 1);
                seq
            }
            OpRef::Batch { batch, .. } => {
                let start = *next_seq;
                *next_seq = next_seq.wrapping_add(batch.len() as u64);
                self.write_batch_into(p, part, batch, start)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::mpsc;
    use std::time::Duration;

    /// One partition, so every key meets the one write queue these tests watch.
    fn manual() -> Options {
        Options {
            background_compaction: None,
            partitions: Some(1),
            ..Options::default()
        }
    }

    fn wait_for_queued(core: &Core, expected: usize) {
        crate::test_support::wait_until(|| core.partition().write_queue.queued_len() >= expected);
    }

    fn pause_before_drain(core: &Core) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        *core.before_queue_drain.lock().unwrap() = Some(Arc::new(move || {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .expect("applier release");
        }));
        (entered_rx, release_tx)
    }

    #[test]
    fn uncontended_writes_take_no_queue() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        for i in 0..200u32 {
            ks.put(&i.to_be_bytes(), b"value").unwrap();
        }
        for i in 0..50u32 {
            ks.delete(&i.to_be_bytes()).unwrap();
        }
        let mut batch = WriteBatch::new();
        for i in 0..50u32 {
            batch.clear();
            batch.put(&ks, &i.to_be_bytes(), b"a");
            batch.put(&ks, &(i + 1000).to_be_bytes(), b"b");
            engine.write(&batch).unwrap();
        }
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            0
        );
        for bucket in &engine.core.resources.write_group_sizes {
            assert_eq!(bucket.load(Ordering::Relaxed), 0);
        }
        assert_eq!(engine.core.partition().write_queue.phase(), Phase::Idle);
    }

    #[test]
    fn concurrent_batches_are_atomic_and_contiguous_under_snapshot_oracle() {
        // Each 4-op batch charges ~860 bytes (below bulk_ingest_min = 1024), so
        // two batches fit in `active` and the 6-writer group rotates mid-group,
        // pausing on `wait_for_flush` while the flush worker holds `frozen[0]`.
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            memtable_size: 2048,
            max_frozen_memtables: 1,
            ..manual()
        })
        .unwrap();
        let ks = engine.ks();
        let writers = 6usize;
        let rounds = 4u8;
        let ops_per_batch = 4usize;

        let check_oracle = |snap: &Snapshot,
                            expected_new: &[u8],
                            expected_prev: Option<&[u8]>,
                            require_partial: bool| {
            let mut reader = snap.reader();
            let mut at_new = 0usize;
            let mut at_prev = 0usize;
            for w in 0..writers {
                let mut seen = None;
                for slot in 0..ops_per_batch {
                    let key = format!("w{w:02}/k{slot}");
                    let val = reader.get(&ks, key.as_bytes()).unwrap().map(<[u8]>::to_vec);
                    if let Some(expected) = &seen {
                        assert_eq!(
                            &val, expected,
                            "partial batch observed for writer {w} slot {slot}"
                        );
                    } else {
                        seen = Some(val);
                    }
                }
                match seen.unwrap().as_deref() {
                    Some(v) if v == expected_new => at_new += 1,
                    v if v == expected_prev => at_prev += 1,
                    other => panic!("unexpected value for writer {w}: {other:?}"),
                }
            }
            if require_partial {
                assert!(
                    at_new > 0 && at_prev > 0,
                    "expected mid-group snapshot to split round (new={at_new}, prev={at_prev})"
                );
            } else {
                assert_eq!(at_new, writers);
            }
        };

        let mut ends = Vec::with_capacity(writers * usize::from(rounds));
        for round in 1..=rounds {
            let payload = [round; 128];
            let prev_payload = (round > 1).then_some([round - 1; 128]);
            let (flush_entered_tx, flush_entered_rx) = mpsc::channel();
            let (flush_release_tx, flush_release_rx) = mpsc::channel();
            let flush_release_rx = Mutex::new(flush_release_rx);
            *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
                flush_entered_tx.send(()).unwrap();
                flush_release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .expect("flush release");
            }));

            let waits_before = engine.core.cohorts.waits.load(Ordering::SeqCst);
            let groups_before = engine.core.resources.write_groups.load(Ordering::Relaxed);
            let grouped_before = engine.core.resources.grouped_writes.load(Ordering::Relaxed);
            let (entered_rx, release_tx) = pause_before_drain(&engine.core);

            let round_ends: Vec<u64> = std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(writers);
                for w in 0..writers {
                    let (engine, ks) = (&engine, &ks);
                    handles.push(scope.spawn(move || {
                        let mut batch = WriteBatch::new();
                        for slot in 0..ops_per_batch {
                            let key = format!("w{w:02}/k{slot}");
                            batch.put(ks, key.as_bytes(), &payload);
                        }
                        engine.write_seq(&batch).unwrap()
                    }));
                    if w == 0 {
                        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    } else {
                        wait_for_queued(&engine.core, w);
                    }
                }

                release_tx.send(()).unwrap();

                flush_entered_rx
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
                crate::test_support::wait_until(|| {
                    engine.core.cohorts.waits.load(Ordering::SeqCst) > waits_before
                });
                let mid = engine.snapshot();
                check_oracle(&mid, &payload, prev_payload.as_ref().map(|p| &p[..]), true);
                drop(mid);

                flush_release_tx.send(()).unwrap();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });

            assert_eq!(
                engine.core.resources.write_groups.load(Ordering::Relaxed),
                groups_before + 1
            );
            assert_eq!(
                engine.core.resources.grouped_writes.load(Ordering::Relaxed),
                grouped_before + writers as u64
            );
            ends.extend(round_ends);
            let post = engine.snapshot();
            check_oracle(
                &post,
                &payload,
                prev_payload.as_ref().map(|p| &p[..]),
                false,
            );
            drop(post);
            engine.flush().unwrap();
        }

        ends.sort_unstable();
        let total_batches = writers * usize::from(rounds);
        assert_eq!(ends.len(), total_batches);
        for (i, &end) in ends.iter().enumerate() {
            assert_eq!(
                end,
                ((i + 1) * ops_per_batch) as u64,
                "batch sequences must be contiguous with no gaps or overlap"
            );
        }
        assert_eq!(
            engine.engine_stats().last_seq,
            (total_batches * ops_per_batch) as u64
        );
        let final_payload = [rounds; 128];
        for w in 0..writers {
            for slot in 0..ops_per_batch {
                let key = format!("w{w:02}/k{slot}");
                assert_eq!(
                    ks.get(key.as_bytes()).unwrap().as_deref(),
                    Some(&final_payload[..])
                );
            }
        }
        engine.close().unwrap();
    }

    #[test]
    fn dropped_keyspace_error_inside_group_affects_only_that_writer() {
        let engine = Engine::in_memory(manual()).unwrap();
        let live = engine.keyspace("live").unwrap();
        let doomed = engine.keyspace("doomed").unwrap();
        assert!(engine.drop_keyspace("doomed").unwrap());

        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| live.put(b"k1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let t2 = scope.spawn(|| doomed.put(b"k2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| live.put(b"k3", b"v3"));
            wait_for_queued(&engine.core, 2);

            release_tx.send(()).unwrap();
            (t1.join().unwrap(), t2.join().unwrap(), t3.join().unwrap())
        });

        assert!(r1.is_ok(), "{r1:?}");
        let err = r2.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::KeyspaceDropped);
        assert!(err.to_string().contains("doomed"), "{err}");
        assert!(r3.is_ok(), "{r3:?}");

        assert_eq!(live.get(b"k1").unwrap().as_deref(), Some(&b"v1"[..]));
        assert_eq!(live.get(b"k3").unwrap().as_deref(), Some(&b"v3"[..]));
        assert_eq!(engine.engine_stats().last_seq, 2);
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            3
        );
    }

    /// A gated write steps out of its group and lands after the ingest
    /// publishes, while writes of other keys in the same group complete
    /// before the ingest publishes.
    #[test]
    fn a_gated_write_waits_for_the_ingest_while_other_keys_proceed() {
        let engine = Engine::in_memory(manual()).unwrap();
        engine.ks().put(b"k", b"old").unwrap();
        let gated_writer = Arc::new(Mutex::new(None));
        let ungated_seqs = Arc::new(Mutex::new(Vec::new()));
        let gated_finished_early = Arc::new(AtomicBool::new(true));
        let drains = AtomicUsize::new(0);
        let (hook_engine, hook_gated, hook_ungated, hook_early) = (
            engine.clone(),
            Arc::clone(&gated_writer),
            Arc::clone(&ungated_seqs),
            Arc::clone(&gated_finished_early),
        );
        *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            let engine = &hook_engine;
            match drains.fetch_add(1, Ordering::SeqCst) {
                // Rewriting a batch key after the first drain closes the gate.
                0 => engine.ks().put(b"k", b"again").unwrap(),
                1 => {
                    let (entered_rx, release_tx) = pause_before_drain(&engine.core);
                    let spawn = |key: &'static [u8]| {
                        let engine = engine.clone();
                        std::thread::spawn(move || engine.ks().put_seq(key, b"group").unwrap())
                    };
                    let u1 = spawn(b"u1");
                    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    let gated = spawn(b"k");
                    wait_for_queued(&engine.core, 1);
                    let u2 = spawn(b"u2");
                    wait_for_queued(&engine.core, 2);
                    let waits = engine.core.ingest_gate_waits.load(Ordering::SeqCst);
                    release_tx.send(()).unwrap();
                    // Both ungated writes complete while the ingest is still
                    // paused before publishing.
                    let s1 = u1.join().unwrap();
                    let s2 = u2.join().unwrap();
                    crate::test_support::wait_until(|| {
                        engine.core.ingest_gate_waits.load(Ordering::SeqCst) > waits
                    });
                    hook_early.store(gated.is_finished(), Ordering::SeqCst);
                    hook_ungated.lock().unwrap().extend([s1, s2]);
                    *hook_gated.lock().unwrap() = Some(gated);
                }
                _ => {}
            }
        }));
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"k", b"batch");
        let seq = engine.ingest_sorted(&batch).unwrap();
        let hook = engine.core.after_ingest_drain.lock().unwrap().take();
        drop(hook);
        assert!(!gated_finished_early.load(Ordering::SeqCst));
        let ungated = std::mem::take(&mut *ungated_seqs.lock().unwrap());
        assert_eq!(ungated.len(), 2);
        assert!(ungated[0] < seq, "u1 {} vs batch {seq}", ungated[0]);
        assert!(ungated[1] < seq, "u2 {} vs batch {seq}", ungated[1]);
        let gated_seq = gated_writer.lock().unwrap().take().unwrap().join().unwrap();
        assert!(seq < gated_seq, "gated {gated_seq} vs batch {seq}");
        assert_eq!(
            engine.ks().get(b"k").unwrap().as_deref(),
            Some(&b"group"[..])
        );
        assert_eq!(
            engine.ks().get(b"u1").unwrap().as_deref(),
            Some(&b"group"[..])
        );
        assert_eq!(
            engine.ks().get(b"u2").unwrap().as_deref(),
            Some(&b"group"[..])
        );
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn group_hitting_memtable_full_mid_group_rotates_and_loses_nothing() {
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            memtable_size: 16 << 10,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let writers = 12usize;
        let payload = vec![b'x'; 2048];

        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let results: Vec<Result<u64, UpdateError>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(writers);
            let (core, ks, payload) = (&engine.core, &ks, &payload);
            handles.push(scope.spawn(move || {
                core.update(
                    0,
                    ks.id(),
                    &ks.shared_live(),
                    b"k00",
                    Value::Bytes(payload.as_slice()),
                )
            }));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            for i in 1..writers {
                let key = format!("k{i:02}");
                handles.push(scope.spawn(move || {
                    core.update(
                        0,
                        ks.id(),
                        &ks.shared_live(),
                        key.as_bytes(),
                        Value::Bytes(payload.as_slice()),
                    )
                }));
                wait_for_queued(core, i);
            }

            release_tx.send(()).unwrap();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let mut seqs: Vec<u64> = results.into_iter().map(Result::unwrap).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=writers as u64).collect::<Vec<_>>());
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            writers as u64
        );
        let stats = engine.engine_stats();
        assert!(
            stats.frozen_tables > 0 || stats.flushes > 0,
            "mid-group full memtable must rotate the active memtable"
        );
        for i in 0..writers {
            let key = format!("k{i:02}");
            assert_eq!(
                ks.get(key.as_bytes()).unwrap().as_deref(),
                Some(payload.as_slice())
            );
        }
        engine.close().unwrap();
    }

    #[test]
    fn close_wakes_waiting_followers_with_stopped() {
        // Queue-level close wakes queued writers with Stopped.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let (leader_res, follower_res) = std::thread::scope(|scope| {
            let (core, ks) = (&engine.core, &ks);
            let leader = scope.spawn(move || {
                core.update(0, ks.id(), &ks.shared_live(), b"l", Value::Bytes(b"v"))
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let mut followers = Vec::new();
            for i in 0..4usize {
                let key = format!("f{i}");
                followers.push(scope.spawn(move || {
                    core.update(
                        0,
                        ks.id(),
                        &ks.shared_live(),
                        key.as_bytes(),
                        Value::Bytes(b"v"),
                    )
                }));
                wait_for_queued(core, i + 1);
            }

            core.partition().write_queue.close();
            let follower_res: Vec<_> = followers.into_iter().map(|h| h.join().unwrap()).collect();

            release_tx.send(()).unwrap();
            (leader.join().unwrap(), follower_res)
        });

        for result in follower_res {
            assert_eq!(result, Err(UpdateError::Stopped));
        }
        assert!(leader_res.is_ok() || leader_res == Err(UpdateError::Stopped));
        engine.close().unwrap();

        // Concurrent Engine::close during an active group waits for the
        // in-flight group to finish, closes cleanly and rejects new writes.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);
        let (closing_tx, closing_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| ks.put(b"l", b"payload"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let mut followers = Vec::new();
            for i in 0..4usize {
                let key = format!("f{i}");
                let ks = &ks;
                followers.push(scope.spawn(move || ks.put(key.as_bytes(), b"payload")));
                wait_for_queued(&engine.core, i + 1);
            }

            let closer = engine.clone();
            let closer_handle = scope.spawn(move || {
                closer.close_with(|stripe| {
                    if stripe == 0 {
                        closing_tx.send(()).unwrap();
                    }
                })
            });
            closing_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            release_tx.send(()).unwrap();
            leader.join().unwrap().unwrap();
            for follower in followers {
                follower.join().unwrap().unwrap();
            }
            closer_handle.join().unwrap().unwrap();
        });
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            5
        );
        assert_eq!(
            ks.put(b"after", b"payload").unwrap_err().kind(),
            ErrorKind::Stopped
        );
    }

    #[test]
    fn applier_panic_fails_its_group_and_leaves_the_queue_usable() {
        // Sequence exhaustion panics the applier inside the state lock while
        // applying a three-writer group.
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            last_seq: u64::MAX - 1,
            ..manual()
        })
        .unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"k1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let t2 = scope.spawn(|| ks.put(b"k2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| ks.put(b"k3", b"v3"));
            wait_for_queued(&engine.core, 2);

            release_tx.send(()).unwrap();
            (t1.join(), t2.join().unwrap(), t3.join().unwrap())
        });

        assert!(r1.is_err(), "applier must panic on sequence exhaustion");
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
        engine.close().unwrap();

        // A panic after draining fails only its drained group and promotes
        // later arrivals without stranding or poisoning the queue.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
        let (apply_tx, apply_rx) = mpsc::channel();
        let (panic_tx, panic_rx) = mpsc::channel();
        let panic_rx = Mutex::new(panic_rx);
        let fired = AtomicBool::new(false);
        *engine.core.before_queue_apply.lock().unwrap() = Some(Arc::new(move || {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            apply_tx.send(()).unwrap();
            panic_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            panic!("injected applier failure");
        }));

        let (r1, r2, r3, r4) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"p1", b"v1"));
            drain_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            let t2 = scope.spawn(|| ks.put(b"p2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| ks.put(b"p3", b"v3"));
            wait_for_queued(&engine.core, 2);

            // Let t1 drain t2 and t3, then pause before applying.
            drain_tx.send(()).unwrap();
            apply_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Queue t4 after the drain: t4 is not in t1's group and must be
            // promoted when t1 unwinds.
            let t4 = scope.spawn(|| ks.put(b"p4", b"v4"));
            wait_for_queued(&engine.core, 1);

            panic_tx.send(()).unwrap();
            (
                t1.join(),
                t2.join().unwrap(),
                t3.join().unwrap(),
                t4.join().unwrap(),
            )
        });

        assert!(r1.is_err());
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
        assert!(r4.is_ok(), "{r4:?}");
        assert_eq!(ks.get(b"p4").unwrap().as_deref(), Some(&b"v4"[..]));
        ks.put(b"after", b"ok").unwrap();
        assert_eq!(ks.get(b"after").unwrap().as_deref(), Some(&b"ok"[..]));
        engine.close().unwrap();
    }
}
