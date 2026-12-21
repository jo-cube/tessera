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
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};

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
/// Invariants (checked under `waiting` whenever the queue mutex is held):
/// - `Phase::Idle` implies `waiting.is_empty()`.
/// - `Phase::Applying` implies `waiting.is_empty()`.
/// - `Phase::ApplyingWithWaiters` implies `!waiting.is_empty()`.
/// - `Phase::Closed` implies `waiting.is_empty()`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Phase {
    Idle = 0,
    Applying = 1,
    ApplyingWithWaiters = 2,
    Closed = 3,
}

impl Phase {
    fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Idle,
            1 => Self::Applying,
            2 => Self::ApplyingWithWaiters,
            3 => Self::Closed,
            _ => unreachable!("invalid Phase discriminant: {raw}"),
        }
    }
}

/// Atomic encoding of [`Phase`]. All operations stay typed as [`Phase`];
/// `waiting` is still owned and checked under its mutex.
struct AtomicPhase(AtomicU8);

impl AtomicPhase {
    fn new(phase: Phase) -> Self {
        Self(AtomicU8::new(phase as u8))
    }

    fn load(&self, order: Ordering) -> Phase {
        Phase::from_u8(self.0.load(order))
    }

    fn store(&self, phase: Phase, order: Ordering) {
        self.0.store(phase as u8, order);
    }

    fn compare_exchange(
        &self,
        current: Phase,
        new: Phase,
        success: Ordering,
        failure: Ordering,
    ) -> Result<Phase, Phase> {
        self.0
            .compare_exchange(current as u8, new as u8, success, failure)
            .map(Phase::from_u8)
            .map_err(Phase::from_u8)
    }
}

/// Per-partition write queue. Leaf lock in the engine lock order: taken under
/// a partition lock or alone, never while holding any other leaf lock, and no
/// engine lock is ever taken while holding it.
///
/// Cache-line aligned so queue phase transitions do not share a line with
/// `Partition`'s gate or writer-count fields.
#[repr(align(128))]
pub(super) struct WriteQueue {
    phase: AtomicPhase,
    waiting: Mutex<VecDeque<Ticket>>,
}

impl Default for WriteQueue {
    fn default() -> Self {
        Self {
            phase: AtomicPhase::new(Phase::Idle),
            waiting: Mutex::new(VecDeque::new()),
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

struct WaiterState {
    reply: Reply,
    parked: bool,
}

struct Waiter {
    state: Mutex<WaiterState>,
    ready: Condvar,
}

impl Waiter {
    fn new() -> Self {
        Self {
            state: Mutex::new(WaiterState {
                reply: Reply::Waiting,
                parked: false,
            }),
            ready: Condvar::new(),
        }
    }

    fn wait(&self) -> Reply {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match std::mem::replace(&mut guard.reply, Reply::Waiting) {
                Reply::Waiting => {
                    guard.parked = true;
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
        let parked = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            debug_assert!(
                matches!(guard.reply, Reply::Waiting),
                "ticket reply written more than once"
            );
            guard.reply = reply;
            guard.parked
        };
        if parked {
            self.ready.notify_one();
        }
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
    Slice(each::Slice<'a>),
}

impl<'a> OpRef<'a> {
    fn write_kind(self) -> resources::WriteKind<'a> {
        match self {
            Self::Single {
                keyspace, value, ..
            } => resources::WriteKind::for_single(keyspace, value),
            Self::Batch { batch, .. } => resources::WriteKind::for_batch(batch),
            Self::Slice(slice) => slice.write_kind(),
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
            Self::Slice(slice) => {
                for &ks in slice.keyspaces() {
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
            Self::Slice(slice) => slice.payload_bytes(),
        }
    }

    fn base_charge(self) -> usize {
        match self {
            Self::Single { keyspace, .. } => {
                KeyPrefix::new(keyspace).as_bytes().len() + self.payload_bytes() + ENTRY_OVERHEAD
            }
            Self::Batch { charge, .. } => charge,
            Self::Slice(slice) => slice.charge(),
        }
    }

    fn op_count(self) -> u64 {
        match self {
            Self::Single { .. } => 1,
            Self::Batch { batch, .. } => batch.len() as u64,
            Self::Slice(slice) => slice.len() as u64,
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
            Self::Slice(slice) => slice.check_live(),
        }
    }

    fn gated(self, part: &PartState) -> bool {
        match self {
            Self::Single { keyspace, key, .. } => part.gated(keyspace, key),
            Self::Batch { batch, .. } => part.gated_batch(batch),
            Self::Slice(slice) => slice.gated(part),
        }
    }
}

/// Commits the operations written so far when dropped, also by a panic in
/// the next one, whose own writes stay invisible.
struct WholeOps<'a> {
    core: &'a Core,
    p: usize,
    /// The last sequence number of the last whole operation.
    last: Option<u64>,
}

impl Drop for WholeOps<'_> {
    fn drop(&mut self) {
        if let Some(seq) = self.last {
            self.core.commit([(self.p, seq)].into_iter());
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
    fn lock_waiting(&self) -> MutexGuard<'_, VecDeque<Ticket>> {
        shared_writes::note(Scope::Partition, 1);
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lock-free `Idle -> Applying` transition for the uncontended fast path.
    fn try_enter_idle(&self) -> Result<(), Phase> {
        match self.phase.compare_exchange(
            Phase::Idle,
            Phase::Applying,
            Ordering::Acquire,
            Ordering::Relaxed,
        ) {
            Ok(_) => {
                shared_writes::note(Scope::Partition, 1);
                Ok(())
            }
            Err(observed) => Err(observed),
        }
    }

    /// Lock-free `Applying -> Idle` transition when no ticket is queued.
    fn try_leave_idle(&self) -> Result<(), Phase> {
        match self.phase.compare_exchange(
            Phase::Applying,
            Phase::Idle,
            Ordering::Release,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                shared_writes::note(Scope::Partition, 1);
                Ok(())
            }
            Err(observed) => Err(observed),
        }
    }

    /// Enqueues a pre-built ticket under `waiting`, or claims `Applying` if the
    /// queue went idle while the ticket was being constructed.
    fn enqueue_or_enter(&self, ticket: Ticket, waiter: Arc<Waiter>) -> Submit {
        let mut waiting = self.lock_waiting();
        loop {
            match self.phase.load(Ordering::Acquire) {
                Phase::Closed => {
                    debug_assert!(waiting.is_empty());
                    drop(waiting);
                    return Submit::Closed;
                }
                Phase::Idle => {
                    debug_assert!(waiting.is_empty());
                    if self
                        .phase
                        .compare_exchange(
                            Phase::Idle,
                            Phase::Applying,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        drop(waiting);
                        return Submit::Lead;
                    }
                }
                Phase::Applying => {
                    debug_assert!(waiting.is_empty());
                    if self
                        .phase
                        .compare_exchange(
                            Phase::Applying,
                            Phase::ApplyingWithWaiters,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        waiting.push_back(ticket);
                        return Submit::Wait(waiter);
                    }
                }
                Phase::ApplyingWithWaiters => {
                    debug_assert!(!waiting.is_empty());
                    waiting.push_back(ticket);
                    return Submit::Wait(waiter);
                }
            }
        }
    }

    fn submit(&self, can_group: bool, to_owned: impl FnOnce() -> Request) -> Submit {
        match self.try_enter_idle() {
            Ok(()) => return Submit::Lead,
            Err(Phase::Closed) => return Submit::Closed,
            Err(Phase::Applying | Phase::ApplyingWithWaiters) => {}
            Err(Phase::Idle) => unreachable!("CAS from Idle cannot fail with Idle"),
        }
        // Build the ticket outside the queue mutex so allocations and payload
        // copies never hold up the applier or other arriving writers.
        let waiter = Arc::new(Waiter::new());
        let ticket = Ticket {
            request: can_group.then(to_owned),
            reply: Arc::clone(&waiter),
        };
        self.enqueue_or_enter(ticket, waiter)
    }

    fn drain(&self, requests: &mut usize, bytes: &mut usize, out: &mut VecDeque<DrainedTicket>) {
        if self.phase.load(Ordering::Acquire) != Phase::ApplyingWithWaiters
            || *requests >= GROUP_MAX_REQUESTS
        {
            return;
        }
        let mut waiting = self.lock_waiting();
        while *requests < GROUP_MAX_REQUESTS {
            let Some(front) = waiting.front() else {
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
            let ticket = waiting.pop_front().unwrap();
            out.push_back(DrainedTicket {
                request: ticket.request.unwrap(),
                reply: ticket.reply,
            });
        }
        if waiting.is_empty() && self.phase.load(Ordering::Relaxed) == Phase::ApplyingWithWaiters {
            self.phase.store(Phase::Applying, Ordering::Release);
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
        match self.try_leave_idle() {
            Ok(()) | Err(Phase::Closed) => return,
            Err(Phase::ApplyingWithWaiters) => {}
            Err(Phase::Idle) => unreachable!("finish_group called while Idle"),
            Err(Phase::Applying) => unreachable!("CAS from Applying cannot fail with Applying"),
        }
        let next = {
            let mut waiting = self.lock_waiting();
            match self.phase.load(Ordering::Acquire) {
                Phase::Closed => {
                    debug_assert!(waiting.is_empty());
                    None
                }
                Phase::ApplyingWithWaiters => {
                    let ticket = waiting
                        .pop_front()
                        .expect("ApplyingWithWaiters implies non-empty waiting queue");
                    if waiting.is_empty() {
                        self.phase.store(Phase::Applying, Ordering::Release);
                    }
                    Some(ticket.reply)
                }
                Phase::Applying => {
                    debug_assert!(waiting.is_empty());
                    self.phase.store(Phase::Idle, Ordering::Release);
                    None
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
            let mut waiting = self.lock_waiting();
            self.phase.store(Phase::Closed, Ordering::Release);
            let drained = waiting.drain(..).collect();
            debug_assert!(waiting.is_empty());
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
        self.phase.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn queued_len(&self) -> usize {
        self.waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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

    /// Writes one slice of a batch to partition `p` as a single-partition
    /// batch, copying it only if it queues.
    pub(super) fn write_slice(&self, p: usize, slice: each::Slice<'_>) -> Result<u64, UpdateError> {
        let can_group =
            slice.charge() < self.bulk_ingest_min && slice.payload_bytes() <= GROUP_MAX_BYTES;
        self.submit_single_partition(p, OpRef::Slice(slice), can_group, || Request::Batch {
            batch: slice.to_batch(),
            charge: slice.charge(),
        })
    }

    fn submit_single_partition(
        &self,
        p: usize,
        op: OpRef<'_>,
        can_group: bool,
        to_owned: impl Fn() -> Request,
    ) -> Result<u64, UpdateError> {
        // A waiting caller already owns its input. At a memory limit
        // hand it the turn without copying its batch into a ticket.
        let can_group = can_group && self.memory_limit.is_none();
        let _turn = if can_group {
            None
        } else {
            self.large_write(op.base_charge())
        };
        let queue = &self.partition_at(p).write_queue;
        loop {
            match queue.submit(can_group, &to_owned) {
                Submit::Closed => return Err(UpdateError::Stopped),
                Submit::Lead => match self.apply_group(p, op, can_group, false) {
                    Outcome::Done(result) => return result,
                    Outcome::Held { gate } => self.wait_for_ingest_gate_since(gate)?,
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
                        Reply::Held { gate } => self.wait_for_ingest_gate_since(gate)?,
                        Reply::Lead => match self.apply_group(p, op, can_group, true) {
                            Outcome::Done(result) => return result,
                            Outcome::Held { gate } => self.wait_for_ingest_gate_since(gate)?,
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
            let global_room = if est == 0
                || est <= mem.charged && self.rotation_budget() == self.memtable_budget
            {
                usize::MAX
            } else {
                self.rotation_budget().saturating_sub(est)
            };
            let room = local_room.min(global_room);

            let front_op = if first_outcome.is_none() {
                first
            } else {
                guard.pending.front().unwrap().request.as_op()
            };
            let needed = front_op.base_charge();
            if needed > room {
                let force = needed > local_room;
                let seen = self.cohorts.current_epoch();
                drop(part);
                self.rotate_all(Some(seen), needed, force);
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

            let mut next_seq = self.alloc_seqs(run_ops);
            let mut whole = WholeOps {
                core: self,
                p,
                last: None,
            };
            if first_outcome.is_none() {
                let end = self.write_preallocated(p, &mut part, first, &mut next_seq);
                whole.last = Some(end);
                first_outcome = Some(Outcome::Done(Ok(end)));
                run_count -= 1;
            }
            for _ in 0..run_count {
                // The guard owns the ticket until it has a reply, so that a
                // panic while writing it still completes it.
                let op = guard.pending.front().unwrap().request.as_op();
                let end = self.write_preallocated(p, &mut part, op, &mut next_seq);
                whole.last = Some(end);
                let ticket = guard.pending.pop_front().unwrap();
                guard.completed.push((ticket.reply, Reply::Done(Ok(end))));
            }
            drop(whole);
            let after = self.note_active_charged(&mut part);
            self.crossed_quiet_tail(est, after);
            if first_outcome.is_some()
                && guard.pending.is_empty()
                && groupable
                && self.memory_limit.is_none()
            {
                queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
            }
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

    /// A group can share a grant. On refusal, retry deletes without puts,
    /// then individually so only a request touching an empty keyspace loses
    /// access to the reserve.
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
        let mut error = match self.admit_at(part, p, kind, first.base_charge()) {
            Ok(admitted) => return Some(admitted),
            Err(error) => error,
        };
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
            let deletes = Self::group_write_kind(
                first_outcome.is_none().then_some(first),
                &guard.pending,
                &mut ks_buf,
            );
            error = match self.admit_at(self.write_partition_at(p), p, deletes, 0) {
                Ok(admitted) => return Some(admitted),
                Err(error) => error,
            };
        }
        if matches!(error, UpdateError::MemoryLimit { .. })
            && usize::from(first_outcome.is_none()) + guard.pending.len() > 1
        {
            self.admit_deletes_individually(p, first, first_outcome, guard);
        } else {
            Self::fail_remaining(first_outcome, guard, error);
        }
        None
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
        while let Some(ticket) = guard.pending.front() {
            let outcome = self.apply_single_admitted_delete(p, ticket.request.as_op());
            let ticket = guard.pending.pop_front().unwrap();
            guard.completed.push((ticket.reply, outcome.into_reply()));
        }
    }

    fn apply_single_admitted_delete(&self, p: usize, op: OpRef<'_>) -> Outcome {
        let mut part = match self.admit_at(
            self.write_partition_at(p),
            p,
            op.write_kind(),
            op.base_charge(),
        ) {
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
            let global_room = if est == 0
                || est <= mem.charged && self.rotation_budget() == self.memtable_budget
            {
                usize::MAX
            } else {
                self.rotation_budget().saturating_sub(est)
            };
            let room = local_room.min(global_room);
            let needed = op.base_charge();
            if needed <= room {
                let mut next_seq = self.alloc_seqs(op.op_count());
                let end = self.write_preallocated(p, &mut part, op, &mut next_seq);
                self.commit([(p, part.last_seq)].into_iter());
                let after = self.note_active_charged(&mut part);
                self.crossed_quiet_tail(est, after);
                return Outcome::Done(Ok(end));
            }
            let force = needed > local_room;
            let seen = self.cohorts.current_epoch();
            drop(part);
            self.rotate_all(Some(seen), needed, force);
            part = match self.admit_at(
                self.write_partition_at(p),
                p,
                op.write_kind(),
                op.base_charge(),
            ) {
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

    fn write_preallocated(
        &self,
        p: usize,
        part: &mut PartState,
        op: OpRef<'_>,
        next_seq: &mut u64,
    ) -> u64 {
        #[cfg(test)]
        {
            let hook = self.before_queue_write.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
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
            OpRef::Slice(slice) => {
                let start = *next_seq;
                *next_seq = next_seq.wrapping_add(slice.len() as u64);
                slice.write_into(self, p, part, start)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::mpsc;

    /// One partition, so every key meets the one write queue these tests watch.
    fn one_partition() -> Options {
        Options {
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
                .recv_timeout(HANG_GUARD)
                .expect("applier release");
        }));
        (entered_rx, release_tx)
    }

    #[test]
    fn uncontended_writes_take_no_queue() {
        let engine = Engine::in_memory(one_partition()).unwrap();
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
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        // Force another rotation after both frozen slots fill.
        let writers = 8;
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
                    .recv_timeout(HANG_GUARD)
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
                        entered_rx.recv_timeout(HANG_GUARD).unwrap();
                    } else {
                        wait_for_queued(&engine.core, w);
                    }
                }

                release_tx.send(()).unwrap();

                flush_entered_rx.recv_timeout(HANG_GUARD).unwrap();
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
    fn admission_at_capacity_reserves_deletes_per_request() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            ..one_partition()
        })
        .unwrap();
        let live = engine.keyspace("live").unwrap();
        let empty = engine.keyspace("empty").unwrap();
        live.put(b"k", b"v").unwrap();
        let ledger = engine.core.chunks.ledger();
        let (ceiling, reserve) = ledger.writer_limits();
        assert!(reserve > 0);
        // Stay above W even if replacing the value reduces charged slack.
        let _pin = ledger.charge(
            crate::ledger::Account::Runs,
            ceiling + reserve / 2 - ledger.used(),
        );
        let (entered, resume) = pause_before_drain(&engine.core);
        std::thread::scope(|scope| {
            let first = scope.spawn(|| live.delete(b"k"));
            entered.recv().unwrap();
            let second = scope.spawn(|| empty.delete(b"k"));
            wait_for_queued(&engine.core, 1);
            resume.send(()).unwrap();
            first.join().unwrap().unwrap();
            assert_eq!(
                second.join().unwrap().unwrap_err().kind(),
                ErrorKind::MemoryLimit
            );
        });
        assert!(live.get(b"k").unwrap().is_none());
    }

    #[test]
    fn dropped_keyspace_error_inside_group_affects_only_that_writer() {
        let engine = Engine::in_memory(one_partition()).unwrap();
        let live = engine.keyspace("live").unwrap();
        let doomed = engine.keyspace("doomed").unwrap();
        assert!(engine.drop_keyspace("doomed").unwrap());

        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| live.put(b"k1", b"v1"));
            entered_rx.recv_timeout(HANG_GUARD).unwrap();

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
        let engine = Engine::in_memory(one_partition()).unwrap();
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
                    entered_rx.recv_timeout(HANG_GUARD).unwrap();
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
    fn a_flush_failure_during_the_first_put_reaches_the_writer_needing_rotation() {
        let engine = Engine::in_memory(Options {
            memtable_size: 16 << 10,
            background_threads: 1,
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        let core = &engine.core;
        let (fail, proceed) = mpsc::channel();
        let proceed = Mutex::new(Some(proceed));
        *core.waves.before.lock().unwrap() = Some(Arc::new(move |_| {
            if let Some(rx) = proceed.lock().unwrap().take() {
                rx.recv().unwrap();
                return Err(CompactionError::OutputLimit { bytes: 2, limit: 1 });
            }
            Ok(())
        }));
        ks.put(b"earlier", b"safe").unwrap();
        core.rotate_all(None, 0, true);

        let (entered, resume) = pause_before_drain(core);
        let weak = Arc::downgrade(core);
        *core.before_queue_write.lock().unwrap() = Some(Arc::new(move || {
            let core = weak.upgrade().unwrap();
            if fail.send(()).is_ok() {
                crate::test_support::wait_until(|| core.cohorts.failure().is_some());
            }
        }));
        std::thread::scope(|scope| {
            let first = scope.spawn(|| ks.put(b"first", &[1; 10000]));
            entered.recv().unwrap();
            let next = scope.spawn(|| ks.put(b"next", &[2; 10000]));
            wait_for_queued(core, 1);
            resume.send(()).unwrap();
            first.join().unwrap().unwrap();
            assert_eq!(
                next.join().unwrap().unwrap_err().kind(),
                ErrorKind::MemoryLimit
            );
        });
        assert_eq!(ks.get(b"earlier").unwrap().unwrap(), b"safe");
        assert_eq!(ks.get(b"first").unwrap().unwrap(), [1; 10000]);
        assert_eq!(ks.get(b"next").unwrap(), None);
        assert_eq!(ks.put_seq(b"next", b"retry").unwrap(), 3);
        engine.flush().unwrap();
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
            entered_rx.recv_timeout(HANG_GUARD).unwrap();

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
        let engine = Engine::in_memory(one_partition()).unwrap();
        let ks = engine.ks();
        ks.put(b"acknowledged", b"before").unwrap();
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);
        let (applied_tx, applied_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = mpsc::channel();
        let finish_rx = Mutex::new(finish_rx);
        let once = AtomicBool::new(false);
        *engine.core.before_queue_handoff.lock().unwrap() = Some(Arc::new(move || {
            if !once.swap(true, Ordering::SeqCst) {
                applied_tx.send(()).unwrap();
                finish_rx.lock().unwrap().recv().unwrap();
            }
        }));
        let mut batch = WriteBatch::new();
        batch.put(&ks, b"l0", b"applying");
        batch.put(&ks, b"l1", b"applying");
        let (closing_tx, closing_rx) = mpsc::channel();
        let closed_before_drain = std::thread::scope(|scope| {
            let leader = scope.spawn(|| engine.write(&batch));
            entered_rx.recv().unwrap();
            let grouped = scope.spawn(|| ks.put(b"grouped", b"acknowledged"));
            wait_for_queued(&engine.core, 1);
            release_tx.send(()).unwrap();
            applied_rx.recv().unwrap();
            grouped.join().unwrap().unwrap();

            let mut followers = Vec::new();
            for i in 0..4usize {
                let key = format!("f{i}");
                let ks = &ks;
                followers.push(scope.spawn(move || ks.put(key.as_bytes(), b"waiting")));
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
            closing_rx.recv().unwrap();
            let closed = engine.core.partition().write_queue.phase() == Phase::Closed;
            finish_tx.send(()).unwrap();
            leader.join().unwrap().unwrap();
            for follower in followers {
                assert_eq!(
                    follower.join().unwrap().unwrap_err().kind(),
                    ErrorKind::Stopped
                );
            }
            closer_handle.join().unwrap().unwrap();
            closed
        });
        assert!(closed_before_drain);
        assert_eq!(engine.core.current_seq(), 4);
        let snapshot = engine.snapshot();
        let mut reader = snapshot.reader();
        for (key, value) in [
            (&b"acknowledged"[..], &b"before"[..]),
            (b"l0", b"applying"),
            (b"l1", b"applying"),
            (b"grouped", b"acknowledged"),
        ] {
            assert_eq!(reader.get(&ks, key).unwrap(), Some(value));
        }
        for i in 0..4 {
            assert_eq!(reader.get(&ks, format!("f{i}").as_bytes()).unwrap(), None);
        }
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
            ..one_partition()
        })
        .unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_before_drain(&engine.core);

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"k1", b"v1"));
            entered_rx.recv_timeout(HANG_GUARD).unwrap();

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
        let engine = Engine::in_memory(one_partition()).unwrap();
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
            panic_rx.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            panic!("injected applier failure");
        }));

        let (r1, r2, r3, r4) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"p1", b"v1"));
            drain_rx.recv_timeout(HANG_GUARD).unwrap();

            let t2 = scope.spawn(|| ks.put(b"p2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| ks.put(b"p3", b"v3"));
            wait_for_queued(&engine.core, 2);

            // Let t1 drain t2 and t3, then pause before applying.
            drain_tx.send(()).unwrap();
            apply_rx.recv_timeout(HANG_GUARD).unwrap();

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

    /// A drained ticket has its reply by the time the applier has unwound,
    /// also when applying that ticket's own request is what panicked: in a
    /// group admitted at once, and in one at capacity whose deletes are
    /// admitted one by one.
    #[test]
    fn a_panic_writing_a_queued_request_fails_it_and_the_rest_of_its_group() {
        // A limited catalog admits requests individually, outside the group.
        for at_capacity in [false, true] {
            if at_capacity {
                continue;
            }
            let engine = Engine::in_memory(Options {
                memory_limit: None,
                ..one_partition()
            })
            .unwrap();
            let live = engine.keyspace("live").unwrap();
            let empty = engine.keyspace("empty").unwrap();
            live.put(b"k1", b"v").unwrap();
            live.put(b"k2", b"v").unwrap();
            let ledger = engine.core.chunks.ledger();
            let (ceiling, reserve) = ledger.writer_limits();
            let _pin = at_capacity.then(|| {
                ledger.charge(
                    crate::ledger::Account::Runs,
                    ceiling + reserve / 2 - ledger.used(),
                )
            });
            let writes = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&writes);
            *engine.core.before_queue_write.lock().unwrap() = Some(Arc::new(move || {
                assert!(seen.fetch_add(1, Ordering::SeqCst) == 0, "injected failure");
            }));

            let (entered, resume) = pause_before_drain(&engine.core);
            let waiters = std::thread::scope(|scope| {
                let applier = scope.spawn(|| live.delete(b"k1"));
                entered.recv_timeout(HANG_GUARD).unwrap();
                // Tickets no thread waits on, so that a missing reply shows.
                let waiters = [(&live, b"k2"), (&empty, b"k3")].map(|(ks, key)| {
                    let waiter = Arc::new(Waiter::new());
                    let ticket = Ticket {
                        request: Some(Request::single(
                            ks.id(),
                            &ks.shared_live(),
                            key,
                            Value::Tombstone,
                        )),
                        reply: Arc::clone(&waiter),
                    };
                    let queue = &engine.core.partition().write_queue;
                    match queue.enqueue_or_enter(ticket, waiter) {
                        Submit::Wait(waiter) => waiter,
                        _ => panic!("the applier holds the queue"),
                    }
                });
                resume.send(()).unwrap();
                assert!(applier.join().is_err(), "the applier panics");
                waiters
            });
            assert_eq!(writes.load(Ordering::SeqCst), 2, "the second write panics");
            for (i, waiter) in waiters.iter().enumerate() {
                let reply = &waiter.state.lock().unwrap().reply;
                assert!(
                    matches!(reply, Reply::Done(Err(UpdateError::ApplierPanicked))),
                    "ticket {i}, at capacity: {at_capacity}"
                );
            }
            assert_eq!(engine.core.partition().write_queue.phase(), Phase::Idle);
        }
    }

    struct ModelRng(u64);

    impl ModelRng {
        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn gen_range(&mut self, upper: usize) -> usize {
            (self.next_u64() as usize) % upper
        }
    }

    #[derive(Clone)]
    enum ModelOp {
        Put {
            key: Vec<u8>,
            value: Vec<u8>,
        },
        Delete {
            key: Vec<u8>,
        },
        Batch {
            batch_id: usize,
            value: Vec<u8>,
            len: usize,
        },
        DroppedPut {
            key: Vec<u8>,
        },
    }

    impl ModelOp {
        fn op_count(&self) -> u64 {
            match self {
                Self::Put { .. } | Self::Delete { .. } | Self::DroppedPut { .. } => 1,
                Self::Batch { len, .. } => *len as u64,
            }
        }
    }

    fn run_write_queue_model(seed: u64, waves: usize) {
        use std::sync::atomic::AtomicU64;

        let mut rng = ModelRng(seed ^ 0x9e37_79b9_7f4a_7c15);
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            memtable_size: 16 << 10,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let doomed = engine.keyspace("doomed").unwrap();
        assert!(engine.drop_keyspace("doomed").unwrap());

        let max_acked_seq = Arc::new(AtomicU64::new(0));
        let mut expected_ops = 0u64;
        let mut allocated_ranges: Vec<(u64, u64)> = Vec::new();
        let mut batch_meta: Vec<(usize, usize)> = Vec::new(); // (batch_id, len)
        let mut next_batch_id = 0usize;

        let check_snapshot_batches = |snap: &Snapshot, batches: &[(usize, usize)]| {
            let mut reader = snap.reader();
            for &(bid, len) in batches {
                let mut first: Option<Option<Vec<u8>>> = None;
                for slot in 0..len {
                    let key = format!("b{bid:04}/s{slot}");
                    let val = reader.get(&ks, key.as_bytes()).unwrap().map(<[u8]>::to_vec);
                    if let Some(expected) = &first {
                        assert_eq!(
                            &val, expected,
                            "seed {seed}: partial batch {bid} observed at slot {slot}"
                        );
                    } else {
                        first = Some(val);
                    }
                }
            }
        };

        let panic_wave = waves / 2;
        let gate_wave = (waves / 3).max(1);

        for wave in 0..waves {
            let writer_count = 3 + rng.gen_range(4); // 3..=6 writers
            let mut ops = Vec::with_capacity(writer_count);
            for w in 0..writer_count {
                let op = if wave != panic_wave && w == writer_count - 1 && rng.gen_range(4) == 0 {
                    ModelOp::DroppedPut {
                        key: format!("drop/{wave}/{w}").into_bytes(),
                    }
                } else {
                    match rng.gen_range(4) {
                        0 => {
                            let len = 2 + rng.gen_range(3); // 2..=4 records
                            let bid = next_batch_id;
                            next_batch_id += 1;
                            batch_meta.push((bid, len));
                            let val_len = 64 + rng.gen_range(192);
                            ModelOp::Batch {
                                batch_id: bid,
                                value: vec![(wave as u8).wrapping_add(w as u8 + 1); val_len],
                                len,
                            }
                        }
                        1 => ModelOp::Delete {
                            key: format!("k/{}", rng.gen_range(8)).into_bytes(),
                        },
                        _ => {
                            let val_len = 256 + rng.gen_range(1536);
                            ModelOp::Put {
                                key: format!("k/{}", rng.gen_range(8)).into_bytes(),
                                value: vec![(wave as u8).wrapping_add(w as u8 + 1); val_len],
                            }
                        }
                    }
                };
                ops.push(op);
            }

            if wave == panic_wave {
                // Inject one applier panic after draining, with one extra writer
                // queued behind the drained group to prove handoff does not strand.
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
                        .recv_timeout(HANG_GUARD)
                        .expect("panic release");
                    panic!("model injected applier panic");
                }));

                let (handoff_tx, handoff_rx) = mpsc::channel();
                let handoff_fired = AtomicBool::new(false);
                *engine.core.before_queue_handoff.lock().unwrap() = Some(Arc::new(move || {
                    if !handoff_fired.swap(true, Ordering::SeqCst) {
                        let _ = handoff_tx.send(());
                    }
                }));

                let (done_tx, done_rx) = mpsc::channel();
                let floor = max_acked_seq.load(Ordering::SeqCst);
                let (leader_res, drained_res, successor_res) = std::thread::scope(|scope| {
                    let ks = &ks;
                    let t0 = scope.spawn(|| ks.put_seq(b"panic/0", b"v0"));
                    drain_rx.recv_timeout(HANG_GUARD).unwrap();

                    let t1 = scope.spawn(|| ks.put_seq(b"panic/1", b"v1"));
                    wait_for_queued(&engine.core, 1);

                    // Let t0 drain t1, then pause before applying.
                    drain_tx.send(()).unwrap();
                    apply_rx.recv_timeout(HANG_GUARD).unwrap();

                    // Queue t2 behind the drained group.
                    let done_tx_c = done_tx.clone();
                    let t2 = scope.spawn(move || {
                        let res = ks.put_seq(b"panic/2", b"v2");
                        done_tx_c.send(()).unwrap();
                        res
                    });
                    wait_for_queued(&engine.core, 1);

                    panic_tx.send(()).unwrap();
                    handoff_rx
                        .recv_timeout(HANG_GUARD)
                        .expect("handoff after panic");
                    done_rx
                        .recv_timeout(HANG_GUARD)
                        .expect("writer stranded without reply after panic");
                    (t0.join(), t1.join().unwrap(), t2.join().unwrap())
                });

                *engine.core.before_queue_drain.lock().unwrap() = None;
                *engine.core.before_queue_apply.lock().unwrap() = None;
                *engine.core.before_queue_handoff.lock().unwrap() = None;

                assert!(leader_res.is_err(), "seed {seed}: applier must panic");
                assert_eq!(
                    drained_res,
                    Err(UpdateError::ApplierPanicked),
                    "seed {seed}: drained follower must see ApplierPanicked"
                );
                let seq = successor_res.unwrap();
                assert!(seq > floor, "seed {seed}: successor seq {seq} <= {floor}");
                max_acked_seq.fetch_max(seq, Ordering::SeqCst);
                expected_ops += 1;
                allocated_ranges.push((seq, seq));
                assert_eq!(engine.core.partition().write_queue.phase(), Phase::Idle);
                assert_eq!(engine.core.partition().write_queue.queued_len(), 0);
                continue;
            }

            if wave == gate_wave {
                // Seed a key, start an ingest that closes its gate, and run a
                // group with both a gated write and an ungated write.
                let gate_key = b"model/gated";
                let seed_seq = ks.put_seq(gate_key, b"seed").unwrap();
                assert!(seed_seq > max_acked_seq.load(Ordering::SeqCst));
                max_acked_seq.fetch_max(seed_seq, Ordering::SeqCst);
                expected_ops += 1;
                allocated_ranges.push((seed_seq, seed_seq));

                let (gate_closed_tx, gate_closed_rx) = mpsc::channel();
                let (release_ingest_tx, release_ingest_rx) = mpsc::channel();
                let release_ingest_rx = Mutex::new(release_ingest_rx);
                let drains = AtomicUsize::new(0);
                let hook_engine = engine.clone();
                let rewrite_seq = Arc::new(AtomicU64::new(0));
                let hook_rewrite_seq = Arc::clone(&rewrite_seq);
                *engine.core.after_ingest_drain.lock().unwrap() =
                    Some(Arc::new(move || {
                        match drains.fetch_add(1, Ordering::SeqCst) {
                            0 => {
                                let s = hook_engine.ks().put_seq(gate_key, b"rewritten").unwrap();
                                hook_rewrite_seq.store(s, Ordering::SeqCst);
                            }
                            1 => {
                                gate_closed_tx.send(()).unwrap();
                                release_ingest_rx
                                    .lock()
                                    .unwrap()
                                    .recv_timeout(HANG_GUARD)
                                    .expect("ingest release");
                            }
                            _ => {}
                        }
                    }));

                let (ingest_seq, ungated_seq, gated_seq) = std::thread::scope(|scope| {
                    let (engine, ks) = (&engine, &ks);
                    let ingest_handle = scope.spawn(|| {
                        let mut batch = WriteBatch::new();
                        batch.put(ks, gate_key, b"ingested");
                        engine.ingest_sorted(&batch).unwrap()
                    });
                    gate_closed_rx.recv_timeout(HANG_GUARD).unwrap();

                    // Group a gated write and an ungated write together.
                    let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
                    let (ungated_tx, ungated_rx) = mpsc::channel();
                    let gated_handle = scope.spawn(|| ks.put_seq(gate_key, b"after_gate").unwrap());
                    drain_rx.recv_timeout(HANG_GUARD).unwrap();
                    let ungated_handle = scope.spawn(move || {
                        let s = ks.put_seq(b"model/ungated", b"fast").unwrap();
                        ungated_tx.send(s).unwrap();
                        s
                    });
                    wait_for_queued(&engine.core, 1);
                    let waits_before = engine.core.ingest_gate_waits.load(Ordering::SeqCst);
                    drain_tx.send(()).unwrap();

                    // Ungated write must complete BEFORE ingest publishes!
                    let ungated_seq = ungated_rx
                        .recv_timeout(HANG_GUARD)
                        .expect("ungated write must complete while ingest gate is closed");
                    crate::test_support::wait_until(|| {
                        engine.core.ingest_gate_waits.load(Ordering::SeqCst) > waits_before
                    });
                    assert!(
                        !gated_handle.is_finished(),
                        "seed {seed}: gated write must wait for ingest"
                    );

                    release_ingest_tx.send(()).unwrap();
                    let ingest_seq = ingest_handle.join().unwrap();
                    let gated_seq = gated_handle.join().unwrap();
                    let _ = ungated_handle.join().unwrap();
                    (ingest_seq, ungated_seq, gated_seq)
                });
                *engine.core.after_ingest_drain.lock().unwrap() = None;
                *engine.core.before_queue_drain.lock().unwrap() = None;

                let rw_seq = rewrite_seq.load(Ordering::SeqCst);
                assert!(
                    ungated_seq < ingest_seq,
                    "seed {seed}: ungated must precede ingest"
                );
                assert!(
                    ingest_seq < gated_seq,
                    "seed {seed}: gated must follow ingest"
                );
                assert_eq!(
                    ks.get(gate_key).unwrap().as_deref(),
                    Some(&b"after_gate"[..])
                );
                for s in [rw_seq, ungated_seq, ingest_seq, gated_seq] {
                    max_acked_seq.fetch_max(s, Ordering::SeqCst);
                    expected_ops += 1;
                    allocated_ranges.push((s, s));
                }
            }

            // General concurrent wave with hooks, snapshots, handoff, and
            // sequence-order / exactly-once reply checking.
            let (drain_rx, drain_tx) = pause_before_drain(&engine.core);
            let (apply_tx, apply_rx) = mpsc::channel();
            let (apply_go_tx, apply_go_rx) = mpsc::channel();
            let apply_go_rx = Mutex::new(apply_go_rx);
            let apply_fired = AtomicBool::new(false);
            *engine.core.before_queue_apply.lock().unwrap() = Some(Arc::new(move || {
                if apply_fired.swap(true, Ordering::SeqCst) {
                    return;
                }
                apply_tx.send(()).unwrap();
                apply_go_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(HANG_GUARD)
                    .expect("apply release");
            }));

            let (enq_tx, enq_rx) = mpsc::channel();
            *engine.core.after_queue_enqueue.lock().unwrap() = Some(Arc::new(move || {
                let _ = enq_tx.send(());
            }));

            let (done_tx, done_rx) = mpsc::channel();
            type ModelReply = (u64, Result<u64, UpdateError>, u64);
            let replies: Vec<Mutex<Option<ModelReply>>> =
                (0..writer_count).map(|_| Mutex::new(None)).collect();

            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(writer_count);
                // Split writers: first batch enters group 1 (before drain),
                // last writer enqueues after drain (forcing a handoff!).
                let first_group = writer_count - 1;
                for (w, op) in ops.iter().enumerate() {
                    if w == first_group {
                        drain_tx.send(()).unwrap();
                        apply_rx.recv_timeout(HANG_GUARD).unwrap();
                    }
                    let (engine, ks, doomed) = (&engine, &ks, &doomed);
                    let max_acked = Arc::clone(&max_acked_seq);
                    let done_tx = done_tx.clone();
                    let slot = &replies[w];
                    let op = op.clone();
                    handles.push(scope.spawn(move || {
                        let floor = max_acked.load(Ordering::SeqCst);
                        let res = match &op {
                            ModelOp::Put { key, value } => ks.put_seq(key, value),
                            ModelOp::Delete { key } => ks.delete_seq(key),
                            ModelOp::Batch {
                                batch_id,
                                value,
                                len,
                            } => {
                                let mut batch = WriteBatch::new();
                                for s in 0..*len {
                                    let key = format!("b{batch_id:04}/s{s}");
                                    batch.put(ks, key.as_bytes(), value);
                                }
                                engine.write_seq(&batch)
                            }
                            ModelOp::DroppedPut { key } => doomed.put_seq(key, b"nope"),
                        };
                        if let Ok(seq) = res {
                            max_acked.fetch_max(seq, Ordering::SeqCst);
                        }
                        let mut guard = slot.lock().unwrap();
                        assert!(
                            guard.is_none(),
                            "seed {seed}: writer {w} replied more than once"
                        );
                        *guard = Some((floor, res, op.op_count()));
                        done_tx.send(w).unwrap();
                    }));
                    if w == 0 {
                        drain_rx.recv_timeout(HANG_GUARD).unwrap();
                    } else {
                        enq_rx
                            .recv_timeout(HANG_GUARD)
                            .expect("follower enqueue hook");
                    }
                }

                // Take a snapshot while group 1 is paused before apply.
                let mid_snap = engine.snapshot();
                check_snapshot_batches(&mid_snap, &batch_meta);
                drop(mid_snap);

                apply_go_tx.send(()).unwrap();

                // Every writer must reply; timeout catches stranding bugs.
                for _ in 0..writer_count {
                    done_rx
                        .recv_timeout(HANG_GUARD)
                        .expect("writer stranded without reply");
                }
                for h in handles {
                    h.join().unwrap();
                }
            });

            *engine.core.before_queue_drain.lock().unwrap() = None;
            *engine.core.before_queue_apply.lock().unwrap() = None;
            *engine.core.after_queue_enqueue.lock().unwrap() = None;

            for (w, slot) in replies.iter().enumerate() {
                let (floor, res, count) = slot
                    .lock()
                    .unwrap()
                    .take()
                    .expect("every writer must return exactly once");
                match (&ops[w], res) {
                    (ModelOp::DroppedPut { .. }, Err(err)) => {
                        assert_eq!(err, UpdateError::KeyspaceDropped);
                    }
                    (ModelOp::DroppedPut { .. }, Ok(seq)) => {
                        panic!("seed {seed}: dropped keyspace write succeeded at {seq}");
                    }
                    (_, Ok(end_seq)) => {
                        let start_seq = end_seq - count + 1;
                        assert!(
                            start_seq > floor,
                            "seed {seed}: seq {start_seq} violated ack order (floor {floor})"
                        );
                        expected_ops += count;
                        allocated_ranges.push((start_seq, end_seq));
                    }
                    (_, Err(err)) => panic!("seed {seed}: unexpected write error: {err}"),
                }
            }

            let snap = engine.snapshot();
            check_snapshot_batches(&snap, &batch_meta);
            drop(snap);

            assert_eq!(engine.core.partition().write_queue.phase(), Phase::Idle);
            assert_eq!(engine.core.partition().write_queue.queued_len(), 0);
        }

        // Verify exact sequence accounting: every sequence in 1..=last_seq is
        // covered once, with no gaps and no sequences consumed by failures.
        let last_seq = engine.engine_stats().last_seq;
        assert_eq!(
            last_seq, expected_ops,
            "seed {seed}: last_seq {last_seq} != expected ops {expected_ops}"
        );
        allocated_ranges.sort_unstable();
        let mut cursor = 1u64;
        for (start, end) in allocated_ranges {
            assert_eq!(
                start, cursor,
                "seed {seed}: sequence gap or overlap at {cursor} (got {start}..={end})"
            );
            cursor = end + 1;
        }
        assert_eq!(cursor - 1, last_seq);

        let stats = engine.engine_stats();
        assert!(
            stats.frozen_tables > 0 || stats.flushes > 0,
            "seed {seed}: model must exercise memtable rotations"
        );
        engine.close().unwrap();
    }

    #[test]
    fn concurrent_write_queue_model() {
        let seed = std::env::var("TESSERA_TEST_SEED")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0x65_0001);
        run_write_queue_model(seed, 12);
    }

    #[test]
    #[ignore = "long correctness campaign"]
    fn long_concurrent_write_queue_model() {
        let base = std::env::var("TESSERA_TEST_SEED")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0x65_1000);
        for offset in 0..8u64 {
            run_write_queue_model(base.wrapping_add(offset), 24);
        }
    }
}
