//! Per-partition FIFO write queue and single-partition group applier.
//!
//! A caller that wins the idle queue applies its borrowed request directly.
//! Contending writers leave FIFO tickets. The applier drains a bounded group,
//! writes fitting runs in ticket order and hands the turn to the next waiter.
//! Oversized requests and writes holding the large-write turn keep their
//! input with the caller until promoted. A gated writer waits outside the
//! queue and resubmits after the gate generation changes.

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
    Finished(Outcome),
}

enum Outcome {
    Done(Result<u64, UpdateError>),
    Held { gate: u64 },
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
    /// `None` for requests too large to group,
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
    completed: Vec<(Arc<Waiter>, Outcome)>,
    first: Option<Outcome>,
}

impl<'a> ApplierGuard<'a> {
    fn new(core: &'a Core, queue: &'a WriteQueue) -> Self {
        Self {
            core,
            queue,
            pending: VecDeque::new(),
            completed: Vec::new(),
            first: None,
        }
    }

    fn front<'b>(&'b self, first: OpRef<'b>) -> Option<OpRef<'b>> {
        if self.first.is_none() {
            Some(first)
        } else {
            self.pending.front().map(|ticket| ticket.request.as_op())
        }
    }

    /// Relief found no ordinary headroom at all. The same observation
    /// refuses every consecutive put already waiting at that point.
    /// Stop before a delete (its reserve may fit) or a gated request.
    fn refuse_full(&mut self, part: &PartState, error: UpdateError) {
        self.complete(Outcome::Done(Err(error.clone())));
        while let Some(ticket) = self.pending.front() {
            let op = ticket.request.as_op();
            if op.write_kind().is_delete() || op.gated(part) {
                break;
            }
            let result = self.core.check_writing().and_then(|()| op.check_live());
            self.complete(Outcome::Done(result.and(Err(error.clone()))));
        }
    }

    // Keep the ticket until the operation has an answer, even during unwind.
    fn complete(&mut self, outcome: Outcome) {
        if self.first.is_none() {
            self.first = Some(outcome);
        } else {
            let ticket = self.pending.pop_front().unwrap();
            self.completed.push((ticket.reply, outcome));
        }
    }
}

impl Drop for ApplierGuard<'_> {
    fn drop(&mut self) {
        for (waiter, outcome) in self.completed.drain(..) {
            waiter.complete(Reply::Finished(outcome));
        }
        for ticket in self.pending.drain(..) {
            ticket.reply.complete(Reply::Finished(Outcome::Done(Err(
                UpdateError::ApplierPanicked,
            ))));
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

    fn submit(&self, request: impl FnOnce() -> Option<Request>) -> Submit {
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
            request: request(),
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
        core.hooks.before_queue_handoff.run(());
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
                .complete(Reply::Finished(Outcome::Done(Err(UpdateError::Stopped))));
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
        let charge = op.base_charge();
        let _turn = self.large_write(charge);
        let can_group = can_group && _turn.is_none();
        let queue = &self.partition_at(p).write_queue;
        loop {
            // Only a contended caller needs a copy. Keep the allowance
            // through its reply, even if the applier drains the ticket.
            let mut copy = None;
            let outcome = match queue.submit(|| {
                if !can_group {
                    return None;
                }
                copy = self.chunks.ledger().reserve_copy(self.memory_limit, charge);
                copy.as_ref().map(|_| to_owned())
            }) {
                Submit::Closed => return Err(UpdateError::Stopped),
                Submit::Lead => self.apply_group(p, op, can_group, false),
                Submit::Wait(waiter) => {
                    #[cfg(test)]
                    self.hooks.after_queue_enqueue.run(());
                    match waiter.wait() {
                        Reply::Finished(outcome) => outcome,
                        Reply::Lead => self.apply_group(p, op, can_group, true),
                        Reply::Waiting => unreachable!("waiter returned Waiting"),
                    }
                }
            };
            match outcome {
                Outcome::Done(result) => return result,
                Outcome::Held { gate } => self.wait_for_ingest_gate_since(gate)?,
            }
        }
    }

    /// A fitting run of live, ungated requests shares one sequence range
    /// and one commit. A rotation starts another run under fresh admission.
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
        self.hooks.before_queue_drain.run(());
        let mut group_requests = 1usize;
        let mut group_bytes = first.payload_bytes();
        if groupable {
            queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
        }
        #[cfg(test)]
        self.hooks.before_queue_apply.run(());
        let mut part = self.write_partition_at(p);
        if groupable {
            queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
        }

        let mut ceiling = None;
        while let Some(front_op) = guard.front(first) {
            let needed = front_op.base_charge();
            let has_gates = !part.ingest_gates.is_empty();
            let followers = guard
                .pending
                .iter()
                .skip(usize::from(guard.first.is_some()));
            // Admit the run once. A private grant, including the delete
            // reserve, covers only the request that obtained it.
            let combine = self.memory_limit.is_none()
                || (followers.len() != 0
                    && self.admits_group(
                        needed
                            + followers
                                .clone()
                                .map(|t| t.request.as_op().base_charge())
                                .sum::<usize>(),
                    ));
            let blocked =
                if let Err(error) = self.check_writing().and_then(|()| front_op.check_live()) {
                    Some(Outcome::Done(Err(error)))
                } else if has_gates && front_op.gated(&part) {
                    Some(Outcome::Held {
                        gate: self.ingest_gate.generation(),
                    })
                } else if !combine
                    && !self.memory_admits(
                        std::slice::from_ref(&part),
                        front_op.write_kind(),
                        ceiling,
                        needed,
                    )
                {
                    drop(part);
                    let admitted = self.admit_sized(front_op.write_kind(), needed);
                    part = self.write_partition_at(p);
                    match admitted {
                        Ok(granted) => {
                            ceiling = Some(granted);
                            continue;
                        }
                        Err(error @ UpdateError::MemoryLimit { used, .. })
                            if used >= self.chunks.ledger().writer_limits().0 =>
                        {
                            guard.refuse_full(&part, error);
                            ceiling = None;
                            continue;
                        }
                        Err(error) => Some(Outcome::Done(Err(error))),
                    }
                } else {
                    None
                };
            ceiling = None;
            if let Some(outcome) = blocked {
                guard.complete(outcome);
                continue;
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

            if needed > room {
                let force = needed > local_room;
                let seen = self.cohorts.current_epoch();
                drop(part);
                self.rotate_all(Some(seen), needed, force);
                part = self.write_partition_at(p);
                continue;
            }

            let mut remaining = room - needed;
            let mut run_ops = front_op.op_count();
            let mut run_count = 1usize;
            if combine {
                for ticket in followers {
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
            let mut whole = WholeOps {
                core: self,
                p,
                last: None,
            };
            for _ in 0..run_count {
                let op = guard.front(first).unwrap();
                let end = self.write_preallocated(p, &mut part, op, &mut next_seq);
                whole.last = Some(end);
                guard.complete(Outcome::Done(Ok(end)));
            }
            drop(whole);
            let after = self.note_active_charged(&mut part);
            self.crossed_quiet_tail(est, after);
            if groupable && guard.pending.is_empty() {
                queue.drain(&mut group_requests, &mut group_bytes, &mut guard.pending);
            }
        }
        drop(part);

        #[cfg(any(test, feature = "diagnostics"))]
        if group_requests > 1 || was_contended {
            self.resources.record_write_group(group_requests);
        }
        #[cfg(not(any(test, feature = "diagnostics")))]
        let _ = (group_requests, was_contended);

        guard
            .first
            .take()
            .expect("applier request always produces an outcome")
    }

    fn write_preallocated(
        &self,
        p: usize,
        part: &mut PartState,
        op: OpRef<'_>,
        next_seq: &mut u64,
    ) -> u64 {
        #[cfg(test)]
        self.hooks.before_queue_write.run(());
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
mod tests;
