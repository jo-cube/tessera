//! Combining for multi-partition memtable writes. A caller keeps the locks
//! and lends independent partitions to other callers, never the guards.
use super::*;
#[cfg(test)]
use crate::engine::hooks::Event;
use crate::ledger::QueueCopy;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Condvar, Weak};

const MAX_OPS: usize = 2048;
const MAX_BATCHES: usize = 16;
// For small groups it costs more to wake another caller than to insert.
const PARALLEL_OPS: usize = 64;

#[cfg(feature = "diagnostics")]
thread_local! {
    static LEADER_WAKES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[inline]
fn note_leader_wakes(count: u64) {
    #[cfg(feature = "diagnostics")]
    LEADER_WAKES.with(|w| w.set(w.get() + count));
    #[cfg(not(feature = "diagnostics"))]
    let _ = count;
}

#[cfg(feature = "diagnostics")]
pub(in crate::engine) fn leader_wakes_this_thread() -> u64 {
    LEADER_WAKES.with(std::cell::Cell::get)
}

type CopiedBatch = (WriteBatch, QueueCopy);

enum Reply {
    Lead(Option<WriteBatch>, QueueCopy),
    // An invitation can be superseded by another invitation or the answer.
    // A sleeping caller must not keep a finished group's inputs alive.
    Help { group: Weak<Group>, start: u64 },
    Retry(Option<CopiedBatch>),
    Done(Result<u64, UpdateError>, Option<CopiedBatch>),
}

struct SlotState {
    reply: Option<Result<Reply, ()>>,
    parked: bool,
}

struct WaitSlot {
    ready: AtomicBool,
    state: Mutex<SlotState>,
    cv: Condvar,
}

struct ReplySender {
    slot: Arc<WaitSlot>,
}

struct LocalCache {
    slots: [Option<Arc<WaitSlot>>; 2],
    batch: Option<WriteBatch>,
}

thread_local! {
    static LOCAL_CACHE: std::cell::RefCell<LocalCache> = const {
        std::cell::RefCell::new(LocalCache {
            slots: [None, None],
            batch: None,
        })
    };
}

fn wait_pair() -> (ReplySender, Arc<WaitSlot>) {
    let slot = LOCAL_CACHE
        .with(|cache| {
            let mut cache = cache.borrow_mut();
            for entry in &mut cache.slots {
                if let Some(slot) = entry.as_mut()
                    && let Some(exclusive) = Arc::get_mut(slot)
                {
                    *exclusive.ready.get_mut() = false;
                    let state = exclusive
                        .state
                        .get_mut()
                        .unwrap_or_else(PoisonError::into_inner);
                    state.reply = None;
                    state.parked = false;
                    return entry.take();
                }
            }
            None
        })
        .unwrap_or_else(|| {
            Arc::new(WaitSlot {
                ready: AtomicBool::new(false),
                state: Mutex::new(SlotState {
                    reply: None,
                    parked: false,
                }),
                cv: Condvar::new(),
            })
        });
    (
        ReplySender {
            slot: Arc::clone(&slot),
        },
        slot,
    )
}

fn recycle_slot(slot: Arc<WaitSlot>) {
    LOCAL_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.slots[0].is_none() {
            cache.slots[0] = Some(slot);
        } else if cache.slots[1].is_none() {
            cache.slots[1] = Some(slot);
        } else {
            cache.slots[0] = Some(slot);
        }
    });
}

/// Largest pooled queue batch retained between wide groups.
const MAX_SPARE_BYTES: usize = 2 << 20;
const MAX_SPARE_BATCHES: usize = 4;

fn copy_batch_for_queue(spares: &Mutex<Vec<WriteBatch>>, src: &WriteBatch) -> WriteBatch {
    let mut dst = spares
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .pop()
        .or_else(|| LOCAL_CACHE.with(|cache| cache.borrow_mut().batch.take()))
        .unwrap_or_default();
    src.copy_for_queue(&mut dst);
    dst
}

fn recycle_spare(spares: &Mutex<Vec<WriteBatch>>, mut batch: WriteBatch) {
    if batch.bytes.capacity() <= MAX_SPARE_BYTES && batch.operations.capacity() <= MAX_OPS {
        batch.clear();
        let mut pool = spares.lock().unwrap_or_else(PoisonError::into_inner);
        if pool.len() < MAX_SPARE_BATCHES {
            pool.push(batch);
        }
    }
}

fn recycle_batch(batch: WriteBatch) {
    if batch.cacheable_for_queue() {
        LOCAL_CACHE.with(|cache| {
            cache.borrow_mut().batch = Some(batch);
        });
    }
}

impl WaitSlot {
    fn recv(&self) -> Result<Reply, ()> {
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(reply) = s.reply.take() {
                return reply;
            }
            s.parked = true;
            s = self.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
            s.parked = false;
        }
    }
}

impl ReplySender {
    // A split lets each caller try alone. A pool failure or shutdown
    // is an answer for every member of the group.
    fn unapplied(&self, error: Option<&UpdateError>, batch: Option<CopiedBatch>) {
        self.send(match error {
            Some(error) => Reply::Done(Err(error.clone()), batch),
            None => Reply::Retry(batch),
        });
    }

    fn invite(&self, group: &Arc<Group>, start: u64) {
        shared_writes::note(Scope::Global, 1);
        self.send(Reply::Help {
            group: Arc::downgrade(group),
            start,
        });
    }

    fn send(&self, reply: Reply) -> bool {
        if Arc::strong_count(&self.slot) == 1 {
            return false;
        }
        let parked = {
            let mut s = self
                .slot
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !matches!(reply, Reply::Help { .. }) {
                self.slot.ready.store(true, Ordering::Release);
            }
            s.reply = Some(Ok(reply));
            std::mem::replace(&mut s.parked, false)
        };
        if parked {
            note_leader_wakes(1);
            self.slot.cv.notify_one();
        }
        true
    }
}

impl Drop for ReplySender {
    fn drop(&mut self) {
        if self.slot.ready.load(Ordering::Acquire) {
            return;
        }
        let parked = {
            let mut s = self
                .slot
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // A pending invitation is not a final answer.
            s.reply = Some(Err(()));
            std::mem::replace(&mut s.parked, false)
        };
        if parked {
            note_leader_wakes(1);
            self.slot.cv.notify_one();
        }
    }
}

struct Ticket<B = WriteBatch> {
    batch: B,
    copy: QueueCopy,
    reply: ReplySender,
}

#[derive(Default)]
enum Phase {
    #[default]
    Idle,
    Leading,
    // New arrivals can help until the leader starts joining jobs.
    Helping(Arc<Group>, u64),
}

#[derive(Default)]
struct State {
    phase: Phase,
    // A batch too large to combine waits with just a reply address.
    waiting: VecDeque<Ticket<Option<WriteBatch>>>,
}

#[repr(align(128))]
#[derive(Default)]
pub(in crate::engine) struct Queue {
    state: Mutex<State>,
    spares: Arc<Mutex<Vec<WriteBatch>>>,
}

impl Queue {
    fn lock(&self) -> MutexGuard<'_, State> {
        shared_writes::note(Scope::Global, 1);
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(in crate::engine) fn stop(&self) {
        let pending = std::mem::take(&mut self.lock().waiting);
        for ticket in pending {
            ticket
                .reply
                .send(Reply::Done(Err(UpdateError::Stopped), None));
        }
        self.spares
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

// Hand leadership to the next waiting caller, or mark the queue idle when
// none remains. No sleeping caller owns the queue without a live message.
struct Leader<'a>(&'a Queue);

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        loop {
            let next = {
                let mut state = self.0.lock();
                match state.waiting.pop_front() {
                    Some(ticket) => Some(ticket),
                    None => {
                        state.phase = Phase::Idle;
                        None
                    }
                }
            };
            let Some(ticket) = next else {
                return;
            };
            if ticket.reply.send(Reply::Lead(ticket.batch, ticket.copy)) {
                return;
            }
        }
    }
}

impl Leader<'_> {
    fn drain(
        &self,
        max_batches: usize,
        mut ops: usize,
        mut bytes: usize,
        max_bytes: usize,
    ) -> Vec<Ticket> {
        let mut state = self.0.lock();
        let count = state
            .waiting
            .iter()
            .take(max_batches)
            .take_while(|t| {
                let Some(batch) = &t.batch else { return false };
                ops += batch.len();
                bytes += batch.payload_bytes();
                ops <= MAX_OPS && bytes <= max_bytes
            })
            .count();
        state
            .waiting
            .drain(..count)
            .map(|t| Ticket {
                batch: t.batch.expect("only copied batches can join"),
                copy: t.copy,
                reply: t.reply,
            })
            .collect()
    }
}

impl Core {
    fn wide_group_max_bytes(&self) -> usize {
        (self.memtable_budget / 16).clamp(write_queue::GROUP_MAX_BYTES, 4 << 20)
    }

    pub(super) fn write_batch_multi(
        &self,
        batch: &WriteBatch,
        charge: usize,
    ) -> Result<u64, UpdateError> {
        self.check_writing()?;
        self.waves.pace(self, charge);
        if self.needs_large_turn(charge) {
            return self.wide_alone(batch, None);
        }
        let combine =
            batch.len() <= MAX_OPS && batch.payload_bytes() <= self.wide_group_max_bytes();
        if !combine && batch.len() < PARALLEL_OPS {
            return self.wide_alone(batch, None);
        }
        // A leader can also copy its own batch to lend work to helpers.
        let Some(copy) = self.chunks.ledger().reserve_copy(self.memory_limit, charge) else {
            return self.wide_alone(batch, None);
        };
        let mut state = self.wide.lock();
        if !matches!(state.phase, Phase::Idle) {
            drop(state);
            let (reply, slot) = wait_pair();
            let ticket = Ticket {
                batch: combine.then(|| copy_batch_for_queue(&self.wide.spares, batch)),
                copy,
                reply,
            };
            state = self.wide.lock();
            self.check_writing()?;
            if !matches!(state.phase, Phase::Idle) {
                state.waiting.push_back(ticket);
                let help = match &state.phase {
                    Phase::Helping(group, start) => Some((Arc::clone(group), *start)),
                    _ => None,
                };
                drop(state);
                #[cfg(test)]
                self.hooks.wide.run(Event::Queued);
                let received = self.wait_wide(&slot, help);
                recycle_slot(slot);
                return match received.map_err(|()| UpdateError::ApplierPanicked)? {
                    Reply::Lead(owned, copy) => self.lead_wide(batch, owned, copy),
                    Reply::Help { .. } => unreachable!(),
                    Reply::Done(result, recycled) => {
                        if let Some((recycled, _copy)) = recycled {
                            recycle_batch(recycled);
                        }
                        result
                    }
                    Reply::Retry(recycled) => {
                        if let Some((recycled, _copy)) = recycled {
                            recycle_batch(recycled);
                        }
                        self.wide_alone(batch, None)
                    }
                };
            }
            state.phase = Phase::Leading;
            drop(state);
            let Ticket {
                batch: owned,
                copy,
                reply,
            } = ticket;
            drop(reply);
            recycle_slot(slot);
            return self.lead_wide(batch, owned, copy);
        }
        state.phase = Phase::Leading;
        drop(state);
        if combine {
            return self.lead_wide(batch, None, copy);
        }
        // No contender yet. Borrow even a very large input directly.
        // A waiting successor can lend its partitions when it takes over.
        drop(copy);
        self.wide_alone(batch, Some(Leader(&self.wide)))
    }

    // Helpers keep their place in the queue. Even after a panic, collect
    // the answer so a simultaneous handoff cannot strand the next writer.
    fn wait_wide(&self, slot: &WaitSlot, mut help: Option<(Arc<Group>, u64)>) -> Result<Reply, ()> {
        let mut panic = None;
        loop {
            if let Some((group, start)) = help.take() {
                panic = catch_unwind(AssertUnwindSafe(|| {
                    group.help(
                        start,
                        #[cfg(test)]
                        self,
                    )
                }))
                .err();
            }
            let answer = slot.recv();
            if let Ok(Reply::Help { group, start }) = answer {
                if panic.is_none() {
                    help = group.upgrade().map(|g| (g, start));
                }
                continue;
            }
            if let Some(panic) = panic {
                if matches!(answer, Ok(Reply::Lead(..))) {
                    drop(Leader(&self.wide));
                }
                resume_unwind(panic);
            }
            return answer;
        }
    }

    fn lead_wide(
        &self,
        batch: &WriteBatch,
        owned: Option<WriteBatch>,
        copy: QueueCopy,
    ) -> Result<u64, UpdateError> {
        let leader = Leader(&self.wide);
        #[cfg(test)]
        self.hooks.wide.run(Event::Leading);
        let max_bytes = self.wide_group_max_bytes();
        let tickets = leader.drain(
            MAX_BATCHES - 1,
            batch.len(),
            batch.payload_bytes(),
            max_bytes,
        );
        if tickets.is_empty() && batch.len() < PARALLEL_OPS {
            if let Some(owned) = owned {
                recycle_batch(owned);
            }
            drop(copy);
            let order = Order::new(&[batch], self.partitions.len());
            let Some(start) = self.apply_wide(&[batch], &order, Apply::Combined(None))? else {
                drop(leader);
                return self.wide_alone(batch, None);
            };
            // After a small singleton batch, drain one warm follow-up group
            // before handing off so two-writer small batches reuse hot trees.
            let follow = leader.drain(MAX_BATCHES, 0, 0, max_bytes);
            if !follow.is_empty() {
                let total_ops: usize = follow.iter().map(|t| t.batch.len()).sum();
                if total_ops >= PARALLEL_OPS {
                    let group = Group::new(
                        None,
                        follow,
                        self.partitions.len(),
                        Arc::clone(&self.wide.spares),
                    );
                    // The leader's own batch already committed.
                    let _ = self.apply_grouped(&group);
                } else {
                    let batches: Vec<_> = follow.iter().map(|t| &t.batch).collect();
                    let order = Order::new(&batches, self.partitions.len());
                    match self.apply_wide(&batches, &order, Apply::Combined(None)) {
                        Ok(Some(follow_start)) => {
                            let mut last = follow_start - 1;
                            for ticket in follow {
                                last += ticket.batch.len() as u64;
                                ticket
                                    .reply
                                    .send(Reply::Done(Ok(last), Some((ticket.batch, ticket.copy))));
                            }
                        }
                        unapplied => {
                            let error = unapplied.err();
                            for ticket in follow {
                                ticket
                                    .reply
                                    .unapplied(error.as_ref(), Some((ticket.batch, ticket.copy)));
                            }
                        }
                    }
                }
            }
            return Ok(start + (batch.len() - 1) as u64);
        }
        let own = owned.unwrap_or_else(|| copy_batch_for_queue(&self.wide.spares, batch));
        let group = Group::new(
            Some((own, copy)),
            tickets,
            self.partitions.len(),
            Arc::clone(&self.wide.spares),
        );
        #[cfg(test)]
        self.hooks.wide.run(Event::Grouped);
        if let Some(start) = self.apply_grouped(&group)? {
            return Ok(start + (batch.len() - 1) as u64);
        }
        drop(group);
        drop(leader);
        self.wide_alone(batch, None)
    }

    fn apply_grouped(&self, group: &Arc<Group>) -> Result<Option<u64>, UpdateError> {
        let result = self.apply_wide(&group.batches(), &group.order, Apply::Combined(Some(group)));
        if !matches!(result, Ok(Some(_))) {
            for ticket in &group.tickets {
                ticket.reply.unapplied(result.as_ref().err(), None);
            }
        }
        result
    }

    fn wide_alone(
        &self,
        batch: &WriteBatch,
        leader: Option<Leader<'_>>,
    ) -> Result<u64, UpdateError> {
        let order = Order::new(&[batch], self.partitions.len());
        let start = self
            .apply_wide(&[batch], &order, Apply::Alone(leader))?
            .expect("individual admission");
        Ok(start + (batch.len() - 1) as u64)
    }
}

#[derive(Default)]
struct Bucket {
    charge: usize,
    payload: usize,
    range: Range<usize>,
}

#[derive(Clone, Copy, Default)]
struct Row {
    batch: u8,
    op: usize,
    offset: usize,
}

struct Order {
    parts: Vec<usize>,
    buckets: Vec<Bucket>,
    rows: Vec<Row>,
}

impl Order {
    // Stable counting sort. A row retains its original sequence offset,
    // even when several updates to the same key cross a batch boundary.
    fn new(batches: &[&WriteBatch], partitions: usize) -> Self {
        let mut buckets: Vec<_> = (0..partitions).map(|_| Bucket::default()).collect();
        for batch in batches {
            for op in &batch.operations {
                let b = &mut buckets[usize::from(op.partition)];
                let bytes = op.key.len() + op.value.as_ref().map_or(0, Range::len);
                b.payload += bytes;
                b.charge += bytes + KeyPrefix::new(op.keyspace).as_bytes().len() + ENTRY_OVERHEAD;
                b.range.end += 1;
            }
        }
        let mut parts = Vec::with_capacity(partitions);
        let mut total = 0;
        for (p, b) in buckets.iter_mut().enumerate() {
            let count = b.range.end;
            if count != 0 {
                parts.push(p);
                b.range = total..total;
                total += count;
            }
        }
        let mut rows = vec![Row::default(); total];
        let mut base = 0;
        for (i, batch) in batches.iter().enumerate() {
            for (op, record) in batch.operations.iter().enumerate() {
                let b = &mut buckets[usize::from(record.partition)];
                rows[b.range.end] = Row {
                    batch: i as u8,
                    op,
                    offset: base + op,
                };
                b.range.end += 1;
            }
            base += batch.len();
        }
        Self {
            parts,
            buckets,
            rows,
        }
    }

    fn rows(&self, p: usize) -> &[Row] {
        &self.rows[self.buckets[p].range.clone()]
    }

    // The charges are upper bounds, so a batch they admit fits.
    fn check_room(
        &self,
        batches: &[&WriteBatch],
        guards: &[PartWriteGuard<'_>],
        est: usize,
        budget: usize,
    ) -> Result<(), (usize, bool)> {
        let (mut local_full, mut total) = (false, 0usize);
        for (&p, part) in self.parts.iter().zip(guards) {
            let mem = part.active.memory();
            let needed = self.buckets[p].charge;
            local_full |= needed > mem.budget.saturating_sub(mem.charged);
            total = total.saturating_add(needed);
        }
        let fits = est.saturating_add(total) <= budget || est == 0 && batches.len() == 1;
        if fits && !local_full {
            Ok(())
        } else {
            Err((total, local_full))
        }
    }

    fn insert<'a>(
        &self,
        p: usize,
        part: &mut PartState,
        applied: &mut usize,
        start: u64,
        batch: impl Fn(usize) -> &'a WriteBatch,
    ) {
        for row in &self.rows(p)[*applied..] {
            let (ks, key, value) = batch(usize::from(row.batch)).record(row.op);
            let seq = start + row.offset as u64;
            part.active
                .write(KeyPrefix::new(ks).key(key), seq, value)
                .expect("preflight admitted every batch operation");
            part.accept(ks, key, value);
            part.last_seq = seq;
            *applied += 1;
        }
    }
}

enum Apply<'a> {
    // Split on failed admission. Larger groups can lend work.
    Combined(Option<&'a Arc<Group>>),
    // An individual writer releases any leadership before waiting.
    Alone(Option<Leader<'a>>),
}

impl Core {
    // A coordinator never waits for admission with other callers queued.
    // None splits the group before reserving sequences. Each original caller
    // can then wait independently and receive its own admission error.
    fn apply_wide(
        &self,
        batches: &[&WriteBatch],
        order: &Order,
        mode: Apply<'_>,
    ) -> Result<Option<u64>, UpdateError> {
        let (wait, group, mut leader) = match mode {
            Apply::Combined(group) => (false, group, None),
            Apply::Alone(leader) => (true, None, leader),
        };
        let mut ceiling = None;
        let parts = &order.parts;
        let need = if self.memory_limit.is_some() {
            parts.iter().map(|&p| order.buckets[p].charge).sum()
        } else {
            0
        };
        // A combined charge needing the turn splits in admits_group.
        let _turn = if wait { self.large_write(need) } else { None };
        loop {
            self.check_writing()?;
            let mut guards: Vec<_> = parts.iter().map(|&p| self.lock_wide_partition(p)).collect();
            self.check_writing()?;
            if batches.iter().any(|batch| batch.check_live().is_err()) {
                if !wait {
                    return Ok(None);
                }
                return Err(UpdateError::KeyspaceDropped);
            }
            if parts.iter().zip(&guards).any(|(&p, part)| {
                !part.ingest_gates.is_empty()
                    && order.rows(p).iter().any(|row| {
                        let (ks, key, _) = batches[usize::from(row.batch)].record(row.op);
                        part.gated(ks, key)
                    })
            }) {
                if !wait {
                    return Ok(None);
                }
                let gate = self.ingest_gate.generation();
                drop(guards);
                drop(leader.take());
                self.wait_for_ingest_gate_since(gate)?;
                continue;
            }
            let admitted = match batches {
                [batch] => self.memory_admits(
                    &guards,
                    resources::WriteKind::for_batch(batch),
                    ceiling,
                    need,
                ),
                _ => self.admits_group(need),
            };
            if !admitted {
                if !wait {
                    return Ok(None);
                }
                drop(guards);
                drop(leader.take());
                ceiling =
                    Some(self.admit_sized(resources::WriteKind::for_batch(batches[0]), need)?);
                continue;
            }
            let est = self.est_active_charged_multi(&guards);
            if let Err((total, local_full)) =
                order.check_room(batches, &guards, est, self.rotation_budget())
            {
                if !wait {
                    return Ok(None);
                }
                let seen = self.cohorts.current_epoch();
                drop(guards);
                drop(leader.take());
                self.rotate_all(Some(seen), total, local_full);
                continue;
            }
            self.check_writing()?;
            let count = order.rows.len() as u64;
            let Some(start) = self.try_alloc_seqs(count) else {
                drop(guards);
                if !wait {
                    return Ok(None);
                }
                panic!("{SEQUENCES}");
            };
            let mut outcome = Ok(());
            if let Some(group) = group.filter(|g| !g.jobs.is_empty()) {
                outcome = group.run(self, &mut guards, start);
            } else {
                for (&p, part) in parts.iter().zip(&mut guards) {
                    order.insert(p, part, &mut 0, start, |i| batches[i]);
                    #[cfg(test)]
                    if p == parts[0] {
                        self.hooks.after_multi_batch_partition.run(());
                    }
                }
            }
            self.commit_parts(parts, &guards);
            for (&p, guard) in parts.iter().zip(&mut guards) {
                self.note_active_charged(guard);
                self.chunks.ingested_in(p, order.buckets[p].payload);
                shared_writes::note(Scope::Partition, 1);
            }
            self.crossed_quiet_tail(est, self.est_active_charged_multi(&guards));
            drop(guards);
            if let Some(group) = group {
                let mut last = start - 1 + group.own.as_ref().map_or(0, WriteBatch::len) as u64;
                for t in &group.tickets {
                    last += t.batch.len() as u64;
                    t.reply.send(Reply::Done(Ok(last), None));
                }
                #[cfg(test)]
                self.hooks.wide.run(Event::Applied);
            }
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
            return Ok(Some(start));
        }
    }
}

/// Progress stays with the lent state, even if a helper unwinds.
struct Job {
    part: PartState,
    applied: usize,
}

struct Group {
    own: Option<WriteBatch>,
    // Like each ticket's copy, the leader's stays charged until the last
    // helper lets go, even after all replies have been delivered.
    _copy: Option<QueueCopy>,
    tickets: Vec<Ticket>,
    spares: Arc<Mutex<Vec<WriteBatch>>>,
    order: Order,
    next: AtomicUsize,
    jobs: Vec<Mutex<Option<Job>>>,
}

impl Drop for Group {
    fn drop(&mut self) {
        if let Some(own) = self.own.take() {
            recycle_spare(&self.spares, own);
        }
        for ticket in self.tickets.drain(..) {
            recycle_spare(&self.spares, ticket.batch);
        }
    }
}

impl Group {
    fn new(
        own: Option<CopiedBatch>,
        tickets: Vec<Ticket>,
        partitions: usize,
        spares: Arc<Mutex<Vec<WriteBatch>>>,
    ) -> Arc<Self> {
        let (own, copy) = own.unzip();
        let batches: Vec<_> = own.iter().chain(tickets.iter().map(|t| &t.batch)).collect();
        let order = Order::new(&batches, partitions);
        let jobs = if order.rows.len() >= PARALLEL_OPS {
            (0..order.parts.len()).map(|_| Mutex::new(None)).collect()
        } else {
            Vec::new()
        };
        Arc::new(Self {
            own,
            _copy: copy,
            tickets,
            spares,
            order,
            jobs,
            next: AtomicUsize::new(0),
        })
    }

    fn batches(&self) -> Vec<&WriteBatch> {
        self.own
            .iter()
            .chain(self.tickets.iter().map(|t| &t.batch))
            .collect()
    }

    fn batch(&self, index: usize) -> &WriteBatch {
        match &self.own {
            Some(own) if index == 0 => own,
            Some(_) => &self.tickets[index - 1].batch,
            None => &self.tickets[index].batch,
        }
    }

    fn insert(&self, i: usize, job: &mut Job, start: u64) {
        self.order.insert(
            self.order.parts[i],
            &mut job.part,
            &mut job.applied,
            start,
            |j| self.batch(j),
        );
    }

    fn next_job(&self) -> Option<usize> {
        if self.next.load(Ordering::Relaxed) >= self.jobs.len() {
            return None;
        }
        shared_writes::note(Scope::Global, 1);
        let i = self.next.fetch_add(1, Ordering::Relaxed);
        (i < self.jobs.len()).then_some(i)
    }

    // Taking an index merely nominates a job. The mutex is the claim:
    // callers delayed before locking find an empty slot after the join.
    fn help(&self, start: u64, #[cfg(test)] core: &Core) {
        while let Some(i) = self.next_job() {
            let job = &self.jobs[i];
            let mut slot = job.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(job) = slot.as_mut() {
                #[cfg(test)]
                core.hooks.wide.run(Event::Claimed);
                self.insert(i, job, start);
                #[cfg(test)]
                core.hooks.wide.run(Event::Inserted);
            }
        }
    }

    fn run(
        self: &Arc<Self>,
        core: &Core,
        guards: &mut [PartWriteGuard<'_>],
        start: u64,
    ) -> std::thread::Result<()> {
        for (job, guard) in self.jobs.iter().zip(&mut *guards) {
            *job.lock().unwrap() = guard.guard.0.take().map(|part| Job { part, applied: 0 });
        }
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            {
                let mut state = core.wide.lock();
                state.phase = Phase::Helping(Arc::clone(self), start);
                // Include sleepers beyond the group boundary. The leader
                // and group members can each take one job too.
                for reply in self
                    .tickets
                    .iter()
                    .map(|t| &t.reply)
                    .chain(state.waiting.iter().map(|t| &t.reply))
                    .take(self.jobs.len() - 1)
                {
                    reply.invite(self, start);
                }
            }
            #[cfg(test)]
            core.hooks.wide.run(Event::Published);
            while let Some(i) = self.next_job() {
                let mut slot = self.jobs[i].lock().unwrap();
                self.insert(i, slot.as_mut().unwrap(), start);
                #[cfg(test)]
                {
                    drop(slot);
                    core.hooks.wide.run(Event::Between);
                }
            }
        }));
        core.wide.lock().phase = Phase::Leading;
        // Join only actual claims. Finish any jobs abandoned by an unwinding
        // participant before exposing the partition state again.
        for (i, (job, guard)) in self.jobs.iter().zip(guards).enumerate() {
            let mut slot = job.lock().unwrap_or_else(PoisonError::into_inner);
            let mut job = slot.take().unwrap();
            self.insert(i, &mut job, start);
            *guard.guard.0 = Some(job.part);
        }
        outcome
    }
}

#[cfg(test)]
#[path = "wide_tests.rs"]
mod tests;
