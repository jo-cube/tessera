//! Combining for multi-partition memtable writes. A caller keeps the locks
//! and lends independent partitions to other callers, never the guards.
use super::*;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Condvar;
use std::sync::atomic::AtomicU8;
use std::time::{Duration, Instant};

const MAX_OPS: usize = 2048;
const MAX_BATCHES: usize = 16;
// For small groups it costs more to wake another caller than to insert.
const PARALLEL_OPS: usize = 64;
// Spin briefly while waiting off-lock for a short group to finish, then park.
const SPIN_BUDGET: Duration = Duration::from_micros(20);
const SPIN_POLLS: usize = 32;

const PENDING_HELP: u8 = 1;
const PENDING_TERMINAL: u8 = 2;

#[cfg(feature = "diagnostics")]
thread_local! {
    static LEADER_WAKES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[inline]
fn note_leader_wake() {
    #[cfg(feature = "diagnostics")]
    LEADER_WAKES.with(|w| w.set(w.get() + 1));
}

#[cfg(feature = "diagnostics")]
pub(in crate::engine) fn leader_wakes_this_thread() -> u64 {
    LEADER_WAKES.with(std::cell::Cell::get)
}

enum Reply {
    Lead(WriteBatch),
    Help(Weak<Group>, u64),
    Retry,
    Done(Result<u64, UpdateError>),
}

enum Terminal {
    Lead(WriteBatch),
    Retry,
    Done(Result<u64, UpdateError>),
}

struct SlotState {
    help: Option<(Weak<Group>, u64)>,
    terminal: Option<Result<Terminal, ()>>,
    parked: bool,
}

struct WaitSlot {
    pending: AtomicU8,
    state: Mutex<SlotState>,
    cv: Condvar,
}

struct ReplySender {
    slot: Arc<WaitSlot>,
}

fn wait_pair() -> (ReplySender, Arc<WaitSlot>) {
    let slot = Arc::new(WaitSlot {
        pending: AtomicU8::new(0),
        state: Mutex::new(SlotState {
            help: None,
            terminal: None,
            parked: false,
        }),
        cv: Condvar::new(),
    });
    (
        ReplySender {
            slot: Arc::clone(&slot),
        },
        slot,
    )
}

impl WaitSlot {
    fn recv(&self) -> Result<Reply, ()> {
        if self.pending.load(Ordering::Acquire) == 0 {
            let start = Instant::now();
            'spin: loop {
                for _ in 0..SPIN_POLLS {
                    if self.pending.load(Ordering::Acquire) != 0 {
                        break 'spin;
                    }
                    std::hint::spin_loop();
                }
                if start.elapsed() >= SPIN_BUDGET {
                    break;
                }
            }
        }
        let mut s = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(terminal) = s.terminal.take() {
                self.pending.store(0, Ordering::Release);
                return match terminal {
                    Ok(Terminal::Lead(b)) => Ok(Reply::Lead(b)),
                    Ok(Terminal::Retry) => Ok(Reply::Retry),
                    Ok(Terminal::Done(r)) => Ok(Reply::Done(r)),
                    Err(()) => Err(()),
                };
            }
            if let Some((group, start)) = s.help.take() {
                self.pending.fetch_and(!PENDING_HELP, Ordering::Release);
                return Ok(Reply::Help(group, start));
            }
            s.parked = true;
            s = self.cv.wait(s).unwrap_or_else(PoisonError::into_inner);
            s.parked = false;
        }
    }
}

impl ReplySender {
    fn send_help(&self, group: Weak<Group>, start: u64) {
        let parked = {
            let mut s = self
                .slot
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            s.help = Some((group, start));
            self.slot.pending.fetch_or(PENDING_HELP, Ordering::Release);
            std::mem::replace(&mut s.parked, false)
        };
        if parked {
            note_leader_wake();
            self.slot.cv.notify_one();
        }
    }

    fn send_terminal(&self, reply: Terminal) -> bool {
        if Arc::strong_count(&self.slot) == 1 {
            return false;
        }
        let parked = {
            let mut s = self
                .slot
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            s.terminal = Some(Ok(reply));
            self.slot
                .pending
                .fetch_or(PENDING_TERMINAL, Ordering::Release);
            std::mem::replace(&mut s.parked, false)
        };
        if parked {
            note_leader_wake();
            self.slot.cv.notify_one();
        }
        true
    }
}

impl Drop for ReplySender {
    fn drop(&mut self) {
        if self.slot.pending.load(Ordering::Acquire) & PENDING_TERMINAL != 0 {
            return;
        }
        let parked = {
            let mut s = self
                .slot
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if s.terminal.is_none() {
                s.terminal = Some(Err(()));
                self.slot
                    .pending
                    .fetch_or(PENDING_TERMINAL, Ordering::Release);
                std::mem::replace(&mut s.parked, false)
            } else {
                false
            }
        };
        if parked {
            note_leader_wake();
            self.slot.cv.notify_one();
        }
    }
}

struct Ticket {
    batch: WriteBatch,
    reply: ReplySender,
}

#[derive(Default)]
struct State {
    busy: bool,
    waiting: VecDeque<Ticket>,
    // New arrivals may also help, without delaying completion if they don't.
    current: Option<(Weak<Group>, u64)>,
}

#[repr(align(128))]
#[derive(Default)]
pub(in crate::engine) struct Queue {
    state: Mutex<State>,
    #[cfg(test)]
    hook: Mutex<Option<Hook>>,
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
                .send_terminal(Terminal::Done(Err(UpdateError::Stopped)));
        }
    }

    #[cfg(test)]
    fn notify(&self, event: Event) {
        let hook = self.hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(event);
        }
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
                state.current = None;
                match state.waiting.pop_front() {
                    Some(ticket) => Some(ticket),
                    None => {
                        state.busy = false;
                        None
                    }
                }
            };
            let Some(ticket) = next else {
                return;
            };
            if ticket.reply.send_terminal(Terminal::Lead(ticket.batch)) {
                return;
            }
        }
    }
}

impl Leader<'_> {
    fn drain(&self, mut ops: usize, mut bytes: usize) -> Vec<Ticket> {
        let mut state = self.0.lock();
        let count = state
            .waiting
            .iter()
            .take(MAX_BATCHES - 1)
            .take_while(|t| {
                ops += t.batch.len();
                bytes += t.batch.payload_bytes();
                ops <= MAX_OPS && bytes <= write_queue::GROUP_MAX_BYTES
            })
            .count();
        state.waiting.drain(..count).collect()
    }
}

impl Core {
    pub(super) fn write_batch_multi(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        self.check_writing()?;
        if batch.len() > MAX_OPS || batch.payload_bytes() > write_queue::GROUP_MAX_BYTES {
            return self.wide_alone(batch);
        }
        let mut state = self.wide.lock();
        if state.busy {
            drop(state);
            let (reply, slot) = wait_pair();
            let ticket = Ticket {
                batch: batch.clone(),
                reply,
            };
            state = self.wide.lock();
            self.check_writing()?;
            if state.busy {
                state.waiting.push_back(ticket);
                let help = state.current.clone();
                drop(state);
                #[cfg(test)]
                self.wide.notify(Event::Queued);
                if let Some((group, start)) = help.and_then(|(g, s)| Some((g.upgrade()?, s))) {
                    group.help(
                        start,
                        #[cfg(test)]
                        self,
                    );
                }
                loop {
                    match slot.recv().map_err(|()| UpdateError::ApplierPanicked)? {
                        Reply::Lead(owned) => return self.lead_wide(batch, Some(owned)),
                        Reply::Help(group, start) => {
                            if let Some(group) = group.upgrade() {
                                group.help(
                                    start,
                                    #[cfg(test)]
                                    self,
                                );
                            }
                        }
                        Reply::Done(result) => return result,
                        Reply::Retry => return self.wide_alone(batch),
                    }
                }
            }
            state.busy = true;
            drop(state);
            return self.lead_wide(batch, Some(ticket.batch));
        }
        state.busy = true;
        drop(state);
        self.lead_wide(batch, None)
    }

    fn lead_wide(&self, batch: &WriteBatch, owned: Option<WriteBatch>) -> Result<u64, UpdateError> {
        let leader = Leader(&self.wide);
        #[cfg(test)]
        self.wide.notify(Event::Leading);
        let tickets = leader.drain(batch.len(), batch.payload_bytes());
        if tickets.is_empty() && batch.len() < PARALLEL_OPS {
            let order = Order::new(&[batch], self.partitions.len());
            let Some(start) = self.apply_wide(&[batch], &order, None, false)? else {
                drop(leader);
                return self.wide_alone(batch);
            };
            return Ok(start + (batch.len() - 1) as u64);
        }
        let own = owned.unwrap_or_else(|| batch.clone());
        let group = Group::new(own, tickets, self.partitions.len());
        let batches = group.batches();
        match self.apply_wide(&batches, &group.order, Some(&group), false) {
            Ok(Some(start)) => Ok(start + (batch.len() - 1) as u64),
            Ok(None) | Err(_) => {
                for ticket in &group.tickets {
                    ticket.reply.send_terminal(Terminal::Retry);
                }
                drop(leader);
                self.wide_alone(batch)
            }
        }
    }

    fn wide_alone(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        let order = Order::new(&[batch], self.partitions.len());
        let start = self
            .apply_wide(&[batch], &order, None, true)?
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

    // Try bounds first. Revisit shared trees only when their combined
    // bound exceeds the remaining budget.
    fn check_room(
        &self,
        batches: &[&WriteBatch],
        guards: &mut [PartWriteGuard<'_>],
        est: usize,
        budget: usize,
    ) -> Result<(), (usize, bool)> {
        for exact in [false, true] {
            let mut local_full = false;
            let mut total = 0usize;
            for (&p, part) in self.parts.iter().zip(&mut *guards) {
                let mem = part.active.memory();
                let room = mem.budget.saturating_sub(mem.charged);
                let needed = self.needed(p, part, batches, if exact { 0 } else { room });
                local_full |= needed > room;
                total = total.saturating_add(needed);
            }
            if (est.saturating_add(total) <= budget || est == 0 && batches.len() == 1)
                && !local_full
            {
                return Ok(());
            }
            if exact || local_full {
                return Err((total, local_full));
            }
        }
        unreachable!()
    }

    fn needed(
        &self,
        p: usize,
        part: &mut PartState,
        batches: &[&WriteBatch],
        room: usize,
    ) -> usize {
        let base = self.buckets[p].charge;
        if !part.active.has_shared_storage() {
            return base;
        }
        let rows = self.rows(p);
        let bound = base.saturating_add(part.active.shared_write_bound(rows.len()));
        if bound <= room {
            return bound;
        }
        let mut cost = 0usize;
        let mut copy = 0;
        for row in rows {
            let (ks, key, val) = batches[usize::from(row.batch)].record(row.op);
            let (bytes, chunk) = part.active.write_charge(KeyPrefix::new(ks).key(key), val);
            cost = cost.saturating_add(bytes);
            copy = copy.max(chunk);
        }
        cost.saturating_add(copy)
    }

    fn insert<'a>(
        &self,
        p: usize,
        part: &mut PartState,
        start: u64,
        batch: impl Fn(usize) -> &'a WriteBatch,
    ) {
        let rows = self.rows(p);
        // A participant that unwinds between records leaves the sequence
        // of the last completed one in the partition.
        let applied = if part.last_seq < start {
            0
        } else {
            rows.partition_point(|row| start + row.offset as u64 <= part.last_seq)
        };
        for row in &rows[applied..] {
            let (ks, key, value) = batch(usize::from(row.batch)).record(row.op);
            let seq = start + row.offset as u64;
            part.active
                .write(KeyPrefix::new(ks).key(key), seq, value)
                .expect("preflight admitted every batch operation");
            part.accept(ks, key, value);
            part.last_seq = seq;
        }
    }
}

impl Core {
    // A coordinator never waits for admission with other callers queued.
    // None splits the group before reserving sequences. Each original caller
    // can then wait independently and receive its own admission error.
    fn apply_wide(
        &self,
        batches: &[&WriteBatch],
        order: &Order,
        group: Option<&Arc<Group>>,
        wait: bool,
    ) -> Result<Option<u64>, UpdateError> {
        let mut ceiling = None;
        let parts = &order.parts;
        loop {
            self.check_writing()?;
            let mut guards = self.write_partitions(parts);
            self.check_writing()?;
            let hold = if self.level0_full() {
                Some(Hold::Stop)
            } else {
                guards
                    .iter_mut()
                    .find_map(|part| self.pacing_due(part))
                    .map(Hold::Credit)
            };
            if let Some(hold) = hold {
                if !wait {
                    return Ok(None);
                }
                drop(guards);
                self.wait_for_progress(hold)?;
                continue;
            }
            if self.memory_limit.is_some()
                && batches.iter().any(|batch| {
                    !self.memory_admits(&guards, resources::WriteKind::for_batch(batch), ceiling)
                })
            {
                if !wait {
                    return Ok(None);
                }
                drop(guards);
                ceiling = Some(self.admit_unlocked(resources::WriteKind::for_batch(batches[0]))?);
                continue;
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
                self.wait_for_ingest_gate(guards)?;
                continue;
            }
            if batches.iter().any(|batch| batch.check_live().is_err()) {
                if !wait {
                    return Ok(None);
                }
                return Err(UpdateError::KeyspaceDropped);
            }
            let est = self.est_active_charged_multi(&guards);
            if let Err((total, local_full)) =
                order.check_room(batches, &mut guards, est, self.memtable_budget)
            {
                if !wait {
                    return Ok(None);
                }
                let seen = self.cohorts.current_epoch();
                let timing = guards.iter_mut().any(|p| p.active.has_shared_storage());
                drop(guards);
                self.rotate_all(Some(seen), total, local_full, timing);
                continue;
            }
            self.check_writing()?;
            let count = order.rows.len() as u64;
            let Ok(previous) =
                self.writes
                    .last_seq
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                        old.checked_add(count)
                    })
            else {
                drop(guards);
                if group.is_some() {
                    return Ok(None);
                }
                panic!("{SEQUENCES}");
            };
            shared_writes::note(Scope::Global, 1);
            let start = previous + 1;
            let mut outcome = Ok(());
            if let Some(group) = group.filter(|g| !g.jobs.is_empty()) {
                outcome = group.run(self, &mut guards, start);
            } else {
                for (&p, part) in parts.iter().zip(&mut guards) {
                    order.insert(p, part, start, |i| batches[i]);
                    #[cfg(test)]
                    if p == parts[0] {
                        let hook = self.after_multi_batch_partition.lock().unwrap().clone();
                        if let Some(hook) = hook {
                            hook();
                        }
                    }
                }
            }
            for (&p, guard) in parts.iter().zip(&mut guards) {
                self.note_active_charged(guard);
                self.chunks.ingested_in(p, order.buckets[p].payload);
                shared_writes::note(Scope::Partition, 1);
            }
            self.crossed_quiet_tail(est, self.est_active_charged_multi(&guards));
            drop(guards);
            if let Some(group) = group {
                let mut last = start - 1 + group.own.len() as u64;
                for t in &group.tickets {
                    last += t.batch.len() as u64;
                    t.reply.send_terminal(Terminal::Done(Ok(last)));
                }
            }
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
            return Ok(Some(start));
        }
    }
}

struct Group {
    own: WriteBatch,
    tickets: Vec<Ticket>,
    order: Order,
    next: AtomicUsize,
    jobs: Vec<Mutex<Option<PartState>>>,
}

impl Group {
    fn new(own: WriteBatch, tickets: Vec<Ticket>, partitions: usize) -> Arc<Self> {
        let batches: Vec<_> = std::iter::once(&own)
            .chain(tickets.iter().map(|t| &t.batch))
            .collect();
        let order = Order::new(&batches, partitions);
        let jobs = if order.rows.len() >= PARALLEL_OPS {
            (0..order.parts.len()).map(|_| Mutex::new(None)).collect()
        } else {
            Vec::new()
        };
        Arc::new(Self {
            own,
            tickets,
            order,
            jobs,
            next: AtomicUsize::new(0),
        })
    }

    fn batches(&self) -> Vec<&WriteBatch> {
        std::iter::once(&self.own)
            .chain(self.tickets.iter().map(|t| &t.batch))
            .collect()
    }

    fn batch(&self, index: usize) -> &WriteBatch {
        if index == 0 {
            &self.own
        } else {
            &self.tickets[index - 1].batch
        }
    }

    fn insert(&self, i: usize, part: &mut PartState, start: u64) {
        let p = self.order.parts[i];
        let rows = self.order.rows(p);
        if part.last_seq < start + rows.last().unwrap().offset as u64 {
            self.order.insert(p, part, start, |j| self.batch(j));
        }
    }

    fn next_job(&self) -> Option<usize> {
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
            if let Some(part) = slot.as_mut() {
                #[cfg(test)]
                core.wide.notify(Event::Claimed);
                self.insert(i, part, start);
                #[cfg(test)]
                core.wide.notify(Event::Inserted);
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
            *job.lock().unwrap() = guard.guard.0.take();
        }
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            core.wide.lock().current = Some((Arc::downgrade(self), start));
            for t in &self.tickets {
                shared_writes::note(Scope::Global, 1);
                t.reply.send_help(Arc::downgrade(self), start);
            }
            #[cfg(test)]
            core.wide.notify(Event::Published);
            while let Some(i) = self.next_job() {
                let mut slot = self.jobs[i].lock().unwrap();
                self.insert(i, slot.as_mut().unwrap(), start);
            }
        }));
        core.wide.lock().current = None;
        // Join only actual claims. Finish any jobs abandoned by an unwinding
        // participant before exposing the partition state again.
        for (i, (job, guard)) in self.jobs.iter().zip(guards).enumerate() {
            let mut slot = job.lock().unwrap_or_else(PoisonError::into_inner);
            let mut part = slot.take().unwrap();
            self.insert(i, &mut part, start);
            *guard.guard.0 = Some(part);
        }
        outcome
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
    Leading,
    Queued,
    Published,
    Claimed,
    Inserted,
}

#[cfg(test)]
type Hook = Arc<dyn Fn(Event) + Send + Sync>;

#[cfg(test)]
#[path = "wide_tests.rs"]
mod tests;
