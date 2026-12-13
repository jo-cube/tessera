//! Combining for multi-partition memtable writes. A caller keeps the locks
//! and lends independent partitions to other callers, never the guards.
use super::*;
use std::collections::VecDeque;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::mpsc::{self, SyncSender};

const MAX_OPS: usize = 2048;
const MAX_BATCHES: usize = 16;
// For small groups it costs more to wake another caller than to insert.
const PARALLEL_OPS: usize = 64;

enum Reply {
    Requeue,
    Help(Weak<Group>, u64),
    Retry,
    Done(Result<u64, UpdateError>),
}

struct Ticket {
    batch: WriteBatch,
    reply: SyncSender<Reply>,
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
            let _ = ticket.reply.send(Reply::Done(Err(UpdateError::Stopped)));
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

// Dropping the last sender fails a drained request on unwind. Release
// undrained callers to compete again. No sleeping caller owns the queue.
struct Leader<'a>(&'a Queue);

impl Drop for Leader<'_> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.current = None;
        state.busy = false;
        let pending = std::mem::take(&mut state.waiting);
        drop(state);
        for ticket in pending {
            let _ = ticket.reply.send(Reply::Requeue);
        }
    }
}

impl Leader<'_> {
    fn drain(&self) -> Vec<Ticket> {
        let mut state = self.0.lock();
        let mut ops = 0;
        let mut bytes = 0;
        let count = state
            .waiting
            .iter()
            .take(MAX_BATCHES)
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
        'submit: loop {
            let mut state = self.wide.lock();
            if state.busy {
                drop(state);
                // At most one invitation and one result. No sender ever has to
                // wait for a follower, including during shutdown and unwind.
                let (reply, rx) = mpsc::sync_channel(2);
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
                        match rx.recv().map_err(|_| UpdateError::ApplierPanicked)? {
                            Reply::Requeue => continue 'submit,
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
            }
            state.busy = true;
            drop(state);
            return self.lead_wide(batch);
        }
    }

    fn lead_wide(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        let leader = Leader(&self.wide);
        #[cfg(test)]
        self.wide.notify(Event::Leading);
        let start = if batch.len() >= PARALLEL_OPS {
            let group = Group::new(Some(batch.clone()), Vec::new(), self.partitions.len());
            let batches = group.batches();
            let Some(start) = self.apply_wide(&batches, &group.order, Some(&group), false)? else {
                drop(leader);
                return self.wide_alone(batch);
            };
            start
        } else {
            let order = Order::new(&[batch], self.partitions.len());
            let Some(start) = self.apply_wide(&[batch], &order, None, false)? else {
                drop(leader);
                return self.wide_alone(batch);
            };
            start
        };
        // Retain the warm trees for a bounded number of groups. Release
        // partition locks and reply between groups so readers can proceed.
        for _ in 0..8 {
            let tickets = leader.drain();
            if tickets.is_empty() {
                break;
            }
            let group = Group::new(None, tickets, self.partitions.len());
            let batches = group.batches();
            if !matches!(
                self.apply_wide(&batches, &group.order, Some(&group), false),
                Ok(Some(_))
            ) {
                for ticket in &group.tickets {
                    let _ = ticket.reply.send(Reply::Retry);
                }
                break;
            }
        }
        Ok(start + (batch.len() - 1) as u64)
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
            for batch in batches {
                batch.check_live()?;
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
                let mut last = start - 1;
                if let Some(own) = &group.own {
                    last += own.len() as u64;
                }
                for t in &group.tickets {
                    last += t.batch.len() as u64;
                    let _ = t.reply.send(Reply::Done(Ok(last)));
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
    own: Option<WriteBatch>,
    tickets: Vec<Ticket>,
    order: Order,
    next: AtomicUsize,
    jobs: Vec<Mutex<Option<PartState>>>,
}

impl Group {
    fn new(own: Option<WriteBatch>, tickets: Vec<Ticket>, partitions: usize) -> Arc<Self> {
        let batches: Vec<_> = own.iter().chain(tickets.iter().map(|t| &t.batch)).collect();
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
                let _ = t.reply.send(Reply::Help(Arc::downgrade(self), start));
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
