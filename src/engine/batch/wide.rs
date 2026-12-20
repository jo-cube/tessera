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
pub(in crate::engine) const PARALLEL_OPS: usize = 32;
// Spin briefly while waiting off-lock for a short group to finish, then park.
const SPIN_BUDGET: Duration = Duration::from_micros(20);
const SPIN_POLLS: usize = 32;

const OUTCOME_PENDING: u8 = 0;
const OUTCOME_COMMITTED: u8 = 1;
const OUTCOME_ABORTED: u8 = 2;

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

enum Reply {
    Lead(WriteBatch),
    Help {
        group: Arc<Group>,
        start: u64,
        end: u64,
    },
    Retry(Option<WriteBatch>),
    Done(Result<u64, UpdateError>, Option<WriteBatch>),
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

fn spin_until(ready: impl Fn() -> bool) {
    if ready() {
        return;
    }
    let start = Instant::now();
    loop {
        for _ in 0..SPIN_POLLS {
            if ready() {
                return;
            }
            std::hint::spin_loop();
        }
        if start.elapsed() >= SPIN_BUDGET {
            return;
        }
    }
}

impl WaitSlot {
    fn recv(&self, queue: &Queue) -> Result<Reply, ()> {
        if !queue.skip_poll() {
            spin_until(|| self.ready.load(Ordering::Acquire));
        }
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
            s.reply = Some(Ok(reply));
            self.slot.ready.store(true, Ordering::Release);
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
            if s.reply.is_none() {
                s.reply = Some(Err(()));
                self.slot.ready.store(true, Ordering::Release);
                std::mem::replace(&mut s.parked, false)
            } else {
                false
            }
        };
        if parked {
            note_leader_wakes(1);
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

// A scheduling hint only. Any contended reader making progress clears it,
// even if other readers are still waiting. No lock or reply depends on it.
const NO_READER: u8 = 0;
const READER_WAITING: u8 = 1;
const BACK_OFF: u8 = 2;

#[repr(align(128))]
#[derive(Default)]
pub(in crate::engine) struct Queue {
    pub(in crate::engine) park: bool,
    reader: AtomicU8,
    state: Mutex<State>,
    spares: Arc<Mutex<Vec<WriteBatch>>>,
    #[cfg(test)]
    hook: Mutex<Option<Hook>>,
}

impl Queue {
    // A lent partition stays exclusively locked until the leader empties
    // its job slot. Under that slot's mutex an older record is still the
    // pre-group value, even if a later job will overwrite it. Never return
    // a group record (including a delete) or wait here for a busy job.
    // A miss is also conclusive for this active table. The writer holds
    // every partition guard while jobs are lent, and deletes leave tombstones.
    pub(in crate::engine) fn try_get(
        &self,
        partition: usize,
        live: &AtomicBool,
        key: Key<'_>,
        copy: &mut impl FnMut(Version<'_>) -> bool,
    ) -> Option<Option<bool>> {
        let (group, start) = {
            shared_writes::note(Scope::Global, 1);
            let state = self.state.try_lock().ok()?;
            let (group, start) = state.current.as_ref()?;
            (group.upgrade()?, *start)
        };
        let i = group.order.parts.binary_search(&partition).ok()?;
        let slot = group.jobs[i].try_lock().ok()?;
        if !live.load(Ordering::Acquire) {
            return None;
        }
        match slot.as_ref()?.active.get_in(key) {
            Some(version) if version.seq < start => Some(Some(copy(version))),
            Some(_) => None,
            None => Some(None),
        }
    }

    pub(in crate::engine) fn with_waiting_reader<T>(&self, acquire: impl FnOnce() -> T) -> T {
        self.reader.store(READER_WAITING, Ordering::Relaxed);
        let result = acquire();
        self.reader.store(NO_READER, Ordering::Relaxed);
        result
    }

    // Only back off if another wide write starts while a reader is blocked.
    fn before_group(&self) {
        if self.reader.load(Ordering::Relaxed) == READER_WAITING {
            let _ = self.reader.compare_exchange(
                READER_WAITING,
                BACK_OFF,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    fn skip_poll(&self) -> bool {
        self.park || self.reader.load(Ordering::Relaxed) == BACK_OFF
    }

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

    #[cfg(test)]
    pub(in crate::engine) fn notify(&self, event: Event) {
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
            if ticket.reply.send(Reply::Lead(ticket.batch)) {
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
                ops += t.batch.len();
                bytes += t.batch.payload_bytes();
                ops <= MAX_OPS && bytes <= max_bytes
            })
            .count();
        state.waiting.drain(..count).collect()
    }
}

impl Core {
    fn wide_group_max_bytes(&self) -> usize {
        if self.waves.is_some() {
            (self.memtable_budget / 16).clamp(write_queue::GROUP_MAX_BYTES, 4 << 20)
        } else {
            write_queue::GROUP_MAX_BYTES
        }
    }

    pub(super) fn write_batch_multi(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        self.check_writing()?;
        let max_bytes = self.wide_group_max_bytes();
        if batch.len() > MAX_OPS || batch.payload_bytes() > max_bytes {
            return self.wide_alone(batch);
        }
        let mut state = self.wide.lock();
        if state.busy {
            drop(state);
            let (reply, slot) = wait_pair();
            let ticket = Ticket {
                batch: copy_batch_for_queue(&self.wide.spares, batch),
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
                let received = slot.recv(&self.wide);
                recycle_slot(slot);
                return match received.map_err(|()| UpdateError::ApplierPanicked)? {
                    Reply::Lead(owned) => self.lead_wide(batch, Some(owned)),
                    Reply::Help { group, start, end } => {
                        group.help(
                            start,
                            #[cfg(test)]
                            self,
                        );
                        group.wait_committed(end, self.waves.is_none())
                    }
                    Reply::Done(result, recycled) => {
                        if let Some(recycled) = recycled {
                            recycle_batch(recycled);
                        }
                        result
                    }
                    Reply::Retry(recycled) => {
                        if let Some(recycled) = recycled {
                            recycle_batch(recycled);
                        }
                        self.wide_alone(batch)
                    }
                };
            }
            state.busy = true;
            drop(state);
            let Ticket {
                batch: owned,
                reply,
            } = ticket;
            drop(reply);
            recycle_slot(slot);
            return self.lead_wide(batch, Some(owned));
        }
        state.busy = true;
        drop(state);
        self.lead_wide(batch, None)
    }

    fn lead_wide(&self, batch: &WriteBatch, owned: Option<WriteBatch>) -> Result<u64, UpdateError> {
        let leader = Leader(&self.wide);
        #[cfg(test)]
        self.wide.notify(Event::Leading);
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
            let order = Order::new(&[batch], self.partitions.len());
            let Some(start) = self.apply_wide(&[batch], &order, None, false)? else {
                drop(leader);
                return self.wide_alone(batch);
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
                    let batches = group.batches();
                    if !matches!(
                        self.apply_wide(&batches, &group.order, Some(&group), false),
                        Ok(Some(_))
                    ) {
                        for ticket in &group.tickets {
                            ticket.reply.send(Reply::Retry(None));
                        }
                    }
                } else {
                    let batches: Vec<_> = follow.iter().map(|t| &t.batch).collect();
                    let order = Order::new(&batches, self.partitions.len());
                    match self.apply_wide(&batches, &order, None, false) {
                        Ok(Some(follow_start)) => {
                            let mut last = follow_start - 1;
                            for ticket in follow {
                                last += ticket.batch.len() as u64;
                                ticket.reply.send(Reply::Done(Ok(last), Some(ticket.batch)));
                            }
                        }
                        Ok(None) | Err(_) => {
                            for ticket in follow {
                                ticket.reply.send(Reply::Retry(Some(ticket.batch)));
                            }
                        }
                    }
                }
            }
            return Ok(start + (batch.len() - 1) as u64);
        }
        let own = owned.unwrap_or_else(|| copy_batch_for_queue(&self.wide.spares, batch));
        let group = Group::new(
            Some(own),
            tickets,
            self.partitions.len(),
            Arc::clone(&self.wide.spares),
        );
        #[cfg(test)]
        self.wide.notify(Event::Grouped);
        let batches = group.batches();
        match self.apply_wide(&batches, &group.order, Some(&group), false) {
            Ok(Some(start)) => Ok(start + (batch.len() - 1) as u64),
            Ok(None) | Err(_) => {
                for ticket in &group.tickets {
                    ticket.reply.send(Reply::Retry(None));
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
            self.wide.before_group();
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
            let helped = if let Some(group) = group.filter(|g| !g.jobs.is_empty()) {
                let guard = CommitGuard(group);
                outcome = group.run(self, &mut guards, start);
                // `run` returns only after every job is applied, so a later
                // unwind cannot fail helpers whose writes are in place.
                guard.commit();
                true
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
                false
            };
            for (&p, guard) in parts.iter().zip(&mut guards) {
                self.note_active_charged(guard);
                self.chunks.ingested_in(p, order.buckets[p].payload);
                shared_writes::note(Scope::Partition, 1);
            }
            self.crossed_quiet_tail(est, self.est_active_charged_multi(&guards));
            drop(guards);
            #[cfg(test)]
            if helped {
                self.wide.notify(Event::Applied);
            }
            if let Some(group) = group.filter(|_| !helped) {
                let mut last = start - 1 + group.own.as_ref().map_or(0, WriteBatch::len) as u64;
                for t in &group.tickets {
                    last += t.batch.len() as u64;
                    t.reply.send(Reply::Done(Ok(last), None));
                }
            }
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
            return Ok(Some(start));
        }
    }
}

struct CommitGuard<'a>(&'a Group);

impl CommitGuard<'_> {
    fn commit(self) {
        self.0.signal_outcome(OUTCOME_COMMITTED);
        std::mem::forget(self);
    }
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        self.0.signal_outcome(OUTCOME_ABORTED);
    }
}

struct Group {
    own: Option<WriteBatch>,
    tickets: Vec<Ticket>,
    spares: Arc<Mutex<Vec<WriteBatch>>>,
    order: Order,
    next: AtomicUsize,
    jobs: Vec<Mutex<Option<PartState>>>,
    outcome: AtomicU8,
    commit_state: Mutex<(u8, usize)>,
    commit_cv: Condvar,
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
        own: Option<WriteBatch>,
        tickets: Vec<Ticket>,
        partitions: usize,
        spares: Arc<Mutex<Vec<WriteBatch>>>,
    ) -> Arc<Self> {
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
            spares,
            order,
            jobs,
            next: AtomicUsize::new(0),
            outcome: AtomicU8::new(OUTCOME_PENDING),
            commit_state: Mutex::new((OUTCOME_PENDING, 0)),
            commit_cv: Condvar::new(),
        })
    }

    fn signal_outcome(&self, state: u8) {
        if self.tickets.is_empty() {
            return;
        }
        let wakes = {
            let mut g = self
                .commit_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if g.0 != OUTCOME_PENDING {
                return;
            }
            g.0 = state;
            self.outcome.store(state, Ordering::Release);
            g.1
        };
        if wakes > 0 {
            note_leader_wakes(wakes as u64);
            self.commit_cv.notify_all();
        }
    }

    fn wait_committed(&self, end: u64, poll: bool) -> Result<u64, UpdateError> {
        if poll {
            spin_until(|| self.outcome.load(Ordering::Acquire) != OUTCOME_PENDING);
        }
        let mut outcome = self.outcome.load(Ordering::Acquire);
        if outcome == OUTCOME_PENDING {
            let mut g = self
                .commit_state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            while g.0 == OUTCOME_PENDING {
                g.1 += 1;
                g = self
                    .commit_cv
                    .wait(g)
                    .unwrap_or_else(PoisonError::into_inner);
                g.1 -= 1;
            }
            outcome = g.0;
        }
        if outcome == OUTCOME_COMMITTED {
            Ok(end)
        } else {
            Err(UpdateError::ApplierPanicked)
        }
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
            let mut last = start - 1 + self.own.as_ref().map_or(0, WriteBatch::len) as u64;
            for t in &self.tickets {
                last += t.batch.len() as u64;
                shared_writes::note(Scope::Global, 1);
                t.reply.send(Reply::Help {
                    group: Arc::clone(self),
                    start,
                    end: last,
                });
            }
            #[cfg(test)]
            core.wide.notify(Event::Published);
            while let Some(i) = self.next_job() {
                let mut slot = self.jobs[i].lock().unwrap();
                self.insert(i, slot.as_mut().unwrap(), start);
                #[cfg(test)]
                {
                    drop(slot);
                    core.wide.notify(Event::Between);
                }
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
pub(in crate::engine) enum Event {
    ReadBlocked,
    Between,
    Leading,
    Queued,
    Published,
    Claimed,
    Inserted,
    Grouped,
    Applied,
}

#[cfg(test)]
type Hook = Arc<dyn Fn(Event) + Send + Sync>;

#[cfg(test)]
#[path = "wide_tests.rs"]
mod tests;
