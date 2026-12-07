//! Write-group combining for concurrent memtable updates and small batches.
//!
//! An uncontended writer takes the direct path with one atomic compare-and-swap
//! and copies nothing. When writers overlap, one leader claims combining
//! ownership atomically, holds the exclusive state lock once, drains up to
//! [`GROUP_MAX_REQUESTS`] requests (capped at [`GROUP_MAX_BYTES`] of payload)
//! across cache-line-isolated thread shards, applies them in order, releases
//! the state lock, wakes its followers and hands leadership to a waiting writer
//! if one remains.

use super::*;
use std::collections::VecDeque;
use std::sync::Condvar;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Maximum requests applied in one combined group (leader plus followers).
/// Bounds exclusive state-lock hold time for waiting readers and tail latency
/// for queued followers while combining typical concurrent writer counts in
/// one lock acquisition.
pub(super) const GROUP_MAX_REQUESTS: usize = 64;

/// Maximum key and value payload bytes in one combined group, and the largest
/// single request eligible for combining. Keeps transient queued copies far
/// below one memtable budget.
pub(super) const GROUP_MAX_BYTES: usize = 1 << 20;

/// Longest time a follower spins in user space before parking on its condvar.
/// About one kernel park-and-wake round trip, so spinning never burns much
/// more than parking would cost. A small in-memory insert takes well under a
/// microsecond, so a group of a few dozen small requests finishes within the
/// bound and its followers skip the kernel. Longer waits (large batches,
/// flushes, level-0 backpressure) park after spinning at most this long.
/// Bounding by elapsed time keeps the bound independent of the cost of one
/// spin hint, and a follower descheduled while spinning parks as soon as it
/// runs again instead of competing with the leader for a core.
const FOLLOWER_SPIN_TIME: Duration = Duration::from_micros(20);

/// Spin hints between clock reads while a follower spins.
const FOLLOWER_SPIN_CHECK_EVERY: u32 = 32;

/// Number of cache-line-isolated submission shards so concurrent writers do
/// not contend on a single queue mutex across CPU clusters.
const SHARDS: usize = 16;

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
}

fn thread_shard() -> usize {
    THREAD_SHARD.with(|&shard| shard)
}

/// Number of group-size histogram buckets: exact counts for sizes 1..=8,
/// then 9..=16 and 17+.
#[cfg(any(test, feature = "diagnostics"))]
pub(super) const GROUP_SIZE_BUCKETS: usize = 10;

/// Bit 0 of `WriteCombiner::mode`: a leader owns combining.
const COMBINING: usize = 1 << 0;
/// Bit 1 of `WriteCombiner::mode`: the combiner is closed.
const CLOSED: usize = 1 << 1;
/// Higher bits of `WriteCombiner::mode`: active direct-path writers (0 or 1).
const DIRECT_STEP: usize = 1 << 2;

#[cfg(any(test, feature = "diagnostics"))]
pub(super) fn group_size_bucket(size: usize) -> usize {
    match size {
        0 | 1 => 0,
        2..=8 => size - 1,
        9..=16 => 8,
        _ => 9,
    }
}

/// 128-byte aligned to avoid false sharing on 64-byte and 128-byte cache lines.
#[repr(align(128))]
#[derive(Default)]
struct Shard {
    entries: Mutex<VecDeque<Entry>>,
}

/// Coordinates fast-path direct writes and contended leader/follower groups.
pub(super) struct WriteCombiner {
    mode: AtomicUsize,
    pending_mask: AtomicU32,
    drain_cursor: AtomicUsize,
    shards: Box<[Shard; SHARDS]>,
    #[cfg(test)]
    before_abort_release: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Default for WriteCombiner {
    fn default() -> Self {
        Self {
            mode: AtomicUsize::new(0),
            pending_mask: AtomicU32::new(0),
            drain_cursor: AtomicUsize::new(0),
            shards: Box::new(std::array::from_fn(|_| Shard::default())),
            #[cfg(test)]
            before_abort_release: Mutex::new(None),
        }
    }
}

struct Entry {
    request: Request,
    slot: Arc<Slot>,
}

struct Slot {
    done: AtomicBool,
    state: Mutex<SlotInner>,
    ready: Condvar,
}

struct SlotInner {
    outcome: SlotState,
    parked: bool,
}

enum SlotState {
    Waiting,
    Done(Result<u64, UpdateError>),
    Leader(Request),
}

enum SlotOutcome {
    Done(Result<u64, UpdateError>),
    Leader(Request),
}

impl Slot {
    fn new() -> Self {
        Self {
            done: AtomicBool::new(false),
            state: Mutex::new(SlotInner {
                outcome: SlotState::Waiting,
                parked: false,
            }),
            ready: Condvar::new(),
        }
    }

    fn wait(&self) -> SlotOutcome {
        let start = Instant::now();
        loop {
            for _ in 0..FOLLOWER_SPIN_CHECK_EVERY {
                if self.done.load(Ordering::Acquire) {
                    return self.take_finished();
                }
                std::hint::spin_loop();
            }
            if start.elapsed() >= FOLLOWER_SPIN_TIME {
                break;
            }
        }
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            match std::mem::replace(&mut inner.outcome, SlotState::Waiting) {
                SlotState::Waiting => {
                    inner.parked = true;
                    inner = self
                        .ready
                        .wait(inner)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                SlotState::Done(result) => return SlotOutcome::Done(result),
                SlotState::Leader(request) => return SlotOutcome::Leader(request),
            }
        }
    }

    fn take_finished(&self) -> SlotOutcome {
        let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        match std::mem::replace(&mut inner.outcome, SlotState::Waiting) {
            SlotState::Done(result) => SlotOutcome::Done(result),
            SlotState::Leader(request) => SlotOutcome::Leader(request),
            SlotState::Waiting => unreachable!("done is set only after writing outcome"),
        }
    }

    fn finish(&self, outcome: SlotState) {
        let parked = {
            let mut inner = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            inner.outcome = outcome;
            self.done.store(true, Ordering::Release);
            inner.parked
        };
        if parked {
            self.ready.notify_one();
        }
    }

    fn complete(&self, result: Result<u64, UpdateError>) {
        self.finish(SlotState::Done(result));
    }

    fn promote(&self, request: Request) {
        self.finish(SlotState::Leader(request));
    }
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
    fn write_kind(&self) -> resources::WriteKind<'a> {
        match *self {
            Self::Single {
                keyspace, value, ..
            } => resources::WriteKind::for_single(keyspace, value),
            Self::Batch { batch, .. } => resources::WriteKind::for_batch(batch),
        }
    }

    fn payload_bytes(&self) -> usize {
        match *self {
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

    /// Whether an ingest's gate in `part` holds back any of this request's
    /// writes.
    fn gated(&self, part: &PartState) -> bool {
        match *self {
            Self::Single { keyspace, key, .. } => part.gated(keyspace, key),
            Self::Batch { batch, .. } => part.gated_batch(batch),
        }
    }

    fn wave_info(&self) -> (bool, usize, u64) {
        match *self {
            Self::Single { keyspace, live, .. } => (
                live.load(Ordering::Acquire),
                KeyPrefix::new(keyspace).as_bytes().len() + self.payload_bytes() + ENTRY_OVERHEAD,
                1,
            ),
            Self::Batch { batch, charge } => {
                (batch.check_live().is_ok(), charge, batch.len() as u64)
            }
        }
    }
}

enum LeaderRequest<'a> {
    Borrowed(OpRef<'a>),
    Owned(Request),
}

impl LeaderRequest<'_> {
    fn as_op(&self) -> OpRef<'_> {
        match self {
            Self::Borrowed(op) => match *op {
                OpRef::Single {
                    keyspace,
                    live,
                    key,
                    value,
                } => OpRef::Single {
                    keyspace,
                    live,
                    key,
                    value,
                },
                OpRef::Batch { batch, charge } => OpRef::Batch { batch, charge },
            },
            Self::Owned(req) => req.as_op(),
        }
    }
}

struct DirectGuard<'a> {
    combiner: &'a WriteCombiner,
}

impl Drop for DirectGuard<'_> {
    fn drop(&mut self) {
        self.combiner.mode.fetch_sub(DIRECT_STEP, Ordering::Release);
    }
}

/// Ensures every follower taken by a leader and every follower waiting in the
/// shards wakes with an error if the leader unwinds.
struct LeaderGuard<'a> {
    combiner: &'a WriteCombiner,
    pending: VecDeque<Entry>,
    current: Option<Arc<Slot>>,
    completed: Vec<(Arc<Slot>, Result<u64, UpdateError>)>,
    active: bool,
}

impl<'a> LeaderGuard<'a> {
    fn new(combiner: &'a WriteCombiner) -> Self {
        Self {
            combiner,
            pending: VecDeque::new(),
            current: None,
            completed: Vec::new(),
            active: true,
        }
    }

    fn finish(&mut self) {
        for (slot, result) in self.completed.drain(..) {
            slot.complete(result);
        }
        self.combiner.handoff_or_release();
        self.active = false;
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        for (slot, result) in self.completed.drain(..) {
            slot.complete(result);
        }
        if let Some(slot) = self.current.take() {
            slot.complete(Err(UpdateError::LeaderPanicked));
        }
        for entry in self.pending.drain(..) {
            entry.slot.complete(Err(UpdateError::LeaderPanicked));
        }
        self.combiner.abort_leader();
    }
}

impl WriteCombiner {
    fn try_enter_direct(&self) -> Option<DirectGuard<'_>> {
        if self
            .mode
            .compare_exchange(0, DIRECT_STEP, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            // Entering, and leaving when the guard drops.
            shared_writes::note(Scope::Partition, 2);
            Some(DirectGuard { combiner: self })
        } else {
            None
        }
    }

    fn try_claim_leader(&self) -> Result<bool, UpdateError> {
        let mut current = self.mode.load(Ordering::Acquire);
        loop {
            if (current & CLOSED) != 0 {
                return Err(UpdateError::Stopped);
            }
            if (current & COMBINING) != 0 {
                return Ok(false);
            }
            match self.mode.compare_exchange_weak(
                current,
                current | COMBINING,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    shared_writes::note(Scope::Partition, 1);
                    return Ok(true);
                }
                Err(observed) => current = observed,
            }
        }
    }

    #[cfg(test)]
    fn is_combining(&self) -> bool {
        (self.mode.load(Ordering::Acquire) & COMBINING) != 0
    }

    fn is_closed(&self) -> bool {
        (self.mode.load(Ordering::Acquire) & CLOSED) != 0
    }

    fn lock_shard(&self, index: usize) -> MutexGuard<'_, VecDeque<Entry>> {
        shared_writes::note(Scope::Partition, 1);
        self.shards[index]
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn drain_shards(
        &self,
        requests: &mut usize,
        bytes: &mut usize,
        out: &mut VecDeque<Entry>,
    ) -> usize {
        let mask = self.pending_mask.load(Ordering::Acquire);
        if mask == 0 || *requests >= GROUP_MAX_REQUESTS {
            return 0;
        }
        let start = self.drain_cursor.fetch_add(1, Ordering::Relaxed) % SHARDS;
        let mut drained = 0usize;
        for offset in 0..SHARDS {
            if *requests >= GROUP_MAX_REQUESTS {
                break;
            }
            let idx = (start + offset) % SHARDS;
            let bit = 1u32 << idx;
            if (mask & bit) == 0 {
                continue;
            }
            let mut entries = self.lock_shard(idx);
            while *requests < GROUP_MAX_REQUESTS {
                let Some(front) = entries.front() else {
                    break;
                };
                let next_bytes = front.request.payload_bytes();
                if bytes.saturating_add(next_bytes) > GROUP_MAX_BYTES {
                    break;
                }
                *bytes += next_bytes;
                *requests += 1;
                drained += 1;
                out.push_back(entries.pop_front().unwrap());
            }
            if entries.is_empty() {
                self.pending_mask.fetch_and(!bit, Ordering::Release);
            }
        }
        drained
    }

    fn pop_one(&self) -> Option<Entry> {
        let mut mask = self.pending_mask.load(Ordering::Acquire);
        while mask != 0 {
            let start = self.drain_cursor.fetch_add(1, Ordering::Relaxed) % SHARDS;
            for offset in 0..SHARDS {
                let idx = (start + offset) % SHARDS;
                let bit = 1u32 << idx;
                if (mask & bit) == 0 {
                    continue;
                }
                let mut entries = self.lock_shard(idx);
                if let Some(entry) = entries.pop_front() {
                    if entries.is_empty() {
                        self.pending_mask.fetch_and(!bit, Ordering::Release);
                    }
                    return Some(entry);
                }
                self.pending_mask.fetch_and(!bit, Ordering::Release);
            }
            mask = self.pending_mask.load(Ordering::Acquire);
        }
        None
    }

    fn handoff_or_release(&self) {
        loop {
            if let Some(entry) = self.pop_one() {
                entry.slot.promote(entry.request);
                return;
            }
            self.mode.fetch_and(!COMBINING, Ordering::SeqCst);
            shared_writes::note(Scope::Partition, 1);
            if self.pending_mask.load(Ordering::SeqCst) == 0 {
                return;
            }
            match self.try_claim_leader() {
                Ok(true) => continue,
                Ok(false) | Err(_) => return,
            }
        }
    }

    /// Drains and fails every queued follower before releasing or handing off
    /// `COMBINING`, so an unwinding leader cannot steal a successor group's
    /// followers and late arrivals are promoted rather than stranded.
    fn abort_leader(&self) {
        let mut waiting = Vec::new();
        for idx in 0..SHARDS {
            let mut entries = self.lock_shard(idx);
            waiting.extend(entries.drain(..));
            self.pending_mask
                .fetch_and(!(1u32 << idx), Ordering::Release);
        }
        for entry in waiting {
            entry.slot.complete(Err(UpdateError::LeaderPanicked));
        }
        #[cfg(test)]
        {
            let hook = self
                .before_abort_release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.handoff_or_release();
    }

    /// Marks the combiner closed and wakes waiting followers with `Stopped`.
    pub(super) fn close(&self) {
        self.mode.fetch_or(CLOSED, Ordering::SeqCst);
        let mut waiting = Vec::new();
        for idx in 0..SHARDS {
            let mut entries = self.lock_shard(idx);
            waiting.extend(entries.drain(..));
            self.pending_mask
                .fetch_and(!(1u32 << idx), Ordering::Release);
        }
        for entry in waiting {
            entry.slot.complete(Err(UpdateError::Stopped));
        }
    }

    #[cfg(test)]
    pub(super) fn queued_len(&self) -> usize {
        (0..SHARDS).map(|idx| self.lock_shard(idx).len()).sum()
    }

    #[cfg(test)]
    pub(super) fn all_queued_published(&self, expected: usize) -> bool {
        let mut total = 0usize;
        let mut non_empty_mask = 0u32;
        for idx in 0..SHARDS {
            let len = self.lock_shard(idx).len();
            if len > 0 {
                total += len;
                non_empty_mask |= 1u32 << idx;
            }
        }
        total >= expected
            && (self.pending_mask.load(Ordering::SeqCst) & non_empty_mask) == non_empty_mask
    }
}

impl Core {
    pub(super) fn combine_single(
        &self,
        p: usize,
        keyspace: u32,
        live: &Arc<AtomicBool>,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<u64, UpdateError> {
        let payload = key.len()
            + match value {
                Value::Bytes(bytes) => bytes.len(),
                Value::Tombstone => 0,
            };
        if payload > GROUP_MAX_BYTES {
            return self.update_direct(p, keyspace, live, key, value);
        }
        if let Some(_direct) = self.partition_at(p).combiner.try_enter_direct() {
            return self.update_direct(p, keyspace, live, key, value);
        }
        self.submit_contended(
            p,
            LeaderRequest::Borrowed(OpRef::Single {
                keyspace,
                live,
                key,
                value,
            }),
            || Request::single(keyspace, live, key, value),
        )
    }

    pub(super) fn combine_batch(
        &self,
        p: usize,
        batch: &WriteBatch,
        charge: usize,
    ) -> Result<u64, UpdateError> {
        if charge >= self.bulk_ingest_min || batch.payload_bytes() > GROUP_MAX_BYTES {
            return self.write_batch_direct(p, batch, charge);
        }
        if let Some(_direct) = self.partition_at(p).combiner.try_enter_direct() {
            return self.write_batch_direct(p, batch, charge);
        }
        self.submit_contended(
            p,
            LeaderRequest::Borrowed(OpRef::Batch { batch, charge }),
            || Request::Batch {
                batch: batch.clone(),
                charge,
            },
        )
    }

    fn submit_contended(
        &self,
        p: usize,
        borrowed: LeaderRequest<'_>,
        to_owned: impl FnOnce() -> Request,
    ) -> Result<u64, UpdateError> {
        let combiner = &self.partition_at(p).combiner;
        if combiner.try_claim_leader()? {
            return self.run_leader(p, borrowed);
        }
        let request = to_owned();
        let slot = Arc::new(Slot::new());
        let idx = thread_shard();
        let bit = 1u32 << idx;
        {
            let mut entries = combiner.lock_shard(idx);
            if combiner.is_closed() {
                return Err(UpdateError::Stopped);
            }
            entries.push_back(Entry {
                request,
                slot: Arc::clone(&slot),
            });
        }
        // Pairs with `handoff_or_release`'s SeqCst clear of COMBINING and load
        // of `pending_mask` so no enqueued entry is stranded without a leader.
        combiner.pending_mask.fetch_or(bit, Ordering::SeqCst);
        shared_writes::note(Scope::Partition, 1);
        if (combiner.mode.load(Ordering::SeqCst) & COMBINING) == 0
            && matches!(combiner.try_claim_leader(), Ok(true))
        {
            combiner.handoff_or_release();
        }
        match slot.wait() {
            SlotOutcome::Done(result) => result,
            SlotOutcome::Leader(request) => self.run_leader(p, LeaderRequest::Owned(request)),
        }
    }

    fn run_leader(&self, p: usize, first: LeaderRequest<'_>) -> Result<u64, UpdateError> {
        let combiner = &self.partition_at(p).combiner;
        let mut guard = LeaderGuard::new(combiner);
        if combiner.is_closed() {
            guard.finish();
            return Err(UpdateError::Stopped);
        }
        #[cfg(test)]
        {
            let hook = self.before_combine.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let part = match self.admit_at(self.write_partition_at(p), p, first.as_op().write_kind()) {
            Ok(part) => part,
            Err(error) => {
                guard.finish();
                return Err(error);
            }
        };
        let mut group_requests = 1usize;
        let mut group_bytes = first.as_op().payload_bytes();
        combiner.drain_shards(&mut group_requests, &mut group_bytes, &mut guard.pending);

        let (leader_result, mut part_opt) = self.apply_wave(p, part, Some(first), &mut guard);
        let leader_result = leader_result.expect("leader request produces a result");
        let mut abort_error = match (&leader_result, &part_opt) {
            (Err(error), None) => Some(error.clone()),
            _ => None,
        };

        loop {
            if let Some(part) = part_opt.take() {
                part_opt = self.apply_wave(p, part, None, &mut guard).1;
            }
            while let Some(entry) = guard.pending.pop_front() {
                let op = entry.request.as_op();
                let kind = op.write_kind();
                let mut part = match part_opt.take() {
                    Some(part) => part,
                    None => {
                        let error = abort_error
                            .clone()
                            .expect("missing partition lock only after an admission failure");
                        if matches!(error, UpdateError::MemoryLimit { .. }) && kind.is_delete() {
                            match self.admit_at(self.write_partition_at(p), p, kind) {
                                Ok(admitted) => admitted,
                                Err(err) => {
                                    guard.completed.push((entry.slot, Err(err)));
                                    continue;
                                }
                            }
                        } else {
                            guard.completed.push((entry.slot, Err(error)));
                            continue;
                        }
                    }
                };
                guard.current = Some(entry.slot);
                match self.admit_at(part, p, kind) {
                    Ok(admitted) => part = admitted,
                    Err(error) => {
                        abort_error = Some(error.clone());
                        let slot = guard.current.take().unwrap();
                        guard.completed.push((slot, Err(error)));
                        continue;
                    }
                }
                let (result, next_part) = self.apply_op(p, part, entry.request.as_op());
                if next_part.is_none()
                    && let Err(error) = &result
                {
                    abort_error = Some(error.clone());
                }
                part_opt = next_part;
                let slot = guard.current.take().unwrap();
                guard.completed.push((slot, result));
            }
            if part_opt.is_none()
                || combiner.drain_shards(&mut group_requests, &mut group_bytes, &mut guard.pending)
                    == 0
            {
                break;
            }
        }
        drop(part_opt);
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources.record_write_group(group_requests);
        guard.finish();
        leader_result
    }

    /// Allocates one global sequence range for the leader (if present) and all
    /// queued followers that fit in the active table without rotation. The
    /// wave stops before a request an ingest's gate holds back; that request
    /// waits in [`Self::apply_op`], before taking its sequence numbers.
    fn apply_wave<'s>(
        &'s self,
        p: usize,
        mut part: PartWriteGuard<'s>,
        first: Option<LeaderRequest<'_>>,
        guard: &mut LeaderGuard<'_>,
    ) -> (Option<Result<u64, UpdateError>>, Option<PartWriteGuard<'s>>) {
        let mem = part.active.memory();
        let est = self.est_active_charged(&part);
        let local_remaining = mem.budget.saturating_sub(mem.charged);
        let mut remaining = if est > mem.charged {
            local_remaining.min(self.memtable_budget.saturating_sub(est))
        } else {
            local_remaining
        };
        let fast = self.memory_limit.is_none()
            && !self.level0_paced()
            && !part.active.has_shared_storage();
        let gated = !part.ingest_gates.is_empty();
        let mut total_ops = 0u64;
        if let Some(req) = &first {
            let (live, need, ops) = req.as_op().wave_info();
            if !fast || !live || need > remaining || gated && req.as_op().gated(&part) {
                let (res, next) = self.apply_op(p, part, req.as_op());
                return (Some(res), next);
            }
            remaining -= need;
            total_ops = ops;
        } else if !fast || guard.pending.is_empty() {
            return (None, Some(part));
        }
        let mut fit = 0usize;
        for entry in &guard.pending {
            let (live, need, ops) = entry.request.as_op().wave_info();
            if !live || need > remaining || gated && entry.request.as_op().gated(&part) {
                break;
            }
            remaining -= need;
            total_ops += ops;
            fit += 1;
        }
        if total_ops == 0 {
            return (None, Some(part));
        }
        let was_below = est < self.quiet_tail_min();
        let mut next_seq = self.alloc_seqs(total_ops);
        let leader =
            first.map(|req| Ok(self.write_preallocated(p, &mut part, req.as_op(), &mut next_seq)));
        for _ in 0..fit {
            let entry = guard.pending.pop_front().unwrap();
            let end = self.write_preallocated(p, &mut part, entry.request.as_op(), &mut next_seq);
            guard.completed.push((entry.slot, Ok(end)));
        }
        let after = self.note_active_charged(&mut part);
        if was_below && after >= self.quiet_tail_min() {
            self.arm_quiet_tail();
        }
        (leader, Some(part))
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
                *next_seq += 1;
                part.active
                    .write(KeyPrefix::new(keyspace).key(key), seq, value)
                    .expect("preflight admitted combiner write");
                part.accept(keyspace, key, value);
                part.last_seq = seq;
                self.chunks.ingested_in(p, op.payload_bytes());
                shared_writes::note(Scope::Partition, 1);
                seq
            }
            OpRef::Batch { batch, .. } => {
                let start = *next_seq;
                *next_seq += batch.len() as u64;
                self.write_batch_into(p, part, batch, start)
            }
        }
    }

    fn apply_op<'s>(
        &'s self,
        p: usize,
        part: PartWriteGuard<'s>,
        op: OpRef<'_>,
    ) -> (Result<u64, UpdateError>, Option<PartWriteGuard<'s>>) {
        match op {
            OpRef::Single {
                keyspace,
                live,
                key,
                value,
            } => self.apply_single(p, part, keyspace, live, key, value),
            OpRef::Batch { batch, charge } => self.apply_batch(p, part, batch, charge),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::sync::mpsc;
    use std::time::Duration;

    /// One partition, so every key meets the one combiner these tests watch.
    fn manual() -> Options {
        Options {
            background_compaction: None,
            partitions: Some(1),
            ..Options::default()
        }
    }

    fn wait_for_queued(core: &Core, expected: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !core.partition().combiner.all_queued_published(expected) {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for {expected} queued followers (saw {})",
                core.partition().combiner.queued_len()
            );
            std::thread::yield_now();
        }
    }

    fn wait_for_combining(core: &Core) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !core.partition().combiner.is_combining() {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for leader to enter combiner"
            );
            std::thread::yield_now();
        }
    }

    fn pause_leader(core: &Core) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        *core.before_combine.lock().unwrap() = Some(Arc::new(move || {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .expect("leader release");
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
            let (entered_rx, release_tx) = pause_leader(&engine.core);
            let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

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
                        wait_for_combining(&engine.core);
                    } else {
                        wait_for_queued(&engine.core, w);
                    }
                }

                drop(direct);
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

        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| live.put(b"k1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

            let t2 = scope.spawn(|| doomed.put(b"k2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| live.put(b"k3", b"v3"));
            wait_for_queued(&engine.core, 2);

            drop(direct);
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

    /// A group whose follower writes a key an ingest's gate holds waits from
    /// that follower on: every writer returns after the batch publishes,
    /// the leader's earlier write precedes the batch and the rest follow it.
    #[test]
    fn a_group_holding_a_gated_key_waits_and_orders_around_the_batch() {
        let engine = Engine::in_memory(manual()).unwrap();
        engine.ks().put(b"k", b"old").unwrap();
        let writers = Arc::new(Mutex::new(Vec::new()));
        let finished_early = Arc::new(AtomicBool::new(true));
        let drains = AtomicUsize::new(0);
        let (hook_engine, hook_writers, hook_finished) = (
            engine.clone(),
            Arc::clone(&writers),
            Arc::clone(&finished_early),
        );
        *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            let engine = &hook_engine;
            match drains.fetch_add(1, Ordering::SeqCst) {
                // Rewriting a batch key after the first drain closes the gate.
                0 => engine.ks().put(b"k", b"again").unwrap(),
                1 => {
                    let (entered_rx, release_tx) = pause_leader(&engine.core);
                    let direct = engine.core.partition().combiner.try_enter_direct().unwrap();
                    let spawn = |key: &'static [u8]| {
                        let engine = engine.clone();
                        std::thread::spawn(move || engine.ks().put_seq(key, b"group").unwrap())
                    };
                    let leader = spawn(b"u1");
                    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    wait_for_combining(&engine.core);
                    let gated = spawn(b"k");
                    wait_for_queued(&engine.core, 1);
                    let follower = spawn(b"u2");
                    wait_for_queued(&engine.core, 2);
                    let waits = engine.core.ingest_gate_waits.load(Ordering::SeqCst);
                    drop(direct);
                    release_tx.send(()).unwrap();
                    crate::test_support::wait_until(|| {
                        engine.core.ingest_gate_waits.load(Ordering::SeqCst) > waits
                    });
                    hook_finished.store(
                        leader.is_finished() || gated.is_finished() || follower.is_finished(),
                        Ordering::SeqCst,
                    );
                    hook_writers
                        .lock()
                        .unwrap()
                        .extend([leader, gated, follower]);
                }
                _ => {}
            }
        }));
        let mut batch = WriteBatch::new();
        batch.put(&engine.ks(), b"k", b"batch");
        let seq = engine.ingest_sorted(&batch).unwrap();
        let hook = engine.core.after_ingest_drain.lock().unwrap().take();
        drop(hook);
        assert!(!finished_early.load(Ordering::SeqCst));
        let seqs: Vec<u64> = std::mem::take(&mut *writers.lock().unwrap())
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect();
        assert_eq!(seqs.len(), 3);
        assert!(seqs[0] < seq, "leader {} vs batch {seq}", seqs[0]);
        assert!(
            seq < seqs[1] && seqs[1] < seqs[2],
            "{seqs:?} vs batch {seq}"
        );
        assert_eq!(
            engine.ks().get(b"k").unwrap().as_deref(),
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

        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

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
            wait_for_combining(core);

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

            drop(direct);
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
            "mid-group Refusal::Full must rotate the active memtable"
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
    fn memory_limit_refusal_reaches_the_right_writers() {
        // Start with one settled uncompressed run. Set `memory_limit` just above
        // its accounted size so Writer 1 is admitted and writes live data that
        // stays above the limit even after flush and compaction, causing Writers
        // 2 and 3 in the same combined group to receive MemoryLimit.
        let mut core = Core::new(&Options {
            memtable_size: 64 << 10,
            target_run_len: 32 << 10,
            compression: Compression::Uncompressed,
            ..manual()
        });
        core.put(b"seed", &[1u8; 4096]).unwrap();
        core.begin_flush().unwrap().build().publish();
        let policy = CompactionPolicy {
            max_overlap: 1,
            ..core.policy
        };
        while core
            .compact(policy, &mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
        core.chunks.trim();
        let base_used = core.stats().used;
        let limit = base_used + 4096;
        core.memory_limit = Some(limit);
        core.policy = CompactionPolicy::for_memory(Some(limit));
        core.configure_ledger();
        let engine = Engine::start(core, &manual(), None, None).unwrap();
        let ks = engine.ks();
        let live_payload = vec![2u8; 8192];

        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let (ks, live_payload) = (&ks, &live_payload);
            let t1 = scope.spawn(move || ks.put(b"admitted", live_payload));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

            let t2 = scope.spawn(move || ks.put(b"refused-1", b"v"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(move || ks.put(b"refused-2", b"v"));
            wait_for_queued(&engine.core, 2);

            drop(direct);
            release_tx.send(()).unwrap();
            (t1.join().unwrap(), t2.join().unwrap(), t3.join().unwrap())
        });

        assert!(r1.is_ok(), "{r1:?}");
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::MemoryLimit);
        assert_eq!(r3.unwrap_err().kind(), ErrorKind::MemoryLimit);
        assert_eq!(
            ks.get(b"admitted").unwrap().as_deref(),
            Some(live_payload.as_slice())
        );
        assert_eq!(ks.get(b"refused-1").unwrap(), None);
        assert_eq!(ks.get(b"refused-2").unwrap(), None);
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            3
        );
        engine.close().unwrap();
    }

    #[test]
    fn close_wakes_waiting_followers_with_stopped() {
        // Deterministic combiner-level check: parked followers wake with Stopped.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (leader_res, follower_res) = std::thread::scope(|scope| {
            let (core, ks) = (&engine.core, &ks);
            let leader = scope.spawn(move || {
                core.update(0, ks.id(), &ks.shared_live(), b"l", Value::Bytes(b"v"))
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(core);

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

            core.partition().combiner.close();
            let follower_res: Vec<_> = followers.into_iter().map(|h| h.join().unwrap()).collect();

            drop(direct);
            release_tx.send(()).unwrap();
            (leader.join().unwrap(), follower_res)
        });

        for result in follower_res {
            assert_eq!(result, Err(UpdateError::Stopped));
        }
        assert!(leader_res.is_ok() || leader_res == Err(UpdateError::Stopped));
        engine.close().unwrap();

        // Concurrent Engine::close during an active combined group waits for
        // the in-flight group to finish, closes cleanly and rejects new writes.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();
        let (closing_tx, closing_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let leader = scope.spawn(|| ks.put(b"l", b"payload"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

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

            drop(direct);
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
    fn leader_panic_wakes_followers_with_errors_and_does_not_hang() {
        // Sequence exhaustion panics the leader inside the state lock while
        // applying the second request in a three-writer group.
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            last_seq: u64::MAX - 1,
            ..manual()
        })
        .unwrap();
        let ks = engine.ks();
        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"k1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

            let t2 = scope.spawn(|| ks.put(b"k2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| ks.put(b"k3", b"v3"));
            wait_for_queued(&engine.core, 2);

            drop(direct);
            release_tx.send(()).unwrap();
            (t1.join(), t2.join().unwrap(), t3.join().unwrap())
        });

        assert!(r1.is_err(), "leader must panic on sequence exhaustion");
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
        engine.close().unwrap();

        // A panic before acquiring the state lock wakes queued followers without
        // poisoning state or wedging the combiner for subsequent writes.
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        *engine.core.before_combine.lock().unwrap() = Some(Arc::new(move || {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            panic!("injected leader failure");
        }));
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let t1 = scope.spawn(|| ks.put(b"p1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

            let t2 = scope.spawn(|| ks.put(b"p2", b"v2"));
            wait_for_queued(&engine.core, 1);
            let t3 = scope.spawn(|| ks.put(b"p3", b"v3"));
            wait_for_queued(&engine.core, 2);

            drop(direct);
            release_tx.send(()).unwrap();
            (t1.join(), t2.join().unwrap(), t3.join().unwrap())
        });

        assert!(r1.is_err());
        assert_eq!(r2.unwrap_err().kind(), ErrorKind::Background);
        assert_eq!(r3.unwrap_err().kind(), ErrorKind::Background);
        ks.put(b"after", b"ok").unwrap();
        assert_eq!(ks.get(b"after").unwrap().as_deref(), Some(&b"ok"[..]));
        engine.close().unwrap();
    }

    #[test]
    fn byte_cap_break_in_drain_shards_hands_off_without_stranding() {
        let engine = Engine::in_memory(Options {
            partitions: Some(1),
            memtable_size: 4 << 20,
            ..manual()
        })
        .unwrap();
        let ks = engine.ks();
        let big_a = vec![b'a'; 600 << 10];
        let big_b = vec![b'b'; 600 << 10];

        let (entered_rx, release_tx) = pause_leader(&engine.core);
        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();

        let (r1, r2, r3) = std::thread::scope(|scope| {
            let (core, ks, big_a, big_b) = (&engine.core, &ks, &big_a, &big_b);
            let t1 = scope.spawn(move || {
                core.update(0, ks.id(), &ks.shared_live(), b"l0", Value::Bytes(big_a))
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(core);

            let t2 = scope.spawn(move || {
                core.update(0, ks.id(), &ks.shared_live(), b"f1", Value::Bytes(big_b))
            });
            wait_for_queued(core, 1);
            let t3 = scope.spawn(move || {
                core.update(0, ks.id(), &ks.shared_live(), b"f2", Value::Bytes(b"tiny"))
            });
            wait_for_queued(core, 2);

            drop(direct);
            release_tx.send(()).unwrap();
            (
                t1.join().unwrap().unwrap(),
                t2.join().unwrap().unwrap(),
                t3.join().unwrap().unwrap(),
            )
        });

        let mut seqs = [r1, r2, r3];
        seqs.sort_unstable();
        assert_eq!(seqs, [1, 2, 3]);
        assert_eq!(engine.core.partition().combiner.queued_len(), 0);
        assert_eq!(
            engine.core.resources.write_groups.load(Ordering::Relaxed),
            2
        );
        assert_eq!(
            engine.core.resources.grouped_writes.load(Ordering::Relaxed),
            3
        );
        assert_eq!(ks.get(b"l0").unwrap().as_deref(), Some(big_a.as_slice()));
        assert_eq!(ks.get(b"f1").unwrap().as_deref(), Some(big_b.as_slice()));
        assert_eq!(ks.get(b"f2").unwrap().as_deref(), Some(&b"tiny"[..]));
        engine.close().unwrap();
    }

    #[test]
    fn abort_leader_drains_before_releasing_combiner_to_successor() {
        let engine = Engine::in_memory(manual()).unwrap();
        let ks = engine.ks();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        *engine.core.before_combine.lock().unwrap() = Some(Arc::new(move || {
            if fired.swap(true, Ordering::SeqCst) {
                return;
            }
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
            panic!("injected leader failure");
        }));

        let (drained_tx, drained_rx) = mpsc::channel();
        let (abort_release_tx, abort_release_rx) = mpsc::channel();
        let abort_release_rx = Mutex::new(abort_release_rx);
        *engine
            .core
            .partition()
            .combiner
            .before_abort_release
            .lock()
            .unwrap() = Some(Arc::new(move || {
            drained_tx.send(()).unwrap();
            abort_release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }));

        let direct = engine.core.partition().combiner.try_enter_direct().unwrap();
        let (r_l1, r_f1, r_s1, r_s2) = std::thread::scope(|scope| {
            let l1 = scope.spawn(|| ks.put(b"l1", b"v1"));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_for_combining(&engine.core);

            let f1 = scope.spawn(|| ks.put(b"f1", b"v1"));
            wait_for_queued(&engine.core, 1);

            drop(direct);
            release_tx.send(()).unwrap();

            // After draining and failing `f1`, `COMBINING` is still held until
            // handoff, so late arrivals are promoted rather than failed or stranded.
            drained_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(engine.core.partition().combiner.is_combining());
            let r_f1 = f1.join().unwrap();

            let s1 = scope.spawn(|| ks.put(b"s1", b"ok1"));
            wait_for_queued(&engine.core, 1);
            let s2 = scope.spawn(|| ks.put(b"s2", b"ok2"));
            wait_for_queued(&engine.core, 2);

            abort_release_tx.send(()).unwrap();
            (l1.join(), r_f1, s1.join().unwrap(), s2.join().unwrap())
        });

        assert!(r_l1.is_err());
        assert_eq!(r_f1.unwrap_err().kind(), ErrorKind::Background);
        assert!(r_s1.is_ok(), "{r_s1:?}");
        assert!(r_s2.is_ok(), "{r_s2:?}");
        assert_eq!(engine.core.partition().combiner.queued_len(), 0);
        assert_eq!(ks.get(b"f1").unwrap(), None);
        assert_eq!(ks.get(b"s1").unwrap().as_deref(), Some(&b"ok1"[..]));
        assert_eq!(ks.get(b"s2").unwrap().as_deref(), Some(&b"ok2"[..]));
        engine.close().unwrap();
    }
}
