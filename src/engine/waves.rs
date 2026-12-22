//! Workers share one planner. Lock order is partitions, shared metadata,
//! pool, cohort queue. A worker never holds the pool while choosing cuts,
//! building a file, training a dictionary or releasing a replaced picture.
use super::*;
use crate::ledger::Account;
use crate::run::{DictionaryContext, RunBuilder, SharedDictionary, waiting};
use catalog::{Catalog, Picture};
use cohorts::Cohort;
use planner::{Flushed, Id, Kind, Limits, Piece, Planner, Writers};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Condvar, LockResult};
use std::time::{Duration, Instant};

mod flush;
mod persist;
pub(super) use persist::Snapshot as Checkpoint;
#[cfg(test)]
mod tests;

/// Reserve for what a worker can add, without counting on the inputs
/// going away. The ledger already charges files, cached pages and builder
/// output as they appear. Reservations only gate dispatch.
#[derive(Clone, Copy)]
struct Budget {
    usable: usize,
    piece: usize,
    cache: usize,
    slot: usize,
}

impl Budget {
    fn new(chunks: &ChunkPool, block_size: usize, limit: usize) -> Self {
        let piece = (limit / 48).min(64 << 20);
        // Each page slot also buys one more short rotation before a
        // gather. Give the cache room for repeated updates to meet while
        // still reserving it in full beside every concurrent output.
        let cache = (limit / 32).min(40 << 20);
        let usable = limit - chunks.accounting().2;
        // The weighted cuts aim for less than twice the mean. Include
        // an open output chunk and scratch before starting any sibling.
        let slot =
            2 * piece + cache + crate::chunk::CHUNK_BYTES + scratch_bytes(block_size, Some(limit));
        Self {
            usable,
            piece,
            cache,
            slot,
        }
    }
}

fn scratch_bytes(block_size: usize, limit: Option<usize>) -> usize {
    // Block builder, frame and codec scratch. Oversized blocks and
    // the gather cache have their own charges. Include the key hashes
    // and the filter that briefly coexists with them before publication.
    (512 << 10) + 6 * crate::run::raw_block_cap(block_size) + limit.map_or(0, filter_workspace)
}

fn filter_workspace(limit: usize) -> usize {
    (limit / 512).min(1 << 20)
}

impl Core {
    /// Large requests on disjoint partitions must not all spend the same
    /// headroom. Take this turn before queuing or locking any partition.
    pub(super) fn large_write(&self, bytes: usize) -> Option<std::sync::MutexGuard<'_, ()>> {
        let pool = &self.waves;
        let budget = pool.budget?;
        let threshold =
            (budget.usable / (64 * self.partitions.len())).max(crate::memtable::credit::STEP);
        // The turn protects no data, so a writer that panicked left none broken.
        (bytes > threshold).then(|| pool.large.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Pool {
    pub(super) fn new(
        options: &Options,
        chunks: &ChunkPool,
        parts: usize,
        step: &mut usize,
    ) -> (Box<Self>, usize) {
        let mut limits = Limits::new(options.memtable_size as u64, options.background_threads);
        let budget = options.memory_limit.map(|limit| {
            let share = (limit / 12).min(320 << 20);
            let deletes = (limit / 64).clamp(512 << 10, 8 << 20).min(limit / 16);
            let free = chunks.limit_arena(limit, parts);
            chunks
                .ledger()
                .configure_limits(share, 0, Some(limit), deletes, free);
            *step = (*step).min((limit / (384 * parts)).max(1));

            let b = Budget::new(chunks, options.block_size, limit);
            limits.table = limits.table.min(limit as u64);
            limits.piece = b.piece as u64;
            // Keep one decoded page per contributing table affordable.
            let pages = b.cache / (32 << 10);
            limits.wave = limits.wave.min(pages.max(1));
            limits.full_pages = (limit / 64 / (32 << 10)).max(1);
            limits.reservation = (b.usable / 2) as u64;
            limits.slices = limits.slices.max(limits.table.div_ceil(limits.piece));
            b
        });
        let tables = limits.tables;
        (
            Box::new(Pool {
                budget,
                relief: Mutex::new(()),
                large: Mutex::new(()),
                work: Condvar::new(),
                done: Condvar::new(),
                published: AtomicU64::new(0),
                pictures: Mutex::default(),
                tail_period: TAIL_PERIOD,
                tail_armed: AtomicBool::new(false),
                #[cfg(test)]
                before: Mutex::new(None),
                #[cfg(test)]
                under_lock: Mutex::new(None),
                #[cfg(test)]
                before_flush_publish: Mutex::new(None),
                #[cfg(test)]
                after_fold_publish: Mutex::new(None),
                #[cfg(test)]
                on_memory_wait: Mutex::new(None),
                state: Mutex::new(State {
                    planner: Planner::new(limits),
                    tables: BTreeMap::new(),
                    spaces: BTreeMap::new(),
                    deadlines: std::collections::BTreeSet::new(),
                    tidies: std::collections::BTreeSet::new(),
                    train_check: std::collections::BTreeSet::new(),
                    training: false,
                    reserved: 0,
                    mode: Mode::Working,
                    tail: Tail::Off,
                    timer: false,
                    stop: false,
                    status: worker::BackgroundStatus::default(),
                }),
            }),
            tables,
        )
    }
}

#[cfg(test)]
type Hook = Arc<dyn Fn(Piece) -> Result<(), CompactionError> + Send + Sync>;

pub(super) struct Pool {
    budget: Option<Budget>,
    relief: Mutex<()>,
    large: Mutex<()>,
    #[cfg(test)]
    pub(super) before: Mutex<Option<Hook>>,
    /// Runs once with the scheduler locked, as a table or an interval is
    /// about to be published.
    #[cfg(test)]
    pub(super) under_lock: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Runs once a whole table is built, before it is published.
    #[cfg(test)]
    pub(super) before_flush_publish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    pub(super) after_fold_publish: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    pub(super) on_memory_wait: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    state: Mutex<State>,
    /// Every catalog's current picture, for readers: they never wait for the
    /// scheduler, which plans and publishes under the lock of `state`. This
    /// one is held for a few pointers, and may be taken with that one held.
    pictures: Mutex<Pictures>,
    work: Condvar,
    done: Condvar,
    /// Sequence through the last whole cohort installed in the catalogs.
    published: AtomicU64,
    tail_period: Duration,
    /// Mirrors whether `tail` is on, so that writers above the quiet-tail
    /// floor need not lock the state.
    tail_armed: AtomicBool,
}

/// Earlier pictures may still be pinned by scans, snapshots and reader
/// caches. Keep only weak references, and bound cleanup per publication.
#[derive(Default)]
struct Pictures {
    #[cfg(feature = "diagnostics")]
    peak_waiting: usize,
    live: BTreeMap<u32, Arc<Picture>>,
    past: std::collections::VecDeque<Weak<Picture>>,
}

impl Pictures {
    fn remember(&mut self, old: Option<Arc<Picture>>) {
        for _ in 0..self.past.len().min(8) {
            let pin = self.past.pop_front().unwrap();
            if pin.strong_count() != 0 {
                self.past.push_back(pin);
            }
        }
        if let Some(old) = old {
            self.past.push_back(Arc::downgrade(&old));
        }
    }

    fn insert(&mut self, id: u32, next: Arc<Picture>) {
        #[cfg(feature = "diagnostics")]
        {
            self.peak_waiting = self.peak_waiting.max(next.waiting_rows());
            diagnostics::observe_catalog(id, self.live.get(&id).map(AsRef::as_ref), Some(&next));
        }
        let old = self.live.insert(id, next);
        self.remember(old);
    }
}

#[derive(Clone, Copy)]
struct TailWatch {
    next_check: Instant,
    silent_since: Instant,
    last_seq: u64,
    rate_since: Instant,
    rate_bytes: usize,
}

impl TailWatch {
    fn new(now: Instant, period: Duration, seq: u64, bytes: usize) -> Self {
        let step = (period / 5).max(Duration::from_millis(1));
        Self {
            next_check: now + step,
            silent_since: now,
            last_seq: seq,
            rate_since: now,
            rate_bytes: bytes,
        }
    }
}

struct State {
    planner: Planner,
    tables: BTreeMap<Id, Table>,
    spaces: BTreeMap<u32, Space>,
    deadlines: std::collections::BTreeSet<(Instant, u32)>,
    tidies: std::collections::BTreeSet<(Instant, u32)>,
    train_check: std::collections::BTreeSet<u32>,
    training: bool,
    /// Kept until retired pictures and the worker's scratch have dropped.
    reserved: usize,
    mode: Mode,
    tail: Tail,
    /// A sleeping worker wakes up for the next deadline.
    timer: bool,
    /// The engine closes. Workers finish their piece and end, whatever the
    /// mode: a failure still has to reach whoever closes.
    stop: bool,
    status: worker::BackgroundStatus,
}

/// What the pool as a whole does.
///
/// Workers never wait for writers or readers, only for each other. So a pool
/// that works comes to rest or parks, and tells `done` either way.
enum Mode {
    /// Workers begin what the planner offers, and sleep while it has nothing.
    Working,
    /// Memory lacks room for a single rewrite and nothing is under way that
    /// could free some. Workers look again when a writer or a dropped
    /// keyspace wakes them.
    Parked,
    /// A task failed. None is begun until a writer or [`Pool::settle`] resumes
    /// the pool. That writer gets the error, unless it is the first panic,
    /// which is kept for whoever waits or closes.
    Failed {
        error: BackgroundError,
        first_panic: bool,
    },
    /// A thread panicked with the state locked, and may have left the planner
    /// and a catalog at odds. The pool never builds again, and refuses all
    /// writers. Published pictures and frozen tables stay readable.
    Broken,
}

/// The watch over an active table that writers may leave unflushed.
enum Tail {
    /// The table is too small to matter, or a frozen one comes first.
    Off,
    Armed(TailWatch),
    /// A worker looks at the table without the lock. It decides what is next.
    Checking,
}

pub(super) struct Space {
    catalog: Catalog,
    context: Arc<DictionaryContext>,
    prefix: Arc<AtomicU64>,
    live: Arc<AtomicBool>,
    high: Option<Vec<u8>>,
    // Planning can run ahead of publication. Only this bound belongs
    // to the pinned picture, including deletes that produced no file.
    published_high: Option<Vec<u8>>,
    silence: Option<Silence>,
    tidy: Option<(Instant, u64)>,
}

/// A new cohort restarts the watch. Activity in other keyspaces can
/// postpone a quiet space only until this watch expires.
struct Silence {
    at: Instant,
    until: Instant,
    through: u64,
}

impl Space {
    fn prefix_rule(&self) -> crate::PrefixFilter {
        crate::PrefixFilter::from_tag(self.prefix.load(Ordering::Acquire))
            .expect("valid prefix rule")
    }
}

/// A frozen table on its way into the catalogs. Readers and waiting writers
/// see it in the [`cohorts::CohortQueue`] until it is published. The planner
/// says which slice to build next and which tables may be published.
struct Table {
    /// Every write up to this one is in the catalogs once it is published.
    through: u64,
    cohort: Arc<Cohort>,
    built: Built,
}

/// How far the files of a table are. A step that fails is repeated from the
/// state before it.
enum Built {
    /// No worker has chosen where to cut it.
    Uncut,
    /// Some slices are built. The last one stays claimed until all are
    /// assembled, so there is always a worker or a claim to finish the table.
    Slices(Arc<flush::Plan>, BTreeMap<u32, flush::Slice>),
    /// Waits for older tables to be published, or for nothing.
    Whole(Arc<flush::Plan>, flush::Batches),
}

/// What a publication replaced. Dropping it can take long, so it outlives
/// the locks. The guards go last: they tell that the tables are gone.
struct Replaced<'a> {
    _slices: Built,
    _pictures: Vec<Arc<Picture>>,
    _discarded: Vec<catalog::Batch>,
    released: Vec<(Arc<Cohort>, cohorts::ReleaseGuard<'a>)>,
}

/// Goes on with a poisoned state, but never builds from it.
fn usable(lock: LockResult<MutexGuard<'_, State>>) -> MutexGuard<'_, State> {
    lock.unwrap_or_else(|poisoned| {
        let mut s = poisoned.into_inner();
        s.mode = Mode::Broken;
        s
    })
}

/// Declare before locking the state to change the schedule. If this thread
/// panics with the lock held, those who wait for the pool learn about it.
struct Witness<'a>(&'a Pool, &'a Core);

impl Drop for Witness<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() && self.0.state.is_poisoned() {
            drop(self.0.lock());
            self.0.tell_failure(self.1);
        }
    }
}

#[derive(Clone, Copy)]
enum Task {
    Piece(Piece),
    Train(u32),
    Tail(TailWatch),
}

const SILENCE: Duration = Duration::from_secs(1);
/// Idle or trickle period after which an active table above the quiet-tail
/// threshold is frozen and flushed.
const TAIL_PERIOD: Duration = Duration::from_secs(5);

impl State {
    fn writing(
        &mut self,
        core: &Core,
        id: u32,
        live: &KeyspaceState,
        now: Instant,
        writers: Writers,
    ) {
        if !self.spaces.contains_key(&id) {
            self.planner.add_space(id, &[]);
            self.spaces.insert(
                id,
                Space {
                    catalog: Catalog::new(&core.chunks, id),
                    context: live.dictionaries.clone(),
                    prefix: live.prefix_filter.clone(),
                    live: live.live.clone(),
                    high: None,
                    published_high: None,
                    silence: None,
                    tidy: None,
                },
            );
        }
        let space = self.spaces.get_mut(&id).unwrap();
        let previous = space.silence.replace(Silence {
            at: now + SILENCE,
            until: now + TAIL_PERIOD,
            through: core.current_seq(),
        });
        if let Some((at, _)) = space.tidy.take() {
            self.tidies.remove(&(at, id));
        }
        if let Some(previous) = previous {
            self.deadlines.remove(&(previous.at, id));
        }
        self.deadlines.insert((now + SILENCE, id));
        self.planner.set_writers(id, writers);
    }

    fn quiet(&mut self, now: Option<Instant>, growing: Option<u64>) {
        while let Some(&(deadline, id)) = self.deadlines.first() {
            if now.is_some_and(|now| deadline > now) {
                break;
            }
            self.deadlines.pop_first();
            let space = self.spaces.get_mut(&id).unwrap();
            let mut watch = space.silence.take().unwrap();
            // A slow stream can fill the next table over several checks.
            // Require both a substantial active tail and fresh writes.
            if let (Some(now), Some(through)) = (now, growing)
                && now < watch.until
                && through != watch.through
            {
                watch.through = through;
                watch.at = (now + SILENCE).min(watch.until);
                self.deadlines.insert((watch.at, id));
                space.silence = Some(watch);
                continue;
            }
            // The last gathers and folds should find the final dictionary.
            // They need not wait for a training that has missed too much.
            if space.context.arrived() != 0
                && dictionaries::due(&space.context, &space.catalog.pin(), true).is_some()
            {
                space.context.supersede();
                self.planner.set_hold_gather(id, true);
                self.train_check.insert(id);
            }
            self.planner.set_writers(id, Writers::Still);
            self.schedule_tidy(id);
        }
        // Settling may end a wave early. It never advances a paid deadline.
        while let Some(&(at, id)) = self.tidies.first() {
            if now.is_none_or(|now| at > now) {
                break;
            }
            self.tidies.pop_first();
            let (_, bytes) = self.spaces.get_mut(&id).unwrap().tidy.take().unwrap();
            self.planner.pay_idle(id, bytes);
            self.schedule_tidy(id);
        }
    }

    /// A quiet tail period pays at most one table of additional work.
    /// Schedule one wakeup for the shortfall, never a periodic poll.
    fn schedule_tidy(&mut self, id: u32) {
        if let Some((bytes, tables)) = self.planner.unpaid(id) {
            let space = self.spaces.get_mut(&id).unwrap();
            if space.tidy.is_none() {
                let delay = Duration::from_secs(tables * TAIL_PERIOD.as_secs());
                let at = Instant::now() + delay;
                self.tidies.insert((at, id));
                space.tidy = Some((at, bytes));
            }
        }
    }

    fn is_idle(&self) -> bool {
        self.reserved == 0
            && !matches!(self.tail, Tail::Checking)
            && (self.parked()
                || self.planner.idle() && !self.training && self.train_check.is_empty())
    }

    /// Whether a worker could begin something, memory permitting.
    fn has_work(&self) -> bool {
        self.planner.ready() || !self.training && !self.train_check.is_empty()
    }

    fn parked(&self) -> bool {
        matches!(self.mode, Mode::Parked)
    }

    /// Something changed that may have made room.
    fn unpark(&mut self) {
        if self.parked() {
            self.mode = Mode::Working;
        }
    }

    fn failed(&self) -> bool {
        matches!(self.mode, Mode::Failed { .. } | Mode::Broken)
    }

    fn failure(&self) -> Option<BackgroundError> {
        match &self.mode {
            Mode::Working | Mode::Parked => None,
            Mode::Failed { error, .. } => Some(error.clone()),
            Mode::Broken => {
                // Only a worker's own panic leaves its message.
                let message = self.status.panic.clone();
                Some(BackgroundError::Panicked(message.unwrap_or_else(|| {
                    "a thread panicked while it changed the schedule".into()
                })))
            }
        }
    }

    /// What to tell whoever waits for the pool or closes it: any panic so
    /// far, or a failure that no writer has been told.
    fn verdict(&self) -> Result<(), BackgroundError> {
        if let Some(message) = &self.status.panic {
            return Err(BackgroundError::Panicked(message.clone()));
        }
        self.failure().map_or(Ok(()), Err)
    }

    fn earliest_deadline(&self) -> Option<Instant> {
        [
            self.deadlines.first().map(|&(at, _)| at),
            self.tidies.first().map(|&(at, _)| at),
            match &self.tail {
                Tail::Armed(watch) => Some(watch.next_check),
                _ => None,
            },
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn refresh_stale(&mut self, id: u32) {
        let Some(space) = self.spaces.get(&id) else {
            return;
        };
        let active = space.context.active().map(|d| d.id);
        let stale = space.catalog.pin().stale_dict_stripes(active);
        self.planner.set_stale(id, &stale);
    }
}

impl Pool {
    /// The caller holds no partition locks. Let already admitted work
    /// finish before spending a rotation or an extra pass. Return the
    /// charge at refusal, or `None` to retry admission under partition locks.
    pub(super) fn relieve(
        &self,
        core: &Core,
        ceiling: usize,
        delete: bool,
    ) -> Result<Option<usize>, UpdateError> {
        let _witness = Witness(self, core);
        let _turn = self.relief.lock().unwrap_or_else(PoisonError::into_inner);
        let used = || core.chunks.ledger().totals().used();
        let drain = |seal, reclaim| {
            let mut s = self.lock();
            if !s.failed() {
                s.unpark();
                if seal {
                    s.planner.seal_wave();
                }
                if reclaim {
                    s.planner.reclaim();
                }
                self.work.notify_all();
            }
            while !s.is_idle() && !s.stop && !core.is_closing() && !s.failed() && used() >= ceiling
            {
                #[cfg(test)]
                {
                    crate::ledger::Ledger::note_wait();
                    if let Some(tx) = self.on_memory_wait.lock().unwrap().take() {
                        tx.send(()).unwrap();
                    }
                }
                s = usable(self.done.wait(s));
            }
            // Sample while the scheduler still excludes new claims. A
            // later sample could include a build we never waited for.
            let charge = used();
            let blocked = (charge >= ceiling && s.is_idle()).then_some(charge);
            drop(s);
            core.check_writing()?;
            Ok::<_, UpdateError>(blocked)
        };
        let made_room = || -> Result<bool, UpdateError> {
            Ok(drain(false, false)?.is_none() || drain(true, false)?.is_none())
        };
        if used() < ceiling || made_room()? {
            return Ok(None);
        }
        let floor = core.rotation_budget().div_ceil(16);
        if core.freeze_if(|bytes| delete || bytes >= floor).is_some() && made_room()? {
            return Ok(None);
        }
        core.reclaim_buffers(ceiling);
        if used() < ceiling {
            return Ok(None);
        }
        drain(true, true)
    }

    pub(super) fn wake_writers(&self) {
        drop(self.lock());
        self.done.notify_all();
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        usable(self.state.lock())
    }

    /// Retry on demand. A permanently bad input must not spin the pool,
    /// and the requesting writer gets the reason for the failed attempt.
    fn resume(&self, core: &Core, s: &mut State) {
        s.mode = Mode::Working;
        s.status.last_failure = None;
        core.cohorts.set_failed(false);
        self.work.notify_all();
    }

    pub(super) fn check_writing(&self, core: &Core) -> Result<(), UpdateError> {
        if !core.cohorts.failed() {
            return Ok(());
        }
        let mut s = self.lock();
        let answer = match &s.mode {
            // Another writer has taken the answer.
            Mode::Working | Mode::Parked => return Ok(()),
            Mode::Broken => return Err(UpdateError::Worker),
            Mode::Failed { first_panic, .. } if *first_panic => Ok(()),
            Mode::Failed { error, .. } => Err(match error {
                BackgroundError::Failed(CompactionError::Stale) | BackgroundError::Panicked(_) => {
                    UpdateError::Worker
                }
                BackgroundError::Failed(error) => UpdateError::Compaction(error.clone()),
            }),
        };
        self.resume(core, &mut s);
        answer
    }

    /// Why the pool stands still, if it failed and nobody has resumed it.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn failure(&self) -> Option<BackgroundError> {
        self.lock().failure()
    }

    pub(super) fn verdict(&self) -> Result<(), BackgroundError> {
        self.lock().verdict()
    }

    fn set_tail(&self, s: &mut State, tail: Tail) {
        let on = !matches!(tail, Tail::Off);
        self.tail_armed.store(on, Ordering::Release);
        s.tail = tail;
    }

    pub(super) fn tail_armed(&self) -> bool {
        self.tail_armed.load(Ordering::Relaxed)
    }

    /// Arms the active-tail watch when active memtable memory crosses the
    /// quiet-tail floor and no watch is already pending.
    pub(super) fn arm_tail(&self, seq: u64, bytes: usize) {
        let mut s = self.lock();
        if !s.stop && matches!(s.tail, Tail::Off) {
            let watch = TailWatch::new(Instant::now(), self.tail_period, seq, bytes);
            self.set_tail(&mut s, Tail::Armed(watch));
            self.work.notify_all();
        }
    }

    pub(super) fn enqueue(&self, core: &Core, cohort: Arc<Cohort>) {
        self.enqueue_through(core, cohort, core.current_seq());
    }

    fn enqueue_through(&self, core: &Core, cohort: Arc<Cohort>, through: u64) {
        let _witness = Witness(self, core);
        let shared = core.read_shared();
        let mut s = self.lock();
        if matches!(s.mode, Mode::Broken) {
            return;
        }
        s.unpark();
        if let Tail::Armed(_) = s.tail {
            self.set_tail(&mut s, Tail::Off);
        }
        let now = Instant::now();
        let size = cohort
            .tables()
            .map(|t| (t.memory().payload + t.len() * crate::run::RECORD_INPUT_OVERHEAD) as u64)
            .sum();
        // Recovery can also enqueue the active tail after a full queue.
        // Backlog at handover measures whether this machine can keep up.
        let writers = if s.planner.idle() {
            Writers::Light
        } else {
            Writers::Pressing
        };
        for &id in cohort.accepted.keys() {
            let Some(live) = shared.keyspaces.get(&id) else {
                continue;
            };
            s.writing(core, id, live, now, writers);
        }
        let job = s.planner.add_table(size);
        s.tables.insert(
            job,
            Table {
                // Freeze still owns all partition locks. Even a wide write
                // reserves its sequences under those locks.
                through,
                cohort,
                built: Built::Uncut,
            },
        );
        drop(s);
        self.work.notify_all();
    }

    /// The caller holds the touched partitions and shared metadata and
    /// has drained all older cohorts. Swap the pictures under a single
    /// lock so even a lock-free cut sees the entire batch or none of it.
    pub(super) fn ingest(
        &self,
        core: &Core,
        shared: &SharedState,
        batches: Vec<(u32, catalog::Batch)>,
        commit: impl FnOnce(),
    ) -> Vec<Arc<Picture>> {
        let _witness = Witness(self, core);
        // The caller has just asked `check_writing`. It holds a sequence and
        // cannot turn back if the pool broke since.
        let mut s = self.state.lock().expect(LOCK);
        let mut retired = Vec::with_capacity(batches.len());
        let mut next = Vec::with_capacity(batches.len());
        let now = Instant::now();
        for (id, batch) in batches {
            s.writing(core, id, &shared.keyspaces[&id], now, Writers::Light);
            let (first, last) = batch.bounds();
            let space = s.spaces.get_mut(&id).unwrap();
            let above = space.high.as_deref().is_none_or(|high| first > high);
            if space.high.as_deref().is_none_or(|high| last > high) {
                space.high = Some(last.to_vec());
                space.published_high = space.high.clone();
            }
            let size = batch.report(id).0.size;
            if core.encoding.codec == Codec::Zstd {
                space.context.arrive(size);
            }
            let (table, stripe) = s.planner.ingest(id, size, above);
            let catalog = &mut s.spaces.get_mut(&id).unwrap().catalog;
            retired.push(
                catalog
                    .flush(id, table, stripe, batch)
                    .expect("ordered ingestion"),
            );
            next.push((id, catalog.pin()));
            if core.encoding.codec == Codec::Zstd {
                s.train_check.insert(id);
            }
        }
        let mut pictures = self.pictures.lock().unwrap();
        for (id, picture) in next {
            pictures.insert(id, picture);
        }
        commit();
        core.gates.dir_version.fetch_add(1, Ordering::Release);
        drop(pictures);
        s.unpark();
        self.work.notify_all();
        retired
    }

    /// Equality means the picture covers all writes at the second load.
    /// Check the directory version across both this test and the pin.
    /// A later picture can include a bulk write but omit an earlier put
    /// still in an active table.
    pub(super) fn covered_through(&self, core: &Core) -> Option<u64> {
        let published = self.published.load(Ordering::Acquire);
        (published == core.current_seq()).then_some(published)
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn take_peak_waiting(&self) -> usize {
        let mut pics = self.pictures.lock().unwrap();
        let current = pics
            .live
            .values()
            .map(|p| p.waiting_rows())
            .max()
            .unwrap_or(0);
        std::mem::replace(&mut pics.peak_waiting, current)
    }

    pub(super) fn pictures(&self) -> BTreeMap<u32, Arc<Picture>> {
        shared_writes::note(Scope::Global, 1);
        self.pictures.lock().unwrap().live.clone()
    }

    pub(super) fn picture(&self, id: u32) -> Option<Arc<Picture>> {
        shared_writes::note(Scope::Global, 1);
        self.pictures.lock().unwrap().live.get(&id).cloned()
    }

    /// Shows readers the catalog of keyspace `id` as it is now. A change of
    /// its keys or files must do so before it moves the directory version.
    fn show(&self, id: u32, catalog: &Catalog) {
        self.pictures.lock().unwrap().insert(id, catalog.pin());
    }

    pub(super) fn retained(&self) -> Retained {
        let pictures = self.pictures.lock().unwrap();
        let past: Vec<_> = pictures.past.iter().filter_map(Weak::upgrade).collect();
        if past.is_empty() {
            return Retained::default();
        }
        let live = pictures.live.clone();
        drop(pictures);
        Picture::retained(live.values(), &past)
    }

    #[cfg(test)]
    pub(super) fn damage_largest_run(&self, id: u32) {
        let mut s = self.lock();
        let catalog = &mut s.spaces.get_mut(&id).unwrap().catalog;
        catalog.damage_largest_run();
        self.show(id, catalog);
    }

    pub(super) fn remove(&self, id: u32) -> Option<Space> {
        let mut s = self.lock();
        let space = s.spaces.remove(&id)?;
        let mut pictures = self.pictures.lock().unwrap();
        let old = pictures.live.remove(&id);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe_catalog(id, old.as_deref(), None);
        pictures.remember(old);
        drop(pictures);
        if matches!(s.mode, Mode::Broken) {
            return Some(space);
        }
        s.planner.drop_space(id);
        s.train_check.remove(&id);
        if let Some((at, _)) = space.tidy {
            s.tidies.remove(&(at, id));
        }
        if let Some(watch) = &space.silence {
            s.deadlines.remove(&(watch.at, id));
        }
        self.work.notify_all();
        self.done.notify_all();
        Some(space)
    }

    pub(super) fn stop(&self) {
        let mut s = self.lock();
        s.stop = true;
        self.set_tail(&mut s, Tail::Off);
        drop(s);
        self.work.notify_all();
        self.done.notify_all();
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn status(&self) -> worker::BackgroundStatus {
        let s = self.lock();
        worker::BackgroundStatus {
            running: !s.stop && !s.failed(),
            busy: !s.stop && !s.failed() && (!s.is_idle() || s.parked() || s.planner.has_waiting()),
            ..s.status.clone()
        }
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn pending_folds(&self) -> u64 {
        self.lock().planner.pending_folds()
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn settle(&self, core: &Core) -> Result<(), BackgroundError> {
        let mut s = self.lock();
        if matches!(s.failure(), Some(BackgroundError::Failed(_))) {
            self.resume(core, &mut s);
        }
        if !s.failed() {
            s.unpark();
            s.quiet(None, None);
            self.work.notify_all();
        }
        while !s.is_idle() && !s.failed() && !s.stop {
            s = usable(self.done.wait(s));
        }
        s.verdict()
    }

    #[cfg(test)]
    pub(super) fn quiet_now(&self) {
        self.lock().quiet(None, None);
        self.work.notify_all();
    }

    /// Explicit eager compaction can pay for a final fold now. Normal
    /// drain requests leave that payment on its original deadline.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn eager(&self, core: &Core) -> Result<bool, BackgroundError> {
        self.settle(core)?;
        let mut s = self.lock();
        let Some(&(at, _)) = s.tidies.last() else {
            return Ok(false);
        };
        if s.parked() || s.stop {
            return Ok(false);
        }
        let before = s.status.compactions;
        s.quiet(Some(at), None);
        drop(s);
        self.settle(core)?;
        Ok(self.lock().status.compactions > before)
    }

    #[cfg(test)]
    pub(super) fn tidy(&self, core: &Core) {
        while self.eager(core).unwrap() {}
    }

    fn next(&self, core: &Core, scratch: &mut catalog::Scratch) -> Option<Task> {
        let mut s = self.lock();
        loop {
            if s.stop {
                return None;
            }
            if s.failed() {
                drop(s);
                scratch.release();
                s = self.lock();
                if s.stop {
                    return None;
                }
                if s.failed() {
                    s = usable(self.work.wait(s));
                    continue;
                }
            }
            if !s.deadlines.is_empty() || !s.tidies.is_empty() {
                let growing = (!matches!(s.tail, Tail::Off)).then(|| core.current_seq());
                s.quiet(Some(Instant::now()), growing);
            }
            if let Tail::Armed(watch) = s.tail
                && Instant::now() >= watch.next_check
            {
                self.set_tail(&mut s, Tail::Checking);
                return Some(Task::Tail(watch));
            }
            let mut drain = false;
            if let Some(b) = self.budget {
                let used = core.chunks.ledger().totals().used();
                let left = b.usable.saturating_sub(used).saturating_sub(s.reserved);
                if left < b.slot && s.has_work() {
                    // Only wait for work already in flight, never for
                    // writers or for a reader to release a picture.
                    if s.reserved != 0 {
                        s = usable(self.work.wait(s));
                        continue;
                    }
                    // With no sibling, let the output occupy the open
                    // chunk and trim the cache before parking. Only a
                    // partially filled last chunk can add more slack.
                    let fixed = b.piece.max(crate::chunk::CHUNK_BYTES)
                        + scratch_bytes(core.target_block_compressed, core.memory_limit);
                    if s.tables.is_empty() && left < fixed {
                        s.mode = Mode::Parked;
                        self.done.notify_all();
                        s = usable(self.work.wait(s));
                        continue;
                    }
                    drain = !s.tables.is_empty();
                    scratch.limit_gather(b.cache.min(left.saturating_sub(fixed)));
                } else {
                    scratch.limit_gather(b.cache);
                }
                s.unpark();
            }
            // At most one worker runs dictionary training asynchronously while
            // other workers remain free for flushes and merges.
            if !drain
                && !s.training
                && !s.train_check.is_empty()
                && s.planner.stop().is_none()
                && s.planner.running() + 1 < core.background_threads
                && let Some(id) = s.train_check.pop_first()
            {
                s.training = true;
                if let Some(b) = self.budget {
                    s.reserved += b.slot;
                }
                return Some(Task::Train(id));
            }
            let piece = if drain {
                s.planner.drain_table()
            } else {
                s.planner.claim()
            };
            if let Some(piece) = piece {
                if let Some(b) = self.budget {
                    s.reserved += b.slot;
                }
                let prepare = match s.planner.job_space(piece.job) {
                    Some(id) => !s.spaces[&id].catalog.active(piece.job),
                    None => matches!(s.tables[&piece.job].built, Built::Uncut),
                };
                if prepare {
                    s.planner.preparing(piece, true);
                }
                return Some(Task::Piece(piece));
            }
            if !s.training
                && let Some(id) = s.train_check.pop_first()
            {
                s.training = true;
                if let Some(b) = self.budget {
                    s.reserved += b.slot;
                }
                return Some(Task::Train(id));
            }
            drop(s);
            scratch.release();
            let active_for_tail =
                (!core.cohorts.has_frozen()).then(|| core.active_charged_approx());
            s = self.lock();
            if s.stop || s.failed() || s.has_work() {
                continue;
            }
            if matches!(s.tail, Tail::Off)
                && !core.cohorts.has_frozen()
                && let Some((active, slack)) = active_for_tail
                && active.saturating_add(slack) >= core.quiet_tail_min()
            {
                let now = Instant::now();
                let watch = TailWatch::new(now, self.tail_period, core.current_seq(), active);
                self.set_tail(&mut s, Tail::Armed(watch));
            }
            // One sleeper owns the next transition to Still or tail check.
            // There is no periodic wakeup once idle below the tail floor.
            if !s.timer
                && let Some(at) = s.earliest_deadline()
            {
                s.timer = true;
                let delay = at.saturating_duration_since(Instant::now());
                let woken = self.work.wait_timeout(s, delay);
                s = usable(woken.map(|(s, _)| s).map_err(|poisoned| {
                    let (s, _) = poisoned.into_inner();
                    PoisonError::new(s)
                }));
                s.timer = false;
            } else {
                s = usable(self.work.wait(s));
            }
        }
    }

    fn run(&self, core: &Core) {
        let _witness = Witness(self, core);
        let mut scratch = catalog::Scratch::default();
        while let Some(task) = self.next(core, &mut scratch) {
            let mut charge = None;
            #[cfg(feature = "diagnostics")]
            let start = Instant::now();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                self.perform(core, task, &mut scratch, &mut charge)
            }));
            #[cfg(feature = "diagnostics")]
            if let Task::Piece(piece) = task {
                let elapsed = start.elapsed().as_nanos() as u64;
                if piece.kind == Kind::Flush {
                    core.resources
                        .flush_busy_ns
                        .fetch_add(elapsed, Ordering::Relaxed);
                } else {
                    core.resources
                        .merge_thread_busy_ns
                        .fetch_add(elapsed, Ordering::Relaxed);
                }
            }
            if let Some(b) = self.budget
                && !matches!(task, Task::Tail(_))
            {
                scratch.release();
                drop(charge);
                let mut s = self.lock();
                s.reserved -= b.slot;
                self.done.notify_all();
                self.work.notify_all();
                self.changed(&mut s);
            }
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(e)) => self.fail(core, task, BackgroundError::Failed(e)),
                Err(e) => self.fail(core, task, BackgroundError::Panicked(worker::message(&*e))),
            }
        }
    }

    fn perform(
        &self,
        core: &Core,
        task: Task,
        scratch: &mut catalog::Scratch,
        charge: &mut Option<crate::ledger::Charge>,
    ) -> Result<(), CompactionError> {
        let piece = match task {
            Task::Piece(piece) => piece,
            Task::Train(id) => {
                scratch.release_gather();
                return self.train_space(core, id);
            }
            Task::Tail(watch) => {
                scratch.release_gather();
                self.check_tail(core, watch);
                return Ok(());
            }
        };
        #[cfg(test)]
        {
            if piece.kind == Kind::Flush && piece.index == 0 {
                let select = core.before_flush_select.lock().unwrap().clone();
                if let Some(select) = select {
                    select();
                }
                let build = core.before_flush_build.lock().unwrap().take();
                if let Some(build) = build {
                    build();
                }
            }
            let hook = self.before.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(piece)?;
            }
        }
        let workspace = match piece.kind {
            Kind::Merge => 128 << 10,
            _ => scratch_bytes(core.target_block_compressed, core.memory_limit),
        };
        *charge = Some((core.chunks.ledger()).charge(Account::BuildWorkspace, workspace));
        if piece.kind == Kind::Flush {
            scratch.release_gather();
            self.flush(core, piece)
        } else {
            self.compact(core, piece, scratch)
        }
    }

    /// Puts a task back and stops the pool until [`resume`](Self::resume).
    fn fail(&self, core: &Core, task: Task, error: BackgroundError) {
        let mut s = self.lock();
        s.status.busy = false;
        s.status.passes += 1;
        s.status.failures += 1;
        let mut first_panic = false;
        // Of several failures a writer gets the first, or else the last panic.
        let telling = match &error {
            BackgroundError::Panicked(message) => {
                first_panic = s.status.panic.replace(message.clone()).is_none();
                true
            }
            BackgroundError::Failed(failure) => {
                s.status.last_failure = Some(failure.clone());
                !s.failed()
            }
        };
        if !matches!(s.mode, Mode::Broken) {
            match task {
                Task::Piece(piece) => {
                    s.planner.preparing(piece, false);
                    s.planner.give_back(piece);
                }
                Task::Train(id) => {
                    s.training = false;
                    s.planner.set_hold_gather(id, false);
                }
                Task::Tail(_) => self.set_tail(&mut s, Tail::Off),
            }
            if telling {
                s.mode = Mode::Failed { error, first_panic };
            }
        }
        self.tell_failure(core);
    }

    /// Wakes all who wait for the pool, once its mode says that it failed.
    fn tell_failure(&self, core: &Core) {
        core.cohorts.set_failed(true);
        self.done.notify_all();
        self.work.notify_all();
    }

    fn train_space(&self, core: &Core, id: u32) -> Result<(), CompactionError> {
        // Claim against one publication. A later flush must count towards
        // the next training even if this worker has yet to start sampling.
        let job = {
            let s = self.lock();
            s.spaces.get(&id).and_then(|space| {
                core.claim_training(
                    space.catalog.pin(),
                    space.context.clone(),
                    space.live.clone(),
                    space.silence.is_none(),
                )
            })
        };
        let claimed = job.is_some();
        let changed = job.map_or(Ok(false), |job| core.train(job))?;
        let mut s = self.lock();
        s.training = false;
        // Much can arrive during a training. Gathers then wait for the next.
        let again = s.spaces.get(&id).is_some_and(|space| {
            let still = space.silence.is_none();
            claimed && dictionaries::due(&space.context, &space.catalog.pin(), still).is_some()
        });
        if again {
            s.train_check.insert(id);
        }
        s.planner.set_hold_gather(id, again);
        if changed {
            s.refresh_stale(id);
        }
        s.schedule_tidy(id);
        self.changed(&mut s);
        Ok(())
    }

    fn check_tail(&self, core: &Core, watch: TailWatch) {
        let next = self.freeze_quiet_tail(core, watch);
        let mut s = self.lock();
        let next = next.filter(|_| !s.stop);
        if next.is_some() {
            // For the sleeper that keeps the time.
            self.work.notify_all();
        }
        self.set_tail(&mut s, next.map_or(Tail::Off, Tail::Armed));
        self.changed(&mut s);
    }

    /// Freezes the active memtable when it exceeds the quiet-tail floor and
    /// writers have either been silent for `tail_period` or trickled below a
    /// quarter of the floor over `tail_period`. Otherwise returns the watch
    /// to go on with, if any, without taking partition locks while writes
    /// continue at a normal rate.
    fn freeze_quiet_tail(&self, core: &Core, mut watch: TailWatch) -> Option<TailWatch> {
        let now = Instant::now();
        let period = self.tail_period;
        let step = (period / 5).max(Duration::from_millis(1));
        let min = core.quiet_tail_min();
        let (active_est, slack) = core.active_charged_approx();
        if core.is_closing() || core.cohorts.has_frozen() || active_est.saturating_add(slack) < min
        {
            return None;
        }
        let seq_now = core.current_seq();
        if seq_now != watch.last_seq {
            watch.last_seq = seq_now;
            watch.silent_since = now;
        }
        let silent = now.duration_since(watch.silent_since) >= period;
        let rate_elapsed = now.duration_since(watch.rate_since) >= period;
        let trickle = rate_elapsed && active_est.saturating_sub(watch.rate_bytes) < min.div_ceil(4);
        if !silent && !trickle {
            if rate_elapsed {
                watch.rate_since = now;
                watch.rate_bytes = active_est;
            }
            watch.next_check = now + step;
            return Some(watch);
        }
        // Acquire partition locks first to respect lock order:
        // partitions -> shared metadata -> pool -> cohort queue.
        let mut parts = core.write_all_partitions();
        let total = core.sync_all_active_charged(&mut parts);
        let seq_locked = core.current_seq();
        if core.cohorts.has_frozen() || total < min {
            return None;
        }
        let still_silent = silent && seq_locked == watch.last_seq;
        let still_trickle = trickle && total.saturating_sub(watch.rate_bytes) < min.div_ceil(4);
        let ready = || {
            let s = self.lock();
            !s.stop && !s.failed() && s.planner.stop().is_none()
        };
        if (still_silent || still_trickle)
            && !core.is_closing()
            && core.cohorts.has_room()
            && ready()
        {
            core.freeze_cohort(&mut parts, false);
            return None;
        }
        Some(TailWatch::new(Instant::now(), period, seq_locked, total))
    }

    fn compact(
        &self,
        core: &Core,
        mut piece: Piece,
        scratch: &mut catalog::Scratch,
    ) -> Result<(), CompactionError> {
        let mut s = self.lock();
        let Some(plan) = s.planner.plan(piece.job) else {
            s.planner.give_back(piece);
            self.changed(&mut s);
            return Ok(());
        };
        let id = plan.space;
        let old = if !s.spaces[&id].catalog.active(piece.job) {
            let picture = s.spaces[&id].catalog.pin();
            let plan = plan.clone();
            drop(s);
            let prepared = picture
                .prepare(&core.chunks, piece, plan)
                .map_err(catalog_error)?;
            drop(picture);
            s = self.lock();
            let State {
                planner, spaces, ..
            } = &mut *s;
            let Some(space) = spaces.get_mut(&id) else {
                planner.give_back(piece);
                self.changed(&mut s);
                return Ok(());
            };
            // Reserving the rows changes no key or file. Readers can
            // keep their pins until an interval is actually replaced.
            let old = space
                .catalog
                .install(planner, &mut piece, prepared)
                .map_err(catalog_error)?;
            self.show(id, &space.catalog);
            self.changed(&mut s);
            Some(old)
        } else {
            None
        };
        let space = &s.spaces[&id];
        let work = space.catalog.take(piece).map_err(catalog_error)?;
        let bottom = work.is_bottom();
        let dictionary = space.context.active();
        let prefix = space.prefix_rule();
        let captured = dictionary.as_ref().map(|d| d.id);
        drop(s);
        drop(old);
        let output = work
            .build_with(&core.chunks, scratch, prefix, || {
                packed(core, dictionary.as_ref(), bottom, prefix)
            })
            .map_err(data_error)?;
        #[cfg(any(test, feature = "diagnostics"))]
        let (input_bytes, output_bytes) = output.work(&core.chunks);
        #[cfg(test)]
        {
            let hook = core.after_build.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut s = self.lock();
        #[cfg(test)]
        self.run_under_lock();
        let State {
            planner, spaces, ..
        } = &mut *s;
        let retired = if let Some(space) = spaces.get_mut(&id) {
            let replaced = space
                .catalog
                .finish(planner, piece, output)
                .map_err(catalog_error)?;
            self.show(id, &space.catalog);
            core.gates.dir_version.fetch_add(1, Ordering::Release);
            let dict_raced =
                piece.kind != Kind::Merge && space.context.active().map(|d| d.id) != captured;
            #[cfg(any(test, feature = "diagnostics"))]
            {
                #[cfg(feature = "diagnostics")]
                if let Some(job) = &replaced.1 {
                    core.resources
                        .merge_busy_ns
                        .fetch_add(job.elapsed_ns(), Ordering::Relaxed);
                }
                s.status.input_bytes += input_bytes;
                s.status.output_bytes += output_bytes;
            }
            s.status.compactions += 1;
            if replaced.1.is_some()
                && piece.kind != Kind::Merge
                && core.encoding.codec == Codec::Zstd
            {
                s.train_check.insert(id);
                // Only the last piece exposes the stripe. An earlier piece
                // may have used a different dictionary even if this one did not.
                if dict_raced || piece.of > 1 {
                    s.refresh_stale(id);
                }
            }
            s.schedule_tidy(id);
            s.status.busy = true;
            Some(replaced)
        } else {
            planner.give_back(piece);
            None
        };
        self.changed(&mut s);
        drop(s);
        if retired.is_some() {
            core.evict_reader_caches();
            #[cfg(test)]
            if piece.kind == Kind::Fold {
                let hook = self.after_fold_publish.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
        }
        drop(retired);
        Ok(())
    }

    #[cfg(test)]
    fn run_under_lock(&self) {
        let hook = self.under_lock.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    fn changed(&self, s: &mut State) {
        if s.is_idle() {
            // The last piece can leave a reservation or training behind.
            // Count the pass once at the actual transition to idle.
            if std::mem::take(&mut s.status.busy) {
                s.status.passes += 1;
            }
            self.done.notify_all();
            // The last gather may have scheduled an earlier deadline
            // than the one another worker is sleeping on.
            if s.timer && !s.tidies.is_empty() {
                self.work.notify_all();
            }
        } else if s.has_work() {
            self.work.notify_all();
        }
    }

    fn flush(&self, core: &Core, piece: Piece) -> Result<(), CompactionError> {
        #[cfg(test)]
        core.cohorts.wait_unpaused();
        let (cohort, plan) = self.cut_table(piece);
        let slice = plan
            .build(core, &cohort, piece.index as usize)
            .map_err(data_error)?;
        drop(cohort);
        let mut s = self.lock();
        let State {
            planner, tables, ..
        } = &mut *s;
        let Built::Slices(_, slices) = &mut tables.get_mut(&piece.job).unwrap().built else {
            unreachable!("a claimed slice keeps its table from being whole");
        };
        slices.insert(piece.index, slice);
        if !planner.finish_slice(piece) {
            // No cohort can publish yet. At most one additional worker
            // may now work ahead, and this worker asks again immediately.
            return Ok(());
        }
        let slices: Vec<_> = slices.values().cloned().collect();
        drop(s);
        let (held, batches) = flush::assemble(&core.chunks, &slices);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe_flush(core);
        #[cfg(test)]
        {
            let hook = self.before_flush_publish.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.publish(core, piece.job, held, batches);
        Ok(())
    }

    /// The table of a slice and the plan to build it by, which the first
    /// worker makes while the other slices are held back.
    fn cut_table(&self, piece: Piece) -> (Arc<Cohort>, Arc<flush::Plan>) {
        let s = self.lock();
        let table = &s.tables[&piece.job];
        let cohort = table.cohort.clone();
        if let Built::Slices(plan, _) = &table.built {
            return (cohort, plan.clone());
        }
        drop(s);
        let bounds = flush::Bounds::choose(&cohort, piece.of);
        let mut s = self.lock();
        let plan = Arc::new(bounds.install(&mut s));
        let table = s.tables.get_mut(&piece.job).unwrap();
        table.built = Built::Slices(plan.clone(), BTreeMap::new());
        s.planner.preparing(piece, false);
        drop(s);
        self.work.notify_all();
        (cohort, plan)
    }

    /// Hands over an assembled table, and publishes every table that has only
    /// published ones before it.
    fn publish(&self, core: &Core, id: Id, held: Vec<Flushed>, batches: flush::Batches) {
        let mut shared = core.write_shared();
        // Only totals change in the shared metadata. A panic must not poison
        // it as well: readers need it.
        let exchange = || self.exchange(core, &mut shared, id, held, batches);
        let outcome = catch_unwind(AssertUnwindSafe(exchange));
        drop(shared);
        let replaced = outcome.unwrap_or_else(|panic| resume_unwind(panic));
        if !replaced.released.is_empty() {
            core.evict_reader_caches();
            #[cfg(test)]
            {
                let hook = core.after_flush_publish.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
        }
    }

    fn exchange<'a>(
        &self,
        core: &'a Core,
        shared: &mut SharedState,
        id: Id,
        held: Vec<Flushed>,
        batches: flush::Batches,
    ) -> Replaced<'a> {
        let mut s = self.lock();
        #[cfg(test)]
        self.run_under_lock();
        let table = s.tables.get_mut(&id).unwrap();
        let Built::Slices(plan, _) = &table.built else {
            unreachable!("a table is assembled once");
        };
        let whole = Built::Whole(plan.clone(), batches);
        let slices = std::mem::replace(&mut table.built, whole);
        let mut retired = vec![];
        let mut released = vec![];
        let mut discarded = vec![];
        let mut refresh = vec![];
        let mut hold = vec![];
        for published in s.planner.flushed(id, held) {
            let table = s.tables.remove(&published.table).unwrap();
            let Built::Whole(plan, batches) = table.built else {
                unreachable!("the planner publishes assembled tables");
            };
            plan.publish_bounds(&mut s);
            let mut report = FlushReport {
                tables: table.cohort.tables().count(),
                records: table.cohort.tables().map(|t| t.len()).sum(),
                ..Default::default()
            };
            for (id, size, part, batch) in batches {
                let Some(space) = s.spaces.get_mut(&id) else {
                    discarded.push(batch);
                    continue;
                };
                let stripe = published
                    .extended
                    .binary_search_by_key(&id, |e| e.0)
                    .ok()
                    .map(|i| published.extended[i].1);
                report.add(part);
                if core.encoding.codec == Codec::Zstd {
                    space.context.arrive(size);
                }
                retired.push(
                    space
                        .catalog
                        .flush(id, published.table, stripe, batch)
                        .expect("planner and catalog agree"),
                );
                self.show(id, &space.catalog);
                if core.encoding.codec == Codec::Zstd {
                    if stripe.is_none()
                        && dictionaries::due(&space.context, &space.catalog.pin(), false).is_some()
                    {
                        hold.push(id);
                    }
                    s.train_check.insert(id);
                }
                if stripe.is_some() {
                    refresh.push(id);
                }
            }
            shared.flushed_bytes = shared.flushed_bytes.wrapping_add(report.run_bytes as u64);
            shared.flushes = shared.flushes.wrapping_add(1);
            shared.flush_totals.add(report);
            // Invalidate before removing the frozen table. Readers that
            // miss it must already see the new picture generation.
            core.gates.dir_version.fetch_add(1, Ordering::Release);
            let release = core.cohorts.publish(&table.cohort);
            self.published.store(table.through, Ordering::Release);
            for t in table.cohort.tables() {
                t.retire();
                shared.retire(t.retained_credit());
            }
            released.push((table.cohort, release));
        }
        for id in hold {
            s.planner.set_hold_gather(id, true);
        }
        for id in refresh {
            s.refresh_stale(id);
            s.schedule_tidy(id);
        }
        self.changed(&mut s);
        Replaced {
            _slices: slices,
            _pictures: retired,
            _discarded: discarded,
            released,
        }
    }
}

fn packed<'a>(
    core: &Core,
    dictionary: Option<&'a Arc<SharedDictionary>>,
    bottom: bool,
    prefix: crate::PrefixFilter,
) -> RunBuilder<'a> {
    let mut builder =
        RunBuilder::in_pool(core.encoding, core.target_block_compressed, &core.chunks);
    builder.set_dictionary(dictionary);
    builder.prefix_filter(prefix, bottom);
    if prefix != crate::PrefixFilter::None {
        builder.bound_prefix_blocks();
    }
    if bottom {
        builder.limit_filter_build_bytes(0);
        if core.memory_limit.is_some() {
            builder.split_bottom_keys();
        }
    } else if let Some(limit) = core.memory_limit {
        // Even a small upper file can span the bottom. Let a merge
        // compare heads without decoding values when its compressed
        // keys exceed the usual share of the stored target.
        builder.split_any_keys();
        // Allow eight bytes per hash and two for the ten filter bits,
        // plus one block for rounding. If the hashes outgrow this budget
        // the file safely falls back to unfiltered reads.
        builder.limit_filter_build_bytes(filter_workspace(limit).saturating_sub(64) / 10 * 8);
    }
    builder
}

fn data_error(e: waiting::Error) -> CompactionError {
    match e {
        waiting::Error::Read(e) => CompactionError::Read(e),
        waiting::Error::Build(_) => CompactionError::Stale,
    }
}
fn catalog_error(e: catalog::Error) -> CompactionError {
    match e {
        catalog::Error::Stale => CompactionError::Stale,
        catalog::Error::Data(e) => data_error(e),
    }
}

pub(super) fn start(
    core: Arc<Core>,
    _index: usize,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    // Exercise cleanup with siblings already running.
    #[cfg(test)]
    if _index + 1 == core.background_threads
        && worker::tests::FAIL_SPAWN.with(|fail| fail.replace(false))
    {
        return Err(std::io::Error::other("injected spawn failure"));
    }
    std::thread::Builder::new()
        .name("tessera-wave".into())
        .spawn(move || core.waves.run(&core))
}
