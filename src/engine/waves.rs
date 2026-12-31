//! The background pool. Its workers share one [`Planner`], which decides what
//! to do next. This file says when a worker asks it, runs what it offers and
//! deals with failures. [`State`] is all there is to know about the pool at a
//! moment: its [`Mode`], every frozen [`Table`], every keyspace, and the watch
//! over the active table ([`Tail`]).
//!
//! Lock order is writer stripes, shared metadata, pool, cohort queue. A worker
//! never holds the pool while choosing cuts, building a file, training a
//! dictionary or releasing a replaced picture.
//!
//! Workers can wait for other workers or a deadline. With no work in flight
//! and too little room they can park. Publication, parking and failures
//! wake writers to check progress and admission again.
//!
//! An ordinary build failure can return its claim and pause the pool until
//! a writer observes the error. A panic in scheduling can break the pool
//! permanently. In that case even a checkpoint cannot rely on the schedule.

use super::*;
use crate::ledger::Account;
use crate::run::{DictionaryContext, RunBuilder, SharedDictionary, waiting};
use catalog::{Catalog, Picture};
use cohorts::Cohort;
use memory::{Budget, filter_workspace, scratch_bytes};
use planner::{Flushed, Id, Kind, Limits, Piece, Planner, Writers};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Condvar, LockResult};
use std::time::{Duration, Instant};

mod flush;
mod memory;
mod persist;
mod table;
mod tail;
pub(super) use persist::Snapshot as Checkpoint;
use table::{Built, Table};
use tail::{TAIL_PERIOD, Tail, TailWatch};
#[cfg(test)]
mod tests;

impl Pool {
    pub(super) fn new(options: &Options, chunks: &ChunkPool) -> (Box<Self>, usize) {
        let mut limits = Limits::new(options.memtable_size as u64, options.background_threads);
        let budget = options.memory_limit.map(|limit| {
            let share = (limit / 12).min(320 << 20);
            let deletes = (limit / 64).clamp(512 << 10, 8 << 20).min(limit / 16);
            chunks.limit_arena(limit, STRIPES);
            chunks.ledger().configure_limits(
                share,
                0,
                Some(limit),
                deletes,
                chunks.reserve_limit(),
            );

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
                pacing: AtomicU64::new(0),
                published: AtomicU64::new(0),
                pictures: Mutex::default(),
                tail_period: TAIL_PERIOD,
                tail_armed: AtomicBool::new(false),
                #[cfg(test)]
                hooks: Default::default(),
                state: Mutex::new(State {
                    planner: Planner::new(limits),
                    directory: chunks.ledger().charge(Account::Directory, 0),
                    tables: BTreeMap::new(),
                    spaces: BTreeMap::new(),
                    deadlines: std::collections::BTreeSet::new(),
                    tidies: std::collections::BTreeSet::new(),
                    train_check: std::collections::BTreeSet::new(),
                    deferred: BTreeMap::new(),
                    training: false,
                    issued: 0,
                    reserved: 0,
                    mode: Mode::Working,
                    tail: Tail::Off,
                    alarm: None,
                    #[cfg(test)]
                    frozen_time: None,
                    stop: false,
                    status: worker::BackgroundStatus::default(),
                }),
            }),
            tables,
        )
    }
}

pub(super) struct Pool {
    budget: Option<Budget>,
    relief: Mutex<()>,
    large: Mutex<()>,
    #[cfg(test)]
    pub(super) hooks: hooks::PoolHooks,
    state: Mutex<State>,
    /// Every catalog's current picture, for readers: they never wait for the
    /// scheduler, which plans and publishes under the lock of `state`. This
    /// one is held for a few pointers, and may be taken with that one held.
    pictures: Mutex<Pictures>,
    /// Wakes a worker: there is something to do, or a new deadline.
    work: Condvar,
    /// Gather pacing the active table, or zero. Changes under the pool
    /// lock. A writer checks this before it joins either queue.
    pacing: AtomicU64,
    /// Wakes writers that wait for memory or progress, and pool waiters.
    done: Condvar,
    /// All writes through this sequence are in the catalogs.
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

struct State {
    planner: Planner,
    directory: crate::ledger::Charge,
    tables: BTreeMap<Id, Table>,
    spaces: BTreeMap<u32, Space>,
    /// When to ask whether each keyspace has fallen silent.
    deadlines: std::collections::BTreeSet<(Instant, u32)>,
    /// When each quiet keyspace has earned its last fold.
    tidies: std::collections::BTreeSet<(Instant, u32)>,
    /// Keyspaces to ask whether a dictionary training is due, one at a time.
    train_check: std::collections::BTreeSet<u32>,
    /// One more look per keyspace when the pool has its writer room back.
    deferred: BTreeMap<u32, usize>,
    training: bool,
    /// Bytes requested since the pacing gather was chosen.
    issued: usize,
    /// Memory set aside for the tasks under way, beside what they have charged
    /// already. Kept until retired pictures and the worker's scratch have dropped.
    reserved: usize,
    mode: Mode,
    tail: Tail,
    /// The next time that a sleeping worker wakes up by itself.
    alarm: Option<Instant>,
    #[cfg(test)]
    frozen_time: Option<Instant>,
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
    /// could free some. Workers look again when a writer, a dropped keyspace
    /// or a deadline wakes them.
    Parked,
    /// A task failed. None is begun until a writer or `settle` resumes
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

pub(super) struct Space {
    catalog: Catalog,
    context: Arc<DictionaryContext>,
    prefix: Arc<AtomicU64>,
    live: Arc<AtomicBool>,
    /// The highest key in the catalog and in the tables cut so far. A table
    /// wholly above it can extend the last stripe.
    high: Option<Vec<u8>>,
    /// The same without tables that are still to be published. It belongs to
    /// the pinned picture, and counts deletes that produced no file.
    published_high: Option<Vec<u8>>,
    /// Set from a write until the keyspace has fallen silent.
    silence: Option<Silence>,
    /// Set while its last fold waits: when it is paid, and for how many bytes.
    tidy: Option<(Instant, u64)>,
}

/// A new cohort restarts the watch. Activity in other keyspaces can
/// postpone a quiet space only until this watch expires.
struct Silence {
    at: Instant,
    deferred: bool,
}

impl Space {
    fn prefix_rule(&self) -> crate::PrefixFilter {
        crate::PrefixFilter::from_tag(self.prefix.load(Ordering::Acquire))
            .expect("valid prefix rule")
    }
}

/// What a publication replaced. Dropping it can take long, so it outlives
/// the locks. The guards go last: they tell that the tables are gone.
#[derive(Default)]
struct Replaced<'a> {
    pictures: Vec<Arc<Picture>>,
    _job: Option<catalog::Active>,
    slices: Option<Built>,
    discarded: Vec<catalog::Batch>,
    tables: Vec<(Arc<Cohort>, cohorts::ReleaseGuard<'a>)>,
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

/// A keyspace without writes for so long gets its waiting records gathered.
const SILENCE: Duration = Duration::from_secs(1);

impl State {
    /// The live catalog entries and the planner map that indexes them.
    fn refresh_directory(&mut self) {
        let entry = size_of::<(u32, Space)>() + size_of::<(u32, Arc<Picture>)>();
        self.directory
            .resize(self.spaces.len() * entry + self.planner.space_bytes());
    }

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
            self.refresh_directory();
        }
        let space = self.spaces.get_mut(&id).unwrap();
        let previous = space.silence.replace(Silence {
            at: now + SILENCE,
            deferred: false,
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

    fn quiet(&mut self, now: Option<Instant>, tail_pending: bool) {
        while let Some(&(deadline, id)) = self.deadlines.first() {
            if now.is_some_and(|now| deadline > now) {
                break;
            }
            self.deadlines.pop_first();
            let space = self.spaces.get_mut(&id).unwrap();
            let mut watch = space.silence.take().unwrap();
            // Give the active tail one chance to join the last gather.
            // The watch may first notice silence on its next check, then
            // needs a full tail period. Bound the delay even if other
            // keyspaces keep writing into the same table.
            if let Some(now) = now
                && tail_pending
                && !watch.deferred
            {
                watch.deferred = true;
                watch.at = now + SILENCE + TAIL_PERIOD;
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

    fn at_rest(&self, own: usize) -> bool {
        self.reserved == own
            && self.deadlines.is_empty()
            && self.tables.is_empty()
            && matches!(self.tail, Tail::Off)
    }

    fn next_training(&self) -> Option<u32> {
        self.train_check.first().copied().or_else(|| {
            if self.at_rest(0) {
                self.deferred.keys().next().copied()
            } else {
                None
            }
        })
    }

    fn is_idle(&self) -> bool {
        self.reserved == 0
            && !matches!(self.tail, Tail::Checking)
            && (self.parked()
                || self.planner.idle() && !self.training && self.next_training().is_none())
    }

    /// Whether a worker could begin something, memory permitting.
    fn has_work(&self) -> bool {
        self.planner.ready() || !self.training && self.next_training().is_some()
    }

    /// Whether a deadline comes before anyone wakes up.
    fn unwatched(&self) -> Option<Instant> {
        #[cfg(test)]
        if self.frozen_time.is_some() {
            return None;
        }
        let deadline = self.earliest_deadline()?;
        (self.alarm.is_none_or(|alarm| deadline < alarm)).then_some(deadline)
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

    fn refresh_stale(&mut self, core: &Core, id: u32) {
        // Recovered files keep their decoders. A raw builder can never
        // bring them into agreement with an active dictionary.
        if core.encoding.codec != Codec::Zstd {
            return;
        }
        let Some(space) = self.spaces.get(&id) else {
            return;
        };
        let active = space.context.current();
        let stale = space.catalog.pin().stale_dict_stripes(&active);
        self.planner.set_stale(id, &stale);
    }
}

impl Pool {
    /// Reserve a place by starting byte, once per request. A request
    /// larger than one share can pass as soon as its first byte fits.
    pub(super) fn pace(&self, core: &Core, charge: usize) {
        let id = self.pacing.load(Ordering::Acquire);
        if id == 0 {
            return;
        }
        let mut s = self.lock();
        if self.pacing.load(Ordering::Relaxed) != id {
            return;
        }
        let start = s.issued;
        s.issued = start.saturating_add(charge);
        #[cfg(feature = "diagnostics")]
        let mut wait = None;
        while self.pacing.load(Ordering::Relaxed) == id
            && !core.is_closing()
            && !s.stop
            && !s.failed()
            && s.planner
                .gather_allowance(id)
                .is_some_and(|limit| start >= limit)
        {
            #[cfg(feature = "diagnostics")]
            wait.get_or_insert_with(|| core.resources.waiting());
            s = usable(self.done.wait(s));
        }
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
        self.work.notify_one();
    }

    pub(super) fn check_writing(&self, core: &Core) -> Result<(), UpdateError> {
        if !core.cohorts.failed() {
            return Ok(());
        }
        self.check_locked(core, &mut self.lock())
    }

    fn check_locked(&self, core: &Core, s: &mut State) -> Result<(), UpdateError> {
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
        self.resume(core, s);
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
        let t = &cohort.table;
        let size = (t.memory().payload + t.len() * crate::run::RECORD_INPUT_OVERHEAD) as u64;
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
        if self.budget.is_none()
            && let Some(id) = s.planner.blocking_gather()
        {
            s.issued = 0;
            self.pacing.store(id, Ordering::Release);
        }
        s.tables.insert(
            job,
            Table {
                // Freeze still owns all writer stripes. All rows in this table
                // have a final stamp by this point.
                through,
                cohort,
                built: Built::Uncut,
            },
        );
        drop(s);
        self.work.notify_one();
    }

    /// The caller holds all writer stripes and shared metadata and
    /// has drained all older cohorts. Swap the pictures under a single
    /// lock so even a lock-free cut sees the entire batch or none of it.
    pub(super) fn ingest(
        &self,
        core: &Core,
        shared: &SharedState,
        batches: Vec<(u32, catalog::Batch)>,
    ) -> Result<(u64, Vec<Arc<Picture>>), UpdateError> {
        let _witness = Witness(self, core);
        let mut s = self.lock();
        // The pool can fail between the last admission and taking its
        // lock. Check under the lock before spending a sequence.
        self.check_locked(core, &mut s)?;
        if core.current_seq() == Clock::MAX {
            drop(s);
            panic!("{SEQUENCES}");
        }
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
            let stale = if core.encoding.codec == Codec::Zstd {
                space.context.arrive(size);
                let active = space.context.current();
                s.train_check.insert(id);
                batch.has_stale_run(&active)
            } else {
                false
            };
            let (table, stripe) = s.planner.ingest(id, size, above);
            let catalog = &mut s.spaces.get_mut(&id).unwrap().catalog;
            retired.push(
                catalog
                    .flush(id, table, stripe, batch)
                    .expect("ordered ingestion"),
            );
            next.push((id, catalog.pin()));
            if stale {
                // Training may already have refreshed the previous stripe
                // while the writer was building its extension.
                s.refresh_stale(core, id);
            }
        }
        let mut pictures = self.pictures.lock().unwrap();
        for (id, picture) in next {
            pictures.insert(id, picture);
        }

        // Pin steps 1 and 5. Only extend an unbroken published prefix.
        // A disjoint put may have taken an earlier sequence and still
        // need its table. Publish coverage after invalidating old pictures.
        core.gates.dir_version.fetch_add(1, Ordering::Release);
        let seq = core.clock.draw(1).expect(SEQUENCES);
        if self.published.load(Ordering::Relaxed) == seq - 1 {
            self.published.store(seq, Ordering::Release);
        }
        drop(pictures);
        s.unpark();
        self.work.notify_one();
        Ok((seq, retired))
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

    pub(super) fn remove(&self, core: &Core, id: u32) -> Option<Space> {
        let _witness = Witness(self, core);
        let mut s = self.lock();
        let space = s.spaces.remove(&id)?;
        let mut pictures = self.pictures.lock().unwrap();
        // Pin step 2. The caller holds shared through this removal.
        let old = pictures.live.remove(&id);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe_catalog(id, old.as_deref(), None);
        pictures.remember(old);
        drop(pictures);
        if matches!(s.mode, Mode::Broken) {
            return Some(space);
        }
        #[cfg(test)]
        self.hooks.under_lock.run(());
        s.planner.drop_space(id);
        s.refresh_directory();
        self.advance_writers(&s);
        s.train_check.remove(&id);
        s.deferred.remove(&id);
        if let Some((at, _)) = space.tidy {
            s.tidies.remove(&(at, id));
        }
        if let Some(watch) = &space.silence {
            s.deadlines.remove(&(watch.at, id));
        }
        self.work.notify_one();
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
            s.quiet(None, false);
            self.work.notify_one();
        }
        while !s.is_idle() && !s.failed() && !s.stop {
            s = usable(self.done.wait(s));
        }
        s.verdict()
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
        s.quiet(Some(at), false);
        drop(s);
        self.settle(core)?;
        Ok(self.lock().status.compactions > before)
    }

    /// Waits for the next task, or for the end.
    ///
    /// Whoever has something for the workers wakes one. A worker that takes a
    /// task wakes another if more is left to begin, or a deadline to watch.
    fn next(&self, core: &Core, scratch: &mut catalog::Scratch) -> Option<Task> {
        let mut rested = false;
        let mut s = self.lock();
        loop {
            if s.stop {
                return None;
            }
            if !s.failed()
                && let Some(task) = self.choose(core, &mut s, scratch)
            {
                let more = s.has_work() || s.unwatched().is_some();
                drop(s);
                if more {
                    self.work.notify_one();
                }
                return Some(task);
            }
            if !rested {
                // Hold no memory while asleep, and leave no active table
                // behind that writers filled during a flush. Then look again.
                drop(s);
                scratch.release();
                self.watch_tail(core);
                rested = true;
                s = self.lock();
                continue;
            }
            s = self.sleep(s);
        }
    }

    /// Sleeps until woken. The first deadline also ends the sleep of the last
    /// worker to see it, whatever else keeps that one from working.
    fn sleep<'a>(&self, mut s: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        let Some(at) = s.unwatched().filter(|_| !s.failed()) else {
            return usable(self.work.wait(s));
        };
        s.alarm = Some(at);
        let delay = at.saturating_duration_since(Instant::now());
        let woken = self.work.wait_timeout(s, delay);
        let mut s = usable(woken.map(|(s, _)| s).map_err(|poisoned| {
            let (s, _) = poisoned.into_inner();
            PoisonError::new(s)
        }));
        if s.alarm == Some(at) {
            s.alarm = None;
        }
        s
    }

    /// Takes on the most urgent task there is room for.
    fn choose(&self, core: &Core, s: &mut State, scratch: &mut catalog::Scratch) -> Option<Task> {
        let now = Instant::now();
        #[cfg(test)]
        let now = s.frozen_time.unwrap_or(now);
        if !s.deadlines.is_empty() || !s.tidies.is_empty() {
            let tail_pending = !matches!(s.tail, Tail::Off);
            s.quiet(Some(now), tail_pending);
        }
        if let Tail::Armed(watch) = s.tail
            && now >= watch.next_check
        {
            self.set_tail(s, Tail::Checking);
            return Some(Task::Tail(watch));
        }
        let mut drain = false;
        let mut defer = false;
        if let Some(b) = self.budget {
            let used = core.chunks.ledger().totals().used();
            let free = b.usable.saturating_sub(used);
            let left = free.saturating_sub(s.reserved);
            // Wait for promised build space before asking for a trial.
            // A flush must still be able to claim the next piece.
            if !s.training
                && !s.train_check.is_empty()
                && s.reserved != 0
                && left < dictionaries::FIRST_ROOM + b.training_reserve
            {
                #[cfg(test)]
                self.hooks.on_training_wait.run(());
                defer = true;
            }
            scratch.limit_gather(b.cache);
            if left < b.slot && s.has_work() {
                // Wait only for builds. A trainer already pays for its
                // workspace and can lend its slot to the last builder.
                if s.reserved > usize::from(s.training) * b.slot {
                    return None;
                }
                // With no sibling, let the output occupy the open
                // chunk and trim the cache before parking. Only a
                // partially filled last chunk can add more slack.
                let fixed = b.piece.max(crate::chunk::CHUNK_BYTES)
                    + scratch_bytes(core.target_block_compressed, core.memory_limit);
                drain = !s.tables.is_empty();
                if !drain && free < fixed {
                    s.mode = Mode::Parked;
                    self.done.notify_all();
                    return None;
                }
                scratch.limit_gather(b.cache.min(free.saturating_sub(fixed)));
            }
            s.unpark();
        }
        // One worker at most trains a dictionary, while others remain free
        // for flushes and merges, or when there is nothing else to do.
        let spare = s.planner.stop().is_none() && s.planner.running() + 1 < core.background_threads;
        let training = |s: &mut State| {
            let id = (!defer && !s.training).then(|| s.next_training())??;
            s.train_check.remove(&id);
            s.training = true;
            Some(Task::Train(id))
        };
        let piece = |s: &mut State| {
            let piece = if drain {
                s.planner.drain_table()
            } else {
                s.planner.claim()
            }?;
            let prepare = match s.planner.job_space(piece.job) {
                Some(id) => !s.spaces[&id].catalog.active(piece.job),
                None => matches!(s.tables[&piece.job].built, Built::Uncut),
            };
            if prepare {
                s.planner.preparing(piece, true);
            }
            Some(Task::Piece(piece))
        };
        let task = if spare && !drain {
            training(s).or_else(|| piece(s))
        } else {
            piece(s).or_else(|| training(s))
        }?;
        s.reserved += self.budget.map_or(0, |b| b.slot);
        Some(task)
    }

    fn run(&self, core: &Core) {
        let _witness = Witness(self, core);
        let mut scratch = catalog::Scratch::default();
        while let Some(task) = self.next(core, &mut scratch) {
            let mut charge = None;
            let mut claimed = Some(task);
            #[cfg(feature = "diagnostics")]
            let start = Instant::now();
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                let replaced = self.perform(core, task, &mut scratch, &mut charge)?;
                // The task is done, whatever dropping the old files does.
                claimed = None;
                if let Some(replaced) = replaced {
                    core.evict_reader_caches();
                    #[cfg(test)]
                    self.run_after_publication(core, task, &replaced);
                    drop(replaced);
                }
                Ok(())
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
                self.changed(&mut s);
            }
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(e)) => self.fail(core, claimed, BackgroundError::Failed(e)),
                Err(e) => {
                    let message = worker::message(&*e);
                    self.fail(core, claimed, BackgroundError::Panicked(message));
                }
            }
        }
    }

    /// Returns what a publication replaced.
    fn perform<'a>(
        &self,
        core: &'a Core,
        task: Task,
        scratch: &mut catalog::Scratch,
        charge: &mut Option<crate::ledger::Charge>,
    ) -> Result<Option<Replaced<'a>>, CompactionError> {
        let piece = match task {
            Task::Piece(piece) => piece,
            Task::Train(id) => {
                scratch.release_gather();
                self.train_space(core, id)?;
                return Ok(None);
            }
            Task::Tail(watch) => {
                scratch.release_gather();
                self.check_tail(core, watch);
                return Ok(None);
            }
        };
        #[cfg(test)]
        {
            if piece.kind == Kind::Flush && piece.index == 0 {
                core.hooks.before_flush_build.run(());
            }
            self.hooks.before.run(piece).unwrap_or(Ok(()))?;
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

    /// Puts a task back that is still claimed, and stops the pool until
    /// [`resume`](Self::resume).
    fn fail(&self, core: &Core, claimed: Option<Task>, error: BackgroundError) {
        let mut s = self.lock();
        if crate::COUNT_WORK {
            s.status.busy = false;
            s.status.passes += 1;
            s.status.failures += 1;
        }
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
            match claimed {
                Some(Task::Piece(piece)) => {
                    s.planner.preparing(piece, false);
                    s.planner.give_back(piece);
                }
                Some(Task::Train(id)) => {
                    s.training = false;
                    s.planner.set_hold_gather(id, false);
                }
                Some(Task::Tail(_)) => self.set_tail(&mut s, Tail::Off),
                None => {}
            }
            if telling {
                s.mode = Mode::Failed { error, first_panic };
            }
        }
        self.tell_failure(core);
    }

    /// Wakes all who wait for the pool, once its mode says that it failed.
    fn tell_failure(&self, core: &Core) {
        self.pacing.store(0, Ordering::Release);
        core.cohorts.set_failed(true);
        self.done.notify_all();
    }

    fn train_space(&self, core: &Core, id: u32) -> Result<(), CompactionError> {
        // Claim against one publication. A later flush must count towards
        // the next training even if this worker has yet to start sampling.
        let (job, at_rest) = {
            let mut s = self.lock();
            let at_rest = self.budget.is_some_and(|b| s.at_rest(b.slot));
            let retry = if at_rest {
                s.deferred.remove(&id)
            } else {
                None
            };
            let job = s.spaces.get(&id).and_then(|space| {
                // A published piece can still hold its dispatch slot while
                // dropping inputs. Its remaining bytes are already charged.
                let reserved = self.budget.map_or(0, |b| {
                    if at_rest {
                        // Keep a flush slot in case writes resume.
                        b.slot
                    } else {
                        (s.planner.running() * b.slot).saturating_add(b.training_reserve)
                    }
                });
                core.claim_training(
                    space.catalog.pin(),
                    space.context.clone(),
                    space.live.clone(),
                    space.silence.is_none(),
                    dictionaries::TrainingRoom {
                        reserved,
                        at_rest,
                        retry,
                    },
                )
            });
            (job, at_rest)
        };
        let claimed = job.is_some();
        let short = job.as_ref().and_then(|job| job.short);
        let changed = job.map_or(Ok(false), |job| core.train(job))?;
        let mut s = self.lock();
        s.training = false;
        // Much can arrive during a training. Gathers then wait for the next.
        let due = s.spaces.get(&id).is_some_and(|space| {
            let still = space.silence.is_none();
            (claimed || self.budget.is_some() && !at_rest)
                && dictionaries::due(&space.context, &space.catalog.pin(), still).is_some()
        });
        if !at_rest && self.budget.is_some() && s.spaces.contains_key(&id) {
            if let Some(bytes) = short {
                s.deferred.insert(id, bytes);
            } else if claimed {
                s.deferred.remove(&id);
            } else if due {
                s.deferred.insert(id, 0);
            }
        }
        let again = claimed && due;
        if again {
            s.train_check.insert(id);
        }
        s.planner.set_hold_gather(id, again);
        if changed {
            s.refresh_stale(core, id);
        }
        s.schedule_tidy(id);
        self.changed(&mut s);
        Ok(())
    }

    fn compact(
        &self,
        core: &Core,
        mut piece: Piece,
        scratch: &mut catalog::Scratch,
    ) -> Result<Option<Replaced<'static>>, CompactionError> {
        let mut s = self.lock();
        let Some(plan) = s.planner.plan(piece.job) else {
            s.planner.give_back(piece);
            self.changed(&mut s);
            return Ok(None);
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
                return Ok(None);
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
        let captured = space.context.current();
        let prefix = space.prefix_rule();
        drop(s);
        drop(old);
        let output = work
            .build_with(&core.chunks, scratch, prefix, &captured, |dictionary| {
                packed(core, dictionary, bottom, prefix)
            })
            .map_err(data_error)?;
        #[cfg(any(test, feature = "diagnostics"))]
        let (input_bytes, output_bytes) = output.work(&core.chunks);
        #[cfg(test)]
        core.hooks.after_build.run(piece);
        let mut s = self.lock();
        #[cfg(test)]
        self.hooks.under_lock.run(());
        let State {
            planner, spaces, ..
        } = &mut *s;
        let replaced = if let Some(space) = spaces.get_mut(&id) {
            let (picture, job) = space
                .catalog
                .finish(planner, piece, output)
                .map_err(catalog_error)?;
            self.show(id, &space.catalog);
            // Pin step 5. Invalidate a cached picture after the swap.
            core.gates.dir_version.fetch_add(1, Ordering::Release);
            let dict_raced = piece.kind != Kind::Merge && !space.context.current().same(&captured);
            #[cfg(any(test, feature = "diagnostics"))]
            {
                #[cfg(feature = "diagnostics")]
                if let Some(job) = &job {
                    core.resources
                        .merge_busy_ns
                        .fetch_add(job.elapsed_ns(), Ordering::Relaxed);
                }
                s.status.input_bytes += input_bytes;
                s.status.output_bytes += output_bytes;
                s.status.compactions += 1;
            }
            if job.is_some() && piece.kind != Kind::Merge && core.encoding.codec == Codec::Zstd {
                s.train_check.insert(id);
                // Only the last piece exposes the stripe. An earlier piece
                // may have used a different dictionary even if this one did not.
                if dict_raced || piece.of > 1 {
                    s.refresh_stale(core, id);
                }
            }
            s.schedule_tidy(id);
            if crate::COUNT_WORK {
                s.status.busy = true;
            }
            Some(Replaced {
                pictures: vec![picture],
                _job: job,
                ..Replaced::default()
            })
        } else {
            planner.give_back(piece);
            None
        };
        self.changed(&mut s);
        Ok(replaced)
    }

    #[cfg(test)]
    fn run_after_publication(&self, core: &Core, task: Task, replaced: &Replaced<'_>) {
        let Task::Piece(piece) = task else { return };
        if !replaced.tables.is_empty() {
            core.hooks.after_flush_publish.run(());
        } else if piece.kind == Kind::Fold {
            self.hooks.after_fold_publish.run(());
        }
    }

    fn advance_writers(&self, s: &State) {
        let id = self.pacing.load(Ordering::Relaxed);
        if id != 0 {
            if s.planner.stop() != Some(planner::Stop::Waiting) || s.planner.plan(id).is_none() {
                self.pacing.store(0, Ordering::Release);
            }
            self.done.notify_all();
        }
    }

    fn changed(&self, s: &mut State) {
        self.advance_writers(s);
        if s.is_idle() {
            // The last piece can leave a reservation or training behind.
            // Count the pass once at the actual transition to idle.
            if crate::COUNT_WORK && std::mem::take(&mut s.status.busy) {
                s.status.passes += 1;
            }
            self.done.notify_all();
        } else if s.has_work() {
            // This worker still has to let go of what it replaced.
            self.work.notify_one();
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
