//! Schedule frozen tables and work on published rows. The caller supplies
//! sizes, worker availability and writer activity under the scheduler lock.
//! The planner tracks job IDs and estimates. The catalog holds the files.
//!
//! A flush can extend packed data directly or add a keyspace's sorted keys
//! and waiting values to the open wave. Key merges combine neighbouring
//! rows. A gather packs a sealed part into a stripe. A fold combines packed
//! stripes or rewrites one. An overlapping bulk write can join the queue
//! already packed.
//!
//! Flushed bytes pay for gathers and folds. Workers can run ahead of this
//! credit. [`Limits`] can stop further flushes if the work falls behind.
//! See the Workers section of `ARCHITECTURE.md` for priorities.
//!
//! The first claim proposes a piece count. The caller installs the actual
//! cuts and count before siblings start. Each piece replaces its input
//! interval at the same age. Return claims through [`Planner::finish_slice`],
//! [`Planner::finish`] or [`Planner::give_back`].

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

mod persist;
#[cfg(test)]
mod simulation;
#[cfg(test)]
mod tests;

/// Names a table, a job, and the run or stripe either leaves behind.
pub(super) type Id = u64;

/// Names a keyspace. Never reused.
pub(super) type SpaceId = u32;

/// Neighbouring key runs merged into one.
const MERGE_WIDTH: usize = 8;

/// Times a key is merged before it is gathered.
const MERGE_LEVELS: u8 = 2;

/// A fold replaces one interval at a time, but an input file crossing
/// its next cut stays charged in full. The background share (1/12) less
/// one more fold piece (1/48) leaves 1/16 for these files across all
/// stripes. Allow twice the mean for uneven cuts.
const GATHER_FILES: u64 = 2 * 16;

/// Tables' worth of input in one piece of any other job: small enough that a
/// worker is free again soon, large enough that a piece of a full wave reads
/// several pages from each of its tables.
const PIECE_TABLES: u64 = 4;

/// Two waves together can reserve a quarter of the raw store, subject to
/// the table floor and the limits on waiting files.
const WAVE_SHARE: u64 = 8;

/// Writers owe this fraction more than would end a gather or fold just in
/// time. Pieces are uneven: without it writers stop for the last of them.
const SURCHARGE: u64 = 16;

/// A third of the stripes may be dead before writers pay to free it, and they
/// pay three bytes for each one written: until the fold ends, what is written
/// may be as dead as what it removes.
const RECLAIM_RATE: u64 = 3;

/// Stripes that newer data may leave before they are folded: many while
/// writers press, since a wider fold saves whole compressions of a large
/// store, fewer for the sake of reads while workers keep up with them.
const PRESSING_WIDTH: usize = 64;
const FOLD_WIDTH: usize = 16;
/// A fold this wide needs no credit at rest. This keeps the stripes few
/// however many small bursts have spent it.
const QUIET_WIDTH: usize = 4;

/// Ceilings, and the table size that everything is measured in.
#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    /// Workers that ask for pieces.
    pub(super) workers: usize,
    /// Raw bytes of a full table.
    pub(super) table: u64,
    /// Tables that may await or undergo their flush before writers wait.
    pub(super) tables: usize,
    /// Pieces a full table is flushed in.
    pub(super) slices: u64,
    /// Maximum raw piece and waiting-file reservation with a memory budget.
    pub(super) piece: u64,
    pub(super) reservation: u64,
    /// Tables in a full wave. Flushes pause while two waves wait.
    pub(super) wave: usize,
    /// Earlier cut for cohorts whose records can fill ordinary pages.
    pub(super) full_pages: usize,
    /// Key runs in a keyspace's part of the open wave at which flushes pause.
    pub(super) runs: usize,
    /// Newer stripes needed to fold an older one under sustained pressure.
    pub(super) stripes: usize,
}

impl Limits {
    pub(super) fn new(table: u64, workers: usize) -> Self {
        Self {
            workers,
            table,
            // One cohort flushes while the next covers its last slow slice.
            tables: 2,
            // Every worker finds a slice while the oldest table is finished.
            slices: workers.max(16) as u64,
            piece: u64::MAX,
            reservation: u64::MAX,
            wave: 1024,
            full_pages: usize::MAX,
            // A wave at rest has 30, and more are in merges the faster
            // tables come.
            runs: 48 + workers / 2,
            stripes: PRESSING_WIDTH,
        }
    }

    /// Raw input bytes that may wait for a gather before flushes pause.
    fn most_waiting(&self) -> u64 {
        // A valid table budget can exceed the addressable space for a
        // whole wave. The ceiling must never wrap below a small flush.
        (2 * self.wave as u64).saturating_mul(self.table)
    }

    /// Up to one record per byte of table budget, independent of compression.
    fn wave_records(&self) -> u64 {
        self.table
    }

    /// Reservation for keys, references and encoded value pages in one wave.
    fn wave_cost(&self) -> u64 {
        (self.most_waiting() / 32).max(1)
    }
}

/// How hard a keyspace is being written, judged by the caller.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Writers {
    /// Writers could keep the workers busy. Hold back speculative work.
    /// Always so while a writer of the keyspace waits.
    Pressing,
    /// Workers finished the preceding work before the next table arrived.
    Light,
    /// Nothing was written for a while and the table's tail is flushed or on
    /// its way: nothing is left waiting.
    #[default]
    Still,
}

/// What keeps writers from handing over another table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    /// Its predecessors are being flushed.
    Tables,
    /// A keyspace has too many key runs.
    Runs,
    /// Too much waits for a gather.
    Waiting,
    /// A keyspace has too many stripes.
    Stripes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum Kind {
    /// A table into one key run per keyspace.
    Flush,
    /// Key runs into one, values untouched.
    Merge,
    /// A sealed part into a stripe.
    Gather,
    /// Stripes into one.
    Fold,
}

/// One worker's share of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct Piece {
    pub(super) kind: Kind,
    pub(super) job: Id,
    pub(super) index: u32,
    pub(super) of: u32,
}

/// What a completed table holds for one keyspace.
#[derive(Clone, Copy, Debug)]
pub(super) struct Flushed {
    pub(super) space: SpaceId,
    pub(super) size: u64,
    /// Reservation of fresh waiting files (zero for packed extensions).
    pub(super) waiting_cost: u64,
    /// Estimated reduction from packing this keyspace's files together.
    pub(super) saving: u64,
    /// Records that a gather may need to visit.
    pub(super) records: u64,
    /// Every key lies above all older keys of the keyspace, deleted ones
    /// included, so whole records were written and they extend a stripe.
    pub(super) above: bool,
}

/// A table that left its place above the key runs.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Published {
    pub(super) table: Id,
    /// Where its records lay above all older keys, the stripe they now belong
    /// to: the newest, or a new one named after the table. Elsewhere they are
    /// a key run named after the table.
    pub(super) extended: Vec<(SpaceId, Id)>,
}

/// The pieces of a job and where each stands.
#[derive(Debug)]
struct Pieces {
    of: u32,
    /// Pieces from here on were never claimed.
    next: u32,
    /// Claimed and given back.
    returned: Vec<u32>,
    unfinished: u32,
    preparing: bool,
}

impl Pieces {
    fn new(size: u64, piece: u64) -> Self {
        let of = size.div_ceil(piece.max(1)).clamp(1, u64::from(u32::MAX)) as u32;
        Self {
            of,
            next: 0,
            returned: Vec::new(),
            unfinished: of,
            preparing: false,
        }
    }

    fn claim(&mut self) -> Option<u32> {
        self.returned.pop().or_else(|| {
            let index = self.next;
            (index < self.of).then(|| {
                self.next += 1;
                index
            })
        })
    }

    fn claimable(&self) -> bool {
        self.next < self.of || !self.returned.is_empty()
    }

    /// No worker has seen a piece yet.
    fn untouched(&self) -> bool {
        self.next == 0
    }
}

/// A merge, gather or fold reserves these neighbours until the last piece.
/// The scheduler, workers and catalog share this identity even after a retry.
#[derive(Debug)]
pub(super) struct Plan {
    pub(super) id: Id,
    pub(super) space: SpaceId,
    pub(super) kind: Kind,
    pub(super) inputs: Vec<Id>,
    /// No older row can contain any of these keys.
    pub(super) bottom: bool,
}

#[derive(Debug)]
struct Job {
    plan: Arc<Plan>,
    /// Logical input bytes, including the fixed charge per record.
    size: u64,
    lane: Lane,
    /// Bytes flushed while writers pay for all of it.
    due: u64,
    pieces: Pieces,
    output: u64,
    replaced: u64,
}

impl Job {
    /// Input of the pieces not yet finished.
    fn left(&self) -> u64 {
        self.share(self.pieces.unfinished)
    }

    fn share(&self, pieces: u32) -> u64 {
        (u128::from(self.size) * u128::from(pieces) / u128::from(self.pieces.of)) as u64
    }
}

/// What a job waits among.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lane {
    Merges,
    Gathers,
    /// Folds that writers pay for.
    Folds,
    /// Folds that only tidy up.
    Tidy,
}

/// The jobs of a lane with a piece to claim, first come first served, and
/// what writers owe them.
#[derive(Debug, Default)]
struct Queue {
    jobs: VecDeque<Id>,
    /// Bytes of work due; negative once workers are ahead.
    owed: i64,
}

impl Queue {
    /// Takes a job out, usually the first. An empty queue is owed nothing.
    fn remove(&mut self, job: Id) {
        if let Some(at) = self.jobs.iter().position(|&id| id == job) {
            self.jobs.remove(at);
        }
        if self.jobs.is_empty() {
            self.owed = 0;
        }
    }
}

/// A table on its way to key runs.
#[derive(Debug)]
struct Table {
    id: Id,
    size: u64,
    pieces: Pieces,
    /// Present after assembly, in keyspace order.
    held: Option<Vec<Flushed>>,
}

#[derive(Debug)]
struct Run {
    id: Id,
    /// Merges its keys went through.
    level: u8,
    size: u64,
    /// The merge that has claimed it.
    merge: Option<Id>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Stage {
    /// Takes new key runs, or waits for merges of its runs to end.
    #[default]
    Collecting,
    Gathering(Id),
    /// Gathered, behind an older part that is not.
    Gathered {
        stripe: Stripe,
        replaced: u64,
    },
}

/// One keyspace's share of a wave, oldest key run first.
#[derive(Debug, Default)]
struct Part {
    stage: Stage,
    runs: Vec<Run>,
    /// Tables it has data from.
    tables: usize,
    size: u64,
    /// Held until the whole gather ends, even if merges eliminate records.
    cost: u64,
    saving: u64,
    records: u64,
}

/// The open parts of all keyspaces, and what they hold together. A part that
/// is sealed or dropped takes its share with it.
#[derive(Debug, Default, PartialEq)]
struct Wave {
    spaces: BTreeSet<SpaceId>,
    size: u64,
    cost: u64,
    records: u64,
}

impl Wave {
    fn remove(&mut self, space: SpaceId, part: &Part) {
        if self.spaces.remove(&space) {
            self.size -= part.size;
            self.cost -= part.cost;
            self.records -= part.records;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stripe {
    id: Id,
    size: u64,
    /// Raw bytes in this stripe encoded with an older dictionary or none.
    stale: u64,
}

/// The fold a keyspace has open. Its stripes keep their places until it ends.
#[derive(Debug)]
struct Fold {
    job: Id,
    stripes: Range<usize>,
    reason: Reason,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    /// Fewer stripes, whenever workers have nothing else to do.
    Tidy,
    /// There are too many stripes, so writers pay.
    Stripes,
    /// A third of what the stripes hold is dead, so writers pay, and more.
    Space,
}

impl Reason {
    fn lane(self) -> Lane {
        match self {
            Self::Tidy => Lane::Tidy,
            Self::Stripes | Self::Space => Lane::Folds,
        }
    }
}

/// Everything below the tables in one keyspace. A key's newest version is in
/// the first place that has it: `open`, `sealed` from the back, then `stripes`
/// from the back.
#[derive(Debug, Default)]
struct Space {
    writers: Writers,
    stripes: Vec<Stripe>,
    sealed: VecDeque<Part>,
    open: Part,
    fold: Option<Fold>,
    /// Bytes in stripes that newer stripes replace or delete.
    dead: u64,
    /// Unspent input available for early folds, including dictionary refresh.
    credit: u64,
    /// The ceiling it is at.
    stop: Option<Stop>,
    /// Defer opening a gather while initial dictionary training is in flight
    /// and no flush ceiling is active.
    hold_gather: bool,
}

impl Space {
    // A byte of new data can fold itself with up to two older bytes.
    fn earn(&mut self, bytes: u64) {
        self.credit = self.credit.saturating_add(bytes.saturating_mul(3));
    }

    /// The last pass may also replace an outdated dictionary. Charge all
    /// of a stripe even when a single-input fold can pass some files through.
    fn final_pass(&self) -> bool {
        self.writers == Writers::Still
            && self.sealed.is_empty()
            && (self.stripes.len() > 1 || self.stripes.first().is_some_and(|s| s.stale > 0))
    }

    fn packed(&self) -> u64 {
        self.stripes.iter().map(|stripe| stripe.size).sum()
    }

    fn fold_width(&self, limits: &Limits) -> usize {
        match self.writers {
            Writers::Pressing => limits.stripes,
            // Let the last gathers join the same pass as the backlog. A
            // narrower fold now would be repeated once they end.
            Writers::Still if !self.sealed.is_empty() => limits.stripes,
            Writers::Light | Writers::Still => FOLD_WIDTH,
        }
    }

    /// How much may be flushed until a fold of `size` bytes has to end.
    fn due(&self, reason: Reason, size: u64, limits: &Limits) -> u64 {
        let due = match reason {
            Reason::Tidy => size,
            // Flushes pause once as many stripes again lie above it. The
            // newer half are fresh from a gather, unlike the oldest, which
            // earlier folds left behind, and tell the size of those to come.
            Reason::Stripes => {
                let half = self.fold_width(limits) / 2;
                let newest = self.stripes.iter().rev().take(half);
                2 * newest.map(|stripe| stripe.size).sum::<u64>()
            }
            Reason::Space => size / RECLAIM_RATE,
        };
        due.min(size).max(1)
    }

    /// Take the widest qualifying suffix. Before a size-triggered fold,
    /// the preceding stripe (if any) outweighs the entire suffix. The next
    /// size-triggered fold involving its output must at least double it,
    /// whether it starts at the output or reaches farther back.
    fn choose_fold(&self, limits: &Limits) -> Option<(Range<usize>, Reason)> {
        let count = self.stripes.len();
        let mut suffix = self.packed();
        if count > 1 && self.dead >= suffix.div_ceil(RECLAIM_RATE) {
            return Some((0..count, Reason::Space));
        }
        if self.final_pass() && suffix <= self.credit {
            return Some((0..count, Reason::Tidy));
        }

        let quiet = self.writers == Writers::Still && self.sealed.is_empty();
        for (at, stripe) in self.stripes.iter().enumerate() {
            let newer = suffix - stripe.size;
            let width = count - at;
            if width > self.fold_width(limits) && newer >= stripe.size {
                return Some((at..count, Reason::Stripes));
            }
            // At rest accept narrower folds, spending credit for any
            // that combine less than an old stripe's worth of new data.
            if quiet
                && (width >= QUIET_WIDTH && newer >= stripe.size
                    || suffix <= self.credit && newer >= stripe.size.div_ceil(2))
            {
                return Some((at..count, Reason::Tidy));
            }
            suffix = newer;
        }
        None
    }

    fn at_ceiling(&self, limits: &Limits) -> Option<Stop> {
        // A running fold can accumulate one more group above it. Until
        // claimed, the fold itself keeps growing as its suffix is repicked.
        let full = self.fold.as_ref().is_some_and(|fold| {
            self.stripes.len() - fold.stripes.end > self.fold_width(limits)
                || fold.stripes.len() > 2 * self.fold_width(limits)
        });
        if self.open.runs.len() >= limits.runs {
            Some(Stop::Runs)
        } else if full || self.sealed.len() > FOLD_WIDTH {
            // A late first gather can hold back many completed stripes.
            // Those no longer reserve waiting bytes, but all appear at once.
            Some(Stop::Stripes)
        } else {
            None
        }
    }
}

#[derive(Debug)]
pub(super) struct Planner {
    limits: Limits,
    last_id: Id,
    /// Oldest first.
    tables: VecDeque<Table>,
    spaces: HashMap<SpaceId, Space>,
    jobs: HashMap<Id, Job>,
    /// One for each [`Lane`].
    queues: [Queue; 4],
    wave: Wave,
    /// Waiting reservation in all unfinished parts, the open ones included.
    waiting_cost: u64,
    /// Sampled savings follow the reservation until the last gather piece.
    saving: u64,
    /// Bound gather work separately, even if the waiting files are tiny.
    waiting_records: u64,
    /// Raw bytes in all published stripes.
    packed: u64,
    /// Bytes in key runs and their values, of all keyspaces.
    waiting: u64,
    /// Pieces with a worker.
    running: usize,
    /// Keyspaces whose writers press.
    pressing: usize,
    /// Keyspaces at each ceiling.
    many_runs: usize,
    many_stripes: usize,
}

impl Planner {
    pub(super) fn new(limits: Limits) -> Self {
        let width = MERGE_WIDTH;
        debug_assert!(
            limits.runs > 2 * (width - 1) + limits.wave.div_ceil(width.pow(2)),
            "runs at rest reach the ceiling"
        );
        debug_assert!(limits.stripes >= FOLD_WIDTH && limits.tables > 0);
        Self {
            limits,
            last_id: 0,
            tables: VecDeque::new(),
            spaces: HashMap::new(),
            jobs: HashMap::new(),
            queues: Default::default(),
            wave: Wave::default(),
            waiting_cost: 0,
            saving: 0,
            waiting_records: 0,
            packed: 0,
            waiting: 0,
            running: 0,
            pressing: 0,
            many_runs: 0,
            many_stripes: 0,
        }
    }

    /// Capacity retained for per-keyspace state, even after a drop.
    pub(super) fn space_bytes(&self) -> usize {
        self.spaces.capacity() * size_of::<(SpaceId, Space)>()
    }

    /// Adds a keyspace, with the sizes of the stripes it already has, oldest
    /// first. Returns the stripes' names.
    pub(super) fn add_space(&mut self, space: SpaceId, stripes: &[u64]) -> Vec<Id> {
        self.packed += stripes.iter().sum::<u64>();
        let stripes: Vec<_> = stripes
            .iter()
            .map(|&size| Stripe {
                id: self.new_id(),
                size,
                stale: 0,
            })
            .collect();
        let ids = stripes.iter().map(|stripe| stripe.id).collect();
        let mut state = Space {
            stripes,
            ..Space::default()
        };
        state.earn(state.stripes.iter().skip(1).map(|stripe| stripe.size).sum());
        self.spaces.insert(space, state);
        self.review(space);
        ids
    }

    /// Forgets a keyspace and its jobs. Their pieces finish into nothing.
    pub(super) fn drop_space(&mut self, space: SpaceId) {
        let Some(gone) = self.spaces.remove(&space) else {
            return;
        };
        self.packed -= gone.packed();
        self.wave.remove(space, &gone.open);
        for part in gone.sealed.iter().chain([&gone.open]) {
            self.waiting_cost -= part.cost;
            self.saving -= part.saving;
            self.waiting_records -= part.records;
            self.waiting -= match part.stage {
                Stage::Collecting => part.size,
                Stage::Gathering(job) => self.jobs[&job].left(),
                Stage::Gathered { .. } => 0,
            };
        }
        for (id, job) in self.jobs.extract_if(|_, job| job.plan.space == space) {
            self.queues[job.lane as usize].remove(id);
        }
        self.pressing -= usize::from(gone.writers == Writers::Pressing);
        self.count_ceiling(gone.stop, None);
    }

    /// Tells how hard a keyspace is being written from now on.
    pub(super) fn set_writers(&mut self, space: SpaceId, writers: Writers) {
        if let Some(state) = self.spaces.get_mut(&space)
            && state.writers != writers
        {
            self.pressing -= usize::from(state.writers == Writers::Pressing);
            self.pressing += usize::from(writers == Writers::Pressing);
            state.writers = writers;
            self.review(space);
        }
    }

    /// Unpaid work for a still keyspace and how many table budgets it spans.
    /// There is at most one outstanding final pass, with no reservation for
    /// one that could already run.
    pub(super) fn unpaid(&self, id: SpaceId) -> Option<(u64, u64)> {
        let space = self.spaces.get(&id)?;
        if space.fold.is_some() || !space.final_pass() {
            return None;
        }
        let bytes = space.packed().saturating_sub(space.credit);
        (bytes != 0).then(|| (bytes, bytes.div_ceil(self.limits.table)))
    }

    /// Credit only the shortfall priced when the timer was armed.
    pub(super) fn pay_idle(&mut self, id: SpaceId, bytes: u64) {
        if let Some(space) = self.spaces.get_mut(&id)
            && space.writers == Writers::Still
        {
            space.credit = space.credit.saturating_add(bytes);
            self.review(id);
        }
    }

    /// Gather the waiting rows without declaring busy writers quiet.
    pub(super) fn seal_wave(&mut self) {
        while let Some(&id) = self.wave.spaces.first() {
            self.seal(id);
            self.review(id);
        }
    }

    /// Before refusal, refresh old dictionaries and remove hidden data.
    /// Live stripes can also shed filters and share prefixes, but only fold
    /// them if writes have already paid for the entire pass.
    pub(super) fn reclaim(&mut self) {
        let mut ids: Vec<_> = self
            .spaces
            .iter()
            .filter_map(|(&id, space)| {
                let hidden = space.dead > 0 && space.stripes.len() > 1;
                let stale = space.stripes.iter().any(|s| s.stale > 0);
                let paid = space.stripes.len() > 1 && space.credit >= space.packed();
                ((hidden || stale || paid) && space.fold.is_none()).then_some(id)
            })
            .collect();
        ids.sort_unstable();
        for id in ids {
            let space = self.spaces.get_mut(&id).unwrap();
            space.credit = space.credit.max(space.packed());
            if space.writers == Writers::Still {
                self.review(id);
            } else {
                self.set_writers(id, Writers::Still);
            }
        }
    }

    /// Why writers must wait with a full table, if they must.
    pub(super) fn stop(&self) -> Option<Stop> {
        if self.tables.len() < self.limits.tables {
            return None;
        }
        self.flush_stop().or(Some(Stop::Tables))
    }

    /// The first gather with more pieces to hand out when even the
    /// oldest table cannot start. A worker can advance it without a write.
    pub(super) fn blocking_gather(&self) -> Option<Id> {
        if self.stop() == Some(Stop::Waiting) && self.tables.front()?.pieces.untouched() {
            self.queues[Lane::Gathers as usize].jobs.front().copied()
        } else {
            None
        }
    }

    /// Spread the next active table over the gather, starting with one
    /// share. The final share and any excess requests pass on completion.
    pub(super) fn gather_allowance(&self, id: Id) -> Option<usize> {
        let p = &self.jobs.get(&id)?.pieces;
        let shares = u64::from(p.of - p.unfinished) + 1;
        let bytes = u128::from(self.limits.table) * u128::from(shares) / (u128::from(p.of) + 1);
        Some((bytes as usize).max(1))
    }

    /// Takes over a table. Only a tail may come while writers must wait.
    pub(super) fn add_table(&mut self, size: u64) -> Id {
        let id = self.new_id();
        self.tables.push_back(Table {
            id,
            size,
            pieces: Pieces::new(size, self.limits.table / self.limits.slices),
            held: None,
        });
        // A checkpoint can reopen with a smaller table budget. If the
        // open wave alone blocks these tables, give workers a gather
        // without waiting for writers to go quiet.
        if self.over_raw_limit(self.wave.size) {
            self.seal_wave();
        }
        id
    }

    /// The next piece of work, or nothing until something changes.
    pub(super) fn claim(&mut self) -> Option<Piece> {
        self.next().map(|id| self.take(id))
    }

    /// Whether there is one, for a worker that would have to wake up for it.
    pub(super) fn ready(&self) -> bool {
        self.next().is_some()
    }

    /// The job or table that offers it.
    fn next(&self) -> Option<Id> {
        let any = |lane: Lane| {
            let mut jobs = self.queues[lane as usize].jobs.iter();
            jobs.find(|id| !self.jobs[id].pieces.preparing).copied()
        };
        let owed = |lane: Lane| any(lane).filter(|_| self.queues[lane as usize].owed > 0);
        // While writers press, work that is not due is left alone if half of
        // the workers are busy, so that the next table finds some free. A
        // worker beside a stopped writer takes it all the same.
        let ahead = || {
            self.running < self.limits.workers.div_ceil(2)
                || self.pressing == 0
                || self.stop().is_some()
        };
        any(Lane::Merges)
            .or_else(|| owed(Lane::Gathers))
            .or_else(|| owed(Lane::Folds))
            .or_else(|| self.next_table(self.flush_stop().is_some()))
            .or_else(|| {
                let lanes = [Lane::Gathers, Lane::Folds, Lane::Tidy];
                lanes.into_iter().find_map(any).filter(|_| ahead())
            })
    }

    /// The oldest table with a slice to flush. A stop spares those begun.
    fn next_table(&self, stop: bool) -> Option<Id> {
        let mut tables = self.tables.iter();
        let table = tables.find(|t| t.pieces.preparing || t.pieces.claimable())?;
        let held = table.pieces.preparing || (stop && table.pieces.untouched());
        (!held).then_some(table.id)
    }

    fn take(&mut self, id: Id) -> Piece {
        self.running += 1;
        let (kind, pieces) = match self.jobs.get_mut(&id) {
            Some(job) => (job.plan.kind, &mut job.pieces),
            None => (Kind::Flush, &mut self.table(id).pieces),
        };
        let piece = Piece {
            kind,
            job: id,
            index: pieces.claim().expect("a piece on offer"),
            of: pieces.of,
        };
        if let Some(job) = self.jobs.get(&id) {
            self.queues[job.lane as usize].owed -= job.share(1) as i64;
            self.leave_if_claimed(id);
        }
        piece
    }

    /// A job without pieces to claim comes back if one is returned.
    fn leave_if_claimed(&mut self, id: Id) {
        let job = &self.jobs[&id];
        if !job.pieces.claimable() {
            self.queues[job.lane as usize].remove(id);
        }
    }

    /// Hide siblings until the first worker has chosen their boundaries.
    /// Flush boundaries also advance the high key for the following table.
    pub(super) fn preparing(&mut self, piece: Piece, busy: bool) {
        if let Some(job) = self.jobs.get_mut(&piece.job) {
            job.pieces.preparing = busy;
        } else if let Some(t) = self.tables.iter_mut().find(|t| t.id == piece.job) {
            t.pieces.preparing = busy;
        }
    }

    /// Only the first claim is outstanding. Correct its charge if the
    /// samples yielded fewer distinct intervals than the size suggested.
    pub(super) fn installed(&mut self, piece: &mut Piece, of: u32) {
        let job = self.jobs.get_mut(&piece.job).expect("claimed job");
        debug_assert_eq!(piece.index, 0);
        debug_assert_eq!(job.pieces.next, 1);
        debug_assert!(of > 0 && of <= job.pieces.of);
        job.pieces.preparing = false;
        if of != job.pieces.of {
            let charged = job.share(1);
            piece.of = of;
            job.pieces.of = of;
            job.pieces.unfinished = of;
            let extra = job.share(1) - charged;
            self.queues[job.lane as usize].owed -= extra as i64;
            self.leave_if_claimed(piece.job);
        }
    }

    pub(super) fn idle(&self) -> bool {
        self.running == 0 && self.jobs.is_empty() && self.tables.is_empty()
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn has_waiting(&self) -> bool {
        self.waiting_records != 0 || self.waiting != 0
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn pending_folds(&self) -> u64 {
        self.spaces
            .values()
            .filter(|s| s.stripes.len() > 1 || s.stripes.iter().any(|stripe| stripe.stale != 0))
            .count() as u64
    }

    pub(super) fn running(&self) -> usize {
        self.running
    }

    pub(super) fn set_hold_gather(&mut self, space: SpaceId, hold: bool) {
        let allowance = self.reservation().saturating_mul(2);
        if let Some(state) = self.spaces.get_mut(&space)
            && state.hold_gather != hold
        {
            state.hold_gather = hold;
            // Training can outlast two sealed waves. Their rows are
            // already adjacent in the catalog and fully charged. Read
            // them together before either gather owns any intervals.
            if !hold
                && self.limits.reservation == u64::MAX
                && state.stripes.is_empty()
                && state.sealed.len() == 2
                && state.sealed.iter().all(|p| {
                    p.stage == Stage::Collecting && p.runs.iter().all(|r| r.merge.is_none())
                })
            {
                let a = &state.sealed[0];
                let b = &state.sealed[1];
                if a.tables + b.tables <= self.limits.wave
                    && a.records + b.records <= self.limits.wave_records()
                    && a.size + b.size <= self.limits.most_waiting() / 2
                    && a.cost + b.cost <= allowance
                {
                    let newer = state.sealed.pop_back().unwrap();
                    let first = &mut state.sealed[0];
                    first.runs.extend(newer.runs);
                    first.tables += newer.tables;
                    first.size += newer.size;
                    first.records += newer.records;
                    first.cost += newer.cost;
                    first.saving += newer.saving;
                }
            }
            self.review(space);
        }
    }

    /// Updates each stripe's stale-dictionary raw byte count and re-evaluates
    /// folding eligibility.
    pub(super) fn set_stale(&mut self, space: SpaceId, stale: &[(Id, u64)]) {
        let Some(state) = self.spaces.get_mut(&space) else {
            return;
        };
        let mut changed = false;
        for stripe in &mut state.stripes {
            let next = stale
                .iter()
                .find_map(|&(id, bytes)| (id == stripe.id).then_some(bytes))
                .unwrap_or(0);
            if stripe.stale != next {
                stripe.stale = next;
                changed = true;
            }
        }
        if changed {
            self.review(space);
        }
    }

    /// Whether an ordered extension of `space` would write into the bottom
    /// stripe with nothing older below it.
    pub(super) fn is_bottom_extension(&self, space: SpaceId) -> bool {
        self.spaces.get(&space).is_some_and(|space| {
            space.stripes.is_empty() || (space.stripes.len() == 1 && space.fold.is_none())
        })
    }

    /// Routes a claimed merge, gather or fold to its catalog. A flush
    /// spans keyspaces and a dropped keyspace no longer owns a job.
    pub(super) fn job_space(&self, job: Id) -> Option<SpaceId> {
        self.plan(job).map(|plan| plan.space)
    }

    pub(super) fn plan(&self, id: Id) -> Option<&Arc<Plan>> {
        self.jobs.get(&id).map(|job| &job.plan)
    }

    /// Returns `true` for the last slice of a table. It stays claimed until
    /// its worker hands over the assembled table, or gives it back.
    pub(super) fn finish_slice(&mut self, piece: Piece) -> bool {
        let pieces = &mut self.table(piece.job).pieces;
        if pieces.unfinished == 1 {
            return true;
        }
        pieces.unfinished -= 1;
        self.running -= 1;
        false
    }

    fn table(&mut self, id: Id) -> &mut Table {
        self.tables
            .iter_mut()
            .find(|t| t.id == id)
            .expect("claimed table")
    }

    /// Ends the last slice of a table. Returns the assembled tables ready to
    /// publish, oldest first: a younger one may be assembled before.
    pub(super) fn flushed(&mut self, id: Id, held: Vec<Flushed>) -> Vec<Published> {
        self.running -= 1;
        let table = self.table(id);
        table.pieces.unfinished -= 1;
        debug_assert_eq!(table.pieces.unfinished, 0);
        table.held = Some(held);
        let mut published = Vec::new();
        while self
            .tables
            .front()
            .is_some_and(|table| table.held.is_some())
        {
            if let Some(table) = self.tables.pop_front() {
                published.push(self.publish(table));
            }
        }
        published
    }

    /// Check before publication. Every output record came from one input,
    /// counted with exactly the same key, value and fixed overhead. Even a
    /// partial output must fit. A fold charges the difference against dead data.
    pub(super) fn publication(&self, plan: &Arc<Plan>, of: usize, size: u64) -> Option<bool> {
        let job = self.jobs.get(&plan.id)?;
        (Arc::ptr_eq(&job.plan, plan)
            && job.pieces.of as usize == of
            && job.output.checked_add(size)? <= job.size)
            .then_some(job.pieces.unfinished == 1)
    }

    /// A piece of a merge, gather or fold is done and left `size` bytes, which
    /// replace or delete `replaced` bytes of older stripes. Returns `false`,
    /// and the output is to be thrown away, if the keyspace is gone.
    pub(super) fn finish(&mut self, piece: Piece, size: u64, replaced: u64) -> bool {
        self.running -= 1;
        let Some(job) = self.jobs.get_mut(&piece.job) else {
            return false;
        };
        let before = job.left();
        job.output += size;
        job.replaced = job.replaced.saturating_add(replaced);
        job.pieces.unfinished -= 1;
        let last = job.pieces.unfinished == 0;
        if job.plan.kind == Kind::Gather {
            self.waiting -= before - job.left();
        }
        if last && let Some(job) = self.jobs.remove(&piece.job) {
            let space = job.plan.space;
            self.replace_inputs(piece.job, job);
            self.review(space);
        }
        true
    }

    /// A piece failed or was cancelled. It will be offered again.
    pub(super) fn give_back(&mut self, piece: Piece) {
        self.running -= 1;
        if let Some(table) = self.tables.iter_mut().find(|table| table.id == piece.job) {
            table.pieces.returned.push(piece.index);
            return;
        }
        let Some(job) = self.jobs.get_mut(&piece.job) else {
            return;
        };
        let queue = &mut self.queues[job.lane as usize];
        if !job.pieces.claimable() {
            queue.jobs.push_front(piece.job);
        }
        job.pieces.returned.push(piece.index);
        queue.owed += job.share(1) as i64;
    }

    fn new_id(&mut self) -> Id {
        self.last_id += 1;
        self.last_id
    }

    /// Count the open wave too. Otherwise even pages costing very little
    /// compared with the raw input would be gathered early on an empty store.
    /// One table of headroom amortizes the first gather across small flushes.
    fn reservation(&self) -> u64 {
        // Saving more than a third means waiting costs over half as
        // much again as packing. Keep just the table floor in that case.
        let share = if self.limits.reservation == u64::MAX && self.saving > self.waiting_cost / 3 {
            self.limits.table
        } else {
            (self.packed + self.waiting) / WAVE_SHARE
        };
        share
            .max(self.limits.table)
            .min(self.limits.wave_cost())
            .min(self.limits.reservation)
    }

    fn over_raw_limit(&self, waiting: u64) -> bool {
        waiting > 0
            && self
                .tables
                .iter()
                .fold(waiting, |n, t| n.saturating_add(t.size))
                > self.limits.most_waiting()
    }

    /// The ceiling that keeps a table from being flushed.
    fn flush_stop(&self) -> Option<Stop> {
        // Dropping a keyspace may shrink the budget below the open part.
        // Wait for a gather only if some reservation is already sealed.
        let sealed = self.waiting_cost > self.wave.cost;
        if self.many_runs > 0 {
            Some(Stop::Runs)
        } else if self.many_stripes > 0 {
            Some(Stop::Stripes)
        } else if sealed
            && (self.waiting_cost >= 2 * self.reservation()
                || self.waiting_records >= 2 * self.limits.wave_records())
            || self.over_raw_limit(self.waiting)
        {
            Some(Stop::Waiting)
        } else {
            None
        }
    }

    /// Only when even a single rewrite cannot fit. Finish already frozen
    /// tables before parking, so no writer can be stranded on the queue.
    pub(super) fn drain_table(&mut self) -> Option<Piece> {
        self.next_table(false).map(|id| self.take(id))
    }

    /// A direct batch already has its values packed. Unless it extends
    /// disjoint data, keep it above every earlier gather, including an
    /// open wave, just like a gather that finished out of order.
    pub(super) fn ingest(&mut self, id: SpaceId, size: u64, above: bool) -> (Id, Option<Id>) {
        let table = self.new_id();
        let space = self.spaces.get_mut(&id).unwrap();
        let extension = if above {
            self.packed += size;
            space.credit = space.credit.saturating_add(size);
            Some(space.extend(table, size))
        } else {
            if space.open.tables != 0 {
                self.seal(id);
            }
            let space = self.spaces.get_mut(&id).unwrap();
            space.earn(size);
            let stripe = Stripe {
                id: table,
                size,
                stale: 0,
            };
            if space.sealed.is_empty() {
                space.stripes.push(stripe);
                self.packed += size;
            } else {
                space.sealed.push_back(Part {
                    stage: Stage::Gathered {
                        stripe,
                        replaced: 0,
                    },
                    ..Part::default()
                });
            }
            None
        };
        self.review(id);
        (table, extension)
    }

    /// Charges writers for `size` flushed bytes.
    fn charge(&mut self, size: u64) {
        let size = u128::from(size + size / SURCHARGE);
        for lane in [Lane::Gathers, Lane::Folds] {
            let queue = &mut self.queues[lane as usize];
            if let Some(job) = queue.jobs.front().map(|id| &self.jobs[id]) {
                queue.owed += (size * u128::from(job.size) / u128::from(job.due)) as i64;
            }
        }
    }

    /// Adds a flushed table to the open wave, and seals the wave if full.
    fn publish(&mut self, table: Table) -> Published {
        let mut extended = Vec::new();
        // The most tables that any part has data from.
        let mut tables = 0;
        self.charge(table.size);
        for held in table.held.expect("assembled table") {
            let id = held.space;
            let Some(space) = self.spaces.get_mut(&id) else {
                continue;
            };
            if held.size == 0 {
                continue;
            }
            // Ordered output can pay one dictionary pass. On an empty
            // keyspace charge at most the waiting reservation: a cheap
            // first wave should not buy a rewrite of itself for a tiny tail.
            if held.above {
                space.credit = space.credit.saturating_add(held.size);
                self.packed += held.size;
                extended.push((id, space.extend(table.id, held.size)));
            } else {
                if space.stripes.is_empty() {
                    space.credit = space
                        .credit
                        .saturating_add(held.size.min(held.waiting_cost));
                } else {
                    space.earn(held.size);
                }
                space.open.runs.push(Run {
                    id: table.id,
                    level: 0,
                    size: held.size,
                    merge: None,
                });
                space.open.tables += 1;
                space.open.size += held.size;
                space.open.cost += held.waiting_cost;
                space.open.saving += held.saving;
                space.open.records += held.records;
                tables = tables.max(space.open.tables);
                self.waiting += held.size;
                self.waiting_cost += held.waiting_cost;
                self.saving += held.saving;
                self.waiting_records += held.records;
                self.wave.spaces.insert(id);
                self.wave.size += held.size;
                self.wave.cost += held.waiting_cost;
                self.wave.records += held.records;
            }
            self.review(id);
        }
        // A wave ends with the first of these: more tables would leave a
        // reader too many key runs, or give records of half a page no fuller
        // pages; more bytes, as tables of large values can bring, would reach
        // the ceiling with nothing sealed to lift it; its values would take
        // too much memory while they wait; or its gather would sort more
        // records than it is meant to.
        let small = crate::run::waiting::values::HALF_PAGE_RECORD;
        if tables >= self.limits.wave
            || (tables >= self.limits.full_pages
                && self.wave.size > self.wave.records.saturating_mul(small))
            || self.wave.size >= self.limits.most_waiting() / 2
            || self.wave.cost >= self.reservation()
            || self.wave.records >= self.limits.wave_records()
        {
            self.seal_wave();
        }
        Published {
            table: table.id,
            extended,
        }
    }

    fn seal(&mut self, id: SpaceId) {
        if let Some(space) = self.spaces.get_mut(&id) {
            self.wave.remove(id, &space.open);
            space.sealed.push_back(std::mem::take(&mut space.open));
        }
    }

    /// Puts a finished job's output where its inputs were.
    fn replace_inputs(&mut self, id: Id, job: Job) {
        let Some(space) = self.spaces.get_mut(&job.plan.space) else {
            return;
        };
        let output = Stripe {
            id,
            size: job.output,
            stale: 0,
        };
        match job.plan.kind {
            Kind::Flush => {}
            Kind::Merge => {
                let open = space.sealed.len();
                let parts = space.sealed.iter_mut().chain([&mut space.open]);
                let Some((n, part, at)) = parts.enumerate().find_map(|(n, part)| {
                    let at = part.runs.iter().position(|run| run.merge == Some(id))?;
                    Some((n, part, at))
                }) else {
                    return;
                };
                let merged = Run {
                    id,
                    level: part.runs[at].level + 1,
                    size: job.output,
                    merge: None,
                };
                part.runs.splice(at..at + job.plan.inputs.len(), [merged]);
                let gone = job.size - job.output;
                part.size -= gone;
                self.waiting -= gone;
                self.wave.size -= if n == open { gone } else { 0 };
            }
            Kind::Gather => {
                let gathering = Stage::Gathering(id);
                let mut parts = space.sealed.iter_mut();
                if let Some(part) = parts.find(|part| part.stage == gathering) {
                    self.waiting_cost -= std::mem::take(&mut part.cost);
                    self.saving -= std::mem::take(&mut part.saving);
                    self.waiting_records -= std::mem::take(&mut part.records);
                    part.stage = Stage::Gathered {
                        stripe: output,
                        replaced: job.replaced,
                    };
                }
                while let Some(&Part {
                    stage: Stage::Gathered { stripe, replaced },
                    ..
                }) = space.sealed.front()
                {
                    space.sealed.pop_front();
                    self.packed += stripe.size;
                    space.dead = space.dead.saturating_add(replaced);
                    space.stripes.extend((stripe.size > 0).then_some(stripe));
                }
            }
            Kind::Fold => {
                let Some(fold) = space.fold.take() else {
                    return;
                };
                let left = (output.size > 0).then_some(output);
                // Only one fold can own stripes here. Debit once, including
                // if a tidy fold was promoted or a piece had to be retried.
                space.credit = space.credit.saturating_sub(job.size);
                self.packed = self.packed - job.size + job.output;
                space.stripes.splice(fold.stripes, left);
                space.dead = match space.stripes.len() {
                    // Estimates of what was dead end with a fold of everything.
                    0 | 1 => 0,
                    _ => space.dead.saturating_sub(job.size - job.output),
                };
            }
        }
    }

    /// Opens whatever a change to a keyspace calls for.
    fn review(&mut self, id: SpaceId) {
        let Some(space) = self.spaces.get(&id) else {
            return;
        };
        if space.writers == Writers::Still && space.open.tables > 0 {
            self.seal(id);
        }
        self.open_merges(id);
        self.open_gathers(id);
        self.open_fold(id);
        if let Some(space) = self.spaces.get_mut(&id) {
            let now = space.at_ceiling(&self.limits);
            let before = std::mem::replace(&mut space.stop, now);
            self.count_ceiling(before, now);
        }
    }

    fn count_ceiling(&mut self, before: Option<Stop>, now: Option<Stop>) {
        self.many_runs -= usize::from(before == Some(Stop::Runs));
        self.many_runs += usize::from(now == Some(Stop::Runs));
        self.many_stripes -= usize::from(before == Some(Stop::Stripes));
        self.many_stripes += usize::from(now == Some(Stop::Stripes));
    }

    fn open_job(&mut self, plan: Plan, lane: Lane, size: u64, due: u64) {
        let id = plan.id;
        let workers = self.limits.workers as u64;
        let mut piece = self
            .limits
            .table
            .saturating_mul(PIECE_TABLES)
            .min(self.limits.table.saturating_mul(128) / workers)
            .min(self.limits.piece);
        if lane == Lane::Gathers {
            if self.limits.reservation != u64::MAX {
                // A gather normally packs one file per interval. Scale
                // down the count for stripes smaller than a fold piece.
                let target = size.max(self.limits.piece).div_ceil(GATHER_FILES);
                piece = piece.min(target);
            } else if self.flush_stop() == Some(Stop::Waiting) {
                // Share a blocking gather even if it holds only one table.
                // Bound extra cuts to a flush's worth per worker.
                let floor = size.div_ceil(workers.saturating_mul(self.limits.slices));
                piece = piece.min((self.limits.table / workers).max(floor));
            }
        }
        let job = Job {
            plan: Arc::new(plan),
            size,
            lane,
            due,
            pieces: Pieces::new(size, piece),
            output: 0,
            replaced: 0,
        };
        self.jobs.insert(id, job);
        self.queues[lane as usize].jobs.push_back(id);
    }

    /// Merges eight neighbours of the open part whose keys went through
    /// equally many merges.
    fn open_merges(&mut self, id: SpaceId) {
        while let Some(space) = self.spaces.get_mut(&id) {
            let alike = |run: &Run, next: &Run| {
                run.level == next.level && run.merge.is_none() == next.merge.is_none()
            };
            let mut groups = space.open.runs.chunk_by_mut(alike);
            let Some(runs) = groups.find(|group| {
                let first = &group[0];
                group.len() >= MERGE_WIDTH && first.merge.is_none() && first.level < MERGE_LEVELS
            }) else {
                return;
            };
            let runs = &mut runs[..MERGE_WIDTH];
            self.last_id += 1;
            let job = self.last_id;
            runs.iter_mut().for_each(|run| run.merge = Some(job));
            let inputs = runs.iter().map(|run| run.id).collect();
            let size = runs.iter().map(|run| run.size).sum();
            let plan = Plan {
                id: job,
                space: id,
                kind: Kind::Merge,
                inputs,
                bottom: false,
            };
            self.open_job(plan, Lane::Merges, size, size);
        }
    }

    /// Gathers sealed parts whose last merges have ended.
    fn open_gathers(&mut self, id: SpaceId) {
        let stop = self.flush_stop().is_some();
        while let Some(space) = self.spaces.get_mut(&id) {
            if space.hold_gather && !stop {
                return;
            }
            let bottom = space.stripes.is_empty();
            let mut parts = space.sealed.iter_mut().enumerate();
            let Some((at, part)) = parts.find(|(_, part)| {
                part.stage == Stage::Collecting && part.runs.iter().all(|run| run.merge.is_none())
            }) else {
                return;
            };
            self.last_id += 1;
            let job = self.last_id;
            part.stage = Stage::Gathering(job);
            let inputs = part.runs.iter().map(|run| run.id).collect();
            let size = part.size;
            let bottom = bottom && at == 0;
            let plan = Plan {
                id: job,
                space: id,
                kind: Kind::Gather,
                inputs,
                bottom,
            };
            self.open_job(plan, Lane::Gathers, size, size);
        }
    }

    /// Opens the fold a keyspace needs now, in place of one not yet begun. One
    /// that has begun keeps its stripes; writers pay for the rest of it once
    /// one is needed.
    fn open_fold(&mut self, id: SpaceId) {
        let Some(space) = self.spaces.get_mut(&id) else {
            return;
        };
        let choice = space.choose_fold(&self.limits);
        let old = space.fold.as_ref().map(|fold| fold.job);
        if let Some(id) = old
            && let Some(job) = self.jobs.get_mut(&id).filter(|j| !j.pieces.untouched())
        {
            if job.lane == Lane::Tidy
                && let Some((_, reason)) = choice
                && reason != Reason::Tidy
            {
                space.fold.as_mut().unwrap().reason = reason;
                job.due = space.due(reason, job.size, &self.limits);
                job.lane = Lane::Folds;
                self.queues[Lane::Tidy as usize].remove(id);
                if job.pieces.claimable() {
                    self.queues[Lane::Folds as usize].jobs.push_back(id);
                }
            }
            return;
        }
        space.fold = None;
        if let Some((stripes, reason)) = choice {
            self.begin_fold(id, stripes, reason);
        }
        // Only now, since the next fold inherits what is owed to this one.
        if let Some(old) = old
            && let Some(job) = self.jobs.remove(&old)
        {
            self.queues[job.lane as usize].remove(old);
        }
    }

    fn begin_fold(&mut self, id: SpaceId, stripes: Range<usize>, reason: Reason) {
        let space = self.spaces.get_mut(&id).unwrap();
        let inputs = &space.stripes[stripes.clone()];
        let size = inputs.iter().map(|stripe| stripe.size).sum();
        let inputs = inputs.iter().map(|stripe| stripe.id).collect();
        let bottom = stripes.start == 0;
        let due = space.due(reason, size, &self.limits);
        self.last_id += 1;
        let job = self.last_id;
        space.fold = Some(Fold {
            job,
            stripes,
            reason,
        });
        let plan = Plan {
            id: job,
            space: id,
            kind: Kind::Fold,
            inputs,
            bottom,
        };
        self.open_job(plan, reason.lane(), size, due);
    }
}

impl Space {
    /// Appends records above every older key to the newest stripe, or begins
    /// one if that is being folded.
    fn extend(&mut self, id: Id, size: u64) -> Id {
        let folding = self.fold.as_ref().map_or(0, |fold| fold.stripes.end);
        let free = self.stripes.len() > folding;
        match self.stripes.last_mut() {
            Some(last) if free => {
                last.size += size;
                last.id
            }
            _ => {
                self.stripes.push(Stripe { id, size, stale: 0 });
                id
            }
        }
    }
}
