use super::*;
use crate::test_support::Rng;
use std::collections::BTreeMap;

type Key = u32;

/// A version of a key, or its deletion.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Version {
    number: u64,
    deleted: bool,
}

type Records = BTreeMap<Key, Version>;

/// A key run or stripe, or the part of one that a job has made so far.
struct Sequence {
    id: Id,
    records: Records,
}

/// What lies below the tables in one keyspace, oldest first.
#[derive(Default)]
struct Shelf {
    sequences: Vec<Sequence>,
    /// The newest version ever written of each key.
    newest: Records,
    highest: Option<Key>,
}

impl Shelf {
    fn position(&self, id: Id) -> Option<usize> {
        self.sequences.iter().position(|run| run.id == id)
    }

    /// Adds records above all older keys to a stripe, or begins it right
    /// above the stripes there were, or what they fold into.
    fn extend(&mut self, state: &Space, stripe: Id, records: Records) {
        if let Some(at) = self.position(stripe) {
            self.sequences[at].records.extend(records);
            return;
        }
        let place = state.stripes.iter().take_while(|other| other.id != stripe);
        let before = place.last().map(|stripe| stripe.id);
        let folding = state.fold.as_ref().map(|fold| fold.job);
        let below = [folding, before].into_iter().flatten();
        let at = below.filter_map(|id| self.position(id)).max();
        let at = at.map_or(0, |at| at + 1);
        self.sequences.insert(
            at,
            Sequence {
                id: stripe,
                records,
            },
        );
    }
}

struct FrozenTable {
    id: Id,
    records: BTreeMap<(SpaceId, Key), Version>,
    above: BTreeSet<SpaceId>,
}

/// Runs the planner's pieces on records small enough to check every key.
struct Model {
    rng: Rng,
    planner: Planner,
    shelves: BTreeMap<SpaceId, Shelf>,
    tables: Vec<FrozenTable>,
    running: Vec<Piece>,
    finished: BTreeSet<Piece>,
    /// The keys at which each job is cut, once a worker has chosen them.
    /// Those of tables do not matter here and are left empty.
    cuts: HashMap<Id, Vec<Key>>,
    /// Jobs and tables whose first worker is still choosing them.
    preparing: BTreeSet<Id>,
    /// Tables added so far, and up to when a job had nothing to claim.
    added: u64,
    claimed: HashMap<Id, u64>,
    version: u64,
    next_space: SpaceId,
    finished_jobs: BTreeMap<Kind, usize>,
    stops: BTreeSet<&'static str>,
    /// What a waiting record costs, in sixteenths of its raw size. Where that
    /// is little, waves count few records too, and fill up with tables.
    cost: u64,
    /// Jobs cut into fewer intervals than asked for.
    fewer: usize,
    /// Jobs that take long for a while.
    slow: Option<Kind>,
}

const KEYS: Key = 1500;

/// Ceilings as low as they go, so that some are reached at every wave size.
fn low_limits(wave: usize) -> Limits {
    Limits {
        slices: 4,
        wave,
        runs: 2 * MERGE_WIDTH,
        stripes: FOLD_WIDTH,
        ..Limits::new(192, 8)
    }
}

impl Model {
    fn new(seed: u64) -> Self {
        let limits = low_limits([1, 4, 32, 64][seed as usize % 4]);
        // Values wait compressed, as they are, or with more beside them.
        let cost = [1, 16, 24][seed as usize / 4 % 3];
        let mut model = Self {
            rng: Rng(seed),
            cost,
            planner: Planner::new(limits),
            shelves: BTreeMap::new(),
            tables: Vec::new(),
            running: Vec::new(),
            finished: BTreeSet::new(),
            cuts: HashMap::new(),
            preparing: BTreeSet::new(),
            added: 0,
            claimed: HashMap::new(),
            version: 0,
            next_space: 0,
            finished_jobs: BTreeMap::new(),
            stops: BTreeSet::new(),
            fewer: 0,
            slow: None,
        };
        (0..3).for_each(|_| model.add_space());
        model
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.rng.below(100) < percent
    }

    fn any_space(&mut self) -> SpaceId {
        let at = self.rng.below(self.shelves.len());
        *self.shelves.keys().nth(at).unwrap()
    }

    fn add_space(&mut self) {
        let id = self.next_space;
        self.next_space += 1;
        let mut shelf = Shelf::default();
        let records: Vec<Records> = (0..self.rng.below(30))
            .map(|_| (0..60).map(|_| self.write(&mut shelf, KEYS)).collect())
            .collect();
        let sizes: Vec<_> = records.iter().map(|run| run.len() as u64).collect();
        let ids = self.planner.add_space(id, &sizes);
        let sequences = ids.into_iter().zip(records);
        shelf.sequences = sequences
            .map(|(id, records)| Sequence { id, records })
            .collect();
        self.shelves.insert(id, shelf);
        self.planner.set_writers(id, Writers::Pressing);
    }

    fn drop_space(&mut self) {
        let id = self.any_space();
        self.planner.drop_space(id);
        self.shelves.remove(&id);
        for table in &mut self.tables {
            table.records.retain(|&(space, _), _| space != id);
        }
        self.add_space();
    }

    fn write(&mut self, shelf: &mut Shelf, below: Key) -> (Key, Version) {
        let key = self.rng.below(below as usize) as Key;
        let deleted = self.chance(15);
        self.write_key(shelf, key, deleted)
    }

    fn write_key(&mut self, shelf: &mut Shelf, key: Key, deleted: bool) -> (Key, Version) {
        self.version += 1;
        let number = self.version;
        let version = Version { number, deleted };
        shelf.newest.insert(key, version);
        shelf.highest = shelf.highest.max(Some(key));
        (key, version)
    }

    fn add_table(&mut self) {
        let mut records = BTreeMap::new();
        let mut above = BTreeSet::new();
        let few = self.chance(20);
        let hot = if self.chance(30) { 40 } else { KEYS };
        let only = self.chance(50).then(|| self.any_space());
        let mut shelves = std::mem::take(&mut self.shelves);
        for (&id, shelf) in &mut shelves {
            if only.is_some_and(|only| only != id) {
                continue;
            }
            let count = if few { 3 } else { 20 + self.rng.below(44) };
            let ascending = self.chance(20).then_some(shelf.highest).flatten();
            for step in 1..=count as Key {
                let (key, version) = match ascending {
                    Some(highest) => self.write_key(shelf, highest + step, false),
                    None => self.write(shelf, hot),
                };
                records.insert((id, key), version);
            }
            if ascending.is_some() {
                above.insert(id);
            }
        }
        self.shelves = shelves;
        let id = self.planner.add_table(records.len() as u64);
        self.added += 1;
        self.tables.push(FrozenTable { id, records, above });
    }

    fn claim(&mut self) -> bool {
        let Some(piece) = self.planner.claim() else {
            return false;
        };
        assert!(piece.index < piece.of);
        assert!(!self.running.contains(&piece), "{piece:?} is claimed twice");
        assert!(!self.finished.contains(&piece), "{piece:?} is done again");
        assert!(!self.preparing.contains(&piece.job), "{piece:?} is uncut");
        if piece.kind == Kind::Flush {
            // Until a table is cut, the next cannot know what lies above it.
            let mut before = self.tables.iter().take_while(|t| t.id != piece.job);
            assert!(before.all(|t| self.cuts.contains_key(&t.id)), "{piece:?}");
        }
        self.running.push(piece);
        if !self.cuts.contains_key(&piece.job) {
            assert_eq!(piece.index, 0);
            self.planner.preparing(piece, true);
            self.preparing.insert(piece.job);
            if piece.kind == Kind::Flush && self.chance(80) {
                self.cut_table(piece);
            }
        }
        true
    }

    /// Lets other workers have the rest of the table.
    fn cut_table(&mut self, piece: Piece) {
        self.preparing.remove(&piece.job);
        self.cuts.insert(piece.job, Vec::new());
        self.planner.preparing(piece, false);
    }

    /// The first worker of a job cuts it into uneven intervals, sometimes
    /// fewer than asked for.
    fn install(&mut self, mut piece: Piece) -> Piece {
        // The inputs are neighbours no other job has.
        let Some(plan) = self.planner.plan(piece.job) else {
            return piece;
        };
        let inputs = &plan.inputs;
        let space = plan.space;
        let shelf = self.shelves.get_mut(&space).unwrap();
        let first = shelf.position(inputs[0]).unwrap();
        let found = &shelf.sequences[first..first + inputs.len()];
        let names: Vec<_> = found.iter().map(|run| run.id).collect();
        assert_eq!(&names, inputs, "{:?} skips a neighbour", piece.kind);
        let keys: BTreeSet<_> = found.iter().flat_map(|run| run.records.keys()).collect();
        let keys: Vec<_> = keys.into_iter().skip(1).copied().collect();
        let mut cuts = BTreeSet::new();
        let wanted = match self.rng.below(3) {
            0 => 1 + self.rng.below(piece.of as usize) as u32,
            _ => piece.of,
        };
        for _ in 1..wanted {
            if !keys.is_empty() {
                cuts.insert(keys[self.rng.below(keys.len())]);
            }
        }
        let cuts = Vec::from_iter(cuts);
        let output = Sequence {
            id: piece.job,
            records: Records::new(),
        };
        shelf.sequences.insert(first + inputs.len(), output);
        self.fewer += usize::from(cuts.len() + 1 < piece.of as usize);
        self.planner.installed(&mut piece, cuts.len() as u32 + 1);
        self.cuts.insert(piece.job, cuts);
        piece
    }

    fn finish_any(&mut self) {
        if self.running.is_empty() {
            return;
        }
        let at = self.rng.below(self.running.len());
        if self.slow == Some(self.running[at].kind) && self.chance(98) {
            return;
        }
        let mut piece = self.running.swap_remove(at);
        let failed = self.chance(10);
        if self.preparing.contains(&piece.job) {
            if !failed && piece.kind == Kind::Flush {
                self.cut_table(piece);
                self.running.push(piece);
                return;
            }
            self.preparing.remove(&piece.job);
            if failed {
                self.planner.preparing(piece, false);
            } else {
                piece = self.install(piece);
            }
        }
        if failed {
            self.planner.give_back(piece);
            return;
        }
        self.finished.insert(piece);
        if piece.kind == Kind::Flush {
            self.finish_slice(piece);
        } else {
            self.finish_piece(piece);
        }
    }

    fn finish_slice(&mut self, piece: Piece) {
        if !self.planner.finish_slice(piece) {
            return;
        }
        if self.chance(10) {
            self.finished.remove(&piece);
            self.planner.give_back(piece);
            return;
        }
        let table = self
            .tables
            .iter()
            .find(|table| table.id == piece.job)
            .unwrap();
        let mut held = BTreeMap::new();
        for &(space, _) in table.records.keys() {
            *held.entry(space).or_insert(0) += 1;
        }
        let held: Vec<_> = held
            .into_iter()
            .map(|(space, size)| Flushed {
                space,
                size,
                waiting_cost: size * self.cost / 16,
                saving: size * self.cost / 16 / 2,
                records: size.min(self.cost),
                above: table.above.contains(&space),
            })
            .collect();
        for published in self.planner.flushed(piece.job, held) {
            let table = self.tables.remove(0);
            assert_eq!(table.id, published.table, "tables leave in order");
            let mut parts: BTreeMap<SpaceId, Records> = BTreeMap::new();
            for ((space, key), version) in table.records {
                parts.entry(space).or_default().insert(key, version);
            }
            for (space, records) in parts {
                let shelf = self.shelves.get_mut(&space).unwrap();
                let extended = published.extended.iter().find(|(id, _)| *id == space);
                let Some(&(_, stripe)) = extended else {
                    let id = table.id;
                    shelf.sequences.push(Sequence { id, records });
                    continue;
                };
                shelf.extend(&self.planner.spaces[&space], stripe, records);
            }
        }
    }

    /// Records that go straight into a stripe, once all tables are flushed.
    fn ingest(&mut self) {
        let space = self.any_space();
        let mut shelf = self.shelves.remove(&space).unwrap();
        let above = self.chance(50).then_some(shelf.highest).flatten();
        let count = 1 + self.rng.below(100) as Key;
        let records: Records = (1..=count)
            .map(|step| match above {
                Some(highest) => self.write_key(&mut shelf, highest + step, false),
                None => self.write(&mut shelf, KEYS),
            })
            .collect();
        let size = records.len() as u64;
        let (id, stripe) = self.planner.ingest(space, size, above.is_some());
        match stripe {
            Some(stripe) => shelf.extend(&self.planner.spaces[&space], stripe, records),
            None => shelf.sequences.push(Sequence { id, records }),
        }
        self.shelves.insert(space, shelf);
    }

    /// What a pause finds, a training holds back, or a new dictionary leaves.
    fn disturb(&mut self) {
        let space = self.any_space();
        match self.rng.below(5) {
            0 => {
                let writers = [Writers::Pressing, Writers::Light, Writers::Still];
                self.planner.set_writers(space, writers[self.rng.below(3)]);
            }
            1 => {
                let hold = self.chance(50);
                self.planner.set_hold_gather(space, hold);
            }
            2 => {
                let stripes = self.planner.spaces[&space].stripes.iter();
                let stale: Vec<_> = stripes
                    .map(|stripe| (stripe.id, self.rng.below(stripe.size as usize + 1) as u64))
                    .collect();
                self.planner.set_stale(space, &stale);
            }
            3 => self.planner.reclaim(),
            _ if self.tables.is_empty() => self.ingest(),
            _ => {}
        }
    }

    /// Replaces the inputs by the output within the piece's interval.
    fn finish_piece(&mut self, piece: Piece) {
        let Some(plan) = self.planner.plan(piece.job) else {
            assert!(!self.planner.finish(piece, 1, 0), "the keyspace is gone");
            return;
        };
        let inputs = plan.inputs.clone();
        let space = plan.space;
        let bottom = plan.bottom;
        let shelf = self.shelves.get_mut(&space).unwrap();
        let cuts = &self.cuts[&piece.job];
        let index = piece.index as usize;
        let start = index.checked_sub(1).map(|before| cuts[before]);
        let end = cuts.get(index).copied();
        let inside = |key: &Key| start <= Some(*key) && end.is_none_or(|end| *key < end);
        let mut output = Records::new();
        for input in &inputs {
            let at = shelf.position(*input).unwrap();
            let records = &mut shelf.sequences[at].records;
            // Extended after the job began: those keys are not its inputs.
            let taken: Vec<_> = records.keys().copied().filter(inside).collect();
            for key in taken {
                output.insert(key, records.remove(&key).unwrap());
            }
        }
        if bottom {
            output.retain(|_, version| !version.deleted);
        }
        let size = output.len() as u64;
        let at = shelf.position(piece.job).unwrap();
        let older = &shelf.sequences[..at];
        let replaced = output
            .keys()
            .filter(|key| older.iter().any(|run| run.records.contains_key(key)))
            .count() as u64;
        shelf.sequences[at].records.extend(output);
        let replaced = if piece.kind == Kind::Gather {
            replaced
        } else {
            0
        };
        let plan = self.planner.plan(piece.job).unwrap();
        let last = self
            .planner
            .publication(plan, piece.of as usize, size)
            .expect("no more than its inputs");
        assert!(self.planner.finish(piece, size, replaced));
        assert_eq!(self.planner.plan(piece.job).is_none(), last);
        if self.planner.plan(piece.job).is_none() {
            *self.finished_jobs.entry(piece.kind).or_default() += 1;
            let shelf = self.shelves.get_mut(&space).unwrap();
            for input in inputs {
                let at = shelf.position(input).unwrap();
                assert!(shelf.sequences.remove(at).records.is_empty());
            }
            shelf
                .sequences
                .retain(|run| run.id != piece.job || !run.records.is_empty());
        }
    }

    /// The first place that has a key, from the newest down, has its newest
    /// version.
    fn check_reads(&self) {
        for (&id, shelf) in &self.shelves {
            for (&key, &newest) in &shelf.newest {
                let mut tables = self.tables.iter().rev();
                let found = tables
                    .find_map(|table| table.records.get(&(id, key)))
                    .or_else(|| {
                        let mut runs = shelf.sequences.iter().rev();
                        runs.find_map(|run| run.records.get(&key))
                    });
                match found {
                    Some(version) => assert_eq!(*version, newest, "key {key} of {id}"),
                    None => assert!(newest.deleted, "key {key} of {id} is lost"),
                }
            }
        }
    }

    fn check_planner(&mut self) {
        let limits = self.planner.limits;
        let planner = &self.planner;
        let left = |part: &Part| match part.stage {
            Stage::Collecting => part.size,
            Stage::Gathering(job) => planner.jobs[&job].left(),
            Stage::Gathered { .. } => 0,
        };
        let parts = planner.spaces.values();
        let parts = parts.flat_map(|space| space.sealed.iter().chain([&space.open]));
        assert_eq!(planner.waiting, parts.clone().map(left).sum::<u64>());
        assert_eq!(
            planner.waiting_records,
            parts.clone().map(|part| part.records).sum::<u64>()
        );
        assert_eq!(
            planner.waiting_cost,
            parts.clone().map(|part| part.cost).sum::<u64>()
        );
        assert_eq!(planner.saving, parts.map(|part| part.saving).sum::<u64>());
        let mut wave = Wave::default();
        for (&id, space) in planner.spaces.iter().filter(|(_, s)| s.open.tables > 0) {
            wave.spaces.insert(id);
            wave.size += space.open.size;
            wave.cost += space.open.cost;
            wave.records += space.open.records;
        }
        assert_eq!(planner.wave, wave);
        assert_eq!(
            planner.packed,
            planner.spaces.values().map(Space::packed).sum::<u64>()
        );
        assert!(planner.waiting <= limits.most_waiting());
        assert_eq!(planner.running, self.running.len());
        for (at, queue) in planner.queues.iter().enumerate() {
            let queued: BTreeSet<_> = queue.jobs.iter().copied().collect();
            let jobs = planner.jobs.iter();
            let offering =
                jobs.filter(|(_, job)| job.lane as usize == at && job.pieces.claimable());
            assert_eq!(queued, offering.map(|(&id, _)| id).collect());
            assert_eq!(queued.len(), queue.jobs.len());
            assert!(queue.owed == 0 || !queued.is_empty());
        }
        for (id, job) in &planner.jobs {
            // Whatever else goes on, a worker soon takes a merge or gather.
            let claimed = self.claimed.entry(*id).or_insert(self.added);
            if !job.pieces.claimable() {
                *claimed = self.added;
            } else if job.plan.kind != Kind::Fold {
                let age = self.added - *claimed;
                assert!(
                    age <= 2 * limits.wave as u64 + 16,
                    "{job:?} after {age} tables"
                );
            }
        }
        for space in planner.spaces.values() {
            // Eight neighbours alike are merged at once, beside other merges.
            let free = space.open.runs.windows(MERGE_WIDTH).find(|runs| {
                let alike = |run: &Run| run.merge.is_none() && run.level == runs[0].level;
                runs[0].level < MERGE_LEVELS && runs.iter().all(alike)
            });
            assert!(free.is_none(), "{free:?}");
        }
        if let Some(stop) = planner.stop() {
            self.stops.insert(match stop {
                Stop::Tables => "tables",
                Stop::Runs => "runs",
                Stop::Waiting => "waiting",
                Stop::Stripes => "stripes",
            });
        }
    }

    /// Lets go of all gathers held back. Returns whether there were any.
    fn end_trainings(&mut self) -> bool {
        let spaces = self.planner.spaces.iter();
        let held: BTreeSet<_> = spaces
            .filter(|(_, s)| s.hold_gather)
            .map(|(&id, _)| id)
            .collect();
        for &id in &held {
            self.planner.set_hold_gather(id, false);
        }
        !held.is_empty()
    }

    /// Works until nothing is left to do.
    fn come_to_rest(&mut self) {
        let spaces: Vec<_> = self.shelves.keys().copied().collect();
        self.end_trainings();
        for space in spaces {
            self.planner.set_writers(space, Writers::Still);
        }
        let mut pieces = 0;
        loop {
            while self.claim() || !self.running.is_empty() {
                self.finish_any();
                pieces += 1;
                assert!(pieces < 100_000, "never at rest");
            }
            let mut paid = false;
            for &id in self.shelves.keys() {
                if let Some((bytes, _)) = self.planner.unpaid(id) {
                    self.planner.pay_idle(id, bytes);
                    paid = true;
                }
            }
            if !paid {
                break;
            }
        }
        assert!(self.tables.is_empty() && self.planner.jobs.is_empty());
        assert_eq!(self.planner.waiting, 0);
        for (id, space) in &self.planner.spaces {
            assert!(space.open.runs.is_empty() && space.sealed.is_empty());
            assert!(space.stripes.len() <= 1);
            let stripes: Vec<_> = space.stripes.iter().map(|stripe| stripe.id).collect();
            let shelf = self.shelves[id].sequences.iter().map(|run| run.id);
            assert_eq!(stripes, shelf.collect::<Vec<_>>());
        }
    }

    fn play(&mut self, steps: usize) {
        // How fast work gets done against how fast tables come changes.
        let mut effort = 50;
        for step in 0..steps {
            if step % 250 == 0 {
                effort = [5, 30, 60, 90][self.rng.below(4)];
                let kinds = [Kind::Merge, Kind::Gather, Kind::Fold];
                self.slow = kinds.get(step / 250 % 4).copied();
            }
            match self.rng.below(1000) {
                0..50 => self.disturb(),
                50 if self.chance(30) => self.drop_space(),
                51 if self.chance(30) => self.come_to_rest(),
                _ => {}
            }
            if self.planner.stop().is_none() && self.chance(60) {
                self.add_table();
            }
            for _ in 0..4 {
                if self.running.len() < self.planner.limits.workers && !self.claim() {
                    // Nothing to do, so writers are not kept waiting for it,
                    // unless for a training, which ends.
                    if self.running.is_empty() && self.planner.stop().is_some() {
                        assert!(self.end_trainings(), "{:?} for ever", self.planner.stop());
                    }
                }
                if self.chance(effort) {
                    self.finish_any();
                }
            }
            self.check_planner();
            if step % 50 == 0 {
                self.check_reads();
            }
        }
        self.come_to_rest();
        self.check_reads();
    }
}

/// Returns the ceilings that stopped writers.
fn run_model(seeds: Range<u64>, steps: usize) -> BTreeSet<&'static str> {
    let mut jobs = BTreeMap::new();
    let mut stops = BTreeSet::new();
    let mut fewer = 0;
    for seed in seeds {
        let mut model = Model::new(seed);
        model.play(steps);
        for (kind, count) in model.finished_jobs {
            *jobs.entry(kind).or_insert(0) += count;
        }
        fewer += model.fewer;
        stops.append(&mut model.stops);
    }
    for kind in [Kind::Merge, Kind::Gather, Kind::Fold] {
        assert!(jobs.get(&kind) > Some(&10), "{jobs:?}");
    }
    assert!(fewer > 10, "{fewer} jobs cut into fewer intervals");
    stops
}

#[test]
fn every_key_keeps_its_newest_version_and_every_stop_is_lifted() {
    let stops = run_model(0..8, 1000);
    let all = ["runs", "stripes", "tables", "waiting"];
    assert_eq!(Vec::from_iter(stops), all, "ceilings reached");
}

#[test]
#[ignore = "long campaign"]
fn long_planner_model() {
    run_model(100..120, 2000);
}

/// Flushes a table of `size` bytes into keyspace 0 and returns where it went.
pub(super) fn flush(planner: &mut Planner, size: u64, above: bool) -> Published {
    flush_cost(planner, size, above, size / 16)
}

fn flush_cost(planner: &mut Planner, size: u64, above: bool, waiting_cost: u64) -> Published {
    flush_records(planner, size, above, waiting_cost, 1)
}

fn flush_records(
    planner: &mut Planner,
    size: u64,
    above: bool,
    waiting_cost: u64,
    records: u64,
) -> Published {
    flush_sample(planner, size, above, waiting_cost, records, 0)
}

fn flush_sample(
    planner: &mut Planner,
    size: u64,
    above: bool,
    waiting_cost: u64,
    records: u64,
    saving: u64,
) -> Published {
    let table = planner.add_table(size);
    loop {
        let piece = planner.claim().expect("a table is waiting");
        if piece.job != table {
            let size = planner.jobs[&piece.job].share(1);
            planner.finish(piece, size, 0);
            continue;
        }
        if !planner.finish_slice(piece) {
            continue;
        }
        let held = Flushed {
            space: 0,
            size,
            waiting_cost,
            saving,
            records,
            above,
        };
        if let Some(published) = planner.flushed(piece.job, vec![held]).pop() {
            return published;
        }
    }
}

/// Does all work on offer and returns the bytes written by each kind of job.
pub(super) fn work(planner: &mut Planner) -> BTreeMap<Kind, u64> {
    let mut written = BTreeMap::new();
    while let Some(piece) = planner.claim() {
        let job = &planner.jobs[&piece.job];
        let size = job.share(piece.index + 1) - job.share(piece.index);
        *written.entry(piece.kind).or_default() += size;
        planner.finish(piece, size, 0);
    }
    written
}

fn stripes(planner: &Planner) -> Vec<u64> {
    let stripes = planner.spaces[&0].stripes.iter();
    stripes.map(|stripe| stripe.size).collect()
}

#[test]
fn a_large_table_budget_keeps_small_flushes_in_one_wave() {
    // The configured budget fits, even when two waves of it would not.
    let mut p = Planner::new(Limits::new(1 << 53, 1));
    p.add_space(0, &[]);
    p.set_writers(0, Writers::Light);
    for _ in 0..2 {
        flush_cost(&mut p, 1024, false, 64);
    }
    assert!(work(&mut p).is_empty());
    p.set_writers(0, Writers::Still);
    assert_eq!(work(&mut p)[&Kind::Gather], 2048);
}

#[test]
fn reservation_tracks_the_store_and_the_cost_of_the_waiting_files() {
    let table = 1600;
    for writers in [Writers::Pressing, Writers::Light] {
        for (base, cost, tables) in [
            (0, table, 1),
            (70, table, 10),
            (0, table / 16, 1024),
            (1024, table, 64),
        ] {
            let mut p = Planner::new(Limits::new(table, 4));
            p.add_space(0, &[base * table]);
            p.set_writers(0, writers);
            for i in 1..=tables {
                flush_cost(&mut p, table, false, cost);
                assert_eq!(p.wave.cost == 0, i == tables, "{writers:?}, {base}, {i}");
            }
            assert!(work(&mut p).contains_key(&Kind::Gather));
            assert_eq!(p.waiting, 0);
        }
    }
}

#[test]
fn a_saving_over_one_third_limits_waiting_room_to_one_table() {
    let table = 3072;
    for (cap, saving, records, early) in [
        (u64::MAX, table / 3 + 1, 8, true),
        (u64::MAX, table / 3, 128, false),
        (u64::MAX, 0, 128, false),
        (table * 4, table / 2, 8, false),
    ] {
        let mut planner = Planner::new(Limits {
            reservation: cap,
            ..Limits::new(table, 2)
        });
        planner.add_space(0, &[table * 64]);
        planner.set_writers(0, Writers::Pressing);
        planner.set_hold_gather(0, true);
        flush_sample(&mut planner, table, false, table, records, saving);
        assert_eq!(planner.wave.cost == 0, early);
        assert_eq!(planner.flush_stop(), None);
        flush_sample(&mut planner, table, false, table, records, saving);
        assert_eq!(planner.flush_stop(), early.then_some(Stop::Waiting));
        planner.set_hold_gather(0, false);
        work(&mut planner);
        assert_eq!(planner.flush_stop(), None);
        assert_eq!(planner.waiting_cost == 0, early);
        assert!(planner.reservation() > table);
    }
}

#[test]
fn a_smaller_reservation_preserves_a_claim_and_its_savings() {
    let table = 1024;
    let mut p = Planner::new(Limits::new(table, 2));
    p.add_space(0, &[64 * table]);
    p.set_writers(0, Writers::Pressing);
    flush_sample(&mut p, table, false, table, 1, table / 4);
    p.seal_wave();
    let claimed = p.claim().unwrap();
    assert_eq!(claimed.kind, Kind::Gather);
    assert!(p.reservation() > table);
    flush_sample(&mut p, table, false, table, 1, table / 2);
    assert_eq!(p.reservation(), table);
    assert_eq!(p.flush_stop(), Some(Stop::Waiting));
    p.give_back(claimed);
    assert_eq!(p.claim(), Some(claimed));
    assert!(p.finish(claimed, table, 0));
    assert_eq!((p.waiting_cost, p.saving), (table, table / 2));
    assert_eq!(p.flush_stop(), None);
    let younger = p.claim().unwrap();
    p.drop_space(0);
    assert!(!p.finish(younger, table, 0));
    assert_eq!((p.waiting_cost, p.saving, p.waiting_records), (0, 0, 0));
    assert!(p.idle());
}

#[test]
fn shrinking_the_store_never_blocks_a_wave_without_a_gather() {
    let mut p = Planner::new(Limits::new(1600, 2));
    p.add_space(0, &[]);
    p.add_space(1, &[1_000_000]);
    p.set_writers(0, Writers::Pressing);
    flush_cost(&mut p, 1600, false, 6400);
    // The only waiting run must survive dropping the other keyspace.
    p.drop_space(1);
    assert!(p.wave.cost >= 2 * p.reservation());
    assert_eq!(p.flush_stop(), None);
    p.set_writers(0, Writers::Still);
    assert!(work(&mut p).contains_key(&Kind::Gather));
}

#[test]
fn small_stripes_fold_with_each_other_and_spare_a_large_old_one() {
    let mut planner = Planner::new(Limits::new(1600, 4));
    planner.add_space(0, &[1_000_000]);
    let mut seen = Vec::new();
    for _ in 0..5 {
        flush(&mut planner, 1600, false);
        work(&mut planner);
        seen.push(stripes(&planner)[1..].to_vec());
    }
    let expected: [&[u64]; 5] = [&[1600], &[3200], &[4800], &[4800, 1600], &[8000]];
    assert_eq!(seen, expected);
}

#[test]
fn records_above_all_older_keys_extend_one_stripe() {
    let mut planner = Planner::new(Limits::new(1600, 4));
    planner.add_space(0, &[]);
    planner.set_writers(0, Writers::Pressing);
    let first = flush(&mut planner, 1600, true);
    assert_eq!(first.extended, [(0, first.table)]);
    let second = flush(&mut planner, 1600, true);
    assert_eq!(second.extended, [(0, first.table)]);
    assert_eq!(stripes(&planner), [3200]);
    assert!(work(&mut planner).is_empty());
}

#[test]
fn reclamation_starts_at_one_estimated_dead_byte_in_three() {
    for dead in [1599, 1600] {
        let mut planner = Planner::new(Limits::new(1600, 4));
        planner.add_space(0, &[3200]);
        planner.set_writers(0, Writers::Pressing);
        flush_cost(&mut planner, 1600, false, 1600);
        let gather = planner.claim().unwrap();
        assert_eq!(gather.kind, Kind::Gather);
        planner.finish(gather, 1600, dead);
        let fold = planner.claim();
        assert_eq!(fold.map(|p| p.kind), (dead == 1600).then_some(Kind::Fold));
        if let Some(piece) = fold {
            planner.finish(piece, 3200, 0);
            assert_eq!(planner.spaces[&0].dead, 0);
        }
    }
}

#[test]
fn writers_pay_for_a_fold_begun_in_a_quiet_time_once_space_is_short() {
    let mut planner = Planner::new(Limits::new(1600, 4));
    planner.add_space(0, &[1600 * 1024, 1600 * 1024]);
    let begun = planner.claim().expect("equal stripes are folded");
    planner.set_writers(0, Writers::Pressing);
    for _ in 0..1024 {
        flush(&mut planner, 1600, false);
    }
    let gather = loop {
        let piece = planner.claim().expect("the wave is gathered");
        if piece.kind == Kind::Gather {
            break piece;
        }
        let size = planner.jobs[&piece.job].share(1);
        planner.finish(piece, size, 0);
    };
    let reason = |planner: &Planner| planner.spaces[&0].fold.as_ref().unwrap().reason;
    assert_eq!(reason(&planner), Reason::Tidy);
    let mut next = Some(gather);
    while let Some(piece) = next.filter(|piece| piece.kind == Kind::Gather) {
        let size = planner.jobs[&piece.job].share(1);
        planner.finish(piece, size, 2 * size);
        next = planner.claim();
    }
    assert_eq!(reason(&planner), Reason::Space);
    planner.finish(begun, 0, 0);
}

#[test]
fn a_large_gather_waits_for_the_unpaid_part_of_its_last_pass() {
    let table = 7 * (1 << 20);
    let mut p = Planner::new(Limits::new(table, 4));
    p.add_space(0, &[]);
    p.set_writers(0, Writers::Pressing);
    for _ in 0..16 {
        flush(&mut p, table, false);
    }
    p.set_writers(0, Writers::Still);
    work(&mut p);
    flush(&mut p, table, false);
    assert!(!work(&mut p).contains_key(&Kind::Fold));
    let (bytes, periods) = p.unpaid(0).unwrap();
    assert_eq!((bytes, periods), (13 * table, 13));
    p.pay_idle(0, bytes);
    assert_eq!(p.unpaid(0), None);
    assert_eq!(work(&mut p)[&Kind::Fold], 17 * table);
    assert_eq!(p.unpaid(0), None);
}

#[test]
fn waiting_cost_seals_a_wave_and_pauses_flushes_until_gather_finishes() {
    let limits = low_limits(64);
    let budget = limits.table;
    let mut planner = Planner::new(limits);
    planner.add_space(0, &[]);
    planner.set_writers(0, Writers::Pressing);

    // The raw table is tiny, but its waiting reservation fills a wave.
    flush_cost(&mut planner, 10, false, budget);
    assert_eq!(planner.wave.cost, 0);
    assert_eq!(planner.waiting_cost, budget);
    let first = planner.claim().unwrap();
    assert_eq!(first.kind, Kind::Gather);

    // Another wave can arrive while the first one gathers. Its cost stays
    // charged even after a piece finishes, until the whole gather is done.
    flush_cost(&mut planner, 10, false, budget);
    assert_eq!(planner.waiting_cost, 2 * budget);
    assert_eq!(planner.flush_stop(), Some(Stop::Waiting));
    assert!(planner.finish(first, 10, 0));
    assert_eq!(planner.waiting_cost, budget);
    assert_eq!(planner.flush_stop(), None);

    let second = planner.claim().unwrap();
    assert_eq!(second.kind, Kind::Gather);
    planner.drop_space(0);
    assert_eq!((planner.waiting_cost, planner.wave.cost), (0, 0));
    assert!(!planner.finish(second, 10, 0));
}

#[test]
fn workers_share_the_oldest_gather_when_waiting_files_block_flushes() {
    for (reservation, expected) in [(u64::MAX, 4), (1024, 1)] {
        let mut p = Planner::new(Limits {
            reservation,
            ..Limits::new(1024, 4)
        });
        p.add_space(0, &[]);
        p.set_writers(0, Writers::Pressing);
        p.set_hold_gather(0, true);
        flush_cost(&mut p, 1024, false, 1024);
        flush_cost(&mut p, 1024, false, 1024);
        assert_eq!(p.flush_stop(), Some(Stop::Waiting));
        let first = p.claim().unwrap();
        assert_eq!(first.kind, Kind::Gather);
        assert_eq!(first.of, expected);
        for _ in 1..expected {
            let sibling = p.claim().unwrap();
            assert_eq!(sibling.job, first.job);
            p.finish(sibling, 1024 / u64::from(expected), 0);
        }
        assert_eq!(p.flush_stop(), Some(Stop::Waiting));
        p.finish(first, 1024 / u64::from(expected), 0);
        assert_eq!(p.flush_stop(), None);
    }
}

#[test]
fn initial_training_can_share_a_gather_without_spending_a_larger_window() {
    let limits = Limits::new(1024, 2);
    for (cap, rows, expected) in [(u64::MAX, 100, 1), (u64::MAX, 600, 2), (1024, 100, 2)] {
        let mut p = Planner::new(Limits {
            reservation: cap,
            ..limits
        });
        p.add_space(0, &[]);
        p.set_writers(0, Writers::Light);
        p.set_hold_gather(0, true);
        let first = flush_records(&mut p, 1024, false, 1024, rows);
        let second = flush_records(&mut p, 1024, false, 512, rows);
        p.set_writers(0, Writers::Still);
        assert!(p.claim().is_none());
        p.set_hold_gather(0, false);
        assert_eq!(p.waiting_cost, 1536);
        assert_eq!(p.waiting_records, 2 * rows);
        assert_eq!(p.queues[Lane::Gathers as usize].jobs.len(), expected);
        if expected == 1 {
            let piece = p.claim().unwrap();
            let job = &p.jobs[&piece.job];
            assert!(job.plan.bottom);
            assert_eq!(job.plan.inputs, [first.table, second.table]);
            p.give_back(piece);
        }
        work(&mut p);
        assert_eq!((p.waiting_cost, p.waiting_records, p.waiting), (0, 0, 0));
    }
}

#[test]
fn refreshing_a_dictionary_charges_the_whole_stripe_once() {
    let mut p = Planner::new(Limits::new(1000, 2));
    let id = p.add_space(0, &[10_000])[0];
    p.set_writers(0, Writers::Pressing);
    p.set_stale(0, &[(id, 1)]);
    assert_eq!(p.unpaid(0), None);
    p.set_writers(0, Writers::Still);
    assert_eq!(p.unpaid(0), None);
    // A writer that returns before the refresh starts takes precedence.
    p.set_writers(0, Writers::Pressing);
    assert!(p.claim().is_none());
    p.set_writers(0, Writers::Still);
    let first = p.claim().unwrap();
    p.give_back(first);
    work(&mut p);
    assert_eq!(p.spaces[&0].credit, 0);
    assert_eq!(p.spaces[&0].stripes[0].stale, 0);
    assert_eq!(p.unpaid(0), None);
}

#[test]
fn steady_and_uneven_arrivals_bound_both_stripes_and_fold_input() {
    let table = 1024;
    for (base, uneven, pause) in [
        (1600, false, false),
        (1, true, true),
        (16, true, false),
        (1024, true, true),
    ] {
        let initial = base * table;
        let mut p = Planner::new(Limits::new(table, 4));
        p.add_space(0, &[initial]);
        let mut rng = Rng(7);
        let (mut written, mut quiet, mut folded, mut paid) = (0, 0, 0, 0);
        let mut smallest = table;
        for step in 1..=3000 {
            let bytes = if uneven {
                1 + rng.below(table as usize) as u64
            } else {
                table
            };
            smallest = smallest.min(bytes);
            p.set_writers(0, Writers::Light);
            flush(&mut p, bytes, false);
            written += bytes;
            for writers in [Writers::Light, Writers::Still, Writers::Still] {
                p.set_writers(0, writers);
                while let Some(piece) = p.claim() {
                    let job = &p.jobs[&piece.job];
                    if piece.kind == Kind::Fold && piece.index == 0 {
                        // Count a job once on first claim. The short, early
                        // folds must still fit the budget even over many drains.
                        if p.spaces[&0].credit >= job.size {
                            paid += job.size;
                            assert!(paid <= 3 * written + quiet);
                        }
                        folded += job.size;
                        let levels = (written / smallest).ilog2();
                        assert!(folded <= (4 + u64::from(levels)) * written + quiet);
                    }
                    let size = job.share(piece.index + 1) - job.share(piece.index);
                    p.finish(piece, size, 0);
                }
                if writers == Writers::Still {
                    let count = p.spaces[&0].stripes.len();
                    let levels = ((initial + written) / smallest).ilog2() as usize;
                    assert!(count < QUIET_WIDTH + levels);
                    if (pause && step % 47 == 0 || step == 3000)
                        && let Some((shortfall, periods)) = p.unpaid(0)
                    {
                        quiet += periods * table;
                        p.pay_idle(0, shortfall);
                    }
                }
            }
        }
        assert_eq!(stripes(&p), [initial + written]);
        assert!(folded >= initial);
    }
}

#[test]
fn wide_folds_bound_active_stripes_even_without_a_pause() {
    for writers in [Writers::Light, Writers::Pressing] {
        let mut p = Planner::new(Limits {
            wave: 1,
            ..Limits::new(1024, 4)
        });
        p.add_space(0, &[1600 * 1024]);
        p.set_writers(0, writers);
        let mut folded = 0;
        let width = p.spaces[&0].fold_width(&p.limits);
        for n in 1..=3000u64 {
            flush(&mut p, 1024, false);
            folded += work(&mut p).get(&Kind::Fold).copied().unwrap_or(0);
            let count = p.spaces[&0].stripes.len();
            assert!(count <= width + (1600 + n).ilog2() as usize);
            assert!(folded <= (1 + u64::from(n.ilog2())) * n * 1024);
            if n <= width as u64 {
                assert_eq!(folded, 0);
            }
        }
    }
}

#[test]
fn cheap_records_hit_a_separate_gather_limit() {
    let page_limit = Limits {
        wave: 4,
        full_pages: 2,
        ..Limits::new(1600, 2)
    };
    for (rows, tables) in [(1, 2), (8, 4)] {
        let mut planner = Planner::new(page_limit);
        planner.add_space(0, &[]);
        planner.set_writers(0, Writers::Light);
        for n in 1..=tables {
            flush_records(&mut planner, 1024, false, 64, rows);
            assert_eq!(planner.wave.records == 0, n == tables);
        }
    }

    let limits = Limits::new(1600, 2);
    let records = limits.wave_records();
    let mut p = Planner::new(limits);
    p.add_space(0, &[1_000_000]);
    p.set_writers(0, Writers::Pressing);
    let mut pieces = Vec::new();
    for wave in 1..=2 {
        for _ in 0..20 {
            flush_records(&mut p, 1600, false, 800, records / 20);
        }
        assert!(p.waiting_cost < p.reservation());
        assert_eq!(p.wave.records, 0);
        assert_eq!(p.waiting_records, wave * records);
        while let Some(piece) = p.claim() {
            assert_eq!(piece.kind, Kind::Gather);
            pieces.push(piece);
        }
    }
    assert_eq!(p.flush_stop(), Some(Stop::Waiting));
    // A younger gather can finish first. Its reservation leaves once.
    let second = pieces.last().unwrap().job;
    for piece in pieces
        .into_iter()
        .rev()
        .take_while(|piece| piece.job == second)
    {
        let size = p.jobs[&piece.job].share(1);
        p.finish(piece, size, 0);
    }
    assert_eq!(p.waiting_records, records);
    assert_eq!(p.flush_stop(), None);
    p.drop_space(0);
    assert_eq!((p.waiting_records, p.waiting_cost), (0, 0));
}

#[test]
fn a_delayed_gather_bounds_the_stripes_that_can_appear_together() {
    let mut p = Planner::new(Limits {
        wave: 1,
        ..Limits::new(1600, 4)
    });
    p.add_space(0, &[1600]);
    p.set_writers(0, Writers::Pressing);
    flush(&mut p, 1600, false);
    let slow = p.claim().unwrap();
    assert_eq!(slow.kind, Kind::Gather);
    for _ in 0..FOLD_WIDTH {
        assert_eq!(p.flush_stop(), None);
        flush(&mut p, 1600, false);
        assert_eq!(work(&mut p)[&Kind::Gather], 1600);
        assert_eq!(p.waiting_records, 1);
        assert_eq!(stripes(&p), [1600]);
    }
    assert_eq!(p.flush_stop(), Some(Stop::Stripes));
    assert!(p.finish(slow, 1600, 0));
    assert_eq!(p.flush_stop(), None);
    let total = (FOLD_WIDTH as u64 + 2) * 1600;
    p.set_writers(0, Writers::Light);
    assert_eq!(work(&mut p)[&Kind::Fold], total);
    assert_eq!(stripes(&p), [total]);
}

#[test]
fn a_queued_fold_cannot_keep_taking_new_stripes_while_other_work_runs() {
    let table = 1600;
    let mut p = Planner::new(Limits {
        wave: 1,
        ..Limits::new(table, 4)
    });
    p.add_space(0, &[]);
    p.set_writers(0, Writers::Light);
    p.add_space(1, &[table; PRESSING_WIDTH + 1]);
    p.set_writers(1, Writers::Pressing);
    // A piece claimed ahead in the other keyspace covers many tiny
    // arrivals. Each gather goes first and enlarges the unclaimed fold.
    let slow = p.claim().unwrap();
    assert_eq!(slow.kind, Kind::Fold);
    assert_eq!(p.jobs[&slow.job].plan.space, 1);
    for _ in 0..=2 * FOLD_WIDTH {
        assert_eq!(p.flush_stop(), None);
        flush(&mut p, 32, false);
        let piece = p.claim().unwrap();
        assert_eq!(piece.kind, Kind::Gather);
        p.finish(piece, 32, 0);
    }
    assert_eq!(p.flush_stop(), Some(Stop::Stripes));
    p.finish(slow, p.jobs[&slow.job].share(1), 0);
    work(&mut p);
    assert_eq!(p.flush_stop(), None);
    assert_eq!(stripes(&p), [32 * (2 * FOLD_WIDTH as u64 + 1)]);
}

#[test]
fn easing_pressure_folds_the_backlog_at_most_once() {
    let mut p = Planner::new(Limits {
        wave: 1,
        ..Limits::new(1024, 4)
    });
    p.add_space(0, &[]);
    p.set_writers(0, Writers::Pressing);
    for _ in 0..PRESSING_WIDTH {
        flush(&mut p, 1024, false);
        assert!(!work(&mut p).contains_key(&Kind::Fold));
    }
    p.set_writers(0, Writers::Light);
    assert_eq!(work(&mut p)[&Kind::Fold], PRESSING_WIDTH as u64 * 1024);
    for _ in 0..FOLD_WIDTH {
        flush(&mut p, 1024, false);
        assert!(!work(&mut p).contains_key(&Kind::Fold));
    }
}

#[test]
fn silence_waits_for_the_last_gather_before_folding_the_load() {
    let mut p = Planner::new(Limits {
        wave: 1,
        ..Limits::new(1024, 4)
    });
    p.add_space(0, &[]);
    p.set_writers(0, Writers::Pressing);
    for _ in 0..FOLD_WIDTH + 1 {
        flush(&mut p, 1024, false);
        work(&mut p);
    }
    flush(&mut p, 1024, false);
    let last = p.claim().unwrap();
    assert_eq!(last.kind, Kind::Gather);
    p.set_writers(0, Writers::Still);
    assert_eq!(p.claim(), None);
    p.finish(last, 1024, 0);
    assert_eq!(work(&mut p)[&Kind::Fold], (FOLD_WIDTH as u64 + 2) * 1024);
}

#[test]
fn pressure_can_refresh_a_stale_bottom_but_must_pay_to_fold_live_stripes() {
    let mut p = Planner::new(Limits::new(1024, 2));
    let id = p.add_space(0, &[10_000])[0];
    p.set_writers(0, Writers::Pressing);
    p.set_stale(0, &[(id, 9_000)]);
    p.reclaim();
    assert_eq!(work(&mut p)[&Kind::Fold], 10_000);
    p.reclaim();
    assert!(p.idle());
    p.add_space(1, &[10_000, 10]);
    p.reclaim();
    assert!(p.idle());

    // Live stripes can shed upper filters and share prefixes. Only spend
    // credit already earned by writes, even if writers are still active.
    p.set_writers(1, Writers::Pressing);
    p.ingest(1, 10_000, false);
    assert!(p.idle());
    p.reclaim();
    assert_eq!(work(&mut p)[&Kind::Fold], 20_010);
    p.reclaim();
    assert!(p.idle());
}

#[test]
fn bounded_waves_seal_below_one_table_and_gather_in_quarter_pieces() {
    // A small stripe fits in one interval even when the wave is full.
    for (cap, count) in [(80, 40), (200, 16), (6400, 1)] {
        let mut p = Planner::new(Limits {
            reservation: 400,
            piece: cap,
            ..Limits::new(1600, 2)
        });
        p.add_space(0, &[]);
        p.set_writers(0, Writers::Pressing);
        flush_cost(&mut p, 800, false, 400);
        for i in 0..count {
            let piece = p.claim().unwrap();
            assert_eq!(
                (piece.kind, piece.index, piece.of),
                (Kind::Gather, i, count)
            );
            assert_eq!(p.waiting_cost, 400);
            assert!(p.finish(piece, 800 / u64::from(count), 0));
            assert_eq!(p.idle(), i + 1 == count);
        }
        assert_eq!(p.waiting_cost, 0);
        assert!(p.idle());
    }
}
