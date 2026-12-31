//! Loads of up to billions of records played against the planner with a price
//! per job. Prices are multiples of what flushing a record costs, taken to be
//! a microsecond unless `FLUSH_MICROS` says otherwise. The times compare rules
//! with each other; they promise nothing.
//!
//! Run on request:
//! `scripts/validate.sh exec 900 just work-counts`

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::Instant;

use super::*;
use crate::test_support::Rng;

/// Raw bytes one record is charged in a table.
const RECORD: u64 = 1121;
const TABLE: u64 = 64 << 20;

/// Simulated time, in microseconds.
type Micros = f64;
const SECOND: Micros = 1e6;

/// The price of flushing a record, and of everything else against it.
fn flush_micros() -> Micros {
    let set = std::env::var("FLUSH_MICROS").ok();
    set.map_or(1.0, |text| text.parse().expect("a number"))
}
const ORDERED_FLUSH: f64 = 0.8;
const MERGE: f64 = 0.09;
const GATHER: f64 = 1.6;
/// A fold of eight stripes, and what each doubling of them adds.
const FOLD: f64 = 1.3;
const WIDER_FOLD: f64 = 0.04;
/// What a writer spends on a record.
const WRITE: f64 = 0.5;

#[derive(Clone, Copy)]
struct Machine {
    name: &'static str,
    workers: usize,
    /// Cores that running writers take from the workers.
    writers: usize,
    /// Writers that share the writing.
    writing: f64,
    /// Factor on the price of every job.
    slow: f64,
}

const FIVE: Machine = Machine {
    name: "5 workers, 1 writer beside them",
    workers: 5,
    writers: 0,
    writing: 1.0,
    slow: 1.0,
};
const FIFTEEN: Machine = Machine {
    name: "15 slower cores, 3 of them writing",
    workers: 15,
    writers: 3,
    writing: 3.0,
    slow: 2.5,
};
const SIXTY_FOUR: Machine = Machine {
    name: "64 slower cores, 13 of them writing",
    workers: 64,
    writers: 13,
    writing: 13.0,
    slow: 2.5,
};

#[derive(Clone, Copy, PartialEq)]
enum Keys {
    /// New keys all over the key space.
    New,
    /// Each key above the last.
    Ordered,
    /// Evenly chosen from this many.
    Among(f64),
}

#[derive(Clone, Copy)]
enum Step {
    Load(u64),
    /// Records at a fixed rate per second.
    Trickle(u64, f64),
    Pause(f64),
    /// Until no work is left, then a minute.
    Settle,
}

struct Scenario {
    name: String,
    base: u64,
    spaces: u32,
    keys: Keys,
    /// Raw bytes per byte that they take while they wait.
    packing: u64,
    steps: Vec<Step>,
    /// Compressions a record may take, all work finished.
    compressions: f64,
}

#[derive(Clone, Copy, PartialEq)]
enum Event {
    Done(Piece),
    TableFull(u64),
    /// Nothing was written for a second.
    Silence,
    NextStep,
    Sample,
}

struct Timed(Micros, u64, Event);
impl PartialEq for Timed {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Timed {}
impl PartialOrd for Timed {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Timed {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.total_cmp(&other.0).then(self.1.cmp(&other.1))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Writing {
    /// Filling a table of this many records.
    Running,
    /// Holding a full table.
    Stopped(u64),
    Resting,
}

#[derive(Default, Clone, Copy)]
struct Totals {
    written: f64,
    flushed: f64,
    merged: f64,
    gathered: f64,
    folded: f64,
    idle: Micros,
    busy: Micros,
    stopped: Micros,
    stopped_idle: Micros,
}

struct World {
    machine: Machine,
    flush_micros: Micros,
    keys: Keys,
    packing: u64,
    /// Whether flush samples predict a further halving at gather.
    saves_half: bool,
    spaces: u32,
    planner: Planner,
    rng: Rng,
    now: Micros,
    events: BinaryHeap<Reverse<Timed>>,
    order: u64,
    busy: usize,
    writing: Writing,
    left: u64,
    rate: Option<f64>,
    totals: Totals,
    stops: [Micros; 4],
    /// How long the writer has waited with this table, and the longest wait.
    stop: Micros,
    longest_stop: Micros,
    peak_waiting: u64,
    peak_packed: u64,
    runs_met: Vec<u32>,
    marks: Vec<(u64, Micros)>,
    /// Calls, nanoseconds in all and in the longest: for a piece, and for
    /// telling that one is done.
    claims: (u64, u128, u128),
    finishes: (u64, u128, u128),
}

fn clock<T>(calls: &mut (u64, u128, u128), call: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = call();
    let took = start.elapsed().as_nanos();
    *calls = (calls.0 + 1, calls.1 + took, calls.2.max(took));
    result
}

impl World {
    fn new(machine: Machine, limits: Limits, scenario: &Scenario) -> Self {
        let mut planner = Planner::new(limits);
        let base = scenario.base * RECORD / u64::from(scenario.spaces);
        for space in 0..scenario.spaces {
            let stripes: &[u64] = if base > 0 { &[base] } else { &[] };
            planner.add_space(space, stripes);
            planner.set_writers(space, Writers::Still);
        }
        Self {
            machine,
            flush_micros: flush_micros(),
            keys: scenario.keys,
            packing: scenario.packing,
            saves_half: false,
            spaces: scenario.spaces,
            planner,
            rng: Rng(7),
            now: 0.0,
            events: BinaryHeap::new(),
            order: 0,
            busy: 0,
            writing: Writing::Resting,
            left: 0,
            rate: None,
            totals: Totals::default(),
            stops: [0.0; 4],
            stop: 0.0,
            longest_stop: 0.0,
            peak_waiting: 0,
            peak_packed: 0,
            runs_met: Vec::new(),
            marks: Vec::new(),
            claims: (0, 0, 0),
            finishes: (0, 0, 0),
        }
    }

    fn at(&mut self, delay: Micros, event: Event) {
        self.order += 1;
        self.events
            .push(Reverse(Timed(self.now + delay, self.order, event)));
    }

    fn set_writers(&mut self, writers: Writers) {
        for space in 0..self.spaces {
            self.planner.set_writers(space, writers);
        }
    }

    /// Records of `size` bytes left when sets of these sizes are merged.
    fn union(&self, sizes: impl Iterator<Item = u64>) -> f64 {
        match self.keys {
            Keys::Among(keys) => {
                let keys = keys * RECORD as f64 / f64::from(self.spaces);
                keys * (1.0 - sizes.map(|size| 1.0 - size as f64 / keys).product::<f64>())
            }
            _ => sizes.sum::<u64>() as f64,
        }
    }

    fn fill_table(&mut self) {
        let records = self.left.min(TABLE / RECORD);
        if records == 0 {
            self.writing = Writing::Resting;
            self.rate = None;
            self.at(SECOND, Event::Silence);
            self.at(0.0, Event::NextStep);
            return;
        }
        self.left -= records;
        self.writing = Writing::Running;
        let machine = &self.machine;
        let write = WRITE * self.flush_micros * machine.slow / machine.writing;
        let each = self.rate.map_or(write, |rate| SECOND / rate);
        self.at(records as f64 * each, Event::TableFull(records));
    }

    fn hand_over(&mut self, records: u64) {
        self.stop = 0.0;
        self.planner.add_table(records * RECORD);
        self.totals.written += records as f64;
        self.marks.push((self.totals.written as u64, self.now));
        self.fill_table();
    }

    fn cost(&mut self, piece: Piece) -> Micros {
        let uneven = 0.6 + 0.8 * self.rng.below(1001) as f64 / 1000.0;
        let (size, each) = match piece.kind {
            Kind::Flush => {
                let tables = &self.planner.tables;
                let table = tables.iter().find(|table| table.id == piece.job);
                let size = table.map_or(0, |table| table.size) / u64::from(piece.of);
                let ordered = self.keys == Keys::Ordered;
                (size, if ordered { ORDERED_FLUSH } else { 1.0 })
            }
            kind => {
                let job = &self.planner.jobs[&piece.job];
                let each = match kind {
                    Kind::Merge => MERGE,
                    Kind::Gather => GATHER,
                    _ => FOLD + WIDER_FOLD * (job.plan.inputs.len() as f64 / 8.0).log2().max(0.0),
                };
                (job.share(1), each)
            }
        };
        let records = size as f64 / RECORD as f64;
        50.0 + records * each * self.flush_micros * self.machine.slow * uneven
    }

    fn finish(&mut self, piece: Piece) {
        if piece.kind == Kind::Flush {
            let tables = &self.planner.tables;
            let table = tables.iter().find(|table| table.id == piece.job).unwrap();
            let size = table.size;
            self.totals.flushed += size as f64 / f64::from(piece.of) / RECORD as f64;
            if clock(&mut self.finishes, || self.planner.finish_slice(piece)) {
                let held = (0..self.spaces)
                    .map(|space| Flushed {
                        space,
                        size: size / u64::from(self.spaces),
                        waiting_cost: size / u64::from(self.spaces) / self.packing,
                        saving: if self.saves_half {
                            size / u64::from(self.spaces) / self.packing / 2
                        } else {
                            0
                        },
                        records: size / u64::from(self.spaces) / RECORD,
                        above: self.keys == Keys::Ordered,
                    })
                    .collect();
                clock(&mut self.finishes, || self.planner.flushed(piece.job, held));
            }
            return;
        }
        let job = &self.planner.jobs[&piece.job];
        let space = &self.planner.spaces[&job.plan.space];
        let of = f64::from(piece.of);
        let (size, replaced) = match piece.kind {
            Kind::Fold => {
                let stripes = &space.stripes[space.fold.as_ref().unwrap().stripes.clone()];
                (self.union(stripes.iter().map(|stripe| stripe.size)), 0.0)
            }
            _ => {
                let mut runs = space.sealed.iter().chain([&space.open]);
                let runs = runs
                    .find_map(|part| {
                        let first = job.plan.inputs[0];
                        let at = part.runs.iter().position(|run| run.id == first)?;
                        Some(&part.runs[at..at + job.plan.inputs.len()])
                    })
                    .unwrap();
                let size = self.union(runs.iter().map(|run| run.size));
                let old = self.union(space.stripes.iter().map(|stripe| stripe.size));
                let replaced = match self.keys {
                    Keys::Among(keys) if piece.kind == Kind::Gather => {
                        size * old / (keys * RECORD as f64 / f64::from(self.spaces))
                    }
                    _ => 0.0,
                };
                (size, replaced)
            }
        };
        let records = size / of / RECORD as f64;
        match piece.kind {
            Kind::Merge => self.totals.merged += records,
            Kind::Gather => self.totals.gathered += records,
            _ => self.totals.folded += records,
        }
        let (size, replaced) = ((size / of) as u64, (replaced / of) as u64);
        let finish = || self.planner.finish(piece, size, replaced);
        assert!(clock(&mut self.finishes, finish));
    }

    fn free_workers(&self) -> usize {
        let writing = match self.writing {
            Writing::Running if self.rate.is_none() => self.machine.writers,
            _ => 0,
        };
        self.machine.workers.saturating_sub(writing + self.busy)
    }

    fn dispatch(&mut self) {
        loop {
            if let Writing::Stopped(records) = self.writing
                && self.planner.stop().is_none()
            {
                self.hand_over(records);
            }
            if self.free_workers() == 0 {
                return;
            }
            let Some(piece) = clock(&mut self.claims, || self.planner.claim()) else {
                return;
            };
            self.busy += 1;
            let cost = self.cost(piece);
            self.at(cost, Event::Done(piece));
        }
    }

    /// Sorted sequences below the tables that a reader of a random key meets.
    fn runs_met(&mut self) -> u32 {
        let space = self.rng.below(self.spaces as usize) as u32;
        let key = self.rng.below(1 << 20) as f64 / f64::from(1 << 20);
        let space = &self.planner.spaces[&space];
        let done = |job: &Id| {
            let pieces = &self.planner.jobs[job].pieces;
            key < 1.0 - f64::from(pieces.unfinished) / f64::from(pieces.of)
        };
        let parts = space.sealed.iter().chain([&space.open]).map(|part| {
            let gathered = match &part.stage {
                Stage::Collecting => false,
                Stage::Gathering(job) => done(job),
                Stage::Gathered { .. } => true,
            };
            if gathered { 1 } else { part.runs.len() }
        });
        let folded = space.fold.as_ref().map_or(0, |fold| {
            let saved = fold.stripes.len() - 1;
            if done(&fold.job) { saved } else { 0 }
        });
        (parts.sum::<usize>() + space.stripes.len() - folded) as u32
    }

    fn advance(&mut self, to: Micros) {
        let passed = to - self.now;
        let idle = self.free_workers();
        self.totals.idle += idle as f64 * passed;
        self.totals.busy += self.busy as f64 * passed;
        if let Writing::Stopped(_) = self.writing {
            self.totals.stopped += passed;
            self.stop += passed;
            self.longest_stop = self.longest_stop.max(self.stop);
            if idle > 0 {
                self.totals.stopped_idle += passed;
            }
            if let Some(stop) = self.planner.stop() {
                self.stops[stop as usize] += passed;
            }
        }
        self.now = to;
    }

    /// Runs one step to its end.
    fn step(&mut self, step: Step) {
        match step {
            Step::Load(records) | Step::Trickle(records, _) => {
                self.left = records;
                self.rate = None;
                self.set_writers(Writers::Pressing);
                if let Step::Trickle(_, rate) = step {
                    self.rate = Some(rate);
                    self.set_writers(Writers::Light);
                }
                self.fill_table();
            }
            Step::Pause(seconds) => self.at(seconds * SECOND, Event::NextStep),
            Step::Settle => {}
        }
        loop {
            self.dispatch();
            self.peak_waiting = self.peak_waiting.max(self.planner.waiting);
            let Some(Reverse(Timed(time, _, event))) = self.events.pop() else {
                return;
            };
            if event != Event::Silence || self.writing == Writing::Resting {
                self.advance(time);
            }
            match event {
                Event::Done(piece) => {
                    self.busy -= 1;
                    self.finish(piece);
                }
                Event::TableFull(records) => {
                    if self.planner.stop().is_none() {
                        self.hand_over(records);
                    } else {
                        self.writing = Writing::Stopped(records);
                    }
                }
                Event::Silence if self.writing == Writing::Resting => {
                    self.set_writers(Writers::Still);
                }
                Event::Silence => {}
                Event::NextStep => return,
                Event::Sample => {
                    let packed = self.planner.spaces.values().map(Space::packed).sum();
                    self.peak_packed = self.peak_packed.max(packed);
                    let met = self.runs_met();
                    self.runs_met.push(met);
                    if self.busy > 0 || self.writing != Writing::Resting {
                        self.at(0.02 * SECOND, Event::Sample);
                    }
                }
            }
        }
    }
}

fn since(now: Totals, then: Totals) -> Totals {
    Totals {
        written: now.written - then.written,
        flushed: now.flushed - then.flushed,
        merged: now.merged - then.merged,
        gathered: now.gathered - then.gathered,
        folded: now.folded - then.folded,
        idle: now.idle - then.idle,
        busy: now.busy - then.busy,
        stopped: now.stopped - then.stopped,
        stopped_idle: now.stopped_idle - then.stopped_idle,
    }
}

fn play(machine: Machine, limits: Limits, scenario: &Scenario) -> Outcome {
    let mut flatness = 1.0;
    let mut world = World::new(machine, limits, scenario);
    world.step(Step::Settle);
    let settled = |world: &World| -> (usize, f64) {
        let each = world.planner.spaces.values();
        let count = |space: &Space| {
            let parts = space.sealed.iter().chain([&space.open]);
            space.stripes.len() + parts.map(|part| part.runs.len()).sum::<usize>()
        };
        let total: usize = each.clone().map(count).sum();
        let worst = each.map(count).max().unwrap_or(0);
        (worst, total as f64 / world.planner.spaces.len() as f64)
    };
    println!("\n{} | {}", scenario.name, machine.name);
    let before = settled(&world).0;
    let mut after_bursts = Vec::new();
    let mut last_written = 0.0;
    world.at(0.0, Event::Sample);
    for &step in &scenario.steps {
        let resting = world.busy == 0 && world.writing == Writing::Resting;
        if resting && !matches!(step, Step::Settle) && world.events.is_empty() {
            world.at(0.0, Event::Sample);
        }
        world.step(step);
        match step {
            Step::Load(_) | Step::Trickle(..) => last_written = world.now,
            Step::Settle => after_bursts.push(settled(&world).0),
            Step::Pause(_) => {}
        }
    }
    let total = since(world.totals, Totals::default());
    let n = total.written;
    let per = |amount: f64| amount / n;
    let seconds = |time: Micros| time / SECOND;
    println!(
        "  compressions {:.3} = flush {:.3} + gather {:.3} + fold {:.3}; key passes {:.2}",
        per(total.flushed + total.gathered + total.folded),
        per(total.flushed),
        per(total.gathered),
        per(total.folded),
        per(total.merged),
    );
    println!(
        "  accepted {:.1} s ({:.2} M/s), finished {:.1} s ({:.2} M/s)",
        seconds(last_written),
        n / last_written,
        seconds(world.now),
        n / world.now,
    );
    if scenario.steps.len() <= 2 {
        let mut tenths = Vec::new();
        let (mut then, mut next) = ((0, 0.0), 1);
        for &(written, time) in &world.marks {
            if written as f64 >= n * f64::from(next) / 10.0 {
                tenths.push((written - then.0) as f64 / (time - then.1));
                then = (written, time);
                next += 1;
            }
        }
        let late = &tenths[2.min(tenths.len())..];
        let mean = late.iter().sum::<f64>() / late.len() as f64;
        let least = late.iter().copied().fold(f64::MAX, f64::min);
        flatness = least / mean;
        let shown: Vec<_> = tenths.iter().map(|rate| format!("{rate:.2}")).collect();
        println!(
            "  tenths {} M/s; slowest after the second {:.3} of their mean",
            shown.join(" "),
            flatness
        );
    }
    world.runs_met.sort_unstable();
    let met = &world.runs_met;
    println!(
        "  runs met: mean {:.1}, p99 {}, worst {}; at rest {} worst, {:.2} mean (before {})",
        met.iter().map(|&runs| f64::from(runs)).sum::<f64>() / met.len() as f64,
        met[met.len() * 99 / 100],
        met[met.len() - 1],
        settled(&world).0,
        settled(&world).1,
        before,
    );
    if after_bursts.len() > 1 {
        println!("  at rest after each burst {after_bursts:?}");
    }
    println!(
        "  waiting at most {:.1} M records; workers idle {:.1} s, busy {:.1} s; writers stopped \
         {:.2} s, {:.3} s of it beside an idle worker, {:.3} s at once; by \
         tables/runs/waiting/stripes {:.1?} s",
        world.peak_waiting as f64 / RECORD as f64 / 1e6,
        seconds(total.idle),
        seconds(total.busy),
        seconds(total.stopped),
        seconds(total.stopped_idle),
        seconds(world.longest_stop),
        world.stops.map(seconds),
    );
    if let Keys::Among(keys) = scenario.keys {
        println!(
            "  stripes hold at most {:.2} times the live records",
            world.peak_packed as f64 / RECORD as f64 / keys
        );
    }
    for (name, (calls, total, worst)) in [("claims", world.claims), ("ends", world.finishes)] {
        println!(
            "  {calls} {name}, {} ns each on average, {} us at worst",
            total / u128::from(calls),
            worst / 1000,
        );
    }
    let first_rest = after_bursts.first().copied().unwrap_or(0);
    Outcome {
        compressions: per(total.flushed + total.gathered + total.folded),
        flatness,
        runs_added: after_bursts.iter().max().unwrap_or(&first_rest) - before,
        waiting: world.peak_waiting as f64 / limits.most_waiting() as f64,
        stopped_idle: total.stopped_idle / last_written,
        longest_stop: seconds(world.longest_stop),
    }
}

/// What the rule is judged by.
struct Outcome {
    compressions: f64,
    /// The slowest tenth after the second against the mean of those.
    flatness: f64,
    /// The most sorted runs at rest after a burst, beyond those before all.
    runs_added: usize,
    /// The share of what may wait that did.
    waiting: f64,
    /// The share of the writing time that writers stood beside an idle worker.
    stopped_idle: f64,
    /// The longest that a writer waited with a full table, in seconds.
    longest_stop: f64,
}

fn scenarios() -> Vec<Scenario> {
    const M: u64 = 1_000_000;
    let new = |name: &str, base, spaces, keys, compressions, steps| Scenario {
        name: name.to_string(),
        base: base * M,
        spaces,
        keys,
        packing: 16,
        steps,
        compressions,
    };
    let load = |records: u64| vec![Step::Load(records * M), Step::Settle];
    let bursts = || [Step::Load(M), Step::Settle].repeat(20);
    let trickle = |rate| vec![Step::Trickle(32 * M, rate), Step::Settle];
    let mut pauses = [Step::Load(20 * M), Step::Pause(2.0)].repeat(50);
    pauses.push(Step::Settle);
    let resumed = vec![
        Step::Load(2500 * M),
        Step::Pause(30.0),
        Step::Load(2500 * M),
        Step::Settle,
    ];
    let some = Keys::Among(64e6);
    let mut small_waves = new("3B in small waves", 0, 1, Keys::New, 5.1, load(3000));
    small_waves.packing = 3;
    vec![
        new("random 64M", 0, 1, Keys::New, 2.1, load(64)),
        new("random 200M", 0, 1, Keys::New, 3.1, load(200)),
        new("random 1B", 0, 1, Keys::New, 3.1, load(1000)),
        new("random 3B", 0, 1, Keys::New, 3.1, load(3000)),
        new("random 6B", 0, 1, Keys::New, 4.1, load(6000)),
        new("ordered 200M", 0, 1, Keys::Ordered, 1.1, load(200)),
        new("64M in 2000 keyspaces", 0, 2000, Keys::New, 2.1, load(64)),
        new("500M in 2000 keyspaces", 0, 2000, Keys::New, 3.1, load(500)),
        new("20 bursts of 1M on 10M", 10, 1, Keys::New, 10.0, bursts()),
        new("20 bursts of 1M on 64M", 64, 1, Keys::New, 10.0, bursts()),
        new("20 bursts of 1M on 3B", 3000, 1, Keys::New, 10.0, bursts()),
        new("32M at 10K/s on 64M", 64, 1, Keys::New, 7.0, trickle(1e4)),
        new("32M at 100K/s on 64M", 64, 1, Keys::New, 7.0, trickle(1e5)),
        new("1B, 2 s pause every 20M", 0, 1, Keys::New, 4.1, pauses),
        // Two growing groups can cross the pause before the final pass.
        new("2.5B twice, 30 s between", 0, 1, Keys::New, 4.1, resumed),
        new("1B updates of 64M keys", 64, 1, some, 4.1, load(1000)),
        small_waves,
    ]
}

fn play_and_check(machine: Machine, scenario: &Scenario) {
    let outcome = play(machine, Limits::new(TABLE, machine.workers), scenario);
    assert!(outcome.compressions <= scenario.compressions);
    assert!(outcome.waiting <= 1.0);
    // On shared cores even a stopped writer can leave a worker idle
    // waiting for the last interval of a wide fold or gather. Small waves
    // bring the ceiling on what may wait closer.
    let idle = match (machine.writers, scenario.packing) {
        (0, _) => 0.001,
        (_, 16) => 0.002,
        _ => 0.005,
    };
    assert!(outcome.stopped_idle < idle);
    assert!(outcome.longest_stop < 2.0, "{}", outcome.longest_stop);
    if scenario.name.contains("bursts") {
        assert!(outcome.runs_added <= 3);
    }
    if scenario.name == "random 3B" {
        assert!(outcome.flatness >= 0.9);
    }
}

#[test]
fn waiting_room_follows_the_records_still_to_gather() {
    for spaces in [1, 32] {
        let scenario = Scenario {
            name: "changing record costs".to_string(),
            base: 0,
            spaces,
            keys: Keys::New,
            packing: 32,
            steps: vec![],
            compressions: 3.0,
        };
        let limits = Limits::new(TABLE, FIVE.workers);
        let mut world = World::new(FIVE, limits, &scenario);
        world.saves_half = true;
        // Each wave costs one table after just over 32 flushes. Even
        // a second wave and the two started flushes fit in this load.
        let load = Step::Load(128 * (TABLE / RECORD));
        world.step(load);
        assert!(world.totals.gathered > 0.0);
        assert!(world.peak_waiting <= (2 * 33 + limits.tables as u64) * TABLE);
        world.step(Step::Settle);
        assert_eq!(world.planner.waiting_cost, 0);

        // The very same waiting charge fits in a single wave when
        // a gather no longer promises to save space.
        world.saves_half = false;
        let before = world.totals.gathered;
        world.step(load);
        assert_eq!(world.totals.gathered, before);
        world.step(Step::Settle);
        assert_eq!(world.planner.waiting_cost, 0);
    }
}

#[test]
fn records_are_compressed_rarely_and_bursts_leave_few_stripes() {
    let chosen = ["random 64M", "20 bursts of 1M on 64M"];
    for scenario in scenarios()
        .iter()
        .filter(|one| chosen.contains(&&*one.name))
    {
        play_and_check(FIVE, scenario);
    }
}

/// Each fold of a large store takes in the ones before it, and so holds
/// several times what is written until the next one is due.
#[test]
fn no_writer_waits_for_a_whole_fold() {
    let limits = Limits {
        wave: 4,
        ..Limits::new(TABLE, FIVE.workers)
    };
    let load = Scenario {
        name: "random 150M in small waves".to_string(),
        base: 0,
        spaces: 1,
        keys: Keys::New,
        packing: 16,
        steps: vec![Step::Load(150_000_000), Step::Settle],
        compressions: 6.0,
    };
    let outcome = play(FIVE, limits, &load);
    assert!(outcome.longest_stop < 1.0, "{}", outcome.longest_stop);
}

#[test]
#[ignore = "prints a table"]
fn loads_of_all_sizes() {
    for scenario in scenarios() {
        for machine in [FIVE, FIFTEEN] {
            play_and_check(machine, &scenario);
        }
        if scenario.name == "random 3B" {
            play_and_check(SIXTY_FOUR, &scenario);
        }
    }
}

/// What the ceiling on stripes, the size of a wave and the silence that counts
/// as still trade against each other.
#[test]
#[ignore = "prints a table"]
fn settings_compared() {
    let all = scenarios();
    for stripes in [16, 48, 96] {
        println!("\n=== folds under load from {stripes} stripes");
        let limits = Limits {
            stripes,
            ..Limits::new(TABLE, FIFTEEN.workers)
        };
        for at in [2, 3, 4] {
            play(FIFTEEN, limits, &all[at]);
        }
    }
    for wave in [256, 512, 2048] {
        println!("\n=== waves of {wave} tables");
        let limits = Limits {
            wave,
            ..Limits::new(TABLE, FIFTEEN.workers)
        };
        for at in [0, 1, 3] {
            play(FIFTEEN, limits, &all[at]);
        }
    }
}

#[test]
#[ignore = "prints a table"]
fn steady_arrivals_and_frozen_tables() {
    let mut p = Planner::new(Limits::new(TABLE, FIVE.workers));
    p.add_space(0, &[1600 * TABLE]);
    let mut counts = Vec::new();
    let mut folded = 0;
    for n in 1..=3000 {
        // More than a second between arrivals, short of the quiet deadline.
        p.set_writers(0, Writers::Light);
        tests::flush(&mut p, TABLE, false);
        folded += tests::work(&mut p).get(&Kind::Fold).copied().unwrap_or(0);
        p.set_writers(0, Writers::Still);
        folded += tests::work(&mut p).get(&Kind::Fold).copied().unwrap_or(0);
        counts.push(p.spaces[&0].stripes.len());
        if [100, 300, 1000, 3000].contains(&n) {
            println!(
                "{n} arrivals: mean {:.2} max {} folded {:.3}",
                counts[n / 2..].iter().sum::<usize>() as f64 * 2.0 / n as f64,
                counts.iter().max().unwrap(),
                folded as f64 / TABLE as f64 / n as f64
            );
        }
    }
    for machine in [FIVE, FIFTEEN, SIXTY_FOUR] {
        for scenario in scenarios().iter().take(2) {
            for tables in [2, 4] {
                println!("frozen {tables}");
                play(
                    machine,
                    Limits {
                        tables,
                        ..Limits::new(TABLE, machine.workers)
                    },
                    scenario,
                );
            }
        }
    }
}
