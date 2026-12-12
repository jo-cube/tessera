//! A stream-processing harness over a Tessera directory: a checkpoint schedule
//! counted in memtable charge, partitioned event threads that stop at aligned
//! barriers, and a simulated crash (drop with no further checkpoint), reopen
//! and replay. Workloads supply the per-event processing through [`Workload`].
use crate::store::Store;
use crate::{Out, Span, cpu, hist, live_heap};
use hdrhistogram::Histogram;
use std::{
    fmt::Write as _,
    fs,
    path::Path,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tessera::{
    Engine,
    diagnostics::{CheckpointReport, EngineDiagnostics, Maintenance, maintenance},
};

/// Event processing that [`drive`] runs on partitioned threads.
pub trait Workload: Sync {
    type Worker<'e>
    where
        Self: 'e;
    fn worker<'e>(&'e self, engine: &'e Engine) -> Self::Worker<'e>;
    /// Called on each thread before its first event and after every stop.
    fn resume(&self, w: &mut Self::Worker<'_>, engine: &Engine, at: usize);
    fn event(&self, w: &mut Self::Worker<'_>, i: u32);
    /// The leader's action at a boundary stop, with every thread stopped.
    fn boundary(&self, engine: &Engine, at: usize);
    /// Point gets and decoded bytes of this worker so far.
    fn read_counters(&self, w: &Self::Worker<'_>) -> (u64, u64);
}

/// A point where every thread stops before event `at`: a workload boundary
/// first, then a checkpoint carrying the offsets.
#[derive(Clone, Copy, Debug)]
pub struct Stop {
    pub at: usize,
    pub boundary: bool,
    pub checkpoint: bool,
    /// Logical bytes written since the previous checkpoint.
    pub logical: u64,
}

pub struct Schedule {
    /// Events processed before the simulated crash.
    pub end: usize,
    /// Stops in (0, end], sorted.
    pub stops: Vec<Stop>,
    /// Offset of the last checkpoint, which the reopen recovers.
    pub recovered: usize,
    /// Logical bytes of the events before `end`.
    pub logical: u64,
}

/// Places a checkpoint before each event where the charge since the previous
/// one reaches `interval`, and the crash half an interval after the last
/// checkpoint that leaves room for it. Without an interval, or when none
/// fits, one checkpoint ends the events and the crash follows at once.
/// `cost(i)` gives event `i`'s memtable charge and logical bytes, in order.
pub fn schedule(
    n: usize,
    interval: Option<usize>,
    boundaries: &[usize],
    mut cost: impl FnMut(usize) -> (usize, usize),
) -> Schedule {
    // (offset, logical bytes since the previous checkpoint, half point and
    // the logical bytes before it)
    type Point = (usize, u64, Option<(usize, u64)>);
    let mut points: Vec<Point> = Vec::new();
    let (mut charge, mut since, mut total) = (0, 0u64, 0u64);
    for i in 0..n {
        if let Some(interval) = interval {
            if charge >= interval {
                points.push((i, since, None));
                (charge, since) = (0, 0);
            }
            if let Some(last) = points.last_mut()
                && last.2.is_none()
                && charge >= interval / 2
            {
                last.2 = Some((i, total));
            }
        }
        let (c, l) = cost(i);
        charge += c;
        since += l as u64;
        total += l as u64;
    }
    let mut stops: Vec<Stop> = Vec::new();
    let (end, recovered, logical) = match points.iter().rposition(|p| p.2.is_some()) {
        Some(m) => {
            points.truncate(m + 1);
            let (half, logical) = points[m].2.unwrap();
            (half, points[m].0, logical)
        }
        None => {
            points = vec![(n, total, None)];
            (n, n, total)
        }
    };
    for &(at, logical, _) in &points {
        stops.push(Stop {
            at,
            boundary: false,
            checkpoint: true,
            logical,
        });
    }
    for &at in boundaries.iter().filter(|&&b| b > 0 && b < end) {
        match stops.iter_mut().find(|s| s.at == at) {
            Some(s) => s.boundary = true,
            None => stops.push(Stop {
                at,
                boundary: true,
                checkpoint: false,
                logical: 0,
            }),
        }
    }
    stops.sort_by_key(|s| s.at);
    Schedule {
        end,
        stops,
        recovered,
        logical,
    }
}

/// The metadata of a checkpoint at `at`: the global offset, then each
/// partition's position, as little-endian u64s.
pub fn offsets(parts: &[Vec<u32>], at: usize) -> Vec<u8> {
    let mut m = (at as u64).to_le_bytes().to_vec();
    for p in parts {
        m.extend_from_slice(&(p.partition_point(|&e| (e as usize) < at) as u64).to_le_bytes());
    }
    m
}

/// Decodes [`offsets`]: the global offset and the partition positions.
pub fn decode_offsets(m: &[u8]) -> (usize, Vec<usize>) {
    let mut words = m
        .as_chunks::<8>()
        .0
        .iter()
        .map(|w| u64::from_le_bytes(*w) as usize);
    (words.next().expect("offset metadata"), words.collect())
}

/// One committed checkpoint and what it cost the stopped threads.
pub struct Checkpoint {
    pub at: usize,
    pub logical: u64,
    pub report: CheckpointReport,
    pub wall: Duration,
    pub cpu_s: f64,
}

/// Commits a checkpoint of `engine` at offset `at`, timing it.
pub fn checkpoint(
    engine: &Engine,
    parts: &[Vec<u32>],
    at: usize,
    logical: u64,
    heap: &Sampler,
) -> Checkpoint {
    heap.phase(Phase::Checkpoint);
    let ((u, s), t) = (cpu(), Instant::now());
    engine.checkpoint_with(&offsets(parts, at)).unwrap();
    let wall = t.elapsed();
    let (u2, s2) = cpu();
    heap.phase(Phase::Steady);
    Checkpoint {
        at,
        logical,
        report: engine.last_checkpoint().unwrap(),
        wall,
        cpu_s: u2 - u + s2 - s,
    }
}

pub struct Drive {
    pub events: usize,
    pub wall: Duration,
    pub latency: Histogram<u64>,
    pub checkpoints: Vec<Checkpoint>,
    /// (offset, leader wall) for each boundary stop.
    pub boundary_stalls: Vec<(usize, Duration)>,
    pub gets: u64,
    pub decoded: u64,
}

/// Runs events `from..end` on one thread per partition, in offset order
/// within each, executing the stops in (from, end] at aligned barriers.
pub fn drive<L: Workload>(
    engine: &Engine,
    load: &L,
    parts: &[Vec<u32>],
    from: usize,
    end: usize,
    stops: &[Stop],
    heap: &Sampler,
) -> Drive {
    let stops: Vec<Stop> = stops
        .iter()
        .copied()
        .filter(|s| s.at > from && s.at <= end)
        .collect();
    let barrier = Barrier::new(parts.len());
    let leader = Mutex::new((Vec::new(), Vec::new()));
    let started = Instant::now();
    let threads: Vec<_> = thread::scope(|scope| {
        let handles: Vec<_> = parts
            .iter()
            .map(|part| {
                let (stops, barrier, leader) = (&stops, &barrier, &leader);
                scope.spawn(move || {
                    let mut w = load.worker(engine);
                    let mut next = part.partition_point(|&e| (e as usize) < from);
                    let mut h = hist();
                    load.resume(&mut w, engine, from);
                    let limits = stops.iter().map(Some).chain([None]);
                    for stop in limits {
                        let until = stop.map_or(end, |s| s.at);
                        while let Some(&i) = part.get(next).filter(|&&i| (i as usize) < until) {
                            let t = Instant::now();
                            load.event(&mut w, i);
                            h.saturating_record(t.elapsed().as_nanos() as u64);
                            next += 1;
                        }
                        let Some(stop) = stop else { break };
                        if barrier.wait().is_leader() {
                            let mut done = leader.lock().unwrap();
                            let t = Instant::now();
                            if stop.boundary {
                                load.boundary(engine, stop.at);
                                done.1.push((stop.at, t.elapsed()));
                            }
                            if stop.checkpoint {
                                done.0
                                    .push(checkpoint(engine, parts, stop.at, stop.logical, heap));
                            }
                        }
                        barrier.wait();
                        load.resume(&mut w, engine, stop.at);
                    }
                    let (gets, decoded) = load.read_counters(&w);
                    (h, gets, decoded)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let wall = started.elapsed();
    let mut latency = hist();
    for (h, _, _) in &threads {
        latency.add(h).unwrap();
    }
    let (checkpoints, boundary_stalls) = leader.into_inner().unwrap();
    Drive {
        events: end - from,
        wall,
        latency,
        checkpoints,
        boundary_stalls,
        gets: threads.iter().map(|t| t.1).sum(),
        decoded: threads.iter().map(|t| t.2).sum(),
    }
}

#[derive(Clone, Copy)]
pub enum Phase {
    Steady = 0,
    Checkpoint = 1,
    Open = 2,
}

/// Peak live heap above a reference, sampled every 10 ms, per [`Phase`].
pub struct Sampler {
    phase: Arc<AtomicU8>,
    peaks: Arc<[AtomicU64; 3]>,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Sampler {
    pub fn start(base: u64) -> Self {
        let phase = Arc::new(AtomicU8::new(0));
        let peaks = Arc::new([const { AtomicU64::new(0) }; 3]);
        let stop = Arc::new(AtomicBool::new(false));
        let (p, k, s) = (phase.clone(), peaks.clone(), stop.clone());
        let thread = thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                let heap = live_heap().saturating_sub(base);
                k[p.load(Ordering::Relaxed) as usize].fetch_max(heap, Ordering::Relaxed);
                thread::sleep(Duration::from_millis(10));
            }
        });
        Self {
            phase,
            peaks,
            stop,
            thread: Some(thread),
        }
    }
    pub fn phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Relaxed);
    }
    pub fn in_checkpoint(&self) -> bool {
        self.phase.load(Ordering::Relaxed) == Phase::Checkpoint as u8
    }
    pub fn peak(&self, phase: Phase) -> u64 {
        self.peaks[phase as usize].load(Ordering::Relaxed)
    }
}

impl Drop for Sampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
    }
}

/// Bytes of the files under `dir`.
pub fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            if m.is_dir() {
                dir_bytes(&e.path())
            } else {
                m.len()
            }
        })
        .sum()
}

/// One results row: integer and three-decimal metrics.
pub struct Row<'a>(pub &'a Out, pub String);
impl Row<'_> {
    pub fn v(&self, metric: &str, value: impl std::fmt::Display) {
        self.0.emit(&self.1, metric, value)
    }
    pub fn f(&self, metric: &str, x: f64) {
        self.v(metric, format_args!("{x:.3}"))
    }
}

pub fn cpu_since((u, s): (f64, f64)) -> f64 {
    let (u2, s2) = cpu();
    u2 - u + s2 - s
}

/// A comma list from `var`, or `default`.
pub fn list(var: &str, default: &str) -> Vec<String> {
    let v = std::env::var(var).unwrap_or_else(|_| default.into());
    v.split(',').map(str::to_owned).collect()
}

/// The checkpoint interval in memtable charge for a cadence name.
pub fn interval(cadence: &str) -> Option<usize> {
    let memtable = Store::tessera_options().memtable_size;
    match cadence {
        "1x" => Some(memtable),
        "8th" => Some(memtable / 8),
        "never" => None,
        other => panic!("cadence {other}; cadences are never,1x,8th"),
    }
}

/// Store and maintenance counters and process CPU at the start of events.
pub struct Mark {
    pub c: [u64; 3],
    pub m: Maintenance,
    pub span: Span,
}

impl Mark {
    pub fn new(store: &Store) -> Self {
        Self {
            c: store.counters(),
            m: maintenance(store.engine().unwrap()),
            span: Span::new(),
        }
    }
}

/// Write amplification and flush and compaction bytes per logical byte
/// from `mark` to counters `c`.
pub fn amp(row: &Row, mark: &Mark, c: [u64; 3], logical: u64, prefix: &str) {
    let (flush, comp) = ((c[0] - mark.c[0]) as f64, (c[1] - mark.c[1]) as f64);
    let logical = logical as f64;
    row.f(&format!("{prefix}write_amp"), (flush + comp) / flush);
    row.f(
        &format!("{prefix}flush_bytes_per_logical_byte"),
        flush / logical,
    );
    row.f(
        &format!("{prefix}compaction_bytes_per_logical_byte"),
        comp / logical,
    );
}

/// Event rate, CPU and latency, lock and wait counters, write
/// amplification, space and peak heap of the events since `mark`.
pub fn report(
    row: &Row,
    store: &Store,
    mark: &Mark,
    d: &Drive,
    cpu_s: f64,
    logical: u64,
    heap: &Sampler,
) {
    let engine = store.engine().unwrap();
    let (c1, m0, m1) = (store.counters(), &mark.m, maintenance(engine));
    let events = d.events as f64;
    let ms = |ns: u64| ns as f64 / 1e6;
    let us = |q: f64| d.latency.value_at_quantile(q) as f64 / 1e3;
    let groups = (m1.write_groups - m0.write_groups).max(1) as f64;
    for (metric, x) in [
        ("steady_wall_s", d.wall.as_secs_f64()),
        ("steady_events_s", events / d.wall.as_secs_f64()),
        ("steady_cpu_us_per_event", cpu_s * 1e6 / events),
        ("event_p50_us", us(0.5)),
        ("event_p99_us", us(0.99)),
        ("event_max_us", d.latency.max() as f64 / 1e3),
        (
            "write_locks_per_event",
            (m1.write_locks - m0.write_locks) as f64 / events,
        ),
        (
            "write_lock_wait_ns_per_event",
            (m1.write_lock_wait_ns - m0.write_lock_wait_ns) as f64 / events,
        ),
        (
            "read_locks_per_event",
            (m1.read_locks - m0.read_locks) as f64 / events,
        ),
        (
            "read_lock_wait_ns_per_event",
            (m1.read_lock_wait_ns - m0.read_lock_wait_ns) as f64 / events,
        ),
        (
            "write_group_mean",
            (m1.grouped_writes - m0.grouped_writes) as f64 / groups,
        ),
        ("writer_wait_ms", ms(m1.writer_wait_ns - m0.writer_wait_ns)),
        ("level0_wait_ms", ms(m1.level0_wait_ns - m0.level0_wait_ns)),
        ("flush_wait_ms", ms(m1.flush_wait_ns - m0.flush_wait_ns)),
        ("memory_wait_ms", ms(m1.memory_wait_ns - m0.memory_wait_ns)),
        (
            "decoded_bytes_per_get",
            d.decoded as f64 / d.gets.max(1) as f64,
        ),
    ] {
        row.f(metric, x);
    }
    if m1.record_cache_bytes > 0 {
        let hits = (m1.record_cache_hits - m0.record_cache_hits) as f64;
        let misses = (m1.record_cache_misses - m0.record_cache_misses) as f64;
        row.f(
            "record_cache_hit_pct",
            100.0 * hits / (hits + misses).max(1.0),
        );
        row.f(
            "record_cache_mib",
            m1.record_cache_bytes as f64 / (1 << 20) as f64,
        );
    }
    let sizes: Vec<String> = (0..m1.write_group_sizes.len())
        .map(|i| (m1.write_group_sizes[i] - m0.write_group_sizes[i]).to_string())
        .collect();
    row.v("write_group_sizes_1to8_9to16_17up", sizes.join(";"));
    amp(row, mark, c1, logical, "steady_");
    row.v("steady_logical_bytes", logical);
    row.v("stored_bytes", c1[2]);
    row.v(
        "memtable_charge_bytes",
        engine.engine_stats().memtable_bytes,
    );
    row.v("peak_heap_steady_bytes", heap.peak(Phase::Steady));
    row.v("peak_heap_checkpoint_bytes", heap.peak(Phase::Checkpoint));
}

/// Steady-phase checkpoint metrics, and every checkpoint in its own CSV.
pub fn checkpoints(
    row: &Row,
    first: &Checkpoint,
    cps: &[Checkpoint],
    logical: u64,
    dir: &Path,
    outdir: &str,
) {
    let total: u64 = cps.iter().map(|c| c.report.bytes_written).sum();
    let mut walls: Vec<f64> = cps.iter().map(|c| c.wall.as_secs_f64() * 1e3).collect();
    walls.sort_by(f64::total_cmp);
    let ratios: Vec<f64> = cps
        .iter()
        .map(|c| c.report.bytes_written as f64 / c.logical as f64)
        .collect();
    let sum = |f: fn(&CheckpointReport) -> usize| cps.iter().map(|c| f(&c.report)).sum::<usize>();
    row.v("checkpoints", cps.len());
    row.v("checkpoint_bytes_total", total);
    row.v("checkpoint_runs_written", sum(|r| r.runs_written));
    row.v("checkpoint_runs_reused", sum(|r| r.runs_reused));
    row.v("checkpoint_dir_bytes", dir_bytes(dir));
    for (metric, x) in [
        (
            "checkpoint_bytes_per_logical_byte",
            total as f64 / logical as f64,
        ),
        (
            "checkpoint_interval_ratio_mean",
            ratios.iter().sum::<f64>() / ratios.len() as f64,
        ),
        (
            "checkpoint_interval_ratio_max",
            ratios.iter().copied().fold(0.0, f64::max),
        ),
        ("checkpoint_cpu_s", cps.iter().map(|c| c.cpu_s).sum()),
        ("checkpoint_stall_p50_ms", walls[walls.len() / 2]),
        ("checkpoint_stall_max_ms", walls[walls.len() - 1]),
    ] {
        row.f(metric, x);
    }
    let mut csv = String::from(
        "at,logical,bytes_written,bytes_reused,runs_written,runs_reused,wall_ms,cpu_ms\n",
    );
    for c in std::iter::once(first).chain(cps) {
        let r = &c.report;
        let (wall, cpu) = (c.wall.as_secs_f64() * 1e3, c.cpu_s * 1e3);
        let _ = writeln!(
            csv,
            "{},{},{},{},{},{},{wall:.3},{cpu:.3}",
            c.at, c.logical, r.bytes_written, r.bytes_reused, r.runs_written, r.runs_reused
        );
    }
    fs::write(format!("{outdir}/checkpoints-{}.csv", row.1), csv).unwrap();
}

/// The simulated crash and its recovery: drains in memory (nothing is
/// written), drops the engine with no further checkpoint, reopens `dir`
/// with `keyspace` as the store's keyspace, gets `probe` (which must be
/// live), checks the recovered metadata and replays the events to the crash
/// point. Returns the reopened store and the number of failed checks.
#[allow(clippy::too_many_arguments)]
pub fn crash<L: Workload>(
    row: &Row,
    store: Store,
    (dir, keyspace, probe): (&Path, &str, &[u8]),
    mark: &Mark,
    plan: &Schedule,
    load: &L,
    parts: &[Vec<u32>],
    heap: &Sampler,
    base: u64,
) -> (Store, usize) {
    let heap_now = || live_heap().saturating_sub(base);
    let heap_crash = heap_now();
    // `drain()` waits for `Tail::Level0` only and may leave a level-0 tail run;
    // it does not wait for the quiet-period promotion to deeper levels.
    store.drain();
    amp(row, mark, store.counters(), plan.logical, "drained_");
    row.v("stored_bytes_state", "drained");
    if let Some(engine) = store.engine() {
        row.v("drained_level0_runs", engine.engine_stats().level0_runs);
    }
    row.v("settled_heap_bytes", heap_now());
    let stored_crash = store.counters()[2];
    drop(store);
    heap.phase(Phase::Open);
    let span = Span::new();
    let store = Store::tessera_at(dir, keyspace);
    let (open_wall, open_cpu) = (span.t.elapsed().as_secs_f64(), cpu_since(span.cpu));
    let engine = store.engine().unwrap();
    let mut r = store.reader();
    assert!(store.get(probe, &mut r, |v| v.is_some()));
    row.f("reopen_first_get_ms", span.t.elapsed().as_secs_f64() * 1e3);
    drop(r);
    heap.phase(Phase::Steady);
    row.f("reopen_wall_s", open_wall);
    row.f("reopen_cpu_s", open_cpu);
    row.v("reopen_peak_heap_bytes", heap.peak(Phase::Open));
    row.v(
        "heap_bytes_crash_open",
        format_args!("{heap_crash};{}", heap_now()),
    );
    row.v(
        "stored_bytes_crash_open",
        format_args!("{stored_crash};{}", store.counters()[2]),
    );

    // Replay from the offsets in the recovered metadata to the crash point.
    let meta = engine.metadata().unwrap();
    let (from, _) = decode_offsets(&meta);
    let bad = usize::from(from != plan.recovered || meta != offsets(parts, from));
    let stops: Vec<Stop> = plan
        .stops
        .iter()
        .filter(|s| s.boundary)
        .map(|s| Stop {
            checkpoint: false,
            ..*s
        })
        .collect();
    let rd = drive(engine, load, parts, from, plan.end, &stops, heap);
    row.v("replay_events", rd.events);
    row.f("replay_s", rd.wall.as_secs_f64());
    (store, bad)
}
