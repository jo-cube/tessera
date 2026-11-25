//! A stream-processing harness over a Tessera directory: a checkpoint schedule
//! counted in memtable charge, partitioned event threads that stop at aligned
//! barriers, and a simulated crash (drop with no further checkpoint), reopen
//! and replay. Workloads supply the per-event processing through [`Workload`].
use crate::{cpu, hist, live_heap};
use hdrhistogram::Histogram;
use std::{
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tessera::{Engine, diagnostics::CheckpointReport};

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
    use tessera::diagnostics::EngineDiagnostics;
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
pub fn dir_bytes(dir: &std::path::Path) -> u64 {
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
