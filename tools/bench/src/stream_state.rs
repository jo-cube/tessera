//! `stream_state`: per-key running aggregates and tumbling window counts on
//! dataset C, with aligned checkpoints, a simulated crash, reopen and replay.
use crate::data::{Data, Rng, mix};
use crate::store::Store;
use crate::stream::{self, Phase, Sampler, Stop, Workload};
use crate::{MOUNT, MemoryReference, Out, Span, cpu, live_heap, zipf};
use std::{fmt::Write as _, fs, io::Write as _, path::Path, sync::Mutex, time::Instant};
use tessera::{Engine, Keyspace, Reader, WriteBatch, diagnostics::*};

const WINDOWS: usize = 8;
const SEED: u64 = 0x73747265616d;

/// Event key indices and deltas (pure functions of the seed and offset),
/// and each partition's event offsets in order.
struct Events {
    keys: Vec<u32>,
    deltas: Vec<u16>,
    parts: Vec<Vec<u32>>,
}

fn events(n: usize, threads: usize) -> Events {
    let z = zipf::ScrambledZipfian::new(n, 0.99, SEED);
    let keys: Vec<u32> = (0..n)
        .map(|i| z.sample(Rng(SEED ^ i as u64).unit()) as u32)
        .collect();
    let deltas = (0..n)
        .map(|i| (mix(!SEED ^ i as u64) % 1000) as u16)
        .collect();
    let mut parts = vec![Vec::new(); threads];
    for (i, &k) in keys.iter().enumerate() {
        parts[(mix(k as u64 ^ 0x70617274) % threads as u64) as usize].push(i as u32);
    }
    Events {
        keys,
        deltas,
        parts,
    }
}

/// Byte ranges of the `c` and `s` numbers in a dataset C value.
fn numbers(v: &[u8]) -> [(usize, usize); 2] {
    [b"\"c\":", b"\"s\":"].map(|tag: &[u8; 4]| {
        let at = v.windows(4).position(|w| w == tag).unwrap() + 4;
        (at, at + v[at..].iter().position(|&b| b == b',').unwrap())
    })
}

fn parse(v: &[u8], (a, b): (usize, usize)) -> u64 {
    std::str::from_utf8(&v[a..b]).unwrap().parse().unwrap()
}

/// `v` with its `c` and `s` numbers replaced.
fn rewrite(v: &[u8], c: u64, s: u64, out: &mut Vec<u8>) {
    let [(c0, c1), (s0, s1)] = numbers(v);
    out.clear();
    out.extend_from_slice(&v[..c0]);
    write!(out, "{c}").unwrap();
    out.extend_from_slice(&v[c1..s0]);
    write!(out, "{s}").unwrap();
    out.extend_from_slice(&v[s1..]);
}

fn digits(x: u64) -> usize {
    x.checked_ilog10().map_or(1, |d| d as usize + 1)
}

/// The expected aggregate of every key.
struct Agg {
    c: Vec<u64>,
    s: Vec<u64>,
    /// Value length without its two numbers.
    base: Vec<u8>,
}

impl Agg {
    fn new(data: &Data) -> Self {
        let n = data.recs.len();
        let mut a = Self {
            c: Vec::with_capacity(n),
            s: Vec::with_capacity(n),
            base: Vec::with_capacity(n),
        };
        for i in 0..n {
            let v = data.value(i);
            let [c, s] = numbers(v);
            a.c.push(parse(v, c));
            a.s.push(parse(v, s));
            a.base.push((v.len() - (c.1 - c.0) - (s.1 - s.0)) as u8);
        }
        a
    }
    /// Applies an event; returns the new value length.
    fn apply(&mut self, k: usize, d: u16) -> usize {
        self.c[k] += 1;
        self.s[k] += u64::from(d);
        self.base[k] as usize + digits(self.c[k]) + digits(self.s[k])
    }
}

fn window(i: usize, n: usize) -> usize {
    i * WINDOWS / n
}

struct WindowClose {
    window: usize,
    scan_s: f64,
    entries: u64,
    ok: bool,
    drop_s: f64,
    stored: [usize; 2],
    heap: [u64; 2],
}

struct StreamState<'d> {
    data: &'d Data,
    ev: &'d Events,
    /// Event count and delta sum per window, over the events before the crash.
    expect: Vec<(u64, u64)>,
    closed: Mutex<Vec<WindowClose>>,
    base_heap: u64,
}

struct Worker<'e> {
    engine: &'e Engine,
    reader: Reader<'e>,
    batch: WriteBatch,
    state: Keyspace,
    win: Option<Keyspace>,
    value: Vec<u8>,
    gets: u64,
}

/// Every entry of `ks`, summed: (entries, count, sum).
fn scan_window(reader: &mut Reader<'_>, ks: &Keyspace) -> (u64, u64, u64) {
    let (mut entries, mut count, mut sum) = (0, 0, 0);
    let mut scan = reader.prefix(ks, b"");
    while let Some((_, v)) = scan.next().unwrap() {
        entries += 1;
        count += u64::from_le_bytes(v[..8].try_into().unwrap());
        sum += u64::from_le_bytes(v[8..].try_into().unwrap());
    }
    (entries, count, sum)
}

impl Workload for StreamState<'_> {
    type Worker<'e>
        = Worker<'e>
    where
        Self: 'e;
    fn worker<'e>(&'e self, engine: &'e Engine) -> Worker<'e> {
        Worker {
            engine,
            reader: engine.reader(),
            batch: WriteBatch::new(),
            state: engine.keyspace("state").unwrap(),
            win: None,
            value: Vec::with_capacity(128),
            gets: 0,
        }
    }
    fn resume(&self, w: &mut Worker<'_>, engine: &Engine, at: usize) {
        let n = self.ev.keys.len();
        let name = format!("win-{}", window(at.min(n - 1), n));
        w.win = Some(engine.keyspace(&name).unwrap());
    }
    fn event(&self, w: &mut Worker<'_>, i: u32) {
        let (k, d) = (
            self.ev.keys[i as usize] as usize,
            self.ev.deltas[i as usize],
        );
        let key = self.data.recs[k].key();
        let v = w.reader.get(&w.state, key).unwrap().expect("loaded state");
        let [c, s] = numbers(v);
        let (c, s) = (parse(v, c) + 1, parse(v, s) + u64::from(d));
        rewrite(v, c, s, &mut w.value);
        let win = w.win.as_ref().unwrap();
        let (count, sum) = w.reader.get(win, key).unwrap().map_or((0, 0), |v| {
            let word = |r: std::ops::Range<usize>| u64::from_le_bytes(v[r].try_into().unwrap());
            (word(0..8), word(8..16))
        });
        let mut wv = [0u8; 16];
        wv[..8].copy_from_slice(&(count + 1).to_le_bytes());
        wv[8..].copy_from_slice(&(sum + u64::from(d)).to_le_bytes());
        w.batch.put(&w.state, key, &w.value);
        w.batch.put(win, key, &wv);
        w.engine.write(&w.batch).unwrap();
        w.batch.clear();
        w.gets += 2;
    }
    /// Emits window `w - 2` by scanning it in full, then drops it.
    fn boundary(&self, engine: &Engine, at: usize) {
        let w = window(at, self.ev.keys.len());
        let Some(closing) = w.checked_sub(2) else {
            return;
        };
        let name = format!("win-{closing}");
        let ks = engine.existing_keyspace(&name).unwrap().unwrap();
        let (stored0, heap0) = (engine.engine_stats().run_bytes, live_heap());
        let t = Instant::now();
        let (entries, count, sum) = scan_window(&mut engine.reader(), &ks);
        let scan_s = t.elapsed().as_secs_f64();
        drop(ks);
        let t = Instant::now();
        assert!(engine.drop_keyspace(&name).unwrap());
        let drop_s = t.elapsed().as_secs_f64();
        self.closed.lock().unwrap().push(WindowClose {
            window: closing,
            scan_s,
            entries,
            ok: (count, sum) == self.expect[closing],
            drop_s,
            stored: [stored0, engine.engine_stats().run_bytes],
            heap: [heap0, live_heap()].map(|h| h.saturating_sub(self.base_heap)),
        });
    }
    fn read_counters(&self, w: &Worker<'_>) -> (u64, u64) {
        (w.gets, w.reader.counters().decoded_bytes)
    }
}

fn list(var: &str, default: &str) -> Vec<String> {
    let v = std::env::var(var).unwrap_or_else(|_| default.into());
    v.split(',').map(str::to_owned).collect()
}

/// The selected (threads, cadence) configurations.
pub fn matrix() -> Vec<(usize, String)> {
    let cadences = list("TESSERA_BENCH_SS_CADENCE", "never,1x,8th");
    let mut m = Vec::new();
    for t in list("TESSERA_BENCH_SS_THREADS", "4") {
        let t: usize = t.parse().expect("integer thread count");
        assert!(t >= 1);
        for c in &cadences {
            assert!(["never", "1x", "8th"].contains(&c.as_str()), "cadence {c}");
            m.push((t, c.clone()));
        }
    }
    m
}

pub fn run(data: &Data, outdir: &str, out: &Out) {
    assert!(data.key_len == 20, "stream_state runs on dataset C");
    for (threads, cadence) in matrix() {
        config(data, threads, &cadence, outdir, out);
    }
}

/// One results row: integer and three-decimal metrics.
struct Row<'a>(&'a Out, String);
impl Row<'_> {
    fn v(&self, metric: &str, value: impl std::fmt::Display) {
        self.0.emit(&self.1, metric, value)
    }
    fn f(&self, metric: &str, x: f64) {
        self.v(metric, format_args!("{x:.3}"))
    }
}

/// Inputs, checkpoint schedule and oracle, all before any timing.
fn prepare(
    data: &Data,
    threads: usize,
    cadence: &str,
) -> (Events, stream::Schedule, Agg, Vec<(u64, u64)>) {
    let n = data.recs.len();
    let ev = events(n, threads);
    let memtable = crate::store::Store::tessera_options().memtable_size;
    let interval = match cadence {
        "1x" => Some(memtable),
        "8th" => Some(memtable / 8),
        _ => None,
    };
    let bounds: Vec<usize> = (1..WINDOWS).map(|j| (j * n).div_ceil(WINDOWS)).collect();
    let charge = |len: usize| 1 + data.key_len + len + ENTRY_OVERHEAD;
    let mut agg = Agg::new(data);
    let plan = stream::schedule(n, interval, &bounds, |i| {
        let len = agg.apply(ev.keys[i] as usize, ev.deltas[i]);
        (charge(len) + charge(16), 2 * data.key_len + len + 16)
    });
    let mut agg = Agg::new(data);
    let mut expect = vec![(0u64, 0u64); WINDOWS];
    for i in 0..plan.end {
        agg.apply(ev.keys[i] as usize, ev.deltas[i]);
        let w = &mut expect[window(i, n)];
        *w = (w.0 + 1, w.1 + u64::from(ev.deltas[i]));
    }
    (ev, plan, agg, expect)
}

fn config(data: &Data, threads: usize, cadence: &str, outdir: &str, out: &Out) {
    let row = Row(out, format!("stream_state_t{threads}_{cadence}"));
    let n = data.recs.len();
    let t = Instant::now();
    let (ev, plan, agg, expect) = prepare(data, threads, cadence);
    row.f("events_generate_s", t.elapsed().as_secs_f64());
    row.v("events", plan.end);
    let memory = MemoryReference::capture();
    let base = memory.heap;
    let heap_now = || live_heap().saturating_sub(base);
    let heap = Sampler::start(base);
    assert!(Path::new(MOUNT).exists(), "stream_state needs the RAM disk");
    let dir = Path::new(MOUNT).join(format!("ss-t{threads}-{cadence}"));
    assert!(!dir.exists(), "{} exists", dir.display());
    let load = StreamState {
        data,
        ev: &ev,
        expect,
        closed: Mutex::new(Vec::new()),
        base_heap: base,
    };

    // Load: every record into `state`, shuffled, 256 per batch; drain; commit offset 0.
    let store = Store::tessera_at(&dir, "state");
    let engine = store.engine().unwrap();
    let mut perm: Vec<u32> = (0..n as u32).collect();
    Rng(SEED).shuffle(&mut perm);
    let span = Span::new();
    let mut b = store.batch();
    for chunk in perm.chunks(256) {
        for &i in chunk {
            b.push(data.recs[i as usize].key(), Some(data.value(i as usize)));
        }
        store.write(&mut b);
    }
    store.drain();
    let load_wall = span.t.elapsed().as_secs_f64();
    let first = stream::checkpoint(engine, &ev.parts, 0, 0, &heap);
    row.f("load_wall_s", load_wall);
    row.f("load_records_s", n as f64 / load_wall);
    row.f("load_cpu_s", cpu_since(span.cpu));
    row.f("load_checkpoint_wall_s", first.wall.as_secs_f64());
    row.v("load_checkpoint_bytes", first.report.bytes_written);
    row.v("load_stored_bytes", store.counters()[2]);

    // Steady: the events up to the crash point, with stops at aligned barriers.
    let (c0, m0) = (store.counters(), maintenance(engine));
    let span = Span::new();
    let d = stream::drive(engine, &load, &ev.parts, 0, plan.end, &plan.stops, &heap);
    let cpu_s = cpu_since(span.cpu);
    let (c1, m1) = (store.counters(), maintenance(engine));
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
    let sizes: Vec<String> = (0..m1.write_group_sizes.len())
        .map(|i| (m1.write_group_sizes[i] - m0.write_group_sizes[i]).to_string())
        .collect();
    row.v("write_group_sizes_1to8_9to16_17up", sizes.join(";"));
    let amp = |c: [u64; 3], prefix: &str| {
        let (flush, comp) = ((c[0] - c0[0]) as f64, (c[1] - c0[1]) as f64);
        let logical = plan.logical as f64;
        row.f(&format!("{prefix}write_amp"), (flush + comp) / flush);
        row.f(
            &format!("{prefix}flush_bytes_per_logical_byte"),
            flush / logical,
        );
        row.f(
            &format!("{prefix}compaction_bytes_per_logical_byte"),
            comp / logical,
        );
    };
    amp(c1, "steady_");
    row.v("steady_logical_bytes", plan.logical);
    row.v("stored_bytes", c1[2]);
    row.v(
        "memtable_charge_bytes",
        engine.engine_stats().memtable_bytes,
    );
    row.v("peak_heap_steady_bytes", heap.peak(Phase::Steady));
    row.v("peak_heap_checkpoint_bytes", heap.peak(Phase::Checkpoint));
    checkpoints(&row, &first, &d.checkpoints, plan.logical, &dir, outdir);
    for w in load.closed.lock().unwrap().iter() {
        let p = format!("win{}_", w.window);
        let stall = d
            .boundary_stalls
            .iter()
            .find(|s| window(s.0, n) == w.window + 2)
            .unwrap()
            .1;
        row.f(&format!("{p}scan_ms"), w.scan_s * 1e3);
        row.f(&format!("{p}scan_entries_s"), w.entries as f64 / w.scan_s);
        row.v(&format!("{p}entries"), w.entries);
        row.f(&format!("{p}drop_ms"), w.drop_s * 1e3);
        row.f(&format!("{p}stall_ms"), stall.as_secs_f64() * 1e3);
        row.v(
            &format!("{p}stored_bytes_before_after"),
            format_args!("{};{}", w.stored[0], w.stored[1]),
        );
        row.v(
            &format!("{p}heap_bytes_before_after"),
            format_args!("{};{}", w.heap[0], w.heap[1]),
        );
    }
    let mut bad = load
        .closed
        .lock()
        .unwrap()
        .drain(..)
        .filter(|w| !w.ok)
        .count();

    // Crash: drain in memory (nothing is written), drop with no checkpoint, reopen.
    let heap_crash = heap_now();
    store.drain();
    amp(store.counters(), "drained_");
    row.v("settled_heap_bytes", heap_now());
    let stored_crash = store.counters()[2];
    drop((b, store));
    heap.phase(Phase::Open);
    let span = Span::new();
    let store = Store::tessera_at(&dir, "state");
    let (open_wall, open_cpu) = (span.t.elapsed().as_secs_f64(), cpu_since(span.cpu));
    let engine = store.engine().unwrap();
    let mut r = store.reader();
    assert!(
        store.get(data.recs[ev.keys[0] as usize].key(), &mut r, |v| v
            .is_some())
    );
    row.f("reopen_first_get_ms", span.t.elapsed().as_secs_f64() * 1e3);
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
    let (from, _) = stream::decode_offsets(&meta);
    bad += usize::from(from != plan.recovered || meta != stream::offsets(&ev.parts, from));
    let stops: Vec<Stop> = plan
        .stops
        .iter()
        .filter(|s| s.boundary)
        .map(|s| Stop {
            checkpoint: false,
            ..*s
        })
        .collect();
    let rd = stream::drive(engine, &load, &ev.parts, from, plan.end, &stops, &heap);
    row.v("replay_events", rd.events);
    row.f("replay_s", rd.wall.as_secs_f64());
    bad += load.closed.lock().unwrap().iter().filter(|w| !w.ok).count();

    // Oracle: sampled state keys exact, live windows summed, dropped windows gone.
    let mut rng = Rng(SEED ^ 0x6f7261636c65);
    let mut want = Vec::new();
    for j in 0..20_000 {
        let k = if j % 2 == 0 {
            ev.keys[rng.n(plan.end)] as usize
        } else {
            rng.n(n)
        };
        rewrite(data.value(k), agg.c[k], agg.s[k], &mut want);
        bad += store.get(data.recs[k].key(), &mut r, |v| v != Some(&want[..])) as usize;
    }
    let last = window(plan.end - 1, n);
    for w in 0..WINDOWS {
        let live = w + 1 >= last && w <= last;
        bad += match engine.existing_keyspace(&format!("win-{w}")).unwrap() {
            Some(ks) if live => {
                let (_, count, sum) = scan_window(&mut engine.reader(), &ks);
                usize::from((count, sum) != load.expect[w])
            }
            ks => usize::from(live || ks.is_some()),
        };
    }
    row.v(
        "oracle",
        if bad == 0 {
            "pass".to_string()
        } else {
            format!("FAIL({bad})")
        },
    );

    // Point gets on the reopened state for 1.5 s.
    let t = Instant::now();
    let mut gets = 0usize;
    while t.elapsed().as_millis() < 1500 {
        for _ in 0..256 {
            let k = ev.keys[(gets * 7919) % plan.end] as usize;
            store.get(data.recs[k].key(), &mut r, |v| {
                std::hint::black_box(v.is_some())
            });
            gets += 1;
        }
    }
    row.f("reopened_gets_s", gets as f64 / t.elapsed().as_secs_f64());
    drop(r);
    drop((store, heap));
    fs::remove_dir_all(&dir).unwrap();
}

/// Steady-phase checkpoint metrics, and every checkpoint in its own CSV.
fn checkpoints(
    row: &Row,
    first: &stream::Checkpoint,
    cps: &[stream::Checkpoint],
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
    row.v("checkpoint_dir_bytes", stream::dir_bytes(dir));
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

fn cpu_since((u, s): (f64, f64)) -> f64 {
    let (u2, s2) = cpu();
    u2 - u + s2 - s
}
