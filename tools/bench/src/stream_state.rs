//! `stream_state`: per-key running aggregates and tumbling window counts on
//! dataset C, with aligned checkpoints, a simulated crash, reopen and replay.
use crate::data::{Data, Rng, mix};
use crate::store::Store;
use crate::stream::{self, Mark, Row, Sampler, Workload, cpu_since};
use crate::{MOUNT, MemoryReference, Out, Span, live_heap, zipf};
use std::{fs, io::Write as _, path::Path, sync::Mutex, time::Instant};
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

/// The selected (threads, cadence) configurations.
pub fn matrix() -> Vec<(usize, String)> {
    let cadences = stream::list("TESSERA_BENCH_SS_CADENCE", "never,1x,8th");
    let mut m = Vec::new();
    for t in stream::list("TESSERA_BENCH_SS_THREADS", "4") {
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

/// Inputs, checkpoint schedule and oracle, all before any timing.
fn prepare(
    data: &Data,
    threads: usize,
    cadence: &str,
) -> (Events, stream::Schedule, Agg, Vec<(u64, u64)>) {
    let n = data.recs.len();
    let ev = events(n, threads);
    let interval = stream::interval(cadence);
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
    let mark = Mark::new(&store);
    crate::trace_phase(&format!("{} steady", row.1));
    let d = stream::drive(engine, &load, &ev.parts, 0, plan.end, &plan.stops, &heap);
    let cpu_s = cpu_since(mark.span.cpu);
    stream::report(&row, &store, &mark, &d, cpu_s, plan.logical, &heap);
    stream::checkpoints(&row, &first, &d.checkpoints, plan.logical, &dir, outdir);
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

    // Crash, reopen, metadata check and replay to the crash point.
    drop(b);
    let probe = data.recs[ev.keys[0] as usize].key();
    let (store, failed) = stream::crash(
        &row,
        store,
        (&dir, "state", probe),
        &mark,
        &plan,
        &load,
        &ev.parts,
        &heap,
        base,
    );
    let engine = store.engine().unwrap();
    let mut r = store.reader();
    bad += failed;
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
