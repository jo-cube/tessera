//! `view`: a materialized view of dataset A (or B) with readers beside the
//! writers. `rows` holds each key's latest record, `index` an empty entry
//! per bucket ++ key (bucket = hash of the value mod 64), and `agg` per
//! 8-byte group the live count, the sum of value lengths and the last
//! offset. A rebuild writes every record; then upserts and deletes maintain
//! the view under aligned checkpoints, a simulated crash, reopen and replay.
use crate::data::{DELETED, Data, ORIGINAL, Rng, UPDATED, mix};
use crate::stream::{self, Mark, Row, Sampler, Schedule, Workload, cpu_since};
use crate::{MOUNT, MemoryReference, Out, hist, store::Store, zipf};
use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::{fs, hint::black_box, path::Path, thread, time::Duration, time::Instant};
use tessera::diagnostics::{ENTRY_OVERHEAD, Maintenance, ReaderDiagnostics, maintenance};
use tessera::{Engine, Keyspace, Reader, WriteBatch};

const SEED: u64 = 0x76696577;
const QUERIES: usize = 1 << 20;
/// Memtable charge and logical bytes of an `agg` put.
const AGG: (usize, usize) = (1 + 8 + 24 + ENTRY_OVERHEAD, 32);

fn bucket(v: &[u8]) -> u8 {
    let h = v.chunks(8).fold(0u64, |h, c| {
        let mut w = [0; 8];
        w[..c.len()].copy_from_slice(c);
        (h.rotate_left(23) ^ u64::from_le_bytes(w)).wrapping_mul(0x9e3779b97f4a7c15)
    });
    (mix(h) % 64) as u8
}

fn image(data: &Data, k: usize, s: u8) -> Option<&[u8]> {
    match s {
        ORIGINAL => Some(data.value(k)),
        UPDATED => Some(data.update(k)),
        _ => None,
    }
}

fn group(data: &Data, k: usize) -> usize {
    u64::from_be_bytes(data.recs[k].key()[..8].try_into().unwrap()) as usize
}

fn gkey(g: usize) -> [u8; 8] {
    (g as u64).to_be_bytes()
}

fn ikey(b: u8, key: &[u8]) -> Vec<u8> {
    [&[b][..], key].concat()
}

fn dec(v: &[u8]) -> [u64; 3] {
    std::array::from_fn(|j| u64::from_le_bytes(v[j * 8..j * 8 + 8].try_into().unwrap()))
}

/// The index entries a row change removes and adds: only on a bucket change.
fn delta(old: Option<u8>, new: Option<u8>) -> [Option<u8>; 2] {
    if old == new { [None; 2] } else { [old, new] }
}

/// A group aggregate after one row's value length changes from `old` to
/// `new` (`None`: no row) at offset `pos`.
fn fold(a: &mut [u64; 3], old: Option<u64>, new: Option<u64>, pos: usize) {
    a[0] = a[0] + u64::from(new.is_some()) - u64::from(old.is_some());
    a[1] = a[1] + new.unwrap_or(0) - old.unwrap_or(0);
    a[2] = pos as u64;
}

fn add(a: (usize, usize), b: (usize, usize)) -> (usize, usize) {
    (a.0 + b.0, a.1 + b.1)
}

/// The expected view: each record's state and each group's aggregate.
#[derive(Clone)]
struct Sim {
    state: Vec<u8>,
    agg: Vec<[u64; 3]>,
}

impl Sim {
    /// Applies an after-image at offset `pos`; returns the memtable charge
    /// and logical bytes of its row and index operations.
    fn apply(&mut self, data: &Data, k: usize, s: u8, pos: usize) -> (usize, usize) {
        let [old, new] = [self.state[k], s].map(|s| image(data, k, s));
        let [gone, added] = delta(old.map(bucket), new.map(bucket));
        let ix = usize::from(gone.is_some()) + usize::from(added.is_some());
        let len = |v: Option<&[u8]>| v.map(|v| v.len() as u64);
        fold(&mut self.agg[group(data, k)], len(old), len(new), pos);
        self.state[k] = s;
        let logical = data.key_len * (1 + ix) + ix + len(new).unwrap_or(0) as usize;
        (logical + (1 + ix) * (1 + ENTRY_OVERHEAD), logical)
    }
}

/// Everything the timed phases index. Rebuild batch `b` writes the records
/// `rb[rb_start[b]..rb_start[b + 1]]`; event `i` writes after-image `ops[i]`
/// of record `keys[i]`. A query's length gives its kind: 16 gets `rows`, 8
/// gets `agg`, 9 scans an `index` prefix.
struct Events {
    keys: Vec<u32>,
    ops: Vec<u8>,
    parts: Vec<Vec<u32>>,
    rb: Vec<u32>,
    rb_start: Vec<usize>,
    rb_parts: Vec<Vec<u32>>,
    queries: Vec<Vec<u8>>,
}

/// Inputs, rebuild stops, the steady schedule and the expected view at the
/// crash point, all generated before timing.
fn prepare(data: &Data, w: usize, cadence: &str) -> (Events, Schedule, Schedule, Sim) {
    let (n, interval) = (data.recs.len(), stream::interval(cadence));
    let part = |k: u32| (mix(group(data, k as usize) as u64 ^ 0x70617274) % w as u64) as usize;
    // Rebuild batches: each partition's records in the shuffled order, 64 at a time.
    let mut perm: Vec<u32> = (0..n as u32).collect();
    Rng(SEED).shuffle(&mut perm);
    let (mut rb, mut rb_start, mut rb_parts) = (Vec::new(), vec![0], vec![Vec::new(); w]);
    let mut pending = vec![Vec::new(); w];
    for (j, &k) in perm.iter().enumerate() {
        pending[part(k)].push(k);
        for p in 0..w {
            if pending[p].len() == 64 || (j + 1 == n && !pending[p].is_empty()) {
                rb_parts[p].push(rb_start.len() as u32 - 1);
                rb.append(&mut pending[p]);
                rb_start.push(rb.len());
            }
        }
    }
    let mut sim = Sim {
        state: vec![DELETED; n],
        agg: vec![[0; 3]; data.groups.len()],
    };
    let costs: Vec<_> = rb_start
        .windows(2)
        .map(|b| {
            let (mut c, mut groups) = ((0, 0), Vec::new());
            for (&k, pos) in rb[b[0]..b[1]].iter().zip(b[0]..) {
                let k = k as usize;
                if !groups.contains(&group(data, k)) {
                    groups.push(group(data, k));
                    c = add(c, AGG);
                }
                c = add(c, sim.apply(data, k, ORIGINAL, pos));
            }
            c
        })
        .collect();
    let mut rebuild = stream::schedule(costs.len(), interval, &[], |b| costs[b]);
    rebuild.stops.retain(|s| s.at < costs.len());
    rebuild.logical = costs.iter().map(|c| c.1 as u64).sum();

    // Steady events: scrambled Zipfian keys, 2% deletes, otherwise the
    // other prepared value of the key where it has one.
    let rebuilt = sim.clone();
    let z = zipf::ScrambledZipfian::new(n, 0.99, SEED);
    let keys: Vec<u32> = (0..n)
        .map(|i| z.sample(Rng(SEED ^ i as u64).unit()) as u32)
        .collect();
    let mut ops = Vec::with_capacity(n);
    let costs: Vec<_> = keys
        .iter()
        .enumerate()
        .map(|(i, &k)| {
            let k = k as usize;
            let s = match sim.state[k] {
                _ if mix(!SEED ^ i as u64).is_multiple_of(50) => DELETED,
                ORIGINAL if data.recs[k].has_update() => UPDATED,
                _ => ORIGINAL,
            };
            ops.push(s);
            add(sim.apply(data, k, s, n + i), AGG)
        })
        .collect();
    let plan = stream::schedule(n, interval, &[], |i| costs[i]);
    let mut sim = rebuilt;
    for i in 0..plan.end {
        sim.apply(data, keys[i] as usize, ops[i], n + i);
    }
    let mut parts = vec![Vec::new(); w];
    for (i, &k) in keys.iter().enumerate() {
        parts[part(k)].push(i as u32);
    }

    // Reader queries: 80% rows (own Zipfian, 10% misses), 15% agg, 5% index scans.
    let (zr, mut rng) = (
        zipf::ScrambledZipfian::new(n, 0.99, !SEED),
        Rng(SEED ^ 0x71),
    );
    let queries = (0..QUERIES)
        .map(|_| {
            let (x, g) = (rng.n(100), gkey(rng.n(data.groups.len())));
            match x {
                0..80 => {
                    let k = zr.sample(rng.unit());
                    let key = [data.recs[k].key_buf(), data.miss(k)][usize::from(rng.n(10) == 0)];
                    key.as_slice().to_vec()
                }
                80..95 => g.to_vec(),
                _ => ikey(rng.n(64) as u8, &g),
            }
        })
        .collect();
    let ev = Events {
        keys,
        ops,
        parts,
        rb,
        rb_start,
        rb_parts,
        queries,
    };
    (ev, rebuild, plan, sim)
}

struct View<'d> {
    data: &'d Data,
    ev: &'d Events,
    rebuild: bool,
}

struct Worker<'e> {
    engine: &'e Engine,
    reader: Reader<'e>,
    batch: WriteBatch,
    ks: [Keyspace; 3],
    overlay: Vec<(usize, [u64; 3])>,
    gets: u64,
}

fn keyspaces(engine: &Engine) -> [Keyspace; 3] {
    ["rows", "index", "agg"].map(|name| engine.keyspace(name).unwrap())
}

impl Workload for View<'_> {
    type Worker<'e>
        = Worker<'e>
    where
        Self: 'e;
    fn worker<'e>(&'e self, engine: &'e Engine) -> Worker<'e> {
        let (reader, batch, ks) = (engine.reader(), WriteBatch::new(), keyspaces(engine));
        let overlay = Vec::new();
        Worker {
            engine,
            reader,
            batch,
            ks,
            overlay,
            gets: 0,
        }
    }
    fn resume(&self, _: &mut Worker<'_>, _: &Engine, _: usize) {}
    /// A rebuild batch or a steady event: per record, get the old row and
    /// (once per group in the batch) the aggregate; write the row, the index
    /// delta and the aggregates in one batch.
    fn event(&self, w: &mut Worker<'_>, i: u32) {
        let (data, ev, i) = (self.data, self.ev, i as usize);
        let range = match self.rebuild {
            true => ev.rb_start[i]..ev.rb_start[i + 1],
            false => i..i + 1,
        };
        for j in range {
            let (k, s, pos) = match self.rebuild {
                true => (ev.rb[j] as usize, ORIGINAL, j),
                false => (ev.keys[j] as usize, ev.ops[j], data.recs.len() + j),
            };
            let (key, g) = (data.recs[k].key(), group(data, k));
            let a = w.overlay.iter().position(|o| o.0 == g).unwrap_or_else(|| {
                let a = w.reader.get(&w.ks[2], &gkey(g)).unwrap();
                w.overlay.push((g, a.map_or([0; 3], dec)));
                w.gets += 1;
                w.overlay.len() - 1
            });
            let old = w.reader.get(&w.ks[0], key).unwrap();
            let old = old.map(|v| (v.len() as u64, bucket(v)));
            let new = image(data, k, s);
            let [gone, added] = delta(old.map(|o| o.1), new.map(bucket));
            if let Some(b) = gone {
                w.batch.delete(&w.ks[1], &ikey(b, key));
            }
            if let Some(b) = added {
                w.batch.put(&w.ks[1], &ikey(b, key), b"");
            }
            match new {
                Some(v) => w.batch.put(&w.ks[0], key, v),
                None => w.batch.delete(&w.ks[0], key),
            }
            let len = new.map(|v| v.len() as u64);
            fold(&mut w.overlay[a].1, old.map(|o| o.0), len, pos);
            w.gets += 1;
        }
        for (g, a) in w.overlay.drain(..) {
            let v: Vec<u8> = a.iter().flat_map(|x| x.to_le_bytes()).collect();
            w.batch.put(&w.ks[2], &gkey(g), &v);
        }
        w.engine.write(&w.batch).unwrap();
        w.batch.clear();
    }
    fn boundary(&self, _: &Engine, _: usize) {}
    fn read_counters(&self, w: &Worker<'_>) -> (u64, u64) {
        (w.gets, w.reader.counters().decoded_bytes)
    }
}

fn thread_cpu() -> f64 {
    // SAFETY: an all-zero timespec is valid; clock_gettime only writes it.
    let mut t: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) };
    t.tv_sec as f64 + t.tv_nsec as f64 / 1e9
}

/// One reader's latency (get, get during a checkpoint, scan, scan during a
/// checkpoint), operations and decoded bytes (gets, scans), thread CPU and
/// the thread CPU of its scans and pacing waits.
struct Reads([Histogram<u64>; 4], [u64; 2], [u64; 2], f64, f64, f64);

/// One reader cycling through the queries from its own start until `stop`.
fn read(
    ev: &Events,
    engine: &Engine,
    start: usize,
    heap: &Sampler,
    stop: &AtomicBool,
    rate: f64,
) -> Reads {
    let (ks, mut r, cpu) = (keyspaces(engine), engine.reader(), thread_cpu());
    let mut out = Reads(
        std::array::from_fn(|_| hist()),
        [0; 2],
        [0; 2],
        0.0,
        0.0,
        0.0,
    );
    let (epoch, mut scheduled, mut waiting_cpu) = (Instant::now(), 0u64, 0.0);
    for q in ev.queries.iter().cycle().skip(start) {
        if rate > 0.0 {
            // A fixed schedule with one millisecond of lookahead lets us sleep
            // in useful slices. Discard older slots after a stall: no backlog.
            let elapsed = epoch.elapsed().as_secs_f64();
            let due = scheduled as f64 / rate;
            if due - elapsed >= 0.001 {
                let c = thread_cpu();
                thread::sleep(std::time::Duration::from_secs_f64(due - elapsed));
                waiting_cpu += thread_cpu() - c;
            } else if elapsed - due > 0.001 {
                scheduled = (elapsed * rate) as u64;
            }
            scheduled += 1;
        }
        if stop.load(Relaxed) {
            break;
        }
        let scan = usize::from(q.len() == 9);
        let (d0, during) = (r.counters().decoded_bytes, heap.in_checkpoint());
        let t = Instant::now();
        if scan == 1 {
            // Scans are about 5% of queries: timing them leaves gets untouched.
            let c = thread_cpu();
            let mut s = r.prefix(&ks[1], q);
            let mut n = 0;
            while n < 100 && s.next().unwrap().is_some() {
                n += 1;
            }
            black_box(n);
            drop(s);
            out.4 += thread_cpu() - c;
        } else {
            let ks = &ks[if q.len() == 8 { 2 } else { 0 }];
            black_box(r.get(ks, q).unwrap().is_some());
        }
        let during = usize::from(during || heap.in_checkpoint());
        out.0[2 * scan + during].saturating_record(t.elapsed().as_nanos() as u64);
        out.1[scan] += 1;
        out.2[scan] += r.counters().decoded_bytes - d0;
    }
    out.3 = thread_cpu() - cpu;
    out.5 = waiting_cpu;
    out
}

/// Runs `threads` readers over the queries until `body` returns.
fn read_while<T>(
    ev: &Events,
    engine: &Engine,
    threads: usize,
    heap: &Sampler,
    body: impl FnOnce() -> T,
) -> (T, Vec<Reads>) {
    let rate = std::env::var("TESSERA_BENCH_VIEW_READ_RATE").map_or(0.0, |s| {
        let rate: f64 = s.parse().expect("positive total reads per second");
        assert!(rate.is_finite() && rate > 0.0);
        rate / threads.max(1) as f64
    });
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let readers: Vec<_> = (0..threads)
            .map(|t| {
                let stop = &stop;
                scope.spawn(move || read(ev, engine, t * QUERIES / threads, heap, stop, rate))
            })
            .collect();
        let t = body();
        stop.store(true, Relaxed);
        (t, readers.into_iter().map(|h| h.join().unwrap()).collect())
    })
}

/// Reader rows; the lock counters `m0` to `m1` cover writers and readers.
fn report_reads(row: &Row, reads: &[Reads], wall: f64, m0: &Maintenance, m1: &Maintenance) {
    let mut h: [Histogram<u64>; 4] = std::array::from_fn(|_| hist());
    for r in reads {
        h.iter_mut().zip(&r.0).for_each(|(a, b)| a.add(b).unwrap());
    }
    let ops = |j: usize| reads.iter().map(|r| r.1[j]).sum::<u64>() as f64;
    let cpu_s: f64 = reads.iter().map(|r| r.3).sum();
    row.f("reader_reads_s", (ops(0) + ops(1)) / wall);
    row.f("reader_cpu_us_per_read", cpu_s * 1e6 / (ops(0) + ops(1)));
    let scan_s: f64 = reads.iter().map(|r| r.4).sum();
    let waiting_s: f64 = reads.iter().map(|r| r.5).sum();
    row.f(
        "reader_get_cpu_us_per_get",
        (cpu_s - scan_s - waiting_s) * 1e6 / ops(0),
    );
    row.f(
        "reader_scan_cpu_us_per_scan",
        scan_s * 1e6 / ops(1).max(1.0),
    );
    let per_read = |a: u64, b: u64| (b - a) as f64 / (ops(0) + ops(1));
    row.f(
        "read_locks_per_read",
        per_read(m0.read_locks, m1.read_locks),
    );
    let wait = per_read(m0.read_lock_wait_ns, m1.read_lock_wait_ns);
    row.f("read_lock_wait_ns_per_read", wait);
    let wait = per_read(m0.write_lock_wait_ns, m1.write_lock_wait_ns);
    row.f("write_lock_wait_ns_per_read", wait);
    for (j, kind) in ["get", "scan"].into_iter().enumerate() {
        let p99 = |h: &Histogram<u64>| h.value_at_quantile(0.99) as f64 / 1e3;
        let decoded = reads.iter().map(|r| r.2[j]).sum::<u64>() as f64;
        row.f(&format!("reader_{kind}_p99_us"), p99(&h[2 * j]));
        row.f(&format!("reader_{kind}_ckpt_p99_us"), p99(&h[2 * j + 1]));
        row.v(&format!("reader_{kind}_ckpt_samples"), h[2 * j + 1].len());
        let per = decoded / ops(j).max(1.0);
        row.f(&format!("reader_decoded_per_{kind}"), per);
    }
}

/// The selected (writers, readers, cadence) configurations.
pub fn matrix() -> Vec<(usize, usize, String)> {
    let cadences = stream::list("TESSERA_BENCH_VIEW_CADENCE", "never,1x,8th");
    let mut m = Vec::new();
    for wr in stream::list("TESSERA_BENCH_VIEW_THREADS", "1x4") {
        let (w, r) = wr.split_once('x').expect("<writers>x<readers>");
        let (w, r) = (w.parse().expect("writers"), r.parse().expect("readers"));
        assert!(w >= 1);
        for c in &cadences {
            stream::interval(c);
            m.push((w, r, c.clone()));
        }
    }
    m
}

pub fn run(data: &Data, outdir: &str, out: &Out) {
    assert!(data.key_len == 16, "view runs on dataset A or B");
    for (w, r, cadence) in matrix() {
        config(data, w, r, &cadence, outdir, out);
    }
}

fn config(data: &Data, w: usize, r: usize, cadence: &str, outdir: &str, out: &Out) {
    let row = Row(out, format!("view_w{w}r{r}_{cadence}"));
    let t = Instant::now();
    let (ev, rebuild, plan, sim) = prepare(data, w, cadence);
    row.f("events_generate_s", t.elapsed().as_secs_f64());
    row.v("events", plan.end);
    let base = MemoryReference::capture().heap;
    let heap = Sampler::start(base);
    assert!(Path::new(MOUNT).exists(), "view needs the RAM disk");
    let dir = Path::new(MOUNT).join(format!("view-w{w}r{r}-{cadence}"));
    assert!(!dir.exists(), "{} exists", dir.display());
    let ev = &ev;
    let view = |rebuild| View { data, ev, rebuild };

    // Rebuild: every record once, the old-row gets missing; drain; commit offset 0.
    let store = Store::tessera_at(&dir, "rows");
    let engine = store.engine().unwrap();
    keyspaces(engine);
    let (mark, nb) = (Mark::new(&store), ev.rb_start.len() - 1);
    let (parts, stops) = (&ev.rb_parts, &rebuild.stops);
    let d = stream::drive(engine, &view(true), parts, 0, nb, stops, &heap);
    store.drain();
    let wall = mark.span.t.elapsed().as_secs_f64();
    let first = stream::checkpoint(engine, &ev.parts, 0, 0, &heap);
    let rebuild_ckpt: u64 = d.checkpoints.iter().map(|c| c.report.bytes_written).sum();
    row.f("rebuild_wall_s", wall);
    row.f("rebuild_cpu_s", cpu_since(mark.span.cpu));
    row.f("rebuild_decoded_per_get", d.decoded as f64 / d.gets as f64);
    stream::amp(&row, &mark, store.counters(), rebuild.logical, "rebuild_");
    row.v("rebuild_checkpoints", d.checkpoints.len());
    row.v("rebuild_checkpoint_bytes", rebuild_ckpt);
    row.v("rebuild_drain_checkpoint_bytes", first.report.bytes_written);

    // Steady: one event per batch to the crash point, readers throughout.
    let (steady, mark) = (view(false), Mark::new(&store));
    crate::trace_phase(&format!("{} steady", row.1));
    let (d, reads) = read_while(ev, engine, r, &heap, || {
        stream::drive(engine, &steady, &ev.parts, 0, plan.end, &plan.stops, &heap)
    });
    let cpu_s = cpu_since(mark.span.cpu) - reads.iter().map(|r| r.3).sum::<f64>();
    let m1 = maintenance(engine);
    stream::report(&row, &store, &mark, &d, cpu_s, plan.logical, &heap);
    if r > 0 {
        report_reads(&row, &reads, d.wall.as_secs_f64(), &mark.m, &m1);
    }
    stream::checkpoints(&row, &first, &d.checkpoints, plan.logical, &dir, outdir);

    // Crash, reopen, metadata check and replay; the oracle; reads on the reopened view.
    let probe = data.recs[sim.state.iter().position(|&s| s != DELETED).unwrap()].key();
    let place = (dir.as_path(), "rows", probe);
    let (store, failed) = stream::crash(
        &row, store, place, &mark, &plan, &steady, &ev.parts, &heap, base,
    );
    let engine = store.engine().unwrap();
    let bad = failed + oracle(data, ev, &plan, &sim, engine);
    let verdict = (bad > 0).then(|| format!("FAIL({bad})"));
    row.v("oracle", verdict.unwrap_or("pass".into()));
    let (wall, reads) = read_while(ev, engine, r.max(1), &heap, || {
        let t = Instant::now();
        thread::sleep(Duration::from_millis(1500));
        t.elapsed().as_secs_f64()
    });
    let ops: u64 = reads.iter().map(|r| r.1[0] + r.1[1]).sum();
    row.f("reopened_reads_s", ops as f64 / wall);
    drop((store, heap));
    fs::remove_dir_all(&dir).unwrap();
}

/// Sampled rows exact, sampled index scans equal to the oracle rows'
/// buckets, and group aggregates exact. Returns the failures.
fn oracle(data: &Data, ev: &Events, plan: &Schedule, sim: &Sim, engine: &Engine) -> usize {
    let (n, groups) = (data.recs.len(), data.groups.len());
    let (ks, mut r) = (keyspaces(engine), engine.reader());
    let (mut rng, mut bad) = (Rng(SEED ^ 0x6f7261636c65), 0);
    for j in 0..20_000 {
        // Half from the events' keys, half uniform.
        let k = [ev.keys[rng.n(plan.end)] as usize, rng.n(n)][j % 2];
        let got = r.get(&ks[0], data.recs[k].key()).unwrap();
        bad += usize::from(got != image(data, k, sim.state[k]));
    }
    for _ in 0..200 {
        let (g, b) = (rng.n(groups), rng.n(64) as u8);
        let (lo, hi) = data.groups[g];
        let want: Vec<Vec<u8>> = (lo..hi)
            .filter(|&k| image(data, k, sim.state[k]).map(bucket) == Some(b))
            .map(|k| ikey(b, data.recs[k].key()))
            .collect();
        let (mut got, mut scan) = (Vec::new(), r.prefix(&ks[1], &ikey(b, &gkey(g))));
        while let Some((key, _)) = scan.next().unwrap() {
            got.push(key.to_vec());
        }
        bad += usize::from(got != want);
    }
    for g in (0..groups).step_by((groups / 2000).max(1)) {
        let got = r.get(&ks[2], &gkey(g)).unwrap().map(dec);
        bad += usize::from(got != Some(sim.agg[g]));
    }
    bad
}
