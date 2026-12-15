//! Multi-thread reader scaling, writer scaling and Zipfian skewed read/update
//! workloads with oracle correctness gates.
use crate::data::*;
use crate::store::Store;
use crate::zipf::ScrambledZipfian;
use crate::{MISS, Out, Span, expect, hist, rec};
use hdrhistogram::Histogram;
use std::{
    fs,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

const SCALE_WINDOW: Duration = Duration::from_millis(1500);
const WARMUP: Duration = Duration::from_millis(150);
const BG_WRITER_RATE: f64 = 20_000.0;
/// Operations in each zipf read/update mix, per live key.
const ZIPF_MIX_OPS_PER_LIVE_KEY: usize = 16;

fn live_indices(data: &Data) -> Vec<u32> {
    (0..data.recs.len() as u32)
        .filter(|&i| data.state[i as usize] != DELETED)
        .collect()
}

fn thread_counts() -> Vec<(String, usize)> {
    let avail = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let mut counts: Vec<(String, usize)> = [1, 2, 4, 8]
        .into_iter()
        .map(|t| (format!("{t}t"), t))
        .collect();
    if avail > 8 {
        counts.push(("maxt".into(), avail));
    }
    counts
}

fn valid_value_len(data: &Data, idx: usize, got: Option<usize>) -> bool {
    let Some(len) = got else { return false };
    len == data.value(idx).len() || (data.recs[idx].has_update() && len == data.update(idx).len())
}

fn valid_value_bytes(data: &Data, idx: usize, got: Option<&[u8]>) -> bool {
    let Some(bytes) = got else { return false };
    bytes == data.value(idx) || (data.recs[idx].has_update() && bytes == data.update(idx))
}

/// Reader scaling across 1, 2, 4, 8 and (if larger) host core count:
/// latest-state Reader and Snapshot reader, uniform and scrambled Zipfian
/// (theta = 0.99), with and without one background writer at a fixed rate.
pub fn reader_scale(store: &Store, data: &Data, rng: &mut Rng, out: &Out) {
    let live = live_indices(data);
    let n_live = live.len();
    let sample_len = 200_000usize;
    let uniform_q: Vec<(KeyBuf, u32)> = (0..sample_len)
        .map(|_| {
            let idx = live[rng.n(n_live)];
            (data.recs[idx as usize].key_buf(), idx)
        })
        .collect();
    let zgen = ScrambledZipfian::new(n_live, 0.99, 0x7273_6361_6c65);
    let zipf_q: Vec<(KeyBuf, u32)> = (0..sample_len)
        .map(|_| {
            let idx = live[zgen.sample(rng.unit())];
            (data.recs[idx as usize].key_buf(), idx)
        })
        .collect();

    let counts = thread_counts();
    // (1) No background writer: latest x {uniform, zipf}, snapshot x {uniform, zipf}.
    for &(dist, queries) in &[("uniform", &uniform_q), ("zipf", &zipf_q)] {
        for (label, threads) in &counts {
            run_reader_point(
                store,
                data,
                queries,
                *threads,
                false,
                false,
                &format!("rscale_latest_{dist}_{label}"),
                out,
            );
            if store.snapshot().is_some() {
                run_reader_point(
                    store,
                    data,
                    queries,
                    *threads,
                    true,
                    false,
                    &format!("rscale_snap_{dist}_{label}"),
                    out,
                );
            }
        }
    }

    // (2) With one background writer at a fixed offered rate: latest vs snapshot on uniform.
    for (label, threads) in &counts {
        run_reader_point(
            store,
            data,
            &uniform_q,
            *threads,
            false,
            true,
            &format!("rscale_latest_uniform_w_{label}"),
            out,
        );
        if store.snapshot().is_some() {
            run_reader_point(
                store,
                data,
                &uniform_q,
                *threads,
                true,
                true,
                &format!("rscale_snap_uniform_w_{label}"),
                out,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_reader_point(
    store: &Store,
    data: &Data,
    queries: &[(KeyBuf, u32)],
    threads: usize,
    use_snapshot: bool,
    with_writer: bool,
    case: &str,
    out: &Out,
) {
    let snap = if use_snapshot { store.snapshot() } else { None };
    let stop = AtomicBool::new(false);
    let ready = AtomicUsize::new(0);
    let go = AtomicBool::new(false);
    let m0 = store.maintenance();
    let (span, results, written) = thread::scope(|s| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let (stop, ready, go, snap) = (&stop, &ready, &go, snap.as_ref());
            handles.push(s.spawn(move || {
                let mut offset = (tid * 31_337) % queries.len();
                let mut next_q = || {
                    let item = queries[offset];
                    offset += 1;
                    if offset == queries.len() {
                        offset = 0;
                    }
                    item
                };
                if let Some(snap) = snap {
                    let mut r = snap.reader();
                    let w_end = Instant::now() + WARMUP;
                    while Instant::now() < w_end {
                        let (k, _) = next_q();
                        r.get(k.as_slice(), |v| v.map(<[u8]>::len));
                    }
                    let (dec0, blk0, _) = r.read_counters();
                    ready.fetch_add(1, Ordering::Release);
                    while !go.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    let (mut h, mut ops, mut bad) = (hist(), 0u64, 0usize);
                    while !stop.load(Ordering::Relaxed) {
                        let (k, idx) = next_q();
                        let t = Instant::now();
                        let got = r.get(k.as_slice(), |v| v.map(<[u8]>::len));
                        rec(&mut h, t);
                        let ok = if with_writer {
                            valid_value_len(data, idx as usize, got)
                        } else {
                            got == expect(data, idx)
                        };
                        bad += (!ok) as usize;
                        ops += 1;
                    }
                    let (dec1, blk1, _) = r.read_counters();
                    (h, ops, bad, dec1 - dec0, blk1 - blk0)
                } else {
                    let mut r = store.reader();
                    let w_end = Instant::now() + WARMUP;
                    while Instant::now() < w_end {
                        let (k, _) = next_q();
                        store.get(k.as_slice(), &mut r, |v| v.map(<[u8]>::len));
                    }
                    let (dec0, blk0, _) = r.read_counters();
                    ready.fetch_add(1, Ordering::Release);
                    while !go.load(Ordering::Acquire) {
                        thread::yield_now();
                    }
                    let (mut h, mut ops, mut bad) = (hist(), 0u64, 0usize);
                    while !stop.load(Ordering::Relaxed) {
                        let (k, idx) = next_q();
                        let t = Instant::now();
                        let got = store.get(k.as_slice(), &mut r, |v| v.map(<[u8]>::len));
                        rec(&mut h, t);
                        let ok = if with_writer {
                            valid_value_len(data, idx as usize, got)
                        } else {
                            got == expect(data, idx)
                        };
                        bad += (!ok) as usize;
                        ops += 1;
                    }
                    let (dec1, blk1, _) = r.read_counters();
                    (h, ops, bad, dec1 - dec0, blk1 - blk0)
                }
            }));
        }
        let writer_handle = with_writer.then(|| {
            let (stop, go) = (&stop, &go);
            s.spawn(move || {
                while !go.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                let mut b = store.batch();
                let interval = Duration::from_secs_f64(256.0 / BG_WRITER_RATE);
                let mut due = Instant::now();
                let mut next = 0usize;
                let mut written = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let now = Instant::now();
                    if due > now {
                        thread::sleep((due - now).min(Duration::from_millis(5)));
                        continue;
                    }
                    for _ in 0..256 {
                        let i = data.updates[next % data.updates.len()] as usize;
                        b.push(data.recs[i].key(), Some(data.update(i)));
                        next += 1;
                    }
                    store.write(&mut b);
                    written += 256;
                    due += interval;
                }
                written
            })
        });

        while ready.load(Ordering::Acquire) < threads {
            thread::sleep(Duration::from_millis(1));
        }
        let span = Span::new();
        crate::trace_phase(case);
        go.store(true, Ordering::Release);
        thread::sleep(SCALE_WINDOW);
        stop.store(true, Ordering::Relaxed);
        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let written = writer_handle.map_or(0, |h| h.join().unwrap());
        (span, results, written)
    });
    let total_ops: u64 = results.iter().map(|r| r.1).sum();
    let total_bad: usize = results.iter().map(|r| r.2).sum();
    let total_dec: u64 = results.iter().map(|r| r.3).sum();
    let total_blk: u64 = results.iter().map(|r| r.4).sum();
    let mut h = hist();
    results.iter().for_each(|r| h.add(&r.0).unwrap());

    out.emit(case, "threads", threads);
    span.finish(out, case, total_ops as usize, 0);
    out.lat(case, &h);
    out.emit(case, "errors", total_bad);
    if with_writer {
        out.emit(case, "offered_rec_s", format!("{BG_WRITER_RATE:.0}"));
        out.emit(case, "written_records", written);
    }
    if let (Some(b), Some(a)) = (m0, store.maintenance()) {
        out.emit(
            case,
            "decoded_bytes_per_get",
            format!("{:.1}", total_dec as f64 / total_ops.max(1) as f64),
        );
        out.emit(
            case,
            "blocks_per_get",
            format!("{:.4}", total_blk as f64 / total_ops.max(1) as f64),
        );
        out.emit(case, "gate_waits", a.gate_waits - b.gate_waits);
        out.emit(case, "write_locks", a.write_locks - b.write_locks);
    }
    assert_eq!(total_bad, 0, "reader_scale oracle mismatch in {case}");
}

/// Parses `TESSERA_BENCH_WRITER_RECORDS` into an optional per-case fixed record
/// limit. Accepts either a single integer applied to every case or
/// comma-separated `case=count` entries (with `*` as an optional fallback).
fn fixed_writer_records(case: &str) -> Option<usize> {
    let raw = std::env::var("TESSERA_BENCH_WRITER_RECORDS").ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(count) = trimmed.parse::<usize>() {
        assert!(count > 0, "TESSERA_BENCH_WRITER_RECORDS must be positive");
        return Some(count);
    }
    let mut fallback = None;
    for entry in trimmed.split(',') {
        let (k, v) = entry
            .split_once('=')
            .expect("expected case=count in TESSERA_BENCH_WRITER_RECORDS");
        let count = v
            .trim()
            .parse::<usize>()
            .expect("valid count in TESSERA_BENCH_WRITER_RECORDS");
        assert!(count > 0, "TESSERA_BENCH_WRITER_RECORDS must be positive");
        match k.trim() {
            "*" => fallback = Some(count),
            name if name == case => return Some(count),
            _ => {}
        }
    }
    fallback
}

/// Comma-separated values of `var`, or `None` when it is unset or empty.
fn env_list(var: &str) -> Option<Vec<String>> {
    let raw = std::env::var(var).ok()?;
    let items: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    (!items.is_empty()).then_some(items)
}

/// Emits each bottom merge's path and piece concurrency since `first`, and
/// the engine's work counters by destination.
fn emit_merge_work(out: &Out, case: &str, store: &Store, first: usize) {
    let Some(engine) = store.engine() else {
        return;
    };
    let jobs: Vec<String> = crate::piece_jobs_since(first)
        .iter()
        .filter(|job| job.bottom)
        .map(|job| {
            format!(
                "{}:{}:{}:{:.1}:{:.1}:{:.1}",
                job.mode,
                job.pieces,
                job.max_active,
                job.wall_ns as f64 / 1e6,
                job.piece_build_ns as f64 / 1e6,
                job.input_bytes as f64 / (1 << 20) as f64,
            )
        })
        .collect();
    out.emit(case, "bottom_jobs", jobs.join(";"));
    for (slot, work) in tessera::diagnostics::work(engine).iter().enumerate() {
        if work.raw_in | work.raw_out | work.stored != 0 {
            out.emit(case, &format!("work_{slot}_raw_in"), work.raw_in);
            out.emit(case, &format!("work_{slot}_raw_out"), work.raw_out);
            out.emit(case, &format!("work_{slot}_stored"), work.stored);
        }
    }
}

/// Key assignment for `disjoint` writer scaling runs, keeping every writer's
/// keys strictly distinct without wrapping past `n`.
#[derive(Clone, Copy)]
enum DisjointLayout {
    /// Interleaved stride: writer `tid` writes `tid + step * threads`.
    Stride,
    /// Contiguous shard per writer: `[tid * chunk .. (tid + 1) * chunk)`.
    Shards,
    /// Interleaved strides starting out of phase across writers.
    Stagger,
    /// Hot forward append across writers with 1% early-range backfill on writer 0.
    Backfill,
}

impl DisjointLayout {
    fn from_env() -> Self {
        match std::env::var("TESSERA_BENCH_DISJOINT_LAYOUT")
            .unwrap_or_else(|_| "stride".to_string())
            .trim()
        {
            "stride" | "" => Self::Stride,
            "shards" => Self::Shards,
            "stagger" => Self::Stagger,
            "backfill" => Self::Backfill,
            other => {
                panic!("TESSERA_BENCH_DISJOINT_LAYOUT=stride|shards|stagger|backfill, not {other}")
            }
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Stride => "stride",
            Self::Shards => "shards",
            Self::Stagger => "stagger",
            Self::Backfill => "backfill",
        }
    }

    fn own_cap(self, tid: usize, threads: usize, n: usize, batch_size: usize) -> usize {
        match self {
            Self::Stride | Self::Stagger => {
                let slots = n.saturating_sub(tid).div_ceil(threads);
                (slots / batch_size) * batch_size
            }
            Self::Shards => (n / threads / batch_size) * batch_size,
            Self::Backfill => {
                let early = n / 10;
                let main_n = n - early;
                if tid == 0 {
                    let early_batches = early / batch_size;
                    let main_batches = main_n.div_ceil(threads) / batch_size;
                    let from_early = early_batches.saturating_mul(100).saturating_add(99);
                    let from_main = main_batches.saturating_add(main_batches / 99);
                    from_early.min(from_main) * batch_size
                } else {
                    let slots = main_n.saturating_sub(tid).div_ceil(threads);
                    (slots / batch_size) * batch_size
                }
            }
        }
    }

    fn index(self, tid: usize, threads: usize, n: usize, batch_size: usize, step: usize) -> usize {
        match self {
            Self::Stride => tid + step * threads,
            Self::Shards => {
                let chunk = (n / threads / batch_size) * batch_size;
                tid * chunk + step
            }
            Self::Stagger => {
                let slots = n.saturating_sub(tid).div_ceil(threads);
                let shift = (tid * (slots / 4)) / threads.max(1);
                let slot = (step + shift) % slots;
                tid + slot * threads
            }
            Self::Backfill => {
                let early = n / 10;
                if tid == 0 {
                    let b = step / batch_size;
                    let off = step % batch_size;
                    if b % 100 == 99 {
                        (b / 100) * batch_size + off
                    } else {
                        let main_step = (b - b / 100) * batch_size + off;
                        early + main_step * threads
                    }
                } else {
                    early + tid + step * threads
                }
            }
        }
    }
}

/// Writer scaling across 1, 2, 4, 8 writer threads, batch sizes {1, 16, 256},
/// and disjoint vs overlapping key sets, each on a fresh store with oracle gate.
/// Batch 1 adds 32 writers to measure more writers than cores.
/// Set `TESSERA_BENCH_WRITER_RECORDS` to stop at an exact record count instead
/// of the fixed time window so drained rates compare equal volume, and
/// `TESSERA_BENCH_DISJOINT_LAYOUT` (`stride`, `shards`, `stagger`, `backfill`)
/// to select the disjoint key layout. `TESSERA_BENCH_WRITER_THREADS` replaces
/// the writer counts and `TESSERA_BENCH_WRITER_CASES` keeps only the named
/// cases, both comma-separated.
pub fn writer_scale(engine: &str, data: &Data, dir: &str, out: &Out) {
    let n = data.recs.len();
    let pool = 4_096usize.min(n);
    let each = std::env::var_os("TESSERA_BENCH_WRITE_EACH").is_some();
    let disjoint_layout = DisjointLayout::from_env();
    let only_cases = env_list("TESSERA_BENCH_WRITER_CASES");
    let only_threads: Option<Vec<usize>> = env_list("TESSERA_BENCH_WRITER_THREADS").map(|v| {
        v.iter()
            .map(|t| t.parse().expect("integer writer count"))
            .collect()
    });
    for key_mode in ["disjoint", "overlap"] {
        for batch_size in [1usize, 16, 256] {
            let thread_counts: &[usize] = match &only_threads {
                Some(counts) => counts,
                None if batch_size == 1 => &[1, 2, 4, 8, 32],
                None => &[1, 2, 4, 8],
            };
            for &threads in thread_counts {
                let case = format!("wscale_{key_mode}_b{batch_size}_{threads}t");
                if only_cases
                    .as_ref()
                    .is_some_and(|cases| !cases.contains(&case))
                {
                    continue;
                }
                let first_job = crate::piece_job_count();
                let sub = format!("{dir}/{case}");
                fs::create_dir_all(&sub).unwrap();
                let store = match engine {
                    "tessera" => Store::tessera(),
                    "r-small" => Store::rocks(&sub, 128 << 20),
                    _ => Store::rocks(&sub, data.raw as u64 * 5 / 4),
                };
                let stop = AtomicBool::new(false);
                let go = AtomicBool::new(false);
                let fixed_records = fixed_writer_records(&case);
                let own_cap = |tid: usize| disjoint_layout.own_cap(tid, threads, n, batch_size);
                let max_cap = if key_mode == "disjoint" {
                    (0..threads).map(own_cap).sum()
                } else {
                    n
                };
                let total_cap = match fixed_records {
                    Some(target) => (target.min(max_cap) / batch_size).max(1) * batch_size,
                    None => max_cap,
                };
                let global_written = AtomicUsize::new(0);
                let span = Span::new();
                let (write_wall, per_thread) = thread::scope(|s| {
                    let mut handles = Vec::with_capacity(threads);
                    for tid in 0..threads {
                        let (stop, go, global_written, store) =
                            (&stop, &go, &global_written, &store);
                        let writer_cap = if key_mode == "disjoint" {
                            own_cap(tid)
                        } else {
                            usize::MAX
                        };
                        handles.push(s.spawn(move || {
                            let mut b = store.batch();
                            let mut h = hist();
                            let mut rng = Rng(0x7773_6361_6c65
                                ^ ((tid as u64 + 1) << 32)
                                ^ (batch_size as u64));
                            let mut written = 0usize;
                            let mut step = 0usize;
                            while !go.load(Ordering::Acquire) {
                                thread::yield_now();
                            }
                            while !stop.load(Ordering::Relaxed) {
                                if step.saturating_add(batch_size) > writer_cap {
                                    break;
                                }
                                let prev = global_written.fetch_add(batch_size, Ordering::Relaxed);
                                if prev >= total_cap {
                                    break;
                                }
                                for _ in 0..batch_size {
                                    if key_mode == "disjoint" {
                                        let idx = disjoint_layout
                                            .index(tid, threads, n, batch_size, step);
                                        debug_assert!(idx < n);
                                        b.push(data.recs[idx].key(), Some(data.value(idx)));
                                    } else {
                                        let idx = rng.n(pool);
                                        let val = if tid % 2 == 1 && data.recs[idx].has_update() {
                                            data.update(idx)
                                        } else {
                                            data.value(idx)
                                        };
                                        b.push(data.recs[idx].key(), Some(val));
                                    }
                                    step += 1;
                                }
                                let t = Instant::now();
                                if each {
                                    store.write_each(&mut b);
                                } else {
                                    store.write(&mut b);
                                }
                                rec(&mut h, t);
                                written += batch_size;
                            }
                            (h, written, step)
                        }));
                    }
                    let t0 = Instant::now();
                    crate::trace_phase(&case);
                    go.store(true, Ordering::Release);
                    if fixed_records.is_none() {
                        let end = t0 + SCALE_WINDOW;
                        while Instant::now() < end
                            && global_written.load(Ordering::Relaxed) < total_cap
                        {
                            thread::sleep(Duration::from_millis(5));
                        }
                        stop.store(true, Ordering::Relaxed);
                    }
                    let res: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
                    (t0.elapsed().as_secs_f64(), res)
                });
                let drain_start = Instant::now();
                store.drain();
                let drain_s = drain_start.elapsed().as_secs_f64();

                let total_records: usize = per_thread.iter().map(|r| r.1).sum();
                let steps_vec: Vec<usize> = per_thread.iter().map(|r| r.2).collect();
                let step_spread = steps_vec.iter().max().copied().unwrap_or(0)
                    - steps_vec.iter().min().copied().unwrap_or(0);
                let mut h = hist();
                per_thread.iter().for_each(|r| h.add(&r.0).unwrap());

                out.emit(&case, "threads", threads);
                out.emit(&case, "call", if each { "write_each" } else { "write" });
                out.emit(&case, "batch", batch_size);
                out.emit(&case, "written_records", total_records);
                if key_mode == "disjoint" {
                    out.emit(&case, "disjoint_layout", disjoint_layout.name());
                    out.emit(&case, "distinct_keys", total_records);
                }
                out.emit(
                    &case,
                    "writer_steps",
                    steps_vec
                        .iter()
                        .map(usize::to_string)
                        .collect::<Vec<_>>()
                        .join(";"),
                );
                out.emit(&case, "writer_step_spread", step_spread);
                out.emit(&case, "write_wall_s", format!("{write_wall:.3}"));
                out.emit(
                    &case,
                    "write_ops_s",
                    format!("{:.0}", total_records as f64 / write_wall),
                );
                out.emit(&case, "drain_s", format!("{drain_s:.3}"));
                span.finish(out, &case, total_records, 0);
                emit_merge_work(out, &case, &store, first_job);
                out.lat(&case, &h);
                if let Some(m) = store.maintenance() {
                    out.emit(&case, "write_locks", m.write_locks);
                    out.emit(&case, "write_groups", m.write_groups);
                    out.emit(&case, "grouped_writes", m.grouped_writes);
                    let dist = m
                        .write_group_sizes
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(";");
                    out.emit(&case, "write_group_sizes", dist);
                    out.emit(
                        &case,
                        "level0_wait_s",
                        format!("{:.3}", m.level0_wait_ns as f64 / 1e9),
                    );
                    out.emit(
                        &case,
                        "flush_wait_s",
                        format!("{:.3}", m.flush_wait_ns as f64 / 1e9),
                    );
                    for (metric, ns) in [
                        ("flush_busy_s", m.flush_busy_ns),
                        ("merge_busy_s", m.merge_busy_ns),
                        ("merge_thread_busy_s", m.merge_thread_busy_ns),
                    ] {
                        out.emit(&case, metric, format!("{:.4}", ns as f64 / 1e9));
                    }
                    out.emit(
                        &case,
                        "writer_wait_s",
                        format!("{:.3}", m.writer_wait_ns as f64 / 1e9),
                    );
                }

                // Oracle correctness gate.
                let mut r = store.reader();
                let mut bad = 0usize;
                if key_mode == "disjoint" {
                    for (tid, &(_, _, steps)) in per_thread.iter().enumerate() {
                        assert!(
                            steps <= own_cap(tid),
                            "disjoint writer {tid} wrapped in {case}: {steps} > {}",
                            own_cap(tid)
                        );
                        let checked = steps.min(500);
                        let stride = (steps / checked.max(1)).max(1);
                        for j in 0..checked {
                            let idx =
                                disjoint_layout.index(tid, threads, n, batch_size, j * stride);
                            bad += store
                                .get(data.recs[idx].key(), &mut r, |v| v != Some(data.value(idx)))
                                as usize;
                        }
                    }
                } else {
                    let check_n = pool.min(2_000);
                    for idx in 0..check_n {
                        bad += store.get(data.recs[idx].key(), &mut r, |v| {
                            v.is_some() && !valid_value_bytes(data, idx, v)
                        }) as usize;
                    }
                }
                out.emit(
                    &case,
                    "gate",
                    if bad == 0 {
                        "pass".to_string()
                    } else {
                        format!("FAIL({bad})")
                    },
                );
                assert_eq!(bad, 0, "writer_scale gate failed in {case}");
                drop(r);
                drop(store);
                let _ = fs::remove_dir_all(&sub);
            }
        }
    }
}

/// Zipfian point reads (1t and 4t, theta = 0.99 scrambled) and Zipfian
/// read+update mixes (95/5 and 50/50, 4 threads, 10s each).
pub fn zipf_workloads(store: &Store, data: &Data, rng: &mut Rng, out: &Out) {
    let live = live_indices(data);
    let n_live = live.len();
    let zgen = ScrambledZipfian::new(n_live, 0.99, 0x7a69_7066_1111);

    // (a) 200k Zipfian hits + 20k misses, 1t and 4t.
    let mut pairs = Vec::with_capacity(220_000);
    for _ in 0..200_000 {
        let idx = live[zgen.sample(rng.unit())];
        pairs.push((data.recs[idx as usize].key_buf(), idx));
    }
    for _ in 0..20_000 {
        pairs.push((data.miss(rng.n(data.recs.len())), MISS));
    }
    rng.shuffle(&mut pairs);
    let (keys, want): (Vec<KeyBuf>, Vec<u32>) = pairs.into_iter().unzip();

    for threads in [1usize, 4] {
        let case = format!("zipf_get_{threads}t");
        let span = Span::new();
        let parts: Vec<(Histogram<u64>, usize, u64, u64)> = thread::scope(|s| {
            let q = keys.len().div_ceil(threads);
            let handles: Vec<_> = keys
                .chunks(q)
                .zip(want.chunks(q))
                .map(|(ks, ws)| {
                    s.spawn(move || {
                        let mut r = store.reader();
                        let (mut h, mut bad) = (hist(), 0);
                        for (k, &i) in ks.iter().zip(ws) {
                            let t = Instant::now();
                            let got = store.get(k.as_slice(), &mut r, |v| v.map(<[u8]>::len));
                            rec(&mut h, t);
                            bad += (got != expect(data, i)) as usize;
                        }
                        let (dec, blk, _) = r.read_counters();
                        (h, bad, dec, blk)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        span.finish(out, &case, keys.len(), 0);
        let mut h = hist();
        parts.iter().for_each(|p| h.add(&p.0).unwrap());
        out.lat(&case, &h);
        let bad: usize = parts.iter().map(|p| p.1).sum();
        out.emit(&case, "errors", bad);
        if matches!(store, Store::T(..)) {
            let dec: u64 = parts.iter().map(|p| p.2).sum();
            let blk: u64 = parts.iter().map(|p| p.3).sum();
            out.emit(
                &case,
                "decoded_bytes_per_get",
                format!("{:.1}", dec as f64 / keys.len() as f64),
            );
            out.emit(
                &case,
                "blocks_per_get",
                format!("{:.4}", blk as f64 / keys.len() as f64),
            );
        }
        assert_eq!(bad, 0, "zipf get mismatch in {case}");
    }

    // (b) Zipfian read+update mixes: 95% read / 5% update and 50% read / 50% update.
    // Each runs a fixed number of operations, claimed in chunks by four
    // threads, so faster code writes no more for the next mix to inherit.
    const CHUNK: usize = 1024;
    let total = n_live * ZIPF_MIX_OPS_PER_LIVE_KEY;
    struct MixPart {
        rh: Histogram<u64>,
        wh: Histogram<u64>,
        reads: u64,
        writes: u64,
        bad: usize,
        dec: u64,
    }
    for &(case, write_pct) in &[("zipf_mix_95_5", 5usize), ("zipf_mix_50_50", 50)] {
        let before = store.counters();
        let claimed = AtomicUsize::new(0);
        let m0 = store.maintenance();
        let span = Span::new();
        let parts: Vec<MixPart> = thread::scope(|s| {
            let handles: Vec<_> = (0..4u64)
                .map(|tid| {
                    let (live, zgen, claimed) = (&live, &zgen, &claimed);
                    s.spawn(move || {
                        let mut r = store.reader();
                        let mut b = store.batch();
                        let mut rng = Rng(0x7a6d_6978_0000 ^ (tid << 16) ^ (write_pct as u64));
                        let (mut rh, mut wh) = (hist(), hist());
                        let (mut reads, mut writes, mut bad) = (0u64, 0u64, 0usize);
                        loop {
                            let start = claimed.fetch_add(CHUNK, Ordering::Relaxed);
                            if start >= total {
                                break;
                            }
                            for _ in start..(start + CHUNK).min(total) {
                                let idx = live[zgen.sample(rng.unit())] as usize;
                                if rng.n(100) < write_pct {
                                    let val = if data.recs[idx].has_update() {
                                        data.update(idx)
                                    } else {
                                        data.value(idx)
                                    };
                                    b.push(data.recs[idx].key(), Some(val));
                                    let t = Instant::now();
                                    store.write(&mut b);
                                    rec(&mut wh, t);
                                    writes += 1;
                                } else {
                                    let t = Instant::now();
                                    let got = store
                                        .get(data.recs[idx].key(), &mut r, |v| v.map(<[u8]>::len));
                                    rec(&mut rh, t);
                                    bad += (!valid_value_len(data, idx, got)) as usize;
                                    reads += 1;
                                }
                            }
                        }
                        let (dec, _, _) = r.read_counters();
                        MixPart {
                            rh,
                            wh,
                            reads,
                            writes,
                            bad,
                            dec,
                        }
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let total_reads: u64 = parts.iter().map(|p| p.reads).sum();
        let total_writes: u64 = parts.iter().map(|p| p.writes).sum();
        let total_bad: usize = parts.iter().map(|p| p.bad).sum();
        let total_dec: u64 = parts.iter().map(|p| p.dec).sum();
        let wall = span.t.elapsed().as_secs_f64();
        span.finish(out, case, (total_reads + total_writes) as usize, 0);
        out.emit(
            case,
            "read_ops_s",
            format!("{:.0}", total_reads as f64 / wall),
        );
        out.emit(
            case,
            "write_ops_s",
            format!("{:.0}", total_writes as f64 / wall),
        );
        out.emit(case, "errors", total_bad);
        let (mut rh, mut wh) = (hist(), hist());
        for p in &parts {
            rh.add(&p.rh).unwrap();
            wh.add(&p.wh).unwrap();
        }
        for (m, q) in [
            ("read_p50_us", 0.5),
            ("read_p99_us", 0.99),
            ("read_p999_us", 0.999),
        ] {
            out.emit(
                case,
                m,
                format!("{:.2}", rh.value_at_quantile(q) as f64 / 1e3),
            );
        }
        for (m, q) in [
            ("write_p50_us", 0.5),
            ("write_p99_us", 0.99),
            ("write_p999_us", 0.999),
        ] {
            out.emit(
                case,
                m,
                format!("{:.2}", wh.value_at_quantile(q) as f64 / 1e3),
            );
        }
        if let (Some(b), Some(a)) = (m0, store.maintenance()) {
            out.emit(
                case,
                "decoded_bytes_per_get",
                format!("{:.1}", total_dec as f64 / total_reads.max(1) as f64),
            );
            out.emit(case, "gate_waits", a.gate_waits - b.gate_waits);
            out.emit(case, "write_locks", a.write_locks - b.write_locks);
            out.emit(case, "write_groups", a.write_groups - b.write_groups);
            out.emit(case, "grouped_writes", a.grouped_writes - b.grouped_writes);
        }
        store.drain();
        super::amplification(out, case, before, store.counters());
        let mut r = store.reader();
        let mut gate_bad = 0usize;
        for _ in 0..10_000 {
            let idx = live[zgen.sample(rng.unit())] as usize;
            gate_bad += store.get(data.recs[idx].key(), &mut r, |v| {
                !valid_value_bytes(data, idx, v)
            }) as usize;
        }
        out.emit(
            case,
            "gate",
            if gate_bad == 0 {
                "pass".to_string()
            } else {
                format!("FAIL({gate_bad})")
            },
        );
        assert_eq!(total_bad + gate_bad, 0, "zipf mix gate failed in {case}");
    }
}

/// Prefix scans concurrent with single-record writes on a keyspace hashed by
/// whole key, so every scan covers every partition: `threads` writers and
/// `threads` scanners for 1 and 4 threads over the scan groups, preloaded.
/// Writes only overwrite, so every scan must return its whole group.
/// `TESSERA_BENCH_SCAN_RATE` paces each scanner to that many scans per
/// second instead of scanning back to back.
pub fn scan_write(data: &Data, out: &Out) {
    let pace = std::env::var("TESSERA_BENCH_SCAN_RATE").ok().map(|rate| {
        let rate = rate.parse::<f64>().expect("scans per second");
        assert!(rate.is_finite() && rate > 0.0);
        Duration::from_secs_f64(1.0 / rate)
    });
    let groups = &data.scan_groups;
    let records: Vec<usize> = groups
        .iter()
        .flat_map(|&g| data.groups[g].0..data.groups[g].1)
        .collect();
    for threads in [1usize, 4] {
        let case = format!("scan_write_{threads}t");
        let engine = tessera::Engine::in_memory(Store::tessera_options()).unwrap();
        let ks = engine.keyspace("bench").unwrap();
        let store = Store::T(engine, ks);
        let mut b = store.batch();
        for chunk in records.chunks(256) {
            for &i in chunk {
                b.push(data.recs[i].key(), Some(data.value(i)));
            }
            store.write(&mut b);
        }
        let (stop, go) = (AtomicBool::new(false), AtomicBool::new(false));
        let (write_wall, writers, scanners) = thread::scope(|s| {
            let writers: Vec<_> = (0..threads)
                .map(|tid| {
                    let (stop, go, store, records) = (&stop, &go, &store, &records);
                    s.spawn(move || {
                        let mut b = store.batch();
                        let mut rng = Rng(0x7363_616e_7772 ^ ((tid as u64 + 1) << 32));
                        let (mut h, mut n) = (hist(), 0usize);
                        while !go.load(Ordering::Acquire) {
                            thread::yield_now();
                        }
                        while !stop.load(Ordering::Relaxed) {
                            let i = records[rng.n(records.len())];
                            let value = if n % 2 == 1 && data.recs[i].has_update() {
                                data.update(i)
                            } else {
                                data.value(i)
                            };
                            b.push(data.recs[i].key(), Some(value));
                            let t = Instant::now();
                            store.write(&mut b);
                            rec(&mut h, t);
                            n += 1;
                        }
                        (h, n)
                    })
                })
                .collect();
            let scanners: Vec<_> = (0..threads)
                .map(|tid| {
                    let (stop, go, store) = (&stop, &go, &store);
                    s.spawn(move || {
                        let mut r = store.reader();
                        let mut rng = Rng(0x7363_616e_7363 ^ ((tid as u64 + 1) << 32));
                        let (mut h, mut n, mut bad) = (hist(), 0usize, 0usize);
                        while !go.load(Ordering::Acquire) {
                            thread::yield_now();
                        }
                        let mut due = Instant::now();
                        while !stop.load(Ordering::Relaxed) {
                            if let Some(pace) = pace {
                                due += pace;
                                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                                    thread::sleep(wait);
                                }
                            }
                            let (start, end) = data.groups[groups[rng.n(groups.len())]];
                            let mut count = 0;
                            let t = Instant::now();
                            store.scan(&data.recs[start].key()[..8], &mut r, |_, v| {
                                std::hint::black_box(v);
                                count += 1;
                            });
                            rec(&mut h, t);
                            bad += usize::from(count != end - start);
                            n += 1;
                        }
                        (h, n, bad)
                    })
                })
                .collect();
            let t0 = Instant::now();
            crate::trace_phase(&case);
            go.store(true, Ordering::Release);
            thread::sleep(SCALE_WINDOW);
            stop.store(true, Ordering::Relaxed);
            let writers: Vec<_> = writers.into_iter().map(|h| h.join().unwrap()).collect();
            let scanners: Vec<_> = scanners.into_iter().map(|h| h.join().unwrap()).collect();
            (t0.elapsed().as_secs_f64(), writers, scanners)
        });
        let (mut wh, mut sh) = (hist(), hist());
        writers.iter().for_each(|w| wh.add(&w.0).unwrap());
        scanners.iter().for_each(|r| sh.add(&r.0).unwrap());
        let written: usize = writers.iter().map(|w| w.1).sum();
        let scanned: usize = scanners.iter().map(|r| r.1).sum();
        let bad: usize = scanners.iter().map(|r| r.2).sum();
        out.emit(&case, "threads", threads);
        if let Some(pace) = pace {
            let rate = 1.0 / pace.as_secs_f64();
            out.emit(&case, "offered_scans_per_thread", format!("{rate:.0}"));
        }
        out.emit(
            &case,
            "write_ops_s",
            format!("{:.0}", written as f64 / write_wall),
        );
        out.emit(
            &case,
            "scan_ops_s",
            format!("{:.0}", scanned as f64 / write_wall),
        );
        out.lat(&format!("{case}_write"), &wh);
        out.lat(&format!("{case}_scan"), &sh);
        if let Some(m) = store.maintenance() {
            out.emit(&case, "write_locks", m.write_locks);
        }
        out.emit(
            &case,
            "gate",
            if bad == 0 {
                "pass".to_string()
            } else {
                format!("FAIL({bad})")
            },
        );
        assert_eq!(bad, 0, "scan_write gate failed in {case}");
    }
}
