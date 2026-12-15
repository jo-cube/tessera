//! Item–location prefix scans: many items of 100 to 2,000 records each,
//! where one query reads every record of one item. Keys and values are
//! functions of the item and record index, so large datasets need no input
//! held in memory. See README.md.
use crate::data::{MIB, Rng, mix};
use crate::store::{Reader, Store};
use crate::{Out, Span, hist, rec};
use hdrhistogram::Histogram;
use std::{
    cell::RefCell,
    collections::HashSet,
    rc::Rc,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};
use tessera::diagnostics::{EngineDiagnostics, maintenance};

/// Key: 8 hex digits of item, `/`, 8 hex digits of location.
const KEY_LEN: usize = 17;
/// Records each writer phase writes, as a share of the loaded records: a
/// fixed amount of work, so a faster writer leaves no more behind for the
/// next phase, and scans compare at equal write progress.
const PHASE_SHARE: usize = 2;
/// Query bins by record count: (name, smallest, largest).
const BINS: [(&str, usize, usize); 3] = [
    ("n100", 100, 110),
    ("n500", 495, 505),
    ("n2000", 1990, 2000),
];
const SCANS: usize = 3000;
const COUNTED: usize = 300;

fn records(item: u32) -> usize {
    100 + (mix(0x6974_656d ^ u64::from(item)) % 1901) as usize
}

/// Stored item ids are even, so the odd id after an item is absent and sorts
/// between it and the next item.
fn prefix(item: u32) -> [u8; 9] {
    id_prefix(item * 2)
}

fn id_prefix(id: u32) -> [u8; 9] {
    let mut p = [b'/'; 9];
    p[..8].copy_from_slice(format!("{id:08x}").as_bytes());
    p
}

/// Location ids of one item are distinct: an odd step is a bijection mod 2^32.
fn key(item: u32, j: usize) -> [u8; KEY_LEN] {
    let loc = (mix(u64::from(item)) as u32).wrapping_add((j as u32).wrapping_mul(0x9e37_79b1));
    let mut k = [0u8; KEY_LEN];
    k[..9].copy_from_slice(&prefix(item));
    k[9..].copy_from_slice(format!("{loc:08x}").as_bytes());
    k
}

fn value(item: u32, j: usize, version: u32, buf: &mut Vec<u8>) {
    let h = mix((u64::from(item) << 32) ^ j as u64 ^ (u64::from(version) << 60));
    buf.clear();
    buf.extend_from_slice(
        format!(
            "q={:04};t={:010}",
            h % 10_000,
            1_700_000_000 + (h >> 20) % 100_000_000
        )
        .as_bytes(),
    );
}

/// Whether the writer phase's scanner or pinner holds a view now. A scan
/// drops its reader's previous view when it starts, so the flag is cleared
/// before each scan and set once the scan has its new view.
static VIEW_HELD: AtomicBool = AtomicBool::new(false);
/// Writer batches; those with a view held when the write returned (so held
/// when it took its locks: a snapshot cannot be taken while it holds them);
/// and those with a view held before or after.
static BATCHES: [AtomicUsize; 3] = [const { AtomicUsize::new(0) }; 3];

fn write_batch(store: &Store, b: &mut crate::store::Batch) {
    let before = VIEW_HELD.load(Ordering::SeqCst);
    store.write(b);
    let after = VIEW_HELD.load(Ordering::SeqCst);
    BATCHES[0].fetch_add(1, Ordering::Relaxed);
    BATCHES[1].fetch_add(usize::from(after), Ordering::Relaxed);
    BATCHES[2].fetch_add(usize::from(before || after), Ordering::Relaxed);
}

/// Writes every record of `items`, in order, in 256-record batches.
fn write_items(store: &Store, items: impl Iterator<Item = u32>, version: u32) -> usize {
    let (mut b, mut v, mut n) = (store.batch(), Vec::new(), 0usize);
    let mut keys = Vec::with_capacity(256);
    let mut values = Vec::with_capacity(256);
    for item in items {
        for j in 0..records(item) {
            value(item, j, version, &mut v);
            keys.push(key(item, j));
            values.push(v.clone());
            if keys.len() == 256 {
                keys.iter()
                    .zip(&values)
                    .for_each(|(k, v)| b.push(k, Some(v)));
                write_batch(store, &mut b);
                (n, keys, values) = (n + 256, Vec::with_capacity(256), Vec::with_capacity(256));
            }
        }
    }
    if !keys.is_empty() {
        n += keys.len();
        keys.iter()
            .zip(&values)
            .for_each(|(k, v)| b.push(k, Some(v)));
        write_batch(store, &mut b);
    }
    n
}

/// Scans `item` and returns (records, returned key and value bytes).
fn scan(store: &Store, r: &mut Reader, item: u32) -> (usize, usize) {
    scan_prefix(store, r, &prefix(item))
}

fn scan_prefix(store: &Store, r: &mut Reader, prefix: &[u8]) -> (usize, usize) {
    let (mut count, mut bytes) = (0, 0);
    VIEW_HELD.store(false, Ordering::SeqCst);
    let opened = || VIEW_HELD.store(true, Ordering::SeqCst);
    store.scan_opened(prefix, r, opened, |k, v| {
        std::hint::black_box(v);
        count += 1;
        bytes += k.len() + v.len();
    });
    (count, bytes)
}

pub fn run(engine: &str, out: &Out) {
    let scale: usize = std::env::var("TESSERA_BENCH_SCALE").map_or(1, |s| s.parse().unwrap());
    let count: u32 = std::env::var("TESSERA_BENCH_ITEMS").map_or(8192, |s| s.parse().unwrap());
    let count = (count as usize / scale).max(64) as u32;
    let rule = std::env::var("TESSERA_BENCH_ITEM_RULE").unwrap_or_else(|_| "hashed".into());
    let mut order: Vec<u32> = (0..count).collect();
    Rng(0x6974_6f72 ^ u64::from(count)).shuffle(&mut order);
    let n: usize = order.iter().map(|&i| records(i)).sum();
    let raw = n * (KEY_LEN + 19);
    let mut bins: Vec<Vec<u32>> = BINS
        .iter()
        .map(|&(_, lo, hi)| {
            (0..count)
                .filter(|&i| (lo..=hi).contains(&records(i)))
                .collect()
        })
        .collect();
    let case = "items";
    out.emit(case, "items", count);
    out.emit(case, "records", n);
    out.emit(case, "raw_mib", format!("{:.0}", raw as f64 / MIB as f64));
    let phase_records = n / PHASE_SHARE;
    out.emit(case, "phase_records", phase_records);
    let mem = crate::MemoryReference::capture();
    let dir = format!("{}/items-{engine}", crate::MOUNT);
    let r_small_cache: u64 = std::env::var("TESSERA_BENCH_ROCKS_CACHE_MIB")
        .map_or(128, |s| s.parse().expect("integer MiB"))
        << 20;
    let store = match engine {
        "tessera" => {
            let (key, filter) = match rule.as_str() {
                "hashed" => (tessera::PartitionKey::WholeKey, tessera::PrefixFilter::None),
                "until" => (
                    tessera::PartitionKey::Segments {
                        delim: b'/',
                        count: 1,
                    },
                    tessera::PrefixFilter::Segments {
                        delim: b'/',
                        count: 1,
                    },
                ),
                "filter" => (
                    tessera::PartitionKey::WholeKey,
                    tessera::PrefixFilter::Segments {
                        delim: b'/',
                        count: 1,
                    },
                ),
                other => panic!("TESSERA_BENCH_ITEM_RULE=hashed|until|filter, not {other}"),
            };
            out.emit(case, "rule", &rule);
            let mut options = Store::tessera_options();
            options.partition_key = key;
            let e = tessera::Engine::in_memory(options).unwrap();
            let ks = match filter {
                tessera::PrefixFilter::None => e.keyspace("bench").unwrap(),
                filter => e
                    .keyspace_with(
                        "bench",
                        tessera::KeyspaceOptions::default().prefix_filter(filter),
                    )
                    .unwrap(),
            };
            Store::T(e, ks)
        }
        "r-small" => Store::rocks(&dir, r_small_cache),
        _ => Store::rocks(&dir, raw as u64 * 5 / 4),
    };
    thread::spawn(|| {
        loop {
            if crate::rss() + crate::disk_used() > crate::LIMIT {
                eprintln!("ABORT: RSS + RAM disk exceeds the limit");
                std::process::exit(79);
            }
            thread::sleep(Duration::from_millis(100));
        }
    });

    let span = Span::new();
    write_items(&store, order.iter().copied(), 0);
    store.drain();
    span.finish(out, "items_load", n, raw);
    if let Ok(ms) = std::env::var("TESSERA_BENCH_QUIET_MS") {
        let delay = Duration::from_millis(ms.parse().expect("integer ms"));
        thread::sleep(delay);
        if let Some(e) = store.engine() {
            e.wait_for_compaction().unwrap();
        }
    }
    mem.report(&store, out, "items_settled", raw);
    if let Some(e) = store.engine() {
        let s = e.engine_stats();
        out.emit(case, "partitions", s.partitions);
        out.emit(case, "level0_runs", s.level0_runs);
        out.emit(case, "levels", s.levels);
        out.emit(case, "runs", s.runs);
        out.emit(
            case,
            "stored_mib",
            format!("{:.1}", s.run_bytes as f64 / MIB as f64),
        );
        out.emit(case, "held_bytes", s.held_bytes);
        let shape = tessera::diagnostics::streaming_shape(e);
        let per_level: Vec<String> = shape.runs_per_level.iter().map(usize::to_string).collect();
        out.emit(case, "runs_per_level", per_level.join("|"));
        out.emit(case, "max_overlap", s.max_overlap);
    }

    // Settled uniform-item prefix scans at 1 and 4 threads (2.0 s each).
    if std::env::var_os("TESSERA_BENCH_ITEMS_MT").is_some() {
        let mut scan_order: Vec<u32> = (0..count).collect();
        Rng(0x6974_7363 ^ u64::from(count)).shuffle(&mut scan_order);
        let settings = std::env::var_os("TESSERA_BENCH_ITEMS_SETTINGS").is_some();
        {
            let mut phases = Vec::new();
            let mut rng = Rng(0x6765_7473);
            let mut gets = Vec::new();
            let mut keys = Vec::new();
            if settings {
                for _ in 0..200_000 {
                    let item = rng.n(count as usize) as u32;
                    gets.push(item);
                    keys.push(key(item, rng.n(records(item))));
                }
                phases.push(("get", gets.as_slice()));
            }
            phases.push(("scan", scan_order.as_slice()));
            if settings {
                for ((name, _, _), items) in BINS.iter().zip(&mut bins) {
                    if !items.is_empty() {
                        rng.shuffle(items);
                        phases.push((*name, items.as_slice()));
                    }
                }
            }
            let keys = &keys;
            for (name, queries) in phases {
                for threads in [1usize, 4] {
                    let row = &format!("items_{name}_{threads}t");
                    let before = store.engine().map(|e| e.stats());
                    let barrier = std::sync::Barrier::new(threads + 1);
                    let stop = AtomicBool::new(false);
                    thread::scope(|scope| {
                        let mut handles = Vec::with_capacity(threads);
                        for tid in 0..threads {
                            let store = &store;
                            let barrier = &barrier;
                            let stop = &stop;
                            handles.push(scope.spawn(move || {
                                let mut r = store.reader();
                                let mut h = hist();
                                let mut idx = (tid * queries.len()) / threads;
                                let (mut ops, mut bad) = (0u64, 0usize);
                                barrier.wait();
                                while !stop.load(Ordering::Relaxed) {
                                    let item = queries[idx];
                                    if name == "get" {
                                        let k = keys[idx];
                                        let t0 = Instant::now();
                                        bad += usize::from(!store.get(&k, &mut r, |v| v.is_some()));
                                        rec(&mut h, t0);
                                    } else {
                                        let pre = prefix(item);
                                        let t0 = Instant::now();
                                        let mut got = 0usize;
                                        store.scan(&pre, &mut r, |_k, v| {
                                            std::hint::black_box(v);
                                            got += 1;
                                        });
                                        rec(&mut h, t0);
                                        bad += usize::from(got != records(item));
                                    }
                                    ops += 1;
                                    idx += 1;
                                    if idx == queries.len() {
                                        idx = 0;
                                    }
                                }
                                (ops, bad, h, r.read_counters().1)
                            }));
                        }
                        barrier.wait();
                        let started = Instant::now();
                        thread::sleep(Duration::from_secs(2));
                        stop.store(true, Ordering::Relaxed);
                        let mut blocks = 0u64;
                        let mut total_ops = 0u64;
                        let mut total_bad = 0usize;
                        let mut merged = hist();
                        for handle in handles {
                            let (ops, bad, h, decoded) = handle.join().unwrap();
                            blocks += decoded;
                            total_ops += ops;
                            total_bad += bad;
                            merged.add(&h).unwrap();
                        }
                        let elapsed = started.elapsed().as_secs_f64();
                        assert_eq!(total_bad, 0, "items MT scan count mismatch in {row}");
                        out.emit(row, "ops_s", format!("{:.1}", total_ops as f64 / elapsed));
                        out.lat(row, &merged);
                        if let Some(before) = before {
                            let after = store.engine().unwrap().stats();
                            out.emit(row, "blocks_per_op", blocks as f64 / total_ops as f64);
                            out.emit(
                                row,
                                "cache_probes",
                                after.block_cache_hits - before.block_cache_hits
                                    + (after.block_cache_misses - before.block_cache_misses),
                            );
                        }
                        out.emit(row, "errors", total_bad);
                    });
                }
            }
        }
        mem.report(&store, out, "items_post_read", raw);
        if settings {
            if let Some(e) = store.engine() {
                let stats = e.stats();
                out.emit(case, "post_read_used", stats.memory_used);
                out.emit(case, "post_read_cache", stats.block_cache_bytes);
                out.emit(case, "stored", e.engine_stats().run_bytes);
            }
            return;
        }
    }

    // After load and drain: latency, then counted scans per bin.
    let mut rng = Rng(0x7363_616e ^ u64::from(count));
    let mut r = store.reader();
    for ((name, _, _), items) in BINS.iter().zip(&bins) {
        if items.is_empty() {
            continue;
        }
        let row = format!("items_{name}");
        let picks: Vec<u32> = (0..SCANS).map(|_| items[rng.n(items.len())]).collect();
        let (c0, b0, _) = r.read_counters();
        let (mut h, mut bad, mut returned) = (hist(), 0, 0);
        for &item in &picks {
            let t = Instant::now();
            let (got, bytes) = scan(&store, &mut r, item);
            rec(&mut h, t);
            bad += usize::from(got != records(item));
            returned += bytes;
        }
        let (c1, b1, _) = r.read_counters();
        out.emit(&row, "items_in_bin", items.len());
        out.lat(&row, &h);
        out.emit(&row, "mean_us", format!("{:.2}", h.mean() / 1e3));
        out.emit(&row, "errors", bad);
        if store.engine().is_some() {
            let scans = picks.len() as f64;
            out.emit(
                &row,
                "blocks_per_scan",
                format!("{:.2}", (b1 - b0) as f64 / scans),
            );
            out.emit(
                &row,
                "decoded_kib_per_scan",
                format!("{:.1}", (c1 - c0) as f64 / scans / 1024.0),
            );
            out.emit(
                &row,
                "returned_kib_per_scan",
                format!("{:.1}", returned as f64 / scans / 1024.0),
            );
            out.emit(
                &row,
                "decoded_per_returned",
                format!("{:.2}", (c1 - c0) as f64 / returned as f64),
            );
            counted(&store, &mut r, &picks[..COUNTED], &row, out);
        }
        assert_eq!(bad, 0, "items scan gate failed in {row}");
    }
    // Absent items: inside the key range, and above every key.
    for (name, below) in [("miss_in", true), ("miss_out", false)] {
        let row = format!("items_{name}");
        let (c0, b0, _) = r.read_counters();
        let mut h = hist();
        for _ in 0..SCANS {
            let id = if below {
                rng.n(count as usize) as u32 * 2 + 1
            } else {
                u32::MAX
            };
            let t = Instant::now();
            let (got, _) = scan_prefix(&store, &mut r, &id_prefix(id));
            rec(&mut h, t);
            assert_eq!(got, 0, "absent item found in {row}");
        }
        let (c1, b1, _) = r.read_counters();
        out.lat(&row, &h);
        out.emit(&row, "mean_us", format!("{:.2}", h.mean() / 1e3));
        if store.engine().is_some() {
            let scans = SCANS as f64;
            out.emit(
                &row,
                "blocks_per_scan",
                format!("{:.2}", (b1 - b0) as f64 / scans),
            );
            out.emit(
                &row,
                "decoded_kib_per_scan",
                format!("{:.1}", (c1 - c0) as f64 / scans / 1024.0),
            );
        }
    }
    drop(r);

    // One writer rewriting whole items while one scanner runs closed-loop.
    // TESSERA_BENCH_ITEM_MODES picks the phases (Tessera only for the snap
    // and pin modes): see README.md.
    let default_modes = if store.engine().is_some() {
        "write_only,scan_hold,scan_release,write_only2"
    } else {
        "write_only,scan_hold,write_only2"
    };
    let modes = std::env::var("TESSERA_BENCH_ITEM_MODES").unwrap_or_else(|_| default_modes.into());
    for (version, mode) in modes.split(',').filter(|m| !m.is_empty()).enumerate() {
        let version = version as u32 + 1;
        writer_phase(&store, &order, &bins, mode, version, phase_records, out);
    }
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Bytes the engine's memtable writes copied since their oldest live views.
fn pinned_bytes(e: &tessera::Engine) -> usize {
    let st = e.engine_stats();
    st.active.pinned + st.frozen.map_or(0, |f| f.pinned)
}

/// Distinct runs and blocks decoded per scan by level, through the block
/// observer, outside the timed scans.
fn counted(store: &Store, r: &mut Reader, picks: &[u32], row: &str, out: &Out) {
    let e = store.engine().unwrap();
    let (depth, levels) = tessera::diagnostics::run_levels(e);
    let seen: Rc<RefCell<Vec<usize>>> = Rc::default();
    let sink = Rc::clone(&seen);
    let (mut runs, mut by_level) = (0usize, vec![0usize; depth + 1]);
    tessera::diagnostics::with_block_observer(
        Box::new(move |ev| sink.borrow_mut().push(ev.run_id)),
        || {
            for &item in picks {
                seen.borrow_mut().clear();
                scan(store, r, item);
                let ids = seen.borrow();
                runs += ids.iter().collect::<HashSet<_>>().len();
                for id in ids.iter() {
                    by_level[levels.get(id).copied().unwrap_or(0)] += 1;
                }
            }
        },
    );
    let scans = picks.len() as f64;
    out.emit(
        row,
        "runs_decoded_per_scan",
        format!("{:.2}", runs as f64 / scans),
    );
    let per: Vec<String> = by_level
        .iter()
        .map(|&b| format!("{:.2}", b as f64 / scans))
        .collect();
    out.emit(row, "blocks_by_level", per.join("|"));
}

/// One writer phase in `mode`: the writer writes `quota` records (whole
/// items, so a little past) with `version`; any scanner or pinner runs until it ends.
fn writer_phase(
    store: &Store,
    order: &[u32],
    bins: &[Vec<u32>],
    mode: &str,
    version: u32,
    quota: usize,
    out: &Out,
) {
    let row = format!("items_w_{mode}");
    // `snap_*` scans only an absent prefix above every key: a snapshot and
    // no block decode. `pin<ms>` holds an engine snapshot, replaced every
    // <ms> milliseconds (default 20), and does not scan.
    let snap_only = mode.starts_with("snap");
    let scanning = mode.starts_with("scan") || snap_only;
    let release = mode.ends_with("_release");
    let pin = mode.strip_prefix("pin").map(|ms| {
        Duration::from_millis(if ms.is_empty() {
            20
        } else {
            ms.parse().unwrap()
        })
    });
    assert!(
        scanning || pin.is_some() || mode.starts_with("write_only"),
        "unknown items mode {mode}"
    );
    // Sampling takes every partition lock while the previous scan's view
    // is still held, so it can make a write copy for that view: 0 turns it
    // off.
    let sample_every: usize =
        std::env::var("TESSERA_BENCH_ITEM_SAMPLE").map_or(8, |s| s.parse().unwrap());
    let before = store.engine().map(|e| (maintenance(e), e.engine_stats()));
    VIEW_HELD.store(false, Ordering::SeqCst);
    BATCHES.iter().for_each(|c| c.store(0, Ordering::Relaxed));
    let stop = &AtomicBool::new(false);
    let t0 = Instant::now();
    let (written, wall, scanner, pins) = thread::scope(|s| {
        let pinner = pin.map(|every| {
            s.spawn(move || {
                let e = store.engine().expect("pin mode needs Tessera");
                let (mut pinned, mut samples, mut taken) = (0usize, 0usize, 0usize);
                let mut held = None;
                while !stop.load(Ordering::Relaxed) {
                    // `pin0` replaces its snapshot without pause or samples.
                    if held.is_some() && !every.is_zero() {
                        pinned += pinned_bytes(e);
                        samples += 1;
                    }
                    held = Some(e.snapshot());
                    taken += 1;
                    VIEW_HELD.store(true, Ordering::SeqCst);
                    if !every.is_zero() {
                        thread::sleep(every);
                    }
                }
                VIEW_HELD.store(false, Ordering::SeqCst);
                drop(held);
                (pinned, samples, taken)
            })
        });
        let writer = s.spawn(|| {
            let mut rng = Rng(0x7772_6974 ^ u64::from(version));
            let mut left = quota;
            let items = std::iter::from_fn(|| {
                (left > 0).then(|| {
                    let item = order[rng.n(order.len())];
                    left = left.saturating_sub(records(item));
                    item
                })
            });
            write_items(store, items, version)
        });
        let scanner = scanning.then(|| {
            s.spawn(|| {
                let mut rng = Rng(0x7363_6e72 ^ u64::from(version));
                // One histogram and block count per bin, then the absent item.
                let mut hs: Vec<Histogram<u64>> = (0..=BINS.len()).map(|_| hist()).collect();
                let mut per_bin = vec![0u64; BINS.len() + 1];
                let (mut bad, mut scans, mut pinned, mut samples) =
                    (0usize, 0usize, 0usize, 0usize);
                let (mut tables, mut parts, mut l0) = (0usize, 0usize, 0usize);
                let (mut blocks, mut decoded) = (0u64, 0u64);
                let mut r = Some(store.reader());
                while !stop.load(Ordering::Relaxed) {
                    if let Some(e) = store.engine()
                        && sample_every > 0
                        && scans % sample_every == 0
                    {
                        // What writes copied since the previous scan's view.
                        let st = e.engine_stats();
                        pinned += st.active.pinned + st.frozen.map_or(0, |f| f.pinned);
                        tables += st.frozen_tables;
                        l0 += st.level0_runs;
                        parts = st.partitions;
                        samples += 1;
                    }
                    let mut bin = if snap_only {
                        BINS.len()
                    } else {
                        scans % (BINS.len() + 1)
                    };
                    while bin < BINS.len() && bins[bin].is_empty() {
                        bin += 1;
                    }
                    let (prefix, want) = match bins.get(bin) {
                        Some(items) => {
                            let item = items[rng.n(items.len())];
                            (prefix(item), records(item))
                        }
                        None => (id_prefix(u32::MAX), 0),
                    };
                    let reader = r.get_or_insert_with(|| store.reader());
                    let (c0, b0, _) = reader.read_counters();
                    let t = Instant::now();
                    let (got, _) = scan_prefix(store, reader, &prefix);
                    let elapsed = t.elapsed();
                    let (c1, b1, _) = reader.read_counters();
                    (blocks, decoded) = (blocks + b1 - b0, decoded + c1 - c0);
                    per_bin[bin] += b1 - b0;
                    if release {
                        r = None;
                        VIEW_HELD.store(false, Ordering::SeqCst);
                    }
                    hs[bin].saturating_record(elapsed.as_nanos() as u64);
                    bad += usize::from(got != want);
                    scans += 1;
                }
                let shape = (samples, tables, parts, l0, blocks, decoded, per_bin);
                (hs, bad, scans, pinned, shape)
            })
        });
        // The phase ends when the writer has written its records.
        let written = writer.join().unwrap();
        let wall = t0.elapsed().as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        (
            written,
            wall,
            scanner.map(|h| h.join().unwrap()),
            pinner.map(|h| h.join().unwrap()),
        )
    });
    out.emit(&row, "write_rec_s", format!("{:.0}", written as f64 / wall));
    out.emit(&row, "written", written);
    out.emit(&row, "batches", BATCHES[0].load(Ordering::Relaxed));
    out.emit(&row, "viewed_batches", BATCHES[1].load(Ordering::Relaxed));
    out.emit(
        &row,
        "viewed_batches_hi",
        BATCHES[2].load(Ordering::Relaxed),
    );
    out.emit(&row, "wall_s", format!("{wall:.3}"));
    if let (Some(e), Some((m0, s0))) = (store.engine(), before) {
        let (m1, s1) = (maintenance(e), e.engine_stats());
        let ms = |a: u64, b: u64| format!("{:.2}", (b - a) as f64 / 1e6);
        out.emit(&row, "write_locks", m1.write_locks - m0.write_locks);
        out.emit(
            &row,
            "write_lock_wait_ms",
            ms(m0.write_lock_wait_ns, m1.write_lock_wait_ns),
        );
        out.emit(&row, "read_locks", m1.read_locks - m0.read_locks);
        out.emit(
            &row,
            "read_lock_wait_ms",
            ms(m0.read_lock_wait_ns, m1.read_lock_wait_ns),
        );
        out.emit(&row, "gate_waits", m1.gate_waits - m0.gate_waits);
        out.emit(
            &row,
            "writer_wait_ms",
            ms(m0.writer_wait_ns, m1.writer_wait_ns),
        );
        out.emit(
            &row,
            "flush_wait_ms",
            ms(m0.flush_wait_ns, m1.flush_wait_ns),
        );
        out.emit(
            &row,
            "memory_wait_ms",
            ms(m0.memory_wait_ns, m1.memory_wait_ns),
        );
        out.emit(
            &row,
            "level0_wait_ms",
            ms(m0.level0_wait_ns, m1.level0_wait_ns),
        );
        out.emit(&row, "flushes", s1.flushes - s0.flushes);
        out.emit(
            &row,
            "flushed_mib",
            format!(
                "{:.1}",
                (s1.flushed_bytes - s0.flushed_bytes) as f64 / MIB as f64
            ),
        );
    }
    if let Some((pinned, samples, taken)) = pins {
        out.emit(&row, "pins", taken);
        out.emit(
            &row,
            "pinned_kib_at_pin",
            format!("{:.0}", pinned as f64 / samples.max(1) as f64 / 1024.0),
        );
    }
    if let Some((hs, bad, scans, pinned, shape)) = scanner {
        let (samples, tables, parts, l0, blocks, decoded, per_bin) = shape;
        out.emit(&row, "scan_ops_s", format!("{:.0}", scans as f64 / wall));
        out.emit(&row, "scans", scans);
        let names = BINS.iter().map(|b| b.0).chain(["miss_out"]);
        for ((name, h), blocks) in names.zip(&hs).zip(&per_bin) {
            if h.len() > 0 {
                out.lat(&format!("{row}_{name}"), h);
                if store.engine().is_some() {
                    let per = *blocks as f64 / h.len() as f64;
                    out.emit(
                        &format!("{row}_{name}"),
                        "blocks_per_scan",
                        format!("{per:.2}"),
                    );
                }
            }
        }
        if samples > 0 {
            out.emit(
                &row,
                "pinned_kib_at_scan",
                format!("{:.0}", pinned as f64 / samples as f64 / 1024.0),
            );
            out.emit(
                &row,
                "frozen_tables",
                format!("{:.2}", tables as f64 / samples as f64),
            );
            out.emit(&row, "partitions", parts);
            out.emit(
                &row,
                "level0_runs",
                format!("{:.2}", l0 as f64 / samples as f64),
            );
            out.emit(
                &row,
                "blocks_per_scan",
                format!("{:.2}", blocks as f64 / scans as f64),
            );
            out.emit(
                &row,
                "decoded_kib_per_scan",
                format!("{:.1}", decoded as f64 / scans as f64 / 1024.0),
            );
        }
        out.emit(&row, "errors", bad);
        assert_eq!(bad, 0, "items scan gate failed in {row}");
    }
    store.drain();
}

/// Two-level `<item>/<location>/<date>` keys scanned at both levels, absent and
/// present, plus point reads, shuffled load and sorted bulk ingest.
pub fn run_levels(out: &Out) {
    let scale: usize = std::env::var("TESSERA_BENCH_SCALE").map_or(1, |s| s.parse().unwrap());
    let items: u32 = std::env::var("TESSERA_BENCH_ITEMS").map_or(8192, |s| s.parse().unwrap());
    let items = (items as usize / scale).max(64) as u32;
    let locs: u32 = 8;
    let dates: u32 = 24;
    let rule = std::env::var("TESSERA_BENCH_ITEM_RULE").unwrap_or_else(|_| "segments2".into());
    let filter = match rule.as_str() {
        "none" => tessera::PrefixFilter::None,
        "segments1" => tessera::PrefixFilter::Segments {
            delim: b'/',
            count: 1,
        },
        "segments2" => tessera::PrefixFilter::Segments {
            delim: b'/',
            count: 2,
        },
        "upto2" => tessera::PrefixFilter::SegmentsUpTo {
            delim: b'/',
            count: 2,
        },
        other => panic!("TESSERA_BENCH_ITEM_RULE=none|segments1|segments2|upto2, not {other}"),
    };
    let n = (items * locs * dates) as usize;
    let raw = n * (18 + 19);
    let case = "items_levels";
    out.emit(case, "rule", &rule);
    out.emit(case, "items", items);
    out.emit(case, "locs", locs);
    out.emit(case, "dates", dates);
    out.emit(case, "records", n);
    out.emit(case, "raw_mib", format!("{:.0}", raw as f64 / MIB as f64));

    let make_store = || {
        let e = tessera::Engine::in_memory(Store::tessera_options()).unwrap();
        let ks = match filter {
            tessera::PrefixFilter::None => e.keyspace("bench").unwrap(),
            f => e
                .keyspace_with(
                    "bench",
                    tessera::KeyspaceOptions::default().prefix_filter(f),
                )
                .unwrap(),
        };
        Store::T(e, ks)
    };
    let make_key = |item_id: u32, loc_id: u32, date: u32| -> [u8; 18] {
        let mut k = [0u8; 18];
        k[..18].copy_from_slice(format!("{item_id:08x}/{loc_id:04x}/{date:04x}").as_bytes());
        k
    };
    let make_val = |item: u32, loc: u32, date: u32| -> [u8; 19] {
        let h = mix((u64::from(item) << 32) ^ (u64::from(loc) << 16) ^ u64::from(date));
        let mut v = [0u8; 19];
        v[..19].copy_from_slice(
            format!(
                "q={:04};t={:010}",
                h % 10_000,
                1_700_000_000 + (h >> 20) % 100_000_000
            )
            .as_bytes(),
        );
        v
    };

    let mut order: Vec<u32> = (0..items).collect();
    Rng(0x6c76_6c73 ^ u64::from(items)).shuffle(&mut order);

    let mem = crate::MemoryReference::capture();
    let peak_stop = std::sync::Arc::new(AtomicBool::new(false));
    let sample_stop = std::sync::Arc::clone(&peak_stop);
    let peak_sampler = thread::spawn(move || {
        let mut peak = crate::live_heap();
        while !sample_stop.load(Ordering::Relaxed) {
            peak = peak.max(crate::live_heap());
            thread::sleep(Duration::from_millis(10));
        }
        peak.max(crate::live_heap())
    });

    // 1. Shuffled load in 256-record batches, drained and settled.
    let store = make_store();
    let span = Span::new();
    let mut b = store.batch();
    let mut in_batch = 0usize;
    for &item in &order {
        let item_id = item * 2;
        for loc in 0..locs {
            let loc_id = loc * 2;
            for date in 0..dates {
                let k = make_key(item_id, loc_id, date);
                let v = make_val(item, loc, date);
                b.push(&k, Some(&v));
                in_batch += 1;
                if in_batch == 256 {
                    store.write(&mut b);
                    in_batch = 0;
                }
            }
        }
    }
    if in_batch > 0 {
        store.write(&mut b);
    }
    store.drain();
    span.finish(out, "items_levels_load", n, raw);
    if let Some(e) = store.engine() {
        let mut ws = tessera::diagnostics::MergeWorkspace::new();
        while tessera::diagnostics::compact_step(e, &mut ws).unwrap() {}
        e.wait_for_compaction().unwrap();
    }
    peak_stop.store(true, Ordering::Relaxed);
    let peak = peak_sampler.join().unwrap().saturating_sub(mem.heap);
    out.emit("items_levels_load", "peak_heap_bytes", peak);
    out.emit(
        "items_levels_load",
        "peak_heap_mib",
        format!("{:.2}", peak as f64 / MIB as f64),
    );
    mem.report(&store, out, "items_levels_settled", raw);
    if let Some(e) = store.engine() {
        let levels = tessera::diagnostics::levels(e);
        let pf_bytes: usize = levels.iter().map(|m| m.prefix_filters).sum();
        let stored_recs: usize = levels.iter().map(|m| m.records).sum();
        let stored_ex: usize = levels
            .iter()
            .map(|m| m.frames + m.dictionaries + m.segment_table + m.index + m.footer)
            .sum();
        out.emit(case, "prefix_filter_bytes", pf_bytes);
        out.emit(
            case,
            "filter_bits_per_rec",
            format!("{:.4}", (pf_bytes * 8) as f64 / stored_recs.max(1) as f64),
        );
        out.emit(case, "stored_ex_filters", stored_ex);
    }

    // 2. Settled scans at both levels, absent and present (8,000 scans each).
    const LEVEL_SCANS: usize = 8_000;
    let mut r = store.reader();
    let mut rng = Rng(0x7365_6773 ^ u64::from(items));
    let bench_scans =
        |row: &str, r: &mut Reader, prefixes: &[[u8; 14]], len: usize, want: usize| {
            let (c0, b0, _) = r.read_counters();
            let mut h = hist();
            let mut bad = 0usize;
            for p in prefixes {
                let t = Instant::now();
                let mut got = 0usize;
                store.scan(&p[..len], r, |_k, v| {
                    std::hint::black_box(v);
                    got += 1;
                });
                rec(&mut h, t);
                bad += usize::from(got != want);
            }
            let (c1, b1, _) = r.read_counters();
            assert_eq!(bad, 0, "scan count mismatch in {row}");
            out.lat(row, &h);
            out.emit(row, "mean_us", format!("{:.2}", h.mean() / 1e3));
            out.emit(
                row,
                "blocks_per_scan",
                format!("{:.4}", (b1 - b0) as f64 / prefixes.len() as f64),
            );
            out.emit(
                row,
                "decoded_kib_per_scan",
                format!("{:.2}", (c1 - c0) as f64 / prefixes.len() as f64 / 1024.0),
            );
        };

    let l1_abs: Vec<[u8; 14]> = (0..LEVEL_SCANS)
        .map(|_| {
            let item_id = rng.n((items - 1) as usize) as u32 * 2 + 1;
            let mut p = [0u8; 14];
            p[..9].copy_from_slice(format!("{item_id:08x}/").as_bytes());
            p
        })
        .collect();
    bench_scans("items_levels_l1_absent", &mut r, &l1_abs, 9, 0);

    let l2_abs_item: Vec<[u8; 14]> = (0..LEVEL_SCANS)
        .map(|_| {
            let item_id = rng.n((items - 1) as usize) as u32 * 2 + 1;
            let loc_id = rng.n(locs as usize) as u32 * 2;
            let mut p = [0u8; 14];
            p[..14].copy_from_slice(format!("{item_id:08x}/{loc_id:04x}/").as_bytes());
            p
        })
        .collect();
    bench_scans("items_levels_l2_absent_item", &mut r, &l2_abs_item, 14, 0);

    let l2_abs_loc: Vec<[u8; 14]> = (0..LEVEL_SCANS)
        .map(|_| {
            let item_id = rng.n(items as usize) as u32 * 2;
            let loc_id = rng.n(locs as usize) as u32 * 2 + 1;
            let mut p = [0u8; 14];
            p[..14].copy_from_slice(format!("{item_id:08x}/{loc_id:04x}/").as_bytes());
            p
        })
        .collect();
    bench_scans("items_levels_l2_absent_loc", &mut r, &l2_abs_loc, 14, 0);

    let l1_pres: Vec<[u8; 14]> = (0..LEVEL_SCANS)
        .map(|_| {
            let item_id = rng.n(items as usize) as u32 * 2;
            let mut p = [0u8; 14];
            p[..9].copy_from_slice(format!("{item_id:08x}/").as_bytes());
            p
        })
        .collect();
    bench_scans(
        "items_levels_l1_present",
        &mut r,
        &l1_pres,
        9,
        (locs * dates) as usize,
    );

    let l2_pres: Vec<[u8; 14]> = (0..LEVEL_SCANS)
        .map(|_| {
            let item_id = rng.n(items as usize) as u32 * 2;
            let loc_id = rng.n(locs as usize) as u32 * 2;
            let mut p = [0u8; 14];
            p[..14].copy_from_slice(format!("{item_id:08x}/{loc_id:04x}/").as_bytes());
            p
        })
        .collect();
    bench_scans(
        "items_levels_l2_present",
        &mut r,
        &l2_pres,
        14,
        dates as usize,
    );

    // 3. Settled point reads (50,000 gets).
    const GETS: usize = 50_000;
    let get_keys: Vec<[u8; 18]> = (0..GETS)
        .map(|_| {
            let item = rng.n(items as usize) as u32 * 2;
            let loc = rng.n(locs as usize) as u32 * 2;
            let date = rng.n(dates as usize) as u32;
            make_key(item, loc, date)
        })
        .collect();
    let (_, b0, _) = r.read_counters();
    let mut h = hist();
    let mut bad = 0usize;
    for k in &get_keys {
        let t = Instant::now();
        bad += usize::from(!store.get(k, &mut r, |v| v.is_some()));
        rec(&mut h, t);
    }
    let (_, b1, _) = r.read_counters();
    assert_eq!(bad, 0, "point read miss in items_levels_get");
    out.lat("items_levels_get", &h);
    out.emit(
        "items_levels_get",
        "blocks_per_op",
        format!("{:.4}", (b1 - b0) as f64 / GETS as f64),
    );
    drop(r);
    drop(store);

    // 4. Sorted bulk ingest into a fresh engine.
    let bulk_store = make_store();
    let span = Span::new();
    let mut b = bulk_store.batch();
    let mut in_batch = 0usize;
    for item in 0..items {
        let item_id = item * 2;
        for loc in 0..locs {
            let loc_id = loc * 2;
            for date in 0..dates {
                let k = make_key(item_id, loc_id, date);
                let v = make_val(item, loc, date);
                b.push(&k, Some(&v));
                in_batch += 1;
                if in_batch == 4096 {
                    bulk_store.write(&mut b);
                    in_batch = 0;
                }
            }
        }
    }
    if in_batch > 0 {
        bulk_store.write(&mut b);
    }
    bulk_store.drain();
    span.finish(out, "items_levels_bulk", n, raw);
    drop(bulk_store);
}
