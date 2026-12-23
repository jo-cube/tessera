//! Item–location prefix scans: many items of 100 to 2,000 records each,
//! where one query reads every record of one item. Keys and values are
//! functions of the item and record index, so large datasets need no input
//! held in memory. See README.md.
use crate::data::{MIB, Rng, mix};
use crate::store::Store;
use crate::{Out, Span, hist, rec};
use std::{
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};
use tessera::diagnostics::EngineDiagnostics;

/// Key: 8 hex digits of item, `/`, 8 hex digits of location.
const KEY_LEN: usize = 17;
/// Query bins by record count: (name, smallest, largest).
const BINS: [(&str, usize, usize); 3] = [
    ("n100", 100, 110),
    ("n500", 495, 505),
    ("n2000", 1990, 2000),
];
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
                store.write(&mut b);
                (n, keys, values) = (n + 256, Vec::with_capacity(256), Vec::with_capacity(256));
            }
        }
    }
    if !keys.is_empty() {
        n += keys.len();
        keys.iter()
            .zip(&values)
            .for_each(|(k, v)| b.push(k, Some(v)));
        store.write(&mut b);
    }
    n
}

pub fn run(engine: &str, out: &Out) {
    let scale: usize = std::env::var("TESSERA_BENCH_SCALE").map_or(1, |s| s.parse().unwrap());
    let count: u32 = std::env::var("TESSERA_BENCH_ITEMS").map_or(8192, |s| s.parse().unwrap());
    let count = (count as usize / scale).max(64) as u32;
    let rule = std::env::var("TESSERA_BENCH_ITEM_RULE").unwrap_or_else(|_| "hashed".into());
    let setup = Instant::now();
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
    out.emit(case, "generate_us", setup.elapsed().as_micros());
    out.emit(case, "items", count);
    out.emit(case, "records", n);
    out.emit(case, "raw_mib", format!("{:.0}", raw as f64 / MIB as f64));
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
    let span = Span::new();
    assert_eq!(write_items(&store, order.iter().copied(), 0), n);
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
        out.emit(case, "waiting_files", s.waiting_files);
        out.emit(case, "max_stripes", s.max_stripes);
        out.emit(case, "runs", s.runs);
        out.emit(
            case,
            "stored_mib",
            format!("{:.1}", s.run_bytes as f64 / MIB as f64),
        );
        out.emit(case, "held_bytes", s.held_bytes);
        let shape = tessera::diagnostics::streaming_shape(e);
        let per_stripe: Vec<String> = shape.runs_per_stripe.iter().map(usize::to_string).collect();
        out.emit(case, "runs_per_stripe", per_stripe.join(";"));
        out.emit(case, "max_overlap", s.max_overlap);
    }

    // Settled reads at one and four threads.
    let query_setup = Instant::now();
    let mut scan_order: Vec<u32> = (0..count).collect();
    Rng(0x6974_7363 ^ u64::from(count)).shuffle(&mut scan_order);
    let mut phases = Vec::new();
    let mut rng = Rng(0x6765_7473);
    let mut gets = Vec::new();
    let mut keys = Vec::new();
    {
        for _ in 0..200_000 {
            let item = rng.n(count as usize) as u32;
            gets.push(item);
            keys.push(key(item, rng.n(records(item))));
        }
        phases.push(("get", gets.as_slice()));
    }
    phases.push(("scan", scan_order.as_slice()));
    {
        for ((name, _, _), items) in BINS.iter().zip(&mut bins) {
            if !items.is_empty() {
                rng.shuffle(items);
                phases.push((*name, items.as_slice()));
            }
        }
    }
    out.emit(
        case,
        "generate_queries_us",
        query_setup.elapsed().as_micros(),
    );
    let keys = &keys;
    for (name, queries) in phases {
        for threads in [1usize, 4] {
            let row = &format!("items_{name}_{threads}t");
            let before = store.engine().map(|e| e.stats());
            let barrier = std::sync::Barrier::new(threads + 1);
            let start = &std::sync::OnceLock::new();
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
                        start.get_or_init(Instant::now);
                        while !stop.load(Ordering::Relaxed) {
                            let item = queries[idx];
                            if name == "get" {
                                let k = keys[idx];
                                let t0 = Instant::now();
                                bad += usize::from(
                                    !store.get(&k, &mut r, |v| v.is_some_and(|v| v.len() == 19)),
                                );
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
                        (ops, bad, h, r.read_counters().1, Instant::now())
                    }));
                }
                barrier.wait();
                let started = *start.get_or_init(Instant::now);
                thread::sleep(Duration::from_millis(650));
                stop.store(true, Ordering::Relaxed);
                let mut blocks = 0u64;
                let mut total_ops = 0u64;
                let mut total_bad = 0usize;
                let mut merged = hist();
                let mut end = started;
                for handle in handles {
                    let (ops, bad, h, decoded, finish) = handle.join().unwrap();
                    end = end.max(finish);
                    blocks += decoded;
                    total_ops += ops;
                    total_bad += bad;
                    merged.add(&h).unwrap();
                }
                let elapsed = end.duration_since(started).as_secs_f64();
                assert!(total_ops > 0);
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
    mem.report(&store, out, "items_post_read", raw);
    if let Some(e) = store.engine() {
        let stats = e.stats();
        out.emit(case, "post_read_used", stats.memory_used);
        out.emit(case, "post_read_cache", stats.block_cache_bytes);
        out.emit(case, "stored", e.engine_stats().run_bytes);
    }
    drop(store);
    if engine != "tessera" {
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
