#![forbid(unsafe_code)]

use hdrhistogram::Histogram;
use std::collections::HashMap;
use std::io::{Cursor, Read};
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed};
use std::sync::{Barrier, mpsc};
use std::time::{Duration, Instant};
use tessera::diagnostics::{self, EngineDiagnostics};
use tessera::{Compression, Engine, Options, PartitionKey};

#[derive(Clone, Copy)]
struct Op {
    at: usize,
    k: u32,
    v: u32,
    ks: u8,
    kind: u8,
}
impl Op {
    fn slices(self, data: &[u8]) -> (&[u8], &[u8]) {
        let mid = self.at + self.k as usize;
        (&data[self.at..mid], &data[mid..mid + self.v as usize])
    }
}

// Fixed across processes/platforms; include the keyspace to spread identical keys.
fn hash(ks: u8, key: &[u8]) -> u64 {
    key.iter().fold(0xcbf29ce484222325 ^ u64::from(ks), |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}

fn number<const N: usize>(c: &mut Cursor<&[u8]>) -> [u8; N] {
    let mut b = [0; N];
    c.read_exact(&mut b).expect("truncated oplog");
    b
}

type Oracle<'a> = HashMap<(u8, &'a [u8]), Option<&'a [u8]>>;
fn load(
    data: &[u8],
    spaces: usize,
    threads: usize,
    scale: u64,
    check: bool,
) -> (Vec<Vec<Op>>, Oracle<'_>) {
    let mut c = Cursor::new(data);
    assert_eq!(&number::<8>(&mut c), b"TSOPLOG1");
    let header = u32::from_le_bytes(number(&mut c)) as u64;
    c.set_position(12u64.checked_add(header).unwrap());
    let mut queues = vec![Vec::new(); threads];
    let mut oracle = HashMap::new();
    let mut count = 0u64;
    loop {
        let [kind, ks, flags] = number(&mut c);
        let k = u32::from_le_bytes(number(&mut c));
        let v = u32::from_le_bytes(number(&mut c));
        assert_eq!(flags & !1, 0, "unknown flags");
        if flags == 1 {
            number::<8>(&mut c);
        }
        let at = usize::try_from(c.position()).unwrap();
        let end = at
            .checked_add(k as usize)
            .unwrap()
            .checked_add(v as usize)
            .unwrap();
        assert!(end <= data.len(), "truncated record");
        c.set_position(end as u64);
        if kind == 0 {
            assert_eq!((ks, flags, k, v), (0, 0, 0, 8));
            assert_eq!(u64::from_le_bytes(data[at..end].try_into().unwrap()), count);
            assert_eq!(end, data.len(), "trailing bytes");
            break;
        }
        assert!((1..=4).contains(&kind) && usize::from(ks) < spaces);
        assert!(kind != 2 && kind != 4 || v == 0);
        count += 1;
        let op = Op { at, k, v, ks, kind };
        let (key, value) = op.slices(data);
        let h = hash(ks, key);
        if h % scale != 0 {
            continue;
        }
        if check {
            match kind {
                1 | 3 => {
                    oracle.insert((ks, key), Some(value));
                }
                2 => {
                    oracle.insert((ks, key), None);
                }
                _ => {}
            }
        }
        queues[(h / scale % threads as u64) as usize].push(op);
    }
    (queues, oracle)
}

/// Resident set size in bytes, from `ps` (macOS and Linux).
fn rss() -> u64 {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps");
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .expect("ps rss in KiB")
        * 1024
}

/// With `TESSERA_BENCH_REPLAY_VMMAP` set on macOS, prints the process's
/// `vmmap --summary` (malloc zones) and `footprint -f bytes` (physical
/// footprint by category, exact), each line prefixed with `vmmap,<point>,`
/// or `footprint,<point>,`.
fn vmmap(point: &str) {
    if std::env::var_os("TESSERA_BENCH_REPLAY_VMMAP").is_none() {
        return;
    }
    let out = std::process::Command::new("vmmap")
        .args(["--summary", &std::process::id().to_string()])
        .output()
        .expect("vmmap");
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        println!("vmmap,{point},{line}");
    }
    // The same footprint in exact bytes, per memory category.
    let out = std::process::Command::new("footprint")
        .args(["-f", "bytes", "-p", &std::process::id().to_string()])
        .output()
        .expect("footprint");
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        println!("footprint,{point},{line}");
    }
}

#[repr(align(128))]
struct Progress(AtomicU64);
fn metric(name: &str, value: impl std::fmt::Display) {
    println!("metric,{name},{value}");
}

pub fn run() {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|a| a == "delete-probe") {
        delete_probe();
        return;
    }
    // Prepared raw path, writers, limit bytes (0=off), scale, oracle, rule, names...
    let data = std::fs::read(&args[1]).unwrap();
    let threads: usize = args[2].parse().unwrap();
    assert!(threads > 0);
    let limit: usize = args[3].parse().unwrap();
    let scale: u64 = args[4].parse().unwrap();
    assert!(scale > 0);
    let check = args[5] == "1";
    let cycles: usize = std::env::var("TESSERA_BENCH_REPLAY_CYCLES")
        .unwrap_or_else(|_| "1".into())
        .parse()
        .unwrap();
    assert!(cycles > 0);
    let rule = match args[6].as_str() {
        "whole" => PartitionKey::WholeKey,
        r if r.starts_with("prefix:") => PartitionKey::Prefix(r[7..].parse().unwrap()),
        r if r.starts_with("until:") => PartitionKey::Until(r[6..].parse().unwrap()),
        _ => panic!("unknown partition rule"),
    };
    let specs = &args[7..];
    let (queues, oracle) = load(&data, specs.len(), threads, scale, check);
    let mut hists: Vec<_> = (0..threads)
        .map(|_| Histogram::<u64>::new_with_bounds(1, 3_600_000_000_000, 3).unwrap())
        .collect();
    let progress: Vec<_> = (0..threads).map(|_| Progress(AtomicU64::new(0))).collect();
    let mut results = vec![(0u64, 0u64, 0u64); threads];
    let base_heap = super::memory::live();
    let base_rss = rss();
    vmmap("base");
    let mut options = Options::default();
    options.memory_limit = (limit > 0).then_some(limit);
    options.partition_key = rule;
    if let Ok(threads) = std::env::var("TESSERA_BENCH_BACKGROUND_THREADS") {
        options.background_threads = threads.parse().expect("integer builder count");
    }
    metric(
        "cores",
        std::thread::available_parallelism().map_or(1, |n| n.get()),
    );
    println!("options,{options:?}");
    let engine = Engine::in_memory(options).unwrap();
    let spaces: Vec<_> = specs
        .iter()
        .map(|name| engine.keyspace(name).unwrap())
        .collect();
    let before = diagnostics::maintenance(&engine);
    let compacted_before = engine.background_status().unwrap().input_bytes;
    let ready = Barrier::new(threads + 1);
    let go = Barrier::new(threads + 1);
    let phase = AtomicU8::new(0);
    let (stop, receiver) = mpsc::channel();
    let mut errors = Vec::new();
    let (elapsed, peak) = std::thread::scope(|scope| {
        let (engine, progress, phase) = (&engine, &progress, &phase);
        let mut handles = Vec::new();
        for (id, ((queue, hist), result)) in
            queues.iter().zip(&mut hists).zip(&mut results).enumerate()
        {
            let (ready, go, spaces, data) = (&ready, &go, &spaces, &data);
            handles.push(scope.spawn(move || {
                let mut reader = engine.reader();
                ready.wait();
                go.wait();
                let count = queue.len().checked_mul(cycles).unwrap();
                for (i, &op) in queue.iter().cycle().take(count).enumerate() {
                    let (key, value) = op.slices(data);
                    let ks = &spaces[usize::from(op.ks)];
                    let began = Instant::now();
                    if op.kind == 3 || op.kind == 4 {
                        reader.get(ks, key).unwrap();
                    }
                    if op.kind != 4 {
                        let write_start = Instant::now();
                        let applied = if op.kind == 2 {
                            ks.delete(key)
                        } else {
                            ks.put(key, value)
                        };
                        let write_ns = write_start.elapsed().as_nanos() as u64;
                        result.0 += write_ns;
                        result.1 = result.1.max(write_ns);
                        hist.record(began.elapsed().as_nanos().max(1) as u64)
                            .unwrap();
                        if let Err(e) = applied {
                            progress[id].0.store(i as u64, Relaxed);
                            return Err(format!("{:?}", e.kind()));
                        }
                        result.2 += 1;
                    }
                    if i % 1024 == 0 {
                        progress[id].0.store((i + 1) as u64, Relaxed);
                    }
                }
                progress[id].0.store(count as u64, Relaxed);
                Ok(())
            }));
        }
        ready.wait();
        let started = Instant::now();
        let sampler = scope.spawn(move || {
            let mut peak = 0;
            let mut previous = (started, 0u64);
            println!("series,phase,seconds,ops,ops_s,runs,l0_flushes,charged,rust_heap,stored,memory_wait_ns,memtable,held,rss,snapshot,pool_slack,build_output,build_workspace,directory,readers");
            loop {
                let heap = super::memory::live().saturating_sub(base_heap);
                peak = peak.max(heap);
                let stats = engine.engine_stats();
                let now = Instant::now();
                let ops: u64 = progress.iter().map(|p| p.0.load(Relaxed)).sum();
                let rate = (ops - previous.1) as f64 / now.duration_since(previous.0).as_secs_f64();
                println!("series,{},{:.6},{ops},{rate:.3},{},{},{},{heap},{},{},{},{},{},{},{},{},{},{},{}",
                    phase.load(Relaxed), now.duration_since(started).as_secs_f64(), stats.runs,
                    stats.level0_flushes, stats.used, stats.run_bytes, diagnostics::maintenance(&engine).memory_wait_ns,
                    stats.memtable_bytes, stats.held_bytes, rss().saturating_sub(base_rss),
                    stats.snapshot_bytes, stats.pool_unaccounted_bytes, stats.build_output_bytes,
                    stats.build_workspace_bytes, stats.directory_bytes, stats.reader_bytes);
                previous = (now, ops);
                if receiver.recv_timeout(Duration::from_secs(1)).is_ok() { break; }
            }
            peak
        });
        go.wait();
        for handle in handles {
            if let Err(e) = handle.join().unwrap() {
                errors.push(e);
            }
        }
        let elapsed = started.elapsed();
        phase.store(1, Relaxed);
        let after = diagnostics::maintenance(&engine);
        for (name, value) in [
            (
                "memory_wait_ns",
                after.memory_wait_ns - before.memory_wait_ns,
            ),
            (
                "writer_wait_ns",
                after.writer_wait_ns - before.writer_wait_ns,
            ),
            ("flush_wait_ns", after.flush_wait_ns - before.flush_wait_ns),
            (
                "level0_wait_ns",
                after.level0_wait_ns - before.level0_wait_ns,
            ),
            ("read_locks", after.read_locks - before.read_locks),
            ("write_locks", after.write_locks - before.write_locks),
            (
                "read_lock_wait_ns",
                after.read_lock_wait_ns - before.read_lock_wait_ns,
            ),
            (
                "write_lock_wait_ns",
                after.write_lock_wait_ns - before.write_lock_wait_ns,
            ),
            ("flush_busy_ns", after.flush_busy_ns - before.flush_busy_ns),
            (
                "merge_thread_busy_ns",
                after.merge_thread_busy_ns - before.merge_thread_busy_ns,
            ),
        ] {
            metric(name, value);
        }
        engine.flush().unwrap();
        engine.wait_for_compaction().unwrap();
        let drained = started.elapsed().as_secs_f64();
        metric("drained_stored", engine.engine_stats().run_bytes);
        // Compaction work over the whole replay, the drain included.
        let settled = diagnostics::maintenance(&engine);
        let compacted = engine.background_status().unwrap().input_bytes;
        metric(
            "drained_merge_thread_busy_ns",
            settled.merge_thread_busy_ns - before.merge_thread_busy_ns,
        );
        metric(
            "drained_compaction_input_bytes",
            compacted - compacted_before,
        );
        metric(
            "piece_retries",
            settled.piece_retries - before.piece_retries,
        );
        let ops: u64 = progress.iter().map(|p| p.0.load(Relaxed)).sum();
        metric("drained_seconds", drained);
        metric("drained_ops_s", ops as f64 / drained);
        // The engine promotes level-0 residue after 5 idle seconds, so the
        // state counts as settled only once it has held still for longer.
        let mut last = None;
        let mut still = 0;
        let mut stable = false;
        for _ in 0..60 {
            std::thread::sleep(Duration::from_secs(1));
            let s = engine.engine_stats();
            let signature = (
                s.run_bytes,
                s.runs,
                s.memtable_bytes,
                s.build_output_bytes,
                s.build_workspace_bytes,
            );
            let idle = s.build_output_bytes == 0 && s.build_workspace_bytes == 0;
            still = if idle && last == Some(signature) {
                still + 1
            } else {
                0
            };
            if still == 7 {
                stable = true;
                break;
            }
            last = Some(signature);
        }
        metric("settle_stable", u8::from(stable));
        let compacted = engine.background_status().unwrap().input_bytes;
        metric(
            "settled_compaction_input_bytes",
            compacted - compacted_before,
        );
        let trained = diagnostics::maintenance(&engine);
        metric(
            "dictionary_trainings",
            trained.dictionary_trainings - before.dictionary_trainings,
        );
        metric(
            "dictionary_adoptions",
            trained.dictionary_adoptions - before.dictionary_adoptions,
        );
        stop.send(()).unwrap();
        (elapsed, sampler.join().unwrap())
    });
    let total_ops: u64 = progress.iter().map(|p| p.0.load(Relaxed)).sum();
    let writes: u64 = results.iter().map(|r| r.2).sum();
    metric("seconds", elapsed.as_secs_f64());
    metric("ops", total_ops);
    metric("writes", writes);
    metric("ops_s", total_ops as f64 / elapsed.as_secs_f64());
    metric("write_wall_ns", results.iter().map(|r| r.0).sum::<u64>());
    metric(
        "longest_writer_stall_ns",
        results.iter().map(|r| r.1).max().unwrap(),
    );
    let settled_heap = super::memory::live().saturating_sub(base_heap);
    let mut histogram = Histogram::<u64>::new(3).unwrap();
    for hist in &hists {
        histogram.add(hist).unwrap();
    }
    for (name, q) in [
        ("p50_ns", 0.5),
        ("p99_ns", 0.99),
        ("p999_ns", 0.999),
        ("max_ns", 1.0),
    ] {
        metric(name, histogram.value_at_quantile(q));
    }
    let stats = engine.engine_stats();
    metric("stored", stats.run_bytes);
    metric("charged", stats.used);
    metric("runs", stats.runs);
    metric("rust_heap", settled_heap);
    metric("sampled_peak_rust_heap", peak);
    metric("errors", errors.len());
    footprint(&engine, &spaces, base_rss);
    for error in &errors {
        println!("error,{error}");
    }
    if check && errors.is_empty() {
        let mut reader = engine.reader();
        for (&(ks, key), &value) in &oracle {
            assert_eq!(
                reader.get(&spaces[usize::from(ks)], key).unwrap(),
                value,
                "oracle mismatch"
            );
        }
        let expected = oracle.values().filter(|v| v.is_some()).count();
        let actual: usize = spaces
            .iter()
            .map(|ks| {
                let mut count = 0;
                let mut scan = reader.prefix(ks, b"");
                while scan.next().unwrap().is_some() {
                    count += 1;
                }
                count
            })
            .sum();
        assert_eq!(actual, expected, "extra/missing live keys");
        metric("oracle_live_keys", actual);
        metric("oracle_pass", 1);
    }
}

/// The settled footprint, split: engine accounting, each level's runs and
/// the live logical data they hold.
fn footprint(engine: &Engine, spaces: &[tessera::Keyspace], base_rss: u64) {
    metric("rss", rss().saturating_sub(base_rss));
    vmmap("settled");
    let s = engine.engine_stats();
    for (name, value) in [
        ("held", s.held_bytes),
        ("memtable", s.memtable_bytes),
        ("snapshot", s.snapshot_bytes),
        ("retained", s.retained_bytes),
        ("pool_reserve", s.pool_reserve_bytes),
        ("pool_in_use", s.pool_in_use_bytes),
        ("pool_unaccounted", s.pool_unaccounted_bytes),
        ("chunk_bytes_held", s.chunk_bytes_held),
        ("block_bytes_live", s.block_bytes_live),
        ("filter_bytes", s.filter_bytes),
        ("index_bytes", s.index_bytes),
        ("directory", s.directory_bytes),
        ("reader", s.reader_bytes),
        ("build_output", s.build_output_bytes),
        ("build_workspace", s.build_workspace_bytes),
        ("level0_runs", s.level0_runs),
        ("levels", s.levels),
    ] {
        metric(name, value);
    }
    println!(
        "level,index,runs,records,raw,frames,dictionaries,index_bytes,filters,footer,physical,blocks"
    );
    for (i, l) in diagnostics::levels(engine).iter().enumerate() {
        println!(
            "level,{i},{},{},{},{},{},{},{},{},{},{}",
            l.runs,
            l.records,
            l.raw,
            l.frames,
            l.dictionaries,
            l.index,
            l.filters,
            l.footer,
            l.physical,
            l.blocks
        );
    }
    let mut reader = engine.reader();
    let (mut keys, mut key_bytes, mut value_bytes) = (0usize, 0usize, 0usize);
    for ks in spaces {
        let mut scan = reader.prefix(ks, b"");
        while let Some((k, v)) = scan.next().unwrap() {
            keys += 1;
            key_bytes += k.len();
            value_bytes += v.len();
        }
    }
    metric("live_keys", keys);
    metric("live_key_bytes", key_bytes);
    metric("live_value_bytes", value_bytes);
}

fn delete_probe() {
    let mut options = Options::default();
    options.memory_limit = Some(2 << 20);
    options.compression = Compression::Uncompressed;
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.keyspace("probe").unwrap();
    let value = vec![42; 64 << 10];
    for key in 0..10000u64 {
        if let Err(error) = ks.put(&key.to_be_bytes(), &value) {
            println!("probe,put_error,{:?}", error.kind());
            metric("probe_charged", engine.engine_stats().used);
            println!(
                "probe,delete,{:?}",
                ks.delete(&0u64.to_be_bytes()).map_err(|e| e.kind())
            );
            metric(
                "probe_key_present",
                u8::from(
                    engine
                        .reader()
                        .get(&ks, &0u64.to_be_bytes())
                        .unwrap()
                        .is_some(),
                ),
            );
            return;
        }
    }
    panic!("probe failed to reach limit");
}
