#![forbid(unsafe_code)]

use super::frames;
use hdrhistogram::Histogram;
use std::collections::HashMap;
use std::io::{BufWriter, Cursor, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering::Relaxed};
use std::sync::{Barrier, mpsc};
use std::time::{Duration, Instant};
use tessera::diagnostics::{self, EngineDiagnostics, ReaderDiagnostics};
use tessera::{Engine, Options, PartitionKey};

const GET_SAMPLE_CAP: usize = 100_000;
const SCAN_SAMPLE_CAP: usize = 20_000;
const GET_CHECK_CAP: usize = 10_000;
const SCAN_CHECK_CAP: usize = 2_000;
const COUNTED_READS: usize = 20_000;
/// Raw bytes of whole runs to copy out for the frame split, and of the
/// frames to split.
const SEGMENT_BYTES: usize = 3 << 29;
const SPLIT_BYTES: usize = 256 << 20;
const READ_WINDOW: Duration = Duration::from_secs(2);
const SAMPLE_SEED: u64 = 0x8267_6f6e_6f67_6f01;

struct SplitMix64(u64);
impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn bound(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.bound((i + 1) as u64) as usize;
            slice.swap(i, j);
        }
    }
}

#[derive(Clone, Copy)]
enum ScanRule {
    Until(u8),
    Prefix(usize),
}

#[derive(Clone, Copy)]
struct ScanSpec {
    ks: usize,
    rule: ScanRule,
}

impl ScanSpec {
    fn from_env() -> Option<Self> {
        let raw = std::env::var("TESSERA_BENCH_REPLAY_SCAN_SPEC").ok()?;
        let mut parts = raw.split(':');
        let ks: usize = parts.next()?.parse().expect("scan spec ks");
        let kind = parts.next().expect("scan spec kind");
        let arg: usize = parts
            .next()
            .expect("scan spec arg")
            .parse()
            .expect("scan spec int");
        let rule = match kind {
            "until" => ScanRule::Until(u8::try_from(arg).expect("until byte")),
            "prefix" => ScanRule::Prefix(arg),
            other => panic!("unknown scan spec kind: {other}"),
        };
        Some(Self { ks, rule })
    }

    fn extract<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
        match self.rule {
            ScanRule::Until(b) => key.iter().position(|&x| x == b).map(|i| &key[..=i]),
            ScanRule::Prefix(n) => (key.len() >= n).then(|| &key[..n]),
        }
    }
}

fn hash_sample(items: &[(u8, Vec<u8>)]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for (ks, key) in items {
        h = (h ^ u64::from(*ks)).wrapping_mul(0x1000_0000_01b3);
        h = (h ^ (key.len() as u64)).wrapping_mul(0x1000_0000_01b3);
        for &b in key {
            h = (h ^ u64::from(b)).wrapping_mul(0x1000_0000_01b3);
        }
    }
    h
}

#[derive(Clone, Copy)]
struct Op {
    at: usize,
    k: u32,
    v: u32,
    ks: u8,
    kind: u8,
}
impl Op {
    fn read(c: &mut Cursor<&[u8]>) -> (Self, u8) {
        let [kind, ks, flags] = number(c);
        let k = u32::from_le_bytes(number(c));
        let v = u32::from_le_bytes(number(c));
        assert_eq!(flags & !1, 0, "unknown flags");
        if flags == 1 {
            number::<8>(c);
        }
        let at = usize::try_from(c.position()).unwrap();
        (Self { at, k, v, ks, kind }, flags)
    }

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
) -> (Vec<Vec<u64>>, Oracle<'_>) {
    let mut c = Cursor::new(data);
    assert_eq!(&number::<8>(&mut c), b"TSOPLOG1");
    let header = u32::from_le_bytes(number(&mut c)) as u64;
    c.set_position(12u64.checked_add(header).unwrap());
    let mut queues = vec![Vec::new(); threads];
    let mut oracle = HashMap::new();
    let mut count = 0u64;
    loop {
        // The input stays in RAM. Queue only the offset of each header.
        let offset = c.position();
        let (op, flags) = Op::read(&mut c);
        let Op { at, k, v, ks, kind } = op;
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
        let (key, value) = op.slices(data);
        let h = hash(ks, key);
        if !h.is_multiple_of(scale) {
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
        queues[(h / scale % threads as u64) as usize].push(offset);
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

// /proc/PID/stat fields 14 and 15 follow the state and ten more fields.
// The parenthesized command can itself contain spaces and parentheses.
#[cfg(target_os = "linux")]
fn proc_seconds(stat: &str, hz: u64) -> Option<f64> {
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    let user = fields.nth(11)?.parse::<u64>().ok()?;
    let sys = fields.next()?.parse::<u64>().ok()?;
    Some((user + sys) as f64 / hz as f64)
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn both_cpu_times_keep_fractional_seconds() {
    let stat = "123 (a ) b) R 1 2 3 4 5 6 7 8 9 10 22 3 100 98";
    assert_eq!(proc_seconds(stat, 100), Some(0.25));
    assert_eq!(proc_seconds(stat, 250), Some(0.1));
}

/// Process CPU time in seconds. Linux ps truncates to whole seconds.
fn cpu_seconds() -> f64 {
    #[cfg(target_os = "linux")]
    {
        static HZ: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
        let hz = HZ.get_or_init(|| {
            let out = std::process::Command::new("getconf")
                .arg("CLK_TCK")
                .output()
                .ok()?;
            std::str::from_utf8(&out.stdout)
                .ok()?
                .trim()
                .parse()
                .ok()
                .filter(|&n| n > 0)
        });
        if let Some(hz) = hz
            && let Ok(stat) = std::fs::read_to_string("/proc/self/stat")
            && let Some(seconds) = proc_seconds(&stat, *hz)
        {
            return seconds;
        }
    }
    let out = std::process::Command::new("ps")
        .args(["-o", "time=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps time");
    let raw = String::from_utf8_lossy(&out.stdout);
    let trimmed = raw.trim();
    let (days, rest) = match trimmed.split_once('-') {
        Some((d, r)) => (d.parse::<f64>().unwrap_or(0.0), r),
        None => (0.0, trimmed),
    };
    let parts: Vec<f64> = rest
        .split(':')
        .map(|p| p.parse::<f64>().unwrap_or(0.0))
        .collect();
    let secs = match parts.as_slice() {
        [m, s] => m * 60.0 + s,
        [h, m, s] => h * 3600.0 + m * 60.0 + s,
        [s] => *s,
        _ => 0.0,
    };
    days * 86400.0 + secs
}

/// Exact macOS physical footprint in bytes via `footprint -f bytes`, if available.
fn phys_footprint_bytes() -> Option<u64> {
    let out = std::process::Command::new("footprint")
        .args(["-f", "bytes", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        if let Some(rest) = line.split_once("Footprint: ").map(|(_, r)| r)
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(bytes) = num.parse::<u64>()
        {
            return Some(bytes);
        }
    }
    None
}

#[repr(align(128))]
struct Progress(AtomicU64);
fn metric(name: &str, value: impl std::fmt::Display) {
    println!("metric,{name},{value}");
}

// Take these samples with the replay writers stopped. The background worker
// may still publish between samples at the end of the write window.
fn cut(engine: &Engine, phase: &str) -> bool {
    let stats = engine.engine_stats();
    let status = engine.background_status();
    let build = stats.build;
    let report = |field: &str, value: u64| metric(&format!("{phase}_{field}"), value);
    report("running", u64::from(status.running));
    report("busy", u64::from(status.busy));
    report("frozen", stats.frozen_tables as u64);
    report("max_waiting_rows", stats.max_waiting_rows as u64);
    report("waiting_files", stats.waiting_files as u64);
    report("max_stripes", stats.max_stripes as u64);
    report("files", stats.runs as u64);
    report("run_bytes", stats.run_bytes as u64);
    report("flushes", stats.flushes);
    report("ingested_bytes", build.raw_bytes_ingested);
    report("encoded_raw_bytes", build.raw_bytes_compressed);
    report("encoded_frame_bytes", build.bytes_compressed);
    report("reused_frame_bytes", build.bytes_reused);
    report("memtable", stats.memtable_bytes as u64);
    report("charged", stats.used as u64);
    for (i, l) in diagnostics::stripes(engine).iter().enumerate() {
        println!("phase_stripe,{phase},{i},{}", stripe_row(l));
    }
    let pending = diagnostics::pending_folds(engine);
    let drained =
        status.running && !status.busy && stats.frozen_tables == 0 && stats.waiting_files == 0;
    report("pending_folds", pending);
    report("drained", u64::from(drained));
    let tidy = drained && stats.max_stripes <= 1 && pending == 0;
    report("tidy", u64::from(tidy));
    tidy
}

fn stripe_row(l: &diagnostics::StripeMemory) -> String {
    let filters = l.filters + l.prefix_filters;
    [
        l.runs,
        l.records,
        l.raw,
        l.frames,
        l.dictionaries,
        l.index,
        filters,
        l.footer,
        l.physical,
        l.blocks,
    ]
    .map(|n| n.to_string())
    .join(",")
}

#[derive(Default, Clone)]
struct Writes {
    count: u64,
    wall_ns: u64,
    longest_ns: u64,
    small: u64,
    small_longest_ns: u64,
    small_over_10ms: u64,
    small_over_100ms: u64,
}

impl Writes {
    fn record(&mut self, payload: usize, ns: u64) {
        self.wall_ns += ns;
        self.longest_ns = self.longest_ns.max(ns);
        if payload <= 4 << 20 {
            self.small += 1;
            self.small_longest_ns = self.small_longest_ns.max(ns);
            self.small_over_10ms += u64::from(ns > 10_000_000);
            self.small_over_100ms += u64::from(ns > 100_000_000);
        }
    }
}

pub fn run() {
    let args: Vec<_> = std::env::args().collect();
    let mut data = vec![0; args[1].parse().unwrap()];
    let mut input = std::io::stdin().lock();
    input.read_exact(&mut data).expect("truncated oplog");
    assert_eq!(input.read(&mut [0]).unwrap(), 0, "oplog grew");
    drop(input);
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
    let pace = std::env::var("TESSERA_BENCH_REPLAY_PACE_MB_S")
        .ok()
        .map(|s| {
            s.parse::<std::num::NonZeroU64>()
                .expect("pace must be a positive integer in MB/s")
                .get()
        });
    metric("pace_mb_s", pace.unwrap_or(0));
    let rule = match args[6].as_str() {
        "whole" => PartitionKey::WholeKey,
        r if r.starts_with("prefix:") => PartitionKey::Prefix(r[7..].parse().unwrap()),
        r if r.starts_with("until:") => PartitionKey::Segments {
            delim: r[6..].parse().unwrap(),
            count: 1,
        },
        _ => panic!("unknown partition rule"),
    };
    let specs = &args[7..];
    let prepare_cpu = cpu_seconds();
    let (queues, oracle) = load(&data, specs.len(), threads, scale, check);
    metric("prepare_cpu_s", cpu_seconds() - prepare_cpu);
    let mut hists: Vec<_> = (0..threads)
        .map(|_| Histogram::<u64>::new_with_bounds(1, 3_600_000_000_000, 3).unwrap())
        .collect();
    let progress: Vec<_> = (0..threads).map(|_| Progress(AtomicU64::new(0))).collect();
    let mut results = vec![Writes::default(); threads];
    let base_heap = super::memory::live();
    super::memory::reset_peak();
    let base_rss = rss();
    let base_footprint = phys_footprint_bytes();
    let base_cpu = cpu_seconds();
    let mut options = Options::default();
    options.memory_limit = (limit > 0).then_some(limit);
    options.partition_key = rule;
    if let Ok(bytes) = std::env::var("TESSERA_BENCH_REPLAY_BLOCK_BYTES") {
        options.block_size = bytes.parse().expect("integer block target");
    }
    metric("block_size", options.block_size);
    if let Ok(mib) = std::env::var("TESSERA_BENCH_REPLAY_MEMTABLE_MIB") {
        options.memtable_size = mib.parse::<usize>().unwrap().checked_mul(1 << 20).unwrap();
    }
    if let Ok(mib) = std::env::var("TESSERA_BENCH_BLOCK_CACHE_MIB") {
        options.block_cache_size = mib
            .parse::<usize>()
            .expect("integer block cache MiB")
            .checked_mul(1 << 20)
            .expect("block cache size fits usize");
    }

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
    let compacted_before = engine.background_status().input_bytes;
    let ready = Barrier::new(threads + 1);
    let go = Barrier::new(threads + 1);
    let start = std::sync::OnceLock::<Instant>::new();
    let payload = AtomicU64::new(0);
    let phase = AtomicU8::new(0);
    let quiet: usize = std::env::var("TESSERA_BENCH_REPLAY_QUIET_SECONDS")
        .map_or(7, |s| s.parse().expect("integer idle seconds"));
    assert!((1..=60).contains(&quiet));
    let poll = std::env::var("TESSERA_BENCH_REPLAY_SAMPLE_MS")
        .map_or(1000, |s| s.parse().expect("integer sampling interval"));
    assert!((1..=1000).contains(&poll));
    let (stop, receiver) = mpsc::channel();
    let mut errors = Vec::new();
    let (elapsed, peak) = std::thread::scope(|scope| {
        let (engine, progress, phase) = (&engine, &progress, &phase);
        let mut handles = Vec::new();
        for (id, ((queue, hist), result)) in
            queues.iter().zip(&mut hists).zip(&mut results).enumerate()
        {
            let (ready, go, spaces, data) = (&ready, &go, &spaces, &data);
            let (start, payload) = (&start, &payload);
            handles.push(scope.spawn(move || {
                let mut reader = engine.reader();
                ready.wait();
                go.wait();
                let started = start.wait();
                let count = queue.len().checked_mul(cycles).unwrap();
                let mut input = Cursor::new(data.as_slice());
                for (i, &offset) in queue.iter().cycle().take(count).enumerate() {
                    input.set_position(offset);
                    let (op, _) = Op::read(&mut input);
                    let (key, value) = op.slices(data);
                    let ks = &spaces[usize::from(op.ks)];
                    if let Some(rate) = pace {
                        // One cumulative deadline across writers and cycles. Round down
                        // to milliseconds so small records can share a wakeup.
                        let bytes = u64::from(op.k) + u64::from(op.v);
                        let total = payload.fetch_add(bytes, Relaxed) + bytes;
                        let due = Duration::from_millis(total / 1000 / rate);
                        if let Some(wait) = due.checked_sub(started.elapsed()) {
                            std::thread::sleep(wait);
                        }
                    }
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
                        result.record(key.len() + value.len(), write_ns);
                        hist.record(began.elapsed().as_nanos().max(1) as u64)
                            .unwrap();
                        if let Err(e) = applied {
                            progress[id].0.store(i as u64, Relaxed);
                            return Err(format!("{:?}", e.kind()));
                        }
                        result.count += 1;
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
        start.set(started).unwrap();
        let sampler = scope.spawn(move || {
            let mut peak = 0;
            let mut used = 0;
            let mut previous = (started, 0u64);
            println!("series,phase,seconds,ops,ops_s,runs,max_waiting_rows,charged,rust_heap,stored,memory_wait_ns,memtable,held,rss,snapshot,pool_slack,build_output,build_workspace,directory,readers");
            loop {
                let heap = super::memory::live().saturating_sub(base_heap);
                peak = peak.max(heap);
                let stats = engine.engine_stats();
                used = used.max(stats.used);
                let now = Instant::now();
                let ops: u64 = progress.iter().map(|p| p.0.load(Relaxed)).sum();
                let rate = (ops - previous.1) as f64 / now.duration_since(previous.0).as_secs_f64();
                println!("series,{},{:.6},{ops},{rate:.3},{},{},{},{heap},{},{},{},{},{},{},{},{},{},{},{}",
                    phase.load(Relaxed), now.duration_since(started).as_secs_f64(), stats.runs,
                    stats.max_waiting_rows, stats.used, stats.run_bytes, diagnostics::maintenance(engine).memory_wait_ns,
                    stats.memtable_bytes, stats.held_bytes, rss().saturating_sub(base_rss),
                    stats.snapshot_bytes, stats.pool_unaccounted_bytes, stats.build_output_bytes,
                    stats.build_workspace_bytes, stats.directory_bytes, stats.reader_bytes);
                previous = (now, ops);
                let deadline = now + Duration::from_secs(1);
                loop {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    let wait = left.min(Duration::from_millis(poll));
                    if receiver.recv_timeout(wait) != Err(mpsc::RecvTimeoutError::Timeout) {
                        metric("sampled_peak_used", used);
                        return peak;
                    }
                    if Instant::now() < deadline {
                        used = used.max(engine.stats().memory_used);
                    }
                }
            }
        });
        go.wait();
        for handle in handles {
            if let Err(e) = handle.join().unwrap() {
                errors.push(e);
            }
        }
        let elapsed = started.elapsed();
        phase.store(1, Relaxed);
        cut(engine, "accepted");
        let after = diagnostics::maintenance(engine);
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
        cut(engine, "drain");
        metric("drained_stored", engine.engine_stats().run_bytes);
        // Compaction work over the whole replay, the drain included.
        let settled = diagnostics::maintenance(engine);
        let compacted = engine.background_status().input_bytes;
        metric(
            "drained_merge_thread_busy_ns",
            settled.merge_thread_busy_ns - before.merge_thread_busy_ns,
        );
        metric(
            "drained_compaction_input_bytes",
            compacted - compacted_before,
        );
        let ops: u64 = progress.iter().map(|p| p.0.load(Relaxed)).sum();
        metric("drained_seconds", drained);
        metric("drained_ops_s", ops as f64 / drained);
        metric("load_cpu_s", (cpu_seconds() - base_cpu).max(0.0));
        // Watch for quiet work after draining the runnable queue.
        let signature = || {
            let s = engine.engine_stats();
            (
                s.run_bytes,
                s.runs,
                s.memtable_bytes,
                s.build_output_bytes,
                s.build_workspace_bytes,
            )
        };
        let mut last = None;
        let mut still = 0;
        let mut stable = false;
        for _ in 0..60.max(quiet + 1) {
            std::thread::sleep(Duration::from_secs(1));
            let current = signature();
            let idle = !engine.background_status().busy;
            still = if idle && last == Some(current) {
                still + 1
            } else {
                0
            };
            if still >= quiet {
                stable = true;
                break;
            }
            last = Some(current);
        }
        metric("idle_seconds", still);
        let tidy = cut(engine, "settled");
        if !tidy && std::env::var_os("TESSERA_BENCH_REPLAY_TIDY").is_some() {
            while diagnostics::advance_folds(engine).unwrap() {}
            engine.wait_for_compaction().unwrap();
            cut(engine, "tidied");
        }
        metric("settle_stable", u8::from(stable));
        metric("settled_cpu_s", (cpu_seconds() - base_cpu).max(0.0));
        let compacted = engine.background_status().input_bytes;
        metric(
            "settled_compaction_input_bytes",
            compacted - compacted_before,
        );
        let trained = diagnostics::maintenance(engine);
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
    let writes: u64 = results.iter().map(|r| r.count).sum();
    metric("seconds", elapsed.as_secs_f64());
    metric("ops", total_ops);
    metric("writes", writes);
    metric("ops_s", total_ops as f64 / elapsed.as_secs_f64());
    metric(
        "write_wall_ns",
        results.iter().map(|r| r.wall_ns).sum::<u64>(),
    );
    metric(
        "longest_writer_stall_ns",
        results.iter().map(|r| r.longest_ns).max().unwrap(),
    );
    metric("small_writes", results.iter().map(|r| r.small).sum::<u64>());
    metric(
        "small_write_max_ns",
        results.iter().map(|r| r.small_longest_ns).max().unwrap(),
    );
    metric(
        "small_writes_over_10ms",
        results.iter().map(|r| r.small_over_10ms).sum::<u64>(),
    );
    metric(
        "small_writes_over_100ms",
        results.iter().map(|r| r.small_over_100ms).sum::<u64>(),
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
    metric(
        "peak_rust_heap",
        super::memory::peak().saturating_sub(base_heap),
    );
    metric("errors", errors.len());
    footprint(&engine, &spaces, base_rss, base_footprint);
    for error in &errors {
        println!("error,{error}");
    }
    if let Ok(folder) = std::env::var("TESSERA_BENCH_REPLAY_DUMP") {
        dump(&engine, &spaces, &folder);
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

fn run_get_phase(
    engine: &Engine,
    spaces: &[tessera::Keyspace],
    sample: &[(u8, Vec<u8>)],
    threads: usize,
    label: &str,
) {
    let barrier = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = &barrier;
            let stop = &stop;
            handles.push(scope.spawn(move || {
                let mut reader = engine.reader();
                let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
                let mut idx = (tid * sample.len()) / threads;
                let mut ops = 0u64;
                barrier.wait();
                while !stop.load(Relaxed) {
                    let (ks, ref key) = sample[idx];
                    let t0 = Instant::now();
                    let val = reader.get(&spaces[usize::from(ks)], key).unwrap();
                    let ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
                    let v = val.expect("sampled live key missing in Tessera");
                    std::hint::black_box(v.len());
                    hist.record(ns).unwrap();
                    ops += 1;
                    idx += 1;
                    if idx == sample.len() {
                        idx = 0;
                    }
                }
                (ops, hist)
            }));
        }
        barrier.wait();
        let started = Instant::now();
        std::thread::sleep(READ_WINDOW);
        stop.store(true, Relaxed);
        let out: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let elapsed = started.elapsed().as_secs_f64();
        let total_ops: u64 = out.iter().map(|r| r.0).sum();
        let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
        for (_, h) in &out {
            merged.add(h).unwrap();
        }
        metric(&format!("{label}_ops"), total_ops);
        metric(&format!("{label}_ops_s"), total_ops as f64 / elapsed);
        metric(&format!("{label}_p50_ns"), merged.value_at_quantile(0.5));
        metric(&format!("{label}_p99_ns"), merged.value_at_quantile(0.99));
    });
}

fn run_scan_phase(
    engine: &Engine,
    spaces: &[tessera::Keyspace],
    sample: &[(u8, Vec<u8>)],
    threads: usize,
    label: &str,
    short: bool,
) {
    let before = engine.stats();
    let barrier = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = &barrier;
            let stop = &stop;
            handles.push(scope.spawn(move || {
                let mut reader = engine.reader();
                let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
                let mut idx = (tid * sample.len()) / threads;
                let mut ops = 0u64;
                barrier.wait();
                while !stop.load(Relaxed) {
                    let (ks, ref pre) = sample[idx];
                    let (mut cnt, mut bytes) = (0u64, 0u64);
                    let t0 = Instant::now();
                    let space = &spaces[usize::from(ks)];
                    let mut scan = if short {
                        reader.range(space, pre.as_slice()..)
                    } else {
                        reader.prefix(space, pre)
                    };
                    while (!short || cnt < 10)
                        && let Some((k, v)) = scan.next().unwrap()
                    {
                        cnt += 1;
                        bytes += (k.len() + v.len()) as u64;
                    }
                    let ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
                    assert!(cnt > 0, "sampled prefix returned 0 records in Tessera");
                    std::hint::black_box((cnt, bytes));
                    hist.record(ns).unwrap();
                    ops += 1;
                    idx += 1;
                    if idx == sample.len() {
                        idx = 0;
                    }
                }
                (ops, hist, reader.counters().blocks_loaded)
            }));
        }
        barrier.wait();
        let started = Instant::now();
        std::thread::sleep(READ_WINDOW);
        stop.store(true, Relaxed);
        let out: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        let elapsed = started.elapsed().as_secs_f64();
        let total_ops: u64 = out.iter().map(|r| r.0).sum();
        let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
        let blocks: u64 = out.iter().map(|r| r.2).sum();
        metric(&format!("{label}_blocks"), blocks);
        let after = engine.stats();
        metric(
            &format!("{label}_probes"),
            after.block_cache_hits - before.block_cache_hits
                + (after.block_cache_misses - before.block_cache_misses),
        );
        for (_, h, _) in &out {
            merged.add(h).unwrap();
        }
        metric(&format!("{label}_ops"), total_ops);
        metric(&format!("{label}_ops_s"), total_ops as f64 / elapsed);
        metric(&format!("{label}_p50_ns"), merged.value_at_quantile(0.5));
        metric(&format!("{label}_p99_ns"), merged.value_at_quantile(0.99));
    });
}

/// Read the same live keys while a single writer replaces a fixed sample
/// with its existing values. Bound the offered rate in both records and bytes.
fn steady_reads(engine: &Engine, spaces: &[tessera::Keyspace], sample: &[(u8, Vec<u8>)]) {
    let updates: Vec<_> = {
        let mut reader = engine.reader();
        sample
            .iter()
            .take(256)
            .map(|(id, key)| {
                (
                    *id,
                    key,
                    reader
                        .get(&spaces[usize::from(*id)], key)
                        .unwrap()
                        .unwrap()
                        .to_vec(),
                )
            })
            .collect()
    };
    let bytes: usize = updates.iter().map(|(_, k, v)| k.len() + v.len()).sum();
    let rate = (20_000usize)
        .min((16 << 20) * updates.len() / bytes.max(1))
        .max(1);
    metric("steady_target_ops_s", rate);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let start = Instant::now();
            let mut written = 0;
            while !stop.load(Relaxed) && start.elapsed() < READ_WINDOW * 3 {
                let (id, key, value) = &updates[written % updates.len()];
                spaces[usize::from(*id)].put(key, value).unwrap();
                written += 1;
                if written % 16 == 0 {
                    let due = Duration::from_secs_f64(written as f64 / rate as f64);
                    std::thread::sleep(due.saturating_sub(start.elapsed()));
                }
            }
            (written, start.elapsed().as_secs_f64())
        });
        run_get_phase(engine, spaces, sample, 1, "steady_get_1t");
        run_scan_phase(engine, spaces, sample, 1, "steady_short_scan_1t", true);
        stop.store(true, Relaxed);
        let (written, elapsed) = writer.join().unwrap();
        metric("steady_write_ops_s", written as f64 / elapsed);
    });
}

/// The settled footprint, split: engine accounting, each stripe's runs and
/// the live logical data they hold; optionally runs the settled read phase.
fn footprint(
    engine: &Engine,
    spaces: &[tessera::Keyspace],
    base_rss: u64,
    base_footprint: Option<u64>,
) {
    metric("rss", rss().saturating_sub(base_rss));
    if let (Some(base_fp), Some(now_fp)) = (base_footprint, phys_footprint_bytes()) {
        metric("footprint", now_fp.saturating_sub(base_fp));
        metric("total_ram_bytes", now_fp.saturating_sub(base_fp));
    }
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
        ("max_waiting_rows", s.max_waiting_rows),
        ("waiting_files", s.waiting_files),
        ("max_stripes", s.max_stripes),
    ] {
        metric(name, value);
    }
    println!(
        "stripe,index,runs,records,raw,frames,dictionaries,index_bytes,filters,footer,physical,blocks"
    );
    for (i, l) in diagnostics::stripes(engine).iter().enumerate() {
        println!("stripe,{i},{}", stripe_row(l));
    }
    if std::env::var_os("TESSERA_BENCH_REPLAY_SPLIT").is_some() {
        split_frames(engine, spaces);
    }
    let timed = std::env::var_os("TESSERA_BENCH_REPLAY_READS").is_some();
    let counted = std::env::var_os("TESSERA_BENCH_REPLAY_COUNTS").is_some();
    let do_reads = timed || counted;
    let scan_spec = if do_reads { ScanSpec::from_env() } else { None };
    let mut get_rng = SplitMix64(SAMPLE_SEED);
    let mut get_seen = 0u64;
    let mut get_sample: Vec<(u8, Vec<u8>)> = if do_reads {
        Vec::with_capacity(GET_SAMPLE_CAP)
    } else {
        Vec::new()
    };
    let mut scan_rng = SplitMix64(SAMPLE_SEED ^ 0x5555_aaaa_5555_aaaa);
    let mut scan_seen = 0u64;
    let mut scan_sample: Vec<(u8, Vec<u8>)> = Vec::new();
    let mut last_prefix: Vec<u8> = Vec::new();

    let (mut keys, mut key_bytes, mut value_bytes) = (0usize, 0usize, 0usize);
    let mut live = std::env::var_os("TESSERA_BENCH_REPLAY_LIVE")
        .map(|path| BufWriter::with_capacity(1 << 20, std::fs::File::create(path).unwrap()));
    {
        let mut reader = engine.reader();
        for (ks_idx, ks) in spaces.iter().enumerate() {
            let before = (keys, key_bytes, value_bytes);
            last_prefix.clear();
            let mut scan = reader.prefix(ks, b"");
            while let Some((k, v)) = scan.next().unwrap() {
                if let Some(out) = &mut live {
                    out.write_all(&[ks_idx as u8]).unwrap();
                    for n in [k.len(), v.len()] {
                        out.write_all(&u32::try_from(n).unwrap().to_le_bytes())
                            .unwrap();
                    }
                    out.write_all(k).unwrap();
                    out.write_all(v).unwrap();
                }
                keys += 1;
                key_bytes += k.len();
                value_bytes += v.len();
                if do_reads {
                    get_seen += 1;
                    if get_sample.len() < GET_SAMPLE_CAP {
                        get_sample.push((ks_idx as u8, k.to_vec()));
                    } else {
                        let j = get_rng.bound(get_seen) as usize;
                        if j < GET_SAMPLE_CAP {
                            get_sample[j] = (ks_idx as u8, k.to_vec());
                        }
                    }
                    if let Some(spec) = scan_spec
                        && ks_idx == spec.ks
                        && let Some(pre) = spec.extract(k)
                        && pre != last_prefix.as_slice()
                    {
                        last_prefix.clear();
                        last_prefix.extend_from_slice(pre);
                        scan_seen += 1;
                        if scan_sample.len() < SCAN_SAMPLE_CAP {
                            scan_sample.push((ks_idx as u8, pre.to_vec()));
                        } else {
                            let j = scan_rng.bound(scan_seen) as usize;
                            if j < SCAN_SAMPLE_CAP {
                                scan_sample[j] = (ks_idx as u8, pre.to_vec());
                            }
                        }
                    }
                }
            }
            println!(
                "space,{ks_idx},{},{},{}",
                keys - before.0,
                key_bytes - before.1,
                value_bytes - before.2
            );
        }
    }
    if let Some(mut out) = live {
        out.flush().unwrap();
    }
    metric("live_keys", keys);
    metric("live_key_bytes", key_bytes);
    metric("live_value_bytes", value_bytes);

    if do_reads {
        let mut shuffle_rng = SplitMix64(SAMPLE_SEED ^ 0x1234_5678_9abc_def0);
        shuffle_rng.shuffle(&mut get_sample);
        shuffle_rng.shuffle(&mut scan_sample);

        metric("get_sample_n", get_sample.len());
        metric("get_sample_hash", hash_sample(&get_sample));
        metric("scan_sample_n", scan_sample.len());
        metric("scan_sample_hash", hash_sample(&scan_sample));

        {
            let mut reader = engine.reader();
            let mut found_sum = 0u64;
            let mut vbytes_sum = 0u64;
            for (ks, key) in get_sample.iter().take(GET_CHECK_CAP) {
                if let Some(v) = reader.get(&spaces[usize::from(*ks)], key).unwrap() {
                    found_sum += 1;
                    vbytes_sum += v.len() as u64;
                }
            }
            metric("get_check_found", found_sum);
            metric("get_check_value_bytes", vbytes_sum);
        }

        if counted {
            count_reads(engine, spaces, &get_sample);
        }

        if timed && !get_sample.is_empty() {
            run_get_phase(engine, spaces, &get_sample, 1, "get_1t");
            if std::env::var_os("TESSERA_BENCH_REPLAY_SHORT_SCANS").is_none() {
                run_get_phase(engine, spaces, &get_sample, 4, "get_4t");
            }
        }

        if timed
            && std::env::var_os("TESSERA_BENCH_REPLAY_SHORT_SCANS").is_some()
            && !get_sample.is_empty()
        {
            run_scan_phase(engine, spaces, &get_sample, 1, "short_scan_1t", true);
        }

        if timed
            && !scan_sample.is_empty()
            && std::env::var_os("TESSERA_BENCH_REPLAY_SHORT_SCANS").is_none()
        {
            {
                let mut reader = engine.reader();
                let mut rec_sum = 0u64;
                let mut bytes_sum = 0u64;
                for (ks, pre) in scan_sample.iter().take(SCAN_CHECK_CAP) {
                    let mut scan = reader.prefix(&spaces[usize::from(*ks)], pre);
                    while let Some((k, v)) = scan.next().unwrap() {
                        rec_sum += 1;
                        bytes_sum += (k.len() + v.len()) as u64;
                    }
                }
                metric("scan_check_records", rec_sum);
                metric("scan_check_bytes", bytes_sum);
            }
            run_scan_phase(engine, spaces, &scan_sample, 1, "scan_1t", false);
            run_scan_phase(engine, spaces, &scan_sample, 4, "scan_4t", false);
        }

        if timed
            && std::env::var_os("TESSERA_BENCH_REPLAY_STEADY").is_some()
            && !get_sample.is_empty()
        {
            steady_reads(engine, spaces, &get_sample);
        }

        drop(get_sample);
        drop(scan_sample);
        drop(last_prefix);
        let stats = engine.stats();
        metric("post_read_used", stats.memory_used);
        metric("post_read_cache", stats.block_cache_bytes);
        metric("post_read_rss", rss().saturating_sub(base_rss));
        if let (Some(base_fp), Some(now_fp)) = (base_footprint, phys_footprint_bytes()) {
            metric("post_read_footprint", now_fp.saturating_sub(base_fp));
            metric("post_read_total_ram_bytes", now_fp.saturating_sub(base_fp));
        }
    }
}

/// One pass over the sample: blocks and decoded bytes per hit and per scan
/// of ten records, without a clock.
fn count_reads(engine: &Engine, spaces: &[tessera::Keyspace], sample: &[(u8, Vec<u8>)]) {
    println!("counted,kind,space,ops,records,record_bytes,blocks,values_loaded,decoded");
    for scan in [false, true] {
        let mut totals = vec![[0u64; 6]; spaces.len()];
        let mut reader = engine.reader();
        for (id, key) in sample.iter().take(COUNTED_READS) {
            let space = &spaces[usize::from(*id)];
            let before = reader.counters();
            let (mut records, mut bytes) = (0, 0);
            if scan {
                let mut range = reader.range(space, key.as_slice()..);
                while records < 10
                    && let Some((k, v)) = range.next().unwrap()
                {
                    records += 1;
                    bytes += (k.len() + v.len()) as u64;
                }
            } else {
                let value = reader.get(space, key).unwrap().expect("live key");
                records = 1;
                bytes = (key.len() + value.len()) as u64;
            }
            let after = reader.counters();
            let work = [
                1,
                records,
                bytes,
                after.blocks_loaded - before.blocks_loaded,
                after.values_loaded - before.values_loaded,
                after.decoded_bytes - before.decoded_bytes,
            ];
            for (total, n) in totals[usize::from(*id)].iter_mut().zip(work) {
                *total += n;
            }
        }
        let kind = if scan { "scan10" } else { "get" };
        for (id, t) in totals.iter().enumerate().filter(|(_, t)| t[0] > 0) {
            println!("counted,{kind},{id},{}", t.map(|n| n.to_string()).join(","));
        }
    }
}

/// The first key of a decoded run block.
fn first_key(block: &[u8]) -> &[u8] {
    let number = |at: usize| u32::from_le_bytes(block[at..at + 4].try_into().unwrap()) as usize;
    let ends = frames::parts(block);
    if block[0] & 16 != 0 {
        return &block[16..16 + number(5)];
    }
    // The first record shares nothing, so its lengths start with a zero.
    let lengths = &block[ends[0]..ends[1]];
    let mut len = usize::from(lengths[1] & 127);
    if block[0] & 4 != 0 {
        len = usize::from(lengths[1]);
    } else {
        for (i, &byte) in lengths[1..].iter().enumerate() {
            if i > 0 {
                len |= usize::from(byte & 127) << (7 * i);
            }
            if byte < 128 {
                break;
            }
        }
    }
    &block[ends[1]..ends[1] + len]
}

/// Splits sampled frames of the oldest stripe by keyspace and block part.
fn split_frames(engine: &Engine, spaces: &[tessera::Keyspace]) {
    let raw = diagnostics::bottom_raw(engine);
    let every = raw.div_ceil(SEGMENT_BYTES).max(1);
    let segments = diagnostics::bottom_segments(engine, every);
    for (id, segment) in segments.iter().enumerate() {
        let dict = &segment.dictionary;
        println!(
            "segment,{id},{},{:016x},{}",
            dict.len(),
            hash(0, dict),
            segment.blocks.len()
        );
    }
    if let Some(path) = std::env::var_os("TESSERA_BENCH_REPLAY_BLOCKS") {
        let mut out = BufWriter::new(std::fs::File::create(path).unwrap());
        for (id, segment) in segments.iter().enumerate() {
            for b in &segment.blocks {
                let records = u32::from_le_bytes(b[1..5].try_into().unwrap());
                let values = b.len() - frames::parts(b)[2];
                writeln!(out, "{id},{},{records},{values},{}", b[0], b.len()).unwrap();
            }
        }
        out.flush().unwrap();
    }
    let sampled: usize = segments.iter().flat_map(|s| &s.blocks).map(Vec::len).sum();
    let step = sampled.div_ceil(SPLIT_BYTES).max(1);
    metric("split_every_run", every);
    metric("split_every_frame", step);
    let mut reader = engine.reader();
    let owners: Vec<_> = segments
        .iter()
        .map(|segment| {
            (0..spaces.len())
                .find(|&id| {
                    let mut blocks = segment.blocks.iter().take(8);
                    blocks.all(|b| reader.get(&spaces[id], first_key(b)).unwrap().is_some())
                })
                .expect("a keyspace holding the run's keys")
        })
        .collect();
    println!(
        "frames,space,runs,dictionary,frames,split_frames,records,raw,stored,header_bytes,\
         huffman_repeated,huffman_fresh,sequence_tables_repeated,sequence_tables_fresh"
    );
    println!(
        "part,space,name,raw,literals,literal_bytes,near_copies,far_copies,near_copied,\
         far_copied,near_copy_bytes,far_copy_bytes,huffman_bytes,fse_bytes"
    );
    for id in 0..spaces.len() {
        let owned = || {
            let pairs = segments.iter().zip(&owners);
            pairs.filter(|&(_, &owner)| owner == id).map(|(s, _)| s)
        };
        let split = frames::split(owned(), step);
        println!(
            "frames,{id},{},{},{},{},{},{},{},{:.1},{},{},{},{}",
            owned().count(),
            owned().map(|s| s.dictionary.len()).max().unwrap_or(0),
            split.frames,
            split.split_frames,
            split.records,
            split.raw,
            split.stored,
            split.header_bits / 8.0,
            split.literal_sections[0],
            split.literal_sections[1],
            split.sequence_tables[0],
            split.sequence_tables[1],
        );
        for (name, [frames, records, raw, stored, after_4]) in
            frames::CLASSES.iter().zip(split.classes)
        {
            println!("class,{id},{name},{frames},{records},{raw},{stored},{after_4}");
        }
        for (name, p) in frames::PARTS.iter().zip(&split.parts) {
            println!(
                "part,{id},{name},{},{},{:.1},{},{},{},{},{:.1},{:.1},{:.1},{:.1}",
                p.raw,
                p.literals,
                p.literal_bits as f64 / 8.0,
                p.copies[0],
                p.copies[1],
                p.copied[0],
                p.copied[1],
                p.copy_bits[0] as f64 / 8.0,
                p.copy_bits[1] as f64 / 8.0,
                p.huffman_bits / 8.0,
                p.fse_bits / 8.0,
            );
        }
    }
}

/// Writes each keyspace's live records in key order as separate streams:
/// values, keys, front-coded keys, all lengths, and fixed-width values by
/// byte position.
fn dump(engine: &Engine, spaces: &[tessera::Keyspace], folder: &str) {
    use std::io::Write;
    fn length(out: &mut impl Write, mut n: usize) {
        while n >= 128 {
            out.write_all(&[n as u8 | 128]).unwrap();
            n >>= 7;
        }
        out.write_all(&[n as u8]).unwrap();
    }
    let mut reader = engine.reader();
    for (id, space) in spaces.iter().enumerate() {
        let create = |name: &str| {
            let path = std::path::Path::new(folder).join(format!("{id}.{name}"));
            std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(path).unwrap())
        };
        let mut keys = create("keys");
        let mut values = create("values");
        let mut key_lengths = create("key_lengths");
        let mut value_lengths = create("value_lengths");
        let mut shared = create("shared");
        let mut suffixes = create("suffixes");
        let mut fixed = Some(Vec::new());
        let mut width = None;
        let mut last = Vec::new();
        let mut scan = reader.prefix(space, b"");
        while let Some((k, v)) = scan.next().unwrap() {
            let common = last.iter().zip(k).take_while(|(a, b)| a == b).count();
            length(&mut shared, common);
            suffixes.write_all(&k[common..]).unwrap();
            length(&mut key_lengths, k.len());
            length(&mut value_lengths, v.len());
            keys.write_all(k).unwrap();
            values.write_all(v).unwrap();
            last.clear();
            last.extend_from_slice(k);
            if *width.get_or_insert(v.len()) != v.len() || !(2..=64).contains(&v.len()) {
                fixed = None;
            }
            if let Some(fixed) = &mut fixed {
                fixed.extend_from_slice(v);
            }
        }
        if let (Some(fixed), Some(width)) = (fixed, width) {
            let mut planes = create("planes");
            for at in 0..width {
                let plane: Vec<u8> = fixed.iter().skip(at).step_by(width).copied().collect();
                planes.write_all(&plane).unwrap();
            }
        }
    }
}
