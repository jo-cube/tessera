//! macOS Tessera and RocksDB comparison. `tessera-bench all OUTDIR` isolates
//! each dataset and engine in a child process with a deadline and memory guard.
//! Results and oracle checks share deterministic inputs; see README.md.
mod data;
mod items;
#[cfg(rocksdb)]
mod replay;
mod scaling;
mod store;
mod zipf;
use data::*;
use hdrhistogram::Histogram;
use std::{
    collections::HashMap,
    fmt::Write as _,
    fs,
    hint::black_box,
    io::{BufRead, BufReader, Write},
    process::{Command, Stdio},
    sync::{
        Barrier, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use store::Store;
use tessera::diagnostics::EngineDiagnostics;

const MOUNT: &str = "/Volumes/tessbench";
/// Process RSS plus RAM-disk bytes beyond which a child aborts.
const LIMIT: u64 = 8 << 30;
const ENGINES: [&str; 3] = ["tessera", "r-small", "r-large"];
const MISS: u32 = u32::MAX;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("all") => all(&args[2], &Filter::parse(&args[3..])),
        #[cfg(rocksdb)]
        Some("replay") => replay::run(&args[2..]),
        Some("case") => case(
            args[2].chars().next().unwrap(),
            &args[3],
            &args[4],
            &args[5],
        ),
        _ => panic!("usage: bench all OUTDIR [--dataset A,B] [--engine E,..] [--case C,..]"),
    }
}

// ---- measurement ----

fn rss() -> u64 {
    unsafe { store::tb_rss() }
}

fn footprint() -> u64 {
    unsafe { store::tb_footprint() }
}

fn live_heap() -> u64 {
    unsafe { store::tb_live_heap() }
}

/// RSS, live native heap and physical footprint, in bytes.
#[cfg(rocksdb)]
fn memory_now() -> (u64, u64, u64) {
    (rss(), live_heap(), footprint())
}

#[derive(Clone, Copy)]
pub(crate) struct MemoryReference {
    rss: u64,
    heap: u64,
    footprint: u64,
    disk: u64,
}
impl MemoryReference {
    /// Capture with input/oracle allocated, before opening the engine.
    pub(crate) fn capture() -> Self {
        Self {
            rss: rss(),
            heap: live_heap(),
            footprint: footprint(),
            disk: disk_used(),
        }
    }
    fn emit(&self, out: &Out) {
        out.emit(
            "setup",
            "baseline_rss_mib",
            format!("{:.2}", self.rss as f64 / MIB as f64),
        );
        out.emit(
            "setup",
            "baseline_heap_mib",
            format!("{:.2}", self.heap as f64 / MIB as f64),
        );
        out.emit(
            "setup",
            "baseline_footprint_mib",
            format!("{:.2}", self.footprint as f64 / MIB as f64),
        );
    }
    /// Samples the ordinary drain and, if requested, the subsequent quiet state.
    fn report_end_state(
        &self,
        store: &Store,
        out: &Out,
        case: &str,
        live: usize,
        live_keys: usize,
    ) {
        self.report(store, out, case, live);
        let state = if matches!(store, Store::T(_, _))
            && std::env::var_os("TESSERA_BENCH_QUIET_MS").is_some()
        {
            "drained_frozen"
        } else {
            "drained"
        };
        out.emit(case, "stored_bytes_state", state);
        store.emit_stripes(case, || live_keys, out);
        let Some(engine) = store.engine() else {
            return;
        };
        let Some(delay) = sample_duration("TESSERA_BENCH_QUIET_MS") else {
            return;
        };
        let phase = format!("{case}_quiet");
        let (user, system) = cpu();
        let started = Instant::now();
        let before = engine.background_status();
        let (after, peak_heap) = wait_quiet(engine, delay, self.heap);
        let (end_user, end_system) = cpu();
        let work_cpu = end_user - user + end_system - system;
        out.emit(
            &phase,
            "wall_s",
            format!("{:.3}", started.elapsed().as_secs_f64()),
        );
        out.emit(&phase, "cpu_total_s", format!("{work_cpu:.6}"));
        out.emit(
            &phase,
            "compaction_input_bytes",
            after.input_bytes - before.input_bytes,
        );
        out.emit(
            &phase,
            "compaction_bytes",
            after.output_bytes - before.output_bytes,
        );
        out.emit(&phase, "stored_bytes", store.counters()[2]);
        out.emit(&phase, "stored_bytes_state", "quiet_settled");
        out.emit(&phase, "peak_heap_bytes", peak_heap);
        out.emit(
            &phase,
            "peak_heap_mib",
            format!("{:.2}", peak_heap as f64 / MIB as f64),
        );
        self.report(store, out, &phase, live);
        store.emit_stripes(&phase, || live_keys, out);
    }

    pub(crate) fn report(&self, store: &Store, out: &Out, case: &str, live: usize) {
        let disk = if store.engine().is_none() {
            disk_used().saturating_sub(self.disk)
        } else {
            0
        };
        let heap = live_heap().saturating_sub(self.heap) + disk;
        let ram = rss().saturating_sub(self.rss) + disk;
        let physical = footprint().saturating_sub(self.footprint) + disk;
        let relieved = unsafe { store::tb_relieve_allocator() }.then(footprint);
        out.emit(case, "engine_heap_bytes", heap);
        out.emit(
            case,
            "engine_heap_mib",
            format!("{:.2}", heap as f64 / MIB as f64),
        );
        out.emit(
            case,
            "engine_ram_mib",
            format!("{:.2}", ram as f64 / MIB as f64),
        );
        out.emit(
            case,
            "engine_footprint_mib",
            format!("{:.2}", physical as f64 / MIB as f64),
        );
        if let Some(relieved) = relieved {
            let physical = relieved.saturating_sub(self.footprint) + disk;
            out.emit(
                case,
                "engine_footprint_relieved_mib",
                format!("{:.2}", physical as f64 / MIB as f64),
            );
        }
        out.emit(
            case,
            "ram_disk_mib",
            format!("{:.2}", disk as f64 / MIB as f64),
        );
        out.emit(case, "live_mib", format!("{:.2}", live as f64 / MIB as f64));
        out.emit(
            case,
            "live_per_heap",
            format!("{:.2}", live as f64 / heap as f64),
        );
        out.emit(
            case,
            "live_per_rss",
            format!("{:.2}", live as f64 / ram as f64),
        );
        if let Some((reserve, used, limit)) = store.pool_stats() {
            out.emit(case, "pool_reserve_bytes", reserve);
            out.emit(case, "pool_in_use_bytes", used);
            out.emit(case, "pool_reserve_limit", limit);
        }
        if let Some(accounted) = store.accounted_run_bytes() {
            out.emit(case, "accounted_run_bytes", accounted);
            assert!(
                heap >= accounted,
                "live heap {heap} below run_bytes + held_bytes {accounted} after {case}"
            );
        }
    }
}

fn sample_duration(variable: &str) -> Option<Duration> {
    let millis = std::env::var(variable).ok()?.parse().expect("milliseconds");
    Some(Duration::from_millis(millis))
}

fn wait_quiet(
    engine: &tessera::Engine,
    delay: Duration,
    base_heap: u64,
) -> (tessera::diagnostics::BackgroundStatus, u64) {
    let started = Instant::now();
    let mut peak_heap = live_heap().saturating_sub(base_heap);
    loop {
        peak_heap = peak_heap.max(live_heap().saturating_sub(base_heap));
        let elapsed = started.elapsed();
        if elapsed >= delay {
            let status = engine.background_status();
            assert!(status.running && status.failures == 0, "{status:?}");
            if !status.busy && engine.engine_stats().frozen_tables == 0 {
                return (status, peak_heap);
            }
            assert!(elapsed < delay + Duration::from_secs(60));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn watch_memory() {
    thread::spawn(|| {
        loop {
            let used = rss() + disk_used();
            if used > LIMIT {
                eprintln!("ABORT: RSS + RAM disk {} MiB exceeds the limit", used >> 20);
                std::process::exit(79);
            }
            thread::sleep(Duration::from_millis(100));
        }
    });
}

fn disk_used() -> u64 {
    if !cfg!(rocksdb) {
        return 0;
    }
    let p = std::ffi::CString::new(MOUNT).unwrap();
    let mut s = std::mem::MaybeUninit::<libc::statfs>::uninit();
    assert_eq!(
        unsafe { libc::statfs(p.as_ptr(), s.as_mut_ptr()) },
        0,
        "RAM disk missing"
    );
    let s = unsafe { s.assume_init() };
    (s.f_blocks - s.f_bfree) * s.f_bsize as u64
}

fn cpu() -> (f64, f64) {
    let mut r = std::mem::MaybeUninit::<libc::rusage>::uninit();
    unsafe { libc::getrusage(libc::RUSAGE_SELF, r.as_mut_ptr()) };
    let r = unsafe { r.assume_init() };
    let s = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    (s(r.ru_utime), s(r.ru_stime))
}

fn hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 100_000_000_000, 3).unwrap()
}

fn rec(h: &mut Histogram<u64>, t: Instant) {
    h.saturating_record(t.elapsed().as_nanos() as u64)
}

pub(crate) fn trace_phase(name: &str) {
    if std::env::var_os("TESSERA_BENCH_TRACE_PHASES").is_some() {
        eprintln!("[phase] {name} pid={}", std::process::id());
    }
}

struct PhaseTiming {
    wall_ns: u64,
    write_call_ns: Option<u64>,
    drain_ns: Option<u64>,
    compaction_bytes: u64,
}

fn emit_busy_and_split(
    out: &Out,
    case: &str,
    timing: PhaseTiming,
    before: tessera::diagnostics::Maintenance,
    after: tessera::diagnostics::Maintenance,
) {
    let flush_wait_ns = after.flush_wait_ns - before.flush_wait_ns;
    let mem_wait_ns = after.memory_wait_ns - before.memory_wait_ns;
    let flush_busy_ns = after.flush_busy_ns - before.flush_busy_ns;
    let merge_busy_ns = after.merge_busy_ns - before.merge_busy_ns;
    let merge_thread_busy_ns = after.merge_thread_busy_ns - before.merge_thread_busy_ns;
    if let Some(write_ns) = timing.write_call_ns {
        let waited_ns = flush_wait_ns.saturating_add(mem_wait_ns);
        let writing_ns = write_ns.saturating_sub(waited_ns);
        let other_ns = timing.wall_ns.saturating_sub(write_ns);
        out.emit(
            case,
            "writer_write_s",
            format!("{:.6}", writing_ns as f64 / 1e9),
        );
        out.emit(
            case,
            "writer_other_s",
            format!("{:.6}", other_ns as f64 / 1e9),
        );
        out.emit(
            case,
            "memory_wait_s",
            format!("{:.6}", mem_wait_ns as f64 / 1e9),
        );
    }
    if let Some(drain_ns) = timing.drain_ns {
        out.emit(case, "drain_s", format!("{:.6}", drain_ns as f64 / 1e9));
    }
    out.emit(
        case,
        "flush_busy_s",
        format!("{:.6}", flush_busy_ns as f64 / 1e9),
    );
    let merge_busy_s = merge_busy_ns as f64 / 1e9;
    out.emit(case, "merge_busy_s", format!("{merge_busy_s:.6}"));
    out.emit(
        case,
        "merge_thread_busy_s",
        format!("{:.6}", merge_thread_busy_ns as f64 / 1e9),
    );
    let merge_mib_s = if merge_busy_s > 0.0 {
        (timing.compaction_bytes as f64 / MIB as f64) / merge_busy_s
    } else {
        0.0
    };
    out.emit(case, "merge_mib_s", format!("{merge_mib_s:.2}"));
}

struct Out {
    prefix: String,
}
impl Out {
    fn emit(&self, case: &str, metric: &str, value: impl std::fmt::Display) {
        println!("{},{case},{metric},{value}", self.prefix);
    }
    fn lat(&self, case: &str, h: &Histogram<u64>) {
        for (m, q) in [("p50_us", 0.5), ("p99_us", 0.99), ("p999_us", 0.999)] {
            self.emit(
                case,
                m,
                format!("{:.2}", h.value_at_quantile(q) as f64 / 1e3),
            );
        }
        self.emit(case, "max_us", format!("{:.1}", h.max() as f64 / 1e3));
    }
}

struct Span {
    t: Instant,
    cpu: (f64, f64),
}
impl Span {
    fn new() -> Self {
        Self {
            t: Instant::now(),
            cpu: cpu(),
        }
    }
    /// Emits wall time, rate and CPU; returns operations per second.
    fn finish(&self, out: &Out, case: &str, ops: usize, bytes: usize) -> f64 {
        let wall = self.t.elapsed().as_secs_f64();
        let (u, s) = cpu();
        out.emit(case, "wall_s", format!("{wall:.6}"));
        out.emit(case, "ops_s", format!("{:.0}", ops as f64 / wall));
        if bytes > 0 {
            out.emit(
                case,
                "mib_s",
                format!("{:.1}", bytes as f64 / MIB as f64 / wall),
            );
        }
        out.emit(case, "cpu_user_s", format!("{:.2}", u - self.cpu.0));
        out.emit(case, "cpu_sys_s", format!("{:.2}", s - self.cpu.1));
        out.emit(
            case,
            "cpu_total_s",
            format!("{:.3}", u - self.cpu.0 + s - self.cpu.1),
        );
        ops as f64 / wall
    }
}

// ---- orchestrator ----

const CASES: &str = "load,update,reads,scan,bulk";
const ALL_CASES: &str = "load,update,reads,scan,bulk,reader_scale,writer_scale,zipf,items,layers";

struct Filter {
    datasets: String,
    engines: String,
    cases: String,
}
impl Filter {
    fn parse(args: &[String]) -> Self {
        let mut f = Self {
            datasets: "A,B".into(),
            engines: "tessera".into(),
            cases: CASES.into(),
        };
        for pair in args.chunks(2) {
            let value = pair.get(1).cloned().expect("a filter needs a value");
            match pair[0].as_str() {
                "--dataset" => f.datasets = value,
                "--engine" => f.engines = value,
                "--case" => f.cases = value,
                other => panic!("unknown option {other}"),
            }
        }
        assert!(
            f.datasets.split(',').all(|d| ["A", "B", "C"].contains(&d)),
            "unknown dataset; datasets are A,B,C"
        );
        assert!(
            f.engines.split(',').all(|e| ENGINES.contains(&e)),
            "unknown engine"
        );
        assert!(
            cfg!(rocksdb) || f.engines == "tessera",
            "select RocksDB via run.sh"
        );
        assert!(
            !(wants(&f.cases, "layers") || wants(&f.cases, "writer_scale"))
                || wants(&f.engines, "tessera"),
            "layers and writer_scale require Tessera"
        );
        for c in f.cases.split(',') {
            assert!(
                wants(ALL_CASES, c),
                "unknown case {c}; cases are {ALL_CASES}"
            );
        }
        f
    }
}

fn wants(list: &str, item: &str) -> bool {
    list.split(',').any(|c| c == item)
}

fn all(outdir: &str, filter: &Filter) {
    let started = Instant::now();
    let exe = std::env::current_exe().unwrap();
    let mut csv = fs::File::create(format!("{outdir}/results.csv")).unwrap();
    writeln!(csv, "dataset,engine,case,metric,value").unwrap();
    let mut rows: Vec<[String; 5]> = Vec::new();
    let mut failed = false;
    let engines: Vec<_> = ENGINES
        .into_iter()
        .filter(|e| wants(&filter.engines, e))
        .collect();
    for ds in ["A", "B", "C"]
        .into_iter()
        .filter(|d| wants(&filter.datasets, d))
    {
        for &engine in &engines {
            // These cases have independent inputs and heap baselines.
            let first = ds == filter.datasets.split(',').next().unwrap();
            let regular = filter
                .cases
                .split(',')
                .filter(|c| !matches!(*c, "items" | "layers"))
                .collect::<Vec<_>>()
                .join(",");
            let items = first && wants(&filter.cases, "items");
            let layers = first && engine == "tessera" && wants(&filter.cases, "layers");
            for cases in [
                regular.as_str(),
                if items { "items" } else { "" },
                if layers { "layers" } else { "" },
            ] {
                if cases.is_empty() {
                    continue;
                }
                eprintln!(
                    "[{:>5.0}s] {ds} {engine} {cases}",
                    started.elapsed().as_secs_f64()
                );
                let mut child = Command::new(&exe)
                    .args(["case", ds, engine, outdir, cases])
                    .stdout(Stdio::piped())
                    .spawn()
                    .unwrap();
                let stdout = child.stdout.take().unwrap();
                let lines = thread::spawn(move || {
                    BufReader::new(stdout)
                        .lines()
                        .map(Result::unwrap)
                        .collect::<Vec<_>>()
                });
                let deadline = Instant::now() + Duration::from_secs(300);
                let status = loop {
                    if let Some(s) = child.try_wait().unwrap() {
                        break s.to_string();
                    }
                    if Instant::now() > deadline {
                        child.kill().unwrap();
                        child.wait().unwrap();
                        break "killed: timeout".into();
                    }
                    thread::sleep(Duration::from_millis(100));
                };
                let mut lines = lines.join().unwrap();
                if status != "exit status: 0" {
                    failed = true;
                    lines.push(format!(
                        "{ds},{engine},process,status,{}",
                        status.replace(',', ";")
                    ));
                }
                for l in lines {
                    writeln!(csv, "{l}").unwrap();
                    let f: Vec<&str> = l.splitn(5, ',').collect();
                    if f.len() != 5 {
                        continue;
                    }
                    rows.push(std::array::from_fn(|j| f[j].to_owned()));
                }
            }
        }
    }
    let total = started.elapsed().as_secs_f64();
    writeln!(csv, "all,all,run,wall_s,{total:.1}").unwrap();
    fs::write(
        format!("{outdir}/summary.md"),
        summary(&rows, total, &engines),
    )
    .unwrap();
    eprintln!("total {total:.1} s; results in {outdir}");
    assert!(!failed, "benchmark child failed; see {outdir}/results.csv");
}

fn summary(rows: &[[String; 5]], total: f64, engines: &[&str]) -> String {
    let mut s = String::from("# Benchmark");
    #[cfg(rocksdb)]
    let _ = write!(s, " with RocksDB {}", store::rocksdb_version());
    let _ = writeln!(s, "\n\nTotal runtime {total:.1} s.");
    for ds in ["A", "B", "C"] {
        let mut order = Vec::new();
        let mut cells = HashMap::new();
        for r in rows
            .iter()
            .filter(|r| r[0] == ds && !r[3].contains("footprint"))
        {
            let key = (r[2].clone(), r[3].clone());
            if !order.contains(&key) {
                order.push(key.clone());
            }
            cells.insert((key, r[1].clone()), r[4].clone());
        }
        if order.is_empty() {
            continue;
        }
        let _ = write!(
            s,
            "\n## Dataset {ds}\n\n| case | metric | {} |\n|---|---|{}\n",
            engines.join(" | "),
            "---|".repeat(engines.len())
        );
        for key in order {
            let v: Vec<&str> = engines
                .iter()
                .map(|e| {
                    cells
                        .get(&(key.clone(), e.to_string()))
                        .map_or("–", String::as_str)
                })
                .collect();
            let _ = writeln!(s, "| {} | {} | {} |", key.0, key.1, v.join(" | "));
        }
    }
    s
}

// ---- one dataset × engine ----

/// Read cases share the updated store.
fn case(ds: char, engine: &str, outdir: &str, cases: &str) {
    let on_updated = ["reads", "scan", "reader_scale", "zipf"]
        .iter()
        .any(|c| wants(cases, c));
    let update = on_updated || wants(cases, "update");
    let load = update || wants(cases, "load");
    let out = Out {
        prefix: format!("{ds},{engine}"),
    };
    watch_memory();
    if cases == "layers" {
        return read_layers(&out);
    }
    if cases == "items" {
        items::run(engine, &out);
        return;
    }
    let t = Instant::now();
    let mut data = generate(ds);
    let n = data.recs.len();
    let mut rng = Rng(0x62656e6368 ^ ds as u64);
    let mut perm: Vec<u32> = (0..n as u32).collect();
    rng.shuffle(&mut perm);
    out.emit("setup", "records", n);
    out.emit(
        "setup",
        "raw_mib",
        format!("{:.0}", data.raw as f64 / MIB as f64),
    );
    out.emit(
        "setup",
        "generate_s",
        format!("{:.6}", t.elapsed().as_secs_f64()),
    );
    let memory = MemoryReference::capture();
    memory.emit(&out);
    let dir = if engine == "tessera" {
        format!("{outdir}/{ds}-{engine}")
    } else {
        format!("{MOUNT}/{ds}-{engine}")
    };
    let raw = data.raw as u64;
    let open = |name: &str| {
        let path = format!("{dir}/{name}");
        fs::create_dir_all(&dir).unwrap();
        match engine {
            "tessera" => Store::tessera(),
            "r-small" => Store::rocks(&path, 128 << 20),
            _ => Store::rocks(&path, raw * 5 / 4),
        }
    };

    // 1. Shuffled load in 256-record batches, drained.
    if load {
        let store = open("db");
        if engine != "tessera" {
            copy_options(
                &format!("{dir}/db"),
                &format!("{outdir}/OPTIONS-{ds}-{engine}"),
            );
        }
        let load_stop = std::sync::Arc::new(AtomicBool::new(false));
        let sample_stop = std::sync::Arc::clone(&load_stop);
        let load_heap = thread::spawn(move || {
            let mut peak = live_heap();
            while !sample_stop.load(Ordering::Relaxed) {
                peak = peak.max(live_heap());
                thread::sleep(Duration::from_millis(10));
            }
            peak.max(live_heap())
        });
        let wait_before = store.maintenance();
        let span = Span::new();
        trace_phase("load");
        let mut b = store.batch();
        let mut writer = hist();
        let mut write_call_ns = 0u64;
        for chunk in perm.chunks(256) {
            for &i in chunk {
                b.push(data.recs[i as usize].key(), Some(data.value(i as usize)));
            }
            let started = Instant::now();
            store.write(&mut b);
            let elapsed = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            write_call_ns = write_call_ns.saturating_add(elapsed);
            writer.saturating_record(elapsed);
        }
        store.emit_memtables("load_before_drain", &out);
        let quiet_end = engine == "tessera" && std::env::var_os("TESSERA_BENCH_QUIET_MS").is_some();
        let drain_started = Instant::now();
        if quiet_end {
            store.drain_frozen();
        } else {
            store.drain();
        }
        let drain_ns = drain_started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        let load_wall_ns = span.t.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        span.finish(&out, "load", n, data.raw);
        load_stop.store(true, Ordering::Relaxed);
        out.emit(
            "load",
            "peak_heap_bytes",
            load_heap.join().unwrap().saturating_sub(memory.heap),
        );
        out.lat("load_writer", &writer);
        let c = store.counters();
        amplification(&out, "load", [0; 3], c);
        out.emit("load", "compaction_bytes", c[1]);
        if let Some(engine) = store.engine() {
            let m = tessera::diagnostics::maintenance(engine);
            let bg = engine.background_status();
            out.emit(
                "load",
                "flush_wait_s",
                format!("{:.6}", m.flush_wait_ns as f64 / 1e9),
            );
            if let Some(before) = wait_before {
                emit_busy_and_split(
                    &out,
                    "load",
                    PhaseTiming {
                        wall_ns: load_wall_ns,
                        write_call_ns: Some(write_call_ns),
                        drain_ns: Some(drain_ns),
                        compaction_bytes: c[1],
                    },
                    before,
                    m,
                );
            }
            out.emit(
                "load",
                "peak_waiting_rows",
                tessera::diagnostics::take_peak_waiting_rows(engine),
            );
            out.emit("load", "compactions", bg.compactions);
            out.emit(
                "load",
                "pending_folds",
                tessera::diagnostics::pending_folds(engine),
            );
        }
        memory.report_end_state(&store, &out, "load", data.live_bytes(), n);
        gate(&store, &data, &mut rng, &out, "load");

        if update {
            // 3. Update half the keys, then delete 2%, drained.
            let c0 = store.counters();
            let span = Span::new();
            trace_phase("update");
            let mut bytes = 0;
            writer.reset();
            for chunk in data.updates.chunks(256) {
                for &i in chunk {
                    let v = data.update(i as usize);
                    bytes += data.key_len + v.len();
                    b.push(data.recs[i as usize].key(), Some(v));
                }
                let started = Instant::now();
                store.write(&mut b);
                rec(&mut writer, started);
            }
            for chunk in data.deletes.chunks(256) {
                for &i in chunk {
                    b.push(data.recs[i as usize].key(), None);
                }
                let started = Instant::now();
                store.write(&mut b);
                rec(&mut writer, started);
            }
            store.emit_memtables("update_before_drain", &out);
            if quiet_end {
                store.drain_frozen();
            } else {
                store.drain();
            }
            let ops = data.updates.len() + data.deletes.len();
            span.finish(&out, "update", ops, bytes);
            out.lat("update_writer", &writer);
            amplification(&out, "update", c0, store.counters());
            for &i in &data.updates {
                data.state[i as usize] = UPDATED;
            }
            for &i in &data.deletes {
                data.state[i as usize] = DELETED;
            }
            let live_keys = data.state.iter().filter(|&&state| state != DELETED).count();
            memory.report_end_state(&store, &out, "update", data.live_bytes(), live_keys);
            gate(&store, &data, &mut rng, &out, "update");

            // 4–6. Reads, scans, scaling and zipf on the updated DB.
            if wants(cases, "reads") {
                reads(&store, &data, &mut rng, &out);
            }
            if wants(cases, "scan") {
                scans(&store, &data, &mut rng, &out);
            }
            if wants(cases, "reader_scale") {
                scaling::reader_scale(&store, &data, &mut rng, &out);
            }
            if wants(cases, "zipf") {
                scaling::zipf_workloads(&store, &data, &mut rng, &out);
            }
        }
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }

    if engine == "tessera" && wants(cases, "writer_scale") {
        data.state.fill(ORIGINAL);
        scaling::writer_scale(&data, &out);
    }

    // 2. Sorted bulk load in ~64 MiB batches into a fresh DB, drained.
    if engine != "r-large" && wants(cases, "bulk") {
        data.state.fill(ORIGINAL);
        let store = open("bulk");
        fs::create_dir_all(format!("{dir}/sst")).unwrap();
        let span = Span::new();
        trace_phase("bulk");
        let mut b = store.batch();
        let (mut bytes, mut files) = (0, 0);
        for i in 0..n {
            let v = data.value(i);
            bytes += data.key_len + v.len();
            b.push(data.recs[i].key(), Some(v));
            if bytes >= 64 * MIB || i + 1 == n {
                store.ingest(&mut b, &format!("{dir}/sst/{files}.sst"));
                (bytes, files) = (0, files + 1);
            }
        }
        store.drain();
        span.finish(&out, "bulk", n, data.raw);
        let c = store.counters();
        out.emit("bulk", "compaction_mib", c[1] >> 20);
        gate(&store, &data, &mut rng, &out, "bulk");
        drop(store);
        let _ = fs::remove_dir_all(&dir);
    }
}

fn copy_options(db: &str, to: &str) {
    let mut names: Vec<String> = fs::read_dir(db)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("OPTIONS-"))
        .collect();
    names.sort_by_key(|n| n[8..].parse::<u64>().unwrap_or(0));
    fs::copy(format!("{db}/{}", names.last().unwrap()), to).unwrap();
}

/// (flush + compaction bytes written) ÷ flush bytes, over one case.
fn amplification(out: &Out, case: &str, before: [u64; 3], after: [u64; 3]) {
    let (flush, compact) = (after[0] - before[0], after[1] - before[1]);
    out.emit(case, "flush_mib", flush >> 20);
    out.emit(case, "compaction_mib", compact >> 20);
    out.emit(
        case,
        "write_amp",
        format!("{:.2}", (flush + compact) as f64 / flush as f64),
    );
    out.emit(case, "stored_mib", after[2] >> 20);
    out.emit(case, "stored_bytes", after[2]);
}

/// Checks 20k sampled keys and 200 group scans against the oracle.
fn gate(store: &Store, data: &Data, rng: &mut Rng, out: &Out, case: &str) {
    let mut r = store.reader();
    let mut bad = 0;
    for _ in 0..20_000 {
        let i = rng.n(data.recs.len());
        bad += store.get(data.recs[i].key(), &mut r, |v| v != data.live(i)) as usize;
    }
    for _ in 0..200 {
        let (s, e) = data.groups[rng.n(data.groups.len())];
        let mut want = (s..e).filter_map(|i| data.live(i).map(|v| (data.recs[i].key(), v)));
        let mut ok = true;
        store.scan(&data.recs[s].key()[..8], &mut r, |k, v| {
            ok &= want.next().is_some_and(|(wk, wv)| k == wk && v == wv);
        });
        bad += (!ok || want.next().is_some()) as usize;
    }
    assert_eq!(bad, 0, "oracle mismatch in {case}");
    out.emit(case, "gate", "pass");
}

fn expect(data: &Data, i: u32) -> Option<usize> {
    (i != MISS)
        .then(|| data.live(i as usize).map(<[u8]>::len))
        .flatten()
}

/// 200k random live keys plus 20k misses, in random order.
fn read_keys(data: &Data, rng: &mut Rng) -> (Vec<KeyBuf>, Vec<u32>) {
    let mut v = Vec::with_capacity(220_000);
    while v.len() < 200_000 {
        let i = rng.n(data.recs.len());
        if data.state[i] != DELETED {
            v.push((data.recs[i].key_buf(), i as u32));
        }
    }
    for _ in 0..20_000 {
        v.push((data.miss(rng.n(data.recs.len())), MISS));
    }
    rng.shuffle(&mut v);
    v.into_iter().unzip()
}

fn timed_reads(
    store: &Store,
    queries: (&[KeyBuf], &[u32]),
    threads: usize,
    batch_size: usize,
    case: &str,
    out: &Out,
    op: impl Fn(&mut store::Reader<'_>, &[KeyBuf], &[u32], &mut Histogram<u64>) -> usize + Sync,
) {
    let (keys, want) = queries;
    let chunk = keys.len().div_ceil(threads);
    let ready = Barrier::new(threads);
    let start = OnceLock::new();
    let parts = thread::scope(|scope| {
        let handles: Vec<_> = keys
            .chunks(chunk)
            .zip(want.chunks(chunk))
            .map(|(keys, want)| {
                let (ready, start, op) = (&ready, &start, &op);
                scope.spawn(move || {
                    let mut reader = store.reader();
                    let mut h = hist();
                    let mut batches = keys.chunks(batch_size).zip(want.chunks(batch_size)).cycle();
                    let mut bad = 0;
                    let warm_until = Instant::now() + Duration::from_millis(150);
                    while Instant::now() < warm_until {
                        let (keys, want) = batches.next().unwrap();
                        bad += op(&mut reader, keys, want, &mut h);
                    }
                    h.reset();
                    ready.wait();
                    let span = start.get_or_init(|| {
                        trace_phase(case);
                        Span::new()
                    });
                    let until = span.t + Duration::from_millis(600);
                    let mut ops = 0;
                    while Instant::now() < until {
                        let (keys, want) = batches.next().unwrap();
                        bad += op(&mut reader, keys, want, &mut h);
                        ops += keys.len();
                    }
                    (h, ops, bad)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    let ops = parts.iter().map(|p| p.1).sum();
    assert!(ops > 0, "no reads in {case}");
    start.get().unwrap().finish(out, case, ops, 0);
    let mut h = hist();
    for (part, _, _) in &parts {
        h.add(part).unwrap();
    }
    out.lat(case, &h);
    check_reads(out, case, parts.iter().map(|p| p.2).sum());
}

fn check_reads(out: &Out, case: &str, bad: usize) {
    out.emit(case, "errors", bad);
    assert_eq!(bad, 0, "oracle mismatch in {case}");
}

fn reads(store: &Store, data: &Data, rng: &mut Rng, out: &Out) {
    let (keys, want) = read_keys(data, rng);
    // (a) one thread, get.
    let mut r = store.reader();
    let (mut h, mut bad) = (hist(), 0);
    let span = Span::new();
    for (k, &i) in keys.iter().zip(&want) {
        let t = Instant::now();
        let got = store.get(k.as_slice(), &mut r, |v| v.map(<[u8]>::len));
        rec(&mut h, t);
        bad += (got != expect(data, i)) as usize;
    }
    span.finish(out, "get_1t", keys.len(), 0);
    out.lat("get_1t", &h);
    check_reads(out, "get_1t", bad);
    // (b) four threads, get, the same keys split four ways.
    timed_reads(
        store,
        (&keys, &want),
        4,
        1,
        "get_4t",
        out,
        |r, keys, want, h| {
            let t = Instant::now();
            let got = store.get(keys[0].as_slice(), r, |v| v.map(<[u8]>::len));
            rec(h, t);
            usize::from(got != expect(data, want[0]))
        },
    );
    for (threads, case) in [(1, "mget_random"), (4, "mget_random_4t")] {
        timed_reads(
            store,
            (&keys, &want),
            threads,
            100,
            case,
            out,
            |r, keys, want, h| {
                let mut bad = 0;
                let t = Instant::now();
                store.multi_get(keys, false, r, |j, v| {
                    bad += usize::from(v.map(<[u8]>::len) != expect(data, want[j]));
                });
                rec(h, t);
                bad
            },
        );
    }
    // (d) multi_get, 100 adjacent keys per batch, sorted.
    assert!(
        data.recs.len() > 100,
        "reduce TESSERA_BENCH_SCALE for sorted reads"
    );
    let starts: Vec<usize> = (0..2000).map(|_| rng.n(data.recs.len() - 100)).collect();
    let sorted: Vec<KeyBuf> = starts
        .iter()
        .flat_map(|&s| (s..s + 100).map(|i| data.recs[i].key_buf()))
        .collect();
    let (mut h, mut bad) = (hist(), 0);
    let span = Span::new();
    for (ks, &s) in sorted.chunks(100).zip(&starts) {
        let t = Instant::now();
        store.multi_get(ks, true, &mut r, |j, v| {
            bad += (v.map(<[u8]>::len) != expect(data, (s + j) as u32)) as usize
        });
        rec(&mut h, t);
    }
    span.finish(out, "mget_sorted", sorted.len(), 0);
    out.lat("mget_sorted", &h);
    check_reads(out, "mget_sorted", bad);
}

fn scans(store: &Store, data: &Data, rng: &mut Rng, out: &Out) {
    assert!(
        !data.scan_groups.is_empty(),
        "reduce TESSERA_BENCH_SCALE for scans"
    );
    let picks: Vec<usize> = (0..20_000)
        .map(|_| data.scan_groups[rng.n(data.scan_groups.len())])
        .collect();
    let want: Vec<usize> = picks
        .iter()
        .map(|&g| {
            (data.groups[g].0..data.groups[g].1)
                .filter(|&i| data.state[i] != DELETED)
                .count()
        })
        .collect();
    let mut r = store.reader();
    let (mut h, mut bad, mut total) = (hist(), 0, 0);
    let span = Span::new();
    trace_phase("scan");
    for (&g, &w) in picks.iter().zip(&want) {
        let mut count = 0;
        let t = Instant::now();
        store.scan(&data.recs[data.groups[g].0].key()[..8], &mut r, |_, v| {
            black_box(v);
            count += 1;
        });
        rec(&mut h, t);
        bad += (count != w) as usize;
        total += count;
    }
    span.finish(out, "scan", picks.len(), 0);
    out.emit(
        "scan",
        "records_per_scan",
        format!("{:.1}", total as f64 / picks.len() as f64),
    );
    out.lat("scan", &h);
    check_reads(out, "scan", bad);
}

/// Keep earlier snapshots pinned so only the serving layer differs.
fn read_layers(out: &Out) {
    use tessera::{Engine, KeyspaceOptions, Options, PartitionKey, PrefixFilter};
    let mut opts = Options::default();
    opts.partition_key = PartitionKey::Prefix(4);
    opts.memtable_size = 32 << 20;
    let e = Engine::in_memory(opts).unwrap();
    let ks = e
        .keyspace_with(
            "probe",
            KeyspaceOptions::default().prefix_filter(PrefixFilter::Prefix(4)),
        )
        .unwrap();
    let start = Instant::now();
    let keys: Vec<Vec<[u8; 8]>> = (0..256u64)
        .map(|g| (0..200).map(|i| ((g << 32) + i).to_be_bytes()).collect())
        .collect();
    out.emit("layers", "generate_us", start.elapsed().as_micros());
    for group in keys.iter().rev() {
        for k in group.iter().rev() {
            ks.put(k, &[k[7]; 19]).unwrap();
        }
    }
    assert_eq!(e.engine_stats().waiting_files, 0);
    let active = e.snapshot();
    e.flush().unwrap();
    let waiting = e.snapshot();
    let n = e.engine_stats().waiting_files;
    out.emit("layers", "waiting_files", n);
    assert!(n > 0);
    while tessera::diagnostics::advance_folds(&e).unwrap() {}
    e.wait_for_compaction().unwrap();
    let packed = e.snapshot();
    assert_eq!(e.engine_stats().waiting_files, 0);
    for (label, snap) in [
        ("active", &active),
        ("waiting", &waiting),
        ("packed", &packed),
    ] {
        for op in ["point", "batch", "first", "prefix", "range"] {
            for threads in [1, 4] {
                let name = format!("layer_{label}_{op}_{threads}t");
                let ready = Barrier::new(threads);
                let start = OnceLock::new();
                let (total, end) = thread::scope(|scope| {
                    let mut workers = Vec::new();
                    for tid in 0..threads {
                        let (ready, start, ks, keys) = (&ready, &start, &ks, &keys);
                        workers.push(scope.spawn(move || {
                            let mut r = snap.reader();
                            let call = |r: &mut tessera::Reader<'_>, i: usize| {
                                let group = &keys[(i * 197 + tid * 11) % keys.len()];
                                match op {
                                    "point" => {
                                        let k = &group[(i * 7) % 200];
                                        assert_eq!(r.get(ks, k).unwrap().unwrap()[0], k[7]);
                                    }
                                    "batch" => {
                                        let m = r.multi_get(ks, &group[..100]).unwrap();
                                        assert_eq!(m[99].unwrap()[0], 99);
                                    }
                                    "first" => {
                                        assert_eq!(
                                            r.prefix(ks, &group[0][..4]).next().unwrap().unwrap().0,
                                            &group[0]
                                        );
                                    }
                                    _ => {
                                        let mut scan = if op == "prefix" {
                                            r.prefix(ks, &group[0][..4])
                                        } else {
                                            r.range(ks, group[0]..=group[199])
                                        };
                                        let mut n = 0;
                                        while let Some(row) = scan.next().unwrap() {
                                            black_box(row);
                                            n += 1;
                                        }
                                        assert_eq!(n, 200);
                                    }
                                }
                            };
                            for i in 0..256 {
                                call(&mut r, i);
                            }
                            ready.wait();
                            let until =
                                *start.get_or_init(Instant::now) + Duration::from_millis(175);
                            let mut n = 0;
                            while Instant::now() < until {
                                for i in n..n + 16 {
                                    call(&mut r, i);
                                }
                                n += 16;
                            }
                            (n, Instant::now())
                        }));
                    }
                    workers
                        .into_iter()
                        .map(|w| w.join().unwrap())
                        .reduce(|(n, t), (m, u)| (n + m, t.max(u)))
                        .unwrap()
                });
                assert!(total > 0, "no reads in {name}");
                out.emit(
                    &name,
                    "ops_s",
                    format!(
                        "{:.1}",
                        total as f64 / end.duration_since(*start.get().unwrap()).as_secs_f64()
                    ),
                );
            }
        }
    }
}

#[cfg(test)]
mod memory_tests {
    use super::*;

    #[test]
    fn live_heap_counts_and_releases_large_allocations() {
        // Well above the other harness tests' bounded scratch/noise.
        let before = live_heap();
        let allocation = vec![7u8; 32 * MIB];
        black_box(&allocation);
        let allocated = live_heap();
        assert!(allocated >= before + 24 * MIB as u64);
        drop(allocation);
        assert!(live_heap() + 16 * (MIB as u64) < allocated);
    }

    #[test]
    fn summaries_use_heap_and_rss_and_leave_footprint_in_csv_only() {
        let rows = [
            "engine_heap_mib",
            "engine_ram_mib",
            "engine_footprint_mib",
            "baseline_footprint_mib",
            "live_per_heap",
            "live_per_rss",
        ]
        .map(|metric| {
            [
                "A".into(),
                "tessera".into(),
                "update".into(),
                metric.into(),
                "1".into(),
            ]
        });
        let text = summary(&rows, 0.0, &ENGINES);
        assert!(
            text.contains("engine_heap_mib")
                && text.contains("live_per_heap")
                && text.contains("live_per_rss")
        );
        assert!(!text.contains("footprint"));
    }
}
