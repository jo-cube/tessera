//! RocksDB replay of a version-1 operation log: the same arguments, key
//! selection and metric lines as the portable Tessera replay
//! (`tools/bench/replay/replay.rs`), with one writer, so the two engines can
//! be compared on stored and resident bytes and settled reads. See README.md.
use hdrhistogram::Histogram;
use std::ffi::{CString, c_char, c_void};
use std::io::{Cursor, Read};
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

type ScanVisit = extern "C" fn(*mut c_void, *const c_char, usize, *const c_char, usize);

unsafe extern "C" {
    fn tb_replay_open(
        path: *const c_char,
        names: *const *const c_char,
        n: usize,
        block: u64,
        dict: u64,
        block_cache: u64,
    ) -> *mut c_void;
    fn tb_replay_close(p: *mut c_void);
    fn tb_replay_write(
        p: *mut c_void,
        cf: usize,
        k: *const u8,
        kl: usize,
        v: *const u8,
        vl: usize,
        del: i32,
    );
    fn tb_replay_get(p: *mut c_void, cf: usize, k: *const u8, kl: usize) -> i32;
    fn tb_replay_get_mt(
        p: *mut c_void,
        rp: *mut c_void,
        cf: usize,
        k: *const u8,
        kl: usize,
        vlen_out: *mut usize,
    ) -> i32;
    fn tb_replay_scan_mt(
        p: *mut c_void,
        cf: usize,
        pre: *const u8,
        n: usize,
        count_out: *mut u64,
        bytes_out: *mut u64,
    );
    fn tb_replay_scan_all(p: *mut c_void, cf: usize, ctx: *mut c_void, visit: ScanVisit);
    fn tb_replay_cache_usage(p: *mut c_void) -> u64;
    fn tb_replay_drain(p: *mut c_void, full: i32);
    fn tb_replay_stats(p: *mut c_void, a: *mut u64);
    fn tb_reader() -> *mut c_void;
    fn tb_reader_free(r: *mut c_void);
}

const GET_SAMPLE_CAP: usize = 100_000;
const SCAN_SAMPLE_CAP: usize = 20_000;
const GET_CHECK_CAP: usize = 10_000;
const SCAN_CHECK_CAP: usize = 2_000;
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

fn metric(name: &str, value: impl std::fmt::Display) {
    println!("metric,{name},{value}");
}

fn number<const N: usize>(c: &mut Cursor<&[u8]>) -> [u8; N] {
    let mut b = [0; N];
    c.read_exact(&mut b).expect("truncated oplog");
    b
}

// The Tessera replay's key hash, so a scale selects the same key histories.
fn hash(ks: u8, key: &[u8]) -> u64 {
    key.iter().fold(0xcbf29ce484222325 ^ u64::from(ks), |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}

const STATS: [&str; 15] = [
    "sst_bytes",
    "memtable_bytes",
    "table_reader_bytes",
    "sst_files",
    "data_bytes",
    "index_bytes",
    "filter_bytes",
    "raw_key_bytes",
    "raw_value_bytes",
    "entries",
    "deletions",
    "uncompressed_data_bytes",
    "flush_bytes",
    "compaction_bytes",
    "rocksdb_files_at_level_0",
];

struct Db(*mut c_void);
unsafe impl Sync for Db {}
unsafe impl Send for Db {}

impl Db {
    fn stats(&self, prefix: &str, base: (u64, u64, u64), base_disk: u64) {
        let mut a = [0u64; 16];
        unsafe { tb_replay_stats(self.0, a.as_mut_ptr()) };
        for (name, value) in STATS.iter().zip(a) {
            metric(&format!("{prefix}{name}"), value);
        }
        let (rss, heap, footprint) = super::memory_now();
        let disk = super::disk_used().saturating_sub(base_disk);
        let cache_usage = unsafe { tb_replay_cache_usage(self.0) };
        let fp = footprint.saturating_sub(base.2);
        metric(&format!("{prefix}rss"), rss.saturating_sub(base.0));
        metric(&format!("{prefix}native_heap"), heap.saturating_sub(base.1));
        metric(&format!("{prefix}footprint"), fp);
        metric(&format!("{prefix}ram_disk_bytes"), disk);
        metric(&format!("{prefix}cache_usage_bytes"), cache_usage);
        metric(&format!("{prefix}total_ram_bytes"), fp + disk);
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        unsafe { tb_replay_close(self.0) }
    }
}

struct SampleCtx {
    ks: u8,
    live_keys: u64,
    live_key_bytes: u64,
    live_value_bytes: u64,
    get_rng: SplitMix64,
    get_seen: u64,
    get_sample: Vec<(u8, Vec<u8>)>,
    scan_spec: Option<ScanSpec>,
    scan_rng: SplitMix64,
    scan_seen: u64,
    scan_sample: Vec<(u8, Vec<u8>)>,
    last_prefix: Vec<u8>,
}

extern "C" fn sample_visit(
    ctx: *mut c_void,
    k: *const c_char,
    kl: usize,
    _v: *const c_char,
    vl: usize,
) {
    let c = unsafe { &mut *(ctx as *mut SampleCtx) };
    let key = unsafe { std::slice::from_raw_parts(k as *const u8, kl) };
    c.live_keys += 1;
    c.live_key_bytes += kl as u64;
    c.live_value_bytes += vl as u64;

    c.get_seen += 1;
    if c.get_sample.len() < GET_SAMPLE_CAP {
        c.get_sample.push((c.ks, key.to_vec()));
    } else {
        let j = c.get_rng.bound(c.get_seen) as usize;
        if j < GET_SAMPLE_CAP {
            c.get_sample[j] = (c.ks, key.to_vec());
        }
    }

    if let Some(spec) = c.scan_spec
        && usize::from(c.ks) == spec.ks
        && let Some(pre) = spec.extract(key)
        && pre != c.last_prefix.as_slice()
    {
        c.last_prefix.clear();
        c.last_prefix.extend_from_slice(pre);
        c.scan_seen += 1;
        if c.scan_sample.len() < SCAN_SAMPLE_CAP {
            c.scan_sample.push((c.ks, pre.to_vec()));
        } else {
            let j = c.scan_rng.bound(c.scan_seen) as usize;
            if j < SCAN_SAMPLE_CAP {
                c.scan_sample[j] = (c.ks, pre.to_vec());
            }
        }
    }
}

fn run_get_phase(db: &Db, sample: &[(u8, Vec<u8>)], threads: usize, label: &str) {
    let barrier = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    let results: Vec<(u64, Histogram<u64>)> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = &barrier;
            let stop = &stop;
            handles.push(scope.spawn(move || {
                let rp = unsafe { tb_reader() };
                let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
                let mut idx = (tid * sample.len()) / threads;
                let mut ops = 0u64;
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let (ks, ref key) = sample[idx];
                    let mut vlen = 0usize;
                    let t0 = Instant::now();
                    let found = unsafe {
                        tb_replay_get_mt(
                            db.0,
                            rp,
                            usize::from(ks),
                            key.as_ptr(),
                            key.len(),
                            &mut vlen,
                        )
                    };
                    let ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
                    assert_eq!(found, 1, "sampled live key missing in RocksDB");
                    std::hint::black_box(vlen);
                    hist.record(ns).unwrap();
                    ops += 1;
                    idx += 1;
                    if idx == sample.len() {
                        idx = 0;
                    }
                }
                unsafe { tb_reader_free(rp) };
                (ops, hist)
            }));
        }
        barrier.wait();
        let started = Instant::now();
        std::thread::sleep(READ_WINDOW);
        stop.store(true, Ordering::Relaxed);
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
        out
    });
    let _ = results;
}

fn run_scan_phase(db: &Db, sample: &[(u8, Vec<u8>)], threads: usize, label: &str) {
    let barrier = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for tid in 0..threads {
            let barrier = &barrier;
            let stop = &stop;
            handles.push(scope.spawn(move || {
                let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3).unwrap();
                let mut idx = (tid * sample.len()) / threads;
                let mut ops = 0u64;
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let (ks, ref pre) = sample[idx];
                    let (mut cnt, mut bytes) = (0u64, 0u64);
                    let t0 = Instant::now();
                    unsafe {
                        tb_replay_scan_mt(
                            db.0,
                            usize::from(ks),
                            pre.as_ptr(),
                            pre.len(),
                            &mut cnt,
                            &mut bytes,
                        )
                    };
                    let ns = t0.elapsed().as_nanos().clamp(1, 60_000_000_000) as u64;
                    assert!(cnt > 0, "sampled prefix returned 0 records in RocksDB");
                    std::hint::black_box((cnt, bytes));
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
        stop.store(true, Ordering::Relaxed);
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

fn run_reads(db: &Db, num_spaces: usize) {
    let scan_spec = ScanSpec::from_env();
    let mut ctx = SampleCtx {
        ks: 0,
        live_keys: 0,
        live_key_bytes: 0,
        live_value_bytes: 0,
        get_rng: SplitMix64(SAMPLE_SEED),
        get_seen: 0,
        get_sample: Vec::with_capacity(GET_SAMPLE_CAP),
        scan_spec,
        scan_rng: SplitMix64(SAMPLE_SEED ^ 0x5555_aaaa_5555_aaaa),
        scan_seen: 0,
        scan_sample: Vec::new(),
        last_prefix: Vec::new(),
    };
    for ks in 0..num_spaces {
        ctx.ks = ks as u8;
        ctx.last_prefix.clear();
        unsafe {
            tb_replay_scan_all(db.0, ks, (&mut ctx as *mut SampleCtx).cast(), sample_visit);
        }
    }
    metric("live_keys", ctx.live_keys);
    metric("live_key_bytes", ctx.live_key_bytes);
    metric("live_value_bytes", ctx.live_value_bytes);

    let mut shuffle_rng = SplitMix64(SAMPLE_SEED ^ 0x1234_5678_9abc_def0);
    shuffle_rng.shuffle(&mut ctx.get_sample);
    shuffle_rng.shuffle(&mut ctx.scan_sample);

    metric("get_sample_n", ctx.get_sample.len());
    metric("get_sample_hash", hash_sample(&ctx.get_sample));
    metric("scan_sample_n", ctx.scan_sample.len());
    metric("scan_sample_hash", hash_sample(&ctx.scan_sample));

    // Point-get verification / warmup pass.
    let rp = unsafe { tb_reader() };
    let mut found_sum = 0u64;
    let mut vbytes_sum = 0u64;
    for (ks, key) in ctx.get_sample.iter().take(GET_CHECK_CAP) {
        let mut vlen = 0usize;
        let found = unsafe {
            tb_replay_get_mt(
                db.0,
                rp,
                usize::from(*ks),
                key.as_ptr(),
                key.len(),
                &mut vlen,
            )
        };
        found_sum += u64::from(found != 0);
        vbytes_sum += vlen as u64;
    }
    unsafe { tb_reader_free(rp) };
    metric("get_check_found", found_sum);
    metric("get_check_value_bytes", vbytes_sum);

    if !ctx.get_sample.is_empty() {
        run_get_phase(db, &ctx.get_sample, 1, "get_1t");
        run_get_phase(db, &ctx.get_sample, 4, "get_4t");
    }

    if !ctx.scan_sample.is_empty() {
        let mut rec_sum = 0u64;
        let mut bytes_sum = 0u64;
        for (ks, pre) in ctx.scan_sample.iter().take(SCAN_CHECK_CAP) {
            let (mut cnt, mut bytes) = (0u64, 0u64);
            unsafe {
                tb_replay_scan_mt(
                    db.0,
                    usize::from(*ks),
                    pre.as_ptr(),
                    pre.len(),
                    &mut cnt,
                    &mut bytes,
                )
            };
            rec_sum += cnt;
            bytes_sum += bytes;
        }
        metric("scan_check_records", rec_sum);
        metric("scan_check_bytes", bytes_sum);

        run_scan_phase(db, &ctx.scan_sample, 1, "scan_1t");
        run_scan_phase(db, &ctx.scan_sample, 4, "scan_4t");
    }
}

/// `replay BYTES THREADS LIMIT SCALE ORACLE RULE NAMES...`: THREADS must be 1
/// and LIMIT 0; ORACLE and RULE are accepted for the shared command line.
pub fn run(args: &[String]) {
    let mut data = vec![0; args[0].parse().unwrap()];
    let mut input = std::io::stdin().lock();
    input.read_exact(&mut data).expect("truncated oplog");
    assert_eq!(input.read(&mut [0]).unwrap(), 0, "oplog grew");
    drop(input);
    assert_eq!(args[1], "1", "the RocksDB replay has one writer");
    assert_eq!(args[2], "0", "the RocksDB replay has no memory limit");
    let scale: u64 = args[3].parse().unwrap();
    assert!(scale > 0);
    let names: Vec<CString> = args[6..]
        .iter()
        .map(|n| CString::new(n.as_str()).unwrap())
        .collect();
    let env = |name: &str, default: u64| {
        std::env::var(name).map_or(default, |v| v.parse().expect("integer bytes"))
    };
    let block = env("TESSERA_BENCH_ROCKS_BLOCK", 16 << 10);
    let dict = env("TESSERA_BENCH_ROCKS_DICT", 64 << 10);
    let block_cache = env("TESSERA_BENCH_ROCKS_BLOCK_CACHE", 0);
    let dir = std::env::var("TESSERA_BENCH_REPLAY_DB").expect("TESSERA_BENCH_REPLAY_DB");
    assert!(!std::path::Path::new(&dir).exists(), "{dir} exists");
    metric("rocks_block_bytes", block);
    metric("rocks_dict_bytes", dict);
    metric("rocks_block_cache_bytes", block_cache);

    let mut c = Cursor::new(data.as_slice());
    assert_eq!(&number::<8>(&mut c), b"TSOPLOG1");
    let header = u32::from_le_bytes(number(&mut c)) as u64;
    c.set_position(12 + header);
    let base = super::memory_now();
    let base_disk = super::disk_used();
    let base_cpu = super::cpu();
    let pointers: Vec<_> = names.iter().map(|n| n.as_ptr()).collect();
    let path = CString::new(dir.as_str()).unwrap();
    let db = Db(unsafe {
        tb_replay_open(
            path.as_ptr(),
            pointers.as_ptr(),
            names.len(),
            block,
            dict,
            block_cache,
        )
    });
    let started = Instant::now();
    let (mut ops, mut writes, mut count) = (0u64, 0u64, 0u64);
    let mut next_sample = Duration::from_secs(1);
    println!("series,phase,seconds,ops,sst_bytes,memtable_bytes,rss");
    loop {
        let [kind, ks, flags] = number(&mut c);
        let k = u32::from_le_bytes(number(&mut c)) as usize;
        let v = u32::from_le_bytes(number(&mut c)) as usize;
        assert_eq!(flags & !1, 0, "unknown flags");
        if flags == 1 {
            number::<8>(&mut c);
        }
        let at = c.position() as usize;
        let end = at + k + v;
        assert!(end <= data.len(), "truncated record");
        c.set_position(end as u64);
        if kind == 0 {
            assert_eq!(u64::from_le_bytes(data[at..end].try_into().unwrap()), count);
            assert_eq!(end, data.len(), "trailing bytes");
            break;
        }
        assert!((1..=4).contains(&kind) && usize::from(ks) < names.len());
        count += 1;
        let (key, value) = (&data[at..at + k], &data[at + k..end]);
        if hash(ks, key) % scale != 0 {
            continue;
        }
        let cf = usize::from(ks);
        if kind == 3 || kind == 4 {
            unsafe { tb_replay_get(db.0, cf, key.as_ptr(), key.len()) };
        }
        if kind != 4 {
            unsafe {
                tb_replay_write(
                    db.0,
                    cf,
                    key.as_ptr(),
                    key.len(),
                    value.as_ptr(),
                    value.len(),
                    i32::from(kind == 2),
                )
            };
            writes += 1;
        }
        ops += 1;
        if ops % 1024 == 0 && started.elapsed() >= next_sample {
            next_sample += Duration::from_secs(1);
            let mut a = [0u64; 16];
            unsafe { tb_replay_stats(db.0, a.as_mut_ptr()) };
            println!(
                "series,0,{:.6},{ops},{},{},{}",
                started.elapsed().as_secs_f64(),
                a[0],
                a[1],
                super::memory_now().0.saturating_sub(base.0)
            );
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    metric("seconds", elapsed);
    metric("ops", ops);
    metric("writes", writes);
    metric("ops_s", ops as f64 / elapsed);
    unsafe { tb_replay_drain(db.0, 0) };
    let drained_s = started.elapsed().as_secs_f64();
    let drained_cpu = super::cpu();
    metric("drained_seconds", drained_s);
    metric("drained_ops_s", ops as f64 / drained_s);
    metric(
        "load_cpu_s",
        (drained_cpu.0 + drained_cpu.1) - (base_cpu.0 + base_cpu.1),
    );
    // The same quiet wait as the Tessera replay's settle; RocksDB does no
    // idle-time compaction, so it only lets background threads finish.
    std::thread::sleep(Duration::from_secs(7));
    db.stats("", base, base_disk);
    metric("stored", {
        let mut a = [0u64; 16];
        unsafe { tb_replay_stats(db.0, a.as_mut_ptr()) };
        a[0]
    });
    if std::env::var_os("TESSERA_BENCH_REPLAY_READS").is_some() {
        run_reads(&db, names.len());
        db.stats("post_read_", base, base_disk);
    }
    if std::env::var_os("TESSERA_BENCH_ROCKS_FULL").is_some() {
        unsafe { tb_replay_drain(db.0, 1) };
        db.stats("full_", base, base_disk);
    }
    metric("errors", 0);
}
