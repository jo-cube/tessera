//! RocksDB replay of a version-1 operation log: the same arguments, key
//! selection and metric lines as the portable Tessera replay
//! (`tools/bench/replay/replay.rs`), with one writer, so the two engines can
//! be compared on stored and resident bytes. See README.md.
use std::ffi::{CString, c_char};
use std::io::{Cursor, Read};
use std::time::{Duration, Instant};

unsafe extern "C" {
    fn tb_replay_open(
        path: *const c_char,
        names: *const *const c_char,
        n: usize,
        block: u64,
        dict: u64,
    ) -> *mut std::ffi::c_void;
    fn tb_replay_close(p: *mut std::ffi::c_void);
    fn tb_replay_write(
        p: *mut std::ffi::c_void,
        cf: usize,
        k: *const u8,
        kl: usize,
        v: *const u8,
        vl: usize,
        del: i32,
    );
    fn tb_replay_get(p: *mut std::ffi::c_void, cf: usize, k: *const u8, kl: usize) -> i32;
    fn tb_replay_drain(p: *mut std::ffi::c_void, full: i32);
    fn tb_replay_stats(p: *mut std::ffi::c_void, a: *mut u64);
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
    "level0_files",
];

struct Db(*mut std::ffi::c_void);
impl Db {
    fn stats(&self, prefix: &str, base: (u64, u64, u64)) {
        let mut a = [0u64; 16];
        unsafe { tb_replay_stats(self.0, a.as_mut_ptr()) };
        for (name, value) in STATS.iter().zip(a) {
            metric(&format!("{prefix}{name}"), value);
        }
        let (rss, heap, footprint) = super::memory_now();
        metric(&format!("{prefix}rss"), rss.saturating_sub(base.0));
        metric(&format!("{prefix}native_heap"), heap.saturating_sub(base.1));
        metric(
            &format!("{prefix}footprint"),
            footprint.saturating_sub(base.2),
        );
    }
}
impl Drop for Db {
    fn drop(&mut self) {
        unsafe { tb_replay_close(self.0) }
    }
}

/// `replay RAW THREADS LIMIT SCALE ORACLE RULE NAMES...`: THREADS must be 1
/// and LIMIT 0; ORACLE and RULE are accepted for the shared command line.
pub fn run(args: &[String]) {
    let data = std::fs::read(&args[0]).unwrap();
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
    let dir = std::env::var("TESSERA_BENCH_REPLAY_DB").expect("TESSERA_BENCH_REPLAY_DB");
    assert!(!std::path::Path::new(&dir).exists(), "{dir} exists");
    metric("rocks_block_bytes", block);
    metric("rocks_dict_bytes", dict);

    let mut c = Cursor::new(data.as_slice());
    assert_eq!(&number::<8>(&mut c), b"TSOPLOG1");
    let header = u32::from_le_bytes(number(&mut c)) as u64;
    c.set_position(12 + header);
    let base = super::memory_now();
    let pointers: Vec<_> = names.iter().map(|n| n.as_ptr()).collect();
    let path = CString::new(dir.as_str()).unwrap();
    let db =
        Db(unsafe { tb_replay_open(path.as_ptr(), pointers.as_ptr(), names.len(), block, dict) });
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
    metric("drained_seconds", started.elapsed().as_secs_f64());
    // The same quiet wait as the Tessera replay's settle; RocksDB does no
    // idle-time compaction, so it only lets background threads finish.
    std::thread::sleep(Duration::from_secs(7));
    db.stats("", base);
    metric("stored", {
        let mut a = [0u64; 16];
        unsafe { tb_replay_stats(db.0, a.as_mut_ptr()) };
        a[0]
    });
    if std::env::var_os("TESSERA_BENCH_ROCKS_FULL").is_some() {
        unsafe { tb_replay_drain(db.0, 1) };
        db.stats("full_", base);
    }
    metric("errors", 0);
}
