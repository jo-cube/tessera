//! One interface over Tessera and the RocksDB adapter in native.cc.
#[cfg(rocksdb)]
use std::ffi::{CStr, CString, c_char, c_void};
use tessera::diagnostics::{EngineDiagnostics, ReaderDiagnostics};
use tessera::{Compression, Engine, Keyspace, Options, WriteBatch};

#[cfg(rocksdb)]
#[repr(C)]
struct Rec {
    key: *const u8,
    key_len: usize,
    value: *const u8,
    value_len: usize,
    del: u8,
}
#[cfg(rocksdb)]
type Visit = unsafe extern "C" fn(*mut c_void, usize, *const u8, usize);
#[cfg(rocksdb)]
type ScanVisit = unsafe extern "C" fn(*mut c_void, *const u8, usize, *const u8, usize);
#[cfg(rocksdb)]
unsafe extern "C" {
    fn tb_version() -> *const c_char;
    fn tb_open(path: *const c_char, cache: u64) -> *mut c_void;
    fn tb_close(p: *mut c_void);
    fn tb_write(p: *mut c_void, r: *const Rec, n: usize);
    fn tb_ingest(p: *mut c_void, _file: *const c_char, r: *const Rec, n: usize);
    fn tb_reader() -> *mut c_void;
    fn tb_reader_free(r: *mut c_void);
    fn tb_get(
        p: *mut c_void,
        r: *mut c_void,
        k: *const u8,
        kl: usize,
        v: *mut *const u8,
        vl: *mut usize,
    ) -> i32;
    fn tb_multi_get(
        p: *mut c_void,
        r: *mut c_void,
        keys: *const u8,
        kl: usize,
        n: usize,
        _sorted: i32,
        ctx: *mut c_void,
        f: Visit,
    );
    fn tb_scan(p: *mut c_void, pre: *const u8, n: usize, ctx: *mut c_void, f: ScanVisit);
    fn tb_drain(p: *mut c_void);
    fn tb_stats(p: *mut c_void, a: *mut u64);
}

unsafe extern "C" {
    pub fn tb_rss() -> u64;
    pub fn tb_footprint() -> u64;
    pub fn tb_relieve_allocator() -> bool;
    pub fn tb_live_heap() -> u64;
}

#[cfg(rocksdb)]
pub fn rocksdb_version() -> String {
    unsafe { CStr::from_ptr(tb_version()) }
        .to_string_lossy()
        .into_owned()
}

pub enum Store {
    T(Engine, Keyspace),
    #[cfg(rocksdb)]
    R(*mut c_void),
}
// The RocksDB DB object is thread-safe; readers are per thread.
#[cfg(rocksdb)]
unsafe impl Send for Store {}
#[cfg(rocksdb)]
unsafe impl Sync for Store {}

#[cfg(rocksdb)]
impl Drop for Store {
    fn drop(&mut self) {
        if let Self::R(p) = self {
            unsafe { tb_close(*p) }
        }
    }
}

/// A Tessera snapshot handle for lock-free reader scaling benchmarks.
pub struct Snapshot {
    snap: tessera::Snapshot,
    ks: Keyspace,
}

impl Snapshot {
    pub fn reader(&self) -> SnapReader<'_> {
        SnapReader {
            r: self.snap.reader(),
            ks: &self.ks,
        }
    }
}

pub struct SnapReader<'s> {
    r: tessera::Reader<'s>,
    ks: &'s Keyspace,
}

impl SnapReader<'_> {
    pub fn get<R>(&mut self, k: &[u8], f: impl FnOnce(Option<&[u8]>) -> R) -> R {
        f(self.r.get(self.ks, k).unwrap())
    }
    pub fn read_counters(&self) -> (u64, u64, u64) {
        let c = self.r.counters();
        (c.decoded_bytes, c.blocks_loaded, c.filter_probes)
    }
}

/// A per-thread reader: Tessera's pooled reader of the latest state, or a
/// RocksDB read context.
pub struct Reader<'s> {
    t: Option<tessera::Reader<'s>>,
    #[cfg(rocksdb)]
    r: *mut c_void,
    #[cfg(rocksdb)]
    keys: Vec<u8>,
}
impl Reader<'_> {
    pub fn read_counters(&self) -> (u64, u64, u64) {
        let c = self
            .t
            .as_ref()
            .map(ReaderDiagnostics::counters)
            .unwrap_or_default();
        (c.decoded_bytes, c.blocks_loaded, c.filter_probes)
    }
}
#[cfg(rocksdb)]
impl Drop for Reader<'_> {
    fn drop(&mut self) {
        unsafe { tb_reader_free(self.r) }
    }
}

/// Reusable write buffers: a Tessera batch or RocksDB record pointers.
/// RocksDB records borrow the input; its keys and values must remain at stable
/// addresses until the synchronous write/ingest returns.
pub struct Batch {
    t: WriteBatch,
    ks: Option<Keyspace>,
    #[cfg(rocksdb)]
    r: Vec<Rec>,
}
impl Batch {
    pub fn push(&mut self, key: &[u8], value: Option<&[u8]>) {
        if let Some(ks) = &self.ks {
            match value {
                Some(v) => self.t.put(ks, key, v),
                None => self.t.delete(ks, key),
            }
        } else {
            #[cfg(rocksdb)]
            {
                let v = value.unwrap_or(&[]);
                self.r.push(Rec {
                    key: key.as_ptr(),
                    key_len: key.len(),
                    value: v.as_ptr(),
                    value_len: v.len(),
                    del: value.is_none() as u8,
                });
            }
        }
    }
    fn clear(&mut self) {
        self.t.clear();
        #[cfg(rocksdb)]
        self.r.clear();
    }
}

fn memtable_metrics(phase: &str, out: &super::Out, stats: tessera::diagnostics::EngineStats) {
    out.emit(phase, "memtable_bytes", stats.memtable_bytes);
    out.emit(phase, "active_memtable_bytes", stats.active.charged);
    out.emit(
        phase,
        "frozen_memtable_bytes",
        stats.frozen.map_or(0, |m| m.charged),
    );
}

impl Store {
    /// Default options with the bench's `TESSERA_BENCH_*` overrides.
    pub fn tessera_options() -> Options {
        let mut options = Options::default();
        if let Ok(mib) = std::env::var("TESSERA_BENCH_MEMTABLE_MIB") {
            options.memtable_size = mib
                .parse::<usize>()
                .expect("integer memtable MiB")
                .checked_mul(1 << 20)
                .expect("memtable size fits usize");
        }
        if let Ok(threads) = std::env::var("TESSERA_BENCH_BACKGROUND_THREADS") {
            options.background_threads = threads.parse().expect("integer builder count");
        }
        if let Ok(mib) = std::env::var("TESSERA_BENCH_RECORD_CACHE_MIB") {
            options.record_cache_size = mib
                .parse::<usize>()
                .expect("integer record cache MiB")
                .checked_mul(1 << 20)
                .expect("record cache size fits usize");
        }
        if let Ok(mib) = std::env::var("TESSERA_BENCH_BLOCK_CACHE_MIB") {
            options.block_cache_size = mib
                .parse::<usize>()
                .expect("integer block cache MiB")
                .checked_mul(1 << 20)
                .expect("block cache size fits usize");
        }
        if let Ok(compression) = std::env::var("TESSERA_BENCH_COMPRESSION") {
            options.compression = match compression.as_str() {
                "zstd" => Compression::Zstd,
                "fast-decode" => Compression::ZstdFastDecode,
                "uncompressed" => Compression::Uncompressed,
                other => {
                    panic!("TESSERA_BENCH_COMPRESSION=zstd|fast-decode|uncompressed, not {other}")
                }
            };
        }
        options
    }
    pub fn tessera() -> Self {
        let options = Self::tessera_options();
        eprintln!(
            "Tessera: background_threads={}, compression={:?}, record_cache_size={}",
            options.background_threads, options.compression, options.record_cache_size
        );
        let engine = Engine::in_memory(options).unwrap();
        let ks = engine.keyspace("bench").unwrap();
        Self::T(engine, ks)
    }
    fn pair(&self) -> Option<(&Engine, &Keyspace)> {
        match self {
            Self::T(e, ks) => Some((e, ks)),
            #[cfg(rocksdb)]
            Self::R(_) => None,
        }
    }
    pub fn engine(&self) -> Option<&Engine> {
        self.pair().map(|(e, _)| e)
    }
    #[cfg(not(rocksdb))]
    pub fn rocks(_: &str, _: u64) -> Self {
        unreachable!("select RocksDB via run.sh")
    }
    #[cfg(rocksdb)]
    pub fn rocks(dir: &str, cache: u64) -> Self {
        let c = CString::new(dir).unwrap();
        Self::R(unsafe { tb_open(c.as_ptr(), cache) })
    }
    pub fn batch(&self) -> Batch {
        Batch {
            t: WriteBatch::new(),
            ks: self.pair().map(|(_, ks)| ks.clone()),
            #[cfg(rocksdb)]
            r: Vec::new(),
        }
    }
    pub fn reader(&self) -> Reader<'_> {
        Reader {
            t: self.engine().map(Engine::reader),
            #[cfg(rocksdb)]
            r: unsafe { tb_reader() },
            #[cfg(rocksdb)]
            keys: Vec::new(),
        }
    }
    pub fn snapshot(&self) -> Option<Snapshot> {
        self.pair().map(|(e, ks)| Snapshot {
            snap: e.snapshot(),
            ks: ks.clone(),
        })
    }
    pub fn maintenance(&self) -> Option<tessera::diagnostics::Maintenance> {
        self.engine().map(tessera::diagnostics::maintenance)
    }
    /// Writes and clears `b`.
    pub fn write(&self, b: &mut Batch) {
        match self {
            Self::T(e, _) => {
                e.write(&b.t).unwrap();
            }
            #[cfg(rocksdb)]
            Self::R(p) => unsafe { tb_write(*p, b.r.as_ptr(), b.r.len()) },
        }
        b.clear();
    }
    /// Writes and clears `b`, on Tessera through `Engine::write_each`.
    pub fn write_each(&self, b: &mut Batch) {
        match self {
            Self::T(e, _) => {
                e.write_each(&b.t).unwrap();
            }
            #[cfg(rocksdb)]
            Self::R(p) => unsafe { tb_write(*p, b.r.as_ptr(), b.r.len()) },
        }
        b.clear();
    }
    /// Ingests sorted unique records, through `file` for RocksDB. Tessera
    /// builds a large batch of ascending keys into runs directly.
    pub fn ingest(&self, b: &mut Batch, _file: &str) {
        match self {
            Self::T(e, _) => {
                e.write(&b.t).unwrap();
            }
            #[cfg(rocksdb)]
            Self::R(p) => {
                let f = CString::new(_file).unwrap();
                unsafe { tb_ingest(*p, f.as_ptr(), b.r.as_ptr(), b.r.len()) }
            }
        }
        b.clear();
    }
    pub fn get<R>(&self, k: &[u8], r: &mut Reader, f: impl FnOnce(Option<&[u8]>) -> R) -> R {
        match self {
            Self::T(_, ks) => f(r.t.as_mut().unwrap().get(ks, k).unwrap()),
            #[cfg(rocksdb)]
            Self::R(p) => {
                let (mut v, mut n) = (std::ptr::null(), 0);
                let found = unsafe { tb_get(*p, r.r, k.as_ptr(), k.len(), &mut v, &mut n) };
                f((found == 1).then(|| unsafe { std::slice::from_raw_parts(v, n) }))
            }
        }
    }
    pub fn multi_get<K: AsRef<[u8]>, F: FnMut(usize, Option<&[u8]>)>(
        &self,
        keys: &[K],
        _sorted: bool,
        r: &mut Reader,
        mut f: F,
    ) {
        match self {
            Self::T(_, ks) => {
                for (i, v) in
                    r.t.as_mut()
                        .unwrap()
                        .multi_get(ks, keys)
                        .unwrap()
                        .iter()
                        .enumerate()
                {
                    f(i, *v)
                }
            }
            #[cfg(rocksdb)]
            Self::R(p) => {
                unsafe extern "C" fn cb<F: FnMut(usize, Option<&[u8]>)>(
                    ctx: *mut c_void,
                    i: usize,
                    v: *const u8,
                    n: usize,
                ) {
                    let f = unsafe { &mut *(ctx as *mut F) };
                    f(
                        i,
                        (!v.is_null()).then(|| unsafe { std::slice::from_raw_parts(v, n) }),
                    )
                }
                let kl = keys.first().map_or(0, |k| k.as_ref().len());
                r.keys.clear();
                keys.iter()
                    .for_each(|k| r.keys.extend_from_slice(k.as_ref()));
                let ctx = &mut f as *mut F as *mut c_void;
                unsafe {
                    tb_multi_get(
                        *p,
                        r.r,
                        r.keys.as_ptr(),
                        kl,
                        keys.len(),
                        _sorted as i32,
                        ctx,
                        cb::<F>,
                    )
                }
            }
        }
    }
    pub fn scan<F: FnMut(&[u8], &[u8])>(&self, prefix: &[u8], r: &mut Reader, mut f: F) {
        match self {
            Self::T(_, ks) => {
                let mut scan = r.t.as_mut().unwrap().prefix(ks, prefix);
                while let Some((k, v)) = scan.next().unwrap() {
                    f(k, v)
                }
            }
            #[cfg(rocksdb)]
            Self::R(p) => {
                unsafe extern "C" fn cb<F: FnMut(&[u8], &[u8])>(
                    ctx: *mut c_void,
                    k: *const u8,
                    kl: usize,
                    v: *const u8,
                    vl: usize,
                ) {
                    let f = unsafe { &mut *(ctx as *mut F) };
                    unsafe {
                        f(
                            std::slice::from_raw_parts(k, kl),
                            std::slice::from_raw_parts(v, vl),
                        )
                    }
                }
                let ctx = &mut f as *mut F as *mut c_void;
                unsafe { tb_scan(*p, prefix.as_ptr(), prefix.len(), ctx, cb::<F>) }
            }
        }
    }
    /// Waits for frozen tables and ordinary compaction without rotating active.
    pub fn drain_frozen(&self) {
        let Some(e) = self.engine() else {
            self.drain();
            return;
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while e.engine_stats().frozen_tables != 0 {
            assert!(std::time::Instant::now() < deadline, "flush did not drain");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        e.wait_for_compaction().unwrap();
        let s = e.background_status();
        assert!(
            s.failures == 0 && s.panic.is_none(),
            "compaction failed: {s:?}"
        );
    }
    /// Flushes and waits until compaction is idle.
    pub fn drain(&self) {
        match self {
            Self::T(e, _) => {
                e.flush().unwrap();
                e.wait_for_compaction().unwrap();
                let s = e.background_status();
                assert!(
                    s.failures == 0 && s.panic.is_none(),
                    "compaction failed: {s:?}"
                );
            }
            #[cfg(rocksdb)]
            Self::R(p) => unsafe { tb_drain(*p) },
        }
    }
    pub fn emit_memtables(&self, phase: &str, out: &super::Out) {
        if std::env::var_os("TESSERA_BENCH_STRIPE_DIAG").is_some()
            && let Some(engine) = self.engine()
        {
            memtable_metrics(phase, out, engine.engine_stats());
        }
    }

    pub fn emit_stripes(&self, phase: &str, live_keys: impl FnOnce() -> usize, out: &super::Out) {
        if std::env::var_os("TESSERA_BENCH_STRIPE_DIAG").is_none() {
            return;
        }
        let live_keys = live_keys();
        if let Some(engine) = self.engine() {
            let stripes = tessera::diagnostics::stripes(engine);
            let stats = engine.engine_stats();
            let bottom = stripes.len().saturating_sub(1);
            let mut total_records = 0usize;
            let mut non_bottom_runs = 0usize;
            let mut non_bottom_records = 0usize;
            let mut non_bottom_stored = 0usize;
            for (idx, l) in stripes.iter().enumerate() {
                let stored = l.frames + l.dictionaries + l.index + l.footer;
                total_records += l.records;
                if idx < bottom {
                    non_bottom_runs += l.runs;
                    non_bottom_records += l.records;
                    non_bottom_stored += stored;
                }
                out.emit(phase, &format!("stripe_{idx}_runs"), l.runs);
                out.emit(phase, &format!("stripe_{idx}_records"), l.records);
                out.emit(phase, &format!("stripe_{idx}_raw_bytes"), l.raw);
                out.emit(phase, &format!("stripe_{idx}_frames_bytes"), l.frames);
                out.emit(phase, &format!("stripe_{idx}_dict_bytes"), l.dictionaries);
                out.emit(phase, &format!("stripe_{idx}_stored_bytes"), stored);
                out.emit(phase, &format!("stripe_{idx}_filter_bytes"), l.filters);
                out.emit(
                    phase,
                    &format!("stripe_{idx}_prefix_filter_bytes"),
                    l.prefix_filters,
                );
            }
            out.emit(phase, "bottom_stripe_index", bottom);
            out.emit(phase, "max_waiting_rows", stats.max_waiting_rows);
            out.emit(phase, "non_bottom_runs", non_bottom_runs);
            out.emit(phase, "non_bottom_records", non_bottom_records);
            out.emit(phase, "non_bottom_stored_bytes", non_bottom_stored);
            out.emit(
                phase,
                "non_bottom_has_data",
                usize::from(non_bottom_runs > 0),
            );
            out.emit(phase, "distinct_live_keys", live_keys);
            out.emit(phase, "total_stored_records", total_records);
            out.emit(
                phase,
                "obsolete_records",
                total_records.saturating_sub(live_keys),
            );
            let bg = engine.background_status();
            memtable_metrics(phase, out, stats);
            out.emit(phase, "flushes_total", stats.flushes);
            let (rotations, timing) = tessera::diagnostics::rotation_counts(engine);
            out.emit(phase, "rotations_total", rotations);
            out.emit(phase, "timed_rotations_total", timing);
            out.emit(phase, "compactions_total", bg.compactions);
        }
    }
    /// Stored runs plus held filters/segment metadata, after a drain.
    pub fn accounted_run_bytes(&self) -> Option<u64> {
        match self {
            Self::T(e, _) => {
                let s = e.engine_stats();
                Some((s.run_bytes + s.held_bytes) as u64)
            }
            #[cfg(rocksdb)]
            Self::R(_) => None,
        }
    }
    pub fn pool_stats(&self) -> Option<(usize, usize, usize)> {
        if let Some(e) = self.engine() {
            let s = e.engine_stats();
            Some((
                s.pool_reserve_bytes,
                s.pool_in_use_bytes,
                s.pool_reserve_limit,
            ))
        } else {
            None
        }
    }
    /// Flush bytes written, compaction bytes written, stored run/SST bytes.
    pub fn counters(&self) -> [u64; 3] {
        match self {
            Self::T(e, _) => {
                let s = e.engine_stats();
                let b = e.background_status();
                [s.flushed_bytes, b.output_bytes, s.run_bytes as u64]
            }
            #[cfg(rocksdb)]
            Self::R(p) => {
                let mut a = [0; 5];
                unsafe { tb_stats(*p, a.as_mut_ptr()) };
                [a[0], a[1], a[2]]
            }
        }
    }
}
