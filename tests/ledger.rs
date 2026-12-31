//! Compare admission charges with live Rust allocations at stable boundaries.
//! Free pool chunks are not charged (the limit sets a share aside for them),
//! so they are added to the charge. Workspace is a conservative estimate.
//! The allocator misses native Zstd allocations, and the ledger excludes
//! active reader buffers and unused tree map capacity. Large
//! values and a single builder keep these differences within [0.90, 1.15].

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::{self, Receiver, Sender};

#[allow(dead_code)]
#[path = "../src/test_support.rs"]
mod test_support;

use tessera::diagnostics::{self, EngineDiagnostics, EngineStats};
use tessera::{Engine, Options};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: pointers and layouts are forwarded unchanged to System. Counters
// allocate nothing and change only after successful allocations.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), SeqCst);
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), SeqCst);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), SeqCst);
        unsafe { System.dealloc(ptr, layout) };
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
        let next = unsafe { System.realloc(ptr, layout, bytes) };
        if !next.is_null() {
            if bytes >= layout.size() {
                LIVE.fetch_add(bytes - layout.size(), SeqCst);
            } else {
                LIVE.fetch_sub(layout.size() - bytes, SeqCst);
            }
        }
        next
    }
}
#[global_allocator]
static ALLOCATOR: Counting = Counting;

static ARMED: AtomicBool = AtomicBool::new(false);
static REACHED: Mutex<Option<Sender<(EngineStats, usize)>>> = Mutex::new(None);
static RELEASE: Mutex<Option<Receiver<()>>> = Mutex::new(None);

fn observe(reason: &str, stats: EngineStats) {
    if reason == "flush_after_build" && ARMED.swap(false, SeqCst) {
        let allocated = LIVE.load(SeqCst);
        REACHED
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send((stats, allocated))
            .unwrap();
        RELEASE.lock().unwrap().as_ref().unwrap().recv().unwrap();
    }
}

fn ratio(stage: &str, stats: EngineStats, allocated: usize, baseline: usize) {
    let allocated = allocated.checked_sub(baseline).unwrap();
    let held = stats.used + stats.pool_reserve_bytes;
    let ratio = held as f64 / allocated as f64;
    println!("ledger_ratio,{stage},{held},{allocated},{ratio:.6}");
    assert!(
        (0.90..=1.15).contains(&ratio),
        "{stage}: charged/allocated = {ratio:.6}"
    );
}

#[test]
fn ledger_charges_follow_allocations_through_flush_and_retirement() {
    // The binary owns just this test: the allocator counts all threads.
    let baseline = LIVE.load(SeqCst);
    let mut options = Options::default();
    options.memtable_size = 128 << 20;
    options.background_threads = 1;
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.keyspace("data").unwrap();
    let (reached_tx, reached_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    *REACHED.lock().unwrap() = Some(reached_tx);
    *RELEASE.lock().unwrap() = Some(release_rx);
    diagnostics::set_memory_observer(observe);
    for i in 0..16_384u32 {
        ks.put(&i.to_be_bytes(), &[b'a'; 4096]).unwrap();
    }
    ratio("writes", engine.engine_stats(), LIVE.load(SeqCst), baseline);
    ARMED.store(true, SeqCst);
    std::thread::scope(|scope| {
        let flush = scope.spawn(|| engine.flush().unwrap());
        // Encoder finished, output still unpublished and workspace admitted.
        // The channel is the checkpoint; elapsed time is never an oracle.
        let (stats, live) = reached_rx.recv().unwrap();
        release_tx.send(()).unwrap();
        flush.join().unwrap();
        ratio("mid_flush", stats, live, baseline);
    });
    engine.wait_for_compaction().unwrap();
    test_support::wait_until(|| engine.engine_stats().snapshot_bytes == 0);
    ratio(
        "settled",
        engine.engine_stats(),
        LIVE.load(SeqCst),
        baseline,
    );

    let snapshot = engine.snapshot();
    let another_snapshot = engine.snapshot();
    for i in 0..16_384u32 {
        ks.put(&i.to_be_bytes(), &[b'b'; 4096]).unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    test_support::wait_until(|| engine.engine_stats().retained_run_bytes > 0);
    let stats = engine.engine_stats();
    assert_eq!(
        stats.snapshot_bytes,
        stats.retained_run_bytes + stats.retained_held_bytes
    );
    ratio("snapshot", stats, LIVE.load(SeqCst), baseline);
    drop(snapshot);
    assert_eq!(
        engine.engine_stats().snapshot_bytes,
        stats.snapshot_bytes,
        "another snapshot shares the same backing charge"
    );
    drop(another_snapshot);
    test_support::wait_until(|| engine.engine_stats().snapshot_bytes == 0);
    // Each keyspace publishes distinct directory pages; the shared active
    // memtable still holds all their writes before this flush.
    for i in 0..256 {
        let space = engine.keyspace(&format!("page-{i}")).unwrap();
        space.put(b"key", &[b'p'; 4096]).unwrap();
    }
    ks.put(b"reader", &vec![b'r'; 512 << 10]).unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    test_support::wait_until(|| engine.engine_stats().snapshot_bytes == 0);
    assert!(engine.engine_stats().directory_bytes > 0);
    ratio(
        "directory_pages",
        engine.engine_stats(),
        LIVE.load(SeqCst),
        baseline,
    );
    std::thread::scope(|scope| {
        let (ready_tx, ready_rx) = mpsc::channel();
        let mut release = Vec::new();
        let mut readers = Vec::new();
        for _ in 0..8 {
            let (tx, rx) = mpsc::channel();
            release.push(tx);
            let ready = ready_tx.clone();
            let ks = &ks;
            readers.push(scope.spawn(move || {
                assert_eq!(ks.get(b"reader").unwrap().unwrap().len(), 512 << 10);
                ready.send(()).unwrap();
                rx.recv().unwrap();
            }));
        }
        for _ in 0..8 {
            ready_rx.recv().unwrap();
        }
        let stats = engine.engine_stats();
        let live = LIVE.load(SeqCst);
        for tx in release {
            tx.send(()).unwrap();
        }
        for reader in readers {
            reader.join().unwrap();
        }
        assert!(stats.reader_bytes >= 8 * (512 << 10));
        ratio("reader_threads", stats, live, baseline);
    });
    assert_eq!(engine.engine_stats().reader_bytes, 0);
    drop(ks);
    engine.close().unwrap();
    *REACHED.lock().unwrap() = None;
    *RELEASE.lock().unwrap() = None;
}
