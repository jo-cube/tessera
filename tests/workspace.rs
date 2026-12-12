//! A compaction's charged build workspace against the Rust heap its build
//! allocates beyond its output, when an input holds a record far larger than
//! a block. Native Zstandard contexts are charged but not counted here.
//!
//! The counting allocator sees every thread, so this binary holds one test.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use tessera::diagnostics::{self, EngineDiagnostics};
use tessera::{Engine, Options};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
/// The largest build workspace charged while a compaction's workspace is held.
fn grew(bytes: usize) {
    let live = LIVE.fetch_add(bytes, SeqCst) + bytes;
    PEAK.fetch_max(live, SeqCst);
}

// SAFETY: pointers and layouts are forwarded unchanged to System. Counters
// allocate nothing and change only after successful allocations.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            grew(layout.size());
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
                grew(bytes - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - bytes, SeqCst);
            }
        }
        next
    }
}
#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// `len` bytes that Zstandard compresses well or, if `random`, not at all.
fn huge_value(len: usize, random: bool) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    };
    if random {
        (0..len).map(|_| next()).collect()
    } else {
        let words: Vec<u8> = (0..64).map(|_| b'a' + next() % 26).collect();
        (0..len)
            .map(|i| words[(i * 7 + i / 64) % words.len()])
            .collect()
    }
}

/// What a level-0 compaction of eight flushes, one of them holding a
/// `len`-byte record, allocates beyond its output at its peak, and the most
/// build workspace charged meanwhile.
fn merge_with_huge_record(len: usize, random: bool) -> (usize, usize) {
    let mut options = Options::default();
    options.background_threads = 1;
    options.memtable_size = 2 * len;
    // Keeps the parallel workspace allowance below what the merge needs.
    options.memory_limit = Some(256 << 20);
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.keyspace("data").unwrap();
    let hold = diagnostics::hold_compaction(&engine);
    for flush in 0..8u32 {
        for i in 0..2_000u32 {
            let key = format!("key{i:05}-{flush}");
            ks.put(key.as_bytes(), &[b'v'; 100]).unwrap();
        }
        if flush == 3 {
            ks.put(b"key01000-huge", &huge_value(len, random)).unwrap();
        }
        engine.flush().unwrap();
    }
    let before = LIVE.load(SeqCst);
    PEAK.store(before, SeqCst);
    diagnostics::take_peak_build_workspace(&engine);
    drop(hold);
    engine.wait_for_compaction().unwrap();
    let charged = diagnostics::take_peak_build_workspace(&engine);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    // Output written before the peak is at most all of it.
    let output = engine.engine_stats().run_bytes;
    let allocated = PEAK.load(SeqCst) - before - output;
    drop(ks);
    engine.close().unwrap();
    (allocated, charged)
}

#[test]
fn oversized_record_workspace_charge_follows_its_peak_allocation() {
    let len = 24 << 20;
    for random in [false, true] {
        let (allocated, charged) = merge_with_huge_record(len, random);
        let ratio = charged as f64 / allocated as f64;
        println!("workspace_ratio,random={random},{charged},{allocated},{ratio:.3}");
        assert!(
            (1.0..=1.5).contains(&ratio),
            "random={random}: charged {charged} for {allocated} allocated ({ratio:.3})"
        );
    }
}
