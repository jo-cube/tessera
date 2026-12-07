//! The record cache serves exactly what a read of the same runs without it
//! returns, through every kind of publication.

use super::*;
use crate::test_support::{Scratch, wait_until};
use std::sync::mpsc;
use std::thread;

fn cached() -> Options {
    Options {
        record_cache_size: 1 << 20,
        background_compaction: None,
        ..Options::default()
    }
}

fn records(engine: &Engine) -> &records::RecordCache {
    engine.core.records.as_ref().unwrap()
}

fn hits(engine: &Engine) -> u64 {
    records(engine).lookups().0
}

/// Reads `key` three times, so that the last read hits if the runs did not
/// change, and checks each read against a snapshot read, which never uses
/// the cache.
fn read(engine: &Engine, ks: &Keyspace, key: &[u8]) -> Option<Vec<u8>> {
    let expected = engine
        .snapshot()
        .reader()
        .get(ks, key)
        .unwrap()
        .map(<[u8]>::to_vec);
    let mut reader = engine.reader();
    for _ in 0..3 {
        assert_eq!(reader.get(ks, key).unwrap().map(<[u8]>::to_vec), expected);
        let keys = [key, &b"absent"[..], key];
        let found: Vec<_> = reader
            .multi_get(ks, &keys)
            .unwrap()
            .iter()
            .copied()
            .collect();
        assert_eq!(found, [expected.as_deref(), None, expected.as_deref()]);
    }
    expected
}

fn compact_all(engine: &Engine) {
    let options = CompactionPolicy {
        max_overlap: 1,
        ..CompactionPolicy::default()
    };
    let mut workspace = MergeWorkspace::new();
    while engine
        .core
        .compact(options, &mut workspace)
        .unwrap()
        .is_some()
    {}
}

#[test]
fn the_cache_is_off_by_default_and_capped_by_the_memory_limit() {
    assert!(
        Engine::in_memory(Options::default())
            .unwrap()
            .core
            .records
            .is_none()
    );
    let limited = Options {
        memory_limit: Some(16 << 20),
        record_cache_size: 64 << 20,
        ..Options::default()
    };
    assert_eq!(limited.record_cache_bytes(), Some(1 << 20));
    assert_eq!(cached().record_cache_bytes(), Some(1 << 20));
    let huge = Options {
        record_cache_size: usize::MAX,
        ..Options::default()
    };
    let error = Engine::in_memory(huge).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Config);
    assert!(error.to_string().contains("record_cache_size"), "{error}");
}

#[test]
fn no_value_is_served_after_a_flush_ingest_delete_or_compaction() {
    let engine = Engine::in_memory(cached()).unwrap();
    let ks = engine.ks();
    assert_eq!(read(&engine, &ks, b"k"), None);
    ks.put(b"k", b"flushed").unwrap();
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"flushed"[..]));
    engine.flush().unwrap();
    let before = hits(&engine);
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"flushed"[..]));
    assert!(hits(&engine) > before);
    let mut batch = WriteBatch::new();
    batch.put(&ks, b"k", b"ingested");
    engine.ingest_sorted(&batch).unwrap();
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"ingested"[..]));
    ks.delete(b"k").unwrap();
    engine.flush().unwrap();
    assert_eq!(read(&engine, &ks, b"k"), None);
    ks.put(b"k", b"compacted").unwrap();
    engine.flush().unwrap();
    for i in 0..8u32 {
        ks.put(&i.to_be_bytes(), b"filler").unwrap();
        engine.flush().unwrap();
    }
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"compacted"[..]));
    compact_all(&engine);
    // Compaction keeps the answer but builds a new directory: the first
    // read misses.
    let entry = records(&engine).entry(b"\0k").unwrap();
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"compacted"[..]));
    assert!(records(&engine).entry(b"\0k").unwrap().0 > entry.0);
}

/// A checkpoint flushes on its caller, and a reopened engine starts with an
/// empty cache.
#[test]
fn checkpoint_flushes_and_reopening_serve_the_new_runs() {
    let scratch = Scratch::new("record-cache-reopen");
    let engine = Engine::open(&scratch.0, cached()).unwrap();
    let ks = engine.ks();
    ks.put(b"k", b"first").unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"first"[..]));
    ks.put(b"k", b"second").unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"second"[..]));
    drop(ks);
    engine.close().unwrap();
    let engine = Engine::open(&scratch.0, cached()).unwrap();
    assert_eq!(records(&engine).lookups(), (0, 0));
    assert_eq!(
        read(&engine, &engine.ks(), b"k").as_deref(),
        Some(&b"second"[..])
    );
}

#[test]
fn a_recreated_keyspace_never_sees_the_dropped_ones_entries() {
    let engine = Engine::in_memory(cached()).unwrap();
    let old = engine.keyspace("a").unwrap();
    old.put(b"k", b"dropped").unwrap();
    engine.flush().unwrap();
    assert_eq!(read(&engine, &old, b"k").as_deref(), Some(&b"dropped"[..]));
    assert!(engine.drop_keyspace("a").unwrap());
    let new = engine.keyspace("a").unwrap();
    let mut reader = engine.reader();
    assert_eq!(
        reader.get(&old, b"k").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    drop(reader);
    assert_eq!(read(&engine, &new, b"k"), None);
    new.put(b"k", b"recreated").unwrap();
    engine.flush().unwrap();
    assert_eq!(
        read(&engine, &new, b"k").as_deref(),
        Some(&b"recreated"[..])
    );
}

impl Core {
    pub(super) fn run_before_record(&self) {
        let hook = self.before_record.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }
}

/// Pauses the next get that records a read, until released.
fn pause_before_record(engine: &Engine) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (reached, paused) = (mpsc::channel(), mpsc::channel());
    let (tx, rx) = (reached.0, Mutex::new(paused.1));
    *engine.core.before_record.lock().unwrap() = Some(Arc::new(move || {
        if tx.send(()).is_ok() {
            rx.lock().unwrap().recv().unwrap();
        }
    }));
    (reached.1, paused.0)
}

/// A get reads "old", then a flush publishes "new" before the get records
/// what it read. The late entry carries the old directory's generation, so
/// no read of the new runs is served from it.
#[test]
fn an_insert_that_raced_a_publication_is_never_served() {
    let engine = Engine::in_memory(cached()).unwrap();
    let ks = engine.ks();
    ks.put(b"k", b"old").unwrap();
    engine.flush().unwrap();
    // The first miss is remembered, so the racing get's read is admitted.
    assert_eq!(engine.reader().get(&ks, b"k").unwrap(), Some(&b"old"[..]));
    let (reached, release) = pause_before_record(&engine);
    thread::scope(|scope| {
        let racing = scope.spawn(|| engine.reader().get(&ks, b"k").unwrap().map(<[u8]>::to_vec));
        reached.recv().unwrap();
        *engine.core.before_record.lock().unwrap() = None;
        ks.put(b"k", b"new").unwrap();
        engine.flush().unwrap();
        release.send(()).unwrap();
        assert_eq!(racing.join().unwrap().as_deref(), Some(&b"old"[..]));
    });
    let (stale, value) = records(&engine).entry(b"\0k").unwrap();
    assert_eq!(value.as_deref(), Some(&b"old"[..]));
    let before = hits(&engine);
    assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"new"[..]));
    assert!(hits(&engine) > before);
    assert!(records(&engine).entry(b"\0k").unwrap().0 > stale);
}

/// A get that read an older directory records what it read after a reader
/// of the newer one did: the newer entry stays.
#[test]
fn a_lagging_reader_cannot_replace_a_newer_entry() {
    let engine = Engine::in_memory(cached()).unwrap();
    let ks = engine.ks();
    ks.put(b"k", b"old").unwrap();
    engine.flush().unwrap();
    let (reached, release) = pause_before_record(&engine);
    thread::scope(|scope| {
        let lagging = scope.spawn(|| engine.reader().get(&ks, b"k").unwrap().map(<[u8]>::to_vec));
        reached.recv().unwrap();
        *engine.core.before_record.lock().unwrap() = None;
        ks.put(b"k", b"new").unwrap();
        engine.flush().unwrap();
        assert_eq!(read(&engine, &ks, b"k").as_deref(), Some(&b"new"[..]));
        release.send(()).unwrap();
        assert_eq!(lagging.join().unwrap().as_deref(), Some(&b"old"[..]));
    });
    let before = hits(&engine);
    assert_eq!(engine.reader().get(&ks, b"k").unwrap(), Some(&b"new"[..]));
    assert_eq!(hits(&engine), before + 1);
}

/// The cache's charges are part of the memory usage, and a writer under
/// pressure evicts them before anything else.
#[test]
fn the_cache_is_charged_and_shed_under_memory_pressure() {
    let options = Options {
        memory_limit: Some(16 << 20),
        record_cache_size: 64 << 20,
        ..cached()
    };
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.ks();
    let value = vec![7; 1000];
    // Ingested, so that no flush is left to finish in the background.
    let mut batch = WriteBatch::new();
    for i in 0..2000u32 {
        batch.put(&ks, &i.to_be_bytes(), &value);
    }
    engine.ingest_sorted(&batch).unwrap();
    let (used, charged) = (engine.stats().memory_used, records(&engine).charged());
    let readers_before = engine.engine_stats().reader_bytes;
    let mut reader = engine.reader();
    for _ in 0..2 {
        for i in 0..2000u32 {
            assert_eq!(reader.get(&ks, &i.to_be_bytes()).unwrap(), Some(&value[..]));
        }
    }
    drop(reader);
    let full = records(&engine).charged();
    assert!(full > charged + (1 << 19) && full <= 1 << 20, "{full}");
    let readers_after = engine.engine_stats().reader_bytes;
    wait_until(|| {
        engine.stats().memory_used == used + full - charged + readers_after - readers_before
    });
    let mut i = 0u32;
    while records(&engine).charged() == full {
        ks.put(&(i + 10_000).to_be_bytes(), &value).unwrap();
        i += 1;
        assert!(i < 20_000, "no writer shed the cache");
    }
    assert!(
        engine.stats().memory_used > 8 << 20,
        "shed before the soft limit"
    );
}

/// Readers admit no record while the ledger already charges the whole
/// `memory_limit`: a cached record is optional memory, not one of the
/// documented overshoots.
#[test]
fn readers_cache_no_record_at_the_memory_limit() {
    let limit = 16 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        record_cache_size: 64 << 20,
        ..cached()
    })
    .unwrap();
    let ks = engine.ks();
    let value = vec![7; 1000];
    let mut batch = WriteBatch::new();
    for i in 0..2000u32 {
        batch.put(&ks, &i.to_be_bytes(), &value);
    }
    engine.ingest_sorted(&batch).unwrap();
    let ledger = engine.core.chunks.ledger();
    assert!(ledger.used() < limit);
    let _rest = ledger.charge(crate::ledger::Account::Runs, limit - ledger.used());
    let before = records(&engine).charged();
    let mut reader = engine.reader();
    for _ in 0..2 {
        for i in 0..2000u32 {
            assert_eq!(reader.get(&ks, &i.to_be_bytes()).unwrap(), Some(&value[..]));
        }
    }
    let after = records(&engine).charged();
    assert_eq!(
        after,
        before,
        "the cache took {} bytes of records with {} charged against a {limit} limit",
        after - before,
        ledger.used()
    );
}

/// Dropping a keyspace frees its cached records at once; other keyspaces
/// keep theirs.
#[test]
fn dropping_a_keyspace_frees_its_cached_records() {
    let engine = Engine::in_memory(cached()).unwrap();
    let doomed = engine.keyspace("doomed").unwrap();
    let kept = engine.keyspace("kept").unwrap();
    doomed.put(b"a", &[1; 512]).unwrap();
    kept.put(b"k", b"kept").unwrap();
    engine.flush().unwrap();
    read(&engine, &doomed, b"a");
    read(&engine, &kept, b"k");
    let both = records(&engine).charged();
    read(&engine, &kept, b"k");
    let kept_hits = hits(&engine);
    assert!(engine.drop_keyspace("doomed").unwrap());
    let left = records(&engine).charged();
    assert!(left < both, "{left} of {both} bytes stay cached");
    assert!(left > 0);
    // The dropped keyspace's entries are gone; the kept one still hits.
    engine.reader().get(&kept, b"k").unwrap();
    assert_eq!(hits(&engine), kept_hits + 1);
}

/// A compaction's publication does not wait for a get that is reading the
/// runs, and the get's reader, once idle, holds none of the replaced runs.
#[test]
fn publication_does_not_wait_for_a_reading_get() {
    let engine = Engine::in_memory(cached()).unwrap();
    let ks = engine.ks();
    for value in [&b"old"[..], b"new"] {
        ks.put(b"k", value).unwrap();
        engine.flush().unwrap();
    }
    // The first miss is remembered, so the paused get's read is admitted.
    let mut reader = engine.reader();
    assert_eq!(reader.get(&ks, b"k").unwrap(), Some(&b"new"[..]));
    let (reached, release) = pause_before_record(&engine);
    thread::scope(|scope| {
        let paused = scope.spawn(|| reader.get(&ks, b"k").unwrap().map(<[u8]>::to_vec));
        reached.recv().unwrap();
        *engine.core.before_record.lock().unwrap() = None;
        compact_all(&engine);
        release.send(()).unwrap();
        assert_eq!(paused.join().unwrap().as_deref(), Some(&b"new"[..]));
    });
    assert!(!reader.has_cached_dirs());
    assert_eq!(engine.engine_stats().retained_run_bytes, 0);
}
