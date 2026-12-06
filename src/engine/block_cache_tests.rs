//! The block cache shares decoded blocks between threads and snapshots, is
//! charged to memory usage and shed by writers that need memory, and changes
//! nothing when off.

use super::*;
use crate::ledger::Account;
use crate::test_support::wait_until;
use std::thread;

/// At most 1 MiB, so that the cache has one shard on every machine.
fn cached(bytes: usize) -> Options {
    Options {
        block_cache_size: bytes,
        background_compaction: None,
        ..Options::default()
    }
}

fn blocks(engine: &Engine) -> &BlockCache {
    engine.core.blocks.as_deref().unwrap()
}

fn cache_charge(engine: &Engine) -> usize {
    engine.core.chunks.ledger().held(Account::Cache)
}

/// About 200 bytes that compress to roughly two thirds.
fn value(i: u32) -> Vec<u8> {
    (0..200u64)
        .map(|j| ((u64::from(i) * 31 + j).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 59) as u8)
        .collect()
}

/// Ingests `count` keys straight into runs, so that no flush is left to
/// finish in the background.
fn load(engine: &Engine, ks: &Keyspace, count: u32) {
    let mut batch = WriteBatch::new();
    for i in 0..count {
        batch.put(ks, &i.to_be_bytes(), &value(i));
    }
    engine.ingest_sorted(&batch).unwrap();
}

/// Reads every key with two readers in turn, so that each block's second
/// request admits it.
fn read_twice(engine: &Engine, ks: &Keyspace, count: u32) {
    let (mut first, mut second) = (engine.reader(), engine.reader());
    for i in 0..count {
        for reader in [&mut first, &mut second] {
            let found = reader.get(ks, &i.to_be_bytes()).unwrap();
            assert_eq!(found, Some(&value(i)[..]));
        }
    }
}

/// The value `read` finds on a new thread, and the blocks it decompressed.
fn on_new_thread<'e>(read: impl FnOnce() -> Reader<'e> + Send, key: u32, ks: &Keyspace) -> u64 {
    thread::scope(|scope| {
        scope
            .spawn(|| {
                let mut reader = read();
                let found = reader.get(ks, &key.to_be_bytes()).unwrap();
                assert_eq!(found, Some(&value(key)[..]));
                reader.counters().blocks_loaded
            })
            .join()
            .unwrap()
    })
}

#[test]
fn a_block_decoded_on_one_thread_is_a_hit_on_another() {
    let engine = Engine::in_memory(cached(1 << 20)).unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 2000);
    // The first request is remembered; the second admits the block.
    assert_eq!(on_new_thread(|| engine.reader(), 0, &ks), 1);
    assert_eq!(on_new_thread(|| engine.reader(), 0, &ks), 1);
    // Neighbours in the same block decompress nothing on other threads,
    // through the latest state or a snapshot.
    assert_eq!(on_new_thread(|| engine.reader(), 1, &ks), 0);
    let snapshot = engine.snapshot();
    assert_eq!(on_new_thread(|| snapshot.reader(), 2, &ks), 0);
    let stats = engine.stats();
    assert_eq!((stats.block_cache_hits, stats.block_cache_misses), (2, 2));
    assert_eq!(stats.block_cache_bytes, cache_charge(&engine));
    assert!(stats.block_cache_bytes > 0);
}

#[test]
fn the_charge_follows_what_the_cache_holds() {
    let capacity = 1 << 20;
    let engine = Engine::in_memory(cached(capacity)).unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 20_000);
    let used = engine.stats().memory_used;
    let readers = engine.engine_stats().reader_bytes;
    read_twice(&engine, &ks, 20_000);
    let held = blocks(&engine).held_blocks();
    let charged = engine.stats().block_cache_bytes;
    assert_eq!(charged, cache_charge(&engine));
    assert!(held > capacity / 2, "{held}");
    // Overheads and the charge's steps stay within a sixteenth.
    assert!(
        charged >= held && charged <= capacity + capacity / 16,
        "{charged} for {held}"
    );
    let readers = engine.engine_stats().reader_bytes - readers;
    wait_until(|| engine.stats().memory_used == used + charged + readers);
}

#[test]
fn shedding_takes_from_both_caches_in_proportion() {
    let engine = Engine::in_memory(Options {
        record_cache_size: 1 << 20,
        ..cached(1 << 20)
    })
    .unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 20_000);
    read_twice(&engine, &ks, 20_000);
    let records = engine.core.records.as_ref().unwrap();
    let (r0, b0) = (records.charged(), blocks(&engine).stats().bytes);
    assert!(r0 > 1 << 19 && b0 > 1 << 19, "{r0} {b0}");
    assert_eq!(r0 + b0, cache_charge(&engine));
    let total = r0 + b0;
    let freed = engine.core.shed_caches(total, total / 2);
    let (r1, b1) = (records.charged(), blocks(&engine).stats().bytes);
    assert_eq!(freed, total - r1 - b1);
    // Each gives up about half of what it holds.
    for (before, after) in [(r0, r1), (b0, b1)] {
        let shed = before - after;
        assert!(
            shed > before / 3 && shed < before * 2 / 3,
            "{shed} of {before}"
        );
    }
    engine.core.shed_caches(usize::MAX / 2, 0);
    assert_eq!(cache_charge(&engine), 0);
    assert_eq!(blocks(&engine).held_blocks(), 0);
}

/// A writer under pressure evicts cached blocks before anything else.
#[test]
fn writers_under_memory_pressure_shed_the_cache() {
    let options = Options {
        memory_limit: Some(16 << 20),
        ..cached(64 << 20)
    };
    assert_eq!(options.block_cache_bytes(), Some(1 << 20));
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 20_000);
    read_twice(&engine, &ks, 20_000);
    let full = engine.stats().block_cache_bytes;
    assert!(full > 1 << 19, "{full}");
    let mut i = 0u32;
    // The usage before the put that shed: a flush may free memory after it.
    let mut used = 0;
    while engine.stats().block_cache_bytes == full {
        used = engine.stats().memory_used;
        ks.put(&(i + 100_000).to_be_bytes(), &value(i)).unwrap();
        i += 1;
        assert!(i < 200_000, "no writer shed the cache");
    }
    assert!(used > 8 << 20, "shed before the soft limit at {used}");
}

/// Readers admit no block while the ledger already charges the whole
/// `memory_limit`: a cached block is optional memory, not one of the
/// documented overshoots.
#[test]
fn readers_cache_no_block_at_the_memory_limit() {
    let limit = 16 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        ..cached(64 << 20)
    })
    .unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 20_000);
    let ledger = engine.core.chunks.ledger();
    assert!(ledger.used() < limit);
    let _rest = ledger.charge(Account::Runs, limit - ledger.used());
    read_twice(&engine, &ks, 20_000);
    let held = blocks(&engine).held_blocks();
    assert_eq!(
        held,
        0,
        "the cache took {held} bytes of blocks with {} charged against a {limit} limit",
        ledger.used()
    );
}

#[test]
fn with_the_cache_off_every_thread_decodes_and_nothing_is_charged() {
    let engine = Engine::in_memory(cached(0)).unwrap();
    assert!(engine.core.blocks.is_none());
    let ks = engine.ks();
    load(&engine, &ks, 2000);
    for key in [0, 0, 1] {
        assert_eq!(on_new_thread(|| engine.reader(), key, &ks), 1);
    }
    let snapshot = engine.snapshot();
    assert_eq!(on_new_thread(|| snapshot.reader(), 2, &ks), 1);
    let stats = engine.stats();
    assert_eq!(
        (
            stats.block_cache_hits,
            stats.block_cache_misses,
            stats.block_cache_bytes
        ),
        (0, 0, 0)
    );
    assert_eq!(cache_charge(&engine), 0);
}

#[test]
fn the_option_is_validated() {
    let huge = Options {
        block_cache_size: usize::MAX,
        ..Options::default()
    };
    let error = Engine::in_memory(huge).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Config);
    assert!(error.to_string().contains("block_cache_size"), "{error}");
}

#[test]
fn retired_blocks_wait_for_the_last_snapshot_then_leave_on_cache_activity() {
    let engine = Engine::in_memory(cached(1 << 20)).unwrap();
    let ks = engine.keyspace("retiring").unwrap();
    load(&engine, &ks, 2000);
    read_twice(&engine, &ks, 2000);
    let snapshot = engine.snapshot();
    let before = blocks(&engine).held_blocks();
    assert!(before > 0);
    engine.drop_keyspace("retiring").unwrap();
    blocks(&engine).drain_retired();
    assert_eq!(blocks(&engine).held_blocks(), before);
    let mut reader = snapshot.reader();
    assert_eq!(
        reader.get(&ks, &0u32.to_be_bytes()).unwrap(),
        Some(&value(0)[..])
    );
    drop(reader);
    drop(snapshot);
    // Admission is the next slow-path cache activity.
    blocks(&engine).admit(u64::MAX, 0, &[1; 1000]);
    wait_until(|| blocks(&engine).held_blocks() == 1000);
}

#[test]
fn publication_and_backing_drop_finish_while_removal_is_blocked() {
    use std::sync::mpsc::channel;
    let engine = Engine::in_memory(cached(1 << 20)).unwrap();
    let retiring = engine.keyspace("retiring").unwrap();
    load(&engine, &retiring, 2000);
    read_twice(&engine, &retiring, 2000);
    engine.drop_keyspace("retiring").unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 2000);
    read_twice(&engine, &ks, 2000);
    // The admission above drained the first run, so retire a second run now.
    let other = engine.keyspace("other").unwrap();
    load(&engine, &other, 2000);
    read_twice(&engine, &other, 2000);
    engine.drop_keyspace("other").unwrap();
    let (entered, received) = channel();
    let (release, resume) = channel();
    blocks(&engine).on_drain(move || {
        entered.send(()).unwrap();
        resume.recv().unwrap();
    });
    thread::scope(|scope| {
        let drain = scope.spawn(|| blocks(&engine).drain_retired());
        received.recv().unwrap();
        if !blocks(&engine).retirement_queue_available() {
            release.send(()).unwrap();
            drain.join().unwrap();
            panic!("removal held the producer queue");
        }
        // Publish a replacement and release cached backing references while
        // the cache's consumer is paused outside the queue lock.
        load(&engine, &ks, 2000);
        while engine
            .compact(&mut MergeWorkspace::new())
            .unwrap()
            .is_some()
        {}
        // The default keyspace cannot be dropped; compaction releases its inputs.
        release.send(()).unwrap();
        drain.join().unwrap();
    });
    blocks(&engine).drain_retired();
    assert_eq!(blocks(&engine).held_blocks(), 0);
}

#[test]
fn repeated_keyspace_gets_on_one_block_do_not_lock_the_cache() {
    let engine = Engine::in_memory(cached(1 << 20)).unwrap();
    let ks = engine.ks();
    load(&engine, &ks, 2000);
    read_twice(&engine, &ks, 2000);
    thread::scope(|scope| {
        scope
            .spawn(|| {
                ks.get(&0u32.to_be_bytes()).unwrap();
                let before = blocks(&engine).stats();
                for key in 0..4u32 {
                    assert_eq!(ks.get(&key.to_be_bytes()).unwrap(), Some(value(key)));
                }
                let after = blocks(&engine).stats();
                assert_eq!((after.hits, after.misses), (before.hits, before.misses));
            })
            .join()
            .unwrap()
    });
}
