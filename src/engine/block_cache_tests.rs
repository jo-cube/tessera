//! The block cache shares decoded blocks between threads and snapshots, is
//! charged to memory usage and shed by writers that need memory, and changes
//! nothing when off.

use super::*;
use crate::ledger::Account;
use crate::test_support::{HANG_GUARD, wait_until};
use std::thread;

/// At most 1 MiB, so that the cache has one shard on every machine.
fn cached(bytes: usize) -> Options {
    Options {
        block_cache_size: bytes,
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

/// Publishes `count` keys and waits for runnable compactions. Workers can
/// still be releasing their inputs and workspace.
fn load(engine: &Engine, ks: &Keyspace, count: u32) {
    let mut batch = WriteBatch::new();
    for i in 0..count {
        batch.put(ks, &i.to_be_bytes(), &value(i));
    }
    engine.write_each(&batch).unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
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
    wait_until(|| engine.engine_stats().build_workspace_bytes == 0);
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
fn admission_at_capacity_keeps_shed_doorkeepers_empty() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(16 << 20),
        ..cached(1 << 20)
    })
    .unwrap();
    let cache = blocks(&engine);
    let ledger = engine.core.chunks.ledger();
    let ceiling = ledger.writer_limits().0;
    let _ = cache.get(1, 0);
    assert!(cache.shed(usize::MAX) > 0);
    // Even with room for the words, the rounded shard charge must fit.
    for room in [0, 4096] {
        let _pin = ledger.charge(Account::Runs, ceiling - room - ledger.used());
        let _ = cache.get(1, 0);
        assert_eq!(cache_charge(&engine), 0);
    }
    let _ = cache.get(1, 0);
    assert!(cache_charge(&engine) > 0);

    // Two entries in the same shard can share a ledger step. Evicting
    // only one can leave the entire step charged.
    for excess in [0, 1] {
        cache.admit(1, 0, b"first");
        cache.admit(1, 1, b"second");
        let _held = ledger.charge(Account::Runs, ceiling + excess - ledger.used());
        assert_eq!(
            engine.core.admit_unlocked(resources::WriteKind::Put),
            Ok(ceiling)
        );
        assert!(ledger.used() < ceiling);
    }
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
fn publication_and_backing_drop_finish_while_removal_is_blocked() {
    use std::sync::mpsc::channel;

    // A second worker can finish the training check while the publisher pauses.
    let engine = Engine::in_memory(Options {
        background_threads: 2,
        ..cached(1 << 20)
    })
    .unwrap();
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

    let cache = blocks(&engine);
    let pool = &engine.core.waves;
    let old: Vec<_> = pool
        .picture(ks.id())
        .unwrap()
        .packed_runs()
        .iter()
        .map(|run| run.cache_identity())
        .collect();
    let cached = cache.held_blocks_for(|id| old.contains(&id));
    assert!(cached > 0);

    // Keep the replaced picture alive across the compaction wait.
    let (published, folded) = channel();
    let (finish, paused) = channel::<()>();
    *pool.after_fold_publish.lock().unwrap() = Some(Box::new(move || {
        published.send(()).unwrap();
        let _ = paused.recv();
    }));
    thread::scope(|scope| {
        let (entered, received) = channel();
        let (release, resume) = channel::<()>();
        cache.on_drain(move || {
            entered.send(()).unwrap();
            let _ = resume.recv();
        });
        let drain = scope.spawn(|| cache.drain_retired());
        received.recv_timeout(HANG_GUARD).unwrap();
        assert!(cache.retirement_queue_available());

        load(&engine, &ks, 2000);
        folded.recv_timeout(HANG_GUARD).unwrap();
        let current = pool.picture(ks.id()).unwrap().packed_runs();
        assert!(!current.is_empty());
        assert!(
            current
                .iter()
                .all(|run| !old.contains(&run.cache_identity()))
        );
        assert!(old.iter().all(|&id| !cache.retirement_queued(id)));

        // Only the final backing drop enqueues removal. It must finish
        // while the consumer is still paused on the other keyspace.
        finish.send(()).unwrap();
        wait_until(|| old.iter().all(|&id| cache.retirement_queued(id)));
        release.send(()).unwrap();
        drain.join().unwrap();
    });
    assert_eq!(cache.held_blocks(), cached);
    cache.drain_retired();
    assert_eq!(cache.held_blocks(), 0);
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

#[test]
fn packed_blocks_are_shared_by_snapshots_and_record_hits_follow_publications() {
    let options = Options {
        record_cache_size: 1 << 20,
        ..cached(1 << 20)
    };
    let core = Core::new(&options);
    let engine = Engine::start(core, &options, None, None).unwrap();
    let ks = engine.ks();
    for i in 0..2000u32 {
        ks.put(&i.to_be_bytes(), &value(i)).unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let old = engine.snapshot();
    assert_eq!(on_new_thread(|| engine.reader(), 0, &ks), 1);
    assert_eq!(on_new_thread(|| old.reader(), 0, &ks), 1);
    assert_eq!(on_new_thread(|| engine.reader(), 1, &ks), 0);
    assert_eq!(on_new_thread(|| old.reader(), 2, &ks), 0);
    assert!(engine.stats().block_cache_bytes > 0);
    let records = engine.core.records.as_ref().unwrap();
    let keys = [0u32, 9999, 1, 0].map(u32::to_be_bytes);
    let mut r = engine.reader();
    let verify = |r: &mut Reader<'_>, a: Option<&[u8]>, b: Option<&[u8]>| {
        let v = value(1);
        let found = r.multi_get(&ks, &keys).unwrap();
        assert_eq!(&*found, &[a, b, Some(v.as_slice()), a]);
    };
    for _ in 0..4 {
        verify(&mut r, Some(&value(0)), None);
    }
    assert!(records.lookups().0 >= 3);
    assert!(records.charged() > 0);
    ks.delete(&keys[0]).unwrap();
    ks.put(&keys[1], b"found").unwrap();
    for phase in 0..3 {
        if phase == 1 {
            engine.flush().unwrap();
        }
        if phase == 2 {
            engine.wait_for_compaction().unwrap();
        }
        for _ in 0..3 {
            verify(&mut r, None, Some(b"found"));
            assert!(ks.get(&keys[0]).unwrap().is_none());
            assert_eq!(
                ks.get(&keys[1]).unwrap().as_deref(),
                Some(b"found".as_slice())
            );
            verify(&mut old.reader(), Some(&value(0)), None);
        }
    }
}
