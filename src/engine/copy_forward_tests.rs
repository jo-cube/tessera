//! Copying settled blocks forward must not change what any reader sees.
//! Identical randomized histories run with copying on and off, through
//! level-0 and upper-level merges into the bottom, forced pieces, concurrent
//! builders, snapshots, deletes, sorted ingestion and checkpoint recovery, and
//! must read alike and agree with a model.

use super::*;
use crate::test_support::Scratch;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// How much one history writes: keys loaded, then rounds of updates.
#[derive(Clone, Copy)]
struct Scale {
    keys: u64,
    rounds: u64,
}

/// Enough for every step below to happen: pieces, ingestion, snapshots and
/// one checkpoint recovery.
const DEFAULT: Scale = Scale {
    keys: 1_000,
    rounds: 6,
};
const LONG: Scale = Scale {
    keys: 3_000,
    rounds: 14,
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn key(index: u64) -> Vec<u8> {
    format!("user/{index:06}").into_bytes()
}

/// A 300-byte value that compresses little, so that blocks hold a few
/// records each and most stay untouched by a round of updates.
fn value(index: u64, version: u64) -> Vec<u8> {
    let mut rng =
        crate::test_support::Rng((index << 20 | version).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut out = format!("{index}:{version}:").into_bytes();
    out.extend((0..300).map(|_| b"abcdefghijklmnopqrstuvwxyz0123456789"[rng.below(36)]));
    out
}

fn options(threads: usize, level_ratio: usize, target_run_len: usize) -> Options {
    Options {
        memtable_size: 64 << 10,
        target_run_len,
        level_ratio,
        background_threads: threads,
        background_compaction: None,
        ..Options::default()
    }
}

/// Every key through every reader of `snapshot`, in one comparable form.
fn observe(snapshot: &Snapshot, ks: &Keyspace, scale: Scale) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut reader = snapshot.reader();
    let keys: Vec<_> = (0..scale.keys).map(key).collect();
    let out: Vec<(Vec<u8>, Option<Vec<u8>>)> = keys
        .iter()
        .map(|key| {
            let found = reader.get(ks, key).unwrap();
            (key.clone(), found.map(<[u8]>::to_vec))
        })
        .collect();
    for (at, found) in reader.multi_get(ks, &keys).unwrap().iter().enumerate() {
        assert_eq!(found.map(<[u8]>::to_vec), out[at].1, "multi_get {at}");
    }
    let mut scanned = Vec::new();
    {
        let mut scan = reader.range(ks, ..);
        while let Some((key, value)) = scan.next().unwrap() {
            scanned.push((key.to_vec(), value.to_vec()));
        }
    }
    let live: Vec<_> = out
        .iter()
        .filter_map(|(key, value)| value.clone().map(|value| (key.clone(), value)))
        .collect();
    assert_eq!(scanned, live, "scan agrees with point reads");
    // A prefix scan from the middle exercises seeks into copied blocks.
    let prefix = b"user/0005";
    let mut scan = reader.prefix(ks, prefix);
    let mut expected = live.iter().filter(|(key, _)| key.starts_with(prefix));
    while let Some(record) = scan.next().unwrap() {
        let (key, value) = expected.next().unwrap();
        assert_eq!(record, (key.as_slice(), value.as_slice()));
    }
    assert!(expected.next().is_none());
    out
}

fn compact_all(engine: &Engine) -> (u64, u64) {
    let mut ws = MergeWorkspace::new();
    let (mut upper_merges, mut upper_reused) = (0, 0);
    loop {
        let depth = engine.core.read_state().only().levels.depth();
        let before = engine.engine_stats().build.blocks_reused;
        let Some(report) = engine.compact(&mut ws).unwrap() else {
            break;
        };
        if report.kind == CompactionKind::Merge && report.level > 0 && report.level + 1 == depth {
            upper_merges += 1;
            upper_reused += engine.engine_stats().build.blocks_reused - before;
        }
    }
    (upper_merges, upper_reused)
}

/// Runs one history and returns every observation, each checked against
/// the model, plus total blocks copied and upper-level → bottom merge stats.
type Observed = Vec<Vec<(Vec<u8>, Option<Vec<u8>>)>>;
fn history(
    copy: bool,
    threads: usize,
    piece_budget: usize,
    level_ratio: usize,
    target_run_len: usize,
    seed: u64,
    scale: Scale,
) -> (Observed, u64, u64, u64) {
    let keys = scale.keys;
    let scratch = Scratch::new("copy-forward");
    let set_up = |engine: &Engine| {
        engine.core.copy_forward.store(copy, Ordering::Relaxed);
        engine
            .core
            .piece_budget
            .store(piece_budget, Ordering::Relaxed);
    };
    let mut engine = Engine::in_memory(options(threads, level_ratio, target_run_len)).unwrap();
    set_up(&engine);
    let mut rng = crate::test_support::Rng(seed);
    let mut model = Model::new();
    let mut log = Vec::new();
    let mut snapshots: Vec<(Snapshot, Model)> = Vec::new();
    let mut reused = 0;
    let (mut upper_merges, mut upper_reused) = (0, 0);
    let check = |snapshot: &Snapshot, ks: &Keyspace, model: &Model| {
        let seen = observe(snapshot, ks, scale);
        for (key, value) in &seen {
            assert_eq!(
                value.as_ref(),
                model.get(key),
                "{}",
                String::from_utf8_lossy(key)
            );
        }
        seen
    };
    for version in 0..scale.rounds {
        let writes = if version == 0 { keys as usize } else { 250 };
        for at in 0..writes {
            let index = if version == 0 {
                // A shuffled load, so that level 0 merges into the bottom.
                (at as u64).wrapping_mul(1_237) % keys
            } else {
                rng.below(keys as usize) as u64
            };
            if version > 0 && rng.below(6) == 0 {
                engine.ks().delete(&key(index)).unwrap();
                model.remove(&key(index));
            } else {
                engine
                    .ks()
                    .put(&key(index), &value(index, version))
                    .unwrap();
                model.insert(key(index), value(index, version));
            }
        }
        if version % 4 == 2 {
            // Sorted ingestion publishes runs whose sequences are assigned
            // by override, which are never copied forward.
            let mut batch = WriteBatch::new();
            let ks = engine.ks();
            let start = rng.below(keys as usize - 100) as u64;
            for index in start..start + 60 {
                if index % 7 == 0 {
                    batch.delete(&ks, &key(index));
                    model.remove(&key(index));
                } else {
                    batch.put(&ks, &key(index), &value(index, version + 100));
                    model.insert(key(index), value(index, version + 100));
                }
            }
            engine.ingest_sorted(&batch).unwrap();
        }
        engine.flush().unwrap();
        let (merges, copied) = compact_all(&engine);
        upper_merges += merges;
        upper_reused += copied;
        if version % 3 == 1 {
            snapshots.push((engine.snapshot(), model.clone()));
        }
        if version % 5 == 3 {
            reused += engine.engine_stats().build.blocks_reused;
            drop(std::mem::take(&mut snapshots));
            let dir = scratch.0.join(format!("v{version}"));
            engine.checkpoint_to(&dir).unwrap();
            engine.close().unwrap();
            engine = Engine::open(&dir, options(threads, level_ratio, target_run_len)).unwrap();
            set_up(&engine);
        }
        let ks = engine.ks();
        log.push(check(&engine.snapshot(), &ks, &model));
        for (snapshot, seen) in &snapshots {
            log.push(check(snapshot, &ks, seen));
        }
    }
    reused += engine.engine_stats().build.blocks_reused;
    engine.close().unwrap();
    (log, reused, upper_merges, upper_reused)
}

/// Runs one history with copying off and on: both read alike, and only the
/// second copies blocks.
fn reads_alike(
    threads: usize,
    piece_budget: usize,
    level_ratio: usize,
    target_run_len: usize,
    seed: u64,
    scale: Scale,
) {
    let (off, rewritten, _, _) = history(
        false,
        threads,
        piece_budget,
        level_ratio,
        target_run_len,
        seed,
        scale,
    );
    let (on, copied, upper_merges, upper_copied) = history(
        true,
        threads,
        piece_budget,
        level_ratio,
        target_run_len,
        seed,
        scale,
    );
    assert_eq!(on, off);
    assert_eq!(rewritten, 0);
    assert!(
        copied > 0,
        "{threads} threads, piece budget {piece_budget}: nothing copied"
    );
    if level_ratio < 10 {
        assert!(
            upper_merges > 0,
            "{threads} threads, ratio {level_ratio}: no upper-level merges into bottom"
        );
        assert!(
            upper_copied > 0,
            "{threads} threads, ratio {level_ratio}: upper-level merges copied nothing"
        );
    }
}

#[test]
fn copying_forward_reads_like_rewriting() {
    reads_alike(4, 6 << 10, 10, 32 << 10, 11, DEFAULT);
    reads_alike(4, 6 << 10, 2, 8 << 10, 13, DEFAULT);
}

#[test]
#[ignore = "long copy-forward campaign"]
fn long_copying_forward_reads_like_rewriting() {
    for (threads, piece_budget, level_ratio, target_run_len, seed) in [
        (1, 0, 10, 32 << 10, 3),
        (1, 6 << 10, 10, 32 << 10, 5),
        (4, 0, 10, 32 << 10, 7),
        (4, 6 << 10, 10, 32 << 10, 11),
        (1, 0, 2, 8 << 10, 13),
        (4, 6 << 10, 2, 8 << 10, 17),
    ] {
        reads_alike(
            threads,
            piece_budget,
            level_ratio,
            target_run_len,
            seed,
            LONG,
        );
    }
}

/// Runs this small give concurrent pieces whose bottom group, at its 128 KiB
/// floor, exceeds an allowance of four estimated runs. Default budgets must
/// build them. It also serves as the CPU ballast of `repeat --load`, so it
/// runs one history at the long scale.
#[test]
fn tiny_runs_fit_the_default_concurrent_allowance() {
    history(true, 4, 0, 10, 32 << 10, 7, LONG);
}
