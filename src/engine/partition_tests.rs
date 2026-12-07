//! Tests for partition keys, routing, cuts, atomic multi-partition visibility,
//! session rules, and a randomized model-based oracle across K = 1, 4 and 8.

use super::*;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Barrier, mpsc};
use std::time::Duration;

fn custom_prefix_4(key: &[u8]) -> Option<usize> {
    (key.len() >= 4).then_some(4)
}

fn custom_second_colon(key: &[u8]) -> Option<usize> {
    let first = key.iter().position(|&b| b == b':')?;
    let second = key[first + 1..].iter().position(|&b| b == b':')?;
    Some(first + 1 + second)
}

fn custom_oversized(key: &[u8]) -> Option<usize> {
    if key.starts_with(b"bad") {
        Some(key.len() + 10)
    } else {
        key.iter().position(|&b| b == b':')
    }
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "tessera-part-{tag}-{}-{:032x}",
        std::process::id(),
        checkpoint::new_run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        self.0
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() >> 16) as usize % bound
    }
}

/// Finds `count` distinct keys in `ks` that map to distinct partitions.
fn distinct_partition_keys(
    ks: &Keyspace,
    count: usize,
    make: impl Fn(usize) -> Vec<u8>,
) -> Vec<(usize, Vec<u8>)> {
    let mut found: Vec<(usize, Vec<u8>)> = Vec::new();
    for i in 0..10_000 {
        let key = make(i);
        let p = ks.partition_of(&key);
        if !found.iter().any(|(seen, _)| *seen == p) {
            found.push((p, key));
            if found.len() == count {
                found.sort_by_key(|(p, _)| *p);
                return found;
            }
        }
    }
    panic!("could not find {count} distinct partitions");
}

#[test]
fn empty_partitions_hold_no_arena_chunks_and_memory_limit_clamps_k() {
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    assert_eq!(engine.core.partitions.len(), 8);
    assert_eq!(engine.engine_stats().pool_in_use_bytes, 0);

    // Writing to an unpartitioned keyspace uses only partition 0's single chunk.
    let plain = engine.keyspace("plain").unwrap();
    plain.put(b"k", b"v").unwrap();
    assert_eq!(
        engine.engine_stats().pool_in_use_bytes,
        crate::chunk::CHUNK_BYTES
    );

    // Memory limit clamps automatic K to <= memory_limit / 4 MiB (min 1).
    let tight = Options {
        memory_limit: Some(2 << 20),
        ..Options::default()
    };
    assert_eq!(tight.partition_count(), 1);
    let eight_mib = Options {
        memory_limit: Some(8 << 20),
        ..Options::default()
    };
    assert!(eight_mib.partition_count() <= 2 && eight_mib.partition_count() >= 1);
}

#[test]
fn short_keys_route_to_partition_zero_and_cross_keyspace_entity_batches_colocate() {
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let p8 = engine.keyspace_with("p8", PartitionKey::Prefix(8)).unwrap();
    let until = engine
        .keyspace_with("until", PartitionKey::Until(b':'))
        .unwrap();
    let custom = engine
        .keyspace_with("custom", PartitionKey::Custom(custom_oversized))
        .unwrap();
    let state = engine
        .keyspace_with("state", PartitionKey::Until(b':'))
        .unwrap();
    let win = engine
        .keyspace_with("win", PartitionKey::Until(b':'))
        .unwrap();

    // Short / missing-delimiter / None / out-of-bounds lengths go to partition 0.
    assert_eq!(p8.partition_of(b"short"), 0);
    assert_eq!(until.partition_of(b"no-colon"), 0);
    assert_eq!(custom.partition_of(b"no-colon"), 0);
    assert_eq!(custom.partition_of(b"bad:key"), 0);

    // Two keyspaces sharing the same partition key co-locate onto one partition.
    for i in 0..32u32 {
        let k1 = format!("user{i}:state");
        let k2 = format!("user{i}:win:5");
        assert_eq!(
            state.partition_of(k1.as_bytes()),
            win.partition_of(k2.as_bytes())
        );
        let mut batch = WriteBatch::new();
        batch.put(&state, k1.as_bytes(), b"s");
        batch.put(&win, k2.as_bytes(), b"w");
        assert_eq!(batch.partitions().len(), 1);
        engine.write(&batch).unwrap();
    }
    for i in 0..32u32 {
        let k1 = format!("user{i}:state");
        let k2 = format!("user{i}:win:5");
        assert_eq!(
            state.get(k1.as_bytes()).unwrap().as_deref(),
            Some(&b"s"[..])
        );
        assert_eq!(win.get(k2.as_bytes()).unwrap().as_deref(), Some(&b"w"[..]));
    }
}

#[test]
fn session_rule_enforces_conflicts_reuses_fixed_rule_and_resets_on_reopen() {
    let dir = temp_dir("session-rule");
    let engine = Engine::open(
        &dir,
        Options {
            partitions: Some(4),
            background_compaction: None,
            ..Options::default()
        },
    )
    .unwrap();

    // Plain keyspace fixes "none"; keyspace_with must fail with InvalidInput.
    let plain = engine.keyspace("plain").unwrap();
    assert_eq!(
        engine
            .keyspace_with("plain", PartitionKey::WholeKey)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    plain.put(b"a", b"1").unwrap();

    // Partitioned keyspace fixes its rule; matching keyspace_with and plain
    // keyspace()/existing_keyspace() succeed and share the same routing.
    let orders = engine
        .keyspace_with("orders", PartitionKey::Until(b':'))
        .unwrap();
    let orders_same = engine
        .keyspace_with("orders", PartitionKey::Until(b':'))
        .unwrap();
    let orders_plain = engine.keyspace("orders").unwrap();
    let orders_existing = engine.existing_keyspace("orders").unwrap().unwrap();
    assert_eq!(orders_plain.partition(), Some(PartitionKey::Until(b':')));
    assert_eq!(orders_existing.partition(), Some(PartitionKey::Until(b':')));

    // Conflicting rules return InvalidInput.
    for conflict in [
        PartitionKey::Prefix(4),
        PartitionKey::Until(b'/'),
        PartitionKey::WholeKey,
        PartitionKey::Custom(custom_prefix_4),
    ] {
        assert_eq!(
            engine.keyspace_with("orders", conflict).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }

    // Function-pointer rules compare by address.
    let custom = engine
        .keyspace_with("custom", PartitionKey::Custom(custom_prefix_4))
        .unwrap();
    assert!(
        engine
            .keyspace_with("custom", PartitionKey::Custom(custom_prefix_4))
            .is_ok()
    );
    assert_eq!(
        engine
            .keyspace_with("custom", PartitionKey::Custom(custom_second_colon))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // Handles opened via keyspace() / keyspace_with() read each other's writes.
    orders.put(b"user42:order:1", b"open").unwrap();
    assert_eq!(
        orders_plain.get(b"user42:order:1").unwrap().as_deref(),
        Some(&b"open"[..])
    );
    assert_eq!(
        orders_same.get(b"user42:order:1").unwrap().as_deref(),
        Some(&b"open"[..])
    );
    custom.put(b"abcd:1", b"v").unwrap();

    // Dropping a keyspace clears the session rule for a fresh keyspace of the same name.
    assert!(engine.drop_keyspace("custom").unwrap());
    let custom_new = engine
        .keyspace_with("custom", PartitionKey::WholeKey)
        .unwrap();
    custom_new.put(b"abcd:1", b"fresh").unwrap();

    engine.checkpoint().unwrap();
    drop((
        plain,
        orders,
        orders_same,
        orders_plain,
        orders_existing,
        custom,
        custom_new,
    ));
    engine.close().unwrap();

    // Reopen at a different K: rules are not persisted, so a new rule is accepted.
    let reopened = Engine::open(
        &dir,
        Options {
            partitions: Some(8),
            background_compaction: None,
            ..Options::default()
        },
    )
    .unwrap();
    let orders_re = reopened
        .keyspace_with("orders", PartitionKey::Prefix(6))
        .unwrap();
    assert_eq!(
        orders_re.get(b"user42:order:1").unwrap().as_deref(),
        Some(&b"open"[..])
    );
    orders_re.put(b"user42:order:2", b"shipped").unwrap();
    assert_eq!(
        orders_re.get(b"user42:order:2").unwrap().as_deref(),
        Some(&b"shipped"[..])
    );

    // Calling existing_keyspace() first on a recovered keyspace fixes "none".
    let plain_re = reopened.existing_keyspace("plain").unwrap().unwrap();
    assert_eq!(plain_re.partition(), None);
    assert_eq!(
        reopened
            .keyspace_with("plain", PartitionKey::Prefix(2))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(plain_re.get(b"a").unwrap().as_deref(), Some(&b"1"[..]));

    drop((orders_re, plain_re));
    reopened.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn prefix_scan_and_multi_get_lock_only_touched_partitions() {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("items", PartitionKey::Until(b':'))
        .unwrap();
    let picked = distinct_partition_keys(&ks, 4, |i| format!("u{i}:a").into_bytes());
    for (idx, (_, key)) in picked.iter().enumerate() {
        ks.put(key, format!("v{idx}").as_bytes()).unwrap();
    }
    // Hold an exclusive write lock on partition 3 from another thread so any
    // attempt to lock partition 3 would block.
    let locked = Barrier::new(2);
    let release = Barrier::new(2);
    std::thread::scope(|scope| {
        let holder = scope.spawn(|| {
            let _held = engine.core.write_partition_at(picked[3].0);
            locked.wait();
            release.wait();
        });
        locked.wait();

        // A prefix scan whose prefix holds a complete partition key for
        // partition 0 reads only partition 0 and never blocks on partition 3.
        let prefix0 = {
            let k = &picked[0].1;
            let colon = k.iter().position(|&b| b == b':').unwrap();
            &k[..=colon]
        };
        let mut reader = engine.reader();
        let mut scan = reader.prefix(&ks, prefix0);
        let mut rows = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            rows.push((k.to_vec(), v.to_vec()));
        }
        drop(scan);
        assert_eq!(rows, vec![(picked[0].1.clone(), b"v0".to_vec())]);

        // multi_get touching only partitions 0 and 1 never blocks on partition 3.
        let values = reader
            .multi_get(&ks, &[picked[1].1.as_slice(), picked[0].1.as_slice()])
            .unwrap();
        assert_eq!(&*values, &[Some(&b"v1"[..]), Some(&b"v0"[..])]);
        drop(values);

        release.wait();
        holder.join().unwrap();
    });
}

/// A scan's snapshot needs only shared partition locks: after writes it takes
/// no exclusive lock, it completes while other readers hold every partition,
/// and concurrent snapshots of a partition share one view of it.
#[test]
fn scans_after_writes_take_shared_locks_and_share_views() {
    const SCANNERS: usize = 3;
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("items", PartitionKey::WholeKey)
        .unwrap();
    let picked = distinct_partition_keys(&ks, 4, |i| format!("k{i}").into_bytes());
    let _flushing = engine.core.serialize_flush();
    let write_locks = || engine.core.resources.write_locks.load(Ordering::Relaxed);
    let scan = |snapshot: &Snapshot| {
        let mut reader = snapshot.reader();
        let mut scan = reader.prefix(&ks, b"");
        let mut rows = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            rows.push((k.to_vec(), v.to_vec()));
        }
        rows
    };
    let expected = |round: usize| {
        let mut rows: Vec<_> = (picked.iter())
            .map(|(_, key)| (key.clone(), format!("v{round}").into_bytes()))
            .collect();
        rows.sort();
        rows
    };

    for (_, key) in &picked {
        ks.put(key, b"v0").unwrap();
    }
    let before = write_locks();
    let mut reader = engine.reader();
    let mut rows = Vec::new();
    let mut live = reader.prefix(&ks, b"");
    while let Some((k, v)) = live.next().unwrap() {
        rows.push((k.to_vec(), v.to_vec()));
    }
    drop(live);
    assert_eq!(rows, expected(0));
    assert_eq!(
        write_locks(),
        before,
        "a scan after writes locks exclusively"
    );

    for (_, key) in &picked {
        ks.put(key, b"v1").unwrap();
    }
    let before = write_locks();
    let (held_tx, held_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();
    let start = Barrier::new(SCANNERS);
    let engine = &engine;
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _held: Vec<_> = (0..4).map(|p| engine.core.read_partition_at(p)).collect();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();
        for _ in 0..SCANNERS {
            let done_tx = done_tx.clone();
            let start = &start;
            scope.spawn(move || {
                start.wait();
                let snapshot = engine.snapshot();
                let rows = scan(&snapshot);
                done_tx.send((snapshot, rows)).unwrap();
            });
        }
        // Every scanner finishes while every partition is read-locked.
        let done: Vec<(Snapshot, _)> = (0..SCANNERS).map(|_| done_rx.recv().unwrap()).collect();
        release_tx.send(()).unwrap();
        assert_eq!(write_locks(), before);
        let first = &done[0].0.view.tables;
        assert_eq!(first.len(), 4);
        for (snapshot, rows) in &done {
            assert_eq!(rows, &expected(1));
            let tables = &snapshot.view.tables;
            assert!(first.iter().zip(tables).all(|(a, b)| Arc::ptr_eq(a, b)));
        }

        // A later write changes only the partition it touches.
        ks.put(&picked[0].1, b"v2").unwrap();
        let after = engine.snapshot();
        let tables = &after.view.tables;
        assert!(!Arc::ptr_eq(&first[0], &tables[0]));
        assert!(
            first[1..]
                .iter()
                .zip(&tables[1..])
                .all(|(a, b)| Arc::ptr_eq(a, b))
        );
        assert_eq!(scan(&done[0].0), expected(1));
        let mut rows = expected(1);
        let changed = rows.iter_mut().find(|(k, _)| *k == picked[0].1).unwrap();
        changed.1 = b"v2".to_vec();
        assert_eq!(scan(&after), rows);
    });
}

#[test]
fn multi_partition_batch_is_atomically_visible_when_paused_between_partitions() {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("acct", PartitionKey::Until(b':'))
        .unwrap();
    let picked = distinct_partition_keys(&ks, 3, |i| format!("acct{i}:bal").into_bytes());
    let k1 = &picked[0].1;
    let k2 = &picked[1].1;
    let k3 = &picked[2].1;
    ks.put(k1, b"100").unwrap();
    ks.put(k2, b"100").unwrap();
    ks.put(k3, b"untouched").unwrap();

    let paused = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let (p, r) = (Arc::clone(&paused), Arc::clone(&release));
    *engine.core.after_multi_batch_partition.lock().unwrap() = Some(Arc::new(move || {
        p.wait();
        r.wait();
    }));

    let mut batch = WriteBatch::new();
    batch.put(&ks, k1, b"50");
    batch.put(&ks, k2, b"150");
    assert_eq!(batch.partitions().len(), 2);

    std::thread::scope(|scope| {
        let writer = scope.spawn(|| engine.write(&batch).unwrap());
        paused.wait();

        // While paused between partition 0 and partition 1, an untouched
        // partition remains immediately readable.
        assert_eq!(ks.get(k3).unwrap().as_deref(), Some(&b"untouched"[..]));

        let (snap_tx, snap_rx) = mpsc::channel();
        let (mg_tx, mg_rx) = mpsc::channel();
        let (g1_tx, g1_rx) = mpsc::channel();
        let (g2_tx, g2_rx) = mpsc::channel();

        let (engine_ref, ks_ref) = (&engine, &ks);
        let snap_t = scope.spawn(move || {
            let snap = engine_ref.snapshot();
            let mut r = snap.reader();
            let a = r.get(ks_ref, k1).unwrap().map(<[u8]>::to_vec);
            let b = r.get(ks_ref, k2).unwrap().map(<[u8]>::to_vec);
            snap_tx.send((a, b)).unwrap();
        });
        let mg_t = scope.spawn(move || {
            let mut r = engine_ref.reader();
            let vals = r
                .multi_get(ks_ref, &[k1.as_slice(), k2.as_slice()])
                .unwrap();
            mg_tx
                .send((vals[0].map(<[u8]>::to_vec), vals[1].map(<[u8]>::to_vec)))
                .unwrap();
        });
        let g1_t = scope.spawn(move || g1_tx.send(ks_ref.get(k1).unwrap()).unwrap());
        let g2_t = scope.spawn(move || g2_tx.send(ks_ref.get(k2).unwrap()).unwrap());

        // Wait until readers are actually queued behind the locked partitions.
        crate::test_support::wait_until(|| {
            engine
                .core
                .partition_at(picked[0].0)
                .state
                .try_read()
                .is_err()
                && engine
                    .core
                    .partition_at(picked[1].0)
                    .state
                    .try_read()
                    .is_err()
        });
        assert!(snap_rx.try_recv().is_err());
        assert!(mg_rx.try_recv().is_err());
        assert!(g1_rx.try_recv().is_err());
        assert!(g2_rx.try_recv().is_err());

        release.wait();
        writer.join().unwrap();

        let expected = (Some(b"50".to_vec()), Some(b"150".to_vec()));
        assert_eq!(
            snap_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            expected
        );
        assert_eq!(
            mg_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            expected
        );
        assert_eq!(
            g1_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            expected.0
        );
        assert_eq!(
            g2_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            expected.1
        );
        snap_t.join().unwrap();
        mg_t.join().unwrap();
        g1_t.join().unwrap();
        g2_t.join().unwrap();
    });

    // A rejected multi-partition batch (dropped keyspace) consumes no sequences
    // and exposes no partial writes.
    let drop_ks = engine.keyspace_with("tmp", PartitionKey::WholeKey).unwrap();
    let before_seq = engine.engine_stats().last_seq;
    assert!(engine.drop_keyspace("tmp").unwrap());
    let mut failing = WriteBatch::new();
    failing.put(&ks, k1, b"999");
    failing.put(&drop_ks, b"x", b"y");
    failing.put(&ks, k2, b"999");
    assert_eq!(
        engine.write(&failing).unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(engine.engine_stats().last_seq, before_seq);
    assert_eq!(ks.get(k1).unwrap().as_deref(), Some(&b"50"[..]));
    assert_eq!(ks.get(k2).unwrap().as_deref(), Some(&b"150"[..]));
}

/// Independent BTreeMap oracle for one keyspace (live keys only).
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn check_reader_against_model(
    reader: &mut Reader<'_>,
    ks: &Keyspace,
    model: &Model,
    keys: &[Vec<u8>],
    prefixes: &[Vec<u8>],
    rng: &mut Rng,
) {
    // Point gets
    for _ in 0..8 {
        let key = &keys[rng.below(keys.len())];
        assert_eq!(
            reader.get(ks, key).unwrap(),
            model.get(key).map(Vec::as_slice)
        );
    }
    // multi_get (unsorted, duplicates, misses)
    let probe_count = 1 + rng.below(10);
    let probes: Vec<&[u8]> = (0..probe_count)
        .map(|_| keys[rng.below(keys.len())].as_slice())
        .collect();
    let got = reader.multi_get(ks, &probes).unwrap();
    let expected: Vec<Option<&[u8]>> = probes
        .iter()
        .map(|k| model.get(*k).map(Vec::as_slice))
        .collect();
    assert_eq!(&*got, &expected[..]);
    drop(got);

    // Prefix scans (both full-partition-key prefixes and short/empty prefixes)
    for prefix in prefixes {
        let mut scan = reader.prefix(ks, prefix);
        let mut actual = Vec::new();
        while let Some((k, v)) = scan.next().unwrap() {
            actual.push((k.to_vec(), v.to_vec()));
        }
        let expected: Vec<(Vec<u8>, Vec<u8>)> = model
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        assert_eq!(actual, expected, "prefix scan mismatch for {prefix:?}");
    }

    // Range scan with random bounds
    let lo_key = &keys[rng.below(keys.len())];
    let hi_key = &keys[rng.below(keys.len())];
    let start = match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(lo_key.as_slice()),
        _ => Bound::Excluded(lo_key.as_slice()),
    };
    let end = match rng.below(3) {
        0 => Bound::Unbounded,
        1 => Bound::Included(hi_key.as_slice()),
        _ => Bound::Excluded(hi_key.as_slice()),
    };
    let mut scan = reader.range(ks, (start, end));
    let mut actual = Vec::new();
    while let Some((k, v)) = scan.next().unwrap() {
        actual.push((k.to_vec(), v.to_vec()));
    }
    let expected: Vec<(Vec<u8>, Vec<u8>)> = model
        .iter()
        .filter(|(k, _)| {
            let k = k.as_slice();
            let above = match start {
                Bound::Unbounded => true,
                Bound::Included(s) => k >= s,
                Bound::Excluded(s) => k > s,
            };
            let below = match end {
                Bound::Unbounded => true,
                Bound::Included(e) => k <= e,
                Bound::Excluded(e) => k < e,
            };
            above && below
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    assert_eq!(actual, expected, "range scan mismatch");
}

fn oracle_keys_and_prefixes(rule: Option<PartitionKey>) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut keys = Vec::new();
    let mut prefixes = vec![Vec::new()];
    match rule {
        None | Some(PartitionKey::WholeKey) => {
            for g in 0..8u8 {
                for s in 0..5u8 {
                    keys.push(format!("g{g}:k{s}").into_bytes());
                }
            }
            keys.push(b"short".to_vec());
            prefixes.extend([
                b"g0:".to_vec(),
                b"g3".to_vec(),
                b"g7:k2".to_vec(),
                b"z".to_vec(),
            ]);
        }
        Some(PartitionKey::Prefix(n)) => {
            for g in 0..8u8 {
                let p = format!("p{g:03}");
                assert_eq!(p.len(), n);
                prefixes.push(p.as_bytes().to_vec());
                for s in 0..5u8 {
                    keys.push(format!("{p}:item{s}").into_bytes());
                }
            }
            // Include keys shorter than n to exercise partition-0 fallback.
            keys.extend([b"a".to_vec(), b"ab".to_vec(), b"p00".to_vec()]);
            prefixes.extend([b"p0".to_vec(), b"p002:item".to_vec(), b"a".to_vec()]);
        }
        Some(PartitionKey::Until(b':')) => {
            for g in 0..8u8 {
                prefixes.push(format!("u{g}:").into_bytes());
                for s in 0..5u8 {
                    keys.push(format!("u{g}:k{s}").into_bytes());
                }
            }
            keys.extend([
                b"nodelim1".to_vec(),
                b"nodelim2".to_vec(),
                b":leading".to_vec(),
            ]);
            prefixes.extend([
                b"u".to_vec(),
                b"u2:k".to_vec(),
                b":".to_vec(),
                b"no".to_vec(),
            ]);
        }
        Some(PartitionKey::Custom(_)) => {
            for t in 0..4u8 {
                for u in 0..3u8 {
                    prefixes.push(format!("t{t}:u{u}:").into_bytes());
                    for s in 0..3u8 {
                        keys.push(format!("t{t}:u{u}:r{s}").into_bytes());
                    }
                }
            }
            keys.extend([b"t0:onlyone".to_vec(), b"none".to_vec()]);
            prefixes.extend([b"t1:".to_vec(), b"t2:u1:r".to_vec()]);
        }
        _ => unreachable!(),
    }
    (keys, prefixes)
}

fn open_rule(engine: &Engine, name: &str, rule: Option<PartitionKey>) -> Keyspace {
    match rule {
        None => engine.keyspace(name).unwrap(),
        Some(key) => engine.keyspace_with(name, key).unwrap(),
    }
}

fn run_oracle_case(k: usize, reopen_k: usize, rule: Option<PartitionKey>, seed: u64) {
    let dir = temp_dir(&format!("oracle-k{k}-{seed}"));
    let mut rng = Rng(seed);
    let (keys, prefixes) = oracle_keys_and_prefixes(rule);

    let opts = |parts: usize| Options {
        memtable_size: 4 << 10,
        target_run_len: 1 << 10,
        level_ratio: 2,
        background_compaction: None,
        partitions: Some(parts),
        ..Options::default()
    };

    let mut engine = Engine::open(&dir, opts(k)).unwrap();
    let mut main_ks = open_rule(&engine, "main", rule);
    let mut aux_ks = open_rule(&engine, "aux", rule);
    let mut ephem_ks = Some(open_rule(&engine, "ephem", rule));

    let mut main_model = Model::new();
    let mut aux_model = Model::new();
    let mut ephem_model = Model::new();
    let mut snapshots: Vec<(Snapshot, Model, Model)> = Vec::new();
    let mut step = 0usize;
    let mut explicit_rotations = 0u64;
    let mut auto_rotations = 0u64;
    let pad = "p".repeat(180);

    for op in 0..240 {
        step += 1;
        let rot_before = engine.core.cohorts.current_epoch();
        match rng.below(100) {
            0..=34 => {
                // Single put
                let key = &keys[rng.below(keys.len())];
                let val = format!("v-{step}-{}-{pad}", rng.next() % 1000).into_bytes();
                let target_aux = rng.below(4) == 0;
                if target_aux {
                    aux_ks.put(key, &val).unwrap();
                    aux_model.insert(key.clone(), val);
                } else {
                    main_ks.put(key, &val).unwrap();
                    main_model.insert(key.clone(), val);
                }
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            35..=49 => {
                // Single delete
                let key = &keys[rng.below(keys.len())];
                main_ks.delete(key).unwrap();
                main_model.remove(key);
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            50..=64 => {
                // Single-partition cross-keyspace batch (same key in main & aux)
                let key = &keys[rng.below(keys.len())];
                let mut batch = WriteBatch::new();
                let v1 = format!("sb1-{step}-{pad}").into_bytes();
                let v2 = format!("sb2-{step}-{pad}").into_bytes();
                batch.put(&main_ks, key, &v1);
                if rng.below(2) == 0 {
                    batch.put(&aux_ks, key, &v2);
                    aux_model.insert(key.clone(), v2);
                } else {
                    batch.delete(&aux_ks, key);
                    aux_model.remove(key);
                }
                main_model.insert(key.clone(), v1);
                assert_eq!(batch.partitions().len(), 1);
                engine.write(&batch).unwrap();
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            65..=79 => {
                // Multi-partition batch (mixed puts/deletes across random keys & keyspaces)
                let mut batch = WriteBatch::new();
                let count = 2 + rng.below(6);
                for j in 0..count {
                    let key = &keys[rng.below(keys.len())];
                    let use_aux = rng.below(3) == 0;
                    let is_del = rng.below(4) == 0;
                    if is_del {
                        if use_aux {
                            batch.delete(&aux_ks, key);
                            aux_model.remove(key);
                        } else {
                            batch.delete(&main_ks, key);
                            main_model.remove(key);
                        }
                    } else {
                        let val = format!("mb-{step}-{j}-{pad}").into_bytes();
                        if use_aux {
                            batch.put(&aux_ks, key, &val);
                            aux_model.insert(key.clone(), val);
                        } else {
                            batch.put(&main_ks, key, &val);
                            main_model.insert(key.clone(), val);
                        }
                    }
                }
                if let Some(ephem) = &ephem_ks {
                    let key = &keys[rng.below(keys.len())];
                    let val = format!("ep-{step}-{pad}").into_bytes();
                    batch.put(ephem, key, &val);
                    ephem_model.insert(key.clone(), val);
                }
                engine.write(&batch).unwrap();
                auto_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            80..=84 => {
                // Snapshot
                if snapshots.len() < 4 {
                    snapshots.push((engine.snapshot(), main_model.clone(), aux_model.clone()));
                }
            }
            85..=89 => {
                // Flush
                engine.flush().unwrap();
                explicit_rotations += engine.core.cohorts.current_epoch() - rot_before;
            }
            90..=93 => {
                // Compact
                let mut ws = MergeWorkspace::new();
                let _ = engine.compact(&mut ws).unwrap();
            }
            94..=96 => {
                // Drop and recreate ephemeral keyspace
                if let Some(old) = ephem_ks.take() {
                    assert!(engine.drop_keyspace("ephem").unwrap());
                    assert_eq!(
                        old.get(&keys[0]).unwrap_err().kind(),
                        ErrorKind::KeyspaceDropped
                    );
                    ephem_model.clear();
                } else {
                    ephem_ks = Some(open_rule(&engine, "ephem", rule));
                }
            }
            _ => {
                // Checkpoint and reopen at a different K
                engine.checkpoint().unwrap();
                // Verify held snapshots before closing.
                for (snap, mm, am) in snapshots.drain(..) {
                    let mut r = snap.reader();
                    check_reader_against_model(&mut r, &main_ks, &mm, &keys, &prefixes, &mut rng);
                    check_reader_against_model(&mut r, &aux_ks, &am, &keys, &prefixes, &mut rng);
                }
                drop((main_ks, aux_ks, ephem_ks.take()));
                engine.close().unwrap();

                let next_k = if op % 2 == 0 { reopen_k } else { k };
                engine = Engine::open(&dir, opts(next_k)).unwrap();
                main_ks = open_rule(&engine, "main", rule);
                aux_ks = open_rule(&engine, "aux", rule);
                if engine.keyspaces().iter().any(|n| n == "ephem") {
                    ephem_ks = Some(open_rule(&engine, "ephem", rule));
                }
            }
        }

        // Verify latest-state reader periodically.
        if op % 5 == 0 {
            let mut reader = engine.reader();
            check_reader_against_model(
                &mut reader,
                &main_ks,
                &main_model,
                &keys,
                &prefixes,
                &mut rng,
            );
            check_reader_against_model(
                &mut reader,
                &aux_ks,
                &aux_model,
                &keys,
                &prefixes,
                &mut rng,
            );
            if let Some(ephem) = &ephem_ks {
                check_reader_against_model(
                    &mut reader,
                    ephem,
                    &ephem_model,
                    &keys,
                    &prefixes,
                    &mut rng,
                );
            }
        }
    }

    // Confirm the run crossed automatic rotations (not only explicit flushes).
    assert!(
        auto_rotations >= 2,
        "oracle at K={k} rule={rule:?} saw only {auto_rotations} auto rotations (explicit={explicit_rotations})"
    );

    // Final verification of latest state, snapshots, flush, compaction and reopen.
    for (snap, mm, am) in snapshots.drain(..) {
        let mut r = snap.reader();
        check_reader_against_model(&mut r, &main_ks, &mm, &keys, &prefixes, &mut rng);
        check_reader_against_model(&mut r, &aux_ks, &am, &keys, &prefixes, &mut rng);
    }
    engine.flush().unwrap();
    let mut ws = MergeWorkspace::new();
    while engine.compact(&mut ws).unwrap().is_some() {}
    {
        let mut reader = engine.reader();
        check_reader_against_model(
            &mut reader,
            &main_ks,
            &main_model,
            &keys,
            &prefixes,
            &mut rng,
        );
        check_reader_against_model(&mut reader, &aux_ks, &aux_model, &keys, &prefixes, &mut rng);
    }
    engine.checkpoint().unwrap();
    drop((main_ks, aux_ks, ephem_ks));
    engine.close().unwrap();

    let final_engine = Engine::open(&dir, opts(reopen_k)).unwrap();
    // Reopen with a different rule too (WholeKey) and verify full recovery.
    let final_main = final_engine
        .keyspace_with("main", PartitionKey::WholeKey)
        .unwrap();
    let final_aux = final_engine.keyspace("aux").unwrap();
    let mut reader = final_engine.reader();
    check_reader_against_model(
        &mut reader,
        &final_main,
        &main_model,
        &keys,
        &prefixes,
        &mut rng,
    );
    check_reader_against_model(
        &mut reader,
        &final_aux,
        &aux_model,
        &keys,
        &prefixes,
        &mut rng,
    );
    drop((reader, final_main, final_aux));
    final_engine.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn model_oracle_matches_across_partition_counts_and_rules() {
    let rules = [
        None,
        Some(PartitionKey::Prefix(4)),
        Some(PartitionKey::Until(b':')),
        Some(PartitionKey::WholeKey),
        Some(PartitionKey::Custom(custom_second_colon)),
    ];
    for &(k, reopen_k) in &[(1, 4), (4, 8), (8, 1)] {
        for (idx, &rule) in rules.iter().enumerate() {
            let seed = ((k as u64) << 16) ^ (((idx as u64) + 1) * 0x9e37_79b9);
            run_oracle_case(k, reopen_k, rule, seed);
        }
    }
}

#[test]
fn skewed_single_partition_flushes_at_memtable_size() {
    let budget = 16 << 10;
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        memtable_size: budget,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("skew", PartitionKey::Until(b':'))
        .unwrap();
    let val = vec![b's'; 166]; // 1 prefix + 9 key + 166 val + 80 overhead = 256 B
    for i in 0..64u32 {
        let key = format!("hot:k{i:04}");
        ks.put(key.as_bytes(), &val).unwrap();
    }
    // Exactly 16 KiB charged on one partition must not have rotated early.
    assert_eq!(engine.engine_stats().flushes, 0);
    assert_eq!(engine.core.cohorts.current_epoch(), 0);
    assert_eq!(engine.engine_stats().active.charged, budget);

    // One more record crosses `memtable_size` and triggers the first rotation.
    ks.put(b"hot:k0064", &val).unwrap();
    assert_eq!(engine.core.cohorts.current_epoch(), 1);

    // Write 3 full memtables total plus a small tail.
    for i in 65..200u32 {
        let key = format!("hot:k{i:04}");
        ks.put(key.as_bytes(), &val).unwrap();
    }
    assert_eq!(engine.core.cohorts.current_epoch(), 3);
    engine.flush().unwrap();
    // The flusher may take two frozen tables in one job, so count tables:
    // three rotated at `memtable_size`, then the tail.
    assert_eq!(engine.core.read_shared().flush_totals.tables, 4);
    for i in 0..200u32 {
        let key = format!("hot:k{i:04}");
        assert_eq!(
            ks.get(key.as_bytes()).unwrap().as_deref(),
            Some(val.as_slice())
        );
    }
}

#[test]
fn spread_writes_across_k_partitions_produce_one_flush_per_memtable_size() {
    let budget = 16 << 10;
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        memtable_size: budget,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("spread", PartitionKey::Until(b':'))
        .unwrap();
    let groups = distinct_partition_keys(&ks, 8, |i| format!("g{i:02}:").into_bytes());
    // Write 3 rounds of just over 1 * memtable_size each, spread evenly across
    // all 8 partitions (~2 KiB per partition per round, well below each
    // partition's 16 KiB local cap). Letting the flusher drain between rounds
    // proves each memtable_size of total data produces exactly one flush, not K.
    let val = vec![b'x'; 165]; // 1 prefix + 9 key + 165 val + 80 overhead = 255 B
    let per_round = 66u32; // ~16.8 KiB > 16 KiB budget
    let mut next_id = 0u32;
    for round in 1..=3u64 {
        for _ in 0..per_round {
            let (_, prefix) = &groups[(next_id as usize) % groups.len()];
            let mut key = prefix.clone();
            key.extend_from_slice(format!("k{next_id:04}").as_bytes());
            ks.put(&key, &val).unwrap();
            next_id += 1;
        }
        assert_eq!(
            engine.core.cohorts.current_epoch(),
            round,
            "round {round} should trigger one coordinated rotation across 8 partitions"
        );
        crate::test_support::wait_until(|| !engine.core.cohorts.has_frozen());
        assert_eq!(engine.engine_stats().flushes, round);
    }
    engine.flush().unwrap();
    let stats = engine.engine_stats();
    assert_eq!(
        stats.flushes, 4,
        "3 automatic flushes plus 1 tail flush, not K per memtable_size"
    );
    assert_eq!(
        stats.used,
        stats.memtable_bytes
            + stats.run_bytes
            + stats.held_bytes
            + stats.snapshot_bytes
            + stats.pool_reserve_bytes
            + stats.pool_unaccounted_bytes
            + stats.build_output_bytes
            + stats.build_workspace_bytes
            + stats.directory_bytes
            + stats.reader_bytes
    );
    for i in 0..next_id {
        let (_, prefix) = &groups[(i as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("k{i:04}").as_bytes());
        assert_eq!(ks.get(&key).unwrap().as_deref(), Some(val.as_slice()));
    }
}

#[test]
fn paused_flusher_stops_writers_at_max_frozen_cohorts() {
    let budget = 4 << 10;
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        memtable_size: budget,
        max_frozen_memtables: 2,
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine
        .keyspace_with("cohorts", PartitionKey::Until(b':'))
        .unwrap();
    let groups = distinct_partition_keys(&ks, 8, |i| format!("c{i:02}:").into_bytes());
    let val = vec![b'c'; 200]; // ~290 B charged -> ~14 records per 4 KiB cohort

    let started = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let (s, r) = (Arc::clone(&started), Arc::clone(&resume));
    *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
        s.wait();
        r.wait();
    }));

    let mut next_id = 0u32;
    let mut put_next = |ks: &Keyspace| {
        let (_, prefix) = &groups[(next_id as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("r{next_id:04}").as_bytes());
        ks.put(&key, &val).unwrap();
        next_id += 1;
    };

    // Fill until cohort 1 freezes; flusher pauses inside `before_flush_build`.
    while engine.core.cohorts.current_epoch() < 1 {
        put_next(&ks);
    }
    started.wait();
    assert_eq!(engine.core.cohorts.visible().len(), 1);
    assert!(
        engine.engine_stats().frozen_tables > 1,
        "cohort 1 should freeze multiple partitions together"
    );

    // Fill until cohort 2 freezes: allowed because MAX_FROZEN_MEMTABLES counts
    // cohorts (2), not individual frozen tables (up to 16).
    while engine.core.cohorts.current_epoch() < 2 {
        put_next(&ks);
    }
    assert_eq!(engine.core.cohorts.visible().len(), 2);
    assert!(engine.engine_stats().frozen_tables >= 4);

    // Spawn a writer that writes enough records to require cohort 3 and must block.
    std::thread::scope(|scope| {
        let (done_tx, done_rx) = mpsc::channel();
        let ks_ref = &ks;
        let groups_ref = &groups;
        let val_ref = &val;
        let start_id = next_id;
        let writer = scope.spawn(move || {
            for id in start_id..start_id + 20 {
                let (_, prefix) = &groups_ref[(id as usize) % groups_ref.len()];
                let mut key = prefix.clone();
                key.extend_from_slice(format!("r{id:04}").as_bytes());
                ks_ref.put(&key, val_ref).unwrap();
            }
            done_tx.send(()).unwrap();
        });
        crate::test_support::wait_until(|| engine.core.cohorts.waits.load(Ordering::SeqCst) >= 1);
        assert_eq!(engine.core.cohorts.visible().len(), 2);
        assert!(done_rx.try_recv().is_err());

        resume.wait();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        writer.join().unwrap();
    });
    next_id += 20;

    engine.flush().unwrap();
    assert_eq!(engine.core.cohorts.visible().len(), 0);
    assert_eq!(engine.engine_stats().frozen_tables, 0);
    for id in 0..next_id {
        let (_, prefix) = &groups[(id as usize) % groups.len()];
        let mut key = prefix.clone();
        key.extend_from_slice(format!("r{id:04}").as_bytes());
        assert_eq!(ks.get(&key).unwrap().as_deref(), Some(val.as_slice()));
    }
}

#[test]
fn idle_engine_freezes_and_flushes_nothing() {
    let engine = Engine::in_memory(Options {
        partitions: Some(8),
        ..Options::default()
    })
    .unwrap();
    let _plain = engine.keyspace("plain").unwrap();
    let _part = engine
        .keyspace_with("part", PartitionKey::Until(b':'))
        .unwrap();
    let _snap = engine.snapshot();
    let report = engine.flush().unwrap();
    assert_eq!(report.tables, 0);
    assert_eq!(report.runs, 0);
    let stats = engine.engine_stats();
    assert_eq!(stats.flushes, 0);
    assert_eq!(stats.frozen_tables, 0);
    assert_eq!(stats.runs, 0);
    assert_eq!(stats.active.charged, 0);
    assert_eq!(stats.pool_in_use_bytes, 0);
    assert_eq!(engine.core.cohorts.visible().len(), 0);
    assert_eq!(engine.core.cohorts.current_epoch(), 0);
}

#[test]
fn level0_shape_matches_between_k1_and_k8() {
    let run = |k: usize| {
        let engine = Engine::in_memory(Options {
            partitions: Some(k),
            memtable_size: 16 << 10,
            target_run_len: 8 << 10,
            compression: Compression::Uncompressed,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine
            .keyspace_with("shape", PartitionKey::Until(b':'))
            .unwrap();
        // Establish 3 disjoint L1 runs so flush cuts exercise L1 boundaries too.
        for band in ["a", "m", "z"] {
            for i in 0..20u32 {
                ks.put(format!("{band}{i:02}:seed").as_bytes(), &[b'0'; 200])
                    .unwrap();
            }
            engine.flush().unwrap();
            let mut ws = MergeWorkspace::new();
            while engine.compact(&mut ws).unwrap().is_some() {}
        }
        assert_eq!(engine.engine_stats().level0_runs, 0);

        // Write the exact same 300 records (~76 KiB = ~4.75x memtable_size)
        // spread across 16 groups so K=8 spans all partitions.
        let val = vec![b'v'; 165];
        for i in 0..300u32 {
            let key = format!("g{:02}:k{i:04}", i % 16);
            ks.put(key.as_bytes(), &val).unwrap();
        }
        engine.flush().unwrap();
        let stats = engine.engine_stats();
        for i in 0..300u32 {
            let key = format!("g{:02}:k{i:04}", i % 16);
            assert_eq!(
                ks.get(key.as_bytes()).unwrap().as_deref(),
                Some(val.as_slice())
            );
        }
        (stats.level0_runs, stats.level0_flushes)
    };

    let (runs_1, flushes_1) = run(1);
    let (runs_8, flushes_8) = run(8);
    assert!(
        runs_1.abs_diff(runs_8) <= 1,
        "level-0 runs diverged: K=1 had {runs_1} ({flushes_1} flushes), K=8 had {runs_8} ({flushes_8} flushes)"
    );
    assert!(
        flushes_1.abs_diff(flushes_8) <= 1,
        "level-0 flushes diverged: K=1 had {flushes_1}, K=8 had {flushes_8}"
    );
}
