//! Checkpoints of unflushed memtables through table files.

use super::tests::{CRASHES, crash_at, every_keyspace, manifest, scratch, state};
use super::*;
use crate::engine::Engine;

/// Each live keyspace's run IDs, the frozen tables and the memtable bytes:
/// what a checkpoint must leave as it was.
fn live_shape(engine: &Engine) -> (Vec<(u32, Vec<u128>)>, usize, usize) {
    let runs = engine
        .core
        .read_shared()
        .keyspaces
        .keys()
        .map(|&id| {
            let ids = {
                let pool = &engine.core.waves;
                pool.picture(id)
                    .into_iter()
                    .flat_map(|p| p.packed_runs())
                    .map(|r| r.checkpoint(new_run_id).0)
                    .collect()
            };
            (id, ids)
        })
        .collect();
    let stats = engine.engine_stats();
    (runs, stats.frozen_tables, stats.memtable_bytes)
}

fn table_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(dir.join(DATA))
        .unwrap()
        .map(|entry| entry.unwrap())
        .filter(|entry| fs::read(entry.path()).unwrap().starts_with(b"TSRTBL"))
        .map(|entry| entry.file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn partitions(count: usize) -> Options {
    Options {
        partitions: Some(count),
        ..Options::default()
    }
}

/// Puts and deletes in runs, a frozen cohort and the active tables of
/// several keyspaces, one of them dropped: the checkpoint changes no run,
/// table or charge, and recovery, under another partition count, holds
/// the same records, before and after it flushes the unflushed ones. Until
/// then, the recovered cohorts keep their table files: a checkpoint lists
/// them again and writes none.
#[test]
fn a_checkpoint_flushes_nothing_and_recovers_unflushed_records() {
    let dir = scratch("tables-unflushed");
    let engine = Engine::in_memory(partitions(4)).unwrap();
    let a = engine.keyspace("a").unwrap();
    let b = engine.keyspace("b").unwrap();
    let doomed = engine.keyspace("doomed").unwrap();
    for i in 0..50u32 {
        a.put(&i.to_be_bytes(), b"run").unwrap();
    }
    engine.flush().unwrap();
    let pause = engine.core.waves.hooks.pause_flushes();
    a.put(&1u32.to_be_bytes(), b"frozen").unwrap();
    a.delete(&2u32.to_be_bytes()).unwrap();
    b.put(b"x", b"frozen").unwrap();
    doomed.put(b"d", b"frozen").unwrap();
    engine.core.rotate_all(None, 0, true);
    a.put(&3u32.to_be_bytes(), b"active").unwrap();
    a.delete(&1u32.to_be_bytes()).unwrap();
    b.delete(b"x").unwrap();
    b.put(b"y", b"active").unwrap();
    doomed.put(b"e", b"active").unwrap();
    assert!(engine.drop_keyspace("doomed").unwrap());
    let expected = every_keyspace(&engine);
    let before = live_shape(&engine);
    let runs: usize = before.0.iter().map(|(_, runs)| runs.len()).sum();

    let report = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(live_shape(&engine), before);
    assert_eq!(report.runs_written, runs);
    let tables = manifest(&dir).tables;
    assert_eq!(tables.len(), 2, "the frozen cohort's and the active one's");
    assert_ne!(tables[0].cohort, tables[1].cohort);
    // Three frozen and four active records; the dropped keyspace's are left out.
    assert_eq!(tables.iter().map(|t| t.records).sum::<u64>(), 7);
    drop(pause);

    let (core, _) = recover(&dir, &partitions(3)).unwrap().unwrap();
    // Held until resumed below, so the recovered cohorts stay unflushed.
    std::mem::forget(core.waves.hooks.pause_flushes());
    let recovered = Engine::start(core, &partitions(3), None, None).unwrap();
    assert_eq!(recovered.keyspaces(), ["a", "b"]);
    assert_eq!(every_keyspace(&recovered), expected);
    let cohorts = recovered.core.cohorts.visible();
    let ids: Vec<_> = cohorts.iter().map(|cohort| cohort.id).collect();
    assert_eq!(ids, [tables[0].cohort, tables[1].cohort]);
    drop(cohorts);
    recovered.checkpoint_to(&dir).unwrap();
    assert_eq!(manifest(&dir).tables, tables);
    drop(recovered.core.waves.hooks.pause_flushes());
    recovered.flush().unwrap();
    assert_eq!(recovered.engine_stats().frozen_tables, 0);
    assert_eq!(every_keyspace(&recovered), expected);
    recovered.checkpoint_to(&dir).unwrap();
    assert!(manifest(&dir).tables.is_empty());
    recovered.close().unwrap();
    let reopened = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(every_keyspace(&reopened), expected);
    reopened.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// A cohort's later checkpoints reuse its earlier files and add one with
/// only the records written since; with no writes they add nothing.
#[test]
fn checkpoints_write_only_the_records_changed_since_the_previous_one() {
    let dir = scratch("tables-incremental");
    let engine = Engine::in_memory(Options::default()).unwrap();
    for i in 0..200u32 {
        engine.ks().put(&i.to_be_bytes(), &[7; 100]).unwrap();
    }
    let first = engine.checkpoint_to(&dir).unwrap();
    let one = manifest(&dir).tables;
    assert_eq!(one.len(), 1);
    assert_eq!((one[0].from, one[0].records), (0, 200));
    assert_eq!(first.records, 200);

    engine.ks().put(&5u32.to_be_bytes(), b"new").unwrap();
    engine.ks().delete(&6u32.to_be_bytes()).unwrap();
    engine.ks().put(&1000u32.to_be_bytes(), b"added").unwrap();
    let second = engine.checkpoint_to(&dir).unwrap();
    let two = manifest(&dir).tables;
    assert_eq!(two.len(), 2);
    assert_eq!(two[0], one[0]);
    assert_eq!((two[1].cohort, two[1].from), (one[0].cohort, one[0].to));
    assert_eq!(two[1].records, 3);
    assert_eq!(second.records, 203, "with those of the reused file");
    assert_eq!(second.bytes_reused, one[0].len);
    assert!(second.bytes_written < first.bytes_written / 10);

    let third = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(manifest(&dir).tables, two);
    assert_eq!(third.bytes_reused, two[0].len + two[1].len);
    assert_eq!(table_files(&dir).len(), 2);

    let expected = state(&engine);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn table_headers_preserve_the_full_sequence_and_length_ranges() {
    let key = vec![7; 1 << 16];
    let value = vec![9; 1 << 14];
    let distance = u64::from(u32::MAX);
    for (k, v, back, header) in [
        (key.len() - 1, value.len() - 1, distance, 8),
        (key.len(), 1, 0, 16),
        (1, value.len(), 0, 16),
        (1, 1, distance + 1, 16),
    ] {
        let mut bytes = vec![];
        let record = crate::memtable::Record {
            key: &key[..k],
            seq: u64::MAX - back,
            value: crate::block::Value::Bytes(&value[..v]),
        };
        let entry = encode_table(&mut bytes, 1, 2, (0, u64::MAX), |write| write(record)).unwrap();
        assert_eq!(bytes.len(), 56 + header + k + v + 16);
        let decoded = decode_table(&bytes, &entry).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].key, record.key);
        assert_eq!(decoded[0].value, record.value);
        assert_eq!(decoded[0].seq, record.seq);
    }
}

/// Once its cohort is flushed, a table file leaves the manifest, and the
/// commit after that removes it.
#[test]
fn table_files_are_collected_once_their_cohort_is_flushed() {
    let dir = scratch("tables-collected");
    let engine = Engine::in_memory(Options::default()).unwrap();
    for i in 0..10u32 {
        engine.ks().put(&i.to_be_bytes(), b"value").unwrap();
    }
    engine.checkpoint_to(&dir).unwrap();
    let written = table_files(&dir);
    assert_eq!(written.len(), 1);
    engine.flush().unwrap();
    let flushed = engine.checkpoint_to(&dir).unwrap();
    assert!(manifest(&dir).tables.is_empty());
    assert_eq!(flushed.runs_written, 1);
    assert_eq!(table_files(&dir), written, "the previous commit lists it");
    engine.checkpoint_to(&dir).unwrap();
    assert!(table_files(&dir).is_empty());
    let expected = state(&engine);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// A crash while a checkpoint adds to a cohort's table files leaves the
/// previous checkpoint before the rename and the new one after it. A
/// checkpoint from the recovered engine then keeps only its own and the
/// previous commit's files.
#[test]
fn a_crash_between_two_checkpoints_recovers_one_of_them() {
    for (crash, committed) in CRASHES {
        let dir = scratch(&format!("tables-{crash:?}"));
        let engine = Engine::in_memory(Options::default()).unwrap();
        for i in 0..100u32 {
            engine.ks().put(&i.to_be_bytes(), b"old").unwrap();
        }
        engine.checkpoint_to(&dir).unwrap();
        let old = state(&engine);
        for i in 0..100u32 {
            engine.ks().put(&i.to_be_bytes(), b"new").unwrap();
        }
        engine.ks().delete(&7u32.to_be_bytes()).unwrap();
        let new = state(&engine);
        let error = crash_at(&dir, crash, || engine.checkpoint_to(&dir)).unwrap_err();
        assert_eq!(error.checkpoint_committed(), committed, "{crash:?}");

        let recovered = Engine::open(&dir, Options::default()).unwrap();
        let expected = if committed { &new } else { &old };
        assert_eq!(&state(&recovered), expected, "{crash:?}");
        recovered.ks().put(b"after", b"reopen").unwrap();
        recovered.checkpoint().unwrap();
        let current = manifest(&dir);
        let previous = previous_manifest(&dir, &current);
        let mut listed: Vec<_> = current
            .tables
            .iter()
            .chain(&previous.tables)
            .map(|t| format!("{:032x}", t.id))
            .collect();
        listed.sort();
        listed.dedup();
        assert_eq!(table_files(&dir), listed, "{crash:?}");
        let mut final_state = expected.clone();
        final_state.push((b"after".to_vec(), b"reopen".to_vec()));
        final_state.sort();
        recovered.close().unwrap();
        let reopened = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(state(&reopened), final_state, "{crash:?}");
        reopened.close().unwrap();
        fs::remove_dir_all(dir).unwrap();
    }
}

/// The manifest of the generation before `current`'s.
fn previous_manifest(dir: &Path, current: &Manifest) -> Manifest {
    let bytes = fs::read(checkpoint_dir(dir, current.previous).join(MANIFEST)).unwrap();
    Manifest::decode(&bytes).unwrap()
}

/// Once the ID counter starts a fresh namespace, a later checkpoint still
/// lists earlier table files below its next ID.
#[test]
fn table_files_stay_below_the_next_id_after_the_counter_rolls_over() {
    let dir = scratch("tables-rollover");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"before").unwrap();
    {
        // Far ahead of the fresh namespace's first IDs.
        let mut ids = RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner);
        ids.1 = ids.1.max(1 << 40);
    }
    engine.checkpoint_to(&dir).unwrap();
    RUN_IDS.lock().unwrap_or_else(PoisonError::into_inner).1 = u64::MAX;
    // Taken elsewhere in the process, this ID starts the fresh namespace.
    new_run_id();
    engine.ks().put(b"b", b"after").unwrap();
    engine.checkpoint_to(&dir).unwrap();
    let manifest = manifest(&dir);
    assert_eq!(manifest.tables.len(), 2);
    assert!(
        (manifest.tables.iter()).all(|table| (table.id as u64) < manifest.next_run_id),
        "{manifest:?}"
    );
    let expected = state(&engine);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn the_table_count_must_fit_the_records_before_allocation() {
    let mut bytes = vec![];
    let mut entry = encode_table(&mut bytes, 1, 2, (0, u64::MAX), |write| {
        write(crate::memtable::Record {
            key: b"\0k",
            seq: 1,
            value: crate::block::Value::Tombstone,
        })
    })
    .unwrap();
    let trailer = bytes.len() - 16;
    entry.records = u64::MAX;
    bytes[trailer..trailer + 8].copy_from_slice(&entry.records.to_le_bytes());
    entry.sum = checksum(&[&bytes[..trailer + 8]]);
    bytes[trailer + 8..].copy_from_slice(&entry.sum.to_le_bytes());
    assert!(matches!(decode_table(&bytes, &entry), Err(Damage::TABLE)));
}

#[test]
fn a_table_cannot_have_more_records_than_sequence_numbers() {
    let dir = scratch("table-count");
    let engine = Engine::in_memory(partitions(1)).unwrap();
    engine.ks().put(b"k", &[0; 32]).unwrap();
    engine.checkpoint_to(&dir).unwrap();
    let mut image = manifest(&dir);
    image.tables[0].records = 2;
    assert!(matches!(
        Manifest::decode(&image.encode().unwrap()),
        Err(Damage::ORDER)
    ));
    fs::remove_dir_all(dir).unwrap();
}
