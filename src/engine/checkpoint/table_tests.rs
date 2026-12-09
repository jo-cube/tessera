//! Checkpoints of unflushed memtables through table files.

use super::tests::{every_keyspace, manifest, manual, scratch, state};
use super::*;
use crate::engine::{Engine, ErrorKind};

/// Each live keyspace's run IDs, the frozen tables and the memtable bytes:
/// what a checkpoint must leave as it was.
fn live_shape(engine: &Engine) -> (Vec<(u32, Vec<u128>)>, usize, usize) {
    let runs = engine
        .core
        .read_shared()
        .keyspaces
        .iter()
        .map(|(&id, space)| (id, space.runs.iter().map(|run| run.id).collect()))
        .collect();
    let stats = engine.engine_stats();
    (runs, stats.frozen_tables, stats.memtable_bytes)
}

fn table_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(dir.join(TABLES))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn partitions(count: usize) -> Options {
    Options {
        partitions: Some(count),
        max_frozen_memtables: 2,
        ..manual()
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
    let pause = engine.core.cohorts.pause_worker();
    a.put(&1u32.to_be_bytes(), b"frozen").unwrap();
    a.delete(&2u32.to_be_bytes()).unwrap();
    b.put(b"x", b"frozen").unwrap();
    doomed.put(b"d", b"frozen").unwrap();
    drop(engine.core.begin_flush().unwrap());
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
    std::mem::forget(core.cohorts.pause_worker());
    let recovered = Engine::start(core, &partitions(3), None, None).unwrap();
    assert_eq!(recovered.keyspaces(), ["a", "b"]);
    assert_eq!(every_keyspace(&recovered), expected);
    let cohorts = recovered.core.cohorts.visible();
    let ids: Vec<_> = cohorts.iter().map(|cohort| cohort.id).collect();
    assert_eq!(ids, [tables[0].cohort, tables[1].cohort]);
    drop(cohorts);
    recovered.checkpoint_to(&dir).unwrap();
    assert_eq!(manifest(&dir).tables, tables);
    drop(recovered.core.cohorts.pause_worker());
    recovered.flush().unwrap();
    assert_eq!(recovered.engine_stats().frozen_tables, 0);
    assert_eq!(every_keyspace(&recovered), expected);
    recovered.checkpoint_to(&dir).unwrap();
    assert!(manifest(&dir).tables.is_empty());
    recovered.close().unwrap();
    let reopened = Engine::open(&dir, manual()).unwrap();
    assert_eq!(every_keyspace(&reopened), expected);
    reopened.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// A cohort's later checkpoints reuse its earlier files and add one with
/// only the records written since; with no writes they add nothing.
#[test]
fn checkpoints_write_only_the_records_changed_since_the_previous_one() {
    let dir = scratch("tables-incremental");
    let engine = Engine::in_memory(manual()).unwrap();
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
    assert_eq!(second.bytes_reused, one[0].len);
    assert!(second.bytes_written < first.bytes_written / 10);

    let third = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(manifest(&dir).tables, two);
    assert_eq!(third.bytes_reused, two[0].len + two[1].len);
    assert_eq!(table_files(&dir).len(), 2);

    let expected = state(&engine);
    let recovered = Engine::open(&dir, manual()).unwrap();
    assert_eq!(state(&recovered), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Once its cohort is flushed, a table file leaves the manifest, and the
/// commit after that removes it.
#[test]
fn table_files_are_collected_once_their_cohort_is_flushed() {
    let dir = scratch("tables-collected");
    let engine = Engine::in_memory(manual()).unwrap();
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
    let recovered = Engine::open(&dir, manual()).unwrap();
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
    for (crash, committed) in [
        (Crash::BeforeManifestSync, false),
        (Crash::BeforeRename, false),
        (Crash::AfterRename, true),
        (Crash::BeforeReclaim, true),
    ] {
        let dir = scratch(&format!("tables-{crash:?}"));
        let engine = Engine::in_memory(manual()).unwrap();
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
        CRASH_AT.with(|at| at.set(Some(crash)));
        let error = engine.checkpoint_to(&dir).unwrap_err();
        CRASH_AT.with(|at| at.set(None));
        assert_eq!(error.checkpoint_committed(), committed, "{crash:?}");

        let recovered = Engine::open(&dir, manual()).unwrap();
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
            .map(|t| run_name(t.id))
            .collect();
        listed.sort();
        listed.dedup();
        assert_eq!(table_files(&dir), listed, "{crash:?}");
        let mut final_state = expected.clone();
        final_state.push((b"after".to_vec(), b"reopen".to_vec()));
        final_state.sort();
        recovered.close().unwrap();
        let reopened = Engine::open(&dir, manual()).unwrap();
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

/// A table file that is missing, of another length, or with any byte
/// changed fails recovery as corruption.
#[test]
fn a_damaged_table_file_is_rejected_as_corruption() {
    let dir = scratch("tables-damaged");
    let engine = Engine::in_memory(manual()).unwrap();
    for i in 0..20u32 {
        engine.ks().put(&i.to_be_bytes(), b"value").unwrap();
    }
    engine.ks().delete(&3u32.to_be_bytes()).unwrap();
    engine.checkpoint_to(&dir).unwrap();
    let entry = manifest(&dir).tables.remove(0);
    let path = dir.join(TABLES).join(run_name(entry.id));
    let original = fs::read(&path).unwrap();
    let rejected = |bytes: Option<&[u8]>, case: &str| {
        match bytes {
            Some(bytes) => fs::write(&path, bytes).unwrap(),
            None => fs::remove_file(&path).unwrap(),
        }
        let error = Engine::open(&dir, manual()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption, "{case}: {error}");
    };
    rejected(None, "missing");
    rejected(Some(&original[..original.len() - 1]), "truncated");
    let mut longer = original.clone();
    longer.push(0);
    rejected(Some(&longer), "extended");
    for at in [
        0,
        9,
        30,
        44,
        52,
        56,
        60,
        64,
        original.len() / 2,
        original.len() - 5,
    ] {
        let mut damaged = original.clone();
        damaged[at] ^= 0x10;
        rejected(Some(&damaged), &format!("byte {at}"));
    }
    fs::write(&path, &original).unwrap();
    let recovered = Engine::open(&dir, manual()).unwrap();
    assert_eq!(state(&recovered), state(&engine));
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Decoding checks framing and ranges even when the checksums match.
#[test]
fn table_records_outside_their_range_or_framing_are_table_damage() {
    let table = {
        let mut table = crate::memtable::Memtable::new(1 << 20, None);
        table.put(b"\x00a", 5, b"one").unwrap();
        table.delete(b"\x00b", 6).unwrap();
        table.freeze()
    };
    let encode = |(from, to)| {
        let mut bytes = Vec::new();
        let entry = encode_table(&mut bytes, 1, 2, (from, to), table.iter()).unwrap();
        (bytes, entry)
    };
    let (bytes, entry) = encode((4, 6));
    assert_eq!(entry.records, 2);
    assert_eq!(entry.len, bytes.len() as u64);
    let records = decode_table(&bytes, &entry).unwrap();
    assert_eq!(records.iter().map(|r| r.seq).collect::<Vec<_>>(), [5, 6]);
    let resealed = |change: &dyn Fn(&mut Vec<u8>)| {
        let mut damaged = bytes.clone();
        change(&mut damaged);
        let end = damaged.len() - 4;
        let sum = crc(&[&damaged[..end]]);
        damaged[end..].copy_from_slice(&sum.to_le_bytes());
        let entry = TableEntry {
            sum,
            ..entry.clone()
        };
        decode_table(&damaged, &entry).map(|records| records.len())
    };
    // The first record's sequence number above the range, then at its
    // lower bound; a tombstone with a value; a sequence number repeated; a
    // count that disagrees; a header naming another cohort.
    for (at, value) in [(64, 7u64), (64, 4)] {
        let damaged = resealed(&|bytes| bytes[at..at + 8].copy_from_slice(&value.to_le_bytes()));
        assert_eq!(damaged.unwrap_err(), Damage::Table, "seq {value}");
    }
    let second = 56 + 16 + 2 + 3;
    assert_eq!(
        resealed(&|bytes| bytes[second + 4] = 1).unwrap_err(),
        Damage::Table
    );
    let repeated = |bytes: &mut Vec<u8>| bytes[second + 8] = 5;
    assert_eq!(resealed(&repeated).unwrap_err(), Damage::Table);
    let count = bytes.len() - 12;
    assert_eq!(
        resealed(&|bytes| bytes[count] = 3).unwrap_err(),
        Damage::Table
    );
    assert_eq!(
        resealed(&|bytes| bytes[24] ^= 1).unwrap_err(),
        Damage::Table
    );
}

/// Once the ID counter starts a fresh namespace, a later checkpoint still
/// lists earlier table files below its next ID.
#[test]
fn table_files_stay_below_the_next_id_after_the_counter_rolls_over() {
    let dir = scratch("tables-rollover");
    let engine = Engine::in_memory(manual()).unwrap();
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
    let recovered = Engine::open(&dir, manual()).unwrap();
    assert_eq!(state(&recovered), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}
