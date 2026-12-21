//! Range boundaries and copy conflicts on overlapping checkpoint runs.
use super::*;
use crate::block::Value;
use crate::engine::Engine;
use crate::run::{Codec, RunBuilder};
use crate::test_support::Scratch;
use std::ops::Bound;

fn key(at: u8) -> Vec<u8> {
    match at {
        0 => Vec::new(),
        63 => vec![255],
        _ => vec![at],
    }
}

fn run(conflicts: &[Vec<u8>]) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_raw_block_target(Codec::None, 8192);
    for at in 0..64 {
        let key = key(at);
        for seq in (1..=5).rev() {
            let byte = u8::from(seq == 1 && conflicts.contains(&key));
            builder.add(&key, seq, Value::Bytes(&[byte; 4096])).unwrap();
        }
    }
    builder.finish()
}

fn directory(runs: &[Run<Vec<u8>>]) -> RunDirectory {
    let published: Vec<_> = runs
        .iter()
        .enumerate()
        .map(|(at, run)| {
            Arc::new(Published {
                id: at as u128 + 1,
                checkpoint_crc: OnceLock::new(),
                largest_block: run.largest_block(),
                run: run.clone(),
            })
        })
        .collect();
    RunDirectory::build(&published)
}

fn checkpoint(dir: &Path, runs: &[Run<Vec<u8>>]) -> PathBuf {
    fs::create_dir_all(dir.join(RUNS)).unwrap();
    fs::create_dir_all(checkpoint_dir(dir, 1)).unwrap();
    let mut entries = Vec::new();
    for (at, run) in runs.iter().enumerate() {
        let id = at as u128 + 1;
        let mut bytes = Vec::new();
        super::super::write::run_parts(run, |part| {
            bytes.extend_from_slice(part);
            Ok(())
        })
        .unwrap();
        entries.push(RunEntry {
            dictionary: 0,
            id,
            keyspace: 0,
            level: 0,
            flush: at as u64,
            seq_override: None,
            len: bytes.len() as u64,
            run_len: run.stored_len() as u64,
            sum: crc(&[&bytes]),
            bounds: run.slice().map(|(lo, hi)| (lo.to_vec(), hi.to_vec())),
        });
        fs::write(dir.join(RUNS).join(run_name(id)), bytes).unwrap();
    }
    let manifest = Manifest {
        generation: 1,
        last_seq: 5,
        records: runs.iter().map(|r| r.len() as u64).sum(),
        next_run_id: runs.len() as u64 + 1,
        previous: 0,
        next_keyspace: 1,
        keyspaces: vec![KeyspaceEntry {
            active_dictionary: 0,
            prefix_filter: crate::PrefixFilter::None,
            dictionaries: Vec::new(),
            id: 0,
            name: "data".into(),
            depth: 1,
        }],
        metadata: None,
        catalog: Vec::new(),
        waiting: Vec::new(),
        tables: Vec::new(),
        runs: entries,
    };
    let path = checkpoint_dir(dir, 1).join(MANIFEST);
    fs::write(&path, manifest.encode().unwrap()).unwrap();
    fs::write(dir.join(CURRENT), encode_current(1)).unwrap();
    path
}

fn first_conflict(directory: &RunDirectory, lo: &[u8], hi: Bound<&[u8]>) -> Option<Vec<u8>> {
    let mut workspace = MergeWorkspace::new();
    let mut cursor = MergeCursor::grouped(directory, directory.groups(), &mut workspace);
    cursor.seek_range(lo, hi, None).unwrap();
    while cursor.next_record().unwrap().is_some() {
        match cursor.collapse_copies() {
            Ok(_) => {}
            Err(ReadError::ConflictingCopies(conflict)) => return Some(conflict.key),
            Err(error) => panic!("{error}"),
        }
    }
    None
}

#[test]
fn leveled_overlapping_copies_match_serial_state_at_each_thread_count() {
    let scratch = Scratch::new("copy-range-state");
    let runs = [run(&[]), run(&[])];
    let directory = directory(&runs);
    assert_eq!(directory.group_count(), 2);
    assert_eq!(copy_cuts(&directory, 4).len(), 3);
    checkpoint(&scratch.0, &runs);
    for memory_limit in [None, Some(2 << 20)] {
        for background_threads in [1, 2, 4] {
            let engine = Engine::open(
                &scratch.0,
                Options {
                    background_threads,
                    memory_limit,
                    background_compaction: None,
                    ..Options::default()
                },
            )
            .unwrap();
            let ks = engine.existing_keyspace("data").unwrap().unwrap();
            let snapshot = engine.snapshot();
            let mut reader = snapshot.reader();
            let mut scan = reader.range(&ks, ..);
            for at in 0..64 {
                let (found, value) = scan.next().unwrap().unwrap();
                assert_eq!(found, key(at));
                assert_eq!(value, &[0; 4096]);
            }
            assert!(scan.next().unwrap().is_none());
            drop(scan);
            drop(reader);
            drop(snapshot);
            drop(ks);
            engine.close().unwrap();
        }
    }
}

#[test]
fn leveled_overlapping_copy_conflicts_in_late_and_cut_ranges_match_serial_damage() {
    let clean = run(&[]);
    let cuts = copy_cuts(&directory(&[clean.clone(), clean.clone()]), 4);
    assert_eq!(cuts.len(), 3);
    for conflicts in [vec![key(62)], vec![cuts[0].clone(), cuts[2].clone()]] {
        let scratch = Scratch::new("copy-range-conflicts");
        let runs = [clean.clone(), run(&conflicts)];
        let directory = directory(&runs);
        assert_eq!(copy_cuts(&directory, 4), cuts);
        assert_eq!(
            first_conflict(&directory, &[], Bound::Unbounded),
            Some(conflicts[0].clone())
        );
        if conflicts.len() == 2 {
            // The early conflict belongs only to the range starting at its
            // cut, including the old version after crossing several blocks.
            assert_eq!(
                first_conflict(&directory, &[], Bound::Excluded(&cuts[0])),
                None
            );
            assert_eq!(
                first_conflict(&directory, &cuts[0], Bound::Excluded(&cuts[1])),
                Some(cuts[0].clone())
            );
            assert_eq!(
                first_conflict(&directory, &cuts[2], Bound::Unbounded),
                Some(cuts[2].clone())
            );
            let mut workspace = crate::run::ReadWorkspace::new();
            let versions = {
                let mut cursor = runs[0].cursor(&mut workspace);
                cursor
                    .seek_range(&cuts[0], Bound::Included(&cuts[0]))
                    .unwrap();
                let mut versions = 0;
                while cursor.next_record().unwrap().is_some() {
                    versions += 1;
                }
                versions
            };
            assert_eq!(versions, 5);
            assert!(workspace.blocks_loaded() > 1);
        }
        let path = checkpoint(&scratch.0, &runs);
        for background_threads in [1, 2, 4] {
            let error = load(
                &scratch.0,
                &Options {
                    background_threads,
                    ..Options::default()
                },
            )
            .err()
            .unwrap();
            match error {
                OpenError::Corrupt {
                    path: found,
                    damage,
                } => {
                    assert_eq!(found, path);
                    assert_eq!(damage, Damage::Order);
                }
                error => panic!("{error}"),
            }
        }
    }
}

#[test]
fn copy_cuts_respect_slices_and_keep_small_inputs_serial() {
    let full = run(&[]);
    let mut sliced = full.clone();
    sliced.restore_slice(key(20), key(40)).unwrap();
    let sliced_directory = directory(&[sliced.clone(), sliced]);
    for cut in copy_cuts(&sliced_directory, 4) {
        assert!(cut >= key(20) && cut <= key(40));
    }
    let mut builder = RunBuilder::new(Codec::None);
    builder.add(b"small", 1, Value::Bytes(b"value")).unwrap();
    let small = builder.finish();
    assert!(copy_cuts(&directory(&[small.clone(), small]), 4).is_empty());
    assert!(copy_cuts(&directory(&[full.clone(), full]), 1).is_empty());
}

#[test]
fn recovery_parallelism_has_a_cpu_floor_without_a_memory_limit() {
    for cpus in [1, 2, 4, 8] {
        for background_threads in [1, 2, 4, 8] {
            let mut options = Options {
                background_threads,
                ..Options::default()
            };
            assert_eq!(
                validation_threads(&options, cpus),
                background_threads.max(cpus.min(4))
            );
            options.memory_limit = Some(2 << 20);
            assert_eq!(validation_threads(&options, cpus), 1);
        }
    }
    let options = Options {
        background_threads: 1,
        ..Options::default()
    };
    let full = run(&[]);
    let directory = directory(&[full.clone(), full]);
    assert_eq!(
        copy_cuts(&directory, validation_threads(&options, 4)).len(),
        3
    );
}

/// Files are read in parallel but reported in order: every result up to the
/// lowest failing file's is present, whichever worker finished first.
#[test]
fn recovery_reads_files_in_parallel_and_reports_them_in_order() {
    let path = Path::new("manifest");
    let items: Vec<usize> = (0..40).collect();
    for threads in [1, 4] {
        let read = |&at: &usize| match at {
            13 | 29 => Err(corrupt(path, Damage::Order)),
            _ => Ok(at * 2),
        };
        let results = read_in_order(&items, threads, path, read).unwrap();
        assert_eq!(results.len(), items.len());
        for (at, result) in results.iter().enumerate().take(13) {
            assert_eq!(result.as_ref().unwrap().as_ref().unwrap(), &(at * 2));
        }
        assert!(results[13].as_ref().unwrap().is_err(), "threads={threads}");
    }
}

#[test]
fn spawn_failure_during_recovery_returns_io_without_panicking() {
    let scratch = Scratch::new("recovery-spawn-failure");
    let waves = crate::engine::waves::enabled();
    if waves {
        let engine = Engine::in_memory(Options::default()).unwrap();
        let ks = engine.keyspace("data").unwrap();
        for at in 0..64 {
            ks.put(&key(at), &[0; 4096]).unwrap();
            if at % 13 == 12 {
                engine.flush().unwrap();
            }
        }
        engine.flush().unwrap();
        assert_eq!(engine.checkpoint_to(&scratch.0).unwrap().runs, 5);
    } else {
        let runs: Vec<_> = (0..5).map(|_| run(&[])).collect();
        checkpoint(&scratch.0, &runs);
    }
    let options = Options {
        background_threads: 4,
        background_compaction: None,
        ..Options::default()
    };
    // Spawns 0..4 start the workers that read the 5 run files;
    // spawns 4..8 validate copy ranges across the 4 cut segments.
    // The catalog validates ordering directly and has no copy workers.
    let failures: &[usize] = if waves { &[0, 1] } else { &[0, 1, 4, 5] };
    for &fail_at in failures {
        FAIL_SPAWN.with(|fail| fail.set(Some(fail_at)));
        let error = Engine::open(&scratch.0, options).unwrap_err();
        assert_eq!(
            error.kind(),
            crate::engine::ErrorKind::Io,
            "fail_at={fail_at}: {error}"
        );
        FAIL_SPAWN.with(|fail| assert_eq!(fail.get(), None, "spawn {fail_at} was not reached"));
    }
    // Failed opens leave the checkpoint intact and openable.
    let engine = Engine::open(&scratch.0, options).unwrap();
    let ks = engine.existing_keyspace("data").unwrap().unwrap();
    for at in 0..64 {
        assert_eq!(ks.get(&key(at)).unwrap().as_deref(), Some(&[0; 4096][..]));
    }
    drop(ks);
    engine.close().unwrap();
}
