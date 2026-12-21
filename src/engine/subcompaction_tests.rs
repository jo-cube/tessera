//! Serial and parallel compaction must agree on records and sequence bounds.
//! Independent physical output and snapshot checks cover shared publication
//! and workspace allowances without depending on builder scheduling.

use super::*;

fn physical(runs: &[Run<Vec<u8>>]) -> Vec<(Vec<u8>, u64, Option<Vec<u8>>)> {
    runs.iter()
        .flat_map(|run| {
            let mut workspace = crate::run::ReadWorkspace::new();
            let mut cursor = run.cursor(&mut workspace);
            let mut records = Vec::new();
            while let Some(record) = cursor.next_record().unwrap() {
                records.push((
                    record.key.to_vec(),
                    record.seq,
                    match record.value {
                        Value::Bytes(bytes) => Some(bytes.to_vec()),
                        Value::Tombstone => None,
                    },
                ));
            }
            records
        })
        .collect()
}

#[test]
fn leveled_parallel_jobs_match_serial_and_preserve_snapshots_and_settled_sequences() {
    for (snapshot_at, target_run_len) in [0, 1, 2]
        .into_iter()
        .flat_map(|at| [256 << 10, 4 << 20].map(|target| (at, target)))
    {
        let engine = Engine::in_memory(Options {
            background_threads: 4,
            background_compaction: None,
            compression: Compression::Uncompressed,
            memtable_size: 8 << 20,
            target_run_len,
            ..Options::default()
        })
        .unwrap();
        for at in 0..6000u64 {
            engine.ks().put(&at.to_be_bytes(), &[1; 128]).unwrap();
        }
        engine.flush().unwrap();
        let early = (snapshot_at == 1).then(|| engine.snapshot());
        for at in 0..6000u64 {
            if at % 5 == 0 {
                engine.ks().delete(&at.to_be_bytes()).unwrap();
            } else {
                engine.ks().put(&at.to_be_bytes(), &[2; 128]).unwrap();
            }
        }
        engine.flush().unwrap();
        let options = CompactionPolicy {
            max_overlap: 2,
            ..CompactionPolicy::default()
        };
        let job = engine.core.begin_job(options).unwrap().unwrap();
        assert!(job.zero_seq);
        let late = (snapshot_at == 2).then(|| engine.snapshot());
        let views: Vec<_> = job.inputs.iter().map(|run| run.run.view()).collect();
        let ranges: Vec<_> = job
            .others
            .iter()
            .map(|run| run.run.key_range().unwrap())
            .collect();
        let floors = crate::engine::compaction::seq_floors(job.zero_seq, &job.others, &job.inputs);
        let serial = crate::run::compact_erasing(
            &views,
            |key| ranges.iter().any(|r| r.min <= key && key <= r.max),
            CompactLimits {
                target_run_len: engine.core.target_run_len,

                max_workspace_bytes: options.max_workspace_bytes,
                encoding: engine.core.encoding,
                target_block_compressed: engine.core.target_block_compressed,
                zero_seq: job.zero_seq,
                copy_forward: job.copy_forward(),
            },
            &job.cuts,
            &floors,
            &mut MergeWorkspace::new(),
        )
        .unwrap();
        drop(floors);
        drop(ranges);
        drop(views);
        let built = job.build(&mut MergeWorkspace::new()).unwrap();
        assert_eq!(physical(&serial.runs), physical(&built.output.runs));
        if target_run_len == 4 << 20 {
            assert_eq!(built.output.runs.len(), serial.runs.len());
            assert_eq!(built.output.workspace_bytes, serial.workspace_bytes);
        } else {
            assert!(built.output.workspace_bytes > serial.workspace_bytes);
        }
        built.publish().unwrap();
        let ks = engine.ks();
        let early_reader = early.as_ref().map(Snapshot::reader);
        let late_reader = late.as_ref().map(Snapshot::reader);
        let (mut early_reader, mut late_reader) = (early_reader, late_reader);
        for at in 0..6000u64 {
            let key = at.to_be_bytes();
            let expected = (at % 5 != 0).then_some([2; 128].as_slice());
            assert_eq!(ks.get(&key).unwrap().as_deref(), expected);
            if let Some(reader) = &mut early_reader {
                assert_eq!(reader.get(&ks, &key).unwrap().unwrap(), &[1; 128]);
            }
            if let Some(reader) = &mut late_reader {
                assert_eq!(reader.get(&ks, &key).unwrap(), expected);
            }
        }
    }
}

#[test]
fn background_thread_option_accepts_one_and_rejects_zero() {
    let options = Options {
        background_threads: 1,
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    engine.ks().put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert_eq!(engine.core.background_threads, 1);
    assert!(matches!(
        Engine::in_memory(Options {
            background_threads: 0,
            ..options
        }),
        Err(error) if error.kind() == ErrorKind::Config && error.to_string().contains("Options::background_threads")
    ));
}

#[test]
fn non_default_ratios_preserve_updates_and_deletes() {
    for ratio in [2, 10, usize::MAX] {
        let engine = Engine::in_memory(Options {
            level_ratio: ratio,
            background_threads: 1,
            target_run_len: 4096,
            memtable_size: 16 << 10,
            ..Options::default()
        })
        .unwrap();
        for round in 0..4u8 {
            for at in 0..600u64 {
                if round == 3 && at % 3 == 0 {
                    engine.ks().delete(&at.to_be_bytes()).unwrap();
                } else {
                    engine.ks().put(&at.to_be_bytes(), &[round; 80]).unwrap();
                }
            }
            engine.flush().unwrap();
            engine.wait_for_compaction().unwrap();
        }
        for at in 0..600u64 {
            assert_eq!(
                engine.ks().get(&at.to_be_bytes()).unwrap().as_deref(),
                (at % 3 != 0).then_some([3; 80].as_slice())
            );
        }
    }
    for ratio in [0, 1] {
        assert!(matches!(
            Engine::in_memory(Options {
                level_ratio: ratio,
                ..Options::default()
            }),
            Err(error) if error.kind() == ErrorKind::Config && error.to_string().contains("Options::level_ratio")
        ));
    }
}
