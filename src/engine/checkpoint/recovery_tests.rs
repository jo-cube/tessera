use super::super::tests::committed;
use super::*;
use crate::engine::Engine;
use crate::test_support::Scratch;

fn key(at: u8) -> Vec<u8> {
    match at {
        0 => Vec::new(),
        63 => vec![255],
        _ => vec![at],
    }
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
    {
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
    }
    let options = Options {
        background_threads: 4,
        ..Options::default()
    };
    let failures: &[usize] = &[0, 1];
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

#[test]
fn a_complete_stripe_cannot_hide_the_beginning_of_its_file() {
    let dir = Scratch::new("missing-stripe-key");
    let options = Options {
        partitions: Some(1),
        ..Options::default()
    };
    let e = Engine::in_memory(options).unwrap();
    for key in [b"a", b"b", b"c"] {
        e.ks().put(key, b"value").unwrap();
    }
    e.flush().unwrap();
    e.wait_for_compaction().unwrap();
    e.checkpoint_to(&dir.0).unwrap();
    let (path, mut image) = committed(&dir.0);
    assert_eq!(image.runs.len(), 1);
    image.runs[0].bounds = Some((b"b".to_vec(), b"c".to_vec()));
    fs::write(&path, image.encode().unwrap()).unwrap();
    assert!(matches!(
        recover(&dir.0, &options),
        Err(OpenError::Corrupt { .. })
    ));
}
