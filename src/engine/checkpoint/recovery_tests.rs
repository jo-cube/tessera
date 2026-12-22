use super::super::tests::committed;
use super::*;
use crate::engine::Engine;
use crate::test_support::Scratch;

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

/// Results come in the order of the items and end with the first failure,
/// whichever thread finished first, and with fewer threads than asked for.
#[test]
fn recovery_reads_files_in_parallel_and_reports_them_in_order() {
    let path = Path::new("manifest");
    let items: Vec<usize> = (0..40).collect();
    for threads in [0, 1, 4, 100] {
        let read = |&at: &usize| match at {
            13 | 29 => Err(corrupt(path, Damage::Order)),
            _ => Ok(at * 2),
        };
        let results: Vec<_> = read_in_order(&items, threads, read).collect();
        assert_eq!(results.len(), 14, "threads={threads}");
        for (at, result) in results.iter().enumerate().take(13) {
            assert_eq!(result.as_ref().unwrap(), &(at * 2));
        }
        assert!(results[13].is_err(), "threads={threads}");
        let all: Vec<_> = read_in_order(&items[..13], threads, read).collect();
        assert_eq!(all.len(), 13);
    }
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
