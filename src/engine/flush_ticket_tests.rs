use super::*;
use std::sync::mpsc;

#[test]
fn disjoint_ingestion_bounds_its_epoch_with_continuous_writers() {
    for memory_limit in [None, Some(64 << 20)] {
        ingestion_with_continuous_writers(memory_limit);
    }
}

fn ingestion_with_continuous_writers(memory_limit: Option<usize>) {
    for threads in [1, 2, 4] {
        for pending in 1..=2 {
            let engine = Engine::in_memory(Options {
                partitions: Some(4),
                memtable_size: 4096,
                memory_limit,
                background_threads: threads,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.keyspace("image").unwrap();
            let drains = Arc::new(AtomicUsize::new(0));
            let count = drains.clone();
            *engine.core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
            }));
            let pause = engine.core.cohorts.pause_worker();
            for cohort in 0..pending {
                ks.put(b"z-earlier", &[cohort as u8; 300]).unwrap();
                engine.core.rotate_all(Some(cohort), 0, true);
            }
            let accepted = engine.core.cohorts.current_epoch();
            let mut batch = WriteBatch::new();
            for key in 0..32u8 {
                batch.put(&ks, &[b'a', key], &[7; 300]);
            }
            let start = std::sync::Barrier::new(5);
            let stop = AtomicBool::new(false);
            let (written_tx, written_rx) = mpsc::channel();
            std::thread::scope(|scope| {
                let mut writers = Vec::new();
                for writer in 0..4u8 {
                    let written = written_tx.clone();
                    let (ks, start, stop) = (&ks, &start, &stop);
                    writers.push(scope.spawn(move || {
                        start.wait();
                        let mut writes = 0u64;
                        loop {
                            let mut key = [0; 10];
                            key[..2].copy_from_slice(&[b'z', writer]);
                            key[2..].copy_from_slice(&writes.to_be_bytes());
                            ks.put(&key, &[writer; 300]).unwrap();
                            writes += 1;
                            written.send(writer).unwrap();
                            if stop.load(Ordering::Acquire) {
                                break;
                            }
                        }
                        writes
                    }));
                }
                let waits = engine.core.cohorts.waits.load(Ordering::SeqCst);
                let ingestion = scope.spawn(|| engine.write_seq(&batch).unwrap());
                crate::test_support::wait_until(|| {
                    engine.core.cohorts.waits.load(Ordering::SeqCst) > waits
                });
                start.wait();
                // This write completes while an accepted cohort is still held.
                written_rx.recv().unwrap();
                crate::test_support::wait_until(|| !engine.core.cohorts.has_room());
                drop(pause);
                ingestion.join().unwrap();
                assert!(engine.engine_stats().flushes >= accepted);
                assert!(drains.load(Ordering::SeqCst) <= 1);
                stop.store(true, Ordering::Release);
                let writes: u64 = writers
                    .into_iter()
                    .map(|writer| {
                        let writes = writer.join().unwrap();
                        assert!(writes > 0);
                        writes
                    })
                    .sum();
                assert!(writes > 0);
            });
            engine.flush().unwrap();
            for key in 0..32u8 {
                assert_eq!(ks.get(&[b'a', key]).unwrap(), Some(vec![7; 300]));
            }
        }
    }
}
