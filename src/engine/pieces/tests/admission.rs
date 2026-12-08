//! Piece output requests that cover what builders reserve, and piece
//! admission by each piece's own workspace need.
use super::*;

/// Long keys sharing a prefix: their index suffixes are short, but whole keys
/// are long.
fn long_key(key: u32) -> Vec<u8> {
    let mut bytes = vec![b'k'; 120];
    bytes.extend_from_slice(&key.to_be_bytes());
    bytes
}

/// Values that do not compress, so that a run's stored size follows its
/// record count.
fn noise(key: u32, round: u8) -> [u8; 64] {
    let mut state = u64::from(key) << 8 | u64::from(round) | 1 << 63;
    let mut value = [0; 64];
    for chunk in value.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *chunk = state.to_le_bytes();
    }
    value
}

/// The value a bottom run holds for `key`: one record of `large` bytes at
/// key 1, if any, and noise elsewhere.
fn bottom_value(key: u32, large: usize) -> Vec<u8> {
    if key == 1 && large > 0 {
        vec![7; large]
    } else {
        noise(key, 0).to_vec()
    }
}

/// An engine whose bottom level holds `runs` runs of `keys_per_run` records
/// each, built with the options' block size, and whose level 0 holds one
/// flush updating every even key. Each bottom run forms its own piece. Key 1
/// holds `large` bytes, if not 0.
fn piece_engine(options: Options, runs: u32, keys_per_run: u32, large: usize) -> Engine {
    let engine = Engine::in_memory(Options {
        background_compaction: None,
        ..options
    })
    .unwrap();
    let block_size = options.block_size;
    let bottom: Vec<_> = (0..runs)
        .map(|run| {
            let mut builder =
                crate::run::RunBuilder::in_pool(Codec::Zstd, block_size, &engine.core.chunks);
            for key in run * keys_per_run..(run + 1) * keys_per_run {
                let value = bottom_value(key, large);
                builder
                    .add(&long_key(key), 0, Value::Bytes(&value))
                    .unwrap();
            }
            builder.finish()
        })
        .collect();
    engine.ks();
    {
        let mut state = engine.core.write_state();
        let id = state.only_id();
        let space = state.only_mut();
        space.runs = published(bottom).collect();
        let recovered: Vec<_> = space.runs.iter().map(|r| (1, 0, r.clone())).collect();
        space.levels = Levels::recovered(&recovered, 1, 10);
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
        state.split_flushes = false;
    }
    for key in (0..runs * keys_per_run).step_by(2) {
        engine.ks().put(&long_key(key), &noise(key, 1)).unwrap();
    }
    engine.flush().unwrap();
    engine.core.piece_budget.store(1, Ordering::Relaxed);
    engine
}

fn piece_options(threads: usize, block_size: usize) -> Options {
    Options {
        memtable_size: 8 << 20,
        target_run_len: 128 << 10,
        block_size,
        background_threads: threads,
        ..Options::default()
    }
}

/// Checks every `step`th key after a job over [`piece_engine`]'s records.
fn check_values(engine: &Engine, keys: u32, step: usize, large: usize) {
    for key in (0..keys).step_by(step) {
        let expected = if key % 2 == 0 {
            noise(key, 1).to_vec()
        } else {
            bottom_value(key, large)
        };
        assert_eq!(
            engine.ks().get(&long_key(key)).unwrap().as_deref(),
            Some(&expected[..])
        );
    }
}

#[test]
fn long_keys_in_small_blocks_build_every_piece_within_its_request() {
    let (runs, keys_per_run) = (4, 2_000);
    let engine = piece_engine(piece_options(2, 256), runs, keys_per_run, 0);
    let report = engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert_eq!(report.stats.records_written, (runs * keys_per_run) as usize);
    assert_eq!(
        engine.core.resources.piece_retries.load(Ordering::Relaxed),
        0,
        "a piece overran its output request"
    );
    check_values(&engine, runs * keys_per_run, 7, 0);
}

/// Two pieces of one job wait in `before_piece` until both build; any later
/// piece passes, and a timeout only guards against a hang.
fn two_build_at_once(pieces: impl Fn(usize) -> bool + Send + Sync + 'static) -> PieceHook {
    let arrived = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    Arc::new(move |index| {
        if !pieces(index) {
            return;
        }
        let (count, changed) = &*arrived;
        let mut count = count.lock().unwrap();
        *count += 1;
        changed.notify_all();
        let (count, _) = changed
            .wait_timeout_while(count, Duration::from_secs(60), |c| *c < 2)
            .unwrap();
        assert!(*count >= 2, "a second piece must build beside this one");
    })
}

#[test]
fn an_oversized_piece_runs_alone_while_smaller_pieces_build_together() {
    let options = piece_options(4, 1024);
    let raw_cap = crate::run::raw_block_cap(options.block_size);
    // Each small piece reads a bottom run and a level-0 slice; pieces leave
    // one flush slice's workspace reserved out of the bound.
    let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
    let small = crate::run::workspace_estimate_for([raw_cap; 2], options.block_size);
    let bound = flush_reserve + small * 2 + small / 2;
    let large = 4 << 20;
    assert!(crate::run::workspace_estimate_for([large], options.block_size) > bound);
    let (runs, keys_per_run) = (4, 500);
    let engine = piece_engine(
        Options {
            memory_limit: Some(bound * 8),
            ..options
        },
        runs,
        keys_per_run,
        large,
    );
    assert_eq!(engine.core.resources.workspace_bound(), bound);
    // Piece 0 holds the large record.
    *engine.core.before_piece.lock().unwrap() = Some(two_build_at_once(|index| index > 0));
    engine.compact(&mut MergeWorkspace::new()).unwrap().unwrap();
    assert!(engine.core.resources.peak_active.load(Ordering::Relaxed) >= 2);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
    *engine.core.before_piece.lock().unwrap() = None;
    check_values(&engine, runs * keys_per_run, 3, large);
}

#[test]
fn pieces_beside_a_flush_keep_charged_workspace_within_the_bound() {
    let (runs, keys_per_run) = (4, 500);
    let engine = piece_engine(piece_options(4, 1024), runs, keys_per_run, 0);
    let bound = engine.core.resources.workspace_bound();
    let (started, building) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    let gate = Mutex::new(gate);
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 0 {
            started.send(()).unwrap();
            gate.lock().unwrap().recv().unwrap();
        }
        Box::new(())
    }));
    *engine.core.before_piece.lock().unwrap() = Some(two_build_at_once(|index| index < 2));
    for key in 0..64 {
        engine.ks().put(&long_key(key), &noise(key, 2)).unwrap();
    }
    let peak = std::thread::scope(|scope| {
        let flush = scope.spawn(|| engine.flush().unwrap());
        building.recv().unwrap();
        assert!(engine.engine_stats().build_workspace_bytes > 0);
        engine
            .core
            .resources
            .peak_workspace
            .store(0, Ordering::Relaxed);
        // The flush is released before any failure surfaces.
        let compacted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            engine.compact(&mut MergeWorkspace::new())
        }));
        let peak = engine.core.resources.peak_workspace.load(Ordering::Relaxed);
        release.send(()).unwrap();
        flush.join().unwrap();
        compacted.unwrap().unwrap().unwrap();
        peak
    });
    assert!(
        peak <= bound,
        "peak workspace {peak} exceeded the bound {bound}"
    );
    assert!(engine.core.resources.peak_active.load(Ordering::Relaxed) >= 2);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
}

#[test]
fn a_flush_beside_pieces_at_the_bound_stays_within_the_bound() {
    let options = piece_options(4, 64);
    let raw_cap = crate::run::raw_block_cap(options.block_size);
    let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
    let small = crate::run::workspace_estimate_for([raw_cap; 2], options.block_size);
    // Two pieces fill `bound - flush_reserve`, leaving room for one flush slice.
    let bound = flush_reserve + small * 2;
    let engine = piece_engine(
        Options {
            memory_limit: Some(bound * 8),
            ..options
        },
        4,
        500,
        0,
    );
    assert_eq!(engine.core.resources.workspace_bound(), bound);

    // Enough active data for a multi-slice flush (min slice is 128 * 4 KiB = 512 KiB).
    let payload = vec![b'f'; 512];
    for key in 0..3_000u32 {
        engine.ks().put(&long_key(key), &payload).unwrap();
    }

    let (pieces_tx, pieces_rx) = mpsc::channel();
    let (release_pieces_tx, release_pieces_rx) = mpsc::channel::<()>();
    let release_pieces_rx = Mutex::new(release_pieces_rx);
    let parked_pieces = Arc::new(AtomicUsize::new(0));
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        if index < 2 {
            if parked_pieces.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                pieces_tx.send(()).unwrap();
            }
            release_pieces_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        }
    }));

    let (flush_tx, flush_rx) = mpsc::channel();
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 0 {
            let _ = flush_tx.send(());
        }
        Box::new(())
    }));

    engine
        .core
        .resources
        .peak_workspace
        .store(0, Ordering::Relaxed);

    std::thread::scope(|scope| {
        let compact = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()));
        // Wait until both pieces are parked at `bound - flush_reserve`.
        pieces_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let flush = scope.spawn(|| engine.flush());
        // The flush's first slice fits immediately in the reserved room.
        flush_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let mid_peak = engine.core.resources.peak_workspace.load(Ordering::Relaxed);
        assert!(
            mid_peak <= bound,
            "workspace {mid_peak} exceeded bound {bound} while pieces and flush overlapped"
        );
        // Release both parked pieces so the remaining slices and pieces finish.
        release_pieces_tx.send(()).unwrap();
        release_pieces_tx.send(()).unwrap();
        flush.join().unwrap().unwrap();
        compact.join().unwrap().unwrap().unwrap();
    });

    let peak = engine.core.resources.peak_workspace.load(Ordering::Relaxed);
    assert!(
        peak <= bound,
        "peak workspace {peak} exceeded bound {bound}"
    );
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
}

#[test]
fn two_pieces_run_at_once_while_training_is_parked_at_two_builders() {
    let options = piece_options(2, 1024);
    let raw_cap = crate::run::raw_block_cap(options.block_size);
    let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
    let small = crate::run::workspace_estimate_for([raw_cap; 2], options.block_size);
    let bound = flush_reserve + small * 2 + small / 2;
    // Limit large enough for `bound` plus a training attempt the size of the
    // pieces' share.
    let limit = (bound * 8).max(160 << 20);
    let engine = piece_engine(
        Options {
            memory_limit: Some(limit),
            ..options
        },
        4,
        500,
        0,
    );
    // Populate a second keyspace with compressible records eligible for training.
    let train_ks = engine.keyspace("train").unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..6_000u32 {
        let mut out = format!("{{\"schema\":1,\"id\":{i},");
        for field in 0..24 {
            out.push_str(&format!(
                "\"field-{field}\":\"vocabulary-1-{:04}-shared-content\",",
                (i.wrapping_mul(2654435761) ^ field) % 2048
            ));
        }
        out.push('}');
        batch.put(&train_ks, &i.to_be_bytes(), out.as_bytes());
    }
    engine.ingest_sorted(&batch).unwrap();

    let (train_started_tx, train_started_rx) = mpsc::channel();
    let (train_release_tx, train_release_rx) = mpsc::channel::<()>();
    let train_release_rx = Mutex::new(train_release_rx);
    *engine.core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        train_started_tx.send(()).unwrap();
        train_release_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(30))
            .unwrap();
    }));

    *engine.core.before_piece.lock().unwrap() = Some(two_build_at_once(|index| index < 2));

    std::thread::scope(|scope| {
        let trainer = scope.spawn(|| engine.core.train_dictionary().unwrap());
        train_started_rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap();
        // Training is parked with its workspace charged outside the bound.
        assert!(engine.engine_stats().build_workspace_bytes > 0);
        let compacted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut workspace = MergeWorkspace::new();
            while engine.compact(&mut workspace)?.is_some() {}
            Ok::<(), CompactionError>(())
        }));
        train_release_tx.send(()).unwrap();
        assert!(trainer.join().unwrap());
        compacted.unwrap().unwrap();
    });

    assert!(
        engine.core.resources.peak_active.load(Ordering::Relaxed) >= 2,
        "two pieces must run concurrently while training is parked"
    );
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
}

#[test]
fn a_waiting_flush_is_admitted_before_any_further_piece() {
    let options = piece_options(4, 1024);
    let raw_cap = crate::run::raw_block_cap(options.block_size);
    let flush_reserve = crate::run::workspace_estimate_for([], options.block_size);
    let small = crate::run::workspace_estimate_for([raw_cap; 2], options.block_size);
    // `bound = flush_reserve + small` so a running flush blocks pieces
    // (`flush_reserve + small > bound - flush_reserve = small`), making the
    // admission order between the waiting flush and piece 1 deterministic.
    let bound = flush_reserve + small;
    let large = 4 << 20;
    assert!(crate::run::workspace_estimate_for([large], options.block_size) > bound);
    let engine = piece_engine(
        Options {
            memory_limit: Some(bound * 8),
            ..options
        },
        3,
        500,
        large,
    );
    assert_eq!(engine.core.resources.workspace_bound(), bound);

    for key in 0..32u32 {
        engine.ks().put(&long_key(key), &noise(key, 2)).unwrap();
    }

    let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let (piece0_tx, piece0_rx) = mpsc::channel();
    let (release_piece0_tx, release_piece0_rx) = mpsc::channel::<()>();
    let release_piece0_rx = Mutex::new(release_piece0_rx);
    let piece_events = Arc::clone(&events);
    *engine.core.before_piece.lock().unwrap() = Some(Arc::new(move |index| {
        if index == 0 {
            piece_events.lock().unwrap().push("piece0");
            piece0_tx.send(()).unwrap();
            release_piece0_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        } else {
            piece_events.lock().unwrap().push("piece");
        }
    }));

    let flush_events = Arc::clone(&events);
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 0 {
            flush_events.lock().unwrap().push("flush");
        }
        Box::new(())
    }));

    std::thread::scope(|scope| {
        let compact = scope.spawn(|| engine.compact(&mut MergeWorkspace::new()));
        // Piece 0 (oversized) is admitted alone via the progress rule and parks.
        piece0_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let flush = scope.spawn(|| engine.flush());
        // The flush cannot overshoot the oversized piece, so it queues to wait.
        crate::test_support::wait_until(|| {
            engine
                .core
                .chunks
                .ledger()
                .background_waiters(crate::ledger::BuildClass::Flush)
                == 1
        });
        assert_eq!(*events.lock().unwrap(), vec!["piece0"]);
        // Release piece 0; the waiting flush must run before any further piece.
        release_piece0_tx.send(()).unwrap();
        flush.join().unwrap().unwrap();
        compact.join().unwrap().unwrap().unwrap();
    });

    let recorded = events.lock().unwrap().clone();
    assert_eq!(recorded, vec!["piece0", "flush", "piece", "piece"]);
    assert_eq!(engine.engine_stats().build_workspace_bytes, 0);
}
