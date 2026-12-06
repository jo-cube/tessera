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
