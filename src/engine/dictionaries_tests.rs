use super::*;
use crate::test_support::Scratch;

/// Noise, or 24 words, each one of 32 that `seed` gives its field.
fn value(i: u32, seed: u32, noise: bool) -> Vec<u8> {
    if noise {
        let mut random = crate::test_support::Rng(u64::from(i) + (u64::from(seed) << 32));
        return (0..512).map(|_| random.next() as u8).collect();
    }
    words(i, |_| u64::from(seed))
}

fn words(i: u32, vocabulary: impl Fn(u64) -> u64) -> Vec<u8> {
    let mut random = crate::test_support::Rng(u64::from(i));
    let mut out = format!("{i}:");
    for field in 0..24u64 {
        let seed = (vocabulary(field) << 40) | (field << 20) | (random.next() % 32);
        let mut word = crate::test_support::Rng(seed);
        for _ in 0..4 {
            out.push_str(&format!("{:016x}", word.next()));
        }
        out.push(' ');
    }
    out.into_bytes()
}

fn fill(engine: &Engine, space: &Keyspace, seed: u32, noise: bool) {
    engine.ingest_sorted(&batch(space, seed, noise)).unwrap();
}

/// One flush of records. Noise is stored at its full size, so fewer of its
/// records pass the training floor.
fn batch(space: &Keyspace, seed: u32, noise: bool) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for i in 0..if noise { 4096 } else { 6000u32 } {
        batch.put(space, &i.to_be_bytes(), &value(i, seed, noise));
    }
    batch
}

fn context_of(engine: &Engine, space: &Keyspace) -> Arc<DictionaryContext> {
    engine.core.read_shared().keyspaces[&space.id()]
        .dictionaries
        .clone()
}

/// Lets writers pause and waits for all that follows from it.
fn finish_training(engine: &Engine) {
    let pool = &engine.core.waves;
    pool.tidy(&engine.core);
}

#[test]
fn writers_waiting_for_the_first_dictionary_resume_or_observe_shutdown() {
    use crate::ledger::Account;
    use crate::test_support::{HANG_GUARD, wait_until};
    enum Exit {
        Trained,
        Dropped,
        Closed,
        Panicked,
    }
    for exit in [Exit::Trained, Exit::Dropped, Exit::Closed, Exit::Panicked] {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            background_threads: 2,
            ..Options::default()
        })
        .unwrap();
        let space = engine.keyspace("data").unwrap();
        let core = &engine.core;
        let panic = matches!(exit, Exit::Panicked);
        let trainer = core.hooks.before_dictionary.stop_then(1, move || {
            assert!(!panic, "training failed");
        });
        fill(&engine, &space, 3, false);
        trainer.reached();
        // Fill the remaining writer room. Only the trainer can free it.
        let ledger = core.chunks.ledger();
        let _pin = ledger.charge(Account::Retained, ledger.writer_limits().0 - ledger.used());
        let (send, wait) = std::sync::mpsc::channel();
        core.waves
            .hooks
            .on_memory_wait
            .once(move |()| send.send(()).unwrap());
        std::thread::scope(|scope| {
            let writes = [0, 1].map(|i| {
                let ks = &space;
                scope.spawn(move || ks.put(&[i], b"after"))
            });
            wait.recv_timeout(HANG_GUARD).unwrap();
            if matches!(exit, Exit::Closed) {
                let closing = scope.spawn(|| engine.clone().close());
                for write in writes {
                    assert_eq!(
                        write.join().unwrap().unwrap_err().kind(),
                        ErrorKind::Stopped
                    );
                }
                trainer.release();
                closing.join().unwrap().unwrap();
                return;
            }
            if matches!(exit, Exit::Dropped) {
                engine.drop_keyspace("data").unwrap();
            }
            trainer.release();
            for write in writes {
                let result = write.join().unwrap();
                if matches!(exit, Exit::Dropped) {
                    assert_eq!(result.unwrap_err().kind(), ErrorKind::KeyspaceDropped);
                } else {
                    result.unwrap();
                }
            }
            if panic {
                wait_until(|| engine.background_status().failures != 0);
                engine.flush().unwrap();
            }
        });
        wait_until(|| engine.engine_stats().build_workspace_bytes == 0);
    }
}

#[test]
fn a_single_worker_learns_a_dictionary_while_writes_continue() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        background_threads: 1,
        ..Options::default()
    })
    .unwrap();
    let space = engine.keyspace("data").unwrap();
    let core = &engine.core;
    // No quiet deadline can trigger a second attempt. Keep a table
    // waiting for the only worker throughout the first training.
    core.waves.freeze_time();
    let trainer = core.hooks.before_dictionary.stop();
    fill(&engine, &space, 3, false);
    trainer.reached();
    let flush = core.hooks.before_flush_build.stop();
    space.put(b"tail", b"first").unwrap();
    assert_eq!(core.freeze_if(|_| true), Some(true));
    trainer.release();
    for i in 0..1000u32 {
        space.put(b"tail", &i.to_be_bytes()).unwrap();
    }
    flush.reached();
    assert!(context_of(&engine, &space).active().is_some());
    flush.release();
}

#[test]
fn ordinary_training_releases_the_files_when_no_second_walk_is_needed() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("noise").unwrap();
    let stop = engine.core.hooks.before_ordinary_training.stop();
    fill(&engine, &space, 1, true);
    stop.reached();
    let picture = Arc::downgrade(&engine.core.waves.picture(space.id()).unwrap());
    engine.drop_keyspace("noise").unwrap();
    assert!(picture.upgrade().is_none());
    stop.release();
    finish_training(&engine);
}

#[test]
fn training_adopts_useful_tables_and_rejects_noise() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let data = engine.keyspace("data").unwrap();
    let noise = engine.keyspace("noise").unwrap();
    fill(&engine, &data, 1, false);
    finish_training(&engine);
    assert!(context_of(&engine, &data).active().is_some());
    fill(&engine, &noise, 2, true);
    finish_training(&engine);
    assert!(context_of(&engine, &noise).active().is_none());
    // Noise is not tried again for a few more records.
    let due = due_of(&engine, &noise);
    assert!(due.is_some());
    noise.put(b"z", b"tiny").unwrap();
    engine.flush().unwrap();
    finish_training(&engine);
    assert_eq!(due_of(&engine, &noise), due);
}

#[test]
fn an_ordinary_dictionary_is_reconsidered_without_room_for_whole_rows() {
    let limit = 64 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        ..Options::default()
    })
    .unwrap();
    let space = engine.ks();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let current = context.active().unwrap();
    assert!(current.words.is_none());

    // Reconsider the same files with only a few KiB left after sampling blocks.
    let core = &engine.core;
    let free = limit - core.chunks.reserve_limit() - core.chunks.ledger().used();
    let room = FIRST_ROOM - MIN_SAMPLE + (16 << 10);
    context.state.lock().unwrap().trained = None;
    let job = core
        .claim_training(
            core.waves.picture(space.id()).unwrap(),
            context.clone(),
            Arc::new(AtomicBool::new(true)),
            true,
            TrainingRoom {
                reserved: free - room,
                at_rest: true,
                retry: None,
            },
        )
        .unwrap();
    assert_eq!(job.sample, MIN_SAMPLE);
    assert_eq!(job.examples, 0);
    let trainings = &core.resources.dictionary_trainings;
    let before = trainings.load(Ordering::Relaxed);
    assert!(!core.train(job).unwrap());
    assert_eq!(trainings.load(Ordering::Relaxed), before + 1);
    assert_eq!(context.active().unwrap().id, current.id);
}

#[test]
fn a_quiet_store_can_compare_forms_before_the_block_sample_is_full() {
    let limit = 96 << 20;
    let engine = Engine::in_memory(Options {
        memory_limit: Some(limit),
        ..Options::default()
    })
    .unwrap();
    let space = engine.ks();
    let mut rows = WriteBatch::new();
    for i in 0..24_000u32 {
        rows.put(&space, &i.to_be_bytes(), &value(i, 1, false));
    }
    engine.ingest_sorted(&rows).unwrap();
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let core = &engine.core;
    let free = limit - core.chunks.reserve_limit() - core.chunks.ledger().used();
    let claim = |at_rest| {
        context.state.lock().unwrap().trained = None;
        core.claim_training(
            core.waves.picture(space.id()).unwrap(),
            context.clone(),
            Arc::new(AtomicBool::new(true)),
            true,
            TrainingRoom {
                reserved: free - FIRST_ROOM,
                at_rest,
                retry: None,
            },
        )
        .unwrap()
    };
    let busy = claim(false);
    assert_eq!((busy.sample, busy.examples), (2 * MIN_SAMPLE, 0));
    drop(busy);
    let quiet = claim(true);
    assert_eq!((quiet.sample, quiet.examples), (MIN_SAMPLE, MIN_SAMPLE));
}

/// Record bytes that must have arrived for the next training while writes go
/// on, once there was a first.
fn due_of(engine: &Engine, space: &Keyspace) -> Option<u64> {
    let context = context_of(engine, space);
    let state = context.state.lock().unwrap();
    state.trained.map(|trained| trained.due)
}

#[test]
fn flush_compaction_and_checkpoint_keep_multiple_dictionary_generations() {
    let scratch = Scratch::new("shared-dictionaries");
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let first = context.active().expect("adopted dictionary");
    // A normal flush captures the active immutable dictionary.
    space.put(b"z", b"first generation").unwrap();
    engine.flush().unwrap();
    let pool = &engine.core.waves;
    assert!(
        pool.picture(space.id())
            .unwrap()
            .packed_runs()
            .iter()
            .any(|run| run.dictionary().is_some_and(|d| d.id == first.id))
    );
    let snapshot = engine.snapshot();
    let weak = Arc::downgrade(&first);
    // Rewrite everything under a new schema until a training is due.
    let due = due_of(&engine, &space).unwrap();
    let schema = batch(&space, 200, false);
    while context.arrived() < due {
        engine.ingest_sorted(&schema).unwrap();
    }
    finish_training(&engine);
    let second = context.active().expect("replacement dictionary");
    assert_ne!(first.id, second.id);
    space.put(b"zz", b"second generation").unwrap();
    engine.flush().unwrap();
    engine.checkpoint_to(&scratch.0).unwrap();
    let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
    let recovered = reopened.keyspace("data").unwrap();
    assert_eq!(recovered.get(b"z").unwrap().unwrap(), b"first generation");
    assert_eq!(recovered.get(b"zz").unwrap().unwrap(), b"second generation");
    assert_eq!(
        context_of(&reopened, &recovered).active().unwrap().id,
        second.id
    );
    drop(recovered);
    drop(reopened);
    finish_training(&engine);
    drop(first);
    assert!(
        weak.upgrade().is_some(),
        "snapshot pins the earlier generation"
    );
    assert_eq!(
        snapshot.reader().get(&space, b"z").unwrap().unwrap(),
        b"first generation"
    );
    drop(snapshot);
    assert!(
        weak.upgrade().is_none(),
        "the last snapshot releases the retired dictionary"
    );
    // Dropping the keyspace releases its remaining runs and active pointer.
    engine.drop_keyspace("data").unwrap();
    drop(context);
    drop(second);
    assert!(weak.upgrade().is_none());
}

/// Files that wait to be gathered keep the dictionary they were written with
/// when the keyspace turns to another.
#[test]
fn a_checkpoint_saves_a_dictionary_that_only_waiting_files_use() {
    let scratch = Scratch::new("waiting-dictionary");
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.ks();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    assert!(context.active().is_some());
    for i in 0..6000u32 {
        space.delete(&i.to_be_bytes()).unwrap();
    }
    engine.flush().unwrap();
    finish_training(&engine);
    let pool = &engine.core.waves;
    pool.hooks.before.set(|piece| match piece.kind {
        planner::Kind::Gather => Err(CompactionError::Stale),
        _ => Ok(()),
    });
    let sample = b"v=100,d=2000-01-01;".repeat(100);
    let words = Words::learn([(&[][..], sample.as_slice())].into_iter()).unwrap();
    let old = context.active().unwrap();
    let d = SharedDictionary::new(
        old.id.wrapping_add(1).max(1),
        old.bytes.to_vec(),
        engine.core.chunks.ledger().clone(),
    )
    .unwrap()
    .with_words(words);
    context.state.lock().unwrap().current = Dictionaries::single(Some(d));
    // The number in the sample can be supplied by the key itself.
    space.put(b"100", &sample).unwrap();
    for i in (0..256u32).rev() {
        space
            .put(
                &i.to_be_bytes(),
                if i % 2 == 0 {
                    sample.clone()
                } else {
                    value(i, 1, false)
                }
                .as_slice(),
            )
            .unwrap();
    }
    engine.flush().unwrap();
    assert!(engine.wait_for_compaction().is_err());
    let files = pool.picture(space.id()).unwrap();
    assert_eq!((files.waiting_rows(), files.packed_runs().len()), (1, 0));
    assert_eq!(
        &*engine
            .reader()
            .multi_get(&space, &[b"100", b"101"])
            .unwrap(),
        [Some(sample.as_slice()), None]
    );
    context.state.lock().unwrap().current = Dictionaries::default();

    engine.checkpoint_to(&scratch.0).unwrap();
    let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(reopened.ks().get(b"100").unwrap(), Some(sample.clone()));
    for i in 0..256u32 {
        let found = reopened.ks().get(&i.to_be_bytes()).unwrap();
        assert_eq!(
            found,
            Some(if i % 2 == 0 {
                sample.clone()
            } else {
                value(i, 1, false)
            })
        );
    }
}

#[test]
fn spare_workers_can_flush_during_training_and_drop_discards_the_result() {
    // One trial and a flush fit together, but a full pool would not fit.
    let engine = Engine::in_memory(Options {
        memory_limit: Some(128 << 20),
        background_threads: 16,
        ..Options::default()
    })
    .unwrap();
    let space = engine.keyspace("doomed").unwrap();
    let context = context_of(&engine, &space);
    let trainer = engine.core.hooks.before_dictionary.stop();
    fill(&engine, &space, 3, false);
    trainer.reached();
    let other = engine.keyspace("other").unwrap();
    for key in [b"a", b"b"] {
        other.put(key, b"value").unwrap();
        engine.flush().unwrap();
    }
    assert_eq!(engine.engine_stats().flushes, 2);
    let trainings = &engine.core.resources.dictionary_trainings;
    assert_eq!(trainings.load(Ordering::Relaxed), 0);
    engine.drop_keyspace("doomed").unwrap();
    let recreated = engine.keyspace("doomed").unwrap();
    recreated.put(b"key", b"new keyspace").unwrap();
    trainer.release();
    finish_training(&engine);
    assert!(context_of(&engine, &recreated).active().is_none());
    assert!(context.active().is_none());
    assert!(context.state.lock().unwrap().trained.is_none());
}

#[test]
fn closing_during_dictionary_training_joins_the_trainer() {
    let options = Options::default();
    let core = Core::new(&options);
    let engine = Engine::start(core, &options, None, None).unwrap();
    let core = engine.core.clone();
    let (entered, ready) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    // Once released, a worker may start another training before the pool
    // stops. Only the first one waits here.
    core.hooks.before_dictionary.once(move |()| {
        entered.send(()).unwrap();
        resume.recv().unwrap();
    });
    let context = context_of(&engine, &engine.ks());
    fill(&engine, &engine.ks(), 3, false);
    ready.recv().unwrap();
    let task = std::thread::spawn(move || engine.close());
    crate::test_support::wait_until(|| core.is_closing());
    assert!(!task.is_finished());
    release.send(()).unwrap();
    task.join().unwrap().unwrap();
    assert_eq!(Arc::strong_count(&core), 1);
    let state = context.state.lock().unwrap();
    assert!(state.trained.is_none() && state.current.first.is_none());
}

#[test]
fn recovery_rejects_dictionary_file_corruption() {
    let scratch = Scratch::new("dictionary-corruption");
    let engine = Engine::in_memory(Options::default()).unwrap();
    fill(&engine, &engine.ks(), 4, false);
    finish_training(&engine);
    let dictionary = context_of(&engine, &engine.ks())
        .active()
        .expect("adopted dictionary");
    engine.ks().put(b"z", b"uses dictionary").unwrap();
    engine.flush().unwrap();
    engine.checkpoint_to(&scratch.0).unwrap();
    let path = scratch
        .0
        .join("data")
        .join(format!("{:016x}", dictionary.id));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[24] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    assert_eq!(
        Engine::open(&scratch.0, Options::default())
            .unwrap_err()
            .kind(),
        ErrorKind::Corruption
    );
}

#[test]
fn engine_and_keyspace_stats_include_dictionary_storage_consistently() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let dict = context_of(&engine, &space).active().expect("dictionary");
    assert!(!dict.bytes.is_empty());
    let public = engine.stats();
    let ks = space.stats().unwrap();
    let detail = engine.core.stats();
    assert_eq!(public.stored_bytes, detail.run_bytes);
    assert_eq!(ks.stored_bytes, detail.run_bytes);
    assert_eq!(
        public
            .keyspaces
            .iter()
            .find(|k| k.name == "data")
            .unwrap()
            .stored_bytes,
        ks.stored_bytes
    );
    assert_eq!(
        detail.used,
        detail.memtable_bytes
            + detail.run_bytes
            + detail.held_bytes
            + detail.snapshot_bytes
            + detail.pool_unaccounted_bytes
            + detail.build_output_bytes
            + detail.build_workspace_bytes
            + detail.directory_bytes
            + detail.reader_bytes
    );
}

#[test]
fn sparse_large_blocks_sample_multiple_chunks_for_training() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("large").unwrap();
    // A single oversized compressible record (> MIN_STORED compressed) produces
    // one block. Without multi-chunk sampling, only one chunk is taken and
    // training cannot form both training and held-out sets.
    let mut rng = crate::test_support::Rng(0xfeed_face_cafe_beef);
    let vocab: Vec<Vec<u8>> = (0..180)
        .map(|_| {
            (0..200)
                .map(|_| b"abcdefghijklmnopqrstuvwxyz0123456789"[(rng.next() % 36) as usize])
                .collect()
        })
        .collect();
    let mut big = Vec::with_capacity(6 << 20);
    for _ in 0..24_000u32 {
        big.extend_from_slice(&vocab[(rng.next() as usize) % vocab.len()]);
        for _ in 0..8 {
            big.extend_from_slice(&rng.next().to_le_bytes());
        }
    }
    let mut batch = WriteBatch::new();
    batch.put(&space, b"only", &big);
    engine.ingest_sorted(&batch).unwrap();
    engine.flush().unwrap();
    assert!(
        space.stats().unwrap().stored_bytes >= crate::run::MIN_STORED,
        "test fixture must exceed MIN_STORED"
    );
    finish_training(&engine);
    assert!(
        context_of(&engine, &space).active().is_some(),
        "multi-chunk sampling must train and adopt a dictionary from one large block"
    );
}

/// A record whose first `shifted` fields draw from a newer vocabulary.
fn drifted(i: u32, shifted: u64) -> Vec<u8> {
    words(i, |field| u64::from(field < shifted))
}

#[test]
fn a_load_that_ends_between_trainings_has_its_dictionary_judged_again() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("data").unwrap();
    let load = |records: std::ops::Range<u32>, shifted| {
        let mut batch = WriteBatch::new();
        for i in records {
            batch.put(&space, &i.to_be_bytes(), &drifted(i, shifted));
        }
        engine.ingest_sorted(&batch).unwrap();
        finish_training(&engine);
        context_of(&engine, &space)
            .active()
            .expect("a dictionary")
            .id
    };
    let first = load(0..6_000, 0);
    // The rest of the load is smaller and of another vocabulary.
    assert_ne!(load(6_000..11_000, 24), first);
}

#[test]
fn data_that_arrives_during_a_training_is_gathered_with_the_next_dictionary() {
    outrun_a_training(false);
}

#[test]
fn a_training_that_a_pause_finds_outdated_gives_way_to_the_next() {
    outrun_a_training(true);
}

/// More than twice as much arrives during the first training as it samples.
/// Writers pause before it ends or after.
fn outrun_a_training(pause: bool) {
    use std::sync::mpsc::sync_channel;
    let options = Options {
        memtable_size: 64 << 20,
        background_threads: 3,
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    engine.core.waves.freeze_time();
    let space = engine.keyspace("data").unwrap();
    let (entered, ready) = sync_channel(0);
    let (release, resume) = sync_channel(0);
    let resume = Mutex::new(resume);
    engine.core.hooks.before_dictionary.set(move |()| {
        // Later trainings find nobody to wait for.
        if entered.send(()).is_ok() {
            resume.lock().unwrap().recv().unwrap();
        }
    });
    // Unordered writes wait in rows until they are gathered.
    let mut keys: Vec<u32> = (0..20_000).collect();
    let mut random = crate::test_support::Rng(1);
    for i in (1..keys.len()).rev() {
        keys.swap(i, random.below(i + 1));
    }
    let (first, rest) = keys.split_at(6_000);
    let write = |keys: &[u32], shifted| {
        for &i in keys {
            space.put(&i.to_be_bytes(), &drifted(i, shifted)).unwrap();
        }
        engine.flush().unwrap();
    };
    write(first, 0);
    ready.recv().unwrap();
    write(rest, 24);
    if pause {
        engine.core.waves.quiet_now();
    }
    let encoded = || engine.core.waves.picture(space.id()).unwrap().packed_runs();
    assert!(encoded().is_empty(), "gathers wait for the training");
    release.send(()).unwrap();
    // The next one starts only after the first.
    ready.recv().unwrap();
    drop(ready);
    let trainings = &engine.core.resources.dictionary_trainings;
    let finished = usize::from(!pause);
    assert_eq!(trainings.load(Ordering::Relaxed) as usize, finished);
    release.send(()).unwrap();
    engine.wait_for_compaction().unwrap();
    let active = context_of(&engine, &space).active().expect("a dictionary");
    // The replacement judges the waiting rows. The last trial sees
    // the resulting packed stripe.
    assert_eq!(trainings.load(Ordering::Relaxed) as usize, finished + 2);
    assert!(!encoded().is_empty());
    assert!(
        encoded()
            .iter()
            .all(|run| run.dictionary().map(|d| d.id) == Some(active.id)),
        "no file was built with the first dictionary"
    );
}

#[test]
fn small_rewrites_wait_until_as_much_has_arrived_as_was_held() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("data").unwrap();
    let context = context_of(&engine, &space);
    let trainings = &engine.core.resources.dictionary_trainings;
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let due = due_of(&engine, &space).unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..1_000u32 {
        batch.put(&space, &i.to_be_bytes(), &value(i, 1, false));
    }
    while context.arrived() < due {
        assert_eq!(trainings.load(Ordering::Relaxed), 1);
        engine.ingest_sorted(&batch).unwrap();
        finish_training(&engine);
    }
    // A fold can finish before the turnover trial claims its picture.
    // Only a trial that saw both stripes needs a second look.
    assert!(matches!(trainings.load(Ordering::Relaxed), 2 | 3));
    assert!(context.state.lock().unwrap().trained.unwrap().settled);
}

#[test]
fn a_recovered_dictionary_is_judged_again_only_after_new_data() {
    let scratch = Scratch::new("recovered-dictionary");
    let engine = Engine::in_memory(Options::default()).unwrap();
    fill(&engine, &engine.ks(), 1, false);
    finish_training(&engine);
    engine.checkpoint_to(&scratch.0).unwrap();
    let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
    let trainings = &reopened.core.resources.dictionary_trainings;
    let context = context_of(&reopened, &reopened.ks());
    assert!(context.state.lock().unwrap().trained.unwrap().settled);
    reopened.ks().put(b"z", b"tiny").unwrap();
    reopened.flush().unwrap();
    finish_training(&reopened);
    assert_eq!(trainings.load(Ordering::Relaxed), 0);
    let mut batch = WriteBatch::new();
    for i in 6_000..10_000u32 {
        batch.put(&reopened.ks(), &i.to_be_bytes(), &value(i, 5, false));
    }
    reopened.ingest_sorted(&batch).unwrap();
    finish_training(&reopened);
    // A trial that starts before the fold finishes earns one second look
    // at the packed stripe.
    assert!(matches!(trainings.load(Ordering::Relaxed), 1 | 2));
    assert!(context.state.lock().unwrap().trained.unwrap().settled);
}

#[test]
fn gradually_changing_data_retrains_and_adopts_a_better_dictionary() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("data").unwrap();
    let rewrite = |shifted| {
        let mut batch = WriteBatch::new();
        for i in 0..5_000u32 {
            batch.put(&space, &i.to_be_bytes(), &drifted(i, shifted));
        }
        engine.ingest_sorted(&batch).unwrap();
        finish_training(&engine);
    };
    rewrite(0);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let first = context.active().expect("initial dictionary");
    // Each rewrite moves one more field to its newer vocabulary, and the
    // keyspace never grows.
    for shifted in 1..=24 {
        rewrite(shifted);
        if context.active().is_some_and(|active| active.id != first.id) {
            break;
        }
    }
    let active = context.active().expect("a dictionary stays active");
    assert_ne!(
        active.id, first.id,
        "rewritten data must retrain and adopt a dictionary that matches it"
    );
}

#[test]
fn a_thousand_small_keyspaces_skip_training() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let mut batch = WriteBatch::new();
    for i in 0..1_000 {
        let space = engine.keyspace(&i.to_string()).unwrap();
        batch.put(&space, b"key", b"value");
    }
    engine.write(&batch).unwrap();
    engine.flush().unwrap();
    finish_training(&engine);
    assert_eq!(
        engine
            .core
            .resources
            .dictionary_trainings
            .load(Ordering::Relaxed),
        0
    );
    for i in 0..1_000 {
        let space = engine.keyspace(&i.to_string()).unwrap();
        assert!(due_of(&engine, &space).is_none());
        assert_eq!(space.get(b"key").unwrap().unwrap(), b"value");
    }
}

#[test]
fn uncompressed_writes_do_not_schedule_dictionary_refreshes() {
    let scratch = Scratch::new("uncompressed-dictionary");
    let engine = Engine::in_memory(Options::default()).unwrap();
    fill(&engine, &engine.ks(), 1, false);
    finish_training(&engine);
    assert!(context_of(&engine, &engine.ks()).active().is_some());
    engine.checkpoint_to(&scratch.0).unwrap();
    drop(engine);

    let options = Options {
        compression: Compression::Uncompressed,
        ..Options::default()
    };
    let reopened = Engine::open(&scratch.0, options).unwrap();
    reopened.ks().put(b"z", b"raw").unwrap();
    reopened.flush().unwrap();
    finish_training(&reopened);
    assert_eq!(reopened.core.waves.status().compactions, 0);
    assert_eq!(
        reopened.ks().get(&0u32.to_be_bytes()).unwrap().unwrap(),
        value(0, 1, false)
    );
    assert_eq!(reopened.ks().get(b"z").unwrap().unwrap(), b"raw");
}

#[test]
fn packed_training_counts_encoded_values_and_skips_held_blocks() {
    let value = b"count=1234;".repeat(64);
    let words = Words::learn(std::iter::once((&b""[..], value.as_slice()))).unwrap();
    let packed = Packer::default().pack(&words, b"", &value).to_vec();
    let limit = crate::run::SAMPLE_CHUNK;
    let mut sample = Sample::default();
    let mut block = crate::block::BlockBuilder::new();
    for i in 0..100u32 {
        let v = if (i as usize).is_multiple_of(HELD_OUT_EVERY) {
            b"held".as_slice()
        } else {
            &value
        };
        block.append(&i.to_be_bytes(), Value::Bytes(v)).unwrap();
        block.seal();
        sample.start();
        sample.chunks(block.sealed(), 0, 1, MAX_SAMPLE);
        block.clear_sealed();
    }
    let mut train = PackedTraining::new(words, limit, MIN_DICTIONARY);
    let (bytes, sizes) = Sample::training(sample.train);
    train.fill(&bytes, &sizes).unwrap();
    let n = 100 - 100 / HELD_OUT_EVERY;
    assert_eq!(train.data, packed.repeat(n));
    assert_eq!(train.sizes, vec![packed.len(); n]);
    assert!(train.raw > limit as u64);
    assert_eq!(sample.held.len(), 100 / HELD_OUT_EVERY);
    while train.push(b"", &value) {}
    assert!(train.data.capacity() + train.sizes.capacity() * size_of::<usize>() <= limit);
}

#[test]
fn both_parts_of_the_training_buffer_span_the_key_ranges() {
    let mut sample = Sample::default();
    let mut expected = Vec::new();
    for i in 0..200u8 {
        let chunk = vec![i; usize::from(i) + 1];
        sample.start();
        sample.chunks(&chunk, 0, 1, MAX_SAMPLE);
        if !usize::from(i).is_multiple_of(HELD_OUT_EVERY) {
            expected.push(i);
        }
    }
    assert_eq!(sample.bytes, 200 * 201 / 2);
    for (i, held) in sample.held.iter().enumerate() {
        assert_eq!(held[0] as usize, i * HELD_OUT_EVERY);
    }
    let (train, sizes) = Sample::training(sample.train);
    let mut rest = train.as_slice();
    let mut order = Vec::new();
    for len in sizes {
        let (chunk, tail) = rest.split_at(len);
        rest = tail;
        assert!(chunk.iter().all(|&b| usize::from(b) + 1 == len));
        order.push(chunk[0]);
    }
    assert!(rest.is_empty());
    let (prefix, tail) = order.split_at(order.len() * 3 / 4);
    for part in [prefix, tail] {
        for first in [0, 50, 100, 150] {
            assert!(part.iter().any(|i| (first..first + 50).contains(i)));
        }
    }
    order.sort_unstable();
    assert_eq!(order, expected);
}

#[test]
fn an_ordered_extension_built_before_adoption_gets_refreshed() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.core.waves.freeze_time();
    let space = engine.ks();
    let trainer = engine.core.hooks.before_dictionary.stop();
    fill(&engine, &space, 1, false);
    trainer.reached();
    let mut tail = WriteBatch::new();
    tail.put(&space, b"tail", b"last");
    let built = engine.core.hooks.after_ingest_build.stop();
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| engine.ingest_sorted(&tail));
        built.reached();
        trainer.release();
        finish_training(&engine);
        let active = context_of(&engine, &space).current();
        assert!(active.first.is_some());
        let stale = || {
            engine
                .core
                .waves
                .picture(space.id())
                .unwrap()
                .stale_dict_stripes(&active)
                .iter()
                .any(|&(_, bytes)| bytes != 0)
        };
        assert!(!stale());
        built.release();
        writer.join().unwrap().unwrap();
        finish_training(&engine);
        assert!(!stale());
        assert_eq!(space.get(b"tail").unwrap().unwrap(), b"last");
    });
}

#[test]
fn a_checkpoint_during_retraining_includes_concurrent_writes() {
    let scratch = Scratch::new("training-snapshot");
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.ks();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let old = context.active().unwrap().id;
    let due = due_of(&engine, &space).unwrap();
    let stop = engine.core.hooks.before_dictionary.stop();
    let replacement = batch(&space, 2, false);
    while context.arrived() < due {
        engine.ingest_sorted(&replacement).unwrap();
    }
    stop.reached();
    space.put(b"tail", b"visible").unwrap();
    engine.checkpoint_to(&scratch.0).unwrap();
    stop.release();
    drop(space);
    drop(engine);

    let reopened = Engine::open(&scratch.0, Options::default()).unwrap();
    let data = reopened.ks();
    assert_eq!(context_of(&reopened, &data).active().unwrap().id, old);
    assert_eq!(data.get(b"tail").unwrap().unwrap(), b"visible");
    for i in 0..6000u32 {
        assert_eq!(
            data.get(&i.to_be_bytes()).unwrap(),
            Some(value(i, 2, false))
        );
    }
}

#[test]
fn a_stripe_rewrite_must_cover_error_in_both_estimates() {
    let current = 100.0;
    let limit = replacement_limit(current);
    assert!(limit < current * (1.0 - ADOPTION_GAIN));
    assert!(limit > current * (1.0 - 2.0 * ADOPTION_GAIN));
}

#[test]
fn a_close_win_over_plain_encoding_can_fall_short_for_a_replacement() {
    let plain = 100.0;
    let close = plain * (1.0 - ADOPTION_GAIN * 1.5);
    assert!(close < adoption_limit(plain, None));
    assert!(close > adoption_limit(plain, Some(plain)));
    assert!(close < adoption_limit(plain, Some(plain * 2.0)));
}

fn numeric_rows(space: &Keyspace, label_len: usize) -> (WriteBatch, usize) {
    let mut batch = WriteBatch::new();
    let mut bytes = 0;
    for i in 0..2500u32 {
        let mut v: String = (0..200)
            .map(|j| {
                format!(
                    "{{count={},stamp={},next={}}},",
                    i * 37 + j,
                    1000000 + i + j * 5,
                    i + j + 3
                )
            })
            .collect();
        let label = char::from(b'a' + (i % 26) as u8);
        v.extend(std::iter::repeat_n(label, label_len));
        batch.put(space, &i.to_be_bytes(), v.as_bytes());
        bytes += 4 + v.len();
    }
    (batch, bytes)
}

#[test]
fn a_keyspace_uses_words_for_numeric_rows_and_retires_them_for_noise() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("rows").unwrap();
    // Give the list enough distinct spellings for its cost on the
    // replacement noise to exceed the adoption margin on its own.
    let (batch, bytes) = numeric_rows(&space, 4096);
    engine.ingest_sorted(&batch).unwrap();
    finish_training(&engine);
    let context = context_of(&engine, &space);
    assert!(context.active().is_some_and(|d| d.words.is_some()));
    assert_eq!(engine.stats().logical_bytes, bytes);

    // While the sample is growing, the next training must also compare
    // ordinary blocks, even with a word dictionary in use.
    let due = due_of(&engine, &space).unwrap();
    while context.arrived() < due {
        fill(&engine, &space, 1, true);
        // Keep hidden copies from diluting the dictionary's share of the sample.
        finish_training(&engine);
    }
    assert!(context.active().is_none_or(|d| d.words.is_none()));
    for i in 0..4096u32 {
        assert_eq!(
            space.get(&i.to_be_bytes()).unwrap(),
            Some(value(i, 1, true))
        );
    }
}

#[test]
fn a_retired_word_list_sets_no_replacement_margin() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let core = &engine.core;
    let mut rows = Examples::default();
    for i in 0..2048u32 {
        let start = rows.data.len() as u32;
        rows.data.extend(i.to_be_bytes());
        for j in 0..9 {
            rows.data
                .extend(format!("count={},stamp={},", i + j, i * 17 + j).bytes());
        }
        let row = Example(start, start + 4, rows.data.len() as u32);
        if i % 10 == 0 {
            rows.held.push(row);
        } else {
            rows.train.push(row);
        }
    }
    rows.places.push(0..rows.held.len());
    // One unrelated spelling fills the list. Any new list must start over.
    let gap = vec![b'x'; MAX_DICTIONARY - 4];
    let full = Words::learn(std::iter::repeat_n((&[][..], gap.as_slice()), 2)).unwrap();
    assert_eq!(full.bytes.len(), MAX_DICTIONARY);
    rows.sample = rows.data.len() + rows.train.len() * size_of::<usize>();
    let sample = rows.candidate(Some(&full), MIN_DICTIONARY).unwrap();
    let new = rows.fit(core, MIN_DICTIONARY, sample).unwrap();
    let words = new.words.as_deref();
    let extra = std::iter::repeat_n((&[][..], b"extra".as_slice()), 2);
    let grown = Words::grow(words, extra).unwrap();
    assert!(grown.bytes.starts_with(&words.unwrap().bytes));
    assert!(!words.unwrap().bytes.starts_with(&full.bytes));
    let old = SharedDictionary::new(1, new.bytes.to_vec(), core.chunks.ledger().clone())
        .unwrap()
        .with_words(full);
    let total = rows.data.len() as u64;
    let plain = rows.trial(core, total, None).total;
    assert!(rows.trial(core, total, Some(&old)).total > plain);
    assert!(rows.trial(core, total, Some(&new)).total <= plain * (1.0 - ADOPTION_GAIN));
    let chosen = rows.choose(
        core,
        total,
        Some(new),
        None,
        &Dictionaries::single(Some(old.clone())),
        false,
    );
    assert!(
        chosen
            .first
            .is_some_and(|d| d.words.is_some() && d.id != old.id)
    );
}

#[test]
fn packed_sampling_spreads_both_budgets_across_the_walk() {
    let words = Words::learn(std::iter::repeat_n((&[][..], b"count".as_slice()), 2)).unwrap();
    let mut sample = PackedTraining::new(words, MAX_SAMPLE, MAX_DICTIONARY);
    let midway = MAX_SAMPLE / 2;
    sample.raw = MAX_SAMPLE as u64;
    assert!(!sample.ahead(midway));
    sample
        .data
        .resize(MAX_DICTIONARY * crate::run::DICTIONARY_MULTIPLE, 1);
    assert!(sample.ahead(midway));
    assert!(!sample.ahead(MAX_SAMPLE));
    sample.raw = midway as u64;
    assert!(!sample.ahead(midway));
}

#[test]
fn word_timing_with_shared_key_prefixes_keeps_packed_size_stable() {
    // Each group starts with one spelling. Its neighbours share another.
    // Both the values and the long key prefixes compress well.
    fn row(i: u32) -> ([u8; 248], String) {
        use std::fmt::Write;
        let mut key = [0; 248];
        key[244..].copy_from_slice(&i.to_be_bytes());
        let group = i / 64;
        let title = if i.is_multiple_of(64) {
            "count"
        } else {
            "total"
        };
        let mut v = format!("{{row={i},");
        for j in 0..16 {
            write!(
                v,
                "{{{title}={},stamp={},next={}}},",
                group * 37 + j,
                1_000_000 + group + j * 5,
                group + j + 3
            )
            .unwrap();
        }
        (key, v)
    }

    let load = |supersede| {
        let engine = Engine::in_memory(Options {
            background_threads: 3,
            ..Options::default()
        })
        .unwrap();
        engine.core.waves.freeze_time();
        let space = engine.ks();
        let context = context_of(&engine, &space);
        let first = engine.core.hooks.before_dictionary.stop();
        let mut sparse = WriteBatch::new();
        for i in 0..12_288 {
            let (k, v) = row(i * 64);
            sparse.put(&space, &k, v.as_bytes());
        }
        engine.ingest_sorted(&sparse).unwrap();
        assert!(engine.engine_stats().run_bytes >= MIN_STORED);
        first.reached();
        // Fill the first thousand groups in reverse so they wait for a gather.
        for i in (0..64_000u32).rev().filter(|i| !i.is_multiple_of(64)) {
            let (k, v) = row(i);
            space.put(&k, v.as_bytes()).unwrap();
        }
        engine.flush().unwrap();
        if supersede {
            engine.core.waves.quiet_now();
        }
        let second = engine.core.hooks.before_dictionary.stop();
        first.release();
        second.reached();
        let words = || context.active().is_some_and(|d| d.words.is_some());
        assert_eq!(words(), !supersede);
        second.release();
        finish_training(&engine);
        (engine.engine_stats().run_bytes, words())
    };
    let (early, first) = load(false);
    let (late, second) = load(true);
    assert!(
        early.abs_diff(late) <= early.min(late) / 20,
        "{early} vs {late}"
    );
    assert!(first && second);
}

#[test]
fn a_pause_before_overwrites_keeps_the_packed_size_stable() {
    let load = |pause| {
        let engine = Engine::in_memory(Options {
            background_threads: 3,
            ..Options::default()
        })
        .unwrap();
        engine.core.waves.freeze_time();
        let space = engine.ks();
        let first = engine.core.hooks.before_dictionary.stop();
        let write = |seed| {
            for i in (0..6000u32).rev() {
                space.put(&i.to_be_bytes(), &value(i, seed, false)).unwrap();
            }
            engine.flush().unwrap();
        };
        write(1);
        first.reached();
        if pause {
            first.release();
            finish_training(&engine);
            write(2);
        } else {
            write(2);
            engine.core.waves.quiet_now();
            first.release();
        }
        finish_training(&engine);
        engine.engine_stats().run_bytes
    };
    let early = load(false);
    let late = load(true);
    assert!(
        early.abs_diff(late) <= early.min(late) / 20,
        "{early} vs {late}"
    );
}

#[test]
fn a_word_stripe_switches_to_smaller_columns() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.ks();
    let context = context_of(&engine, &space);
    // The long labels fit in the word list. Columns can also take
    // the changing fields directly from the key.
    let mut rng = crate::test_support::Rng(71);
    let mut batch = WriteBatch::new();
    for group in 0..128 {
        let label: String = (0..480)
            .map(|_| char::from(b'a' + (rng.next() % 26) as u8))
            .collect();
        for i in 0..256u32 {
            let id = (group * 256 + i).wrapping_mul(2654435761);
            let key = format!("{group:03}/{i:03}/{id}/item");
            let value = format!("title={label};id={id};next={id};other={id};");
            batch.put(&space, key.as_bytes(), value.as_bytes());
        }
    }
    let rows = || {
        batch.records().map(|(_, k, v)| {
            let Value::Bytes(v) = v else { unreachable!() };
            (k, v)
        })
    };
    let words = Words::learn(rows()).unwrap();
    let dict = SharedDictionary::train(
        &rows()
            .take(512)
            .flat_map(|(_, v)| v.iter().copied())
            .collect::<Vec<_>>(),
        &rows().take(512).map(|(_, v)| v.len()).collect::<Vec<_>>(),
        MIN_DICTIONARY,
        engine.core.chunks.ledger().clone(),
    )
    .unwrap()
    .with_words(words);
    context.install_for_test(dict);
    context
        .state
        .lock()
        .unwrap()
        .trained
        .as_mut()
        .unwrap()
        .settled = false;
    let stop = engine.core.hooks.before_dictionary.stop();
    engine.ingest_sorted(&batch).unwrap();
    stop.reached();
    let runs = || engine.core.waves.picture(space.id()).unwrap().packed_runs();
    assert!(
        runs()
            .iter()
            .all(|run| run.dictionary().unwrap().words.is_some())
    );
    let before = engine.engine_stats().run_bytes;
    stop.release();
    finish_training(&engine);
    let after = engine.engine_stats().run_bytes;
    assert!(
        runs().iter().any(|run| run.has_columns()),
        "{before} -> {after}"
    );
    assert!(after * 4 < before * 3, "{before} -> {after}");
}

#[test]
fn a_short_vocabulary_pays_for_a_minimum_dictionary() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.ks();
    // A block cannot see all the alternatives. Even the smallest
    // dictionary can keep all of them.
    let mut rng = crate::test_support::Rng(83);
    let values: Vec<Vec<u8>> = (0..12)
        .map(|_| (0..512).map(|_| rng.next() as u8).collect())
        .collect();
    let mut batch = WriteBatch::new();
    for i in 0..3000u32 {
        let mut row = values[rng.below(values.len())].clone();
        row.extend((0..64).map(|_| rng.next() as u8));
        batch.put(&space, &i.to_be_bytes(), &row);
    }
    engine.ingest_sorted(&batch).unwrap();
    finish_training(&engine);
    let d = context_of(&engine, &space).active().unwrap();
    assert!(d.bytes.len() <= MIN_DICTIONARY, "{d:?}");
}

#[test]
fn distant_column_neighbourhoods_keep_their_own_layout() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let mut sample = Sample::default();
    sample.examples.limit = MAX_SAMPLE;
    // Adjacent places have different long literals. Both layouts can
    // recover the numbers from the key.
    for group in 0..160u32 {
        let mut rng = crate::test_support::Rng(u64::from(group % 7) + 319);
        let label: String = (0..480)
            .map(|_| char::from(b'a' + (rng.next() % 26) as u8))
            .collect();
        let mut place = sample.start();
        for i in 0..64 {
            let id = (group * 64 + i).wrapping_mul(2654435761);
            let key = format!("{group:03}/{i:03}/{id}");
            let text = if group % 7 == 0 {
                format!("title={label};id={id};next={id};other={id};")
            } else {
                format!("name={label};other={id};next={id};id={id};")
            };
            sample.observe(&mut place, key.as_bytes(), text.as_bytes());
        }
    }
    let mut rows = sample.examples;
    rows.sample = rows.data.len();
    let candidate = rows.candidate(None, MIN_DICTIONARY).unwrap();
    let words = rows.fit(&engine.core, MIN_DICTIONARY, candidate).unwrap();
    let total = rows.sample as u64 * SAMPLED_SHARE;
    let choice = rows.choose(
        &engine.core,
        total,
        Some(words),
        None,
        &Dictionaries::default(),
        false,
    );
    assert!(choice.iter().next().is_none());
}

#[test]
fn a_small_sorted_store_keeps_plain_blocks() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.ks();
    let mut batch = WriteBatch::new();
    let mut rng = crate::test_support::Rng(11);
    for i in 0..32_768u32 {
        let mut row = format!("row={i};field={};", "abc".repeat(160)).into_bytes();
        row.extend((0..36).map(|_| rng.next() as u8));
        batch.put(&space, &i.to_be_bytes(), &row);
    }
    engine.ingest_sorted(&batch).unwrap();
    finish_training(&engine);
    assert!(engine.engine_stats().run_bytes >= MIN_STORED);
    assert!(due_of(&engine, &space).is_some());
    assert!(context_of(&engine, &space).active().is_none());
}

#[test]
fn separated_places_share_two_forms_and_keep_a_cut_across_a_gap() {
    let mut rows = Examples::default();
    for key in [b"aa", b"bb", b"cc", b"dd", b"ee"] {
        let start = rows.data.len() as u32;
        rows.data.extend(key);
        rows.places.push(rows.held.len()..rows.held.len() + 1);
        rows.held.push(Example(start, start + 2, start + 2));
    }
    let trial = |places: Vec<f64>| Trial {
        total: places.iter().sum(),
        dictionary: 0.,
        places,
    };
    let plain = trial(vec![10., 10., 90., 90., 10.]);
    let words = trial(vec![90., 90., 10., 10., 90.]);
    let (_, first, cuts) = rows
        .ranges(&plain, &words, &Dictionaries::default())
        .unwrap();
    assert!(!first);
    assert_eq!(cuts, [b"c", b"e"]);
    let pool = crate::chunk::ChunkPool::with_slots(0, 1);
    let table = Words::learn(std::iter::repeat_n((&[][..], b"title".as_slice()), 2)).unwrap();
    let samples: Vec<_> = (0..256).map(|i| value(i, 3, false)).collect();
    let dict = SharedDictionary::train(
        &samples.concat(),
        &samples.iter().map(Vec::len).collect::<Vec<_>>(),
        MIN_DICTIONARY,
        pool.ledger().clone(),
    )
    .unwrap()
    .with_words(table);
    let old =
        Dictionaries::alternating(None, Some(dict), vec![b"bc".to_vec(), b"ef".to_vec()]).unwrap();
    let (_, _, kept) = rows.ranges(&plain, &words, &old).unwrap();
    // The second boundary puts "ee" in the wrong form, so both are reconsidered.
    assert_eq!(kept, cuts);
    let old = Dictionaries::alternating(
        None,
        old.iter().next().cloned(),
        vec![b"bc".to_vec(), b"de".to_vec()],
    )
    .unwrap();
    assert_eq!(
        rows.ranges(&plain, &words, &old).unwrap().2,
        old.ranges.as_ref().unwrap().cuts
    );
    assert!(rows.ranges(&plain, &plain, &old).is_none());

    // A small saving pays for keeping the existing ranges, but would
    // not justify cutting the same files for the first time.
    let plain = trial(vec![10., 10., 11., 11., 10.]);
    let words = trial(vec![11., 11., 10., 10., 11.]);
    assert!(
        rows.ranges(&plain, &words, &Dictionaries::default())
            .is_none()
    );
    assert_eq!(
        rows.ranges(&plain, &words, &old).unwrap().2,
        old.ranges.unwrap().cuts
    );
}
