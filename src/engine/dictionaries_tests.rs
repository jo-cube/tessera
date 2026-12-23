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
fn training_adopts_useful_tables_and_rejects_noise_and_small_keyspaces() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let data = engine.keyspace("data").unwrap();
    let noise = engine.keyspace("noise").unwrap();
    let small = engine.keyspace("small").unwrap();
    small.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert!(context_of(&engine, &small).active().is_none());
    assert_eq!(due_of(&engine, &small), None);
    fill(&engine, &data, 1, false);
    finish_training(&engine);
    assert!(context_of(&engine, &data).active().is_some());
    fill(&engine, &noise, 2, true);
    finish_training(&engine);
    assert!(context_of(&engine, &noise).active().is_none());
    assert!(context_of(&engine, &small).active().is_none());
    // Noise is not tried again for a few more records.
    let due = due_of(&engine, &noise);
    assert!(due.is_some());
    noise.put(b"z", b"tiny").unwrap();
    engine.flush().unwrap();
    finish_training(&engine);
    assert_eq!(due_of(&engine, &noise), due);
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

#[test]
fn a_dropped_keyspace_discards_training_without_delaying_its_drop() {
    use std::sync::mpsc::sync_channel;
    let engine = Engine::in_memory(Options::default()).unwrap();
    let space = engine.keyspace("doomed").unwrap();
    let context = context_of(&engine, &space);
    let (entered, ready) = sync_channel(0);
    let (release, resume) = sync_channel(0);
    let resume = Mutex::new(resume);
    *engine.core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        entered.send(()).unwrap();
        resume.lock().unwrap().recv().unwrap();
    }));
    std::thread::scope(|scope| {
        fill(&engine, &space, 3, false);
        let task = scope.spawn(|| finish_training(&engine));
        ready.recv().unwrap();
        engine.drop_keyspace("doomed").unwrap();
        let recreated = engine.keyspace("doomed").unwrap();
        recreated.put(b"key", b"new keyspace").unwrap();
        release.send(()).unwrap();
        task.join().unwrap();
        assert!(context_of(&engine, &recreated).active().is_none());
    });
    assert!(context.active().is_none());
}

#[test]
fn closing_during_dictionary_training_joins_the_trainer() {
    let options = Options::default();
    let core = Core::new(&options);
    let engine = Engine::start(core, &options, None, None).unwrap();
    let core = engine.core.clone();
    let (entered, ready) = std::sync::mpsc::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let resume = Mutex::new(resume);
    *core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        entered.send(()).unwrap();
        resume.lock().unwrap().recv().unwrap();
    }));
    fill(&engine, &engine.ks(), 3, false);
    ready.recv().unwrap();
    let task = std::thread::spawn(move || engine.close());
    crate::test_support::wait_until(|| core.is_closing());
    assert!(!task.is_finished());
    release.send(()).unwrap();
    task.join().unwrap().unwrap();
    assert_eq!(Arc::strong_count(&core), 1);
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
        .join("dicts")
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
    *engine.core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        // Later trainings find nobody to wait for.
        if entered.send(()).is_ok() {
            resume.lock().unwrap().recv().unwrap();
        }
    }));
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
    assert_eq!(trainings.load(Ordering::Relaxed) as usize, finished + 1);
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
    assert_eq!(trainings.load(Ordering::Relaxed), 2);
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
    assert_eq!(trainings.load(Ordering::Relaxed), 1);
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
fn dictionary_retrains_on_drift_in_waves() {
    let engine = Engine::in_memory(Options {
        memtable_size: 1 << 20,
        background_threads: 2,
        ..Options::default()
    })
    .unwrap();
    let space = engine.keyspace("drift").unwrap();
    let context = context_of(&engine, &space);
    let write = |round: u32, schema| {
        for i in 0..3500u32 {
            space
                .put(&i.to_be_bytes(), &value(round * 3500 + i, schema, false))
                .unwrap();
        }
        engine.flush().unwrap();
        engine.wait_for_compaction().unwrap();
    };
    write(0, 0);
    let first = context.active().unwrap();
    for round in 0..8 {
        write(round, 1);
    }
    assert_ne!(first.id, context.active().unwrap().id);
    engine.close().unwrap();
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
