use super::*;
use crate::test_support::Scratch;

fn manual() -> Options {
    Options {
        background_compaction: None,
        ..Options::default()
    }
}

fn value(i: u32, seed: u32, noise: bool) -> Vec<u8> {
    let mut random = crate::test_support::Rng(u64::from(i) + (u64::from(seed) << 32));
    if noise {
        return (0..512).map(|_| random.next() as u8).collect();
    }
    let mut out = format!("{{\"schema\":{seed},\"id\":{i},");
    for field in 0..24 {
        out.push_str(&format!(
            "\"field-{field}\":\"vocabulary-{seed}-{:04}-shared-content\",",
            random.next() % 2048
        ));
    }
    out.push('}');
    out.into_bytes()
}

fn fill(engine: &Engine, space: &Keyspace, seed: u32, noise: bool) {
    engine.ingest_sorted(&batch(space, seed, noise)).unwrap();
}

/// One flush of records. Noise is stored at its full size, so fewer of its
/// records pass the training floor.
fn batch(space: &Keyspace, seed: u32, noise: bool) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for i in 0..if noise { 1024 } else { 6000u32 } {
        batch.put(space, &i.to_be_bytes(), &value(i, seed, noise));
    }
    batch
}

/// Encodes at least `bytes` more into `space` as cheaply as possible: runs
/// of zero values under keys above every fill's.
fn grow(engine: &Engine, space: &Keyspace, bytes: u64) {
    let context = context_of(engine, space);
    let goal = context.observation().raw + bytes;
    let mut batch = WriteBatch::new();
    for key in 0..4096u32 {
        batch.put(
            space,
            &[&[0xff][..], &key.to_be_bytes()].concat(),
            &[0; 1 << 10],
        );
    }
    while context.observation().raw < goal {
        engine.ingest_sorted(&batch).unwrap();
    }
}

fn context_of(engine: &Engine, space: &Keyspace) -> Arc<DictionaryContext> {
    engine.core.read_shared().keyspaces[&space.id()]
        .dictionaries
        .clone()
}

fn finish_training(engine: &Engine) {
    if let Some(pool) = &engine.core.waves {
        pool.tidy(&engine.core);
    } else {
        assert!(engine.core.train_dictionary().unwrap());
    }
}

fn compact(engine: &Engine) {
    if let Some(pool) = &engine.core.waves {
        pool.tidy(&engine.core);
        return;
    }
    let policy = CompactionPolicy {
        max_overlap: 1,
        ..CompactionPolicy::default()
    };
    let mut workspace = MergeWorkspace::new();
    while engine
        .core
        .compact(policy, &mut workspace)
        .unwrap()
        .is_some()
    {}
}

#[test]
fn training_adopts_useful_tables_and_rejects_noise_and_small_keyspaces() {
    let min = MIN_DICTIONARY * SAMPLE_MULTIPLE;
    assert_eq!(waiting_sample(MIN_DICTIONARY, MIN_STORED, 1024), 1024);
    assert_eq!(waiting_sample(MIN_DICTIONARY, MIN_STORED, min * 2), min);
    assert_eq!(waiting_sample(128 << 10, 2 << 20, 8 << 20), 2 << 20);
    assert_eq!(
        waiting_sample(MAX_DICTIONARY, 4 << 20, 32 << 20),
        MAX_SAMPLE
    );
    let engine = Engine::in_memory(manual()).unwrap();
    let data = engine.keyspace("data").unwrap();
    let noise = engine.keyspace("noise").unwrap();
    let small = engine.keyspace("small").unwrap();
    small.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert!(context_of(&engine, &small).active().is_none());
    if engine.core.waves.is_some() {
        assert!(
            context_of(&engine, &small)
                .state
                .lock()
                .unwrap()
                .last_attempt
                .is_none()
        );
    } else {
        assert!(!engine.core.train_dictionary().unwrap());
    }
    fill(&engine, &data, 1, false);
    finish_training(&engine);
    assert!(context_of(&engine, &data).active().is_some());
    fill(&engine, &noise, 2, true);
    finish_training(&engine);
    assert!(context_of(&engine, &noise).active().is_none());
    assert!(context_of(&engine, &small).active().is_none());
    if let Some(pool) = &engine.core.waves {
        let context = context_of(&engine, &noise);
        let attempt = context.state.lock().unwrap().last_attempt;
        assert!(attempt.is_some());
        noise.put(b"z", b"tiny").unwrap();
        engine.flush().unwrap();
        pool.tidy(&engine.core);
        assert_eq!(context.state.lock().unwrap().last_attempt, attempt);
    } else {
        assert!(
            !engine.core.train_dictionary().unwrap(),
            "rejections wait for another byte window"
        );
    }
}

#[test]
fn flush_compaction_and_checkpoint_keep_multiple_dictionary_generations() {
    let scratch = Scratch::new("shared-dictionaries");
    let engine = Engine::in_memory(manual()).unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let first = context.active().expect("adopted dictionary");
    // A normal flush captures the active immutable dictionary.
    space.put(b"z", b"first generation").unwrap();
    engine.flush().unwrap();
    if let Some(pool) = &engine.core.waves {
        assert!(
            pool.picture(space.id())
                .unwrap()
                .packed_runs()
                .iter()
                .any(|run| run.dictionary().is_some_and(|d| d.id == first.id))
        );
    } else {
        assert!(
            engine.core.read_shared().keyspaces[&space.id()]
                .runs
                .iter()
                .any(|r| r.run.dictionary().is_some_and(|d| d.id == first.id))
        );
    }
    let snapshot = engine.snapshot();
    let weak = Arc::downgrade(&first);
    // A new schema expands stored data until the adoption's wait has been
    // encoded.
    let due = {
        let state = context.state.lock().unwrap();
        state.last_attempt.unwrap() + state.interval
    };
    let schema = batch(&space, 200, false);
    while context.observation().raw < due {
        engine.ingest_sorted(&schema).unwrap();
    }
    finish_training(&engine);
    let second = context.active().expect("replacement dictionary");
    assert_ne!(first.id, second.id);
    space.put(b"zz", b"second generation").unwrap();
    engine.flush().unwrap();
    engine.checkpoint_to(&scratch.0).unwrap();
    let reopened = Engine::open(&scratch.0, manual()).unwrap();
    let recovered = reopened.keyspace("data").unwrap();
    assert_eq!(recovered.get(b"z").unwrap().unwrap(), b"first generation");
    assert_eq!(recovered.get(b"zz").unwrap().unwrap(), b"second generation");
    assert_eq!(
        context_of(&reopened, &recovered).active().unwrap().id,
        second.id
    );
    drop(recovered);
    drop(reopened);
    compact(&engine);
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
    let engine = Engine::in_memory(manual()).unwrap();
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
    let options = manual();
    let mut core = Core::new(&options);
    core.enable_waves();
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
fn leveled_encodes_during_training_count_toward_the_next_window() {
    use std::sync::mpsc::sync_channel;

    let engine = Engine::in_memory(manual()).unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    let context = context_of(&engine, &space);
    let claimed = context.observation();
    let (entered, ready) = sync_channel(0);
    let (release, resume) = sync_channel(0);
    let resume = Mutex::new(resume);
    *engine.core.before_dictionary.lock().unwrap() = Some(Arc::new(move || {
        entered.send(()).unwrap();
        resume.lock().unwrap().recv().unwrap();
    }));
    std::thread::scope(|scope| {
        let task = scope.spawn(|| engine.core.train_dictionary().unwrap());
        ready.recv().unwrap();
        // Grow the stored data and encode the longest wait an adoption can
        // set, many times the bytes sampled, which were at most those held,
        // while the trainer holds the immutable sample from before these
        // encodes.
        let window = super::WINDOW_MIN.max(super::WINDOW_MULTIPLE * MAX_DICTIONARY as u64);
        let wait = window.max(super::SAMPLE_INTERVAL * claimed.raw);
        grow(&engine, &space, wait);
        release.send(()).unwrap();
        assert!(task.join().unwrap());
    });
    *engine.core.before_dictionary.lock().unwrap() = None;
    assert!(
        context.active().is_some(),
        "the held sample must be adopted"
    );
    {
        let state = context.state.lock().unwrap();
        assert_eq!(state.last_attempt, Some(claimed.raw));
        assert_eq!(
            (
                state.previous.raw,
                state.previous.stored,
                state.previous.probe,
                state.previous.probe_current,
            ),
            (
                claimed.raw,
                claimed.stored,
                claimed.probe,
                claimed.probe_current
            ),
        );
    }
    assert!(
        engine.core.claim_training().is_some(),
        "encodes completed during training must make the next attempt eligible"
    );
}

#[test]
fn recovery_rejects_dictionary_file_corruption() {
    let scratch = Scratch::new("dictionary-corruption");
    let engine = Engine::in_memory(manual()).unwrap();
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
        Engine::open(&scratch.0, manual()).unwrap_err().kind(),
        ErrorKind::Corruption
    );
}

#[test]
fn leveled_unchanged_data_waits_for_its_sample_many_times_over_then_backs_off() {
    let engine = Engine::in_memory(manual()).unwrap();
    // The waits below, not the least window, decide each attempt.
    engine
        .core
        .dictionary_window_min
        .store(1 << 20, Ordering::Relaxed);
    let context = context_of(&engine, &engine.ks());
    fill(&engine, &engine.ks(), 2, true);
    let first = context.observation().raw;
    assert!(engine.core.train_dictionary().unwrap());
    assert!(context.active().is_none());
    // The whole keyspace was sampled: its bytes encoded twice would make a
    // kept choice due, but the wait is many times the sample.
    let wait = context.state.lock().unwrap().interval;
    assert!(wait > 2 * first, "the wait is many times the sample");
    while context.observation().raw < first + wait {
        assert!(
            !engine.core.train_dictionary().unwrap(),
            "unchanged data is not due before its wait"
        );
        fill(&engine, &engine.ks(), 2, true);
        compact(&engine);
    }
    assert!(engine.core.train_dictionary().unwrap());
    assert!(context.active().is_none());
    let state = context.state.lock().unwrap();
    assert!(
        state.interval >= 2 * (state.last_attempt.unwrap() - first),
        "a kept choice waits twice as many bytes as its attempt did"
    );
}

#[test]
fn leveled_a_refused_training_admission_keeps_its_drift_window() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(64 << 20),
        ..manual()
    })
    .unwrap();
    engine
        .core
        .dictionary_window_min
        .store(1 << 20, Ordering::Relaxed);
    let space = engine.ks();
    let context = context_of(&engine, &space);
    // First attempt on noise sets a high ratio baseline and a long retry interval.
    fill(&engine, &space, 2, true);
    assert!(engine.core.train_dictionary().unwrap());
    assert!(context.active().is_none());
    let first = context.state.lock().unwrap().last_attempt.unwrap();
    let wait = context.state.lock().unwrap().interval;
    let target = (engine.core.read_shared().keyspaces[&space.id()].run_bytes
        / crate::run::DICTIONARY_MULTIPLE)
        .clamp(crate::run::MIN_DICTIONARY, crate::run::MAX_DICTIONARY);
    let window = (1 << 20).max(super::WINDOW_MULTIPLE * target as u64);
    assert!(wait > window, "interval must exceed one observation window");

    // Encode one observation window of highly compressible data: ratio drops
    // past the 20% change threshold while the retry interval has not elapsed.
    grow(&engine, &space, window + (1 << 20));
    let observed = context.observation().raw;
    let target_after = (engine.core.read_shared().keyspaces[&space.id()].run_bytes
        / crate::run::DICTIONARY_MULTIPLE)
        .clamp(crate::run::MIN_DICTIONARY, crate::run::MAX_DICTIONARY);
    let window_after = (1 << 20).max(super::WINDOW_MULTIPLE * target_after as u64);
    assert!(
        observed - first >= window_after && observed - first < wait,
        "attempt must be triggered by ratio change, not interval expiry"
    );

    // Hold a build at the memory ceiling so training admission is refused.
    let held = engine
        .core
        .resources
        .try_admit_build(crate::ledger::BuildClass::Piece, 64 << 20)
        .expect("piece build admitted");
    let before_refusal = context.state.lock().unwrap().previous.raw;
    assert!(
        engine.core.claim_training().is_none(),
        "training must be refused while the build bound is occupied"
    );
    assert_eq!(
        context.state.lock().unwrap().previous.raw,
        before_refusal,
        "a refused admission must not advance the observation window"
    );
    drop(held);

    // Once admission opens, the same observation window still triggers training.
    assert!(
        engine.core.claim_training().is_some(),
        "a refused admission must not consume the window that showed drift"
    );
}

#[test]
fn leveled_each_reopened_keyspace_may_attempt_once() {
    let scratch = Scratch::new("dictionary-recovery-growth");
    let engine = Engine::in_memory(manual()).unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    assert!(engine.core.train_dictionary().unwrap());
    let active = context_of(&engine, &space)
        .active()
        .expect("initial dictionary");
    // Grow stored bytes past 2 * DICTIONARY_MULTIPLE * active.len() before checkpointing.
    let target_bytes = active
        .bytes
        .len()
        .max(crate::run::MIN_DICTIONARY)
        .saturating_mul(2 * crate::run::DICTIONARY_MULTIPLE);
    let mut seed = 10u32;
    while engine.core.read_shared().keyspaces[&space.id()].run_bytes < target_bytes {
        fill(&engine, &space, seed, false);
        seed += 1;
    }
    engine.checkpoint_to(&scratch.0).unwrap();
    let reopened = Engine::open(&scratch.0, manual()).unwrap();
    assert!(
        reopened.core.train_dictionary().unwrap(),
        "recovery must not set target from current stored bytes and block growth retraining"
    );
}

#[test]
fn engine_and_keyspace_stats_include_dictionary_storage_consistently() {
    let engine = Engine::in_memory(manual()).unwrap();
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
    let mut rng = crate::test_support::Rng(981);
    let chunk = crate::run::SAMPLE_CHUNK;
    let mut sample = vec![0; chunk * 16];
    for bytes in sample.as_chunks_mut::<8>().0 {
        *bytes = rng.next().to_le_bytes();
    }
    let noise = |s: &[u8]| crate::run::incompressible_sample(s, &[chunk; 16], Default::default());
    assert!(noise(&sample));
    sample.copy_within(0..chunk, chunk);
    assert!(!noise(&sample));

    let engine = Engine::in_memory(manual()).unwrap();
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
        big.extend_from_slice(&rng.next().to_le_bytes());
        big.extend_from_slice(&rng.next().to_le_bytes());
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

#[test]
fn leveled_a_sliced_flush_keeps_its_captured_dictionary_during_adoption() {
    let engine = Engine::in_memory(Options {
        block_size: 64,
        background_threads: 1,
        ..manual()
    })
    .unwrap();
    let space = engine.keyspace("data").unwrap();
    fill(&engine, &space, 1, false);
    assert!(engine.core.train_dictionary().unwrap());
    let context = context_of(&engine, &space);
    let dictionary = context.active().expect("adopted dictionary");
    for key in 0..6000u32 {
        space
            .put(&key.to_be_bytes(), &value(key, 2, false))
            .unwrap();
    }
    let changed = Arc::new(AtomicBool::new(false));
    let changed_in_slice = changed.clone();
    *engine.core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |at| {
        if at == 1 {
            context.state.lock().unwrap().active = None;
            changed_in_slice.store(true, Ordering::SeqCst);
        }
        Box::new(())
    }));
    let built = engine.core.begin_flush().unwrap().build();
    assert!(
        changed.load(Ordering::SeqCst),
        "the flush must cross a slice boundary"
    );
    assert!(
        built
            .runs()
            .all(|run| run.dictionary().is_some_and(|d| d.id == dictionary.id)),
        "every slice must use the dictionary captured by the flush"
    );
}

/// A record of 24 tokens, each one of 128 random words of its field; the
/// first `shifted` fields draw from a newer vocabulary.
fn drifted(i: u32, shifted: usize) -> Vec<u8> {
    let mut random = crate::test_support::Rng(u64::from(i));
    let mut out = format!("{i}:");
    for field in 0..24u64 {
        let generation = u64::from(field < shifted as u64);
        let word = random.next() % 128;
        let mut vocabulary = crate::test_support::Rng((generation << 40) | (field << 20) | word);
        out.push_str(&format!("{:016x} ", vocabulary.next()));
    }
    out.into_bytes()
}

#[test]
fn gradually_changing_data_retrains_and_adopts_a_better_dictionary() {
    let engine = Engine::in_memory(manual()).unwrap();
    let space = engine.keyspace("data").unwrap();
    let rewrite = |shifted| {
        let mut batch = WriteBatch::new();
        for i in 0..5_000u32 {
            batch.put(&space, &i.to_be_bytes(), &drifted(i, shifted));
        }
        engine.ingest_sorted(&batch).unwrap();
        compact(&engine);
    };
    rewrite(0);
    finish_training(&engine);
    let context = context_of(&engine, &space);
    let first = context.active().expect("initial dictionary");
    // Each rewrite moves one more field to its newer vocabulary: the stored
    // ratio rises by a few percent at a time, never by the drift rule's
    // fifth. An attempt is due once rewrites have encoded many times the
    // bytes the last one sampled.
    for shifted in 1..=24 {
        rewrite(shifted);
        if engine.core.waves.is_none() {
            engine.core.train_dictionary().unwrap();
        }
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
