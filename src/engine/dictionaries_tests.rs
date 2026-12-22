use super::*;
use crate::test_support::Scratch;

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

fn context_of(engine: &Engine, space: &Keyspace) -> Arc<DictionaryContext> {
    engine.core.read_shared().keyspaces[&space.id()]
        .dictionaries
        .clone()
}

fn finish_training(engine: &Engine) {
    let pool = &engine.core.waves;
    pool.tidy(&engine.core);
}

fn compact(engine: &Engine) {
    let pool = &engine.core.waves;
    pool.tidy(&engine.core);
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
    let engine = Engine::in_memory(Options::default()).unwrap();
    let data = engine.keyspace("data").unwrap();
    let noise = engine.keyspace("noise").unwrap();
    let small = engine.keyspace("small").unwrap();
    small.put(b"key", b"value").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    assert!(context_of(&engine, &small).active().is_none());
    assert!(
        context_of(&engine, &small)
            .state
            .lock()
            .unwrap()
            .last_attempt
            .is_none()
    );
    fill(&engine, &data, 1, false);
    finish_training(&engine);
    assert!(context_of(&engine, &data).active().is_some());
    fill(&engine, &noise, 2, true);
    finish_training(&engine);
    assert!(context_of(&engine, &noise).active().is_none());
    assert!(context_of(&engine, &small).active().is_none());
    let pool = &engine.core.waves;
    let context = context_of(&engine, &noise);
    let attempt = context.state.lock().unwrap().last_attempt;
    assert!(attempt.is_some());
    noise.put(b"z", b"tiny").unwrap();
    engine.flush().unwrap();
    pool.tidy(&engine.core);
    assert_eq!(context.state.lock().unwrap().last_attempt, attempt);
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
    let engine = Engine::in_memory(Options::default()).unwrap();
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
