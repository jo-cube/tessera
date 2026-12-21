//! Many keyspaces in one engine: isolation of keys, scans and statistics,
//! atomic batches across keyspaces, drop and recreate, checkpoints and
//! recovery, compaction fairness, the keyspace limit and a randomized model.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use crate::engine::{CompactionPolicy, Engine, ErrorKind, Keyspace, Options, WriteBatch};
use crate::test_support::{Rng, campaign_seed};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn manual() -> Options {
    Options {
        background_compaction: None,
        ..Options::default()
    }
}

/// Small memtables and runs, so that a few hundred records flush and
/// compact, with the background worker.
fn small() -> Options {
    Options {
        memtable_size: 32 << 10,
        target_run_len: 8 << 10,
        background_compaction: Some(CompactionPolicy::default()),
        ..Options::default()
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("tessera-keyspaces-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every live record of `ks` as `reader` sees it, by a full scan, checked
/// against point reads and a multi-get.
fn contents(reader: &mut crate::Reader<'_>, ks: &Keyspace) -> Model {
    let mut out = Model::new();
    let mut scan = reader.range(ks, ..);
    while let Some((key, value)) = scan.next().unwrap() {
        assert!(out.insert(key.to_vec(), value.to_vec()).is_none());
    }
    drop(scan);
    let keys: Vec<&Vec<u8>> = out.keys().collect();
    let values: Vec<Option<Vec<u8>>> = reader
        .multi_get(ks, &keys)
        .unwrap()
        .iter()
        .map(|value| value.map(<[u8]>::to_vec))
        .collect();
    for (key, value) in keys.iter().zip(values) {
        assert_eq!(value.as_ref(), out.get(*key));
        assert_eq!(
            reader.get(ks, key).unwrap(),
            out.get(*key).map(Vec::as_slice)
        );
    }
    out
}

fn scan(reader: &mut crate::Reader<'_>, ks: &Keyspace, prefix: &[u8]) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    let mut scan = reader.prefix(ks, prefix);
    while let Some((key, _)) = scan.next().unwrap() {
        keys.push(key.to_vec());
    }
    keys
}

/// The same keys in keyspaces whose IDs take one and two prefix bytes, in
/// memtables and in runs, read back apart; scans of each stay in it; and
/// dropping one leaves the others' data and figures alone.
#[test]
fn keyspaces_hold_the_same_keys_apart() {
    let engine = Engine::in_memory(manual()).unwrap();
    let all: Vec<Keyspace> = (0..130)
        .map(|i| engine.keyspace(&format!("ks{i:03}")).unwrap())
        .collect();
    let picked = [&all[0], &all[1], &all[127], &all[128], &all[129]];
    assert_eq!(all[129].id(), 129);
    for (round, flush) in [(0u8, true), (1, false)] {
        for (i, ks) in picked.iter().enumerate() {
            for key in [&b"a"[..], b"ab", b"b", b"\xff"] {
                ks.put(key, &[i as u8, round]).unwrap();
            }
            ks.put(format!("own{i}").as_bytes(), b"").unwrap();
        }
        if flush {
            engine.flush().unwrap();
        }
    }
    picked[2].delete(b"b").unwrap();
    let check = |reader: &mut crate::Reader<'_>| {
        for (i, ks) in picked.iter().enumerate() {
            let model = contents(reader, ks);
            let mut expected: Model = [&b"a"[..], b"ab", b"b", b"\xff"]
                .into_iter()
                .filter(|key| i != 2 || *key != b"b")
                .map(|key| (key.to_vec(), vec![i as u8, 1]))
                .collect();
            expected.insert(format!("own{i}").into_bytes(), Vec::new());
            assert_eq!(model, expected, "keyspace {i}");
            assert_eq!(scan(reader, ks, b"a"), [b"a".to_vec(), b"ab".to_vec()]);
            assert_eq!(scan(reader, ks, b"own"), [format!("own{i}").into_bytes()]);
            let mut range = reader.range(ks, &b"b"[..]..);
            let mut keys = Vec::new();
            while let Some((key, _)) = range.next().unwrap() {
                keys.push(key.to_vec());
            }
            // "b", "\xff" and "own{i}", but "b" is deleted in keyspace 2.
            assert_eq!(keys.len(), if i == 2 { 2 } else { 3 }, "keyspace {i}");
        }
        // Keyspaces never written to stay empty in every read path.
        assert!(contents(reader, &all[2]).is_empty());
        assert_eq!(reader.get(&all[126], b"a").unwrap(), None);
    };
    check(&mut engine.reader());
    let snapshot = engine.snapshot();
    check(&mut snapshot.reader());
    engine.flush().unwrap();
    while engine
        .compact(&mut crate::engine::MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    engine.wait_for_compaction().unwrap();
    check(&mut engine.reader());

    let stats = engine.stats();
    assert_eq!(stats.keyspaces.len(), 130);
    let stored: usize = stats.keyspaces.iter().map(|ks| ks.stored_bytes).sum();
    assert_eq!(stored, stats.stored_bytes);
    let logical: usize = stats.keyspaces.iter().map(|ks| ks.logical_bytes).sum();
    assert_eq!(logical, stats.logical_bytes);
    assert_logical_bytes(&engine, true);
    let before: Vec<_> = stats
        .keyspaces
        .iter()
        .filter(|ks| ks.name != "ks128")
        .cloned()
        .collect();
    assert!(engine.drop_keyspace("ks128").unwrap());
    let after = engine.stats();
    assert_eq!(after.keyspaces, before);
    assert_eq!(
        after.stored_bytes,
        before.iter().map(|ks| ks.stored_bytes).sum::<usize>()
    );
    assert_eq!(
        after.logical_bytes,
        before.iter().map(|ks| ks.logical_bytes).sum::<usize>()
    );
    assert_logical_bytes(&engine, true);
    let mut reader = engine.reader();
    for (i, ks) in picked.iter().enumerate().filter(|(i, _)| *i != 3) {
        assert_eq!(reader.get(ks, b"a").unwrap(), Some(&[i as u8, 1][..]));
    }
    assert_eq!(
        reader.get(picked[3], b"a").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
}

/// Batches that set one key in two keyspaces to the same value are seen
/// whole or not at all by concurrent snapshots, through flushes, large
/// batches that become runs, and compaction.
#[test]
fn a_batch_across_keyspaces_is_atomic_under_concurrent_snapshots() {
    let engine = Engine::in_memory(small()).unwrap();
    let (a, b) = (engine.keyspace("a").unwrap(), engine.keyspace("b").unwrap());
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let readers: Vec<_> = (0..2)
            .map(|_| {
                scope.spawn(|| {
                    let mut checked = 0;
                    while !done.load(Ordering::SeqCst) || checked == 0 {
                        let snapshot = engine.snapshot();
                        let mut reader = snapshot.reader();
                        let left = contents(&mut reader, &a);
                        let right = contents(&mut reader, &b);
                        assert_eq!(left, right);
                        checked += 1;
                    }
                    checked
                })
            })
            .collect();
        let mut batch = WriteBatch::new();
        for round in 0..300u32 {
            batch.clear();
            // Every tenth round is large enough to be built into runs.
            let keys = if round % 10 == 9 { 600 } else { 4 };
            for key in 0..keys {
                let key = format!("k{:04}", (round * 7 + key) % 1000);
                let value = round.to_be_bytes();
                if round % 3 == 2 && key.ends_with('0') {
                    batch.delete(&a, key.as_bytes());
                    batch.delete(&b, key.as_bytes());
                } else {
                    batch.put(&a, key.as_bytes(), &value);
                    batch.put(&b, key.as_bytes(), &value);
                }
            }
            engine.write(&batch).unwrap();
        }
        done.store(true, Ordering::SeqCst);
        for reader in readers {
            assert!(reader.join().unwrap() > 0);
        }
    });
    engine.wait_for_compaction().unwrap();
    let mut reader = engine.reader();
    assert_eq!(contents(&mut reader, &a), contents(&mut reader, &b));
}

/// A batch naming a dropped keyspace fails whole, small or large, and
/// changes nothing in the others.
#[test]
fn a_batch_naming_a_dropped_keyspace_fails_whole() {
    let engine = Engine::in_memory(manual()).unwrap();
    let (a, gone) = (
        engine.keyspace("a").unwrap(),
        engine.keyspace("gone").unwrap(),
    );
    a.put(b"k", b"before").unwrap();
    engine.drop_keyspace("gone").unwrap();
    for len in [1, 2, 20_000] {
        let mut batch = WriteBatch::new();
        for i in 0..len {
            batch.put(&a, format!("k{i:06}").as_bytes(), b"after");
        }
        batch.put(&a, b"k", b"after");
        batch.put(&gone, b"k", b"after");
        let error = engine.write(&batch).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::KeyspaceDropped, "{len}");
        assert_eq!(a.get(b"k").unwrap().unwrap(), b"before");
        assert_eq!(a.get(b"k000000").unwrap(), None);
    }
    assert_eq!(engine.engine_stats().last_seq, 1);
}

/// Handles of a dropped keyspace fail; the name comes back empty with a
/// higher ID; a snapshot from before the drop reads the dropped data; and
/// the next flush leaves the dropped records out, so memory falls.
#[test]
fn a_dropped_keyspace_is_recreated_empty_and_its_records_are_freed() {
    let engine = Engine::in_memory(manual()).unwrap();
    let (keep, dropped) = (
        engine.keyspace("keep").unwrap(),
        engine.keyspace("users").unwrap(),
    );
    for i in 0..2000u32 {
        dropped.put(&i.to_be_bytes(), &[1; 64]).unwrap();
    }
    engine.flush().unwrap();
    for i in 0..2000u32 {
        dropped.put(&i.to_be_bytes(), &[2; 64]).unwrap();
    }
    keep.put(b"k", b"v").unwrap();
    let snapshot = engine.snapshot();
    let memtables = engine.engine_stats().memtable_bytes;
    assert!(engine.drop_keyspace("users").unwrap());
    // Still charged: the memtable keeps the records until a flush.
    assert_eq!(engine.engine_stats().memtable_bytes, memtables);
    assert_eq!(
        dropped.put(b"x", b"y").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    let again = engine.keyspace("users").unwrap();
    assert!(again.id() > dropped.id());
    assert!(contents(&mut engine.reader(), &again).is_empty());
    assert_eq!(again.stats().unwrap().stored_bytes, 0);
    // The snapshot predates the recreated keyspace and reads it as empty.
    assert_eq!(snapshot.reader().get(&again, b"x").unwrap(), None);

    let report = engine.flush().unwrap();
    // Only the live keyspace's record was written.
    assert_eq!(report.runs, 1);
    let stats = engine.engine_stats();
    assert!(stats.memtable_bytes < memtables / 4, "{stats:?}");
    assert!(contents(&mut engine.reader(), &again).is_empty());
    assert_eq!(keep.get(b"k").unwrap().unwrap(), b"v");
    // The snapshot from before the drop reads the dropped keyspace in full.
    let mut reader = snapshot.reader();
    let seen = contents(&mut reader, &dropped);
    assert_eq!(seen.len(), 2000);
    assert!(seen.values().all(|value| value == &[2; 64]));
    assert!(contents(&mut reader, &again).is_empty());
    drop(reader);
    drop(snapshot);
    // Without the snapshot, the dropped keyspace's runs are released.
    assert_eq!(engine.engine_stats().snapshot_bytes, 0);
    assert_eq!(
        engine.stats().stored_bytes,
        keep.stats().unwrap().stored_bytes
    );
}

/// A checkpoint of many keyspaces, one dropped and created again before it,
/// recovers every keyspace by name with its ID and data, and the next ID
/// continues where it was.
#[test]
fn many_keyspaces_survive_a_checkpoint_with_their_ids() {
    let scratch = Scratch::new("recovery");
    let engine = Engine::open(&scratch.0, small()).unwrap();
    let mut model: BTreeMap<String, Model> = BTreeMap::new();
    for i in 0..40u32 {
        let name = format!("space-{i}");
        let ks = engine.keyspace(&name).unwrap();
        let records = model.entry(name).or_default();
        for key in 0..(i * 7) {
            let key = format!("{key:05}").into_bytes();
            let value = format!("{i}:{key:?}").into_bytes();
            ks.put(&key, &value).unwrap();
            records.insert(key, value);
        }
        if i % 9 == 0 {
            engine.flush().unwrap();
        }
    }
    engine.drop_keyspace("space-3").unwrap();
    engine.drop_keyspace("space-30").unwrap();
    model.remove("space-30");
    let again = engine.keyspace("space-3").unwrap();
    again.put(b"fresh", b"1").unwrap();
    model.insert(
        "space-3".into(),
        Model::from([(b"fresh".to_vec(), b"1".to_vec())]),
    );
    let ids: BTreeMap<String, u32> = engine
        .keyspaces()
        .into_iter()
        .map(|name| {
            let id = engine.keyspace(&name).unwrap().id();
            (name, id)
        })
        .collect();
    assert_eq!(ids["space-3"], 40);
    engine.checkpoint().unwrap();
    // Written after the checkpoint, and lost with the engine.
    again.put(b"later", b"2").unwrap();
    engine.keyspace("late").unwrap();
    engine.close().unwrap();

    let engine = Engine::open(&scratch.0, small()).unwrap();
    assert_eq!(
        engine.keyspaces(),
        model.keys().cloned().collect::<Vec<_>>()
    );
    let mut reader = engine.reader();
    for (name, records) in &model {
        let ks = engine.keyspace(name).unwrap();
        assert_eq!(ks.id(), ids[name], "{name}");
        assert_eq!(&contents(&mut reader, &ks), records, "{name}");
    }
    drop(reader);
    assert_eq!(engine.keyspace("after").unwrap().id(), 41);
    engine.close().unwrap();
}

/// One hot keyspace takes most writes while cold ones get a few records per
/// flush. Give each cold catalog overlapping keys so that its worker
/// must gather them even when ordered appends would need no compaction.
#[test]
fn compaction_serves_cold_keyspaces_beside_a_hot_one() {
    let engine = Engine::in_memory(small()).unwrap();
    let hot = engine.keyspace("hot").unwrap();
    let cold: Vec<Keyspace> = (0..6)
        .map(|i| engine.keyspace(&format!("cold{i}")).unwrap())
        .collect();
    for round in 0..60u32 {
        for key in 0..200u32 {
            hot.put(&(round * 200 + key).to_be_bytes(), &[7; 48])
                .unwrap();
        }
        for ks in &cold {
            let key = if engine.core.waves.is_some() {
                59 - round
            } else {
                round
            };
            ks.put(&key.to_be_bytes(), &[1; 16]).unwrap();
        }
        engine.flush().unwrap();
    }
    engine.wait_for_compaction().unwrap();
    let details = engine.core.keyspace_stats();
    assert_eq!(details.len(), 7);
    for detail in &details {
        if engine.core.waves.is_some() {
            assert_eq!(detail.level0_runs, 0, "{detail:?}");
        }
        let trigger = crate::engine::COMPACTION_TRIGGER;
        assert!(detail.level0_flushes < trigger, "{detail:?}");
        assert!(detail.runs > 0, "{detail:?}");
    }
    let mut reader = engine.reader();
    for ks in &cold {
        assert_eq!(contents(&mut reader, ks).len(), 60);
    }
    assert_eq!(contents(&mut reader, &hot).len(), 12_000);
    assert!(engine.background_status().unwrap().compactions > 0);
}

/// 4096 live keyspaces, then a refusal; a drop makes room. Names follow the
/// rules, and a refused name creates nothing.
#[test]
fn the_live_keyspace_limit_and_the_name_rules_hold() {
    let engine = Engine::in_memory(manual()).unwrap();
    for i in 0..4096 {
        engine.keyspace(&format!("k{i}")).unwrap();
    }
    let error = engine.keyspace("one-more").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(error.to_string().contains("4096"), "{error}");
    // An existing name is still opened at the limit.
    assert_eq!(engine.keyspace("k7").unwrap().name(), "k7");
    assert!(engine.drop_keyspace("k0").unwrap());
    assert_eq!(engine.keyspace("one-more").unwrap().id(), 4096);
    assert_eq!(engine.stats().keyspaces.len(), 4096);
    let engine = Engine::in_memory(manual()).unwrap();
    for name in ["A-z_0.9", "-", ".", "_", &"x".repeat(64)] {
        engine.keyspace(name).unwrap();
    }
    for name in ["", "a b", "é", "a/b", &"x".repeat(65)] {
        assert_eq!(
            engine.keyspace(name).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    assert_eq!(engine.keyspaces().len(), 5);
}

/// What a snapshot held: each keyspace it may read and its records, if live.
type Seen = Vec<(Keyspace, Option<Model>)>;

/// One step of the model test.
enum Step {
    Put,
    Delete,
    Batch,
    Drop,
    Snapshot,
    Check,
    Checkpoint,
    Inside(Job),
    Structured,
}

/// Work under way while a checkpoint is taken: a bottom compaction whose
/// pieces published bounded views of their sources, a flush building its
/// slices, or a batch built into runs and not yet published.
#[derive(Clone, Copy, Debug)]
enum Job {
    Pieces,
    Slices,
    Ingestion,
}

/// Holds the job that reaches its hook first, once armed, until the test
/// has taken its checkpoint.
struct Pause {
    /// Per job, the hook calls left until the pause; zero is disarmed.
    countdown: [AtomicUsize; 3],
    paused: Mutex<mpsc::Sender<bool>>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl Pause {
    fn reached(&self, job: Job) {
        let left = &self.countdown[job as usize];
        if left.fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1)) == Ok(1) {
            self.paused.lock().unwrap().send(true).unwrap();
            let resume = self.resume.lock().unwrap();
            resume.recv_timeout(Duration::from_secs(60)).unwrap();
        }
    }

    /// Arms the hooks of `engine` that pause the jobs.
    fn install(self: &Arc<Self>, engine: &Engine) {
        let core = &engine.core;
        if let Some(pool) = &core.waves {
            let pause = Arc::clone(self);
            *pool.before.lock().unwrap() = Some(Arc::new(move |piece| {
                pause.reached(if piece.kind == super::planner::Kind::Flush {
                    Job::Slices
                } else {
                    Job::Pieces
                });
                Ok(())
            }));
        }
        // Every bottom compaction of more than one run goes in pieces.
        core.piece_budget.store(1, Ordering::Relaxed);
        // Dictionaries are trained by the model's own step.
        core.manual_training.store(true, Ordering::Relaxed);
        let pause = Arc::clone(self);
        *core.before_piece.lock().unwrap() = Some(Arc::new(move |_| pause.reached(Job::Pieces)));
        let pause = Arc::clone(self);
        *core.before_flush_slice.lock().unwrap() = Some(Arc::new(move |_| {
            pause.reached(Job::Slices);
            Box::new(())
        }));
        let pause = Arc::clone(self);
        *core.after_ingest_build.lock().unwrap() =
            Some(Arc::new(move || pause.reached(Job::Ingestion)));
    }
}

/// Runs `work` on another thread with `job`'s hook armed to pause at its
/// `calls`-th call, and checkpoints `engine` into `dir` while it is paused.
/// Returns whether the job paused; it may not have, if `work` did not reach
/// it.
fn checkpoint_inside(
    engine: &Engine,
    dir: &std::path::Path,
    (pause, paused, resume): (&Pause, &mpsc::Receiver<bool>, &mpsc::Sender<()>),
    (job, calls): (Job, usize),
    work: impl FnOnce() + Send,
) -> bool {
    let left = &pause.countdown[job as usize];
    left.store(calls, Ordering::Release);
    let done = pause.paused.lock().unwrap().clone();
    thread::scope(|scope| {
        scope.spawn(move || {
            work();
            done.send(false).unwrap();
        });
        let next = || paused.recv_timeout(Duration::from_secs(60)).unwrap();
        // Work that finished first may still have paused another thread's job.
        let inside = next() || (left.swap(0, Ordering::AcqRel) == 0 && next());
        if inside {
            engine.checkpoint_to(dir).unwrap();
            resume.send(()).unwrap();
            assert!(!next());
        }
        inside
    })
}

/// Whether a recovered engine holds a bounded view, and a run that a
/// dictionary encodes.
fn recovered_shapes(engine: &Engine) -> (bool, bool) {
    if let Some(pool) = &engine.core.waves {
        let pictures = pool.pictures();
        let mut bounded = false;
        let mut dictionary = false;
        for (_, file) in pictures.values().flat_map(|p| p.files()) {
            match &file.data {
                super::catalog::Data::Packed(run) => {
                    bounded |= run.slice().is_some();
                    dictionary |= run.dictionary().is_some();
                }
                super::catalog::Data::Waiting(keys) => {
                    dictionary |= keys.dictionaries().next().is_some();
                }
            }
        }
        return (bounded, dictionary);
    }
    let state = engine.core.read_state();
    let spaces = || state.keyspaces.values();
    let bounded = spaces().any(|space| {
        let runs = space.levels.checkpoint_runs();
        runs.iter().any(|(_, _, run)| run.run.slice().is_some())
    });
    let dictionaries =
        spaces().any(|space| space.runs.iter().any(|r| r.run.dictionary().is_some()));
    (bounded, dictionaries)
}

/// Values of about a kilobyte that share a vocabulary, so that a trained
/// dictionary compresses them.
fn structured(i: usize, step: usize) -> Vec<u8> {
    let mut random = Rng(((step as u64) << 32) + i as u64);
    let mut out = format!("{{\"id\":{i},\"step\":{step},");
    for field in 0..24 {
        let word = random.next() % 2048;
        out.push_str(&format!(
            "\"field-{field}\":\"vocabulary-{word:04}-shared\","
        ));
    }
    out.push('}');
    out.into_bytes()
}

/// Random puts, deletes, cross-keyspace batches, drops, recreations,
/// snapshots and checkpoints over several keyspaces, with keys of every
/// shape and some oversized values, checked against a model, including
/// snapshots read long after they were taken. Checkpoints are also taken
/// inside jobs: between the pieces of a compaction, while a flush builds
/// its slices, and while a batch is ingested, before and after a keyspace
/// adopts a dictionary. Each checkpoint recovers exactly the state at its
/// cut, and half the time the engine crashes there and goes on from what
/// was recovered.
fn keyspace_model(seed: u64, steps: usize, max_key: usize, dictionary: bool, options: Options) {
    let scratch = Scratch::new(&format!("model-{seed}"));
    let mut dir = scratch.0.join("0");
    let mut engine = Engine::open(&dir, options).unwrap();
    let mut rng = Rng(seed);
    let keys = crate::test_support::edge_keys(&mut rng, 200, max_key);
    let (paused_tx, paused) = mpsc::channel();
    let (resume, resume_rx) = mpsc::channel();
    let pause = Arc::new(Pause {
        countdown: Default::default(),
        paused: Mutex::new(paused_tx),
        resume: Mutex::new(resume_rx),
    });
    pause.install(&engine);
    let names = ["a", "b", "c", "d", "e"];
    let mut model: BTreeMap<&str, Model> = BTreeMap::new();
    let mut handles: BTreeMap<&str, Keyspace> = BTreeMap::new();
    let mut snapshots: Vec<(crate::Snapshot, Seen)> = Vec::new();
    let key = |rng: &mut Rng| keys[rng.below(keys.len())].clone();
    let value = |rng: &mut Rng, step: usize| match rng.below(64) {
        0 => vec![step as u8; options.memtable_size / 4],
        _ => step.to_be_bytes().to_vec(),
    };
    let cache_hits = |engine: &Engine| {
        let records = engine.core.records.as_ref().map_or(0, |r| r.lookups().0);
        let blocks = engine.core.blocks.as_ref().map_or(0, |b| b.stats().hits);
        [records, blocks]
    };
    let mut hits = [0; 2];
    let add = |hits: &mut [u64; 2], more: [u64; 2]| {
        hits[0] += more[0];
        hits[1] += more[1];
    };
    // Checkpoints taken inside each job, and those with a bounded view.
    let mut inside = [0; 3];
    let mut views = 0;
    let (mut adopted, mut dictionary_cuts) = (0, 0);
    let mut copies = 0;
    for step in 0..steps {
        let name = names[rng.below(names.len())];
        let ks = handles
            .entry(name)
            .or_insert_with(|| engine.keyspace(name).unwrap())
            .clone();
        model.entry(name).or_default();
        let choice = match rng.below(100) {
            _ if dictionary && step == steps / 3 => Step::Structured,
            0..36 => Step::Put,
            36..50 => Step::Delete,
            50..74 => Step::Batch,
            74..77 => Step::Drop,
            77..82 => Step::Snapshot,
            82..90 => Step::Check,
            90..94 => Step::Checkpoint,
            94..96 => Step::Inside(Job::Pieces),
            96..98 => Step::Inside(Job::Slices),
            _ => Step::Inside(Job::Ingestion),
        };
        let mut recovered = None;
        let mut crashed = None;
        let mut reopen = false;
        match choice {
            Step::Put => {
                let (key, value) = (key(&mut rng), value(&mut rng, step));
                ks.put(&key, &value).unwrap();
                model.get_mut(name).unwrap().insert(key, value);
            }
            Step::Delete => {
                let key = key(&mut rng);
                ks.delete(&key).unwrap();
                model.get_mut(name).unwrap().remove(&key);
            }
            Step::Batch => {
                let mut batch = WriteBatch::new();
                let mut changes = Vec::new();
                let len = if rng.below(20) == 0 {
                    400
                } else {
                    1 + rng.below(8)
                };
                for _ in 0..len {
                    let other = names[rng.below(names.len())];
                    let target = handles
                        .entry(other)
                        .or_insert_with(|| engine.keyspace(other).unwrap())
                        .clone();
                    model.entry(other).or_default();
                    let key = key(&mut rng);
                    if rng.below(4) == 0 {
                        batch.delete(&target, &key);
                        changes.push((other, key, None));
                    } else {
                        let value = [step.to_be_bytes(), changes.len().to_be_bytes()].concat();
                        batch.put(&target, &key, &value);
                        changes.push((other, key, Some(value)));
                    }
                }
                engine.write(&batch).unwrap();
                for (other, key, value) in changes {
                    let records = model.get_mut(other).unwrap();
                    match value {
                        Some(value) => records.insert(key, value),
                        None => records.remove(&key),
                    };
                }
            }
            Step::Drop => {
                assert!(engine.drop_keyspace(name).unwrap());
                assert_eq!(
                    ks.put(b"x", b"y").unwrap_err().kind(),
                    ErrorKind::KeyspaceDropped
                );
                handles.remove(name);
                model.remove(name);
            }
            Step::Snapshot => {
                let snapshot = engine.snapshot();
                let seen = handles
                    .iter()
                    .map(|(name, ks)| (ks.clone(), model.get(name).cloned()))
                    .collect();
                snapshots.push((snapshot, seen));
                if snapshots.len() > 4 {
                    snapshots.remove(rng.below(snapshots.len()));
                }
            }
            Step::Check => {
                let mut reader = engine.reader();
                for (name, records) in &model {
                    let ks = handles
                        .entry(name)
                        .or_insert_with(|| engine.keyspace(name).unwrap());
                    assert_eq!(&contents(&mut reader, ks), records, "step {step}");
                    // Twice, so that the record cache serves the second pass.
                    let passes = if options.record_cache_size > 0 { 2 } else { 0 };
                    for key in (0..passes).flat_map(|_| &keys) {
                        let found = reader.get(ks, key).unwrap();
                        assert_eq!(found, records.get(key).map(Vec::as_slice), "step {step}");
                    }
                }
                drop(reader);
                for (snapshot, seen) in &snapshots {
                    let mut reader = snapshot.reader();
                    for (ks, records) in seen {
                        assert_eq!(
                            contents(&mut reader, ks),
                            records.clone().unwrap_or_default(),
                            "step {step}"
                        );
                    }
                }
                let stats = engine.stats();
                assert_eq!(
                    stats
                        .keyspaces
                        .iter()
                        .map(|ks| ks.name.as_str())
                        .collect::<Vec<_>>(),
                    model.keys().copied().collect::<Vec<_>>()
                );
                assert_eq!(
                    stats.logical_bytes,
                    stats
                        .keyspaces
                        .iter()
                        .map(|ks| ks.logical_bytes)
                        .sum::<usize>()
                );
                assert_logical_bytes(&engine, false);
            }
            Step::Checkpoint => {
                engine.checkpoint().unwrap();
                if rng.below(2) == 0 {
                    // Writes after the checkpoint are lost on close.
                    ks.put(b"lost", b"lost").unwrap();
                    reopen = true;
                }
            }
            Step::Inside(job) => {
                // Writes come first, so that only `work` runs while armed.
                let mut batch = WriteBatch::new();
                let mut ingested = Vec::new();
                if let Job::Ingestion = job {
                    let mut sorted: Vec<_> = (0..400).map(|_| key(&mut rng)).collect();
                    sorted.sort();
                    sorted.dedup();
                    for key in sorted {
                        batch.put(&ks, &key, &step.to_be_bytes());
                        ingested.push(key);
                    }
                } else {
                    for _ in 0..40 {
                        let key = key(&mut rng);
                        ks.put(&key, &step.to_be_bytes()).unwrap();
                        model
                            .get_mut(name)
                            .unwrap()
                            .insert(key, step.to_be_bytes().to_vec());
                    }
                }
                let cut = model.clone();
                let work = || match job {
                    Job::Pieces => {
                        engine.flush().unwrap();
                        engine.wait_for_compaction().unwrap();
                        // Eager steps reach the bottom even when the policy
                        // leaves this flush's run in level 0.
                        let mut workspace = crate::engine::MergeWorkspace::new();
                        while engine.compact(&mut workspace).unwrap().is_some() {}
                    }
                    Job::Slices => {
                        engine.flush().unwrap();
                    }
                    Job::Ingestion => engine.write(&batch).unwrap(),
                };
                copies += 1;
                let copy = scratch.0.join(copies.to_string());
                let calls = 1 + rng.below(3);
                let calls = if engine.core.waves.is_some() {
                    // A wave job can consist of a single interval. The
                    // ingestion hook is consumed by its first call.
                    if let Job::Ingestion = job {
                        let pause = Arc::clone(&pause);
                        *engine.core.after_ingest_build.lock().unwrap() =
                            Some(Arc::new(move || pause.reached(Job::Ingestion)));
                    }
                    1
                } else {
                    calls
                };
                let pauses = (&*pause, &paused, &resume);
                let taken = checkpoint_inside(&engine, &copy, pauses, (job, calls), work);
                for key in ingested {
                    model
                        .get_mut(name)
                        .unwrap()
                        .insert(key, step.to_be_bytes().to_vec());
                }
                if taken {
                    inside[job as usize] += 1;
                    let copied = Engine::open(&copy, options).unwrap();
                    let (bounded, dictionaries) = recovered_shapes(&copied);
                    views += usize::from(bounded);
                    dictionary_cuts += usize::from(dictionaries);
                    if rng.below(2) == 0 {
                        crashed = Some((copied, copy, cut));
                    } else {
                        let mut reader = copied.reader();
                        for (name, records) in &cut {
                            let ks = copied.keyspace(name).unwrap();
                            assert_eq!(&contents(&mut reader, &ks), records, "step {step}");
                        }
                        drop(reader);
                        copied.close().unwrap();
                        std::fs::remove_dir_all(&copy).unwrap();
                    }
                }
            }
            Step::Structured => {
                // A keyspace of its own, so that the dictionary trains on
                // these values alone; the next flush uses it.
                let docs = handles
                    .entry("docs")
                    .or_insert_with(|| engine.keyspace("docs").unwrap())
                    .clone();
                for round in [0, 1] {
                    let mut batch = WriteBatch::new();
                    for i in (round..1200).step_by(1 + 3 * round) {
                        let key = format!("doc/{i:05}").into_bytes();
                        let value = structured(i, step + round);
                        batch.put(&docs, &key, &value);
                        model.entry("docs").or_default().insert(key, value);
                    }
                    engine.write(&batch).unwrap();
                    engine.flush().unwrap();
                    // Other keyspaces may be eligible first.
                    let active = || {
                        let shared = engine.core.read_shared();
                        shared.keyspaces[&docs.id()].dictionaries.active().is_some()
                    };
                    if engine.core.waves.is_some() {
                        engine.wait_for_compaction().unwrap();
                    } else {
                        while round == 0 && !active() && engine.core.train_dictionary().unwrap() {}
                    }
                    adopted += usize::from(round == 0 && active());
                }
                engine.checkpoint().unwrap();
                reopen = true;
            }
        }
        drop(ks);
        if reopen {
            snapshots.clear();
            handles.clear();
            add(&mut hits, cache_hits(&engine));
            engine.close().unwrap();
            engine = Engine::open(&dir, options).unwrap();
            pause.install(&engine);
            recovered = Some(step);
        }
        if let Some((copied, copy, cut)) = crashed {
            // A crash: what was written after the checkpoint is lost.
            snapshots.clear();
            handles.clear();
            add(&mut hits, cache_hits(&engine));
            drop(std::mem::replace(&mut engine, copied));
            std::fs::remove_dir_all(&dir).unwrap();
            dir = copy;
            model = cut;
            pause.install(&engine);
            recovered = Some(step);
        }
        if let Some(at) = recovered {
            let mut names: Vec<&str> = model.keys().copied().collect();
            names.sort_unstable();
            assert_eq!(engine.keyspaces(), names, "step {at}");
            dictionary_cuts += usize::from(recovered_shapes(&engine).1);
            assert_logical_bytes(&engine, false);
            let mut reader = engine.reader();
            for (name, records) in &model {
                let ks = engine.keyspace(name).unwrap();
                assert_eq!(&contents(&mut reader, &ks), records, "step {at}");
            }
        }
    }
    add(&mut hits, cache_hits(&engine));
    let caches = [options.record_cache_size, options.block_cache_size];
    for (hits, size) in hits.into_iter().zip(caches) {
        assert_eq!(hits > 0, size > 0, "{hits} hits in a cache of {size} bytes");
    }
    snapshots.clear();
    engine.wait_for_compaction().unwrap();
    assert_logical_bytes(&engine, true);
    drop_every_keyspace(&engine, &model);
    assert_eq!(engine.stats().logical_bytes, 0);
    // The model reaches every state it checkpoints inside.
    assert!(
        inside.iter().all(|&n| n > 0),
        "{inside:?} checkpoints inside jobs"
    );
    // Wave intervals have their own deterministic partial-job tests.
    if engine.core.waves.is_none() {
        assert!(views > 0, "no checkpoint held a bounded view");
    }
    if dictionary {
        assert!(adopted > 0, "no keyspace adopted a dictionary");
        assert!(dictionary_cuts > 0, "no checkpoint held a dictionary run");
    }
    engine.close().unwrap();
}

/// Compares each live keyspace's `logical_bytes` against an independent decode
/// of every unique physical run backing it holds.
fn assert_logical_bytes(engine: &Engine, quiescent: bool) {
    let expected: BTreeMap<String, usize> = {
        let state = engine.core.read_shared();
        state
            .names
            .iter()
            .map(|(name, id)| {
                if quiescent && let Some(pool) = &engine.core.waves {
                    let decoded = pool.picture(*id).map_or(0, |picture| {
                        assert_eq!(picture.waiting_rows(), 0);
                        picture
                            .packed_runs()
                            .iter()
                            .map(|run| run.decoded_payload_bytes())
                            .sum()
                    });
                    return (name.to_string(), decoded);
                }
                let space = &state.keyspaces[id];
                let mut seen = std::collections::HashSet::new();
                let decoded: usize = space
                    .runs
                    .iter()
                    .filter(|r| seen.insert(r.run.storage_id()))
                    .map(|r| r.run.decoded_payload_bytes())
                    .sum();
                assert_eq!(
                    space.runs.backings.logical, decoded,
                    "logical_bytes mismatch for keyspace {name}"
                );
                (name.to_string(), decoded)
            })
            .collect()
    };
    if quiescent {
        let stats = engine.stats();
        let total: usize = expected.values().sum();
        assert_eq!(stats.logical_bytes, total);
        for ks in &stats.keyspaces {
            assert_eq!(
                ks.logical_bytes, expected[&ks.name],
                "public logical_bytes mismatch for keyspace {}",
                ks.name
            );
        }
    }
}

/// Drops every keyspace while a snapshot holds them all. Cached records
/// are forgotten at once. Cached blocks stay while the snapshot still
/// reads them and leave once nothing holds their runs.
fn drop_every_keyspace(engine: &Engine, model: &BTreeMap<&str, Model>) {
    let spaces: Vec<_> = engine
        .keyspaces()
        .into_iter()
        .map(|name| engine.keyspace(&name).unwrap())
        .collect();
    let blocks = engine.core.blocks.as_deref();
    let held = engine.snapshot();
    let cached = blocks.map_or(0, |blocks| {
        if let Some(pictures) = &held.view.pictures {
            // Publication precedes release of the worker's old inputs.
            // Keep every byte pinned by this snapshot while those retire.
            let pinned: std::collections::HashSet<_> = pictures
                .values()
                .flat_map(|picture| picture.packed_runs())
                .map(|run| run.cache_identity())
                .collect();
            let pinned_bytes = || blocks.held_blocks_for(|id| pinned.contains(&id));
            let bytes = pinned_bytes();
            crate::test_support::wait_until(|| {
                blocks.drain_retired();
                assert_eq!(pinned_bytes(), bytes);
                blocks.held_blocks() == bytes
            });
            return bytes;
        }
        blocks.drain_retired();
        blocks.held_blocks()
    });
    for ks in &spaces {
        assert!(engine.drop_keyspace(ks.name()).unwrap());
    }
    if let Some(records) = &engine.core.records {
        assert_eq!(records.len(), 0);
    }
    let Some(blocks) = blocks else {
        return;
    };
    blocks.drain_retired();
    assert_eq!(blocks.held_blocks(), cached);
    let mut reader = held.reader();
    for ks in &spaces {
        assert_eq!(&contents(&mut reader, ks), &model[ks.name()]);
    }
    drop(reader);
    drop(held);
    // A discarded job of the worker's releases its inputs as it ends.
    crate::test_support::wait_until(|| {
        blocks.drain_retired();
        blocks.held_blocks() == 0
    });
}

/// [`small`], with blocks small enough that runs hold many and index
/// separators matter, and two builder threads, so that pieces of one
/// compaction build side by side.
fn modelled() -> Options {
    Options {
        block_size: 128,
        background_threads: 2,
        ..small()
    }
}

/// [`modelled`], with memtables that hold records of the largest keys.
fn largest_keys() -> Options {
    Options {
        memtable_size: 512 << 10,
        ..modelled()
    }
}

#[test]
fn every_state_of_the_keyspace_model_recovers_exactly() {
    keyspace_model(1, 1000, 1024, false, modelled());
}

/// [`modelled`], with a record cache and a block cache.
fn cached() -> Options {
    Options {
        record_cache_size: 64 << 10,
        block_cache_size: 256 << 10,
        ..modelled()
    }
}

#[test]
fn every_state_of_the_keyspace_model_recovers_with_both_caches_on() {
    keyspace_model(3, 1000, 1024, false, cached());
}

#[test]
#[ignore = "long keyspace model campaign"]
fn long_keyspace_model_with_both_caches_on() {
    for seed in [2, 4] {
        keyspace_model(campaign_seed(seed), 1500, 1024, false, cached());
    }
}

#[test]
#[ignore = "long keyspace model campaign"]
fn long_keyspace_model_seeds_3_through_7() {
    for seed in 3..8 {
        keyspace_model(campaign_seed(seed), 2000, 1024, true, modelled());
    }
}

#[test]
#[ignore = "long keyspace model campaign"]
fn long_keyspace_model_seeds_8_through_11() {
    for seed in 8..12 {
        let max_key = crate::block::MAX_KEY_LEN;
        keyspace_model(campaign_seed(seed), 1000, max_key, true, largest_keys());
    }
}
