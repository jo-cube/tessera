//! Concurrent histories replayed independently at every read ceiling: free
//! writers, ingests, snapshots, flushes and checkpoints, and ingests with
//! writes, rotations, flushes and snapshots forced into each of their stages.
use super::*;
use crate::test_support::{HANG_GUARD, Rng, Scratch, campaign_seed, wait_until};
use std::collections::BTreeMap;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Barrier, Condvar};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
type Operation = (Vec<u8>, Option<Vec<u8>>);

struct Commit {
    width: u64,
    operations: Vec<Operation>,
}

#[derive(Default)]
struct History {
    commits: BTreeMap<u64, Commit>,
    complete: u64,
}

#[derive(Default)]
struct Oracle {
    history: Mutex<History>,
    changed: Condvar,
}

impl Oracle {
    // The mutex is acquired only after the engine call returns. Writers can
    // publish and return in a different order; never serialize their API calls.
    fn record(&self, ceiling: u64, commit: Commit, bound: usize) {
        let mut history = self.history.lock().unwrap();
        assert!(history.commits.len() < bound);
        assert!(history.commits.insert(ceiling, commit).is_none());
        loop {
            let next = history
                .commits
                .range((
                    std::ops::Bound::Excluded(history.complete),
                    std::ops::Bound::Unbounded,
                ))
                .next();
            let Some((&end, commit)) = next else {
                break;
            };
            if end - commit.width != history.complete {
                break;
            }
            history.complete = end;
        }
        self.changed.notify_all();
    }

    fn at(&self, ceiling: u64) -> Model {
        let mut history = self.history.lock().unwrap();
        let deadline = Instant::now() + HANG_GUARD;
        while history.complete < ceiling {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "oracle never received sequence {ceiling}"
            );
            history = self.changed.wait_timeout(history, remaining).unwrap().0;
        }
        assert!(
            ceiling == 0 || history.commits.contains_key(&ceiling),
            "snapshot split a batch at {ceiling}"
        );
        let mut model = Model::new();
        for (_, commit) in history.commits.range(..=ceiling) {
            for (key, value) in &commit.operations {
                if let Some(value) = value {
                    model.insert(key.clone(), value.clone());
                } else {
                    model.remove(key);
                }
            }
        }
        model
    }
}

fn check(snapshot: &Snapshot, ks: &Keyspace, oracle: &Oracle) {
    let expected = oracle.at(snapshot.last_seq());
    let mut reader = snapshot.reader();
    let mut scan = reader.range(ks, ..);
    let mut actual = Model::new();
    while let Some((key, value)) = scan.next().unwrap() {
        assert!(actual.len() < 128);
        assert!(actual.insert(key.to_vec(), value.to_vec()).is_none());
    }
    assert_eq!(actual, expected, "snapshot ceiling {}", snapshot.last_seq());
    drop(scan);
    let mut keys: Vec<_> = (0..32).map(|i| format!("p/{i:02}").into_bytes()).collect();
    keys.extend(expected.keys().cloned());
    keys.extend([b"missing".to_vec(), b"p/00".to_vec()]);
    keys.reverse();
    for key in &keys {
        assert_eq!(
            reader.get(ks, key).unwrap(),
            expected.get(key).map(Vec::as_slice)
        );
    }
    let values = reader.multi_get(ks, &keys).unwrap();
    assert_eq!(values.len(), keys.len());
    for (i, value) in values.iter().enumerate() {
        assert_eq!(*value, expected.get(&keys[i]).map(Vec::as_slice));
    }
    drop(values);
    for prefix in [&b"p/"[..], b"b/", b"i/", b"absent", &[255]] {
        let mut scan = reader.prefix(ks, prefix);
        let mut expected = expected.iter().filter(|(key, _)| key.starts_with(prefix));
        while let Some(record) = scan.next().unwrap() {
            let (key, value) = expected.next().unwrap();
            assert_eq!(record, (key.as_slice(), value.as_slice()));
        }
        assert!(expected.next().is_none());
    }
    // Only whole batches update these pairs, so equality checks atomicity
    // independently of the sequence replay above.
    for writer in 0..3 {
        assert_eq!(
            actual.get(format!("b/{writer}/0").as_bytes()),
            actual.get(format!("b/{writer}/1").as_bytes())
        );
    }
}

/// Runs the model. With `long`, the writers' seeds derive from
/// `TESSERA_TEST_SEED` when it is set.
fn workload(iterations: usize, long: bool) {
    let started = Instant::now();
    let scratch = Scratch::new("concurrent");
    let options = Options {
        memtable_size: 4096,
        memory_limit: Some(8 << 20),
        target_run_len: 2048,
        level_ratio: 2,
        background_threads: 2,
        block_size: 128,
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    let oracle = Oracle::default();
    let barrier = Barrier::new(6);
    let writers = AtomicUsize::new(3);
    let reads = AtomicUsize::new(0);
    let checkpoints = AtomicUsize::new(0);
    let admitted = std::array::from_fn::<_, 4, _>(|_| AtomicUsize::new(0));
    let refused = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for writer in 0..3 {
            let (engine, oracle, barrier, writers, admitted, refused) =
                (&engine, &oracle, &barrier, &writers, &admitted, &refused);
            scope.spawn(move || {
                let seed = 0x7374_7265_7373 + writer as u64;
                let mut rng = Rng(if long { campaign_seed(seed) } else { seed });
                barrier.wait();
                for iteration in 0..iterations {
                    let kind = iteration % 4;
                    let key = format!("p/{:02}", rng.below(32)).into_bytes();
                    let value = format!("writer {writer} iteration {iteration:06}").into_bytes();
                    let operations = match kind {
                        0 => vec![(key, Some(value))],
                        1 => vec![(key, None)],
                        2 => vec![
                            (format!("b/{writer}/0").into_bytes(), Some(value.clone())),
                            (format!("b/{writer}/1").into_bytes(), Some(value)),
                            (key, None),
                        ],
                        _ => (0..4)
                            .map(|i| (format!("i/{i}").into_bytes(), Some(value.clone())))
                            .collect(),
                    };
                    let mut batch = WriteBatch::new();
                    let ks = engine.ks();
                    for (key, value) in &operations {
                        if let Some(value) = value {
                            batch.put(&ks, key, value);
                        } else {
                            batch.delete(&ks, key);
                        }
                    }
                    let result = match kind {
                        0 => ks.put_seq(&operations[0].0, operations[0].1.as_ref().unwrap()),
                        1 => ks.delete_seq(&operations[0].0),
                        2 => engine.write_seq(&batch),
                        _ => engine.ingest_sorted(&batch),
                    };
                    match result {
                        Ok(ceiling) => {
                            let width = if kind == 3 {
                                1
                            } else {
                                operations.len() as u64
                            };
                            oracle.record(ceiling, Commit { width, operations }, 3 * iterations);
                            admitted[kind].fetch_add(1, Ordering::Relaxed);
                        }
                        Err(UpdateError::MemoryLimit { .. }) => {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(error) => panic!("writer {writer}, iteration {iteration}: {error}"),
                    }
                    if iteration % 8 == 0 {
                        std::thread::yield_now();
                    }
                }
                writers.fetch_sub(1, Ordering::SeqCst);
            });
        }
        for _ in 0..2 {
            let (engine, oracle, barrier, writers, reads) =
                (&engine, &oracle, &barrier, &writers, &reads);
            scope.spawn(move || {
                barrier.wait();
                let mut count = 0;
                while writers.load(Ordering::SeqCst) != 0 || count < 40 {
                    let snapshot = engine.snapshot();
                    std::thread::yield_now();
                    check(&snapshot, &engine.ks(), oracle);
                    count += 1;
                }
                reads.fetch_add(count, Ordering::Relaxed);
            });
        }
        scope.spawn(|| {
            barrier.wait();
            let mut count = 0;
            while writers.load(Ordering::SeqCst) != 0 || count < 4 {
                engine.flush().unwrap();
                let report = engine.checkpoint_to(&scratch.0).unwrap();
                let recovered = Engine::open(&scratch.0, options).unwrap();
                let snapshot = recovered.snapshot();
                assert_eq!(snapshot.last_seq(), report.last_seq);
                check(&snapshot, &recovered.ks(), &oracle);
                recovered.close().unwrap();
                count += 1;
            }
            checkpoints.store(count, Ordering::Relaxed);
        });
    });
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    check(&engine.snapshot(), &engine.ks(), &oracle);
    for count in &admitted {
        assert!(count.load(Ordering::Relaxed) > 0);
    }
    assert!(engine.background_status().unwrap().compactions > 0);
    engine.close().unwrap();
    eprintln!(
        "concurrent model: {} writes, {} refusals, {} snapshots, {} checkpoints; {:?}",
        admitted
            .iter()
            .map(|n| n.load(Ordering::Relaxed))
            .sum::<usize>(),
        refused.load(Ordering::Relaxed),
        reads.load(Ordering::Relaxed),
        checkpoints.load(Ordering::Relaxed),
        started.elapsed()
    );
}

// A process deadline also covers deadlocks inside engine calls and joins. A
// timeout kills and reaps the child; no blocked threads escape into other tests.
fn bounded(long: bool) {
    let name = if long {
        "long_concurrent_model"
    } else {
        "bounded_concurrent_model"
    };
    in_child(name, if long { 120 } else { 20 }, || {
        workload(if long { 2000 } else { 640 }, long);
    });
}

/// Runs `model` in a child process that runs only the test `name` of this
/// module, killed if it takes longer than `seconds`.
fn in_child(name: &str, seconds: u64, model: impl FnOnce()) {
    let name = format!("engine::stress_tests::{name}");
    if std::env::var("TESSERA_MODEL_CHILD").as_deref() == Ok(name.as_str()) {
        model();
        return;
    }
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture", "--include-ignored"])
        .env("TESSERA_MODEL_CHILD", &name)
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "model child: {status}");
            return;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("{name} exceeded its deadline");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn bounded_concurrent_model() {
    bounded(false);
}

#[test]
#[ignore = "long concurrent sequence-history campaign"]
fn long_concurrent_model() {
    bounded(true);
}

/// Where an ingest runs a hook: after building its runs, after each drain,
/// and as the first flush that builds while it is under way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Built,
    Drained(usize),
    Flushing,
}

/// What a hook does.
#[derive(Clone, Debug)]
enum Act {
    /// Writes these operations, one update or a batch, on another thread.
    Write(Vec<Operation>),
    /// Freezes the active tables into a new cohort.
    Rotate,
    /// Takes a snapshot, checked once the round's writes are recorded.
    Snapshot,
    /// Flushes everything and compacts until nothing is eligible.
    Settle,
}

/// What became of a write a hook started.
enum Outcome {
    Done(u64),
    /// It waited at the ingest's gate; joining returns its result.
    Held(JoinHandle<Result<u64, UpdateError>>),
}

/// A write a hook started, and the gate as the write found it.
struct Probe {
    operations: Vec<Operation>,
    stage: Stage,
    /// Whether the ingest's gate was closed.
    closed: bool,
    /// Whether the write touches a key of the batch.
    touches: bool,
    outcome: Outcome,
}

/// The hooks of one ingest at a time, and what they did.
struct Hooks {
    engine: Engine,
    batch: Mutex<Vec<Vec<u8>>>,
    plans: Mutex<Vec<(Stage, Vec<Act>)>>,
    probes: Mutex<Vec<Probe>>,
    snapshots: Mutex<Vec<Snapshot>>,
    /// One write is probed at a time, so that gate waits are its own.
    probing: Mutex<()>,
    /// Set once a write waits at the gate: a later write in its partition
    /// would queue behind it until the ingest publishes.
    held: std::sync::atomic::AtomicBool,
    builds: AtomicUsize,
    drains: AtomicUsize,
    settles: AtomicUsize,
}

impl Hooks {
    fn install(self: &Arc<Self>) {
        let core = &self.engine.core;
        let hooks = Arc::clone(self);
        *core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
            hooks.builds.fetch_add(1, Ordering::SeqCst);
            hooks.run(Stage::Built);
        }));
        let hooks = Arc::clone(self);
        *core.after_ingest_drain.lock().unwrap() = Some(Arc::new(move || {
            let drain = hooks.drains.fetch_add(1, Ordering::SeqCst);
            hooks.run(Stage::Drained(drain));
        }));
        let hooks = Arc::clone(self);
        *core.before_flush_build.lock().unwrap() =
            Some(Arc::new(move || hooks.run(Stage::Flushing)));
    }

    /// Clears the engine's hooks, which hold this.
    fn remove(&self) {
        let core = &self.engine.core;
        drop(core.after_ingest_build.lock().unwrap().take());
        drop(core.after_ingest_drain.lock().unwrap().take());
        drop(core.before_flush_build.lock().unwrap().take());
    }

    fn gate_closed(&self) -> bool {
        let core = &self.engine.core;
        (0..core.partitions.len()).any(|p| !core.write_partition_at(p).ingest_gates.is_empty())
    }

    /// Runs the plan for `stage` once, holding no lock of its own meanwhile.
    fn run(&self, stage: Stage) {
        let plan = {
            let mut plans = self.plans.lock().unwrap();
            let Some(at) = plans.iter().position(|(at, _)| *at == stage) else {
                return;
            };
            plans.remove(at).1
        };
        let engine = &self.engine;
        let core = &engine.core;
        for act in plan {
            match act {
                Act::Write(operations) => {
                    let _probing = self.probing.lock().unwrap();
                    if self.held.load(Ordering::SeqCst) {
                        continue;
                    }
                    let touches = {
                        let batch = self.batch.lock().unwrap();
                        operations.iter().any(|(key, _)| batch.contains(key))
                    };
                    let closed = self.gate_closed();
                    let outcome = probe(engine, operations.clone());
                    if let Outcome::Held(_) = outcome {
                        self.held.store(true, Ordering::SeqCst);
                    }
                    self.probes.lock().unwrap().push(Probe {
                        operations,
                        stage,
                        closed,
                        touches,
                        outcome,
                    });
                }
                // Neither the flusher nor an ingest holding off rotations
                // can wait for room it makes itself.
                Act::Rotate if stage == Stage::Flushing || core.waves.is_some() => {
                    // Test room and rotate under the same partition locks.
                    core.freeze_if(|_| true);
                }
                Act::Rotate => {
                    core.rotate_all(Some(core.cohorts.current_epoch()), 0, true);
                }
                Act::Snapshot => self.snapshots.lock().unwrap().push(engine.snapshot()),
                Act::Settle => {
                    engine.flush().unwrap();
                    if core.waves.is_some() {
                        engine.wait_for_compaction().unwrap();
                    } else {
                        while engine
                            .compact(&mut MergeWorkspace::new())
                            .unwrap()
                            .is_some()
                        {}
                    }
                    self.settles.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    }
}

fn apply(engine: &Engine, operations: &[Operation]) -> Result<u64, UpdateError> {
    let ks = engine.ks();
    match operations {
        [(key, Some(value))] => ks.put_seq(key, value),
        [(key, None)] => ks.delete_seq(key),
        _ => {
            let mut batch = WriteBatch::new();
            for (key, value) in operations {
                match value {
                    Some(value) => batch.put(&ks, key, value),
                    None => batch.delete(&ks, key),
                }
            }
            engine.write_seq(&batch)
        }
    }
}

/// Starts `operations` on their own thread and returns once they have
/// either completed or waited at an ingest's gate.
fn probe(engine: &Engine, operations: Vec<Operation>) -> Outcome {
    let core = &engine.core;
    let waits = core.ingest_gate_waits.load(Ordering::SeqCst);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let writer = engine.clone();
    let handle = std::thread::spawn(move || {
        let result = apply(&writer, &operations);
        let _ = done_tx.send(());
        result
    });
    let mut done = false;
    wait_until(|| {
        done = done_rx.try_recv().is_ok();
        done || core.ingest_gate_waits.load(Ordering::SeqCst) > waits
    });
    if done {
        Outcome::Done(handle.join().unwrap().unwrap())
    } else {
        Outcome::Held(handle)
    }
}

fn model_key(i: usize) -> Vec<u8> {
    format!("p/{i:02}").into_bytes()
}

/// A key just after `model_key(i)`, which no batch writes.
fn free_key(i: usize) -> Vec<u8> {
    format!("p/{i:02}w").into_bytes()
}

/// Up to three acts for `stage`, writes of other keys before writes of
/// batch keys.
fn plan(rng: &mut Rng, stage: Stage, batch: &[usize], tag: &str) -> Vec<Act> {
    let mut writes = Vec::new();
    let mut acts = Vec::new();
    for n in 0..rng.below(4) {
        let value = Some(format!("{tag}/{n}").into_bytes());
        let batch_key = || model_key(batch[n % batch.len()]);
        let other = free_key(n * 7 % 32);
        match rng.below(8) {
            0 => writes.push((false, vec![(other, value)])),
            1 => writes.push((true, vec![(batch_key(), value)])),
            2 => writes.push((true, vec![(batch_key(), None)])),
            3 => writes.push((true, vec![(other, value.clone()), (batch_key(), value)])),
            4 => writes.push((false, vec![(other, None), (free_key(31 - n), value)])),
            5 => acts.push(Act::Rotate),
            6 if stage != Stage::Flushing => acts.push(Act::Snapshot),
            7 if stage == Stage::Built => acts.push(Act::Settle),
            _ => {}
        }
    }
    writes.sort_by_key(|(touches, _)| *touches);
    acts.extend(writes.into_iter().map(|(_, write)| Act::Write(write)));
    acts
}

/// Ingests one batch per round while hooks write, rotate, snapshot and
/// settle at each stage of it, and checks each result against the sequence
/// oracle. An ingest builds once; it publishes after at most two drains,
/// after every write that completed before then. Once a drain has found a
/// batch key rewritten, writes touching batch keys wait at its gate and
/// land after it, while writes of other keys proceed.
fn ingestion(seed: u64, rounds: usize) {
    let mut rng = Rng(seed);
    let engine = Engine::in_memory(Options {
        partitions: Some(2),
        max_frozen_memtables: 1 + rng.below(2),
        background_threads: 2,
        ..Options::default()
    })
    .unwrap();
    // Waits at the level-0 stop would add drains.
    engine.set_level0_stop(usize::MAX / 2);
    let ks = engine.ks();
    let oracle = Oracle::default();
    let hooks = Arc::new(Hooks {
        engine: engine.clone(),
        batch: Mutex::default(),
        plans: Mutex::default(),
        probes: Mutex::default(),
        snapshots: Mutex::default(),
        probing: Mutex::default(),
        held: Default::default(),
        builds: AtomicUsize::new(0),
        drains: AtomicUsize::new(0),
        settles: AtomicUsize::new(0),
    });
    let record = |seq: u64, operations: Vec<Operation>, width: u64| {
        oracle.record(seq, Commit { width, operations }, usize::MAX);
    };
    // Probes held at the gate, writes of other keys that proceeded beside
    // it, ingests that drained twice, and writes during a hooked flush.
    let mut reached = [0; 4];
    for round in 0..rounds {
        let mut batch_keys: Vec<usize> = (0..1 + rng.below(5)).map(|_| rng.below(32)).collect();
        batch_keys.sort_unstable();
        batch_keys.dedup();
        // Earlier writes of batch keys and others, some already frozen.
        for n in 0..rng.below(4) {
            let key = if rng.below(2) == 0 {
                model_key(batch_keys[n % batch_keys.len()])
            } else {
                free_key(rng.below(32))
            };
            let operations = vec![(key, Some(format!("r{round}/before/{n}").into_bytes()))];
            record(apply(&engine, &operations).unwrap(), operations, 1);
            if rng.below(3) == 0 {
                engine.core.rotate_all(None, 0, true);
            }
        }
        let mut batch = WriteBatch::new();
        let mut operations = Vec::new();
        for &i in &batch_keys {
            let value = (rng.below(5) != 0).then(|| format!("r{round}/ingest").into_bytes());
            match &value {
                Some(value) => batch.put(&ks, &model_key(i), value),
                None => batch.delete(&ks, &model_key(i)),
            }
            operations.push((model_key(i), value));
        }
        *hooks.batch.lock().unwrap() = batch_keys.iter().map(|&i| model_key(i)).collect();
        *hooks.plans.lock().unwrap() = [
            Stage::Built,
            Stage::Drained(0),
            Stage::Drained(1),
            Stage::Flushing,
        ]
        .into_iter()
        .map(|stage| {
            (
                stage,
                plan(&mut rng, stage, &batch_keys, &format!("r{round}/{stage:?}")),
            )
        })
        .collect();
        hooks.builds.store(0, Ordering::SeqCst);
        hooks.drains.store(0, Ordering::SeqCst);
        hooks.held.store(false, Ordering::SeqCst);
        // The build hook runs once per installation.
        hooks.install();
        let seq = engine.ingest_sorted(&batch).unwrap();
        // Flushes a hooked flush may have started finish before checking.
        engine.flush().unwrap();
        hooks.plans.lock().unwrap().clear();
        record(seq, operations, 1);
        assert_eq!(hooks.builds.load(Ordering::SeqCst), 1, "round {round}");
        let drains = hooks.drains.load(Ordering::SeqCst);
        assert!(drains <= 2, "round {round}: {drains} drains");
        reached[2] += usize::from(drains == 2);
        for probe in std::mem::take(&mut *hooks.probes.lock().unwrap()) {
            let Probe {
                operations,
                stage,
                closed,
                touches,
                outcome,
            } = probe;
            // A drain's hook runs while the ingest is paused, so the gate it
            // saw holds until the write is decided.
            let exact = stage != Stage::Flushing;
            reached[3] += usize::from(!exact);
            let written = match outcome {
                Outcome::Done(written) => {
                    if exact {
                        assert!(
                            !(closed && touches),
                            "round {round}: {operations:?} passed the gate"
                        );
                        assert!(
                            written < seq,
                            "round {round}: {operations:?} after the ingest"
                        );
                        reached[1] += usize::from(closed);
                    }
                    written
                }
                Outcome::Held(writer) => {
                    assert!(touches, "round {round}: {operations:?} waited");
                    let written = writer.join().unwrap().unwrap();
                    assert!(
                        written > seq,
                        "round {round}: {operations:?} before the ingest"
                    );
                    reached[0] += 1;
                    written
                }
            };
            let width = operations.len() as u64;
            record(written, operations, width);
        }
        for snapshot in std::mem::take(&mut *hooks.snapshots.lock().unwrap()) {
            check(&snapshot, &ks, &oracle);
        }
        check(&engine.snapshot(), &ks, &oracle);
    }
    hooks.remove();
    assert!(hooks.settles.load(Ordering::SeqCst) > 0);
    assert!(
        reached.iter().all(|&n| n > 0),
        "{reached:?}: held, beside the gate, two drains, during a flush"
    );
    eprintln!("ingestion model: {reached:?}: held, beside the gate, two drains, during a flush");
    engine.close().unwrap();
}

#[test]
fn ingests_order_after_every_write_they_drain_and_before_every_write_they_hold() {
    in_child(
        "ingests_order_after_every_write_they_drain_and_before_every_write_they_hold",
        20,
        || ingestion(0x696e_6765_7374, 150),
    );
}

#[test]
#[ignore = "long ingestion ordering campaign"]
fn long_ingests_order_after_every_write_they_drain_and_before_every_write_they_hold() {
    in_child(
        "long_ingests_order_after_every_write_they_drain_and_before_every_write_they_hold",
        120,
        || {
            for seed in 0..8 {
                ingestion(campaign_seed(0x696e_6765_7374 + seed), 500);
            }
        },
    );
}
