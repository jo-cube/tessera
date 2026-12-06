use super::*;
use std::sync::{Condvar, mpsc};

type StoredRecord = (Vec<u8>, u64, Option<Vec<u8>>);
type KeyModel = BTreeMap<Vec<u8>, Vec<u8>>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct StepSummary {
    level: usize,
    kind: CompactionKind,
    inputs: Vec<RunIdentity>,
    outputs: Vec<StoredRecord>,
    output_bytes: usize,
    cuts: Vec<Vec<u8>>,
}

#[derive(Debug, PartialEq, Eq)]
struct RunTrace {
    steps: BTreeMap<u32, Vec<StepSummary>>,
    flushed_bytes: u64,
    compaction_output_bytes: u64,
    tail_bytes: u64,
    /// Each keyspace's level-0 tail after the mid-trace and final complete passes.
    tails: Vec<Option<(u64, usize)>>,
}

/// Asserts that each keyspace's level 0 holds at most one tail run, the
/// runs of one flush tag, and returns its tag and the tickets it counts as.
fn level0_tails(engine: &Engine, spaces: &[Keyspace]) -> Vec<Option<(u64, usize)>> {
    let state = engine.core.read_shared();
    spaces
        .iter()
        .map(|ks| {
            let levels = &state.keyspaces[&ks.id()].levels;
            let identities = levels.run_identities(&levels.runs()[0].to_vec());
            let mut tags: Vec<u64> = identities.iter().map(|id| id.1.unwrap()).collect();
            tags.dedup();
            assert!(tags.len() <= 1, "tickets outside the tail run: {tags:?}");
            tags.first().map(|&tag| (tag, levels.level0_flushes()))
        })
        .collect()
}

fn run_records(runs: &[SharedRun]) -> Vec<StoredRecord> {
    let mut out = Vec::new();
    for run in runs {
        let mut ws = crate::run::ReadWorkspace::new();
        let mut cursor = run.run.cursor(&mut ws);
        while let Some(rec) = cursor.next_record().unwrap() {
            let value = match rec.value {
                Value::Bytes(bytes) => Some(bytes.to_vec()),
                Value::Tombstone => None,
            };
            out.push((rec.key.to_vec(), rec.seq, value));
        }
    }
    out.sort();
    out
}

fn scan_all(snapshot: &Snapshot, ks: &Keyspace) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut reader = snapshot.reader();
    let mut scan = reader.range(ks, ..);
    let mut out = BTreeMap::new();
    while let Some((k, v)) = scan.next().unwrap() {
        out.insert(k.to_vec(), v.to_vec());
    }
    out
}

struct CompactorGate {
    state: Mutex<(bool, usize)>,
    changed: Condvar,
}

impl CompactorGate {
    fn new(paused: bool) -> Self {
        Self {
            state: Mutex::new((paused, 0)),
            changed: Condvar::new(),
        }
    }

    fn pause(&self) {
        let mut g = self.state.lock().unwrap();
        *g = (true, 0);
    }

    fn resume(&self) {
        let mut g = self.state.lock().unwrap();
        *g = (false, 0);
        self.changed.notify_all();
    }

    fn allow_steps(&self, count: usize) {
        let mut g = self.state.lock().unwrap();
        g.0 = true;
        g.1 += count;
        self.changed.notify_all();
    }

    fn enter(&self) {
        let mut g = self.state.lock().unwrap();
        loop {
            if !g.0 {
                return;
            }
            if g.1 > 0 {
                g.1 -= 1;
                return;
            }
            g = self.changed.wait(g).unwrap();
        }
    }
}

fn drain_flushes(
    core: &Core,
    ready: &mpsc::Receiver<()>,
    release: &mpsc::Sender<()>,
    from: u64,
    to: u64,
) {
    for _ in from..to {
        ready.recv().unwrap();
        release.send(()).unwrap();
    }
    let _ = core.cohorts.wait_released(to);
}

/// One background pass without a tail: a hold, not a complete pass.
fn wait_pass(engine: &Engine) {
    engine.core.background.as_ref().unwrap().wait().unwrap();
}

fn pseudo_value(seed: u64, len: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0xbf58_476d_1ce4_e5b9;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        out.push((state.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 56) as u8);
    }
    out
}

fn replay_cascades(threads: usize, pattern: usize) -> RunTrace {
    let engine = Engine::in_memory(Options {
        memtable_size: 2048,
        target_run_len: 1024,
        level_ratio: 2,
        partitions: Some(2),
        background_threads: threads,
        background_compaction: Some(CompactionPolicy::default()),
        ..Options::default()
    })
    .unwrap();
    let spaces = [
        engine
            .keyspace_with("left", PartitionKey::WholeKey)
            .unwrap(),
        engine
            .keyspace_with("right", PartitionKey::WholeKey)
            .unwrap(),
    ];
    let mut keys = [Vec::new(), Vec::new()];
    for n in 0..2000u32 {
        let key = n.to_be_bytes().to_vec();
        let p = spaces[0].partition_of(&key);
        if keys[p].len() < 128 {
            keys[p].push(key);
        }
    }
    assert!(keys.iter().all(|k| k.len() == 128));

    let steps = Arc::new(Mutex::new(BTreeMap::<u32, Vec<StepSummary>>::new()));
    let steps_sink = Arc::clone(&steps);
    *engine.core.on_compaction_step.lock().unwrap() = Some(Arc::new(move |trace| {
        let summary = StepSummary {
            level: trace.level,
            kind: trace.kind,
            inputs: trace.inputs,
            outputs: run_records(&trace.outputs),
            output_bytes: trace.output_bytes,
            cuts: trace.cuts,
        };
        steps_sink
            .lock()
            .unwrap()
            .entry(trace.keyspace)
            .or_default()
            .push(summary);
    }));

    let gate = Arc::new(CompactorGate::new(pattern != 0));
    if pattern != 0 {
        let g = Arc::clone(&gate);
        *engine.core.before_compaction_begin.lock().unwrap() = Some(Arc::new(move || {
            g.enter();
        }));
    }

    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    *engine.core.before_flush_select.lock().unwrap() = Some(Arc::new(move || {
        ready_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
    }));

    let mut model = [KeyModel::new(), KeyModel::new()];
    let mut held_snapshot: Option<(Snapshot, [KeyModel; 2])> = None;
    let mut flushed = 0u64;
    let mut group = 0usize;
    let mut mid_cascade_pending = false;
    let mut tails = Vec::new();

    // Fixed trace of 5,600 writes: >350 rotations (>43 generations per keyspace),
    // mixing updates, deletes, two keyspaces, and two partitions.
    let total_writes = 5_600usize;
    let snap_at = 1_400usize;
    let complete_at = 2_600usize;
    let drop_snap_at = 3_400usize;

    for i in 0..total_writes {
        let s = i % 2;
        let p = (i / 2) % 2;
        let k_idx = (i * 37 + (i / 512) * 13) % 128;
        let key = &keys[p][k_idx];
        if i % 7 == 0 {
            spaces[s].delete(key).unwrap();
            model[s].remove(key);
        } else {
            let val = pseudo_value(i as u64, 48);
            spaces[s].put(key, &val).unwrap();
            model[s].insert(key.clone(), val);
        }

        let width = match pattern {
            0 => 1,
            1 => 2,
            _ if mid_cascade_pending => 1,
            _ => {
                if group % 2 == 1 {
                    2
                } else {
                    1
                }
            }
        };
        let epoch = engine.core.cohorts.current_epoch();
        if epoch >= flushed + width as u64 {
            drain_flushes(&engine.core, &ready_rx, &release_tx, flushed, epoch);
            flushed = epoch;
            group += 1;

            let l0 = engine.engine_stats().level0_flushes;
            match pattern {
                0 => {
                    if l0 >= COMPACTION_TRIGGER {
                        wait_pass(&engine);
                    }
                }
                1 => {
                    if l0 >= COMPACTION_TRIGGER + 2 {
                        gate.resume();
                        wait_pass(&engine);
                        gate.pause();
                    }
                }
                _ => {
                    if mid_cascade_pending || l0 >= COMPACTION_TRIGGER + 2 {
                        gate.resume();
                        wait_pass(&engine);
                        gate.pause();
                        mid_cascade_pending = false;
                    } else if l0 >= COMPACTION_TRIGGER {
                        let before_steps =
                            steps.lock().unwrap().values().map(Vec::len).sum::<usize>();
                        gate.allow_steps(1);
                        crate::test_support::wait_until(|| {
                            steps.lock().unwrap().values().map(Vec::len).sum::<usize>()
                                > before_steps
                        });
                        mid_cascade_pending = true;
                    }
                }
            }
        }

        if i == snap_at {
            let epoch = engine.core.cohorts.current_epoch();
            drain_flushes(&engine.core, &ready_rx, &release_tx, flushed, epoch);
            if engine.engine_stats().level0_flushes >= COMPACTION_TRIGGER + 2 {
                gate.resume();
                wait_pass(&engine);
                if pattern != 0 {
                    gate.pause();
                }
                mid_cascade_pending = false;
            }
            std::thread::scope(|scope| {
                let f = scope.spawn(|| engine.flush().unwrap());
                ready_rx.recv().unwrap();
                release_tx.send(()).unwrap();
                f.join().unwrap();
            });
            flushed = engine.core.cohorts.current_epoch();
            held_snapshot = Some((engine.snapshot(), model.clone()));
        }
        if i == complete_at {
            // A complete pass over the tickets published so far.
            let epoch = engine.core.cohorts.current_epoch();
            drain_flushes(&engine.core, &ready_rx, &release_tx, flushed, epoch);
            flushed = epoch;
            gate.resume();
            engine.wait_for_compaction().unwrap();
            tails = level0_tails(&engine, &spaces);
            for tail in &tails {
                assert!(tail.is_some_and(|(_, tickets)| tickets >= 2), "{tails:?}");
            }
            if pattern != 0 {
                gate.pause();
            }
            mid_cascade_pending = false;
        }
        if i == drop_snap_at
            && let Some((snap, expected)) = held_snapshot.take()
        {
            for s in 0..2 {
                assert_eq!(scan_all(&snap, &spaces[s]), expected[s]);
            }
            drop(snap);
        }
    }

    let epoch = engine.core.cohorts.current_epoch();
    drain_flushes(&engine.core, &ready_rx, &release_tx, flushed, epoch);
    *engine.core.before_flush_select.lock().unwrap() = None;
    gate.resume();
    *engine.core.before_compaction_begin.lock().unwrap() = None;
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let mid_tails = tails.clone();
    tails.extend(level0_tails(&engine, &spaces));

    assert!(held_snapshot.is_none());
    let final_snap = engine.snapshot();
    for s in 0..2 {
        assert_eq!(scan_all(&final_snap, &spaces[s]), model[s]);
    }
    drop(final_snap);

    assert_eq!(
        engine
            .core
            .resources
            .forced_compaction_bytes
            .load(Ordering::Relaxed),
        0,
        "no quiet or pressure compaction may fire during steady writes"
    );
    assert_eq!(
        engine.core.cohorts.counts().1,
        0,
        "no timing rotation may fire during steady writes"
    );

    let stats = engine.engine_stats();
    let bg = engine.background_status().unwrap();
    assert!(
        stats.levels >= 2,
        "expected multi-level cascades, got depth {}",
        stats.levels
    );
    let recorded = steps.lock().unwrap().clone();
    assert_eq!(recorded.len(), 2);
    for ks in &spaces {
        let l0_steps = recorded[&ks.id()]
            .iter()
            .filter(|step| step.level == 0)
            .count();
        assert!(
            l0_steps >= 40,
            "expected >= 40 generations for keyspace {}, got {l0_steps}",
            ks.id()
        );
    }

    // A later generation merges the mid-trace tail run with newer tickets.
    for (ks, tail) in spaces.iter().zip(&mid_tails) {
        let (tag, _) = tail.unwrap();
        let absorbed = recorded[&ks.id()].iter().any(|step| {
            step.inputs.iter().any(|input| input.1 == Some(tag))
                && step.inputs.iter().any(|input| input.1 > Some(tag))
        });
        assert!(absorbed, "tail run {tag} of keyspace {}", ks.id());
    }

    let tail_bytes = engine
        .core
        .resources
        .tail_compaction_bytes
        .load(Ordering::Relaxed);
    assert!(tail_bytes > 0);
    RunTrace {
        steps: recorded,
        flushed_bytes: stats.flushed_bytes,
        compaction_output_bytes: bg.output_bytes,
        tail_bytes,
        tails,
    }
}

#[test]
fn generation_cascades_are_deterministic_across_threads_and_hold_patterns() {
    let reference = replay_cascades(1, 0);
    // Merges built in pieces, by piece count, in both keyspaces.
    let mut pieces = BTreeMap::<usize, Vec<usize>>::new();
    for step in reference.steps.values().flatten() {
        if !step.cuts.is_empty() {
            let entry = pieces.entry(step.level).or_default();
            entry.push(step.cuts.len() + 1);
        }
    }
    assert!(pieces.values().flatten().any(|&n| n >= 3), "{pieces:?}");
    for threads in [1, 2, 4] {
        for pattern in 0..3 {
            let trace = replay_cascades(threads, pattern);
            assert_eq!(
                trace.flushed_bytes, reference.flushed_bytes,
                "flushed_bytes mismatch at threads={threads}, pattern={pattern}"
            );
            assert_eq!(
                trace.compaction_output_bytes, reference.compaction_output_bytes,
                "compaction_output_bytes mismatch at threads={threads}, pattern={pattern}"
            );
            assert_eq!(
                trace.tail_bytes, reference.tail_bytes,
                "tail bytes mismatch at threads={threads}, pattern={pattern}"
            );
            assert_eq!(
                trace.tails, reference.tails,
                "level-0 tails mismatch at threads={threads}, pattern={pattern}"
            );
            assert_eq!(
                trace.steps, reference.steps,
                "step trace mismatch at threads={threads}, pattern={pattern}"
            );
        }
    }
}

#[test]
fn level_0_generation_takes_exact_batch_and_excludes_newer_tickets() {
    let engine = Engine::in_memory(Options {
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    // Publish 7 overlapping tickets: 0..=3 form the first generation, 4..=6 are newer.
    for round in 0..7u8 {
        ks.put(b"a", &[round; 32]).unwrap();
        if round == 3 {
            ks.delete(b"gone").unwrap();
        } else if round < 3 {
            ks.put(b"gone", &[round; 32]).unwrap();
        }
        ks.put(b"z", &[round; 32]).unwrap();
        engine.flush().unwrap();
    }
    assert_eq!(engine.engine_stats().level0_flushes, 7);

    let job = engine
        .core
        .begin_job(CompactionPolicy::default())
        .unwrap()
        .unwrap();
    assert_eq!(job.level, 0);
    // Exact oldest 4 tickets only; tickets 4..=6 are untouched and excluded from `others`.
    assert_eq!(job.inputs.len(), 4);
    let tags: Vec<_> = job.trace_inputs.iter().map(|i| i.1.unwrap()).collect();
    assert_eq!(tags, (0..4u64).collect::<Vec<_>>());
    assert!(
        job.others.is_empty(),
        "newer L0 tickets must be excluded from contest set"
    );
    assert!(job.zero_seq);

    let report = job
        .build(&mut MergeWorkspace::new())
        .unwrap()
        .publish()
        .unwrap();
    assert!(report.complete);
    assert_eq!(engine.engine_stats().level0_flushes, 3);
    // The deleted key's tombstone was discarded cleanly; newer tickets still win on live keys.
    assert_eq!(ks.get(b"gone").unwrap(), None);
    assert_eq!(ks.get(b"a").unwrap(), Some(vec![6; 32]));
    assert_eq!(ks.get(b"z").unwrap(), Some(vec![6; 32]));
    // Output records in bottom have sequence erased to 0.
    let state = engine.core.read_state();
    let bottom = state.only().levels.bottom();
    assert_eq!(bottom.len(), 1);
    let recs = run_records(&bottom.to_vec());
    assert!(recs.iter().all(|(k, seq, _)| k != b"gone" && *seq == 0));
}

#[test]
fn forced_compaction_bytes_tracks_quiet_and_reclaim_apart_from_cascades() {
    // 1. Ordinary generation cascade records zero forced bytes.
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    for round in 0..COMPACTION_TRIGGER as u8 {
        ks.put(b"k", &[round; 64]).unwrap();
        engine.flush().unwrap();
    }
    engine.wait_for_compaction().unwrap();
    assert!(engine.background_status().unwrap().output_bytes > 0);
    assert_eq!(
        engine
            .core
            .resources
            .forced_compaction_bytes
            .load(Ordering::Relaxed),
        0
    );

    // 2. Quiet-period settle increments forced_compaction_bytes.
    ks.put(b"k", &[99; 64]).unwrap();
    engine.flush().unwrap();
    wait_pass(&engine);
    assert_eq!(
        engine
            .core
            .resources
            .forced_compaction_bytes
            .load(Ordering::Relaxed),
        0
    );
    let activity = engine.core.write_activity(&engine.core.read_shared());
    let report = engine
        .core
        .compact_when(
            CompactionPolicy::default(),
            &mut MergeWorkspace::new(),
            Some(activity),
        )
        .unwrap()
        .unwrap();
    assert!(report.output_bytes > 0);
    let forced_quiet = engine
        .core
        .resources
        .forced_compaction_bytes
        .load(Ordering::Relaxed);
    assert_eq!(forced_quiet, report.output_bytes as u64);

    // 3. Reclaim increments forced_compaction_bytes.
    ks.put(b"k", &[100; 64]).unwrap();
    engine.flush().unwrap();
    let reclaim_report = engine
        .core
        .compact(
            CompactionPolicy {
                reclaim: true,
                max_overlap: 1,
                ..CompactionPolicy::default()
            },
            &mut MergeWorkspace::new(),
        )
        .unwrap()
        .unwrap();
    assert!(reclaim_report.output_bytes > 0);
    assert_eq!(
        engine
            .core
            .resources
            .forced_compaction_bytes
            .load(Ordering::Relaxed),
        forced_quiet + reclaim_report.output_bytes as u64
    );
}

#[test]
fn recovered_level_0_runs_form_generations_in_tag_order() {
    let dir = crate::test_support::Scratch::new("recovered-generations");
    let opts = Options {
        background_compaction: None,
        ..Options::default()
    };
    let engine = Engine::in_memory(opts).unwrap();
    let ks = engine.ks();
    for round in 0..3u8 {
        ks.put(b"k", &[round; 32]).unwrap();
        engine.flush().unwrap();
    }
    engine.checkpoint_to(&dir.0).unwrap();
    engine.close().unwrap();

    let recovered = Engine::open(&dir.0, opts).unwrap();
    let ks = recovered.ks();
    // 3 recovered tags < 4: nothing due yet.
    assert!(
        recovered
            .core
            .compact(CompactionPolicy::default(), &mut MergeWorkspace::new())
            .unwrap()
            .is_none()
    );
    // Add 2 more flushes (tags 3, 4): total 5 -> generation takes 0..=3, leaves tag 4.
    for round in 3..5u8 {
        ks.put(b"k", &[round; 32]).unwrap();
        recovered.flush().unwrap();
    }
    let job = recovered
        .core
        .begin_job(CompactionPolicy::default())
        .unwrap()
        .unwrap();
    let tags: Vec<_> = job.trace_inputs.iter().map(|i| i.1.unwrap()).collect();
    assert_eq!(tags, (0..4u64).collect::<Vec<_>>());
    job.build(&mut MergeWorkspace::new())
        .unwrap()
        .publish()
        .unwrap();
    assert_eq!(recovered.engine_stats().level0_flushes, 1);
    assert_eq!(ks.get(b"k").unwrap(), Some(vec![4; 32]));
}

#[test]
fn full_merged_runs_of_compressible_data_are_not_neighbours() {
    let target_run_len = 64 << 10;
    let engine = Engine::in_memory(Options {
        background_compaction: None,
        target_run_len,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    // Establish a bottom run so the next generation uses the regular threshold.
    ks.put(&0u64.to_be_bytes(), &[]).unwrap();
    engine.flush().unwrap();
    let eager = CompactionPolicy {
        max_overlap: 1,
        ..CompactionPolicy::default()
    };
    while engine
        .core
        .compact(eager, &mut MergeWorkspace::new())
        .unwrap()
        .is_some()
    {}
    // Interleaved keys, so that one generation merges into full runs whose
    // erased sequences store far denser than the flushes did.
    let flushes = COMPACTION_TRIGGER as u64;
    for flush in 0..flushes {
        for i in 0..1_500u64 {
            ks.put(&(i * flushes + flush).to_be_bytes(), &[]).unwrap();
        }
        engine.flush().unwrap();
    }
    let mut kinds = Vec::new();
    while let Some(report) = engine
        .core
        .compact(CompactionPolicy::default(), &mut MergeWorkspace::new())
        .unwrap()
    {
        kinds.push(report.kind);
    }
    assert!(!kinds.contains(&CompactionKind::Neighbours), "{kinds:?}");
    let state = engine.core.read_state();
    let levels = &state.only().levels;
    let runs = &levels.runs()[1];
    assert!(runs.len() >= 4, "{} runs", runs.len());
    let fit = CompactionPolicy::default().fit(target_run_len, engine.core.level0_stop());
    // The flush ratio would call two adjacent full runs small.
    let flushed_small = levels.segment(&fit, None) / 2;
    let size = |run: &SharedRun| run.run.stored_len() + run.run.held_bytes();
    assert!(size(&runs[0]) < flushed_small && size(&runs[1]) < flushed_small);
    assert!(levels.level_segment(1, &fit, None) / 2 < size(&runs[0]));
}

#[test]
fn a_complete_pass_merges_the_remaining_tickets_into_one_level_0_tail_run() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.ks();
    // Each step's input flush tags, and whether it read a run below level 0.
    let steps = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&steps);
    *engine.core.on_compaction_step.lock().unwrap() = Some(Arc::new(move |trace| {
        let mut tags: Vec<u64> = trace.inputs.iter().filter_map(|input| input.1).collect();
        tags.dedup();
        let deeper = trace.inputs.iter().any(|input| input.0 > 0);
        if !tags.is_empty() {
            sink.lock().unwrap().push((tags, deeper));
        }
    }));
    let flush = |round: u64| {
        ks.put(b"a", &round.to_be_bytes()).unwrap();
        ks.put(b"z", &round.to_be_bytes()).unwrap();
        engine.flush().unwrap();
    };
    for round in 0..15 {
        flush(round);
    }
    wait_pass(&engine);
    assert_eq!(engine.engine_stats().level0_flushes, 3);
    let p = &engine.core.resources;
    assert_eq!(p.tail_compaction_bytes.load(Ordering::Relaxed), 0);
    engine.wait_for_compaction().unwrap();
    // Tickets 12..15 are one run in level 0, tagged 14, counting as three.
    assert_eq!(engine.engine_stats().level0_flushes, 3);
    assert_eq!(
        level0_tails(&engine, std::slice::from_ref(&ks)),
        [Some((14, 3))]
    );
    let tail = p.tail_compaction_bytes.load(Ordering::Relaxed);
    assert!(tail > 0);
    // The next generation is the tail run and tickets 15..20.
    for round in 15..20 {
        flush(round);
    }
    wait_pass(&engine);
    assert_eq!(engine.engine_stats().level0_flushes, 0);
    assert_eq!(p.tail_compaction_bytes.load(Ordering::Relaxed), tail);
    assert_eq!(p.forced_compaction_bytes.load(Ordering::Relaxed), 0);
    let steps = steps.lock().unwrap().clone();
    assert_eq!(
        steps
            .iter()
            .map(|(tags, _)| tags.clone())
            .collect::<Vec<_>>(),
        [
            (0..4).collect::<Vec<_>>(),
            (4..12).collect(),
            (12..15).collect(),
            (14..20).collect()
        ]
    );
    assert!(!steps[2].1, "the tail merge reads no run below level 0");
    assert_eq!(ks.get(b"a").unwrap(), Some(19u64.to_be_bytes().to_vec()));
}
