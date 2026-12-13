use super::*;
use crate::engine::{Dest, KeyspaceState, Levels, pages};

fn alias(source: &SharedRun, lo: Option<&[u8]>, hi: Option<&[u8]>) -> Option<SharedRun> {
    let mut workspace = crate::run::ReadWorkspace::new();
    source
        .run
        .bounded(lo, hi, &mut workspace)
        .unwrap()
        .map(|run| {
            Arc::new(Published {
                id: source.id,
                checkpoint_crc: source.checkpoint_crc.clone(),
                largest_block: source.largest_block,
                run,
            })
        })
}

fn publish(space: &mut KeyspaceState) {
    space.directory = Arc::new(RunDirectory::from_levels(&space.levels));
    space.levels.check(&space.runs);
}

fn candidates(directory: &RunDirectory, key: &[u8]) -> Vec<usize> {
    let mut source = directory.lookup();
    let mut out = Vec::new();
    let mut queue = crate::run::LookupQueue::new();
    while let Some((position, run)) = source.next_run(key, None, &mut queue) {
        let range = run.key_range().unwrap();
        assert!(range.min <= key && key <= range.max);
        out.push(Arc::as_ptr(&directory.runs()[position]) as usize);
    }
    out.sort_unstable();
    out
}

fn equivalent(
    space: &KeyspaceState,
    workspace: &mut LogicalWorkspace,
    flat: &mut LogicalWorkspace,
) {
    let rebuilt = RunDirectory::build(&space.runs);

    for key in alphabet() {
        let mut lookup = space.directory.lookup();
        let mut queue = crate::run::LookupQueue::new();
        while lookup.next_run(&key, None, &mut queue).is_some() {}
        assert!(lookup.groups_visited <= rebuilt.group_count() + space.levels.depth());
        assert_eq!(
            candidates(&space.directory, &key),
            candidates(&rebuilt, &key)
        );
        assert_eq!(
            owned(latest_from(space.directory.lookup(), &key, workspace, None)),
            owned(latest_from(rebuilt.lookup(), &key, flat, None))
        );
    }
    for prefix in PREFIXES {
        assert_eq!(
            grouped_scan(&space.directory, prefix, workspace),
            grouped_scan(&rebuilt, prefix, flat)
        );
    }
}

#[test]
fn seeded_publications_match_rebuilds_and_keep_snapshot_roots() {
    let mut rng = Rng(0x6c79_0e18_3d55);
    let mut spaces: Vec<_> = (0..3)
        .map(|id| {
            KeyspaceState::new(
                id,
                Arc::from(format!("s{id}")),
                10,
                crate::PrefixFilter::None,
            )
        })
        .collect();
    let mut snapshots = Vec::new();
    let mut workspace = LogicalWorkspace::new();
    let mut flat = LogicalWorkspace::new();
    let mut transitions = [0; 5];
    for step in 0..180_u64 {
        let selected = rng.below(spaces.len());
        let space = &mut spaces[selected];
        let kind = rng.below(5);
        let bottom = space.levels.runs()[1].first().cloned();
        let source = space.levels.runs()[0].first().cloned();
        match (kind, source, bottom) {
            (1, _, Some(old)) => {
                let range = old.run.key_range().unwrap();
                let output = run(&[
                    put(range.min, step + 1_000_000, b"replacement"),
                    put(range.max, step + 1_000_001, b"replacement"),
                ]);
                space
                    .levels
                    .replace(
                        std::slice::from_ref(&old),
                        std::slice::from_ref(&output),
                        Dest::Level(1),
                    )
                    .unwrap();
                space.runs.remove_named(&[old]);
                space.runs.extend([output]);
                transitions[1] += 1;
            }
            (2, Some(source), bottom) => {
                let narrowed = alias(&source, Some(b"k020"), None);
                let edits = [(source.clone(), narrowed.clone())];
                let inputs: Vec<_> = bottom.into_iter().collect();
                let outputs: Vec<_> = inputs
                    .iter()
                    .map(|old| {
                        let range = old.run.key_range().unwrap();
                        run(&[
                            put(range.min, step + 2_000_000, b"piece"),
                            put(range.max, step + 2_000_001, b"piece"),
                        ])
                    })
                    .collect();
                space
                    .levels
                    .replace_piece(&edits, &inputs, &outputs, Dest::Level(1))
                    .unwrap();
                space.runs.remove_named(&inputs);
                space.runs.remove_named(&[source]);
                space.runs.extend(narrowed);
                space.runs.extend(outputs);
                transitions[2] += 1;
            }
            (3, Some(source), _) => {
                let views: Vec<_> = [
                    alias(&source, None, Some(b"k020")),
                    alias(&source, Some(b"k020"), None),
                ]
                .into_iter()
                .flatten()
                .collect();
                space
                    .levels
                    .split_sources(&[(source.clone(), views.clone())])
                    .unwrap();
                space.runs.remove_named(&[source]);
                space.runs.extend(views);
                transitions[3] += 1;
            }
            (4, _, _) if step > 20 => {
                // Dropping the scheduling/live owners cannot mutate a pinned directory.
                *space = KeyspaceState::new(
                    selected as u32,
                    space.name.clone(),
                    10,
                    crate::PrefixFilter::None,
                );
                transitions[4] += 1;
            }
            _ => {
                let records = history(&mut rng, 1, 60).pop().unwrap();
                // Use a new sequence range for each flush; copies are exercised below.
                let records: Vec<_> = records
                    .into_iter()
                    .enumerate()
                    .map(|(i, (k, _, v))| (k, step * 100 + i as u64 + 1, v))
                    .collect();
                let output = run(&records);
                if space.runs.is_empty() {
                    let recovered = vec![(1, 0, output.clone())];
                    space.levels = Levels::recovered(&recovered, 1, 10);
                } else {
                    space.levels.push_flush(std::slice::from_ref(&output), 100);
                }
                space.runs.extend([output]);
                transitions[0] += 1;
            }
        }
        publish(space);
        equivalent(space, &mut workspace, &mut flat);
        if step % 7 == 0 {
            snapshots.push((
                space.directory.clone(),
                grouped_scan(&space.directory, b"", &mut workspace).unwrap(),
            ));
        }
        for (directory, expected) in &snapshots {
            assert_eq!(
                &grouped_scan(directory, b"", &mut workspace).unwrap(),
                expected
            );
        }
    }
    assert!(
        transitions.iter().all(|&count| count > 10),
        "{transitions:?}"
    );
}

#[test]
fn shared_groups_report_real_conflicts_and_required_corruption() {
    let left = run(&[put(b"b", 10, b"left"), put(b"d", 11, b"-")]);
    let right = run(&[put(b"b", 10, b"right"), put(b"e", 12, b"-")]);
    let levels = Levels::recovered(&[(1, 0, left), (2, 0, right)], 2, 10);
    let directory = RunDirectory::from_levels(&levels);
    let mut workspace = LogicalWorkspace::new();
    let expected = owned(latest_from(directory.lookup(), b"b", &mut workspace, None)).unwrap_err();
    let ReadError::ConflictingCopies(conflict) = &expected else {
        panic!("{expected:?}");
    };
    let runs = directory.runs();
    assert!(conflict.inputs.0 < conflict.inputs.1);
    let mut a = LogicalWorkspace::new();
    let mut b = LogicalWorkspace::new();
    let va = owned(latest_in(
        [&runs[conflict.inputs.0].run],
        &conflict.key,
        &mut a,
    ))
    .unwrap();
    let vb = owned(latest_in(
        [&runs[conflict.inputs.1].run],
        &conflict.key,
        &mut b,
    ))
    .unwrap();
    assert_ne!(va, vb);
    for _ in 0..3 {
        assert_eq!(
            owned(latest_from(directory.lookup(), b"b", &mut workspace, None)),
            Err(expected.clone())
        );
    }
    let late = run(&[put(b"z", 99, b"corrupt")]);
    let damaged = Arc::new(Published {
        id: late.id,
        checkpoint_crc: std::sync::OnceLock::new(),
        largest_block: 0,
        run: late.run.damaged_at(DAMAGE_AT),
    });
    let early = run(&[put(b"a", 1, b"first"), put(b"b", 2, b"second")]);
    let levels = Levels::recovered(&[(1, 0, early.clone()), (2, 0, damaged.clone())], 2, 10);
    let directory = RunDirectory::from_levels(&levels);
    let rebuilt = RunDirectory::build(&[early, damaged]);
    assert!(matches!(
        owned(latest_from(rebuilt.lookup(), b"z", &mut workspace, None)),
        Err(ReadError::Corrupt(_))
    ));
    assert!(matches!(
        owned(latest_from(directory.lookup(), b"z", &mut workspace, None)),
        Err(ReadError::Corrupt(_))
    ));
    assert_eq!(
        grouped_scan(&directory, b"a", &mut workspace)
            .unwrap()
            .len(),
        1
    );
    let mut cursor = LogicalCursor::grouped(&directory, directory.groups(), &mut workspace);
    cursor.seek(b"").unwrap();
    assert_eq!(cursor.next_record().unwrap().unwrap().key, b"a");
    assert_eq!(cursor.next_record().unwrap().unwrap().key, b"b");
    assert!(matches!(cursor.next_record(), Err(ReadError::Corrupt(_))));
}

fn range_run(lo: u32, hi: u32, seq: u64) -> SharedRun {
    let mut builder = RunBuilder::new(Codec::None);
    builder
        .add(&lo.to_be_bytes(), seq, Value::Bytes(b"v"))
        .unwrap();
    if lo != hi {
        builder
            .add(&hi.to_be_bytes(), seq, Value::Bytes(b"v"))
            .unwrap();
    }
    Arc::new(Published {
        id: crate::engine::checkpoint::new_run_id(),
        checkpoint_crc: std::sync::OnceLock::new(),
        largest_block: 0,
        run: builder.finish(),
    })
}

/// A small overlapping L0 followed by geometric, disjoint deeper levels.
fn shape(count: usize) -> (Engine, SharedRun, SharedRun) {
    let engine = Engine::in_memory(small()).unwrap();
    let _ = engine.ks();
    let mut entries = Vec::with_capacity(count);
    for tag in 0..8 {
        entries.push((0, tag, range_run(0, 1_000_000, tag + 1)));
    }
    let mut remaining = count - 8;
    let mut level = 1;
    let mut target = 8;
    while remaining > 0 {
        let size = if remaining > target * 2 {
            target
        } else {
            remaining
        };
        for at in 0..size {
            let lo = (at * 1_000_000 / size) as u32;
            let hi = ((at + 1) * 1_000_000 / size - 1) as u32;
            entries.push((level, 0, range_run(lo, hi, 0)));
        }
        remaining -= size;
        level += 1;
        target *= 10;
    }
    let bottom = entries
        .iter()
        .filter(|(l, _, _)| *l == level - 1)
        .nth(3)
        .unwrap()
        .2
        .clone();
    let source = entries[0].2.clone();
    let levels = Levels::recovered(&entries, level - 1, 10);
    let runs = entries.into_iter().map(|(_, _, run)| run).collect();
    {
        let mut state = engine.core.write_shared();
        let id = state.only_id();
        let space = state.only_mut();
        space.levels = levels;
        space.runs = runs;
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
    }
    (engine, source, bottom)
}

/// Exercise the production metadata transitions, timing only the lock hold.
fn piece(
    engine: &Engine,
    source: &SharedRun,
    narrowed: &SharedRun,
    bottom: &SharedRun,
    output: &SharedRun,
) -> (u128, usize) {
    let mut state = engine.core.write_shared();
    let start = std::time::Instant::now();
    let before = pages::touched();
    let id = state.only_id();
    let space = state.only_mut();
    let depth = space.levels.depth();
    space
        .levels
        .replace_piece(
            &[(source.clone(), Some(narrowed.clone()))],
            std::slice::from_ref(bottom),
            std::slice::from_ref(output),
            Dest::Level(depth),
        )
        .unwrap();
    space.runs.remove_named(&[source.clone(), bottom.clone()]);
    space.runs.extend([narrowed.clone(), output.clone()]);
    state.published(
        [id],
        &engine.core.gates.level0_flushes,
        &engine.core.gates.dir_version,
    );
    state.retire_runs(id, &[source.clone(), bottom.clone()]);
    (start.elapsed().as_nanos(), pages::touched() - before)
}

#[test]
fn piece_publication_touches_bounded_runs_at_many_run_counts() {
    let mut counts = Vec::new();
    for count in [1024, 32768] {
        let (engine, source, bottom) = shape(count);
        let narrowed = alias(&source, Some(&1_u32.to_be_bytes()), None).unwrap();
        let range = bottom.run.key_range().unwrap();
        let lo = u32::from_be_bytes(range.min.try_into().unwrap());
        let hi = u32::from_be_bytes(range.max.try_into().unwrap());
        let output = range_run(lo, hi, 0);
        let (_, touched) = piece(&engine, &source, &narrowed, &bottom, &output);
        assert!(touched < 2048, "{count} runs touched {touched}");
        counts.push(touched);
    }
    assert!(counts[1] <= 2 * counts[0] + 128, "{counts:?}");
}

/// Split one physical source into many logical views over the bottom level.
fn split_shape(count: usize) -> (Engine, SharedRun, SharedRun) {
    let (engine, old, bottom) = shape(count);
    let mut builder = RunBuilder::with_raw_block_target(Codec::None, 4096);
    for at in 0..count {
        let lo = (at * 1_000_000 / count) as u32;
        for key in [lo, lo + 1] {
            builder
                .add(&key.to_be_bytes(), 100, Value::Bytes(b"v"))
                .unwrap();
        }
    }
    let source = Arc::new(Published {
        id: crate::engine::checkpoint::new_run_id(),
        checkpoint_crc: std::sync::OnceLock::new(),
        largest_block: 0,
        run: builder.finish(),
    });
    let mut entries = engine.core.read_shared().only().levels.checkpoint_runs();
    let depth = engine.core.read_shared().only().levels.depth();
    entries
        .iter_mut()
        .find(|(_, _, run)| Arc::ptr_eq(run, &old))
        .unwrap()
        .2 = source.clone();
    let levels = Levels::recovered(&entries, depth, 10);
    let runs = entries.into_iter().map(|(_, _, run)| run).collect();
    let mut workspace = crate::run::ReadWorkspace::new();
    let views: Vec<_> = (0..count)
        .map(|at| {
            let lo = (at * 1_000_000 / count) as u32;
            let hi = ((at + 1) * 1_000_000 / count) as u32;
            let run = source
                .run
                .bounded(
                    Some(&lo.to_be_bytes()),
                    Some(&hi.to_be_bytes()),
                    &mut workspace,
                )
                .unwrap()
                .unwrap();
            Arc::new(Published {
                id: source.id,
                checkpoint_crc: source.checkpoint_crc.clone(),
                largest_block: 0,
                run,
            })
        })
        .collect();
    {
        let mut state = engine.core.write_shared();
        let id = state.only_id();
        let space = state.only_mut();
        space.levels = levels;
        space.runs = runs;
        space
            .levels
            .split_sources(&[(source.clone(), views.clone())])
            .unwrap();
        space.runs.remove_named(std::slice::from_ref(&source));
        space.runs.extend(views.iter().cloned());
        state.published(
            [id],
            &engine.core.gates.level0_flushes,
            &engine.core.gates.dir_version,
        );
    }
    (engine, views[count / 2].clone(), bottom)
}

/// Publishing a piece over a source split into `counts` views touches a
/// bounded number of runs: growing the view count by the ratio of `counts`
/// at most doubles what it touches.
fn split_publication_touches(counts: [usize; 2]) {
    let mut touched_counts = Vec::new();
    for count in counts {
        let (engine, source, bottom) = split_shape(count);
        let min = u32::from_be_bytes(source.run.key_range().unwrap().min.try_into().unwrap());
        let narrowed = alias(&source, Some(&(min + 1).to_be_bytes()), None).unwrap();
        let range = bottom.run.key_range().unwrap();
        let output = range_run(
            u32::from_be_bytes(range.min.try_into().unwrap()),
            u32::from_be_bytes(range.max.try_into().unwrap()),
            0,
        );
        let (_, touched) = piece(&engine, &source, &narrowed, &bottom, &output);
        assert!(touched < 4096, "{count} split views touched {touched}");
        touched_counts.push(touched);
    }
    assert!(
        touched_counts[1] <= 2 * touched_counts[0] + 128,
        "{touched_counts:?}"
    );
}

#[test]
fn piece_publication_stays_bounded_after_many_source_splits() {
    split_publication_touches([256, 2048]);
}

#[test]
#[ignore = "long directory scaling check"]
fn long_piece_publication_stays_bounded_after_many_source_splits() {
    split_publication_touches([1024, 32768]);
}

#[test]
fn directory_memory_counts_shared_pages_once_per_version() {
    let (engine, source, bottom) = shape(4096);
    let old = engine.core.read_shared().only().directory.clone();
    let narrowed = alias(&source, Some(&1_u32.to_be_bytes()), None).unwrap();
    let range = bottom.run.key_range().unwrap();
    let output = range_run(
        u32::from_be_bytes(range.min.try_into().unwrap()),
        u32::from_be_bytes(range.max.try_into().unwrap()),
        0,
    );
    piece(&engine, &source, &narrowed, &bottom, &output);
    let new = engine.core.read_shared().only().directory.clone();
    let mut union = BTreeMap::new();
    let mut sum = 0;
    for directory in [&old, &new] {
        let mut pages = BTreeMap::new();
        directory.level0.intervals.allocations(&mut pages);
        directory.level0.groups.allocations(&mut pages);
        directory.level0.ranked.allocations(&mut pages);
        for group in &directory.groups {
            group.members.allocations(&mut pages);
        }
        let descriptors = size_of_val::<[Group]>(&directory.groups);
        assert_eq!(
            directory.heap_bytes(),
            pages.values().sum::<usize>() + descriptors
        );
        sum += pages.values().sum::<usize>();
        for (id, bytes) in pages {
            union.insert(id, bytes);
        }
    }
    assert!(union.values().sum::<usize>() < sum * 3 / 4);
    assert!(old.len() == new.len());
}

#[test]
#[ignore = "explicit many-run publication timing probe"]
fn publication_lock_probe() {
    println!("probe,runs,iteration,lock_ns,touched,groups,range_checks,candidates");
    for count in [1024, 4096, 16384, 65536] {
        let (engine, mut source, mut bottom) = shape(count);
        let range = bottom.run.key_range().unwrap();
        let lo = u32::from_be_bytes(range.min.try_into().unwrap());
        let hi = u32::from_be_bytes(range.max.try_into().unwrap());
        let outputs: Vec<_> = (0..128).map(|_| range_run(lo, hi, 0)).collect();
        for (iteration, output) in outputs.into_iter().enumerate() {
            let narrowed = alias(&source, None, None).unwrap();
            let (elapsed, touched) = piece(&engine, &source, &narrowed, &bottom, &output);
            source = narrowed;
            bottom = output;
            let state = engine.core.read_shared();
            let directory = &state.only().directory;
            let mut lookup = directory.lookup();
            let mut candidates = 0;
            let mut queue = crate::run::LookupQueue::new();
            while lookup
                .next_run(&500_000_u32.to_be_bytes(), None, &mut queue)
                .is_some()
            {
                candidates += 1;
            }
            println!(
                "probe,{count},{iteration},{elapsed},{touched},{},{},{}",
                lookup.groups_visited, lookup.range_checks, candidates
            );
        }
    }
}

#[test]
fn level_only_moves_preserve_the_run_set_cache_generation() {
    let engine = Engine::in_memory(small()).unwrap();
    let _ = engine.ks();
    let run = range_run(1, 2, 0);
    let mut state = engine.core.write_shared();
    let id = state.only_id();
    state
        .only_mut()
        .levels
        .push_flush(std::slice::from_ref(&run), 1);
    state.only_mut().runs.extend([run.clone()]);
    state.published(
        [id],
        &engine.core.gates.level0_flushes,
        &engine.core.gates.dir_version,
    );
    let before = state.only().directory.clone();
    state.only_mut().levels.move_down(0, &run).unwrap();
    state.relabeled(
        id,
        &engine.core.gates.level0_flushes,
        &engine.core.gates.dir_version,
    );
    assert_eq!(state.only().directory.generation(), before.generation());
    assert_eq!(state.only().directory.runs().len(), before.runs().len());
    let added = range_run(4, 5, 1);
    state
        .only_mut()
        .levels
        .push_flush(std::slice::from_ref(&added), 1);
    state.only_mut().runs.extend([added]);
    state.published(
        [id],
        &engine.core.gates.level0_flushes,
        &engine.core.gates.dir_version,
    );
    assert_ne!(state.only().directory.generation(), before.generation());
}

#[test]
fn one_disjoint_group_uses_no_lookup_queue_storage() {
    for count in [1, 128] {
        for level in [0, 1] {
            if level == 0 && count > 1 {
                continue;
            }
            let runs: Vec<_> = (0..count).map(|i| range_run(i * 4, i * 4 + 2, 1)).collect();
            let entries: Vec<_> = runs.iter().map(|run| (level, 0, run.clone())).collect();
            let levels = Levels::recovered(&entries, 1, 10);
            let directory = RunDirectory::from_levels(&levels);
            let mut source = directory.lookup();
            let mut queue = crate::run::LookupQueue::new();
            let target = (count / 2 * 4).to_be_bytes();
            let (position, _) = source.next_run(&target, None, &mut queue).unwrap();
            assert_eq!(position, count as usize / 2);
            assert!(source.next_run(&target, None, &mut queue).is_none());
            assert_eq!(queue.capacity(), 0);
            if count == 1 {
                assert_eq!(source.range_checks, 2);
                let mut outside = directory.lookup();
                assert!(outside.next_run(b"", None, &mut queue).is_none());
                assert_eq!(outside.range_checks, 1);
                assert_eq!(queue.capacity(), 0);
            }
        }
    }
}

#[test]
fn large_flush_catalogs_keep_weighted_ranks_and_snapshot_pages() {
    let mut entries = Vec::new();
    for tag in 0..1000_u64 {
        let mut key = (1000 - tag) as u32 * 16;
        for _ in 0..tag % 3 + 1 {
            entries.push((0, tag, range_run(key, key + 2, tag + 1)));
            key += 4;
        }
    }
    let mut space = KeyspaceState::new(0, Arc::from("catalog"), 10, crate::PrefixFilter::None);
    space.levels = Levels::recovered(&entries, 1, 10);
    space.runs = entries.iter().map(|(_, _, run)| run.clone()).collect();
    publish(&mut space);
    let snapshot = space.directory.clone();
    let removed: Vec<_> = entries
        .iter()
        .filter(|(_, tag, _)| *tag == 500)
        .map(|(_, _, run)| run.clone())
        .collect();
    space.levels.replace(&removed, &[], Dest::Level(1)).unwrap();
    space.runs.remove_named(&removed);
    publish(&mut space);
    for directory in [&snapshot, &space.directory] {
        let runs = directory.runs();
        for (position, run) in runs.iter().enumerate() {
            let key = run.run.key_range().unwrap().min;
            let mut source = directory.lookup();
            let mut queue = crate::run::LookupQueue::new();
            assert_eq!(source.next_run(key, None, &mut queue).unwrap().0, position);
            assert!(source.next_run(key, None, &mut queue).is_none());
            assert_eq!(source.groups_visited, 1);
        }
        let mut pages = BTreeMap::new();
        directory.level0.intervals.allocations(&mut pages);
        directory.level0.groups.allocations(&mut pages);
        directory.level0.ranked.allocations(&mut pages);
        assert_eq!(directory.heap_bytes(), pages.values().sum());
    }
    let mut workspace = LogicalWorkspace::new();
    for run in removed {
        let key = run.run.key_range().unwrap().min;
        assert!(
            owned(latest_from(snapshot.lookup(), key, &mut workspace, None))
                .unwrap()
                .is_some()
        );
        assert_eq!(
            owned(latest_from(
                space.directory.lookup(),
                key,
                &mut workspace,
                None
            ))
            .unwrap(),
            None
        );
    }
}
