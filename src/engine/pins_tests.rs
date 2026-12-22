//! Reads of the latest state against writes, freezes and publications that
//! happen at every step of pinning it. The steps call back into the test on
//! the reader's own thread, so each interleaving is forced, not hoped for.

use std::sync::atomic::AtomicUsize;

use super::*;
use crate::test_support::Rng;

type State = BTreeMap<Vec<u8>, Vec<u8>>;

/// An engine and every state it has been in.
struct World {
    engine: Engine,
    ks: Keyspace,
    states: Mutex<(Rng, Vec<State>)>,
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:02}").into_bytes()
}

impl World {
    fn new(seed: u64) -> Arc<Self> {
        let options = Options {
            record_cache_size: 1 << 20,
            block_cache_size: 1 << 20,
            partitions: Some(4),
            background_threads: 2,
            ..Options::default()
        };
        let core = Core::new(&options);
        let engine = Engine::start(core, &options, None, None).unwrap();
        let ks = engine
            .keyspace_with(
                "items",
                crate::KeyspaceOptions::default().prefix_filter(crate::PrefixFilter::Prefix(4)),
            )
            .unwrap();
        let states = Mutex::new((Rng(seed + 1), vec![State::new()]));
        Arc::new(Self { engine, ks, states })
    }

    /// Writes a batch across partitions, freezes the tables, or publishes
    /// them.
    fn act(&self) {
        let mut states = self.states.lock().unwrap();
        let (rng, states) = &mut *states;
        match rng.below(8) {
            0 => self.engine.core.rotate_all(None, 0, true),
            1 => drop(self.engine.flush().unwrap()),
            2 => self.engine.wait_for_compaction().unwrap(),
            _ => {
                let mut state = states.last().unwrap().clone();
                let mut batch = WriteBatch::new();
                for _ in 0..1 + rng.below(12) {
                    let key = key(rng.below(40));
                    if rng.below(4) == 0 {
                        batch.delete(&self.ks, &key);
                        state.remove(&key);
                    } else {
                        let value = (states.len() as u32).to_be_bytes().to_vec();
                        batch.put(&self.ks, &key, &value);
                        state.insert(key, value);
                    }
                }
                self.engine.write(&batch).unwrap();
                states.push(state);
            }
        }
    }

    fn count(&self) -> usize {
        self.states.lock().unwrap().1.len()
    }

    fn below(&self, bound: usize) -> usize {
        self.states.lock().unwrap().0.below(bound)
    }

    /// Checks that a read that began after state `since` was reached found
    /// one state from then on.
    fn check<T: PartialEq + std::fmt::Debug>(
        &self,
        since: usize,
        found: &T,
        read: impl Fn(&State) -> T,
    ) {
        let states = &self.states.lock().unwrap().1;
        let mut possible = states[since..].iter().map(read);
        assert!(possible.any(|state| state == *found), "{found:?}");
    }
}

fn all(reader: &mut Reader<'_>, ks: &Keyspace) -> State {
    let mut scan = reader.range(ks, ..);
    let mut state = State::new();
    while let Some((key, value)) = scan.next().unwrap() {
        state.insert(key.to_vec(), value.to_vec());
    }
    state
}

#[test]
fn a_read_finds_one_state_whatever_happens_while_it_pins() {
    for seed in 0..12 {
        let world = World::new(seed);
        let steps = Arc::new(AtomicUsize::new(0));
        let (weak, counted) = (Arc::downgrade(&world), Arc::clone(&steps));
        *world.engine.core.during_pin.lock().unwrap() = Some(Arc::new(move || {
            let step = counted.fetch_add(1, Ordering::Relaxed);
            // A reader starts again when something happened: let it finish.
            if step % 16 < 10
                && let Some(world) = weak.upgrade()
            {
                for _ in 0..world.below(3) {
                    world.act();
                }
            }
        }));
        let (engine, ks) = (&world.engine, &world.ks);
        let mut reader = engine.reader();
        let mut held = Vec::new();
        for _ in 0..120 {
            world.act();
            let since = world.count() - 1;
            match world.below(6) {
                0 => {
                    let key = key(world.below(40));
                    let found = reader.get(ks, &key).unwrap().map(<[u8]>::to_vec);
                    world.check(since, &found, |state| state.get(&key).cloned());
                }
                1 => {
                    let start = key(world.below(40));
                    let mut scan = reader.range(ks, &start[..]..);
                    let mut found = Vec::new();
                    while found.len() < 5
                        && let Some((key, value)) = scan.next().unwrap()
                    {
                        found.push((key.to_vec(), value.to_vec()));
                    }
                    drop(scan);
                    world.check(since, &found, |state| {
                        let rows = state.range(start.clone()..).take(5);
                        rows.map(|(k, v)| (k.clone(), v.clone())).collect()
                    });
                }
                2 => {
                    let found = all(&mut reader, ks);
                    world.check(since, &found, State::clone);
                }
                3 => {
                    let keys: Vec<_> = (0..60).map(|_| key(world.below(42))).collect();
                    let values = reader.multi_get(ks, &keys).unwrap();
                    let found: Vec<_> = values.iter().map(|v| v.map(<[u8]>::to_vec)).collect();
                    world.check(since, &found, |state| {
                        keys.iter().map(|k| state.get(k).cloned()).collect()
                    });
                }
                4 => {
                    let start = key(world.below(50));
                    let prefix = &start[..4];
                    let mut scan = reader.prefix(ks, prefix);
                    let mut found = Vec::new();
                    while let Some((k, v)) = scan.next().unwrap() {
                        found.push((k.to_vec(), v.to_vec()));
                    }
                    world.check(since, &found, |state| {
                        state
                            .iter()
                            .filter(|(k, _)| k.starts_with(prefix))
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect()
                    });
                }
                _ => {
                    let snapshot = engine.snapshot();
                    let found = all(&mut snapshot.reader(), ks);
                    world.check(since, &found, State::clone);
                    held.push((snapshot, found));
                    if held.len() > 4 {
                        let (snapshot, then) = held.remove(world.below(4));
                        let mut reader = snapshot.reader();
                        assert_eq!(all(&mut reader, ks), then);
                        let keys = [key(7), key(1), key(7), key(43)];
                        let found = reader.multi_get(ks, &keys).unwrap();
                        for (k, v) in keys.iter().zip(found.iter()) {
                            assert_eq!(*v, then.get(k).map(Vec::as_slice));
                        }
                    }
                }
            }
        }
        for (snapshot, then) in held {
            assert_eq!(all(&mut snapshot.reader(), ks), then);
        }
        drop(reader);
        *engine.core.during_pin.lock().unwrap() = None;
        assert!(steps.load(Ordering::Relaxed) > 300);
    }
}

/// A reader keeps its tables and pictures between calls while nothing is
/// frozen or published, and the engine does not keep them for it longer.
#[test]
fn a_reader_pins_again_only_after_a_freeze_or_publication() {
    let world = World::new(0);
    let (engine, ks) = (&world.engine, &world.ks);
    let steps = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&steps);
    ks.put(b"a", b"0").unwrap();
    *engine.core.during_pin.lock().unwrap() = Some(Arc::new(move || {
        counted.fetch_add(1, Ordering::Relaxed);
    }));
    let mut reader = engine.reader();
    let mut pinned_by = |value: &[u8]| {
        let before = steps.load(Ordering::Relaxed);
        assert_eq!(reader.get(ks, b"a").unwrap(), Some(value));
        steps.load(Ordering::Relaxed) - before
    };
    let first = pinned_by(b"0");
    for value in 1..20u8 {
        ks.put(b"a", &[value]).unwrap();
        assert!(pinned_by(&[value]) < first, "only a new cut");
    }
    let partition = ks.partition_of(b"a");
    let table = engine.core.read_partition_at(partition).active.latest();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    crate::test_support::wait_until(|| table.holders() == 1);
    ks.put(b"a", b"later").unwrap();
    assert_eq!(pinned_by(b"later"), first);
}

/// Writers and readers run freely over tables small enough to be frozen and
/// published all the time. Each writer overwrites its group of keys, spread
/// over the partitions, in one batch, then notes the batch in one more key.
#[test]
fn concurrent_reads_see_whole_batches_in_order_and_every_acknowledged_write() {
    const WRITERS: u64 = 3;
    const GROUP: usize = 12;
    const BATCHES: u64 = if cfg!(debug_assertions) {
        1_500
    } else {
        15_000
    };
    let options = Options {
        partitions: Some(4),
        background_threads: 2,
        memtable_size: 256 << 10,
        ..Options::default()
    };
    let core = Core::new(&options);
    let engine = Engine::start(core, &options, None, None).unwrap();
    let ks = engine
        .keyspace_with(
            "groups",
            crate::KeyspaceOptions::default().prefix_filter(crate::PrefixFilter::Prefix(2)),
        )
        .unwrap();
    let member = |writer: u64, i: usize| format!("{writer}/{i:02}").into_bytes();
    let acknowledged: [AtomicU64; WRITERS as usize] = Default::default();
    // The batch each writer's keys are of, checked to be one and the same,
    // and the batch it noted.
    let groups = |reader: &mut Reader<'_>| {
        let mut scan = reader.range(&ks, ..);
        (0..WRITERS)
            .map(|_| {
                let batch = |row: Option<(&[u8], &[u8])>| {
                    u64::from_be_bytes(row.unwrap().1[..8].try_into().unwrap())
                };
                let first = batch(scan.next().unwrap());
                for _ in 1..GROUP {
                    assert_eq!(batch(scan.next().unwrap()), first);
                }
                (first, batch(scan.next().unwrap()))
            })
            .collect::<Vec<_>>()
    };
    let write = |writer: u64, number: u64| {
        let mut value = number.to_be_bytes().to_vec();
        value.resize(8 + (number % 40) as usize, 0);
        let mut batch = WriteBatch::new();
        for i in 0..GROUP {
            batch.put(&ks, &member(writer, i), &value);
        }
        engine.write(&batch).unwrap();
        ks.put(&member(writer, GROUP), &value).unwrap();
        acknowledged[writer as usize].store(number, Ordering::Release);
    };
    (0..WRITERS).for_each(|writer| write(writer, 0));
    std::thread::scope(|scope| {
        let (write, groups, acknowledged) = (&write, &groups, &acknowledged);
        let (engine, ks, member) = (&engine, &ks, &member);
        for writer in 0..WRITERS {
            scope.spawn(move || (1..=BATCHES).for_each(|number| write(writer, number)));
        }
        for thread in 0..3u64 {
            scope.spawn(move || {
                let mut rng = Rng(thread + 1);
                let mut reader = engine.reader();
                let mut last = vec![(0, 0); WRITERS as usize];
                let mut held = engine.snapshot();
                let mut then = groups(&mut held.reader());
                loop {
                    let before: Vec<u64> = (acknowledged.iter())
                        .map(|number| number.load(Ordering::Acquire))
                        .collect();
                    let writer = rng.below(WRITERS as usize);
                    let key = member(writer as u64, rng.below(GROUP + 1));
                    let point = reader.get(ks, &key).unwrap().unwrap();
                    let point = u64::from_be_bytes(point[..8].try_into().unwrap());
                    assert!(point >= before[writer]);
                    let keys: Vec<_> = (0..GROUP).map(|i| member(writer as u64, i)).collect();
                    let values = reader.multi_get(ks, &keys).unwrap();
                    assert!(values.iter().all(|v| *v == values[0]));
                    drop(values);
                    if rng.below(4) == 0 {
                        let mut scan = reader.prefix(ks, &keys[0][..2]);
                        let mut group = None;
                        for expected in &keys {
                            let (k, v) = scan.next().unwrap().unwrap();
                            assert_eq!(k, expected);
                            let n = u64::from_be_bytes(v[..8].try_into().unwrap());
                            assert_eq!(*group.get_or_insert(n), n);
                            assert!(n >= point);
                        }
                    }
                    let now = if rng.below(4) == 0 {
                        assert_eq!(groups(&mut held.reader()), then);
                        held = engine.snapshot();
                        then = groups(&mut held.reader());
                        then.clone()
                    } else {
                        groups(&mut reader)
                    };
                    for (i, &(batch, noted)) in now.iter().enumerate() {
                        assert!(noted >= before[i] && noted >= last[i].1);
                        assert!(batch >= noted && batch <= noted + 1 && batch >= last[i].0);
                    }
                    assert!(now[writer].0 >= point);
                    last = now;
                    if before.iter().all(|&number| number == BATCHES) {
                        return;
                    }
                }
            });
        }
    });
}

#[test]
fn a_bulk_publication_cannot_overtake_an_active_put_in_a_read() {
    read_during_bulk_publication(false);
}

#[test]
fn a_bulk_publication_cannot_overtake_an_active_put_in_a_snapshot() {
    read_during_bulk_publication(true);
}

fn read_during_bulk_publication(snapshot: bool) {
    let engine = Engine::in_memory(Options {
        bulk_ingest_min: Some(1),
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("items").unwrap();
    let writer = engine.clone();
    let target = ks.clone();
    *engine.core.during_pin.lock().unwrap() = Some(Arc::new(move || {
        writer.core.during_pin.lock().unwrap().take();
        target.put(b"a", b"first").unwrap();
        let mut batch = WriteBatch::new();
        batch.put(&target, b"b", b"second");
        writer.write(&batch).unwrap();
    }));

    let found = if snapshot {
        all(&mut engine.snapshot().reader(), &ks)
    } else {
        all(&mut engine.reader(), &ks)
    };
    assert!(
        !found.contains_key(&b"b"[..]) || found.contains_key(&b"a"[..]),
        "snapshot={snapshot}, {found:?}"
    );
}

#[test]
fn bulk_loads_skip_tables_only_when_files_cover_every_write() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("items").unwrap();
    for key in [b"a", b"b", b"c"] {
        let mut batch = WriteBatch::new();
        batch.put(&ks, key, key);
        let seq = engine.ingest_sorted(&batch).unwrap();
        let snap = engine.snapshot();
        assert_eq!(snap.last_seq(), seq);
        assert_eq!(snap.reader().get(&ks, key).unwrap(), Some(key.as_slice()));
        assert_eq!(snap.view.tables.is_empty(), key != b"c");
        if key == b"b" {
            ks.put(b"other", b"active").unwrap();
        }
    }
    assert_eq!(
        engine.reader().get(&ks, b"other").unwrap(),
        Some(&b"active"[..])
    );
}

#[test]
fn a_snapshot_during_drop_releases_the_dropped_picture() {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let ks = engine.keyspace("items").unwrap();
    ks.put(b"k", b"v").unwrap();
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let core = &engine.core;
    let before = engine.snapshot();
    // Pause the drop between removing the name and removing the picture.
    let parts = core.write_all_partitions();
    let mut shared = core.write_shared();
    assert!(shared.remove_keyspace("items", &core.gates.dir_version));
    let after = std::thread::scope(|scope| {
        let reads = &core.resources.catalog_read_locks;
        let n = reads.load(Ordering::Relaxed);
        let taking = scope.spawn(|| engine.snapshot());
        crate::test_support::wait_until(|| reads.load(Ordering::Relaxed) > n);
        let retired = core.waves.remove(core, ks.id());
        drop(shared);
        drop(parts);
        drop(retired);
        taking.join().unwrap()
    });
    assert_eq!(before.reader().get(&ks, b"k").unwrap(), Some(&b"v"[..]));
    assert_eq!(
        after.reader().get(&ks, b"k").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert!(!after.view.pictures.contains_key(&ks.id()));
}
