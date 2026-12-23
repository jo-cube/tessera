//! Memtable updates, budget accounting and freezing.
//!
//! Expected results come from plain vectors and hash maps maintained by the
//! tests, never from the structure under test.

use std::collections::HashMap;

use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, Record, Value};
use crate::chunk::ChunkPool;
use crate::ledger::Account;
use crate::memtable::credit::STEP;
use crate::memtable::{
    ENTRY_OVERHEAD, FrozenMemtable, Key, MemoryUsage, Memtable, TableError, TableView, arena,
};

type Entry = (Vec<u8>, u64, Option<Vec<u8>>);

const ROOMY: usize = 1 << 24;
/// What a table is charged for an update of a key it holds, besides the
/// update's bytes.
const REPLACING: usize = arena::REPLACING;

fn table() -> Memtable {
    Memtable::new(ROOMY, None)
}

fn charge(key: &[u8], value: &[u8]) -> usize {
    key.len() + value.len() + ENTRY_OVERHEAD
}

fn owned(record: Record<'_>) -> Entry {
    let value = match record.value {
        Value::Bytes(bytes) => Some(bytes.to_vec()),
        Value::Tombstone => None,
    };
    (record.key.to_vec(), record.seq, value)
}

fn contents(table: &Memtable) -> Vec<Entry> {
    seen_from(&table.view(), &[], usize::MAX)
}

/// The first `count` entries of `view` at or above `start`.
fn seen_from(view: &TableView, start: &[u8], count: usize) -> Vec<Entry> {
    let mut out = Vec::new();
    view.find_from(Key::plain(start), |record| {
        out.push(owned(record));
        (out.len() == count).then_some(())
    });
    out
}

fn seen(view: &TableView, key: &[u8]) -> Option<(u64, Option<Vec<u8>>)> {
    view.read(Key::plain(key), |version| {
        let value = match version.value {
            Value::Bytes(bytes) => Some(bytes.to_vec()),
            Value::Tombstone => None,
        };
        (version.seq, value)
    })
}

fn frozen_contents(table: &FrozenMemtable) -> Vec<Entry> {
    table.iter().map(owned).collect()
}

fn put(key: &[u8], seq: u64, value: &[u8]) -> Entry {
    (key.to_vec(), seq, Some(value.to_vec()))
}

fn del(key: &[u8], seq: u64) -> Entry {
    (key.to_vec(), seq, None)
}

/// Everything a rejected update must leave untouched.
fn state(table: &Memtable) -> (Vec<Entry>, MemoryUsage, Option<u64>, usize) {
    (
        contents(table),
        table.memory(),
        table.last_seq(),
        table.len(),
    )
}

#[track_caller]
fn assert_rejected(table: &mut Memtable, expected: TableError, key: &[u8], seq: u64, value: &[u8]) {
    let before = state(table);
    assert_eq!(table.put(key, seq, value), Err(expected));
    assert_eq!(state(table), before);
}

// Updates.

// Sequence numbers.

#[test]
fn the_first_update_may_use_sequence_number_zero() {
    let mut table = table();
    table.put(b"a", 0, b"v").unwrap();
    assert_eq!(table.last_seq(), Some(0));
    let expected = TableError::SequenceNotIncreasing { seq: 0, last: 0 };
    assert_rejected(&mut table, expected, b"b", 0, b"v");
}

#[test]
fn the_largest_sequence_number_is_usable_and_ends_the_table() {
    let mut table = table();
    table.put(b"a", u64::MAX, b"v").unwrap();
    for seq in [u64::MAX, u64::MAX - 1, 0] {
        let expected = TableError::SequenceNotIncreasing {
            seq,
            last: u64::MAX,
        };
        assert_rejected(&mut table, expected, b"b", seq, b"v");
    }
    assert_eq!(table.last_seq(), Some(u64::MAX));
    assert_eq!(seen(&table.view(), b"a").unwrap().0, u64::MAX);
}

#[test]
fn a_table_after_the_largest_sequence_number_accepts_nothing() {
    let mut table = Memtable::new(ROOMY, Some(u64::MAX));
    let expected = TableError::SequenceNotIncreasing {
        seq: u64::MAX,
        last: u64::MAX,
    };
    assert_rejected(&mut table, expected, b"a", u64::MAX, b"v");
    assert!(table.is_empty());
}

#[test]
fn a_rejected_sequence_number_stays_unused_and_can_be_retried() {
    let key = b"k";
    let value = [1; 64];
    let mut table = Memtable::new(charge(key, &value) - 1, None);
    assert!(table.put(key, 9, &value).is_err());
    assert_eq!(table.last_seq(), None);
    table.put(key, 9, b"").unwrap();
    assert_eq!(table.last_seq(), Some(9));
}

// Limits.

#[test]
fn a_key_at_the_limit_is_accepted_and_one_byte_more_is_rejected() {
    let long = vec![b'k'; MAX_KEY_LEN + 1];
    let mut table = table();
    table.put(&long[..MAX_KEY_LEN], 1, b"v").unwrap();
    let expected = TableError::KeyTooLong {
        len: MAX_KEY_LEN + 1,
    };
    assert_rejected(&mut table, expected, &long, 2, b"v");
    let before = state(&table);
    assert_eq!(table.delete(&long, 2), Err(expected));
    assert_eq!(state(&table), before);
}

// Budget.

#[test]
fn an_entry_is_charged_its_key_value_and_overhead() {
    let mut table = table();
    table.put(b"key", 1, b"value").unwrap();
    table.delete(b"gone", 2).unwrap();
    assert_eq!(
        table.memory(),
        MemoryUsage {
            payload: 3 + 5 + 4,
            arena_bytes: 3 + 5 + 4,
            charged: 3 + 5 + 4 + 2 * ENTRY_OVERHEAD,
            budget: ROOMY
        }
    );
}

#[test]
fn a_record_that_exactly_fills_the_budget_is_admitted() {
    let mut table = Memtable::new(charge(b"k", b"value"), None);
    table.put(b"k", 1, b"value").unwrap();
    let memory = table.memory();
    assert_eq!(memory.charged, memory.budget);
}

#[test]
fn a_new_entry_may_use_exactly_the_remaining_budget() {
    let first = charge(b"a", b"v");
    let mut table = Memtable::new(first + charge(b"b", b"v"), None);
    table.put(b"a", 1, b"v").unwrap();
    table.put(b"b", 2, b"v").unwrap();
    assert_eq!(table.memory().charged, table.memory().budget);
}

#[test]
fn a_zero_budget_admits_nothing() {
    let mut table = Memtable::new(0, None);
    let expected = TableError::RecordExceedsBudget {
        charge: charge(b"", b""),
        budget: 0,
    };
    assert_rejected(&mut table, expected, b"", 1, b"");
}

#[test]
fn an_extreme_budget_does_not_overflow_the_accounting() {
    let mut table = Memtable::new(usize::MAX, None);
    table.put(b"k", 1, b"abc").unwrap();
    table.put(b"k", 2, b"abcdef").unwrap();
    assert_eq!(table.memory().charged, charge(b"k", b"abc") + 7 + REPLACING);
}

// Freezing.

fn sample() -> (Memtable, Vec<Entry>) {
    let mut table = table();
    table.put(b"b", 1, b"two").unwrap();
    table.delete(b"c", 2).unwrap();
    table.put(b"a", 3, b"one").unwrap();
    let expected = vec![put(b"a", 3, b"one"), put(b"b", 1, b"two"), del(b"c", 2)];
    (table, expected)
}

#[test]
fn freezing_preserves_contents_and_accounting() {
    let (table, expected) = sample();
    let memory = table.memory();
    let frozen = table.freeze();
    assert_eq!(frozen_contents(&frozen), expected);
    assert_eq!(frozen.memory(), memory);
    assert_eq!(frozen.last_seq(), Some(3));
    assert_eq!(frozen.len(), 3);
    assert!(!frozen.is_empty());
    let view = frozen.view();
    assert_eq!(seen(&view, b"a"), Some((3, Some(b"one".to_vec()))));
    assert_eq!(seen(&view, b"c"), Some((2, None)));
    assert_eq!(seen(&view, b"d"), None);
}

/// A table built from key-sorted records in any sequence order holds what
/// writes of them would, with the same charge in the table and the ledger,
/// and every leaf full but the last.
#[test]
fn a_frozen_table_built_from_sorted_records_equals_one_written_record_by_record() {
    for count in [0u32, 1, 32, 33, 40_000] {
        let keys: Vec<_> = (0..count).map(|i| (i * 3).to_be_bytes()).collect();
        let seq = |i: u32| u64::from((i * 7919) % (count + 1)) + 10;
        let records: Vec<_> = (0..count)
            .map(|i| Record {
                key: &keys[i as usize],
                seq: seq(i),
                value: if i % 5 == 0 {
                    Value::Tombstone
                } else {
                    Value::Bytes(&keys[i as usize][2..])
                },
            })
            .collect();
        let mut written = table();
        let mut by_seq = records.clone();
        by_seq.sort_by_key(|record| record.seq);
        for record in &by_seq {
            written
                .write(Key::plain(record.key), record.seq, record.value)
                .unwrap();
        }
        let written = written.freeze();
        let pool = ChunkPool::new(0);
        let built = FrozenMemtable::from_sorted(records.iter().copied(), &pool, 0);
        assert_eq!(frozen_contents(&built), frozen_contents(&written));
        assert_eq!(built.last_seq(), written.last_seq());
        let (memory, expected) = (built.memory(), written.memory());
        assert_eq!(
            (memory.payload, memory.arena_bytes, memory.charged),
            (expected.payload, expected.arena_bytes, expected.charged)
        );
        assert_eq!(pool.ledger().held(Account::Memtables), memory.charged);
        for record in &records {
            assert_eq!(seen(&built.view(), record.key).unwrap().0, record.seq);
        }
        let sizes = built.table.tree.0.leaf_sizes();
        let (last, full) = sizes.split_last().unwrap();
        assert!(full.iter().all(|&size| size == 32), "{count}");
        assert!(*last <= 32 && (*last > 0 || count == 0));
    }
}

#[test]
fn a_frozen_table_can_be_shared_between_threads_by_type() {
    fn shareable<T: Send + Sync>() {}
    shareable::<FrozenMemtable>();
}

#[test]
fn an_empty_table_passes_its_starting_bound_to_a_successor() {
    let frozen = Memtable::new(ROOMY, Some(40)).freeze();
    assert!(frozen.is_empty());
    assert_eq!(frozen.last_seq(), Some(40));
}

// Reference model.

use crate::test_support::{Rng, edge_keys, near};

type Model = HashMap<Vec<u8>, (u64, Option<Vec<u8>>)>;

/// Keys from the shared edge generator: the empty key, runs of `0xff`, long
/// shared prefixes and binary keys, enough for leaves to split; in one seed
/// in eight, also a key at the limit.
fn key_pool(rng: &mut Rng) -> Vec<Vec<u8>> {
    let max_len = [12, 96, 96, 600][rng.below(4)];
    let mut keys = edge_keys(rng, 60, max_len);
    if rng.below(8) == 0 {
        keys.push(vec![0xff; MAX_KEY_LEN]);
    }
    keys
}

fn entry_charge(key: &[u8], value: Option<&[u8]>) -> usize {
    key.len() + value.map_or(0, <[u8]>::len) + ENTRY_OVERHEAD
}

fn total_charge(model: &Model) -> usize {
    model
        .iter()
        .map(|(key, (_, value))| entry_charge(key, value.as_deref()))
        .sum()
}

/// What the rules say an update should do, from the model alone: limits
/// first, then sequence order, then whether the record could fit an empty
/// table, then whether its appended bytes and any new entry fit what is left.
fn expected_outcome(
    model: &Model,
    key: &[u8],
    seq: u64,
    value: Option<&[u8]>,
    last: Option<u64>,
    budget: usize,
    arena_bytes: usize,
) -> Result<(), TableError> {
    if key.len() > MAX_KEY_LEN {
        return Err(TableError::KeyTooLong { len: key.len() });
    }
    if let Some(value) = value.filter(|value| value.len() > MAX_VALUE_LEN) {
        return Err(TableError::ValueTooLong { len: value.len() });
    }
    if let Some(last) = last.filter(|&last| seq <= last) {
        return Err(TableError::SequenceNotIncreasing { seq, last });
    }
    let entry = entry_charge(key, value);
    if entry > budget {
        return Err(TableError::RecordExceedsBudget {
            charge: entry,
            budget,
        });
    }
    let new = !model.contains_key(key);
    let overhead = if new { ENTRY_OVERHEAD } else { REPLACING };
    let needed = key.len() + value.map_or(0, <[u8]>::len) + overhead;
    let available = budget - (arena_bytes + model.len() * ENTRY_OVERHEAD);
    if needed > available {
        return Err(TableError::BudgetExceeded { needed, available });
    }
    Ok(())
}

fn kind(error: TableError) -> &'static str {
    match error {
        TableError::KeyTooLong { .. } => "key",
        TableError::ValueTooLong { .. } => "value",
        TableError::SequenceNotIncreasing { .. } => "sequence",
        TableError::RecordExceedsBudget { .. } => "record",
        TableError::BudgetExceeded { .. } => "budget",
    }
}

fn sorted_entries(model: &Model) -> Vec<Entry> {
    let mut entries: Vec<Entry> = model
        .iter()
        .map(|(key, (seq, value))| (key.clone(), *seq, value.clone()))
        .collect();
    entries.sort();
    entries
}

/// The table holds exactly the model: by iteration, lookup of every pool
/// key, and seeks near them; and charges exactly its arena bytes and entries.
fn assert_table_matches(
    table: &Memtable,
    model: &Model,
    pool: &[Vec<u8>],
    arena_bytes: usize,
    rng: &mut Rng,
) {
    let sorted = sorted_entries(model);
    assert_eq!(contents(table), sorted);
    for _ in 0..2 {
        let probe = near(rng, pool);
        let found = seen_from(&table.latest(), &probe, 4);
        let at = sorted.partition_point(|entry| entry.0 < probe);
        let want = &sorted[at..(at + 4).min(sorted.len())];
        assert_eq!(found, want, "seek {probe:02x?}");
    }
    for key in pool {
        let found = seen(&table.latest(), key);
        assert_eq!(found.as_ref(), model.get(key));
    }
    let memory = table.memory();
    assert_eq!(memory.arena_bytes, arena_bytes);
    assert_eq!(memory.charged, arena_bytes + model.len() * ENTRY_OVERHEAD);
    assert_eq!(
        memory.payload,
        total_charge(model) - model.len() * ENTRY_OVERHEAD
    );
    assert!(memory.charged <= memory.budget);
}

/// Several generations of updates over edge keys, each frozen, checked after
/// every operation against a map maintained only by this test: lookups, scans
/// and seeks of the table and the frozen table, and the charge, with every
/// refusal reached.
fn updates_across_tables(base: u64, seeds: u64) {
    const GENERATIONS: usize = 4;
    const OPERATIONS: usize = 250;

    let long_key = vec![b'x'; MAX_KEY_LEN + 1];
    let huge = vec![0u8; MAX_VALUE_LEN + 1];
    let mut rejected = HashMap::new();
    let mut accepted = 0;

    for seed in (0..seeds).map(|i| base.wrapping_add(i)) {
        let mut rng = Rng(seed);
        let pool = key_pool(&mut rng);
        let mut last = None;
        let mut next_seq = 0u64;

        for _ in 0..GENERATIONS {
            let budget = [600, 2_000, 8_000, 40_000, 200_000][rng.below(5)];
            let mut table = Memtable::new(budget, last);
            let mut model = Model::new();
            let mut arena_bytes = 0;

            for _ in 0..OPERATIONS {
                let roll = rng.below(100);
                let key: &[u8] = if roll == 0 {
                    &long_key
                } else {
                    &pool[rng.below(pool.len())]
                };
                let value_bytes: Vec<u8>;
                let value: Option<&[u8]> = if rng.below(4) == 0 {
                    None
                } else if roll == 1 {
                    Some(&huge)
                } else {
                    let len = if rng.below(10) == 0 {
                        rng.below(1500)
                    } else {
                        rng.below(32)
                    };
                    value_bytes = (0..len).map(|_| rng.next() as u8).collect();
                    Some(&value_bytes)
                };
                let seq = match last {
                    Some(last) if roll < 12 => last.saturating_sub(rng.below(3) as u64),
                    _ => {
                        next_seq += 1 + rng.below(3) as u64;
                        next_seq
                    }
                };

                let want = expected_outcome(&model, key, seq, value, last, budget, arena_bytes);
                let got = match value {
                    Some(value) => table.put(key, seq, value),
                    None => table.delete(key, seq),
                };
                assert_eq!(got, want, "seed {seed}");

                match want {
                    Ok(()) => {
                        accepted += 1;
                        arena_bytes += key.len() + value.map_or(0, <[u8]>::len);
                        arena_bytes += usize::from(model.contains_key(key)) * REPLACING;
                        model.insert(key.to_vec(), (seq, value.map(<[u8]>::to_vec)));
                        last = Some(seq);
                    }
                    Err(error) => *rejected.entry(kind(error)).or_insert(0) += 1,
                }
                assert_eq!(table.last_seq(), last);
                assert_table_matches(&table, &model, &pool, arena_bytes, &mut rng);
            }

            let frozen = table.freeze();
            let sorted = sorted_entries(&model);
            assert_eq!(frozen_contents(&frozen), sorted);
            for _ in 0..8 {
                let probe = near(&mut rng, &pool);
                let at = sorted.partition_point(|entry| entry.0 < probe);
                assert_eq!(entries_from(&frozen, &probe), sorted[at..], "seed {seed}");
            }
        }
    }

    // The sequence must have exercised every outcome to mean anything.
    assert!(accepted > 200 * seeds, "{accepted}");
    for reason in ["key", "value", "sequence", "record", "budget"] {
        assert!(rejected.get(reason).copied().unwrap_or(0) > 0, "{reason}");
    }
}

#[test]
fn a_table_keeps_the_newest_update_per_key_in_order() {
    updates_across_tables(0, 24);
}

#[test]
#[ignore = "long memtable model campaign"]
fn long_a_table_keeps_the_newest_update_per_key_in_order() {
    updates_across_tables(crate::test_support::campaign_seed(0), 400);
}

fn entries_from(table: &FrozenMemtable, start: &[u8]) -> Vec<Entry> {
    table.iter_from(start).map(owned).collect()
}

/// Snapshots of a table under random writes, across enough keys for the tree
/// to split several levels deep. Each snapshot must keep exactly the model it
/// was taken with, whatever is written, rejected or dropped after it, and
/// none of them changes what the table is charged.
#[test]
fn snapshots_keep_their_state_through_random_writes() {
    const SEEDS: u64 = 12;
    const OPERATIONS: usize = 6_000;

    let (mut taken, mut refused) = (0, 0);
    for seed in 0..SEEDS {
        let mut rng = Rng(seed);
        let pool = edge_keys(&mut rng, 3_000, 96);
        let budget = [1 << 24, 400_000][seed as usize % 2];
        let mut table = Memtable::new(budget, None);
        let mut model = Model::new();
        let mut arena_bytes = 0;
        let mut held: Vec<(TableView, Vec<Entry>)> = Vec::new();
        let mut seq = 0;

        for op in 0..OPERATIONS {
            match rng.below(100) {
                0..=1 if held.len() < 8 => {
                    held.push((table.view(), sorted_entries(&model)));
                    taken += 1;
                }
                2..=3 if !held.is_empty() => {
                    let (snapshot, then) = held.swap_remove(rng.below(held.len()));
                    let found = seen_from(&snapshot, &[], usize::MAX);
                    assert_eq!(found, then, "seed {seed}");
                }
                _ => {
                    let key = &pool[rng.below(pool.len())];
                    let value: Option<Vec<u8>> = (rng.below(5) != 0)
                        .then(|| (0..rng.below(60)).map(|_| rng.next() as u8).collect());
                    seq += 1;
                    // Contents are compared with the model at checkpoints.
                    let before = (table.memory(), table.len(), table.last_seq());
                    let result = match &value {
                        Some(value) => table.put(key, seq, value),
                        None => table.delete(key, seq),
                    };
                    match result {
                        Ok(()) => {
                            arena_bytes += key.len() + value.as_ref().map_or(0, Vec::len);
                            arena_bytes += usize::from(model.contains_key(key)) * REPLACING;
                            model.insert(key.clone(), (seq, value));
                        }
                        Err(TableError::BudgetExceeded { .. }) => {
                            let after = (table.memory(), table.len(), table.last_seq());
                            assert_eq!(after, before, "seed {seed}");
                            refused += 1;
                        }
                        Err(error) => panic!("seed {seed}: {error}"),
                    }
                }
            }
            let memory = table.memory();
            assert!(memory.charged <= memory.budget, "seed {seed}");
            assert_eq!(memory.arena_bytes, arena_bytes);
            assert_eq!(memory.charged, arena_bytes + model.len() * ENTRY_OVERHEAD);
            if op % 250 == 0 {
                assert_eq!(contents(&table), sorted_entries(&model), "seed {seed}");
                for (snapshot, then) in &held {
                    assert_eq!(&seen_from(snapshot, &[], usize::MAX), then, "seed {seed}");
                    let start = &pool[rng.below(pool.len())];
                    let from: Vec<Entry> = then.iter().filter(|e| e.0 >= *start).cloned().collect();
                    assert_eq!(seen_from(snapshot, start, usize::MAX), from, "seed {seed}");
                    let probe = &pool[rng.below(pool.len())];
                    let found = seen(snapshot, probe).map(|(seq, _)| seq);
                    let wanted = then.iter().find(|e| &e.0 == probe).map(|e| e.1);
                    assert_eq!(found, wanted, "seed {seed}");
                }
            }
        }
        let final_entries = sorted_entries(&model);
        for (snapshot, then) in &held {
            assert_eq!(&seen_from(snapshot, &[], usize::MAX), then, "seed {seed}");
        }
        let frozen = table.freeze();
        assert_eq!(frozen_contents(&frozen), final_entries);
        // The snapshots outlive their table.
        drop(frozen);
        for (snapshot, then) in &held {
            assert_eq!(&seen_from(snapshot, &[], usize::MAX), then, "seed {seed}");
        }
    }
    assert!(taken > 200, "{taken}");
    assert!(refused > 0, "{refused}");
}

/// Views add nothing to what their table is charged; a table that its owner
/// let go of is charged whole, as retained, until its last view is dropped.
#[test]
fn views_keep_their_table_charged_until_the_last_is_dropped() {
    let pool = ChunkPool::new(0);
    let ledger = pool.ledger();
    let mut table = Memtable::in_pool(ROOMY, None, &pool);
    table.put(b"key", 1, &[1; 4096]).unwrap();
    let first = table.view();
    table.put(b"key", 2, &[2; 4096]).unwrap();
    let second = table.view();
    let charged = charge(b"key", &[0; 4096]) + 3 + 4096 + REPLACING;
    assert_eq!(table.memory().charged, charged);
    assert_eq!(
        ledger.held(Account::Memtables),
        charged.div_ceil(STEP) * STEP
    );
    let owner = table.freeze();
    assert_eq!(ledger.held(Account::Memtables), charged);
    let credit = owner.retained_credit();
    drop(owner);
    for (view, seq) in [(second, 2), (first, 1)] {
        assert_eq!(ledger.held(Account::Retained), charged);
        assert_eq!(credit.bytes(), charged);
        assert_eq!(seen(&view, b"key").unwrap().0, seq);
    }
    assert_eq!(ledger.held(Account::Retained), 0);
    assert!(!credit.is_alive());
}

#[test]
fn a_short_key_moves_right_while_a_reader_is_searching_its_old_leaf() {
    use std::sync::mpsc;

    let mut table = table();
    let n = 2 * super::tree::NODE_CAPACITY as u8;
    for i in 1..n {
        table.put(&[1, 2, 3, i], u64::from(i), b"").unwrap();
    }
    table.put(b"z", u64::from(n), b"found").unwrap();
    let view = table.view();
    let (routed, here) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            super::tree::AFTER_ROUTE.set(Some(Box::new(move || {
                routed.send(()).unwrap();
                go.recv().unwrap();
            })));
            seen(&view, b"z")
        });
        here.recv().unwrap();
        // Both ends of the old leaf now share three bytes. The reader
        // still has its address and a one-byte search key.
        table.put(&[1, 2, 3, n], u64::from(n) + 1, b"").unwrap();
        resume.send(()).unwrap();
        assert_eq!(
            reader.join().unwrap(),
            Some((u64::from(n), Some(b"found".to_vec())))
        );
    });
}

/// One thread writes while others read without any lock between them. A
/// reader that limits itself to what it knows was written finds exactly that:
/// the newest version of each key up to its bound, in order, whatever the
/// tree does meanwhile.
#[test]
fn readers_beside_the_writer_see_exactly_what_their_bound_admits() {
    use std::sync::atomic::{AtomicU64, Ordering};

    const KEYS: u64 = 3_000;
    const WRITES: u64 = if cfg!(debug_assertions) {
        60_000
    } else {
        400_000
    };
    // Write `seq` goes to this key and is its seq / KEYS'th version.
    let place = |seq: u64| (seq * 1_237) % KEYS;
    let key = |place: u64| [&b"shared prefix "[..], &(place * 7).to_be_bytes()].concat();
    let value = |seq: u64| vec![seq as u8; (seq % 90) as usize];
    let mut first = vec![0; KEYS as usize];
    for seq in 0..KEYS {
        first[place(seq) as usize] = seq;
    }
    let first = &first;
    // The newest write to `place` up to `bound`.
    let newest = |place: u64, bound: u64| {
        let first = first[place as usize];
        (bound >= first).then(|| first + (bound - first) / KEYS * KEYS)
    };
    let mut table = Memtable::new(1 << 28, None);
    table.put(&key(0), 0, &value(0)).unwrap();
    let written = AtomicU64::new(0);
    let latest = table.latest();
    let reads = std::thread::scope(|scope| {
        let readers: Vec<_> = (0..3u64)
            .map(|reader| {
                let (mut view, written) = (latest.clone(), &written);
                scope.spawn(move || {
                    let mut rng = Rng(reader + 1);
                    let mut reads = 0;
                    let mut cursor = super::Cursor::default();
                    loop {
                        let bound = written.load(Ordering::Acquire);
                        view.set_bound(bound);
                        for _ in 0..8 {
                            let at = rng.next() % KEYS;
                            let found = seen(&view, &key(at));
                            let want = newest(at, bound).map(|seq| (seq, Some(value(seq))));
                            assert_eq!(found, want, "place {at} bound {bound}");
                        }
                        let start = rng.next() % KEYS;
                        let mut want = (start..KEYS)
                            .filter_map(|at| Some((key(at), newest(at, bound)?)))
                            .take(200);
                        let from = key(start);
                        view.seek(Key::plain(&from), &mut cursor);
                        for (key, seq) in &mut want {
                            assert!(view.advance(&mut cursor), "bound {bound}");
                            let record = view.record(&cursor).unwrap();
                            assert_eq!((record.key, record.seq), (&key[..], seq));
                            assert_eq!(record.value, Value::Bytes(&value(seq)));
                        }
                        reads += 1;
                        if bound == WRITES {
                            return reads;
                        }
                    }
                })
            })
            .collect();
        for seq in 1..=WRITES {
            table.put(&key(place(seq)), seq, &value(seq)).unwrap();
            written.store(seq, Ordering::Release);
        }
        let reads: Vec<u64> = readers.into_iter().map(|r| r.join().unwrap()).collect();
        reads
    });
    assert!(reads.iter().all(|&reads| reads > 0), "{reads:?}");
}

#[test]
fn arena_overwrites_deletes_and_large_records_survive_the_last_owning_snapshot() {
    use crate::chunk::{CHUNK_BYTES, ChunkPool};
    let pool = ChunkPool::new(3 * CHUNK_BYTES);
    let mut table = Memtable::in_pool(8 * CHUNK_BYTES, None, &pool);
    let large = vec![9; CHUNK_BYTES + 13];
    table.put(b"large", 1, &large).unwrap();
    table.put(b"small", 2, b"old").unwrap();
    let snapshot = table.view();
    table.put(b"small", 3, b"new").unwrap();
    table.delete(b"large", 4).unwrap();
    let used = 5 + large.len() + 8 + 8 + 5 + 2 * REPLACING;
    let memory = table.memory();
    assert_eq!(memory.arena_bytes, used);
    assert_eq!(memory.charged, used + 2 * ENTRY_OVERHEAD);
    assert_eq!(memory.payload, 5 + 8);
    assert_eq!(pool.stats().1, CHUNK_BYTES);
    assert_eq!(seen(&table.view(), b"large"), Some((4, None)));
    let frozen = table.freeze();
    drop(frozen);
    assert_eq!(pool.stats().1, CHUNK_BYTES);
    assert_eq!(seen(&snapshot, b"large"), Some((1, Some(large))));
    assert_eq!(seen(&snapshot, b"small"), Some((2, Some(b"old".to_vec()))));
    drop(snapshot);
    assert_eq!(pool.stats().1, 0);
    assert_eq!(pool.stats().0, CHUNK_BYTES);
}

/// Prefixed keys order, search and seek as their concatenation, including
/// prefixes and keys of different lengths that share leading bytes.
#[test]
fn prefixed_keys_behave_as_their_concatenation() {
    let prefixes: [&[u8]; 4] = [b"\x01", b"\x7f", b"\x80\x01", b"\x81\x01"];
    let keys: [&[u8]; 5] = [b"", b"\x00", b"\x01", b"\x80", b"\x80\x01\xff"];
    let mut table = Memtable::new(ROOMY, None);
    let mut model = std::collections::BTreeMap::new();
    let mut seq = 0u64;
    for (i, prefix) in prefixes.iter().enumerate() {
        for key in keys.iter().skip(i % 2) {
            seq += 1;
            let value = seq.to_le_bytes();
            table
                .write(Key { prefix, key }, seq, Value::Bytes(&value))
                .unwrap();
            model.insert([*prefix, *key].concat(), value.to_vec());
        }
    }
    let table = table.freeze();
    let stored: Vec<Vec<u8>> = table.iter().map(|record| record.key.to_vec()).collect();
    assert_eq!(stored, model.keys().cloned().collect::<Vec<_>>());
    for prefix in prefixes {
        for key in keys {
            let whole = [prefix, key].concat();
            let found = table
                .view()
                .read(Key { prefix, key }, |version| match version.value {
                    Value::Bytes(bytes) => bytes.to_vec(),
                    Value::Tombstone => unreachable!(),
                });
            assert_eq!(found.as_ref(), model.get(&whole));
            let from: Vec<Vec<u8>> = table
                .iter_from_in(Key { prefix, key })
                .map(|record| record.key.to_vec())
                .collect();
            let expected: Vec<Vec<u8>> = model.range(whole..).map(|(key, _)| key.clone()).collect();
            assert_eq!(from, expected);
        }
    }
}

#[test]
fn ordered_streams_and_snapshots_match_a_sorted_map_across_splits() {
    use std::collections::BTreeMap;

    // The first two streams fill and split multiple levels from opposite
    // ends. The third comes back into full leaves behind the right edge.
    for stream in 0..3 {
        let mut map = BTreeMap::new();
        let mut table = table();
        let mut views = Vec::new();
        for step in 0..4096u32 {
            let id = match stream {
                0 => step,
                1 => 4095 - step,
                _ if step < 2048 => 2 * step,
                _ => 2 * (step - 2048) + 1,
            };
            let mut bytes = vec![0x82; 128];
            bytes.extend_from_slice(&(id / 128).to_be_bytes());
            // Many unequal keys tie even after skipping the fence prefix.
            if stream == 2 {
                // The next byte runs backwards. Skipping one byte too
                // many at a split would reverse the order.
                let byte = (id % 128) as u8;
                bytes.extend_from_slice(&[byte, !byte]);
            }
            bytes.extend_from_slice(&[0; 12]);
            bytes.extend_from_slice(&id.to_be_bytes());
            if id % 2 == 0 {
                bytes.push(0);
            }
            let seq = u64::from(step);
            let (prefix, key) = bytes.split_at((id % 6) as usize);
            let value = if id % 7 == 0 {
                Value::Tombstone
            } else {
                Value::Bytes(key)
            };
            table.write(Key { prefix, key }, seq, value).unwrap();
            let entry = owned(Record {
                key: &bytes,
                seq,
                value,
            });
            map.insert(bytes, entry);
            if matches!(step, 31 | 1023 | 2047 | 4095) {
                views.push((table.view(), map.clone()));
            }
        }

        // Shrink the common prefix at both extremes, overwrite, and add
        // prefix/extension pairs with identical zero-padded heads.
        for (i, key) in [b"".as_slice(), &[0], &[0, 0], &[0xff], &[0], &[0x82; 128]]
            .into_iter()
            .enumerate()
        {
            let seq = 4096 + i as u64;
            table.delete(key, seq).unwrap();
            map.insert(key.to_vec(), (key.to_vec(), seq, None));
        }
        views.push((table.view(), map.clone()));
        let written = map;
        for (view, model) in views {
            assert_eq!(
                seen_from(&view, &[], usize::MAX),
                model.values().cloned().collect::<Vec<_>>()
            );
            for (bytes, (_, seq, _)) in &model {
                assert_eq!(seen(&view, bytes).unwrap().0, *seq);
                let mut start = bytes.clone();
                start.push(0);
                let (prefix, key) = start.split_at(start.len().min(5));
                let mut got = Vec::new();
                view.find_from(Key { prefix, key }, |record| {
                    got.push(owned(record));
                    (got.len() == 3).then_some(())
                });
                let want = model
                    .range(start..)
                    .take(3)
                    .map(|(_, entry)| entry.clone())
                    .collect::<Vec<_>>();
                assert_eq!(got, want);
            }
        }
        for cut in table.freeze().split_keys(64) {
            assert!(written.contains_key(cut));
        }
    }
}
