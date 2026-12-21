//! `memory_limit` as documented in the guide's "Memory and admission":
//! [`memory_model_keeps_the_bound_after_every_step`] writes, deletes,
//! ingests, reads, snapshots and checkpoints under a small limit and checks
//! after every step that the charge stays within the limit plus the
//! documented overshoots, that a refused write fails with `MemoryLimit`,
//! changes nothing and takes no sequence, that reads, snapshots and
//! checkpoints never wait, and that the contents equal the model's.
//!
//! One worked example names each rule:
//! - concurrent writers stay within the writer ceiling by a credit step per
//!   partition: `resources::admitted_charge_respects_ceiling_reserve_and_credit_step_bound`;
//! - below the ceiling writers never wait: `resources::writer_below_ceiling_never_waits_on_memory`;
//! - at the ceiling a writer waits for relief and resumes, and is refused
//!   only when nothing is left to free, one relief answering every waiting
//!   writer: `resources::a_writer_at_the_limit_waits_for_stale_versions_and_resumes`,
//!   `resources::a_full_writer_with_only_a_small_table_to_flush_is_refused`,
//!   `resources::one_relief_answers_every_writer_waiting_at_the_ceiling`;
//! - the delete reserve takes deletes of held data only:
//!   [`the_delete_reserve_takes_deletes_of_held_data_only`];
//! - reads, snapshots and checkpoints finish beside writers at the limit:
//!   `resources::writers_readers_snapshots_and_checkpoints_finish_at_the_limit`;
//! - caches admit below the ceiling and are shed first, in proportion:
//!   `record_cache_tests::readers_cache_no_record_at_the_memory_limit`,
//!   `block_cache_tests::shedding_takes_from_both_caches_in_proportion`;
//! - `Stats` report each charged component: `resources::memtable_ledger_follows_writes_freeze_views_and_final_drop`,
//!   `tests/ledger.rs` against live allocations, `api::stats_cover_each_live_keyspace`.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::Arc;

use crate::chunk::CHUNK_BYTES;
use crate::engine::options::MIN_MEMORY_LIMIT;
use crate::engine::{Compression, Engine, ErrorKind, Keyspace, Options, UpdateError, WriteBatch};
use crate::ledger::{Account, Ledger};
use crate::memtable::{ENTRY_OVERHEAD, credit::STEP};
use crate::test_support::{Rng, Scratch, campaign_seed, edge_keys};

/// A value version, told apart from equal bytes by its allocation: random
/// bytes, so that no codec stores them in fewer.
type Version = Rc<Vec<u8>>;
/// Each keyspace's latest versions, by key.
type Contents = BTreeMap<&'static str, BTreeMap<Vec<u8>, Version>>;
/// A held snapshot, and the keyspaces it sees with their versions.
type View = (crate::Snapshot, Vec<(Keyspace, BTreeMap<Vec<u8>, Version>)>);

const NAMES: [&str; 3] = ["a", "b", "c"];

/// Keys of every shape, and values of every size: tiny, block-sized, over
/// the raw block cap, and up to a sixth of a memtable.
struct Generator {
    rng: Rng,
    keys: Vec<Vec<u8>>,
    memtable_size: usize,
    raw_cap: usize,
}

impl Generator {
    fn key(&mut self) -> Vec<u8> {
        self.keys[self.rng.below(self.keys.len())].clone()
    }

    fn value(&mut self) -> Version {
        let len = match self.rng.below(100) {
            0..30 => self.rng.below(32),
            30..75 => 256 + self.rng.below(4 << 10),
            75..95 => (4 << 10) + self.rng.below(self.raw_cap),
            95..99 => self.raw_cap + 1 + self.rng.below(3 * self.raw_cap),
            _ => self.memtable_size / 8 + self.rng.below(self.memtable_size / 24),
        };
        let mut bytes = Vec::with_capacity(len + 8);
        while bytes.len() < len {
            bytes.extend_from_slice(&self.rng.next().to_le_bytes());
        }
        bytes.truncate(len);
        Rc::new(bytes)
    }
}

/// The documented bound, computed from the terms of "Memory and admission":
/// `L` plus, per partition, one credit step or one larger record, and one
/// 1 MiB chunk per partition and per build when the free reserve is empty.
/// Build charge above the background share `B` is checked apart, against
/// the build terms.
struct Bound {
    limit: usize,
    background_share: usize,
    writer_ceiling: usize,
    partitions: usize,
    builders: usize,
    memtable_size: usize,
    raw_cap: usize,
}

impl Bound {
    fn new(engine: &Engine, options: &Options) -> Self {
        let ledger = engine.core.chunks.ledger();
        let (writer_ceiling, _) = ledger.writer_limits();
        Self {
            limit: options.memory_limit.unwrap(),
            background_share: ledger.workspace_bound(),
            writer_ceiling,
            partitions: engine.core.partitions.len(),
            builders: options.background_threads,
            memtable_size: options.memtable_size,
            raw_cap: crate::run::raw_block_cap(options.block_size),
        }
    }

    /// Charge outside builds' excess over `B`: what writers, caches,
    /// snapshots, readers and the pool may hold, given the largest record
    /// written so far.
    fn within_shares(&self, largest_record: usize) -> usize {
        self.limit
            + self.partitions * STEP.max(largest_record)
            + (self.partitions + self.builders + 1) * CHUNK_BYTES
    }

    /// Build charge above `B`: a flush's output up to its cohort, a
    /// compaction's up to its sources (at most `L / 8`) and what they
    /// overlap (at most what is stored), three blocks of a record over the
    /// raw cap, a build started alone (about 1 MiB plus the largest block
    /// per input run, at most every run, and 4 MiB of codec contexts here)
    /// and, where `B` cannot hold it, a dictionary training attempt started
    /// alone: about 16 MiB (17 MiB here, with headroom) and one block.
    fn builds_over_share(&self, stored: usize, runs: usize, largest_record: usize) -> usize {
        let block = self.raw_cap.max(largest_record);
        let oversized = if largest_record > self.raw_cap {
            3 * largest_record
        } else {
            0
        };
        let alone = runs * (CHUNK_BYTES + block) + (4 << 20);
        let training = ((17 << 20) + block).saturating_sub(self.background_share);
        self.memtable_size + self.limit / 8 + stored + oversized + alone + training
    }
}

/// Every distinct version the engine must keep: the latest contents and
/// each held snapshot's view.
fn held_value_bytes(latest: &Contents, views: &[View]) -> usize {
    let mut seen = BTreeSet::new();
    let mut bytes = 0;
    let viewed = views
        .iter()
        .flat_map(|(_, seen)| seen.iter().map(|(_, records)| records));
    for records in latest.values().chain(viewed) {
        for version in records.values() {
            if seen.insert(Rc::as_ptr(version)) {
                bytes += version.len();
            }
        }
    }
    bytes
}

fn options(limit: usize) -> Options {
    Options {
        memory_limit: Some(limit),
        memtable_size: 2 << 20,
        block_size: 256,
        background_threads: 2,
        record_cache_size: 256 << 10,
        block_cache_size: 256 << 10,
        partitions: Some(2),
        target_run_len: 512 << 10,
        bulk_ingest_min: Some(48 << 10),
        ..Options::default()
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Put,
    Delete,
    Batch,
    DeleteBatch,
    Ingest,
    Snapshot,
    Release,
    Read,
    Scan,
    Checkpoint,
    Settle,
    Drop,
}

/// What a write step tried: its changes, applied to the model only if the
/// engine accepted it.
type Changes = Vec<(&'static str, Vec<u8>, Option<Version>)>;

struct Model {
    engine: Engine,
    bound: Bound,
    generator: Generator,
    latest: Contents,
    handles: BTreeMap<&'static str, Keyspace>,
    views: Vec<View>,
    largest_record: usize,
    /// Runs published when the last step ended.
    runs: usize,
    /// Puts are favoured until a put is refused, then deletes until the
    /// engine holds half as many records.
    filling: bool,
    reached: Reached,
}

/// What a run of the model reached, and how close it came to each bound.
#[derive(Debug, Default)]
struct Reached {
    accepted: usize,
    refused_puts: usize,
    refused_deletes: usize,
    /// Deletes accepted with the charge at or over the writer ceiling.
    reserve_deletes: usize,
    ingested: usize,
    checkpoints: usize,
    /// The highest peak within shares, in thousandths of its bound.
    peak_permille: usize,
    /// The least charge for values, in thousandths of the value bytes held.
    holding_permille: usize,
}

impl Model {
    fn ledger(&self) -> &Arc<Ledger> {
        self.engine.core.chunks.ledger()
    }

    fn handle(&mut self, name: &'static str) -> Keyspace {
        self.latest.entry(name).or_default();
        let engine = &self.engine;
        self.handles
            .entry(name)
            .or_insert_with(|| engine.keyspace(name).unwrap())
            .clone()
    }

    fn records(&self) -> usize {
        self.latest.values().map(BTreeMap::len).sum()
    }

    fn record_charge(&mut self, key: &[u8], value: &[u8]) {
        let charge = key.len() + value.len() + ENTRY_OVERHEAD + 5;
        self.largest_record = self.largest_record.max(charge);
    }

    /// (b): a refused write fails with `MemoryLimit` from at least the
    /// writer ceiling, leaves the model as it was and takes no sequence; an
    /// accepted one takes at least one. Either way the keys it names read
    /// as the model has them (d).
    fn write(
        &mut self,
        step: usize,
        records: usize,
        changes: Changes,
        write: impl FnOnce(&Engine) -> Result<u64, UpdateError>,
    ) {
        let before = self.engine.core.current_seq();
        let delete = changes.iter().all(|(_, _, value)| value.is_none());
        let keys: Vec<_> = (changes.iter())
            .map(|(name, key, _)| (*name, key.clone()))
            .collect();
        let full = self.ledger().used() >= self.bound.writer_ceiling;
        let result = write(&self.engine);
        let after = self.engine.core.current_seq();
        match result {
            Ok(last) => {
                // An ingested batch takes one sequence, others one a record.
                assert_eq!(after, last, "step {step}");
                assert!(
                    (before + 1..=before + records as u64).contains(&last),
                    "step {step}: {before} then {last} for {records} records"
                );
                for (name, key, value) in changes {
                    let records = self.latest.get_mut(name).unwrap();
                    match value {
                        Some(value) => records.insert(key, value),
                        None => records.remove(&key),
                    };
                }
                self.reached.accepted += 1;
                self.reached.reserve_deletes += usize::from(delete && full);
                self.reached.ingested += usize::from(last < before + records as u64);
            }
            Err(UpdateError::MemoryLimit { used, limit }) => {
                assert_eq!(after, before, "step {step}: a refusal took a sequence");
                assert_eq!(limit, self.bound.limit);
                let input = changes
                    .iter()
                    .map(|(_, key, value)| {
                        key.len() + value.as_ref().map_or(0, |v| v.len()) + ENTRY_OVERHEAD + 5
                    })
                    .sum::<usize>();
                // Sorted bulk writes must also admit a builder before
                // they can publish any of their output.
                let reserve = if input >= self.engine.core.bulk_ingest_min {
                    crate::run::builder_workspace(crate::run::TARGET_BLOCK_COMPRESSED) + input
                } else {
                    input
                };
                assert!(
                    used >= self.bound.writer_ceiling
                        || used.saturating_add(reserve) >= self.bound.writer_ceiling,
                    "step {step}: refused at {used}, below the writer ceiling {}",
                    self.bound.writer_ceiling
                );
                if delete {
                    self.reached.refused_deletes += 1;
                } else {
                    self.reached.refused_puts += 1;
                    // A refused builder can leave room for ordinary puts.
                    if self.ledger().used() >= self.bound.writer_ceiling {
                        self.filling = false;
                    }
                }
            }
            Err(error) => panic!("step {step}: {error:?}"),
        }
        let mut reader = self.engine.reader();
        for (name, key) in keys {
            let expected = self.latest[name].get(&key).map(|v| v.as_slice());
            let found = reader.get(&self.handles[name], &key).unwrap();
            assert_eq!(found, expected, "step {step}");
        }
    }

    /// (c): reads, snapshots and checkpoints never fail and never wait on
    /// the ledger.
    fn without_waiting<T>(&self, step: usize, work: impl FnOnce(&Self) -> T) -> T {
        let waits = Ledger::thread_waits();
        let out = work(self);
        assert_eq!(
            Ledger::thread_waits(),
            waits,
            "step {step}: a reader waited"
        );
        out
    }

    /// (d): every keyspace, scanned and read key by key, equals the model.
    fn check_contents(&self, step: usize) {
        self.without_waiting(step, |model| {
            let mut reader = model.engine.reader();
            for (name, records) in &model.latest {
                let ks = &model.handles[name];
                let mut scan = reader.range(ks, ..);
                let mut expected = records.iter();
                while let Some((key, value)) = scan.next().unwrap() {
                    let (k, v) = expected.next().expect("an extra record");
                    assert_eq!((key, value), (k.as_slice(), v.as_slice()), "step {step}");
                }
                assert!(
                    expected.next().is_none(),
                    "step {step}: a record is missing"
                );
            }
        });
    }

    /// (a): the peak since the last step, outside builds' excess over `B`,
    /// stays within the documented bound; the builds' excess within its own
    /// terms; and `Stats::memory_used` within both. Every version the model
    /// holds is charged.
    fn check_bound(&mut self, step: usize) {
        let peak = self.ledger().take_peak();
        let within = self.bound.within_shares(self.largest_record);
        assert!(
            peak <= within,
            "step {step}: charge within shares peaked at {peak}, over {within}"
        );
        let stats = self.engine.stats();
        // Runs a build may take as inputs: those published now or when the
        // last step ended, the more.
        let published = self.engine.engine_stats().runs;
        let runs = published.max(std::mem::replace(&mut self.runs, published));
        let totals = self.ledger().totals();
        let builds = totals.held(Account::BuildOutput) + totals.held(Account::BuildWorkspace);
        let excess = builds.saturating_sub(self.bound.background_share);
        let allowed = self
            .bound
            .builds_over_share(stats.stored_bytes, runs, self.largest_record);
        assert!(
            excess <= allowed,
            "step {step}: builds hold {excess} over the background share, over {allowed}: \
             output {}, workspace {}, stored {}, largest record {}",
            totals.held(Account::BuildOutput),
            totals.held(Account::BuildWorkspace),
            stats.stored_bytes,
            self.largest_record
        );
        assert!(
            stats.memory_used <= within + allowed,
            "step {step}: memory_used {} over {}",
            stats.memory_used,
            within + allowed
        );
        // Values sit in memtables, runs, retained runs and build output;
        // random bytes keep their size in each, apart from block framing.
        let holding = [
            Account::Memtables,
            Account::Runs,
            Account::Retained,
            Account::BuildOutput,
        ]
        .map(|account| totals.held(account))
        .iter()
        .sum::<usize>();
        let held = held_value_bytes(&self.latest, &self.views);
        let reached = &mut self.reached;
        reached.peak_permille = reached.peak_permille.max(peak * 1000 / within);
        if let Some(permille) = (holding * 1000).checked_div(held) {
            reached.holding_permille = reached.holding_permille.min(permille);
        }
        assert!(
            holding >= held - held / 16,
            "step {step}: {holding} charged for the {held} value bytes held"
        );
    }

    fn step(&mut self, step: usize) {
        let (puts, deletes) = if self.filling { (40, 6) } else { (6, 40) };
        let choice = match self.generator.rng.below(100) {
            n if n < puts => Step::Put,
            n if n < puts + deletes => Step::Delete,
            46..56 => Step::Batch,
            56..62 => Step::DeleteBatch,
            62..65 => Step::Ingest,
            65..70 => Step::Snapshot,
            70..74 => Step::Release,
            74..86 => Step::Read,
            86..90 => Step::Scan,
            90..92 => Step::Checkpoint,
            92..99 => Step::Settle,
            _ => Step::Drop,
        };
        let name = NAMES[self.generator.rng.below(NAMES.len())];
        let ks = self.handle(name);
        match choice {
            Step::Put => {
                let (key, value) = (self.generator.key(), self.generator.value());
                self.record_charge(&key, &value);
                let changes = vec![(name, key.clone(), Some(Rc::clone(&value)))];
                self.write(step, 1, changes, |_| ks.put_seq(&key, &value));
            }
            Step::Delete => {
                // From what the keyspace holds, or a key it may not.
                let held = &self.latest[name];
                let key = if held.is_empty() || self.generator.rng.below(4) == 0 {
                    self.generator.key()
                } else {
                    let at = self.generator.rng.below(held.len());
                    held.keys().nth(at).unwrap().clone()
                };
                let changes = vec![(name, key.clone(), None)];
                self.write(step, 1, changes, |_| ks.delete_seq(&key));
            }
            Step::Batch | Step::DeleteBatch => {
                let deletes_only = matches!(choice, Step::DeleteBatch);
                let mut batch = WriteBatch::new();
                let mut changes = Changes::new();
                for _ in 0..1 + self.generator.rng.below(8) {
                    let other = NAMES[self.generator.rng.below(NAMES.len())];
                    let target = self.handle(other);
                    let key = self.generator.key();
                    if deletes_only || self.generator.rng.below(3) == 0 {
                        batch.delete(&target, &key);
                        changes.push((other, key, None));
                    } else {
                        let value = self.generator.value();
                        self.record_charge(&key, &value);
                        batch.put(&target, &key, &value);
                        changes.push((other, key, Some(value)));
                    }
                }
                let records = batch.len();
                self.write(step, records, changes, |engine| engine.write_seq(&batch));
            }
            Step::Ingest => {
                // Sorted puts to one keyspace, large enough to ingest.
                let mut keys: Vec<_> = (0..64).map(|_| self.generator.key()).collect();
                keys.sort();
                keys.dedup();
                let mut batch = WriteBatch::new();
                let mut changes = Changes::new();
                for key in keys {
                    let mut bytes = vec![0; 1024];
                    for chunk in bytes.chunks_mut(8) {
                        chunk.copy_from_slice(&self.generator.rng.next().to_le_bytes());
                    }
                    let value = Rc::new(bytes);
                    batch.put(&ks, &key, &value);
                    changes.push((name, key, Some(value)));
                }
                let records = batch.len();
                self.write(step, records, changes, |engine| engine.write_seq(&batch));
            }
            Step::Snapshot => {
                let snapshot = self.without_waiting(step, |model| model.engine.snapshot());
                let seen = (self.latest.iter())
                    .map(|(name, records)| (self.handles[name].clone(), records.clone()))
                    .collect();
                self.views.push((snapshot, seen));
                if self.views.len() > 3 {
                    self.views.remove(0);
                }
            }
            Step::Release => {
                if !self.views.is_empty() {
                    let at = self.generator.rng.below(self.views.len());
                    self.views.remove(at);
                }
            }
            Step::Read => {
                let keys: Vec<_> = (0..16).map(|_| self.generator.key()).collect();
                self.without_waiting(step, |model| {
                    // Thrice, so that the record cache admits and serves it.
                    for key in keys.iter().flat_map(|key| [key; 3]) {
                        let expected = model.latest[name].get(key).map(|v| v.to_vec());
                        assert_eq!(ks.get(key).unwrap(), expected, "step {step}");
                    }
                    for (snapshot, seen) in &model.views {
                        let mut reader = snapshot.reader();
                        for (viewed, records) in seen {
                            for key in &keys {
                                let expected = records.get(key).map(|v| &v[..]);
                                let found = reader.get(viewed, key).unwrap();
                                assert_eq!(found, expected, "step {step}");
                            }
                        }
                    }
                });
            }
            Step::Scan => {
                self.without_waiting(step, |model| {
                    for (snapshot, seen) in &model.views {
                        let mut reader = snapshot.reader();
                        for (viewed, records) in seen {
                            let mut scan = reader.range(viewed, ..);
                            let mut expected = records.iter();
                            while let Some((key, value)) = scan.next().unwrap() {
                                let (k, v) = expected.next().expect("an extra record");
                                assert_eq!((key, value), (k.as_slice(), &v[..]), "step {step}");
                            }
                            assert!(expected.next().is_none(), "step {step}");
                        }
                    }
                });
                self.check_contents(step);
            }
            Step::Checkpoint => {
                self.without_waiting(step, |model| model.engine.checkpoint().unwrap());
                self.reached.checkpoints += 1;
            }
            Step::Settle => {
                self.engine.flush().unwrap();
                self.engine.wait_for_compaction().unwrap();
            }
            Step::Drop => {
                if self.generator.rng.below(4) == 0 {
                    drop(ks);
                    assert!(self.engine.drop_keyspace(name).unwrap());
                    self.handles.remove(name);
                    self.latest.remove(name);
                }
            }
        }
        if !self.filling && self.records() * 2 < self.generator.keys.len() * NAMES.len() / 2 {
            self.filling = true;
        }
    }
}

/// Runs `steps` random steps under `options` and checks (a)-(d) after
/// each; then releases everything and checks that writes succeed again. A
fn memory_model(seed: u64, steps: usize, options: Options) -> Reached {
    let scratch = Scratch::new(&format!("memory-model-{seed}"));
    let engine = Engine::open(&scratch.0, options).unwrap();
    let mut rng = Rng(seed);
    // Enough keys that their records fill the limit.
    let keys = edge_keys(&mut rng, options.memory_limit.unwrap() / (20 << 10), 64);
    let bound = Bound::new(&engine, &options);
    let mut model = Model {
        engine,
        bound,
        generator: Generator {
            rng,
            keys,
            memtable_size: options.memtable_size,
            raw_cap: crate::run::raw_block_cap(options.block_size),
        },
        latest: Contents::new(),
        handles: BTreeMap::new(),
        views: Vec::new(),
        largest_record: 0,
        runs: 0,
        filling: true,
        reached: Reached {
            holding_permille: usize::MAX,
            ..Reached::default()
        },
    };
    model.ledger().take_peak();
    let began = std::time::Instant::now();
    for step in 0..steps {
        model.step(step);
        model.check_bound(step);
        if step % 32 == 31 {
            model.check_contents(step);
        }
    }
    model.check_contents(steps);
    // A refused large request can leave ordinary writes below the
    // ceiling. Exercise a delete there too, with the remaining headroom
    // pinned, without depending on how much idle readers kept.
    if model.reached.reserve_deletes == 0
        && let Some((&name, key)) = model
            .latest
            .iter()
            .find_map(|(name, rows)| rows.keys().next().map(|key| (name, key.clone())))
    {
        model.engine.flush().unwrap();
        model.engine.wait_for_compaction().unwrap();
        let headroom = model
            .bound
            .writer_ceiling
            .saturating_sub(model.ledger().used());
        let pinned = model.ledger().charge(Account::Retained, headroom);
        let ks = model.handles[name].clone();
        model.write(steps, 1, vec![(name, key.clone(), None)], |_| {
            ks.delete_seq(&key)
        });
        drop(pinned);
        model.check_bound(steps);
        model.check_contents(steps);
    }
    eprintln!(
        "memory model {seed}: {:?}; {:?}",
        model.reached,
        began.elapsed()
    );
    let record_hits = model.engine.core.records.as_ref().unwrap().lookups().0;
    let block_hits = model.engine.stats().block_cache_hits;
    assert!(
        record_hits > 0 && block_hits > 0,
        "{record_hits} and {block_hits} hits"
    );

    // Released, the engine takes writes again.
    model.views.clear();
    for name in NAMES {
        if model.handles.remove(name).is_some() {
            assert!(model.engine.drop_keyspace(name).unwrap());
        }
    }
    model.latest.clear();
    model.engine.flush().unwrap();
    model.engine.wait_for_compaction().unwrap();
    let ks = model.engine.keyspace("after").unwrap();
    for i in 0u32..64 {
        ks.put(&i.to_be_bytes(), &[7; 1024]).unwrap();
    }
    let used = model.engine.stats().memory_used;
    assert!(
        used < model.bound.writer_ceiling,
        "{used} still held after release"
    );
    model.check_bound(steps);
    model.engine.close().unwrap();
    model.reached
}

/// The models together reached the ceiling, the delete reserve, ingestion
/// and checkpoints. One alone may stay below the ceiling, depending on where
/// its random deletes and snapshots fall.
fn assert_reached(models: &[Reached]) {
    assert!(models.iter().any(|m| m.refused_puts > 0), "{models:?}");
    assert!(models.iter().any(|m| m.reserve_deletes > 0), "{models:?}");
    assert!(models.iter().any(|m| m.ingested > 0), "{models:?}");
    assert!(models.iter().any(|m| m.checkpoints > 0), "{models:?}");
}

#[test]
fn memory_model_keeps_the_bound_after_every_step() {
    assert_reached(&[memory_model(1, 700, options(8 << 20))]);
}

#[test]
#[ignore = "long memory model campaign"]
fn long_memory_model_seeds_3_through_8() {
    let models = (3..9).map(|seed| {
        // Alternate between pressure and several partitions. The smaller
        // arena pages can keep all six seeds below the larger limit.
        let tight = seed % 2 == 0;
        let options = Options {
            partitions: Some(4),
            background_threads: 3,
            ..options(if tight { 8 << 20 } else { 24 << 20 })
        };
        memory_model(campaign_seed(seed), 2000, options)
    });
    assert_reached(&models.collect::<Vec<_>>());
}

/// A tail too small to flush can give back unused credit. The next record
/// crosses the old step boundary but must still buy at most one new step.
#[test]
fn a_small_tail_returns_unused_credit_before_refusal() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(32 << 20),
        partitions: Some(1),
        ..Options::default()
    })
    .unwrap();
    let ks = engine.keyspace("rows").unwrap();
    let ledger = engine.core.chunks.ledger();
    let ceiling = ledger.writer_limits().0;
    assert_eq!(ks.put_seq(b"a", &[7; 61 << 10]), Ok(1));
    let active = engine.engine_stats().active.charged;
    assert!(active < STEP);
    assert_eq!(ledger.held(Account::Memtables), STEP);
    let _held = ledger.charge(Account::Retained, ceiling + 1 - ledger.used());

    assert_eq!(ks.put_seq(b"b", &[8; 4096]), Ok(2));
    let stats = engine.engine_stats();
    assert_eq!(stats.flushes, 0);
    assert!(stats.active.charged > STEP);
    assert!((stats.active.charged..=active + STEP).contains(&stats.memtable_bytes));
    assert!(stats.used <= ceiling + STEP);
    assert_eq!(ks.get(b"a").unwrap(), Some(vec![7; 61 << 10]));
    assert_eq!(ks.get(b"b").unwrap(), Some(vec![8; 4096]));
}

/// Deletes may spend the delete reserve above the writer ceiling only in
/// keyspaces that hold data: there a delete or a delete-only batch
/// succeeds, while a mixed batch, a delete in an empty keyspace and a batch
/// naming one are refused.
#[test]
fn the_delete_reserve_takes_deletes_of_held_data_only() {
    let engine = Engine::in_memory(Options {
        memory_limit: Some(MIN_MEMORY_LIMIT),
        compression: Compression::Uncompressed,
        ..Options::default()
    })
    .unwrap();
    let data = engine.keyspace("data").unwrap();
    let empty = engine.keyspace("empty").unwrap();
    let mut inserted = 0u64;
    let refusal = loop {
        match data.put(&inserted.to_be_bytes(), &[42; 64 << 10]) {
            Ok(()) => inserted += 1,
            Err(error) => break error,
        }
    };
    assert_eq!(refusal.kind(), ErrorKind::MemoryLimit, "{refusal}");
    assert!(inserted > 1);
    let refused = |result: crate::Result<()>| {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::MemoryLimit);
    };
    let mut mixed = WriteBatch::new();
    mixed.delete(&data, &0u64.to_be_bytes());
    mixed.put(&data, b"extra", b"v");
    refused(engine.write(&mixed));
    refused(empty.delete(b"missing"));
    let mut naming_empty = WriteBatch::new();
    naming_empty.delete(&data, &0u64.to_be_bytes());
    naming_empty.delete(&empty, b"missing");
    refused(engine.write(&naming_empty));

    data.delete(&0u64.to_be_bytes()).unwrap();
    let mut deletes = WriteBatch::new();
    deletes.delete(&data, &1u64.to_be_bytes());
    engine.write(&deletes).unwrap();
    for key in [0u64, 1] {
        assert_eq!(data.get(&key.to_be_bytes()).unwrap(), None);
    }
    assert!(data.get(&2u64.to_be_bytes()).unwrap().is_some());
}
