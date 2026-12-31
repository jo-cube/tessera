//! A model of a whole store. All kinds of writes go to several keyspaces and
//! to ordered maps, beside snapshots, drops, checkpoints taken between two
//! steps of a job, and jobs that panic between two steps. A store has several
//! lives. Each opens it under other options, finds exactly what the last
//! checkpoint held, and ends in a close or a crash.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::mpsc;
use std::thread;

use super::{BackgroundError, Compression};
use crate::engine::checkpoint::tests::paused_when_pinned;
use crate::engine::{
    Engine, Error, ErrorKind, Keyspace, KeyspaceOptions, Options, PrefixFilter, Reader, Snapshot,
    WriteBatch,
};
use crate::memtable::ENTRY_OVERHEAD;
use crate::test_support::{HANG_GUARD, Rng, Scratch, campaign_seed, edge_keys, near, wait_until};

type Records = BTreeMap<Vec<u8>, Vec<u8>>;

const NAMES: [&str; 4] = ["a", "b", "c", "d"];

/// The keyspace that gets enough similar records to train a dictionary.
const DOCS: &str = "docs";

/// What a store holds at one moment.
#[derive(Clone, Default)]
struct State {
    spaces: BTreeMap<&'static str, Records>,
    seq: u64,
}

/// A record written to a keyspace, or deleted.
type Change = (&'static str, Vec<u8>, Option<Vec<u8>>);

/// The points between two steps of a job at which a checkpoint is taken or
/// the job panics.
#[derive(Clone, Copy, Debug)]
enum Point {
    PieceClaimed,
    TableBuilt,
    TablePublished,
    IntervalBuilt,
    FoldPublished,
    IngestBuilt,
}

const POINTS: [Point; 6] = [
    Point::PieceClaimed,
    Point::TableBuilt,
    Point::TablePublished,
    Point::IntervalBuilt,
    Point::FoldPublished,
    Point::IngestBuilt,
];

fn pick<T: Copy>(rng: &mut Rng, among: &[T]) -> T {
    among[rng.below(among.len())]
}

fn draw_options(rng: &mut Rng) -> Options {
    Options {
        memory_limit: pick(rng, &[None, None, Some(64 << 20)]),
        memtable_size: pick(rng, &[1_500, 8 << 10, 32 << 10, 256 << 10]),
        background_threads: 1 + rng.below(3),
        compression: pick(
            rng,
            &[
                Compression::Zstd,
                Compression::ZstdFastDecode,
                Compression::Uncompressed,
            ],
        ),
        block_size: pick(rng, &[1, 128, 1 << 10, 4 << 10]),
        record_cache_size: pick(rng, &[0, 4 << 10, 64 << 10]),
        block_cache_size: pick(rng, &[0, 64 << 10, 256 << 10]),

        target_run_len: pick(rng, &[512, 8 << 10, 1 << 20]),
        bulk_ingest_min: pick(rng, &[None, Some(512)]),
        ..Options::default()
    }
}

fn draw_filter(rng: &mut Rng) -> PrefixFilter {
    let delim = b'/';
    pick(
        rng,
        &[
            PrefixFilter::None,
            PrefixFilter::Prefix(3),
            PrefixFilter::Segments { delim, count: 1 },
            PrefixFilter::SegmentsUpTo { delim, count: 2 },
        ],
    )
}

/// How often the model came to each state worth naming.
type Reached = BTreeMap<String, usize>;

/// One life of a store, from opening it to the end.
struct Life<'a> {
    engine: Engine,
    options: Options,
    rng: &'a mut Rng,
    keys: &'a [Vec<u8>],
    now: State,
    /// What the last checkpoint holds.
    saved: State,
    handles: BTreeMap<&'static str, Keyspace>,
    snapshots: Vec<(Snapshot, Vec<(Keyspace, Records)>)>,
    /// Whether a job has panicked, which the first close reports.
    panicked: bool,
    reached: &'a mut Reached,
}

impl Life<'_> {
    fn reach(&mut self, state: String) {
        *self.reached.entry(state).or_default() += 1;
    }

    /// Each of `points` in turn.
    fn next_point(&mut self, points: &[Point]) -> Point {
        let turns = self.reached.entry(format!("one of {}", points.len()));
        let turn = turns.or_default();
        *turn += 1;
        points[*turn % points.len()]
    }

    /// The keyspace `name`, made if there is none. Asking for it again may
    /// change its prefix rule.
    fn keyspace(&mut self, name: &'static str) -> Keyspace {
        self.now.spaces.entry(name).or_default();
        if let Some(ks) = self.handles.get(name)
            && self.rng.below(50) != 0
        {
            return ks.clone();
        }
        let options = KeyspaceOptions::default().prefix_filter(draw_filter(self.rng));
        let ks = self.engine.keyspace_with(name, options).unwrap();
        self.handles.insert(name, ks.clone());
        ks
    }

    /// Mostly tiny, sometimes longer than a block, a run or a whole table.
    fn value(&mut self) -> Vec<u8> {
        let len = match self.rng.below(40) {
            0 => self.rng.below(9_000),
            1..5 => self.rng.below(300),
            _ => self.rng.below(24),
        };
        let first = self.rng.next() as u8;
        if self.rng.below(2) == 0 {
            return vec![first; len];
        }
        (0..len).map(|_| self.rng.next() as u8).collect()
    }

    fn change(&mut self, name: &'static str) -> Change {
        let key = self.keys[self.rng.below(self.keys.len())].clone();
        let value = (self.rng.below(4) != 0).then(|| self.value());
        (name, key, value)
    }

    fn changes(&mut self, count: usize) -> Vec<Change> {
        (0..count)
            .map(|_| {
                let name = pick(self.rng, &NAMES);
                self.change(name)
            })
            .collect()
    }

    /// Changes to one keyspace in the order of their distinct keys.
    fn sorted_changes(&mut self, count: usize) -> Vec<Change> {
        let name = pick(self.rng, &NAMES);
        let mut changes: Vec<_> = (0..count).map(|_| self.change(name)).collect();
        changes.sort();
        changes.dedup_by(|a, b| a.1 == b.1);
        changes
    }

    fn batch(&mut self, changes: &[Change]) -> WriteBatch {
        let mut batch = WriteBatch::new();
        for (name, key, value) in changes {
            let ks = self.keyspace(name);
            match value {
                Some(value) => batch.put(&ks, key, value),
                None => batch.delete(&ks, key),
            }
        }
        batch
    }

    /// Carries `changes` over to the maps if the engine took them. It refuses
    /// them all if one record is too large for a table, and only then.
    fn wrote(&mut self, changes: Vec<Change>, result: Result<(), Error>) {
        let charges = changes
            .iter()
            .map(|(_, key, value)| key.len() + value.as_ref().map_or(0, Vec::len) + ENTRY_OVERHEAD);
        let largest = charges.max().unwrap();
        let limit = self.options.memtable_size;
        if let Err(error) = result {
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            // The keyspace takes up to five bytes more.
            assert!(largest + 5 > limit, "{error}");
            assert_eq!(self.engine.core.current_seq(), self.now.seq);
            self.reach("a record too large for a table".into());
            return;
        }
        assert!(largest < limit);
        for (name, key, value) in changes {
            let records = self.now.spaces.get_mut(name).unwrap();
            match value {
                Some(value) => records.insert(key, value),
                None => records.remove(&key),
            };
        }
        let before = std::mem::replace(&mut self.now.seq, self.engine.core.current_seq());
        assert!(before < self.now.seq);
    }

    fn write_one(&mut self) {
        let name = pick(self.rng, &NAMES);
        let (name, key, value) = self.change(name);
        let ks = self.keyspace(name);
        let written = match &value {
            Some(value) => ks.put_seq(&key, value),
            None => ks.delete_seq(&key),
        };
        if let Ok(seq) = &written {
            assert_eq!(*seq, self.now.seq + 1);
        }
        let written = written.map(drop).map_err(Error::from);
        self.wrote(vec![(name, key, value)], written);
    }

    fn write_many(&mut self) {
        let count = pick(self.rng, &[2, 5, 9, 30]) * pick(self.rng, &[1, 1, 1, 10]);
        let sorted = self.rng.below(3) == 0;
        let changes = if sorted {
            self.sorted_changes(count)
        } else {
            self.changes(count)
        };
        let batch = self.batch(&changes);
        let written = match sorted {
            true => self
                .engine
                .ingest_sorted(&batch)
                .map(drop)
                .map_err(Error::from),
            false if self.rng.below(2) == 0 => self.engine.write(&batch),
            false => self.engine.write_each(&batch),
        };
        self.wrote(changes, written);
    }

    /// A batch with a write that cannot be, last, changes nothing.
    fn write_refused(&mut self) {
        let mut changes = self.changes(3);
        changes.retain(|(_, key, value)| key.len() + value.as_ref().map_or(0, Vec::len) < 999);
        let mut batch = self.batch(&changes);
        let name = pick(self.rng, &NAMES);
        let ks = self.keyspace(name);
        let (kind, error) = if self.rng.below(2) == 0 {
            let long = vec![b'x'; crate::block::MAX_KEY_LEN + 1];
            (ErrorKind::InvalidInput, ks.put(&long, b"").unwrap_err())
        } else {
            assert!(self.engine.drop_keyspace(name).unwrap());
            self.handles.remove(name);
            self.now.spaces.remove(name);
            batch.put(&ks, b"k", b"v");
            let error = self.engine.write(&batch).unwrap_err();
            (ErrorKind::KeyspaceDropped, error)
        };
        assert_eq!(error.kind(), kind);
        assert_eq!(self.engine.core.current_seq(), self.now.seq);
    }

    fn take_snapshot(&mut self) {
        if self.snapshots.len() == 3 {
            let at = self.rng.below(3);
            self.snapshots.swap_remove(at);
        }
        let names: Vec<_> = self.now.spaces.keys().copied().collect();
        let held = names
            .into_iter()
            .map(|name| (self.keyspace(name), self.now.spaces[name].clone()))
            .collect();
        self.snapshots.push((self.engine.snapshot(), held));
    }

    /// Finishes all jobs. The word of a panic stays until the store closes.
    fn compact(&self) {
        self.engine.flush().unwrap();
        match self.engine.wait_for_compaction() {
            Ok(()) => self.engine.core.waves.tidy(&self.engine.core),
            Err(BackgroundError::Panicked(_)) => assert!(self.panicked),
            Err(error) => panic!("{error}"),
        }
    }

    /// Runs `act` when a job next comes to `point`.
    fn arm(&self, point: Point, act: impl FnOnce() + Send + 'static) {
        let core = &self.engine.core;
        let pool = &core.waves.hooks;
        match point {
            Point::PieceClaimed => pool.before.once(move |_| {
                act();
                Ok(())
            }),
            Point::TableBuilt => pool.before_flush_publish.once(move |()| act()),
            Point::TablePublished => core.hooks.after_flush_publish.once(move |()| act()),
            Point::IntervalBuilt => core.hooks.after_build.once(move |_| act()),
            Point::FoldPublished => pool.after_fold_publish.once(move |()| act()),
            Point::IngestBuilt => core.hooks.after_ingest_build.once(move |()| act()),
        }
    }

    fn disarm(&self) {
        let core = &self.engine.core;
        let pool = &core.waves.hooks;
        pool.before.clear();
        pool.before_flush_publish.clear();
        pool.after_fold_publish.clear();
        core.hooks.after_flush_publish.clear();
        core.hooks.after_build.clear();
        core.hooks.after_ingest_build.clear();
    }

    fn checkpoint(&mut self) {
        self.engine.checkpoint().unwrap();
        self.saved = self.now.clone();
    }

    /// Holds a job at a point until a checkpoint is written. An ingest that
    /// is not published yet is not in it.
    fn checkpoint_inside(&mut self) {
        self.write_many();
        let point = self.next_point(&POINTS);
        let changes = self.sorted_changes(60);
        let batch = self.batch(&changes);
        let ingest = matches!(point, Point::IngestBuilt);
        let (entered, here) = mpsc::channel();
        let (resume, go) = mpsc::channel::<()>();
        let done = entered.clone();
        self.arm(point, move || {
            entered.send(true).unwrap();
            let _ = go.recv();
        });
        let (inside, written) = thread::scope(|scope| {
            let this = &*self;
            let job = scope.spawn(move || {
                let written = if ingest {
                    this.engine.ingest_sorted(&batch).map(drop)
                } else {
                    this.compact();
                    Ok(())
                };
                done.send(false).unwrap();
                written.map_err(Error::from)
            });
            let inside = here.recv_timeout(HANG_GUARD).unwrap();
            if inside {
                self.engine.checkpoint().unwrap();
            }
            drop(resume);
            (inside, job.join().unwrap())
        });
        self.disarm();
        if inside {
            self.saved = self.now.clone();
            self.reach(format!("a checkpoint at {point:?}"));
        }
        if ingest {
            self.wrote(changes, written);
        }
    }

    /// Goes on with the store while a checkpoint, which has taken its state,
    /// still has to write it.
    fn go_on_beside_a_checkpoint(&mut self) {
        let engine = self.engine.clone();
        let (checkpoint, pinned, resume) = paused_when_pinned(move || engine.checkpoint());
        pinned.recv().unwrap();
        self.saved = self.now.clone();
        for _ in 0..4 {
            match self.rng.below(6) {
                0..3 => self.write_many(),
                3 => self.write_refused(),
                4 => drop(self.engine.flush().unwrap()),
                _ => self.compact(),
            }
        }
        resume.send(()).unwrap();
        checkpoint.join().unwrap().unwrap();
        self.reach("writes beside a checkpoint".into());
    }

    /// A job that panics at a point loses nothing, and the next write sets
    /// the pool to work again. Only the first panic is not told to a writer.
    fn panic_inside(&mut self) {
        self.write_many();
        let point = self.next_point(&POINTS[..5]);
        let ks = self.keyspace("a");
        let (entered, here) = mpsc::channel();
        self.arm(point, move || {
            entered.send(()).unwrap();
            panic!("injected between two steps");
        });
        let _ = self.engine.flush();
        let _ = self.engine.wait_for_compaction();
        let _ = self.engine.core.waves.eager(&self.engine.core);
        self.disarm();
        // The hook has run or is gone. All the calls may have returned
        // before a panic that comes after a publication.
        let panicked = here.recv().is_ok();
        if panicked {
            wait_until(|| !self.engine.background_status().running);
        }
        self.check();
        if panicked {
            self.reach(format!("a panic at {point:?}"));
            if self.panicked {
                let refused = ks.put(b"again", b"").unwrap_err();
                assert_eq!(refused.kind(), ErrorKind::Background);
            }
            let written = ks.put(b"again", b"");
            self.wrote(vec![("a", b"again".to_vec(), Some(Vec::new()))], written);
            self.panicked = true;
        }
        self.compact();
    }

    /// Compares what every source of reads returns with the maps.
    fn check(&mut self) {
        let names: Vec<_> = self.now.spaces.keys().copied().collect();
        assert_eq!(self.engine.keyspaces(), names);
        for name in names {
            let ks = self.keyspace(name);
            let mut reader = self.engine.reader();
            check_reads(
                self.rng,
                &mut reader,
                &ks,
                &self.now.spaces[name],
                self.keys,
            );
        }
        for (snapshot, held) in &self.snapshots {
            let mut reader = snapshot.reader();
            for (ks, records) in held {
                check_reads(self.rng, &mut reader, ks, records, self.keys);
            }
        }
    }

    /// Returns whether the store is to end here.
    fn step(&mut self) -> bool {
        match self.rng.below(100) {
            0..50 => self.write_one(),
            50..70 => self.write_many(),
            70..72 => self.write_refused(),
            72..77 => self.take_snapshot(),
            77..81 => drop(self.engine.flush().unwrap()),
            81..84 => self.compact(),
            84..86 => self.checkpoint(),
            86..90 => {
                match self.rng.below(3) {
                    0 => self.go_on_beside_a_checkpoint(),
                    _ => self.checkpoint_inside(),
                }
                return self.rng.below(3) == 0;
            }
            90..93 => self.panic_inside(),
            _ => self.check(),
        }
        false
    }

    /// Trains a dictionary and checkpoints files that need it.
    fn train(&mut self) {
        let docs = self.keyspace(DOCS);
        for round in [0, 1] {
            let changes: Vec<Change> = (round..1200)
                .step_by(1 + 3 * round)
                .map(|i| {
                    let key = format!("doc/{i:05}").into_bytes();
                    (DOCS, key, Some(structured(i, round)))
                })
                .collect();
            let batch = self.batch(&changes);
            let written = self.engine.write(&batch);
            self.wrote(changes, written);
            self.engine.flush().unwrap();
            self.engine.wait_for_compaction().unwrap();
        }
        let shared = self.engine.core.read_shared();
        let trained = shared.keyspaces[&docs.id()].dictionaries.active();
        let trained = trained.is_some();
        drop(shared);
        if trained {
            self.reach("a dictionary".into());
        }
        self.checkpoint();
    }

    /// Sort repeated text before the training rows so the first cut can share it.
    /// Keep one snapshot across replacements and deletions.
    fn repeated(&mut self) {
        let docs = self.keyspace(DOCS);
        for round in 0..2 {
            let changes = (0..256)
                .step_by(if round == 0 { 1 } else { 5 })
                .map(|i| {
                    let key = format!("card/{i:04}");
                    let value = format!(
                        r#"{{"key":"{key}","revision":{round},"body":"{}"}}"#,
                        "xyz".repeat(100)
                    );
                    (
                        DOCS,
                        key.into_bytes(),
                        (round == 0 || i % 3 != 0).then(|| value.into_bytes()),
                    )
                })
                .collect::<Vec<_>>();
            let batch = self.batch(&changes);
            let written = self.engine.write(&batch);
            self.wrote(changes, written);
            self.compact();
            if round == 0 {
                let picture = self.engine.core.waves.picture(docs.id()).unwrap();
                if picture.packed_runs().iter().any(|run| run.has_columns()) {
                    self.reach("a column block".into());
                }
                self.take_snapshot();
            }
        }
        self.checkpoint();
    }

    /// Pin a snapshot through a list extension, a replacement and folds.
    /// Install the dictionaries directly to exercise all generations
    /// independently of the training threshold and the order of jobs.
    fn word_generations(&mut self) {
        let name = "lists";
        let ks = self.keyspace(name);
        let context = self.engine.core.read_shared().keyspaces[&ks.id()]
            .dictionaries
            .clone();
        for (round, label) in ["row", "column", "entry"].into_iter().enumerate() {
            let values: Vec<Vec<u8>> = (0..256)
                .map(|i| {
                    (0..16)
                        .map(|j| format!("{label}: n={}, date=2000-02-{:02}, ", i * 31 + j, j + 1))
                        .collect::<String>()
                        .into_bytes()
                })
                .collect();
            let old = context.active();
            let base = old.as_ref().and_then(|d| d.words.as_deref());
            let words = crate::run::words::Words::grow(
                if round == 1 { base } else { None },
                values.iter().map(|v| (&[][..], v.as_slice())),
            )
            .unwrap();
            if let Some(old) = base {
                assert_eq!(words.bytes.starts_with(&old.bytes), round == 1);
                assert_ne!(words.bytes.len(), old.bytes.len());
            }
            let d = crate::run::SharedDictionary::train(
                &values.concat(),
                &values.iter().map(Vec::len).collect::<Vec<_>>(),
                crate::run::MIN_DICTIONARY,
                self.engine.core.chunks.ledger().clone(),
            )
            .unwrap()
            .with_words(words);
            context.install_for_test(d.clone());
            if round != 0 {
                // Move both cuts through an existing file while snapshots
                // retain the previous encoding of the same keys.
                let cuts = [64 + round, 192 - round].map(|i| format!("card/{i:04}").into_bytes());
                context.state.lock().unwrap().current =
                    crate::run::Dictionaries::alternating(Some(d), None, cuts.into()).unwrap();
            }
            let changes: Vec<_> = values
                .into_iter()
                .enumerate()
                .step_by(1 + round * 2)
                .map(|(i, v)| {
                    let value = match i {
                        0 => Some(vec![]),
                        3 => Some(vec![0xff, 0, 0]),
                        6 if round != 0 => None,
                        _ => Some(v),
                    };
                    (name, format!("card/{i:04}").into_bytes(), value)
                })
                .collect();
            let batch = self.batch(&changes);
            let written = self.engine.write(&batch);
            self.wrote(changes, written);
            self.compact();
            assert!(
                self.engine
                    .core
                    .waves
                    .picture(ks.id())
                    .unwrap()
                    .packed_runs()
                    .iter()
                    .any(|r| r.dictionary().is_some_and(|d| d.words.is_some()))
            );
            if round != 0 {
                let runs = self
                    .engine
                    .core
                    .waves
                    .picture(ks.id())
                    .unwrap()
                    .packed_runs();
                assert!(runs.iter().any(|r| r.dictionary().is_none()));
            }
            self.check();
            if round < 2 {
                self.take_snapshot();
                self.checkpoint();
            }
        }
        self.checkpoint();
    }

    /// Ends in a close or a crash. Neither writes anything.
    fn end(mut self) -> State {
        self.check();
        let hits = [
            (
                "a record cache",
                self.engine.core.records.as_ref().map(|r| r.lookups().0),
            ),
            (
                "a block cache",
                self.engine.core.blocks.as_ref().map(|b| b.stats().hits),
            ),
        ];
        for (cache, hits) in hits {
            if hits > Some(0) {
                self.reach(cache.into());
            }
        }
        self.compact();
        check_logical_bytes(&self.engine);
        if self.rng.below(4) == 0 {
            self.drop_every_keyspace();
        }
        self.snapshots.clear();
        self.handles.clear();
        let ledger = self.engine.core.chunks.ledger().clone();
        if self.rng.below(2) == 0 {
            let first = self.engine.clone().close();
            assert_eq!(first.is_err(), self.panicked);
            self.engine.close().unwrap();
        } else {
            drop(self.engine);
        }
        assert_eq!(ledger.used(), 0, "charged for a store that is gone");
        self.saved
    }

    /// Drops every keyspace while a snapshot holds them all. Cached records
    /// are forgotten at once. Cached blocks stay while the snapshot reads
    /// them and leave once nothing holds their runs.
    fn drop_every_keyspace(&mut self) {
        self.snapshots.clear();
        self.take_snapshot();
        let engine = &self.engine;
        for name in engine.keyspaces() {
            assert!(engine.drop_keyspace(&name).unwrap());
        }
        assert_eq!(engine.stats().logical_bytes, 0);
        assert!(engine.core.records.as_ref().is_none_or(|r| r.len() == 0));
        for (snapshot, held) in self.snapshots.drain(..) {
            let mut reader = snapshot.reader();
            for (ks, records) in &held {
                check_reads(self.rng, &mut reader, ks, records, self.keys);
            }
        }
        if let Some(blocks) = &engine.core.blocks {
            // A discarded job releases its inputs as it ends.
            wait_until(|| {
                blocks.drain_retired();
                blocks.held_blocks() == 0
            });
        }
    }
}

fn collect(mut scan: crate::engine::Scan<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut found = Vec::new();
    while let Some((key, value)) = scan.next().unwrap() {
        found.push((key.to_vec(), value.to_vec()));
    }
    assert_eq!(scan.next().unwrap(), None, "a finished scan goes on");
    found
}

fn check_rows(reader: &mut Reader<'_>, ks: &Keyspace, rows: &[(Vec<u8>, Vec<u8>)]) {
    for (key, value) in rows {
        assert_eq!(reader.get(ks, key).unwrap(), Some(value.as_slice()));
    }
    let keys: Vec<_> = rows.iter().rev().map(|(k, _)| k.as_slice()).collect();
    let values: Vec<_> = rows.iter().rev().map(|(_, v)| Some(v.as_slice())).collect();
    assert_eq!(&*reader.multi_get(ks, &keys).unwrap(), values);
    assert_eq!(collect(reader.range(ks, ..)), rows);
    for group in rows.chunk_by(|a, b| a.0[0] == b.0[0]) {
        assert_eq!(collect(reader.prefix(ks, &group[0].0[..1])), group);
    }
}

enum RowForm {
    Words,
    Mixed,
    Columns,
    Plain,
    Raw,
}

fn fresh_rows(engine: &Engine, ks: &Keyspace, form: &RowForm) -> Vec<(Vec<u8>, Vec<u8>)> {
    use crate::run::{MIN_DICTIONARY, SharedDictionary, words::Words};

    let mut rows = Records::new();
    let text = if matches!(form, RowForm::Columns) {
        "ab".repeat(160)
    } else {
        "plain text".into()
    };
    let mut add = |key: String, id: u32| {
        let value = format!("title={text}; id={id}; date=2000-02-29; amount=12.34;");
        rows.insert(key.into_bytes(), value.into_bytes());
    };
    // Keep enough neighbours of each shape together for a column block.
    for i in 1000..1128 {
        add(i.to_string(), i);
        add(format!("{}/item", i + 1000), i + 1000);
        add(format!("item/{}", i + 3000), i + 3000);
    }
    add("7".into(), 7);
    // Cross the inline key boundary in both directions.
    add(format!("8234567/{}", "a".repeat(16)), 8234567);
    add(format!("8234568/{}", "a".repeat(17)), 8234568);
    add(format!("3456789/{}", "x".repeat(512)), 3456789);
    add(format!("{}/9876543", "y".repeat(512)), 9876543);
    if matches!(form, RowForm::Words | RowForm::Mixed) {
        let words = Words::learn(rows.iter().map(|(k, v)| (k.as_slice(), v.as_slice()))).unwrap();
        let mut packer = crate::run::words::Packer::default();
        for (key, value) in &rows {
            // Ensure these spellings actually depend on their keys.
            assert_eq!(words.validate(b"", packer.pack(&words, key, value)), None);
        }
        let dict = SharedDictionary::train(
            &rows.values().flatten().copied().collect::<Vec<_>>(),
            &rows.values().map(Vec::len).collect::<Vec<_>>(),
            MIN_DICTIONARY,
            engine.core.chunks.ledger().clone(),
        )
        .unwrap()
        .with_words(words);
        let context = engine.core.read_shared().keyspaces[&ks.id()]
            .dictionaries
            .clone();
        context.install_for_test(dict.clone());
        if matches!(form, RowForm::Mixed) {
            context.state.lock().unwrap().current = crate::run::Dictionaries::alternating(
                None,
                Some(dict),
                vec![b"2".to_vec(), b"item/4050".to_vec()],
            )
            .unwrap();
        }
    }
    rows.insert(b"empty".to_vec(), vec![]);
    rows.insert(b"tiny".to_vec(), vec![0xff]);
    rows.insert(b"text".to_vec(), b"no digits here".to_vec());
    let mut rng = Rng(42);
    rows.insert(
        b"noise".to_vec(),
        (0..65536).map(|_| rng.next() as u8).collect(),
    );
    rows.into_iter().collect()
}

#[test]
fn fresh_rows_read_back_in_every_encoding() {
    use RowForm::*;
    for form in [Words, Mixed, Columns, Plain, Raw] {
        let options = Options {
            background_threads: 1,
            compression: if matches!(form, Raw) {
                Compression::Uncompressed
            } else {
                Compression::Zstd
            },
            ..Options::default()
        };
        let engine = Engine::in_memory(options).unwrap();
        let pool = &engine.core.waves;
        pool.freeze_time();
        let ks = engine.ks();
        let rows = fresh_rows(&engine, &ks, &form);
        // Descending writes keep the first flush out of the append path.
        for (k, v) in rows.iter().rev() {
            ks.put(k, v).unwrap();
        }
        let check = |e: &Engine, reader: &mut Reader<'_>, space: &Keyspace| {
            check_rows(reader, space, &rows);
            check_rows(&mut e.snapshot().reader(), space, &rows);
        };
        let mut reader = engine.reader();
        assert_eq!(engine.engine_stats().frozen_tables, 0);
        check(&engine, &mut reader, &ks);
        let pause = pool.hooks.pause_flushes();
        assert_eq!(engine.core.freeze_if(|_| true), Some(true));
        check(&engine, &mut reader, &ks);
        drop(pause);
        engine.flush().unwrap();
        assert_eq!(pool.picture(ks.id()).unwrap().waiting_rows(), 1);
        check(&engine, &mut reader, &ks);
        let scratch = Scratch::new("fresh-rows");
        engine.checkpoint_to(&scratch.0).unwrap();
        engine.wait_for_compaction().unwrap();
        let picture = pool.picture(ks.id()).unwrap();
        assert_eq!(picture.waiting_rows(), 0);
        let runs = picture.packed_runs();
        assert!(!runs.is_empty());
        assert_eq!(
            runs.iter().any(|r| r.has_columns()),
            matches!(form, Columns)
        );
        assert_eq!(
            runs.iter()
                .any(|r| r.dictionary().is_some_and(|d| d.words.is_some())),
            matches!(form, Words | Mixed)
        );
        check(&engine, &mut reader, &ks);
        drop(reader);
        drop(ks);
        drop(engine);

        // Hold the first gather before it can replace the recovered files.
        let (core, metadata) = super::checkpoint::recover(&scratch.0, &options)
            .unwrap()
            .unwrap();
        let gather = core.hooks.after_build.stop();
        let reopened = Engine::start(core, &options, None, metadata).unwrap();
        let _hold = gather;
        let space = reopened.ks();
        let recovered = reopened.core.waves.picture(space.id()).unwrap();
        assert_eq!(recovered.waiting_rows(), 1);
        assert!(recovered.packed_runs().is_empty());
        check(&reopened, &mut reopened.reader(), &space);
        if matches!(form, Mixed) {
            let active = reopened.core.read_shared().keyspaces[&space.id()]
                .dictionaries
                .current();
            assert_eq!(
                active.ranges.unwrap().cuts,
                [b"2".to_vec(), b"item/4050".to_vec()]
            );
            drop(_hold);
            reopened.wait_for_compaction().unwrap();
            check(&reopened, &mut reopened.reader(), &space);
        }
    }
}

/// Compares gets, a multi-get, and scans of everything, of a prefix and of a
/// range with `records`. The probes lie on and beside all kinds of keys.
fn check_reads(
    rng: &mut Rng,
    reader: &mut Reader<'_>,
    ks: &Keyspace,
    records: &Records,
    keys: &[Vec<u8>],
) {
    let part = |inside: &dyn Fn(&[u8]) -> bool| -> Vec<_> {
        let records = records.iter().filter(|(key, _)| inside(key));
        records.map(|(k, v)| (k.clone(), v.clone())).collect()
    };
    assert_eq!(collect(reader.range(ks, ..)), part(&|_| true));
    let mut probes: Vec<_> = (0..12).map(|_| near(rng, keys)).collect();
    if records.contains_key(b"card/0001".as_slice()) {
        for (probe, key) in probes.iter_mut().zip([
            "card/0001",
            "card/0201",
            "card/0",
            "card/0110",
            "card/0000",
            "card/0211",
            "card/0255",
            "card/0005",
        ]) {
            *probe = key.as_bytes().to_vec();
        }
    }
    probes.push(probes[0].clone());
    // Twice, so that the second may be served by a cache.
    for probe in probes.iter().chain(&probes) {
        let found = reader.get(ks, probe).unwrap();
        assert_eq!(found, records.get(probe).map(Vec::as_slice), "{probe:?}");
    }
    let expected: Vec<_> = (probes.iter())
        .map(|probe| records.get(probe).map(Vec::as_slice))
        .collect();
    assert_eq!(&*reader.multi_get(ks, &probes).unwrap(), expected);
    for prefix in &probes[..4] {
        let expected = part(&|key| key.starts_with(prefix));
        assert_eq!(collect(reader.prefix(ks, prefix)), expected, "{prefix:?}");
    }
    for [a, b] in probes[4..].as_chunks().0 {
        let mut bound = |key: &Vec<u8>| match rng.below(5) {
            0 => Bound::Unbounded,
            1 | 2 => Bound::Included(key.clone()),
            _ => Bound::Excluded(key.clone()),
        };
        let (low, high) = (bound(a), bound(b));
        let expected = part(&|key| {
            let above = match &low {
                Bound::Unbounded => true,
                Bound::Included(low) => key >= &low[..],
                Bound::Excluded(low) => key > &low[..],
            };
            above
                && match &high {
                    Bound::Unbounded => true,
                    Bound::Included(high) => key <= &high[..],
                    Bound::Excluded(high) => key < &high[..],
                }
        });
        let found = collect(reader.range(ks, (low.clone(), high.clone())));
        assert_eq!(found, expected, "{low:?} to {high:?}");
    }
}

/// Compares what the statistics say each keyspace holds with a decode of all
/// its runs.
fn check_logical_bytes(engine: &Engine) {
    let stats = engine.stats();
    for space in &stats.keyspaces {
        let id = engine.core.read_shared().names[&*space.name];
        let picture = engine.core.waves.picture(id);
        let runs = picture.iter().flat_map(|picture| picture.packed_runs());
        let decoded: usize = runs.map(|run| run.decoded_payload_bytes()).sum();
        assert_eq!(space.logical_bytes, decoded, "{}", space.name);
    }
    let total: usize = stats.keyspaces.iter().map(|ks| ks.logical_bytes).sum();
    assert_eq!(stats.logical_bytes, total);
}

/// A record whose words repeat from a small vocabulary, so that a trained
/// dictionary pays.
fn structured(i: usize, round: usize) -> Vec<u8> {
    let mut random = Rng(((round as u64) << 32) + i as u64);
    let mut out = format!("doc/{i}/{round}/").into_bytes();
    for field in 0..24 {
        let mut word = Rng((field << 32) | (random.next() % 16));
        for _ in 0..8 {
            out.extend_from_slice(&word.next().to_le_bytes());
        }
    }
    out
}

/// Plays `lives` lives of a store, one of which trains a dictionary if asked.
fn play(
    seed: u64,
    (lives, steps): (usize, usize),
    max_key: usize,
    dictionary: bool,
    reached: &mut Reached,
) {
    let scratch = Scratch::new("model");
    let mut rng = Rng(seed);
    let keys = edge_keys(&mut rng, 200, max_key);
    let mut saved = State::default();
    for number in 0..lives {
        let mut options = draw_options(&mut rng);
        if dictionary && number == 1 {
            // Keep enough neighbours in one file to test a shared text
            // under both caches. Later lives reopen it under other options.
            options.compression = Compression::Zstd;
            options.block_size = 1 << 10;
            options.target_run_len = 1 << 20;
            options.bulk_ingest_min = Some(512);
            options.memtable_size = 256 << 10;
            options.block_cache_size = 256 << 10;
            options.record_cache_size = 64 << 10;
        }
        let engine = Engine::open(&scratch.0, options).unwrap();
        assert_eq!(engine.core.current_seq(), saved.seq, "seed {seed}");
        let mut life = Life {
            engine,
            options,
            rng: &mut rng,
            keys: &keys,
            now: saved.clone(),
            saved,
            handles: BTreeMap::new(),
            snapshots: Vec::new(),
            panicked: false,
            reached,
        };
        life.check();
        if dictionary && number == 1 {
            life.train();
            life.repeated();
            life.word_generations();
        }
        for _ in 0..steps {
            if life.step() {
                break;
            }
        }
        saved = life.end();
    }
}

fn assert_reached(reached: &Reached) {
    let checkpoints = POINTS.iter().map(|at| format!("a checkpoint at {at:?}"));
    let panics = POINTS[..5].iter().map(|at| format!("a panic at {at:?}"));
    let others = [
        "a record cache",
        "a block cache",
        "a record too large for a table",
        "a dictionary",
        "a column block",
        "writes beside a checkpoint",
    ];
    let mut states = checkpoints.chain(panics).chain(others.map(String::from));
    let missed = states.find(|state| !reached.contains_key(state));
    assert_eq!(missed, None, "{reached:#?}");
}

#[test]
fn a_store_holds_what_was_written_through_panics_crashes_and_other_options() {
    let mut reached = Reached::new();
    for seed in 0..6 {
        play(seed, (5, 60), 300, seed < 2, &mut reached);
    }
    assert_reached(&reached);
}

#[test]
#[ignore = "long store model campaign"]
fn long_a_store_holds_what_was_written_through_panics_crashes_and_other_options() {
    let mut reached = Reached::new();
    for seed in 100..110 {
        play(campaign_seed(seed), (8, 250), 1024, true, &mut reached);
    }
    for seed in 200..203 {
        let max_key = crate::block::MAX_KEY_LEN;
        play(campaign_seed(seed), (5, 150), max_key, true, &mut reached);
    }
    assert_reached(&reached);
}

#[test]
fn a_cut_moves_during_a_fold_and_survives_reopening() {
    let scratch = Scratch::new("moving-cut");
    let options = Options {
        background_threads: 1,
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine.ks();
    let rows = fresh_rows(&engine, &ks, &RowForm::Mixed);
    let mut batch = WriteBatch::new();
    for (key, value) in &rows {
        batch.put(&ks, key, value);
    }
    let pool = &engine.core.waves;
    pool.freeze_time();
    engine.ingest_sorted(&batch).unwrap();
    let context = engine.core.read_shared().keyspaces[&ks.id()]
        .dictionaries
        .clone();
    let clean = |active: &crate::run::Dictionaries| {
        let pic = pool.picture(ks.id()).unwrap();
        assert!(
            pic.stale_dict_stripes(active)
                .iter()
                .all(|&(_, bytes)| bytes == 0)
        );
    };
    clean(&context.current());
    let active = crate::run::Dictionaries::alternating(
        None,
        context.current().iter().next().cloned(),
        vec![b"2001".to_vec()],
    )
    .unwrap();
    let built = engine.core.hooks.after_build.stop();
    engine.ingest_sorted(&batch).unwrap();
    thread::scope(|s| {
        s.spawn(|| pool.tidy(&engine.core));
        built.reached();
        context.state.lock().unwrap().current = active.clone();
        engine
            .keyspace_with(
                ks.name(),
                KeyspaceOptions::default().prefix_filter(PrefixFilter::Prefix(1)),
            )
            .unwrap();
        check_rows(&mut engine.reader(), &ks, &rows);
        built.release();
    });
    clean(&active);
    check_rows(&mut engine.reader(), &ks, &rows);
    engine.checkpoint_to(&scratch.0).unwrap();
    drop(ks);
    engine.close().unwrap();
    let reopened = Engine::open(&scratch.0, options).unwrap();
    let ks = reopened.ks();
    reopened.core.waves.tidy(&reopened.core);
    assert!(
        reopened.core.read_shared().keyspaces[&ks.id()]
            .dictionaries
            .current()
            .same(&active)
    );
    check_rows(&mut reopened.reader(), &ks, &rows);
    assert_eq!(reopened.checkpoint_to(&scratch.0).unwrap().runs_written, 0);
}
