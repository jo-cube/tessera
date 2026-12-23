use super::super::planner::{Flushed, Limits, Planner, Writers};
use super::super::read::End;
use super::*;
use crate::block::{Record, Value};
use crate::run::{
    Codec, MergeWorkspace, RunBuilder, TARGET_BLOCK_COMPRESSED, input_len, waiting::values::Flush,
};
use crate::test_support::Rng;
use read::{Point, Scan};
use std::collections::{BTreeMap, BTreeSet};

// Exercise saved jobs whose last cut was repeated to fill every requested slot.
thread_local! {
    pub(super) static REPEAT_CUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

type Records = BTreeMap<u32, (u64, Option<Vec<u8>>)>;

fn records(data: &Records) -> impl Iterator<Item = ([u8; 4], Value<'_>)> {
    data.iter().map(|(key, (_, value))| {
        let value = value.as_deref().map_or(Value::Tombstone, Value::Bytes);
        (key.to_be_bytes(), value)
    })
}

fn packed(pool: &ChunkPool, data: &Records) -> Packed {
    let mut b = RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, pool);
    for (key, value) in records(data) {
        b.add_catalog(&key, value).unwrap();
    }
    b.finish()
}

fn waiting(pool: &ChunkPool, data: &Records) -> Stream {
    let rows: Vec<_> = records(data).collect();
    let rows = rows.iter().map(|(key, value)| (&key[..], *value));
    Flush::new(Codec::Zstd, None).file(pool, rows)
}

fn live(value: Value<'_>) -> Option<Vec<u8>> {
    match value {
        Value::Tombstone => None,
        Value::Bytes(v) => Some(v.to_vec()),
    }
}

fn check(pic: &Picture, model: &Records, start: u32) {
    let mut point = Point::default();
    for (&key, (s, v)) in model {
        let found = point.get(pic, &key.to_be_bytes()).unwrap();
        let got = found.and_then(|r| live(r.value));
        assert_eq!(&got, v, "point {key}, expected update {s}, {pic:?}");
    }
    assert!(point.get(pic, b"missing").unwrap().is_none());
    let mut workspace = MergeWorkspace::default();
    let mut spare = read::Scratch::default();
    let mut scan = Scan::new(
        pic,
        &start.to_be_bytes(),
        End::Range(std::ops::Bound::Unbounded),
        None,
        &mut workspace,
        &mut spare,
    )
    .unwrap();
    let mut want = model.range(start..).filter(|(_, (_, v))| v.is_some());
    let mut previous = None;
    while scan.advance().unwrap() {
        let (key, delete) = scan.head().unwrap();
        let key = u32::from_be_bytes(key.try_into().unwrap());
        assert!(previous.is_none_or(|p| p < key));
        previous = Some(key);
        let (s, v) = &model[&key];
        assert_eq!(
            v.is_none(),
            delete,
            "scan {key}, expected update {s}, {pic:?}"
        );
        if !delete {
            assert_eq!(*want.next().unwrap().0, key);
            let r = scan.record().unwrap();
            assert_eq!(r.key, key.to_be_bytes());
            assert_eq!(&live(r.value), v);
        }
    }
    assert!(want.next().is_none());
    assert!(!scan.advance().unwrap());
    assert!(scan.head().is_none());
}

const TABLE: u64 = 384;
const WORKERS: usize = 6;

struct Table {
    data: Records,
    ordered: bool,
    parts: BTreeMap<u32, Data>,
}

struct Model {
    pool: ChunkPool,
    limits: Limits,
    planner: Planner,
    keys: usize,
    padding: usize,
    catalog: Catalog,
    space: SpaceId,
    model: Records,
    pin: Option<(Arc<Picture>, Records)>,
    tables: BTreeMap<Id, Table>,
    flying: Vec<(Piece, Option<Output>)>,
    rng: Rng,
    partial: BTreeSet<Kind>,
    failed: BTreeSet<Kind>,
    sequence: u64,
}

impl Model {
    /// Unordered tables update `keys` keys with less than `padding` spare
    /// bytes each. Jobs are cut into intervals of at most `piece` bytes.
    fn new(seed: u64, keys: usize, padding: usize, piece: u64) -> Self {
        let pool = ChunkPool::new(0);
        let limits = Limits {
            tables: 4,
            slices: 2,
            wave: 14,
            runs: 24,
            stripes: 16,
            piece,
            ..Limits::new(TABLE, WORKERS)
        };
        let mut planner = Planner::new(limits);
        planner.add_space(1, &[]);
        planner.set_writers(1, Writers::Pressing);
        Self {
            catalog: Catalog::new(&pool, 1),
            pool,
            limits,
            planner,
            keys,
            padding,
            space: 1,
            model: Records::new(),
            pin: None,
            tables: BTreeMap::new(),
            flying: vec![],
            rng: Rng(seed),
            partial: BTreeSet::new(),
            failed: BTreeSet::new(),
            sequence: 0,
        }
    }

    fn write(&mut self, n: u32) {
        let ordered = n < 2 || n.is_multiple_of(19);
        let mut data = Records::new();
        for i in 0..16 {
            let k = if ordered {
                100 + n * 16 + i
            } else {
                self.rng.below(self.keys) as u32
            };
            self.sequence += 1;
            let v = (self.rng.below(4) != 0).then(|| {
                let mut bytes = self.sequence.to_be_bytes().to_vec();
                bytes.extend(vec![0; self.rng.below(self.padding)]);
                bytes
            });
            data.insert(k, (self.sequence, v));
        }
        let size = (records(&data))
            .map(|(key, value)| input_len(&key, value) as u64)
            .sum();
        let id = self.planner.add_table(size);
        self.tables.insert(
            id,
            Table {
                data,
                ordered,
                parts: BTreeMap::new(),
            },
        );
    }

    fn complete_flush(&mut self, p: Piece) {
        let table = self.tables.get_mut(&p.job).unwrap();
        let data: Records = table
            .data
            .iter()
            .enumerate()
            .filter(|(i, _)| i * p.of as usize / table.data.len() == p.index as usize)
            .map(|(_, (k, v))| (*k, v.clone()))
            .collect();
        if !data.is_empty() {
            let data = if table.ordered {
                Data::Packed(packed(&self.pool, &data))
            } else {
                Data::Waiting(waiting(&self.pool, &data))
            };
            table.parts.insert(p.index, data);
        }
        if !self.planner.finish_slice(p) {
            return;
        }
        let size = (records(&table.data))
            .map(|(key, value)| input_len(&key, value) as u64)
            .sum();
        let held = Flushed {
            space: self.space,
            size,
            waiting_cost: size / 16,
            records: 1,
            above: table.ordered,
        };
        for published in self.planner.flushed(p.job, vec![held]) {
            let table = self.tables.remove(&published.table).unwrap();
            let stripe = published.extended.first().map(|&(_, id)| id);
            let batch = Batch::from_data(&self.pool, table.parts.into_values());
            self.catalog
                .flush(self.space, published.table, stripe, batch)
                .unwrap();
            // The oracle retains original sequences even when publication
            // changes physical row order or an output loses its inputs.
            for (key, update) in table.data {
                if self.model.get(&key).is_none_or(|old| old.0 < update.0) {
                    self.model.insert(key, update);
                }
            }
            check(&self.catalog.current, &self.model, 0);
        }
    }

    fn claim(&mut self) {
        while self.flying.len() < WORKERS {
            let Some(mut p) = self.planner.claim() else {
                break;
            };
            let output = if p.kind == Kind::Flush {
                None
            } else {
                assert_eq!(self.planner.job_space(p.job), Some(self.space));
                if !self.catalog.active(p.job) {
                    let plan = self.planner.plan(p.job).unwrap().clone();
                    let prepared = self.catalog.current.prepare(&self.pool, p, plan).unwrap();
                    self.catalog
                        .install(&mut self.planner, &mut p, prepared)
                        .unwrap();
                    check(&self.catalog.current, &self.model, 0);
                }
                Some(self.catalog.take(p).unwrap().build(&self.pool).unwrap())
            };
            self.flying.push((p, output));
        }
    }

    fn step(&mut self) {
        let i = self.rng.below(self.flying.len());
        let (p, output) = self.flying.swap_remove(i);
        if self.failed.insert(p.kind) || self.rng.below(13) == 0 {
            self.planner.give_back(p);
            return;
        }
        if let Some(output) = output {
            let again = self.catalog.take(p).unwrap().build(&self.pool).unwrap();
            let (retired, finished) = self.catalog.finish(&mut self.planner, p, output).unwrap();
            assert!(matches!(
                self.catalog.finish(&mut self.planner, p, again),
                Err(Error::Stale)
            ));
            assert_eq!(finished.is_some(), self.planner.plan(p.job).is_none());
            if finished.is_none() {
                self.partial.insert(p.kind);
            }
            check(&retired, &self.model, 0);
        } else {
            self.complete_flush(p);
        }
        check(&self.catalog.current, &self.model, 0);
        // Deleted keys stay in the oracle, so its last key is the high key.
        let high = self.model.keys().next_back().map(|k| k.to_be_bytes());
        let high = high.as_ref().map(|k| k.as_slice());
        let saved = reload(&self.pool, self.limits, &self.planner, &self.catalog, high);
        check(&saved.expect("a state to resume").current, &self.model, 0);
        if let Some((pinned, map)) = &self.pin {
            check(pinned, map, self.rng.below(32) as u32);
        }
        if self.rng.below(5) == 0 {
            self.pin = Some((self.catalog.pin(), self.model.clone()));
        }
    }

    fn drive(&mut self, target: u32) {
        for n in 0..target {
            while self.planner.stop().is_some() {
                self.claim();
                self.step();
            }
            self.write(n);
            self.claim();
            if self.flying.len() >= 3 {
                self.step();
            }
        }
        self.planner.set_writers(self.space, Writers::Still);
        for _ in 0..1000 {
            self.claim();
            if self.flying.is_empty() {
                break;
            }
            self.step();
        }
        assert!(self.flying.is_empty() && self.catalog.jobs.is_empty() && self.tables.is_empty());
        assert!(
            self.catalog
                .current
                .rows
                .iter()
                .all(|r| r.form == Form::Stripe)
        );
    }

    fn drop_with_work(&mut self) {
        self.write(31);
        loop {
            self.claim();
            if self.flying.iter().any(|(_, o)| o.is_some()) {
                break;
            }
            self.step();
        }
        let old = self.catalog.pin();
        self.planner.drop_space(self.space);
        self.space += 1;
        self.planner.add_space(self.space, &[]);
        self.catalog = Catalog::new(&self.pool, self.space);
        for (piece, out) in self.flying.drain(..) {
            let output = out.unwrap();
            assert!(!self.planner.finish(piece, output.size, 0));
            assert!(matches!(self.catalog.apply(output), Err(Error::Stale)));
        }
        check(&old, &self.model, 0);
        self.model.clear();
        check(&self.catalog.current, &self.model, 0);
    }
}

/// What recovery makes of the planner and the only catalog it schedules.
fn reload(
    pool: &ChunkPool,
    limits: Limits,
    planner: &Planner,
    catalog: &Catalog,
    high: Option<&[u8]>,
) -> Option<Catalog> {
    use crate::persist::{Decoder, Encoder};
    let space = catalog.current.space;
    let mut saved = Encoder::default();
    planner.save_space(space, &mut saved);
    catalog.save_jobs(planner, &mut saved);
    let (mut runs, mut objects) = (vec![], BTreeMap::new());
    catalog
        .current
        .save_files(&mut saved, &mut runs, &mut objects);
    let mut keys = objects
        .into_iter()
        .filter_map(|(id, object)| match object {
            waiting::persist::Object::Keys(keys) => Some((id, keys)),
            waiting::persist::Object::Pages(_) => None,
        })
        .collect();
    let mut reader = Planner::new(limits);
    reader.start_at(planner.watermark())?;
    let mut input = Decoder(&saved.0);
    let restored = Catalog::restore(pool, space, &mut reader, &mut input, runs, &mut keys, high)?;
    let (tables, bytes) = planner.wave_progress();
    reader.check_restored(tables, bytes)?;
    (input.0.is_empty() && keys.is_empty()).then_some(restored)
}

#[test]
fn partial_jobs_and_retries_preserve_current_pinned_and_saved_maps() {
    // Three keys and small pieces often yield fewer intervals than requested.
    for (keys, padding, piece) in [(80, 10, u64::MAX), (3, 100, 200)] {
        let mut model = Model::new(0x1234, keys, padding, piece);
        model.drive(66);
        assert_eq!(
            model.partial,
            BTreeSet::from([Kind::Merge, Kind::Gather, Kind::Fold])
        );
        assert_eq!(model.failed.len(), 4);
        model.drop_with_work();
        let ledger = model.pool.ledger().clone();
        drop(model);
        assert_eq!(ledger.used(), 0);
    }
}

fn piece(job: Id, kind: Kind, of: u32) -> Piece {
    Piece {
        job,
        kind,
        index: 0,
        of,
    }
}

impl Picture {
    fn prepare_rows(
        &self,
        pool: &ChunkPool,
        piece: Piece,
        ids: &[Id],
        bottom: bool,
    ) -> Result<Prepared, Error> {
        let plan = Arc::new(Plan {
            id: piece.job,
            space: self.space,
            kind: piece.kind,
            inputs: ids.to_vec(),
            bottom: bottom && piece.kind != Kind::Merge,
        });
        self.prepare(pool, piece, plan)
    }
}

// Catalog-only tests supply the same last-piece decision without a scheduler.
impl Catalog {
    fn apply(&mut self, output: Output) -> Result<(Arc<Picture>, Option<Active>), Error> {
        let active = self
            .jobs
            .iter()
            .find(|a| Arc::ptr_eq(&a.job, &output.job))
            .ok_or(Error::Stale)?;
        let last = active.done.iter().filter(|d| !**d).nth(1).is_none();
        self.exchange(output, last)
    }
}

fn start(c: &mut Catalog, pool: &ChunkPool, p: Piece, ids: &[Id], bottom: bool) {
    let prepared = c.current.prepare_rows(pool, p, ids, bottom).unwrap();
    c.begin(prepared).unwrap();
}

fn finish(c: &mut Catalog, pool: &ChunkPool, p: Piece) -> usize {
    let out = c.take(p).unwrap().build(pool).unwrap();
    let before = super::super::pages::page_count();
    c.apply(out).unwrap();
    super::super::pages::page_count() - before
}

fn data(keys: impl Iterator<Item = u32>, seq: u64) -> Records {
    keys.map(|k| (k, (seq, Some(vec![k as u8 ^ seq as u8; 128]))))
        .collect()
}

/// Stripes with the same rows and the fold that joins them, claimed.
struct Folding {
    pool: ChunkPool,
    limits: Limits,
    planner: Planner,
    catalog: Catalog,
    piece: Piece,
}

impl Folding {
    fn new(rows: &Records, stripes: usize) -> Self {
        let pool = ChunkPool::new(0);
        let limits = Limits::new(4096, 1);
        let mut catalog = Catalog::new(&pool, 1);
        let mut planner = Planner::new(limits);
        let run = packed(&pool, rows);
        for id in planner.add_space(1, &vec![run.logical_len() as u64; stripes]) {
            catalog
                .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
                .unwrap();
        }
        planner.set_writers(1, Writers::Still);
        let piece = planner.claim().unwrap();
        assert_eq!(piece.kind, Kind::Fold);
        Self {
            pool,
            limits,
            planner,
            catalog,
            piece,
        }
    }

    fn prepare(&self) -> Prepared {
        let plan = self.planner.plan(self.piece.job).unwrap().clone();
        let current = &self.catalog.current;
        current.prepare(&self.pool, self.piece, plan).unwrap()
    }

    fn start(&mut self) {
        let prepared = self.prepare();
        self.catalog
            .install(&mut self.planner, &mut self.piece, prepared)
            .unwrap();
    }

    fn build(&self, piece: Piece) -> Output {
        self.catalog.take(piece).unwrap().build(&self.pool).unwrap()
    }

    fn finish(&mut self, piece: Piece) -> Option<Active> {
        let output = self.build(piece);
        let done = self.catalog.finish(&mut self.planner, piece, output);
        done.unwrap().1
    }

    /// What a store opened from a checkpoint of this state would hold.
    fn reopened(&self) -> Option<Catalog> {
        let high = Some(&[255][..]);
        reload(&self.pool, self.limits, &self.planner, &self.catalog, high)
    }

    fn reopens(&self) -> bool {
        self.reopened().is_some()
    }
}

#[test]
fn a_small_delete_charges_the_old_value_and_each_retained_marker() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let old = packed(&pool, &data(0..3, 1));
    c.flush(1, 1, Some(1), Batch::packed(&pool, vec![old]))
        .unwrap();
    let markers = (0..3).map(|i| (i, (2, None))).collect();
    c.flush(
        1,
        2,
        None,
        Batch::waiting(&pool, vec![waiting(&pool, &markers)]),
    )
    .unwrap();
    let p = piece(3, Kind::Gather, 1);
    start(&mut c, &pool, p, &[2], false);
    let output = c.take(p).unwrap().build(&pool).unwrap();
    let marker = input_len(&[0; 4], Value::Tombstone) as u64;
    let old = input_len(&[0; 4], Value::Bytes(&[0; 128])) as u64;
    assert_eq!(output.replaced, 3 * (marker + old));
}

#[test]
fn alternating_stripes_keep_both_decoded_blocks() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let bottom = packed(&pool, &data(0..64, 1));
    c.flush(1, 1, Some(1), Batch::packed(&pool, vec![bottom]))
        .unwrap();
    let top = waiting(&pool, &data((1..64).step_by(2), 2));
    c.flush(1, 2, None, Batch::waiting(&pool, vec![top]))
        .unwrap();
    let gather = piece(3, Kind::Gather, 1);
    start(&mut c, &pool, gather, &[2], false);
    finish(&mut c, &pool, gather);
    let mut point = Point::default();
    for i in 0..16u32 {
        let key = (i % 2).to_be_bytes();
        let found = point.get(&c.current, &key).unwrap().unwrap();
        // The newer stripe has the odd key.
        let value = [[1; 128], [3; 128]][i as usize % 2];
        assert_eq!(found.value, Value::Bytes(&value));
    }
    assert_eq!(point.loads().0, 2);
}

#[test]
fn stale_roots_and_missing_inputs_are_refused() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let batch = |key| Batch::packed(&pool, vec![packed(&pool, &data(std::iter::once(key), 1))]);
    c.flush(1, 1, Some(1), batch(0)).unwrap();
    let p = piece(4, Kind::Fold, 2);
    let old = c.current.prepare_rows(&pool, p, &[1], true).unwrap();
    c.flush(1, 2, Some(1), batch(1)).unwrap();
    assert!(matches!(c.begin(old), Err(Error::Stale)));
    assert!(matches!(
        c.flush(1, 3, Some(9), batch(2)),
        Err(Error::Stale)
    ));
    assert!(matches!(
        c.flush(1, 3, Some(1), batch(1)),
        Err(Error::Stale)
    ));
    assert!(matches!(
        c.current.prepare_rows(&pool, p, &[2], true),
        Err(Error::Stale)
    ));
    let stale = c.current.prepare_rows(&pool, p, &[1], true).unwrap();
    start(&mut c, &pool, p, &[1], true);
    finish(&mut c, &pool, p);
    finish(&mut c, &pool, Piece { index: 1, ..p });
    assert!(matches!(c.begin(stale), Err(Error::Stale)));
    check(&c.current, &data(0..2, 1), 0);
}

#[test]
fn taking_intervals_out_leaves_exactly_the_other_records() {
    let pool = ChunkPool::new(0);
    // Every cut is below, at or between keys, and at either end of a file.
    let files: [&[u32]; 3] = [&[1, 3, 5], &[7], &[9, 11, 13]];
    let key = |k: u32| k.to_be_bytes();
    for form in [Form::Waiting, Form::Stripe] {
        let build = |keys: &&[u32]| {
            let data = data(keys.iter().copied(), 1);
            if form == Form::Waiting {
                Data::Waiting(waiting(&pool, &data))
            } else {
                Data::Packed(packed(&pool, &data))
            }
        };
        let whole = Batch::from_data(&pool, files.iter().map(build));
        // Any two disjoint intervals, the upper or the lower one first.
        for n in 0..15usize.pow(4) {
            let [a, b, c, d] = [0, 1, 2, 3].map(|i| (n / 15usize.pow(i) % 15) as u32);
            if a >= b || c >= d || (b > c && d > a) {
                continue;
            }
            let mut row = Row {
                id: 1,
                form,
                owner: None,
                files: whole.0.clone(),
                start: 0,
            };
            // Workers look up what surrounds an interval before either ends.
            let cuts = [(a, b), (c, d)].map(|(lo, hi)| (key(lo), key(hi)));
            let spans = cuts.each_ref().map(|(lo, hi)| Span { lo, hi: Some(hi) });
            let found = spans.map(|span| {
                let files = row.files.range(row.touched(span)).cloned();
                build::edges(
                    &files.collect::<Vec<_>>(),
                    span,
                    &mut crate::run::ReadWorkspace::default(),
                )
                .unwrap()
            });
            for (span, edges) in spans.iter().zip(&found) {
                row.clear(*span, edges);
            }
            let left = files.concat().into_iter();
            let left = left.filter(|k| !(a..b).contains(k) && !(c..d).contains(k));
            let left = data(left, 1);
            let picture = Picture::new(pool.ledger(), 1, 0, vec![row]);
            check(&picture, &left, 0);
            let mut scratch = MergeWorkspace::default();
            let mut spare = read::Scratch::default();
            let mut scan = Scan::new(
                &picture,
                &[],
                End::Range(std::ops::Bound::Unbounded),
                None,
                &mut scratch,
                &mut spare,
            )
            .unwrap();
            let mut seen = 0;
            while scan.advance().unwrap() {
                seen += 1;
            }
            assert_eq!(seen, left.len());
            for k in files.concat().into_iter().filter(|k| !left.contains_key(k)) {
                let found = Point::default().get(&picture, &key(k)).unwrap().is_some();
                assert!(!found, "{k} without {a}..{b} and {c}..{d}");
            }
        }
    }
}

#[test]
fn empty_intervals_finish_once() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let rows = [&b""[..], b"m", b"z"].map(|key| (key, Value::Bytes(key)));
    let file = Flush::new(Codec::None, None).file(&pool, rows);
    c.flush(1, 1, None, Batch::waiting(&pool, vec![file]))
        .unwrap();
    let p = piece(2, Kind::Gather, 17);
    REPEAT_CUT.set(true);
    start(&mut c, &pool, p, &[1], true);
    let mut nonempty = 0;
    for index in (0..17).rev() {
        let p = Piece { index, ..p };
        let output = c.take(p).unwrap().build(&pool).unwrap();
        nonempty += usize::from(output.size > 0);
        finish(&mut c, &pool, p);
        assert!(matches!(c.take(p), Err(Error::Stale)));
        for (key, value) in rows {
            let mut point = Point::default();
            let found = point.get(&c.current, key).unwrap().unwrap();
            assert_eq!(found.value, value);
        }
    }
    assert_eq!(nonempty, rows.len());
}

#[test]
fn damaged_values_fail_at_the_first_use_and_poison_the_scan() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let mut file = waiting(&pool, &data(0..80, 1));
    assert!(Arc::get_mut(&mut file).unwrap().damage_value());
    c.flush(1, 1, None, Batch::waiting(&pool, vec![file]))
        .unwrap();
    assert!(
        Point::default()
            .get(&c.current, &0u32.to_be_bytes())
            .is_err()
    );
    let mut scratch = MergeWorkspace::default();
    let mut spare = read::Scratch::default();
    let mut scan = Scan::new(
        &c.current,
        &[],
        End::Range(std::ops::Bound::Unbounded),
        None,
        &mut scratch,
        &mut spare,
    )
    .unwrap();
    assert!(scan.advance().unwrap());
    assert!(scan.record().is_err());
    assert!(scan.advance().is_err());
    let mut c = Catalog::new(&pool, 2);
    let run = packed(&pool, &data(0..80, 1)).damaged_at(9);
    c.flush(2, 1, Some(1), Batch::packed(&pool, vec![run]))
        .unwrap();
    assert!(
        Point::default()
            .get(&c.current, &0u32.to_be_bytes())
            .is_err()
    );
    let p = piece(2, Kind::Fold, 16);
    assert!(matches!(
        c.current.prepare_rows(&pool, p, &[1], true),
        Err(Error::Data(waiting::Error::Read(_)))
    ));
}

#[test]
fn a_fold_releases_files_when_the_last_view_leaves() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let runs: Vec<_> = (0..32)
        .map(|i| packed(&pool, &data(i * 10..i * 10 + 10, 1)))
        .collect();
    let handles: Vec<_> = runs.iter().map(|r| r.retirement()).collect();
    c.flush(1, 1, Some(1), Batch::packed(&pool, runs)).unwrap();
    let pin = c.pin();
    let p = piece(2, Kind::Fold, 5);
    start(&mut c, &pool, p, &[1], true);
    finish(&mut c, &pool, p);
    assert!(handles[0].upgrade().is_some());
    drop(pin);
    assert!(handles[0].upgrade().is_none());
    assert!(handles[31].upgrade().is_some());
    for index in 1..p.of {
        finish(&mut c, &pool, Piece { index, ..p });
    }
    assert!(handles.iter().all(|h| h.upgrade().is_none()));
    drop(c);
    assert_eq!(pool.ledger().used(), 0);
}

mod counts;
mod pictures;
mod start;

#[test]
fn newer_gathers_win_across_deletes_extensions_and_overlapping_folds() {
    overlapping_folds(false);
    overlapping_folds(true);
}

fn overlapping_folds(oversized: bool) {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let mut oracle = Records::new();
    let mut pins = vec![];
    for id in 1..=4 {
        let mut rows = if id == 4 {
            data(128..132, id)
        } else {
            data(0..96, id)
        };
        if oversized && id <= 3 {
            for k in [0, 1] {
                rows.insert(k, (id, Some(vec![id as u8; 100_000])));
            }
        }
        if id == 2 || id == 3 {
            for (&key, (_, value)) in &mut rows {
                if key % if id == 2 { 2 } else { 3 } == 0 {
                    *value = None;
                }
            }
        }
        let batch = if id == 1 || id == 4 {
            Batch::packed(&pool, vec![packed(&pool, &rows)])
        } else {
            Batch::waiting(&pool, vec![waiting(&pool, &rows)])
        };
        c.flush(1, id, (id == 1 || id == 4).then_some(1), batch)
            .unwrap();
        for (k, update) in rows {
            if oracle.get(&k).is_none_or(|old| old.0 < update.0) {
                oracle.insert(k, update);
            }
        }
        check(&c.current, &oracle, 0);
        pins.push((c.pin(), oracle.clone()));
    }
    // The later gather finishes first, then the two packed outputs fold
    // above a still older stripe. Its tombstones must survive that fold.
    for (id, kind, inputs, bottom) in [
        (5, Kind::Gather, [3].as_slice(), false),
        (6, Kind::Gather, &[2], false),
        (7, Kind::Fold, &[6, 5], false),
        (8, Kind::Fold, &[1, 7], true),
    ] {
        // A preceding piece can leave a sliced view. Use a single
        // bottom piece to exercise copying from whole input files.
        let copy = oversized && bottom;
        let order = if copy { &[0][..] } else { &[2, 0, 3, 1][..] };
        let job = piece(id, kind, order.len() as u32);
        start(&mut c, &pool, job, inputs, bottom);
        for &index in order {
            let part = Piece { index, ..job };
            if copy {
                let out = c
                    .take(part)
                    .unwrap()
                    .build_with(
                        &pool,
                        &mut Scratch::default(),
                        crate::PrefixFilter::None,
                        || {
                            let mut b =
                                RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, &pool);
                            b.limit_filter_build_bytes(0);
                            b
                        },
                    )
                    .unwrap();
                c.apply(out).unwrap();
            } else {
                finish(&mut c, &pool, part);
            }
            check(&c.current, &oracle, 0);
        }
    }
    if oversized {
        // Only the newest value of key 1 survives. Key 0 was deleted.
        assert_eq!(pool.counters().blocks_reused, 1);
    }
    for (pin, expected) in pins {
        check(&pin, &expected, 0);
    }
}

#[test]
fn scan_bounds_stop_both_kinds_of_rows_before_later_damage() {
    use std::ops::Bound::{Excluded, Included};
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let broken = packed(&pool, &data(20..80, 1)).damaged_at(9);
    c.flush(1, 1, Some(1), Batch::packed(&pool, vec![broken]))
        .unwrap();
    let deletes = (0..100).map(|i| (i, (2, None))).collect();
    c.flush(
        1,
        2,
        None,
        Batch::waiting(&pool, vec![waiting(&pool, &deletes)]),
    )
    .unwrap();
    let mut workspace = MergeWorkspace::default();
    let mut spare = read::Scratch::default();
    let key = 5u32.to_be_bytes();
    for (end, count) in [
        (End::Range(Excluded(&key)), 0),
        (End::Range(Included(&key)), 1),
        (End::Prefix(&key), 1),
    ] {
        let mut scan = Scan::new(&c.current, &key, end, None, &mut workspace, &mut spare).unwrap();
        for _ in 0..count {
            assert!(scan.advance().unwrap());
            assert_eq!(scan.head(), Some((&key[..], true)));
        }
        assert!(!scan.advance().unwrap());
        assert!(scan.head().is_none());
    }
}

#[test]
fn a_fold_counts_only_the_keys_left_after_the_first_interval() {
    let pool = ChunkPool::new(0);
    let mut catalog = Catalog::new(&pool, 1);
    let rows = data(0..128, 1);
    let mut builder = RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, &pool);
    builder.limit_filter_build_bytes(0);
    for (key, value) in records(&rows) {
        builder.add_catalog(&key, value).unwrap();
    }
    let run = builder.finish();
    let input = run.logical_len() as u64;
    catalog
        .flush(1, 1, Some(1), Batch::packed(&pool, vec![run]))
        .unwrap();
    let p = piece(2, Kind::Fold, 2);
    start(&mut catalog, &pool, p, &[1], true);
    let mut output = 0;
    for index in 0..2 {
        let built = catalog
            .take(Piece { index, ..p })
            .unwrap()
            .build(&pool)
            .unwrap();
        assert!(built.size > 0);
        output += built.size;
        catalog.apply(built).unwrap();
        check(&catalog.current, &rows, 0);
    }
    assert_eq!(output, input);
}

#[test]
fn recovery_checks_stripe_sizes_and_partial_output_against_the_files() {
    let limits = Limits::new(4096, 1);
    for (fold, wrong) in [(true, false), (true, true), (false, false), (false, true)] {
        let pool = ChunkPool::new(0);
        let mut catalog = Catalog::new(&pool, 1);
        let run = packed(&pool, &data(0..128, 1));
        let size = run.logical_len() as u64;
        let mut planner = Planner::new(limits);
        let sizes = if fold {
            vec![size, size]
        } else {
            vec![size - u64::from(wrong)]
        };
        let ids = planner.add_space(1, &sizes);
        for &id in &ids {
            catalog
                .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
                .unwrap();
        }
        if fold {
            planner.set_writers(1, Writers::Still);
            let p = planner.claim().unwrap();
            assert!(p.of > 1);
            start(&mut catalog, &pool, p, &ids, true);
            let built = catalog.take(p).unwrap().build(&pool).unwrap();
            assert!(built.size > 0);
            planner.finish(p, built.size - u64::from(wrong), 0);
            catalog.apply(built).unwrap();
        }
        let restored = reload(&pool, limits, &planner, &catalog, Some(&[255]));
        assert_eq!(restored.is_some(), !wrong, "fold {fold}, wrong {wrong}");
    }
}

/// A job starts with cuts at keys above its lowest one, each once.
#[test]
fn recovery_refuses_cuts_that_do_not_rise() {
    let mut fold = Folding::new(&data(0..128, 1), 2);
    fold.start();
    assert!(fold.reopens());
    let cuts = fold.catalog.jobs[0].job.cuts.clone();
    assert!(cuts.len() >= 2);
    for (at, cut) in [(0, vec![]), (0, cuts[1].clone()), (1, cuts[0].clone())] {
        let job = Arc::get_mut(&mut fold.catalog.jobs[0].job).unwrap();
        let old = std::mem::replace(&mut job.cuts[at], cut);
        assert!(!fold.reopens(), "cut {at}");
        Arc::get_mut(&mut fold.catalog.jobs[0].job).unwrap().cuts[at] = old;
    }
    assert!(fold.reopens());
}

/// Inputs lie in the unfinished intervals and outputs in the others.
#[test]
fn recovery_refuses_files_on_the_wrong_side_of_the_frontier() {
    let mut fold = Folding::new(&data(0..128, 1), 2);
    fold.start();
    fold.finish(fold.piece);
    assert!(fold.reopens());
    assert_eq!(*fold.catalog.jobs[0].done, [true, false, false]);
    for done in [
        [false, false, false],
        [true, true, false],
        [false, true, false],
    ] {
        fold.catalog.jobs[0].done.copy_from_slice(&done);
        assert!(!fold.reopens(), "{done:?}");
    }
}

#[test]
fn a_partial_single_stripe_fold_can_only_resume_at_the_bottom() {
    let pool = ChunkPool::new(0);
    let limits = Limits::new(4096, 1);
    let mut catalog = Catalog::new(&pool, 1);
    let mut planner = Planner::new(limits);
    let run = packed(&pool, &data(0..128, 1));
    let size = run.logical_len() as u64;
    let ids = planner.add_space(1, &[size]);
    catalog
        .flush(1, ids[0], None, Batch::packed(&pool, vec![run]))
        .unwrap();
    planner.set_stale(1, &[(ids[0], 1)]);
    planner.set_writers(1, Writers::Still);
    planner.pay_idle(1, size);
    let p = planner.claim().unwrap();
    assert_eq!(p.kind, Kind::Fold);
    assert!(p.of > 1);
    start(&mut catalog, &pool, p, &ids, true);
    let built = catalog.take(p).unwrap().build(&pool).unwrap();
    planner.finish(p, built.size, 0);
    catalog.apply(built).unwrap();
    assert!(catalog.current.rows[0].files[0].run().slice().is_some());
    let opens = |c: &Catalog| reload(&pool, limits, &planner, c, Some(&[255])).is_some();
    assert!(opens(&catalog));
    let job = Arc::get_mut(&mut catalog.jobs[0].job).unwrap();
    Arc::get_mut(&mut job.plan).unwrap().bottom = false;
    assert!(!opens(&catalog));
}

#[test]
fn recovery_refuses_a_fold_output_that_breaks_the_stripe_prefix() {
    let pool = ChunkPool::new(0);
    let limits = Limits::new(4096, 1);
    let mut catalog = Catalog::new(&pool, 1);
    let mut planner = Planner::new(limits);
    let run = packed(&pool, &data(0..128, 1));
    let ids = planner.add_space(1, &[run.logical_len() as u64; 2]);
    for &id in &ids {
        catalog
            .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
            .unwrap();
    }
    planner.set_writers(1, Writers::Still);
    let p = planner.claim().unwrap();
    start(&mut catalog, &pool, p, &ids, true);
    let opens = |c: &Catalog| reload(&pool, limits, &planner, c, Some(&[255])).is_some();
    assert!(opens(&catalog));
    Arc::get_mut(&mut catalog.current).unwrap().rows[2].form = Form::Gathered;
    assert!(!opens(&catalog));
}

#[test]
fn an_oversized_piece_leaves_both_sides_ready_to_retry() {
    let pool = ChunkPool::new(0);
    let mut planner = Planner::new(Limits::new(4096, 1));
    let mut catalog = Catalog::new(&pool, 1);
    let run = packed(&pool, &data(0..128, 1));
    let size = run.logical_len() as u64;
    for id in planner.add_space(1, &[size, size]) {
        catalog
            .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
            .unwrap();
    }
    planner.set_writers(1, Writers::Still);
    let first = planner.claim().unwrap();
    let plan = planner.plan(first.job).unwrap().clone();
    let prepared = catalog.current.prepare(&pool, first, plan).unwrap();
    catalog.begin(prepared).unwrap();
    let output = catalog.take(first).unwrap().build(&pool).unwrap();
    assert!(output.size > 0);
    catalog.finish(&mut planner, first, output).unwrap();
    let next = planner.claim().unwrap();
    let pin = catalog.pin();
    for size in [size * 2, u64::MAX] {
        let mut output = catalog.take(next).unwrap().build(&pool).unwrap();
        output.size = size;
        assert!(matches!(
            catalog.finish(&mut planner, next, output),
            Err(Error::Stale)
        ));
        assert!(Arc::ptr_eq(&pin, &catalog.pin()));
    }
    planner.give_back(next);
    assert_eq!(planner.claim(), Some(next));
    let output = catalog.take(next).unwrap().build(&pool).unwrap();
    catalog.finish(&mut planner, next, output).unwrap();
    check(&catalog.current, &data(0..128, 1), 0);
}

#[test]
fn a_retry_and_a_checkpoint_use_the_installed_count_of_distinct_intervals() {
    let pool = ChunkPool::new(0);
    let limits = Limits::new(4096, 1);
    for keys in 1..=2 {
        let mut catalog = Catalog::new(&pool, 1);
        let mut planner = Planner::new(limits);
        let rows: Records = (0..keys)
            .map(|k| (k, (1, Some(vec![7; 30000 / keys as usize]))))
            .collect();
        let run = packed(&pool, &rows);
        for id in planner.add_space(1, &[run.logical_len() as u64; 2]) {
            catalog
                .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
                .unwrap();
        }
        planner.set_writers(1, Writers::Still);
        let request = planner.claim().unwrap();
        assert_eq!(request.of, 4);
        planner.preparing(request, true);
        assert!(planner.claim().is_none());
        let plan = planner.plan(request.job).unwrap().clone();
        let prepared = catalog.current.prepare(&pool, request, plan).unwrap();
        let mut first = request;
        catalog.install(&mut planner, &mut first, prepared).unwrap();
        assert_eq!(first.of, keys);
        // The pool returns the original claim if this worker fails.
        planner.give_back(request);
        assert_eq!(planner.claim(), Some(first));
        if keys == 2 {
            let next = planner.claim().unwrap();
            assert_eq!(next, Piece { index: 1, ..first });
            let out = catalog.take(next).unwrap().build(&pool).unwrap();
            catalog.finish(&mut planner, next, out).unwrap();
        }
        assert!(planner.claim().is_none());
        let saved = reload(&pool, limits, &planner, &catalog, Some(&[255])).unwrap();
        check(&saved.current, &rows, 0);
        assert_eq!(saved.jobs[0].done.len(), keys as usize);
        let out = catalog.take(first).unwrap().build(&pool).unwrap();
        assert!(
            catalog
                .finish(&mut planner, first, out)
                .unwrap()
                .1
                .is_some()
        );
        assert!(planner.idle());
        check(&catalog.current, &rows, 0);
    }
}

#[test]
fn an_extension_during_a_fold_starts_a_stripe_that_can_grow() {
    let pool = ChunkPool::new(0);
    let limits = Limits::new(4096, 1);
    let mut planner = Planner::new(limits);
    let mut catalog = Catalog::new(&pool, 1);
    let mut model = data(0..128, 1);
    let run = packed(&pool, &model);
    for id in planner.add_space(1, &[run.logical_len() as u64; 2]) {
        catalog
            .flush(1, id, None, Batch::packed(&pool, vec![run.clone()]))
            .unwrap();
    }
    planner.set_writers(1, Writers::Still);
    let mut piece = planner.claim().unwrap();
    assert_eq!(piece.kind, Kind::Fold);
    let plan = planner.plan(piece.job).unwrap().clone();
    let mut prepared = Some(catalog.current.prepare(&pool, piece, plan).unwrap());
    let before = catalog.pin();
    let mut stripe = None;
    // First while the worker holds the original roots, then with a visible output.
    for key in [128, 129] {
        let extra = data(key..key + 1, 2);
        let batch = Batch::packed(&pool, vec![packed(&pool, &extra)]);
        let (table, target) = planner.ingest(1, batch.report(1).0.size, true);
        assert_eq!(target, Some(*stripe.get_or_insert(table)));
        catalog.flush(1, table, target, batch).unwrap();
        model.extend(extra);
        if let Some(prepared) = prepared.take() {
            catalog.install(&mut planner, &mut piece, prepared).unwrap();
            let output = catalog.take(piece).unwrap().build(&pool).unwrap();
            assert!(
                catalog
                    .finish(&mut planner, piece, output)
                    .unwrap()
                    .1
                    .is_none()
            );
        }
        let saved = reload(&pool, limits, &planner, &catalog, Some(&[255])).unwrap();
        check(&saved.current, &model, 0);
    }
    check(&before, &data(0..128, 1), 0);
    while planner.plan(piece.job).is_some() {
        let p = planner.claim().unwrap();
        let output = catalog.take(p).unwrap().build(&pool).unwrap();
        catalog.finish(&mut planner, p, output).unwrap();
    }
    check(&catalog.current, &model, 0);
}
