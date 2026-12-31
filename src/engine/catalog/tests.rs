use super::super::planner::{Flushed, Limits, Planner, Writers};
use super::super::read::End;
use super::*;
use crate::block::Value;
use crate::memtable::Record;
use crate::run::{
    Codec, MergeWorkspace, RunBuilder, TARGET_BLOCK_COMPRESSED, input_len, waiting::values::Flush,
};
use crate::test_support::Rng;
use read::{Point, Scan};
use std::collections::{BTreeMap, BTreeSet};

mod counts;
mod pictures;
mod start;

impl Batch {
    pub(in crate::engine) fn waiting(pool: &ChunkPool, files: Vec<Stream>) -> Self {
        assert!(files.iter().all(|f| f.n > 0));
        Self::from_data(pool, files.into_iter().map(Data::Waiting))
    }

    pub(in crate::engine) fn packed(pool: &ChunkPool, files: Vec<Packed>) -> Self {
        assert!(files.iter().all(|f| f.key_range().is_some()));
        Self::from_data(pool, files.into_iter().map(Data::Packed))
    }
}

impl Picture {
    pub(in crate::engine) fn filtered_files(&self) -> Vec<(bool, usize)> {
        self.rows
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let n = r
                    .files
                    .iter()
                    .filter(|f| match &f.data {
                        Data::Packed(run) => run.filter().is_some(),
                        Data::Waiting(_) => false,
                    })
                    .count();
                (i == 0, n)
            })
            .collect()
    }
}

impl Catalog {
    pub(in crate::engine) fn damage_largest_run(&mut self) {
        let mut rows = self.current.rows.clone();
        let (len, row, at) = rows
            .iter()
            .enumerate()
            .flat_map(|(row, r)| {
                r.files
                    .iter()
                    .enumerate()
                    .filter_map(move |(at, file)| match &file.data {
                        Data::Packed(run) => Some((run.stored_len(), row, at)),
                        Data::Waiting(_) => None,
                    })
            })
            .max()
            .expect("a packed run");
        let files = &mut rows[row].files;
        let damaged = files[at].run().damaged_at(len / 2);
        files.set(
            at,
            File::new(self.current._charge.ledger(), Data::Packed(damaged)),
        );
        self.publish(self.current.generation, rows);
    }
}

impl Work {
    pub(in crate::engine) fn build(self, pool: &ChunkPool) -> Result<Output, waiting::Error> {
        let mut scratch = Scratch::default();
        self.build_with(
            pool,
            &mut scratch,
            crate::PrefixFilter::None,
            &Default::default(),
            |_| {
                RunBuilder::in_pool(
                    crate::run::Codec::Zstd,
                    crate::run::TARGET_BLOCK_COMPRESSED,
                    pool,
                )
            },
        )
    }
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
        b.add(&key, value).unwrap();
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
        let found = point.lookup(pic, &key.to_be_bytes(), None).unwrap();
        let got = found.and_then(live);
        assert_eq!(&got, v, "point {key}, expected update {s}, {pic:?}");
    }
    assert!(point.lookup(pic, b"missing", None).unwrap().is_none());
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
            saving: 0,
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
        self.install(prepared);
    }

    fn install(&mut self, prepared: Prepared) {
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
        let found = point.lookup(&c.current, &key, None).unwrap().unwrap();
        // The newer stripe has the odd key.
        let value = [[1; 128], [3; 128]][i as usize % 2];
        assert_eq!(found, Value::Bytes(&value));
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
fn a_damaged_block_fails_the_job_that_looks_for_cuts_in_it() {
    let mut fold = Folding::new(&data(0..128, 1), 2);
    let rows = &mut Arc::get_mut(&mut fold.catalog.current).unwrap().rows;
    for row in rows {
        let run = row.files[0].run().damaged_at(9);
        row.files = Batch::packed(&fold.pool, vec![run]).0;
    }
    let plan = fold.planner.plan(fold.piece.job).unwrap().clone();
    let cut = fold.catalog.current.prepare(&fold.pool, fold.piece, plan);
    assert!(matches!(cut, Err(Error::Data(waiting::Error::Read(_)))));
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

#[test]
fn recovery_checks_the_sizes_of_stripes_and_partial_output() {
    let mut fold = Folding::new(&data(0..128, 1), 2);
    fold.start();
    let built = fold.build(fold.piece);
    assert!(built.size > 0);
    // Only the planner is told a wrong size.
    fold.planner.finish(fold.piece, built.size - 1, 0);
    fold.catalog.apply(built).unwrap();
    assert!(!fold.reopens());

    for wrong in [0, 1] {
        let pool = ChunkPool::new(0);
        let limits = Limits::new(4096, 1);
        let mut catalog = Catalog::new(&pool, 1);
        let run = packed(&pool, &data(0..128, 1));
        let mut planner = Planner::new(limits);
        let id = planner.add_space(1, &[run.logical_len() as u64 - wrong])[0];
        catalog
            .flush(1, id, None, Batch::packed(&pool, vec![run]))
            .unwrap();
        let restored = reload(&pool, limits, &planner, &catalog, Some(&[255]));
        assert_eq!(restored.is_some(), wrong == 0);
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
fn recovery_refuses_a_fold_output_that_is_no_stripe() {
    let mut fold = Folding::new(&data(0..128, 1), 2);
    fold.start();
    assert!(fold.reopens());
    Arc::get_mut(&mut fold.catalog.current).unwrap().rows[2].form = Form::Gathered;
    assert!(!fold.reopens());
}

#[test]
fn an_oversized_piece_leaves_both_sides_ready_to_retry() {
    let rows = data(0..128, 1);
    let mut fold = Folding::new(&rows, 2);
    fold.start();
    fold.finish(fold.piece);
    let next = fold.planner.claim().unwrap();
    let pin = fold.catalog.pin();
    for size in [1 << 20, u64::MAX] {
        let mut output = fold.build(next);
        output.size = size;
        let refused = fold.catalog.finish(&mut fold.planner, next, output);
        assert!(matches!(refused, Err(Error::Stale)));
        assert!(Arc::ptr_eq(&pin, &fold.catalog.pin()));
    }
    fold.planner.give_back(next);
    assert_eq!(fold.planner.claim(), Some(next));
    fold.finish(next);
    check(&fold.catalog.current, &rows, 0);
}

#[test]
fn a_retry_and_a_checkpoint_use_the_installed_count_of_distinct_intervals() {
    for keys in 1..=2 {
        let value = vec![7; 30000 / keys as usize];
        let rows: Records = (0..keys).map(|k| (k, (1, Some(value.clone())))).collect();
        let mut fold = Folding::new(&rows, 2);
        let request = fold.piece;
        assert_eq!(request.of, 4);
        fold.planner.preparing(request, true);
        assert!(fold.planner.claim().is_none());
        fold.start();
        let first = fold.piece;
        assert_eq!(first.of, keys);
        // The pool returns the original claim if this worker fails.
        fold.planner.give_back(request);
        assert_eq!(fold.planner.claim(), Some(first));
        if keys == 2 {
            let next = fold.planner.claim().unwrap();
            assert_eq!(next, Piece { index: 1, ..first });
            fold.finish(next);
        }
        assert!(fold.planner.claim().is_none());
        let saved = fold.reopened().unwrap();
        check(&saved.current, &rows, 0);
        assert_eq!(saved.jobs[0].done.len(), keys as usize);
        assert!(fold.finish(first).is_some());
        assert!(fold.planner.idle());
        check(&fold.catalog.current, &rows, 0);
    }
}

#[test]
fn an_extension_during_a_fold_starts_a_stripe_that_can_grow() {
    let mut model = data(0..128, 1);
    let mut fold = Folding::new(&model, 2);
    let mut prepared = Some(fold.prepare());
    let before = fold.catalog.pin();
    let mut stripe = None;
    // First while the worker holds the original roots, then with a visible output.
    for key in [128, 129] {
        let extra = data(key..key + 1, 2);
        let batch = Batch::packed(&fold.pool, vec![packed(&fold.pool, &extra)]);
        let (table, target) = fold.planner.ingest(1, batch.report(1).0.size, true);
        assert_eq!(target, Some(*stripe.get_or_insert(table)));
        fold.catalog.flush(1, table, target, batch).unwrap();
        model.extend(extra);
        if let Some(prepared) = prepared.take() {
            fold.install(prepared);
            assert!(fold.finish(fold.piece).is_none());
        }
        check(&fold.reopened().unwrap().current, &model, 0);
    }
    check(&before, &data(0..128, 1), 0);
    while fold.planner.plan(fold.piece.job).is_some() {
        let piece = fold.planner.claim().unwrap();
        fold.finish(piece);
    }
    check(&fold.catalog.current, &model, 0);
}
