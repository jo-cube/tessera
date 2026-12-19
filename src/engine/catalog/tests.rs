use super::super::planner::{Flushed, Limits, Planner, Writers};
use super::*;
use crate::block::{Record, Value};
use crate::run::{
    Codec, MergeWorkspace, RunBuilder, TARGET_BLOCK_COMPRESSED, input_len, waiting::values::Flush,
};
use crate::test_support::Rng;
use read::{Point, Scan};
use std::collections::{BTreeMap, BTreeSet};

type Records = BTreeMap<u32, (u64, Option<Vec<u8>>)>;

fn records(data: &Records) -> Vec<([u8; 4], u64, Value<'_>)> {
    data.iter()
        .map(|(k, (seq, v))| {
            (
                k.to_be_bytes(),
                *seq,
                v.as_deref().map_or(Value::Tombstone, Value::Bytes),
            )
        })
        .collect()
}

fn packed(pool: &ChunkPool, data: &Records) -> Packed {
    let mut b = RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, pool);
    for (k, s, v) in records(data) {
        b.add(&k, s, v).unwrap();
    }
    b.finish()
}

fn waiting(pool: &ChunkPool, data: &Records) -> Stream {
    let mut f = Flush::new(Codec::Zstd, None);
    f.flush(
        pool,
        0,
        records(data).iter().map(|(k, s, v)| Record {
            key: k,
            seq: *s,
            value: *v,
        }),
    )
    .unwrap()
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
        let got = found.and_then(|r| live(r.value).map(|v| (r.seq, v)));
        assert_eq!(got, v.clone().map(|v| (*s, v)), "point {key}, {pic:?}");
    }
    assert!(point.get(pic, b"missing").unwrap().is_none());
    let mut workspace = MergeWorkspace::default();
    let mut scan = Scan::new(pic, &start.to_be_bytes(), &mut workspace).unwrap();
    let mut want = model.range(start..).filter(|(_, (_, v))| v.is_some());
    let mut previous = None;
    while scan.advance().unwrap() {
        let (key, seq, delete) = scan.head().unwrap();
        let key = u32::from_be_bytes(key.try_into().unwrap());
        assert!(previous.is_none_or(|p| p < key));
        previous = Some(key);
        let (s, v) = &model[&key];
        assert_eq!((*s, v.is_none()), (seq, delete), "scan {key}, {pic:?}");
        if !delete {
            assert_eq!(*want.next().unwrap().0, key);
            let r = scan.record().unwrap();
            assert_eq!(r.key, key.to_be_bytes());
            assert_eq!(&live(r.value), v);
        }
    }
    assert!(want.next().is_none());
}

const TABLE: u64 = 384;
const WORKERS: usize = 6;

struct Table {
    data: Records,
    ordered: bool,
    parts: BTreeMap<u32, Batch>,
}

struct Model {
    pool: ChunkPool,
    planner: Planner,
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
    fn new(seed: u64) -> Self {
        let pool = ChunkPool::new(0);
        let limits = Limits {
            workers: WORKERS,
            table: TABLE,
            tables: 4,
            slices: 2,
            wave: 14,
            runs: 24,
            stripes: 16,
        };
        let mut planner = Planner::new(limits);
        planner.add_space(1, &[]);
        planner.set_writers(1, Writers::Pressing);
        Self {
            catalog: Catalog::new(&pool, 1),
            pool,
            planner,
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
                self.rng.below(80) as u32
            };
            self.sequence += 1;
            let v = (self.rng.below(4) != 0).then(|| vec![self.sequence as u8; self.rng.below(10)]);
            data.insert(k, (self.sequence, v));
        }
        let size = records(&data)
            .iter()
            .map(|(key, _, v)| input_len(key, *v) as u64)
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
        let size = records(&data)
            .iter()
            .map(|(k, _, v)| input_len(k, *v) as u64)
            .sum();
        if !data.is_empty() {
            let batch = if table.ordered {
                Batch::packed(&self.pool, vec![packed(&self.pool, &data)])
            } else {
                Batch::waiting(&self.pool, vec![waiting(&self.pool, &data)])
            };
            table.parts.insert(p.index, batch);
        }
        let held = Flushed {
            space: self.space,
            size,
            above: table.ordered,
        };
        for published in self.planner.flushed(p, &[held]) {
            let table = self.tables.remove(&published.table).unwrap();
            let stripe = published.extended.first().map(|&(_, id)| id);
            let files = table
                .parts
                .into_values()
                .flat_map(|b| b.files.to_vec())
                .collect();
            let batch = Batch::new(&self.pool, 0, files);
            self.catalog
                .flush(self.space, published.table, stripe, batch)
                .unwrap();
            self.model.extend(table.data);
            check(&self.catalog.current, &self.model, 0);
        }
    }

    fn claim(&mut self) {
        while self.flying.len() < WORKERS {
            let Some(p) = self.planner.claim() else { break };
            let output = if p.kind == Kind::Flush {
                None
            } else {
                assert_eq!(self.planner.job_space(p.job), Some(self.space));
                if !self.catalog.active(p.job) {
                    let (ids, bottom) = self.planner.inputs(p.job).unwrap();
                    let prepared = self
                        .catalog
                        .current
                        .prepare(&self.pool, p, ids, bottom)
                        .unwrap();
                    self.catalog.begin(prepared).unwrap();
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
            let size = output.size;
            let (retired, finished) = self.catalog.apply(output).unwrap();
            assert!(matches!(self.catalog.apply(again), Err(Error::Stale)));
            assert!(self.planner.finish(p, size, 0));
            assert_eq!(finished.is_some(), self.planner.inputs(p.job).is_none());
            if finished.is_none() {
                self.partial.insert(p.kind);
            }
            check(&retired, &self.model, 0);
        } else {
            self.complete_flush(p);
        }
        check(&self.catalog.current, &self.model, 0);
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

#[test]
fn partial_jobs_and_retries_preserve_current_and_pinned_maps() {
    let mut model = Model::new(0x1234);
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

fn piece(job: Id, kind: Kind, of: u32) -> Piece {
    Piece {
        job,
        kind,
        index: 0,
        of,
    }
}

fn start(c: &mut Catalog, pool: &ChunkPool, p: Piece, ids: &[Id], bottom: bool) {
    let prepared = c.current.prepare(pool, p, ids, bottom).unwrap();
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

#[test]
fn stale_roots_and_missing_inputs_are_refused() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let batch = |key| Batch::packed(&pool, vec![packed(&pool, &data(std::iter::once(key), 1))]);
    c.flush(1, 1, Some(1), batch(0)).unwrap();
    let p = piece(4, Kind::Fold, 2);
    let old = c.current.prepare(&pool, p, &[1], true).unwrap();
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
        c.current.prepare(&pool, p, &[2], true),
        Err(Error::Stale)
    ));
    let stale = c.current.prepare(&pool, p, &[1], true).unwrap();
    start(&mut c, &pool, p, &[1], true);
    finish(&mut c, &pool, p);
    finish(&mut c, &pool, Piece { index: 1, ..p });
    assert!(matches!(c.begin(stale), Err(Error::Stale)));
    check(&c.current, &data(0..2, 1), 0);
}

#[test]
fn a_skewed_chain_stays_together_and_empty_intervals_finish_once() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let mut f = Flush::new(Codec::None, None);
    let file = f
        .flush(
            &pool,
            0,
            (1..=300).rev().map(|seq| Record {
                key: if seq == 1 { b"z" } else { b"" },
                seq,
                value: Value::Bytes(b"x"),
            }),
        )
        .unwrap();
    c.flush(1, 1, None, Batch::waiting(&pool, vec![file]))
        .unwrap();
    let p = piece(2, Kind::Gather, 17);
    start(&mut c, &pool, p, &[1], true);
    let mut nonempty = 0;
    for index in (0..17).rev() {
        let p = Piece { index, ..p };
        nonempty += usize::from(!c.take(p).unwrap().inputs.is_empty());
        finish(&mut c, &pool, p);
        assert!(matches!(c.take(p), Err(Error::Stale)));
        let mut pt = Point::default();
        assert_eq!(pt.get(&c.current, b"").unwrap().unwrap().seq, 300);
        assert_eq!(pt.get(&c.current, b"z").unwrap().unwrap().seq, 1);
    }
    assert_eq!(nonempty, 2);
}

#[test]
fn damaged_values_fail_at_the_first_use_and_poison_the_scan() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let mut file = waiting(&pool, &data(0..80, 1));
    Arc::get_mut(&mut file).unwrap().damage_value();
    c.flush(1, 1, None, Batch::waiting(&pool, vec![file]))
        .unwrap();
    assert!(
        Point::default()
            .get(&c.current, &0u32.to_be_bytes())
            .is_err()
    );
    let mut scratch = MergeWorkspace::default();
    let mut scan = Scan::new(&c.current, &[], &mut scratch).unwrap();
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
        c.current.prepare(&pool, p, &[1], true),
        Err(Error::Data(waiting::Error::Read(_)))
    ));
}

#[test]
fn an_ordered_gather_releases_each_page_after_its_last_interval() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    for id in 1..=8 {
        let d = data((0..8192).filter(|k| k % 8 == id as u32 - 1), id);
        c.flush(1, id, None, Batch::waiting(&pool, vec![waiting(&pool, &d)]))
            .unwrap();
    }
    let m = piece(9, Kind::Merge, 3);
    start(&mut c, &pool, m, &(1..=8).collect::<Vec<_>>(), false);
    for index in [2, 0, 1] {
        finish(&mut c, &pool, Piece { index, ..m });
    }
    let p = piece(10, Kind::Gather, 19);
    start(&mut c, &pool, p, &[9], true);
    let mut pages = BTreeMap::new();
    for b in c.current.rows[0].batches.iter() {
        for file in b.files.iter() {
            let File::Waiting(s) = file else {
                unreachable!()
            };
            let mut pos = waiting::Position::seek(s, &[]).unwrap().unwrap();
            loop {
                let (weak, bytes) = pos.allocation();
                pages.insert(weak.as_ptr() as *const () as usize, (weak, bytes, b.index));
                if !pos.advance().unwrap() {
                    break;
                }
            }
        }
    }
    let total = pages.values().map(|x| x.1).sum::<usize>();
    assert!(total > 0);
    let mut worst = 0;
    for index in 0..p.of {
        finish(&mut c, &pool, Piece { index, ..p });
        let mut extra = 0;
        for (page, bytes, last) in pages.values() {
            if *last > index as usize {
                assert!(page.upgrade().is_some());
            } else if page.upgrade().is_some() {
                extra += bytes;
            }
        }
        worst = worst.max(extra);
        assert!(extra <= total / 8);
    }
    println!(
        "gather allocations={} compressed={total} excess={worst}",
        pages.len()
    );
    let output: usize = c.current.rows[0]
        .batches
        .iter()
        .flat_map(|b| b.files.iter())
        .map(|f| f.run().stored_len() + f.run().held_bytes())
        .sum();
    assert_eq!(pool.ledger().held(Account::Runs), output);
    assert!(pool.ledger().held(Account::Directory) > 0);
    drop(c);
    assert_eq!(pool.ledger().used(), 0);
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
