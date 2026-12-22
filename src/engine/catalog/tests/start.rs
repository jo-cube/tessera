//! What it costs to start a job, and what a job keeps back while it runs.
//! Flushes come in 16 slices and larger key runs from real merges.
use super::*;
use crate::engine::pages::page_count;
use crate::run::waiting::{Keys, Position, Work as Counted, worked};
use std::sync::Weak;

const SLICES: usize = 16;
const PIECE_TABLES: usize = 4;

struct Load {
    pool: ChunkPool,
    c: Catalog,
    rng: Rng,
    last: Id,
    /// Records of a table, each with an incompressible value of 100 bytes.
    records: usize,
}

/// Bytes of one allocation and, for each page in it, the first and last
/// interval that needs the page.
struct Values {
    held: Weak<dyn Send + Sync>,
    bytes: usize,
    pages: BTreeMap<(usize, usize), (usize, usize, usize)>,
}

struct Started {
    piece: Piece,
    inputs: usize,
    values: Vec<Values>,
    /// Key files with their size and their records in each interval.
    keys: Vec<(Weak<Keys>, BTreeMap<usize, usize>)>,
    key_bytes: usize,
}

impl Load {
    fn new(records: usize) -> Self {
        let pool = ChunkPool::new(0);
        Self {
            c: Catalog::new(&pool, 1),
            pool,
            rng: Rng(7),
            last: 0,
            records,
        }
    }

    fn flush(&mut self) -> Id {
        self.last += 1;
        let mut keys: Vec<_> = (0..self.records).map(|_| self.rng.next()).collect();
        keys.sort_unstable();
        let mut value = [0; 104];
        let files = keys.chunks(self.records.div_ceil(SLICES)).map(|slice| {
            let rows: Vec<_> = slice
                .iter()
                .map(|key| {
                    for word in value.chunks_mut(8) {
                        word.copy_from_slice(&self.rng.next().to_le_bytes());
                    }
                    (key.to_be_bytes(), value)
                })
                .collect();
            Flush::new(Codec::None, None)
                .flush(
                    &self.pool,
                    rows.iter().map(|(key, value)| Record {
                        key,
                        seq: 0,
                        value: Value::Bytes(&value[..100]),
                    }),
                )
                .unwrap()
        });
        let files = files.collect();
        let batch = Batch::waiting(&self.pool, files);
        self.c.flush(1, self.last, None, batch).unwrap();
        self.last
    }

    /// A key run of `8^level` tables.
    fn run(&mut self, level: u32) -> Id {
        if level == 0 {
            return self.flush();
        }
        let ids: Vec<_> = (0..8).map(|_| self.run(level - 1)).collect();
        let of = 8usize.pow(level) / PIECE_TABLES;
        let job = self.begin(Kind::Merge, &ids, of, false);
        for index in 0..job.of {
            finish(&mut self.c, &self.pool, Piece { index, ..job });
        }
        job.job
    }

    fn begin(&mut self, kind: Kind, ids: &[Id], of: usize, report: bool) -> Piece {
        self.last += 1;
        let p = piece(self.last, kind, of as u32);
        let (ledger, before) = (self.pool.ledger().clone(), worked(|_| ()));
        let used = ledger.used();
        let entries = |c: &Catalog| c.current.rows.iter().map(|r| r.files.len()).sum::<usize>();
        let files = entries(&self.c);
        ledger.take_peak();
        start(&mut self.c, &self.pool, p, ids, true);
        let did = cost(before);
        let grown = ledger.used() - used;
        let peak = ledger.take_peak() - used;
        if report {
            println!(
                "{kind:?} rows={} pieces={of} files={files}->{} {did:?} inputs={used} \
                 grown={grown} ({:.3}%) peak={peak} ({:.3}%)",
                ids.len(),
                entries(&self.c),
                grown as f64 * 100.0 / used as f64,
                peak as f64 * 100.0 / used as f64,
            );
        }
        assert_eq!((did.keys_encoded, did.page_bytes_copied), (0, 0));
        assert!(did.samples <= 2 * of * (16 + ids.len()) + ids.len());
        assert!(grown <= used / 50, "{grown} of {used}");
        p
    }

    fn watch(&self, p: Piece) -> Started {
        let job = &self
            .c
            .jobs
            .iter()
            .find(|a| a.job.plan.id == p.job)
            .unwrap()
            .job;
        let mut values = BTreeMap::new();
        let mut keys = vec![];
        let mut key_bytes = 0;
        for row in self
            .c
            .current
            .rows
            .iter()
            .filter(|r| job.plan.inputs.contains(&r.id))
        {
            for file in row.files.iter() {
                let file = file.keys();
                let mut counts = BTreeMap::new();
                let mut pos = Position::seek(file, &[]).unwrap().unwrap();
                loop {
                    let key = pos.head().0;
                    let at = job.cuts.partition_point(|c| c.as_slice() <= key);
                    *counts.entry(at).or_default() += 1;
                    let (held, bytes, size) = pos.allocation();
                    let page = pos.page().unwrap();
                    values
                        .entry(held.as_ptr() as *const () as usize)
                        .or_insert_with(|| Values {
                            held,
                            bytes,
                            pages: BTreeMap::new(),
                        })
                        .pages
                        .entry(page)
                        .or_insert((size, at, at))
                        .2 = at;
                    if !pos.advance().unwrap() {
                        break;
                    }
                }
                key_bytes += file.held();
                keys.push((Arc::downgrade(file), counts));
            }
        }
        Started {
            piece: p,
            inputs: values.values().map(|v| v.bytes).sum(),
            values: values.into_values().collect(),
            keys,
            key_bytes,
        }
    }

    /// Finishes all pieces on `workers` whose speeds vary by a factor of
    /// three from piece to piece. Returns the largest share of value and key
    /// bytes kept beyond what unfinished intervals need, the largest piece
    /// against the mean, and directory pages copied per publication.
    fn finish(&mut self, job: &Started, workers: usize) -> [f64; 4] {
        let of = job.piece.of as usize;
        let mut done = vec![false; of];
        let mut taken = vec![];
        let mut next = 0;
        let mut now = 0;
        let mut worst = (0.0f64, 0.0f64);
        let mut sizes = vec![];
        let mut pages = 0isize;
        let before = self.pool.ledger().used();
        for _ in 0..of {
            while taken.len() < workers && next < of {
                let p = Piece {
                    index: next as u32,
                    ..job.piece
                };
                let ends = now + 500 + self.rng.below(1000);
                taken.push((ends, next, self.c.take(p).unwrap()));
                next += 1;
            }
            let first = (0..taken.len()).min_by_key(|&i| taken[i].0).unwrap();
            let (ends, index, work) = taken.swap_remove(first);
            now = ends;
            let output = work.build(&self.pool).unwrap();
            sizes.push(output.size);
            pages -= page_count() as isize;
            self.c.apply(output).unwrap();
            pages += page_count() as isize;
            done[index] = true;
            let kept = job.kept(&done);
            worst = (worst.0.max(kept.0), worst.1.max(kept.1));
        }
        let peak = self.pool.ledger().take_peak() as f64 / before as f64;
        println!("highest ledger over the job: {peak:.3} of what it started with");
        let mean = sizes.iter().sum::<u64>() as f64 / of as f64;
        let largest = *sizes.iter().max().unwrap() as f64 / mean;
        [worst.0, worst.1, largest, pages as f64 / of as f64]
    }
}

impl Started {
    fn kept(&self, done: &[bool]) -> (f64, f64) {
        let mut values = 0;
        for v in self.values.iter().filter(|v| v.held.strong_count() > 0) {
            let needed = v.pages.values();
            let needed = needed.filter(|&&(_, a, b)| done[a..=b].contains(&false));
            values += v.bytes - needed.map(|p| p.0).sum::<usize>().min(v.bytes);
        }
        let mut keys = 0.0;
        for (file, counts) in &self.keys {
            if let Some(file) = file.upgrade() {
                let over = counts.iter().filter(|(i, _)| done[**i]).map(|(_, n)| n);
                keys += file.held() as f64 * over.sum::<usize>() as f64 / file.n as f64;
            }
        }
        (
            values as f64 / self.inputs as f64,
            keys / self.key_bytes as f64,
        )
    }
}

fn cost(before: Counted) -> Counted {
    worked(|w| {
        w.keys_encoded -= before.keys_encoded;
        w.page_bytes_copied -= before.page_bytes_copied;
        w.samples -= before.samples;
        w.probes -= before.probes;
    })
}

/// Key runs of each level, oldest first as the planner leaves them.
fn gather(records: usize, shape: [usize; 3], pieces: usize, workers: usize) -> [f64; 4] {
    let mut load = Load::new(records);
    let mut ids = vec![];
    for (level, n) in shape.into_iter().enumerate() {
        ids.extend((0..n).map(|_| load.run(2 - level as u32)));
    }
    let p = load.begin(Kind::Gather, &ids, pieces, true);
    let job = load.watch(p);
    let found = load.finish(&job, workers);
    println!(
        "workers={workers} allocations={} values={} keys={} kept values, keys, largest piece, \
         pages: {found:.3?}",
        job.values.len(),
        job.inputs,
        job.key_bytes,
    );
    let ledger = load.pool.ledger().clone();
    drop(load);
    assert_eq!(ledger.used(), 0);
    found
}

#[test]
fn a_gather_starts_without_copies_and_frees_memory_as_it_goes() {
    let [values, keys, largest, _] = gather(1024, [0, 2, 4], 10, 1);
    assert!(values <= 0.125 && keys <= 0.125, "{values} {keys}");
    assert!(largest <= 2.0, "{largest}");
}

#[test]
#[ignore = "prints the cost of starting jobs of realistic shape"]
fn job_start_work_counts() {
    for level in [1, 2] {
        let mut load = Load::new(8192);
        let ids: Vec<_> = (0..8).map(|_| load.run(level - 1)).collect();
        let of = 8usize.pow(level) / PIECE_TABLES;
        let p = load.begin(Kind::Merge, &ids, of, true);
        let job = load.watch(p);
        let [_, keys, largest, pages] = load.finish(&job, 1);
        println!("merge kept keys, largest piece, pages: {keys:.3} {largest:.3} {pages:.1}");
        assert!(largest <= 2.0);
    }
    for pieces in [74, 256] {
        let [values, _, largest, _] = gather(8192, [4, 4, 6], pieces, 1);
        assert!(values <= 0.125, "{values}");
        assert!(largest <= 2.0, "{largest}");
        gather(8192, [4, 4, 6], pieces, 15);
    }
}

#[test]
#[ignore = "prints the cost of starting a fold of many files"]
fn fold_start_work_counts() {
    let mut load = Load::new(0);
    let mut ids = vec![];
    for stripe in 1..=16 {
        let files = (0..64u64).map(|i| {
            let mut b = RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, &load.pool);
            let mut keys: Vec<_> = (0..500)
                .map(|_| (i << 58) | (load.rng.next() >> 6))
                .collect();
            keys.sort_unstable();
            for key in keys {
                let value = std::array::from_fn::<_, 13, _>(|_| load.rng.next().to_le_bytes());
                b.add(&key.to_be_bytes(), 0, Value::Bytes(value.as_flattened()))
                    .unwrap();
            }
            b.finish()
        });
        let files = files.collect::<Vec<_>>();
        let blocks: usize = files.iter().map(|f| f.view().block_count()).sum();
        println!("stripe {stripe}: {blocks} blocks");
        // Rows of a gather each, as disjoint inserts would extend one.
        load.last = stripe;
        let batch = Batch::packed(&load.pool, files);
        load.c.current = Picture::new(
            load.pool.ledger(),
            1,
            stripe,
            load.c
                .current
                .rows
                .iter()
                .cloned()
                .chain([Row {
                    id: stripe,
                    form: Form::Stripe,
                    owner: None,
                    files: batch.0,
                    start: 0,
                }])
                .collect(),
        );
        ids.push(stripe);
    }
    let p = load.begin(Kind::Fold, &ids, 64, true);
    let mut sizes = vec![];
    for index in 0..p.of {
        let out = load
            .c
            .take(Piece { index, ..p })
            .unwrap()
            .build(&load.pool)
            .unwrap();
        sizes.push(out.size);
        load.c.apply(out).unwrap();
    }
    let mean = sizes.iter().sum::<u64>() as f64 / 64.0;
    let largest = *sizes.iter().max().unwrap() as f64 / mean;
    println!("fold largest piece {largest:.2}");
    assert!(largest <= 2.0);
}
