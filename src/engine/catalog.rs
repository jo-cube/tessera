//! One immutable picture per keyspace, oldest row first. For any key,
//! sequence ranges of successive rows are strictly increasing. An ordered
//! flush may go below waiting data only because their keys are disjoint.
//! Snapshots pin the whole picture before any obsolete version can disappear.
//!
//! Prepare once outside publication. A job owns neighbouring rows and an
//! initially empty output at their age. In each half-open interval either
//! the inputs or the output are present. Workers take just their interval.
//! The publisher checks identities and exchanges roots under the planner
//! lock. Release replaced pictures and finished jobs after unlocking.

use super::pages::{Entry, Pages};
use super::planner::{Id, Kind, Piece, SpaceId};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge, Ledger};
use crate::run::{
    Run,
    waiting::{self, Stream},
};
use std::sync::Arc;

mod build;
mod cuts;
pub(super) mod read;
#[cfg(test)]
mod tests;

type Packed = Run<Vec<u8>>;

struct View {
    run: Packed,
    _charge: Charge,
}

#[derive(Clone)]
enum File {
    Waiting(Stream),
    Packed(Arc<View>),
}

impl File {
    fn packed(run: Packed, ledger: &Arc<Ledger>) -> Self {
        let bounds = run
            .slice()
            .map_or(0, |(a, b)| a.len() + b.len() + 2 * size_of::<Vec<u8>>());
        let bytes = size_of::<View>() + 2 * size_of::<usize>() + bounds;
        Self::Packed(Arc::new(View {
            run,
            _charge: ledger.charge(Account::Directory, bytes),
        }))
    }

    fn bounds(&self) -> (&[u8], &[u8]) {
        match self {
            Self::Waiting(file) => file.range().unwrap(),
            Self::Packed(view) => {
                let range = view.run.key_range().unwrap();
                (range.min, range.max)
            }
        }
    }

    fn run(&self) -> &Packed {
        let Self::Packed(view) = self else {
            unreachable!("packed row")
        };
        &view.run
    }
}

impl Entry for File {
    fn sequence(&self) -> u64 {
        0
    }
    fn touches(_: usize) {}
    fn max_key(&self) -> &[u8] {
        self.bounds().1
    }
}

/// One prebuilt, nonempty, sorted group of files. Construct before publishing.
#[derive(Clone)]
pub(super) struct Batch {
    index: usize,
    files: Pages<File>,
}

impl Entry for Batch {
    fn sequence(&self) -> u64 {
        0
    }
    fn touches(_: usize) {}
    fn weight(&self) -> usize {
        self.files.len()
    }
    fn ledger(&self) -> Option<&Arc<Ledger>> {
        self.files.ledger()
    }
    fn max_key(&self) -> &[u8] {
        self.files.last().unwrap().max_key()
    }
}

impl Batch {
    fn new(pool: &ChunkPool, index: usize, files: Vec<File>) -> Self {
        assert!(!files.is_empty());
        assert!(files.windows(2).all(|w| w[0].max_key() < w[1].bounds().0));
        Self {
            index,
            files: Pages::from_iter_in(files, Some(pool.ledger())),
        }
    }
    pub(super) fn waiting(pool: &ChunkPool, files: Vec<Stream>) -> Self {
        assert!(files.iter().all(|f| f.n > 0));
        Self::new(pool, 0, files.into_iter().map(File::Waiting).collect())
    }
    pub(super) fn packed(pool: &ChunkPool, files: Vec<Packed>) -> Self {
        assert!(files.iter().all(|f| f.key_range().is_some()));
        Self::new(
            pool,
            0,
            files
                .into_iter()
                .map(|r| File::packed(r, pool.ledger()))
                .collect(),
        )
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    Waiting,
    // A gather may finish ahead of an older part. It becomes eligible
    // for extensions and folds only when the older part is packed too.
    Gathered,
    Stripe,
}

#[derive(Clone)]
struct Row {
    id: Id,
    form: Form,
    owner: Option<Id>,
    batches: Pages<Batch>,
    // Rank in the packed cursor's concatenation of stripes.
    start: usize,
}

impl Row {
    fn batch_at(&self, index: usize) -> usize {
        self.batches.partition_point(|b| b.index < index)
    }
    fn batch(&self, index: usize) -> Option<&Batch> {
        self.batches
            .get(self.batch_at(index))
            .filter(|b| b.index == index)
    }
    fn file(&self, i: usize) -> &File {
        let (batch, at) = self.batches.by_weight(i);
        &batch.files[at]
    }
}

/// A clone of the Arc is the only pin a reader needs.
pub(super) struct Picture {
    space: SpaceId,
    rows: Vec<Row>,
    _charge: Charge,
}

impl Picture {
    fn new(ledger: &Arc<Ledger>, space: SpaceId, mut rows: Vec<Row>) -> Arc<Self> {
        let mut start = 0;
        let mut settled = true;
        for row in &mut rows {
            if settled && row.form == Form::Gathered && row.owner.is_none() {
                row.form = Form::Stripe;
            }
            settled &= row.form == Form::Stripe;
            row.start = start;
            if row.form != Form::Waiting {
                start += row.batches.weight();
            }
        }
        let bytes = size_of::<Self>() + 2 * size_of::<usize>() + rows.capacity() * size_of::<Row>();
        Arc::new(Self {
            space,
            rows,
            _charge: ledger.charge(Account::Directory, bytes),
        })
    }

    fn find(&self, ids: &[Id]) -> Option<usize> {
        let at = self
            .rows
            .iter()
            .position(|r| r.id == *ids.first().unwrap())?;
        let rows = self.rows.get(at..at + ids.len())?;
        rows.iter()
            .map(|r| r.id)
            .eq(ids.iter().copied())
            .then_some(at)
    }

    /// Uses the planner's oldest-first inputs after the first claim.
    pub(super) fn prepare(
        &self,
        pool: &ChunkPool,
        piece: Piece,
        ids: &[Id],
        bottom: bool,
    ) -> Result<Prepared, Error> {
        if piece.of == 0
            || piece.index >= piece.of
            || piece.kind == Kind::Flush
            || ids.is_empty()
            || self.rows.iter().any(|r| r.id == piece.job)
        {
            return Err(Error::Stale);
        }
        let at = self.find(ids).ok_or(Error::Stale)?;
        let inputs = &self.rows[at..at + ids.len()];
        let expected = if piece.kind == Kind::Fold {
            Form::Stripe
        } else {
            Form::Waiting
        };
        if inputs
            .iter()
            .any(|r| r.owner.is_some() || r.form != expected)
        {
            return Err(Error::Stale);
        }
        let cuts = cuts::choose(inputs, piece.of as usize)?;
        let divided = inputs
            .iter()
            .map(|r| cuts::divide(pool, r, &cuts))
            .collect::<Result<_, _>>()?;
        let bytes = size_of::<Job>() + size_of::<Active>() + size_of_val(ids) + piece.of as usize;
        let job = Arc::new(Job {
            space: self.space,
            id: piece.job,
            kind: piece.kind,
            ids: ids.into(),
            // A newly extended stripe below a sealed part is disjoint.
            // Being conservative also protects against an incorrect hint.
            bottom: bottom && at == 0 && piece.kind != Kind::Merge,
            _charge: pool.ledger().charge(Account::Directory, bytes),
        });
        Ok(Prepared {
            original: inputs.iter().map(|r| r.batches.clone()).collect(),
            divided,
            active: Active {
                job,
                done: vec![false; piece.of as usize],
                left: piece.of,
            },
        })
    }
}

#[derive(Debug)]
pub(super) enum Error {
    Stale,
    Data(waiting::Error),
}
impl From<waiting::Error> for Error {
    fn from(e: waiting::Error) -> Self {
        Self::Data(e)
    }
}

struct Job {
    space: SpaceId,
    id: Id,
    kind: Kind,
    ids: Box<[Id]>,
    bottom: bool,
    _charge: Charge,
}

pub(super) struct Prepared {
    original: Vec<Pages<Batch>>,
    divided: Vec<Pages<Batch>>,
    active: Active,
}

pub(super) struct Active {
    job: Arc<Job>,
    done: Vec<bool>,
    left: u32,
}

pub(super) struct Work {
    job: Arc<Job>,
    index: usize,
    inputs: Vec<Batch>,
}

pub(super) struct Output {
    job: Arc<Job>,
    index: usize,
    batch: Option<Batch>,
    pub(super) size: u64,
}

pub(super) struct Catalog {
    current: Arc<Picture>,
    last_table: Id,
    jobs: Vec<Active>,
}

impl Catalog {
    pub(super) fn new(pool: &ChunkPool, space: SpaceId) -> Self {
        Self {
            current: Picture::new(pool.ledger(), space, vec![]),
            last_table: 0,
            jobs: vec![],
        }
    }

    pub(super) fn pin(&self) -> Arc<Picture> {
        self.current.clone()
    }

    fn publish(&mut self, rows: Vec<Row>) -> Arc<Picture> {
        let next = Picture::new(self.current._charge.ledger(), self.current.space, rows);
        std::mem::replace(&mut self.current, next)
    }

    /// Publish a whole table, in planner order. The caller routes by
    /// never-reused space id. A dropped space leaves no publisher.
    pub(super) fn flush(
        &mut self,
        space: SpaceId,
        table: Id,
        stripe: Option<Id>,
        mut batch: Batch,
    ) -> Result<Arc<Picture>, Error> {
        if space != self.current.space
            || table <= self.last_table
            || self.current.rows.iter().any(|r| r.id == table)
        {
            return Err(Error::Stale);
        }
        let mut rows = self.current.rows.clone();
        if let Some(id) = stripe {
            let first = batch.files.first().unwrap();
            if !matches!(first, File::Packed(_))
                || rows.iter().any(|r| {
                    r.batches
                        .last()
                        .is_some_and(|b| b.max_key() >= first.bounds().0)
                })
            {
                return Err(Error::Stale);
            }
            let at = rows.partition_point(|r| r.form == Form::Stripe);
            if id == table {
                rows.insert(
                    at,
                    Row {
                        id,
                        form: Form::Stripe,
                        owner: None,
                        batches: [batch].into_iter().collect(),
                        start: 0,
                    },
                );
            } else {
                let last = rows[..at]
                    .last_mut()
                    .filter(|r| r.id == id && r.owner.is_none())
                    .ok_or(Error::Stale)?;
                batch.index = last.batches.last().map_or(0, |b| b.index + 1);
                last.batches.push(batch);
            }
        } else {
            if !matches!(batch.files.first(), Some(File::Waiting(_))) {
                return Err(Error::Stale);
            }
            rows.push(Row {
                id: table,
                form: Form::Waiting,
                owner: None,
                batches: [batch].into_iter().collect(),
                start: 0,
            });
        }
        self.last_table = table;
        Ok(self.publish(rows))
    }

    pub(super) fn begin(&mut self, prepared: Prepared) -> Result<Arc<Picture>, Error> {
        let Prepared {
            original,
            divided,
            active,
        } = prepared;
        let job = &active.job;
        let at = self.current.find(&job.ids).ok_or(Error::Stale)?;
        if job.space != self.current.space || self.current.rows.iter().any(|r| r.id == job.id) {
            return Err(Error::Stale);
        }
        let mut rows = self.current.rows.clone();
        let end = at + original.len();
        for ((r, old), next) in rows[at..end].iter_mut().zip(original).zip(divided) {
            if r.owner.is_some() || !r.batches.same_root(&old) {
                return Err(Error::Stale);
            }
            r.owner = Some(job.id);
            r.batches = next;
        }
        let form = match job.kind {
            Kind::Merge => Form::Waiting,
            Kind::Gather => Form::Gathered,
            Kind::Fold => Form::Stripe,
            Kind::Flush => unreachable!(),
        };
        rows.insert(
            end,
            Row {
                id: job.id,
                form,
                owner: Some(job.id),
                batches: Pages::default(),
                start: 0,
            },
        );
        self.jobs.push(active);
        Ok(self.publish(rows))
    }

    pub(super) fn active(&self, id: Id) -> bool {
        self.jobs.iter().any(|a| a.job.id == id)
    }

    pub(super) fn take(&self, piece: Piece) -> Result<Work, Error> {
        let index = piece.index as usize;
        let active = self
            .jobs
            .iter()
            .find(|a| a.job.id == piece.job)
            .ok_or(Error::Stale)?;
        let job = &active.job;
        if job.kind != piece.kind
            || active.done.len() != piece.of as usize
            || active.done.get(index) != Some(&false)
        {
            return Err(Error::Stale);
        }
        let at = self.current.find(&job.ids).ok_or(Error::Stale)?;
        let inputs = self.current.rows[at..at + job.ids.len()]
            .iter()
            .filter_map(|r| r.batch(index).cloned())
            .collect();
        Ok(Work {
            job: job.clone(),
            index,
            inputs,
        })
    }

    /// Completion is atomic with the last interval. A duplicate (even of
    /// an empty piece) or work from another incarnation cannot be applied.
    pub(super) fn apply(
        &mut self,
        output: Output,
    ) -> Result<(Arc<Picture>, Option<Active>), Error> {
        let Output {
            job, index, batch, ..
        } = output;
        let slot = self
            .jobs
            .iter()
            .position(|a| Arc::ptr_eq(&a.job, &job))
            .ok_or(Error::Stale)?;
        let active = &mut self.jobs[slot];
        if active.done.get(index) != Some(&false) {
            return Err(Error::Stale);
        }
        let at = self.current.find(&job.ids).ok_or(Error::Stale)?;
        let end = at + job.ids.len();
        let mut rows = self.current.rows.clone();
        if rows.get(end).is_none_or(|r| r.id != job.id)
            || rows[at..=end].iter().any(|r| r.owner != Some(job.id))
        {
            return Err(Error::Stale);
        }
        for row in &mut rows[at..end] {
            let i = row.batch_at(index);
            if row.batches.get(i).is_some_and(|b| b.index == index) {
                row.batches.remove(i);
            }
        }
        let out = &mut rows[end];
        if let Some(batch) = batch {
            out.batches.insert(out.batch_at(index), batch);
        }
        active.done[index] = true;
        active.left -= 1;
        let finished = (active.left == 0).then(|| {
            rows[end].owner = None;
            let empty = rows[end].batches.is_empty() && job.kind != Kind::Merge;
            rows.drain(at..end + usize::from(empty));
            self.jobs.swap_remove(slot)
        });
        Ok((self.publish(rows), finished))
    }
}
