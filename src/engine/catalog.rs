//! One immutable picture per keyspace, oldest row first. For any key,
//! successive rows contain strictly newer updates. An ordered
//! flush may go below waiting data only because their keys are disjoint.
//! Snapshots pin the whole picture before any obsolete version can disappear.
//!
//! Starting a job only chooses its cuts. A job owns neighbouring rows, left
//! as they are, and an initially empty output at their age. Workers read
//! their half-open interval out of whole files. Publishing a piece takes the
//! interval out of the inputs, so either the inputs or the output hold it:
//! files it covered go, and files it crossed lend what is left of them.
//! The publisher checks identities and exchanges roots under the planner
//! lock. Release replaced pictures and finished jobs after unlocking.

use super::pages::{Entry, Pages};
use super::planner::{Id, Kind, Piece, Plan, Planner, SpaceId};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge, Ledger};
use crate::run::{
    Run,
    waiting::{self, Span, Stream},
};
use std::ops::Range;
use std::sync::Arc;

mod build;
pub(in crate::engine) use build::Scratch;
mod cuts;
mod persist;
pub(super) use persist::Runs;
pub(super) mod read;
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) use tests::REPEAT_CUT;

type Packed = Run<Vec<u8>>;

#[derive(Clone)]
pub(super) enum Data {
    Waiting(Stream),
    Packed(Packed),
}

/// What is left of a key run after a finished interval replaced the others
/// of its records. A packed run carries the bounds of such a view itself.
struct Rest {
    first: Vec<u8>,
    last: Vec<u8>,
    /// Rows up to and with `last`.
    end: usize,
}

/// A whole file or the rest of one. Files of a row are in key order.
pub(super) struct Held {
    pub(super) data: Data,
    rest: Option<Rest>,
    _charge: Charge,
}

#[derive(Clone)]
struct File(Arc<Held>);

impl std::ops::Deref for File {
    type Target = Held;
    fn deref(&self) -> &Held {
        &self.0
    }
}

impl File {
    fn max_key(&self) -> &[u8] {
        self.bounds().1
    }

    fn new(ledger: &Arc<Ledger>, data: Data) -> Self {
        Self::part(ledger, data, None)
    }

    fn part(ledger: &Arc<Ledger>, data: Data, rest: Option<Rest>) -> Self {
        let keys = match (&data, &rest) {
            (Data::Packed(run), _) => run
                .slice()
                .map_or(0, |(a, b)| a.len() + b.len() + 2 * size_of::<Vec<u8>>()),
            (_, Some(rest)) => rest.first.len() + rest.last.len(),
            _ => 0,
        };
        let bytes = size_of::<Held>() + 2 * size_of::<usize>() + keys;
        Self(Arc::new(Held {
            data,
            rest,
            _charge: ledger.charge(Account::Directory, bytes),
        }))
    }

    /// The records up to the last key below an interval.
    fn below(&self, (last, end): &(Vec<u8>, usize)) -> Self {
        self.keep(self.bounds().0, last, *end)
    }

    /// The records from the first key above an interval on.
    fn above(&self, first: &[u8]) -> Self {
        self.keep(first, self.bounds().1, self.end())
    }

    fn keep(&self, first: &[u8], last: &[u8], end: usize) -> Self {
        let (first, last) = (first.to_vec(), last.to_vec());
        let (data, rest) = match &self.data {
            Data::Waiting(keys) => (Data::Waiting(keys.clone()), Some(Rest { first, last, end })),
            Data::Packed(run) => (Data::Packed(run.within(first, last)), None),
        };
        Self::part(self._charge.ledger(), data, rest)
    }
}

impl Held {
    pub(super) fn bounds(&self) -> (&[u8], &[u8]) {
        if let Some(rest) = &self.rest {
            return (&rest.first, &rest.last);
        }
        match &self.data {
            Data::Waiting(keys) => keys.range().unwrap(),
            Data::Packed(run) => {
                let range = run.key_range().unwrap();
                (range.min, range.max)
            }
        }
    }

    pub(super) fn end(&self) -> usize {
        match (&self.rest, &self.data) {
            (Some(rest), _) => rest.end,
            (None, Data::Waiting(keys)) => keys.n,
            (None, Data::Packed(_)) => 0,
        }
    }

    fn keys(&self) -> &Stream {
        let Data::Waiting(keys) = &self.data else {
            unreachable!("waiting row")
        };
        keys
    }

    fn run(&self) -> &Packed {
        let Data::Packed(run) = &self.data else {
            unreachable!("packed row")
        };
        run
    }
}

impl Entry for File {
    fn ledger(&self) -> Option<&Arc<Ledger>> {
        Some(self._charge.ledger())
    }
}

/// One prebuilt, nonempty, sorted group of files. Construct before publishing.
#[derive(Clone)]
pub(super) struct Batch(Pages<File>);

impl Batch {
    pub(super) fn bounds(&self) -> (&[u8], &[u8]) {
        (
            self.0.first().unwrap().bounds().0,
            self.0.last().unwrap().bounds().1,
        )
    }

    pub(super) fn report(&self, space: SpaceId) -> (super::planner::Flushed, super::FlushReport) {
        let mut size = 0;
        let mut waiting_cost = 0;
        let mut records = 0;
        let above = matches!(self.0.first().unwrap().data, Data::Packed(_));
        let mut report = super::FlushReport::default();
        let mut waiting = waiting::Memory::default();
        for file in self.0.iter() {
            report.runs += 1;
            match &file.data {
                Data::Waiting(keys) => {
                    size += keys.weight;
                    waiting_cost += keys.waiting_cost();
                    records += keys.n as u64;
                    keys.measure(&mut waiting);
                }
                Data::Packed(run) => {
                    size += run.logical_len() as u64;
                    report.run_bytes += run.stored_len();
                    report.held_bytes += run.held_bytes();
                    report.filter_build_bytes =
                        report.filter_build_bytes.max(run.filter_build_bytes());
                }
            }
        }
        report.run_bytes += waiting.index + waiting.encoded + waiting.frames;
        report.held_bytes += waiting.held;
        (
            super::planner::Flushed {
                space,
                size,
                above,
                waiting_cost,
                records,
            },
            report,
        )
    }

    fn new(files: Vec<File>) -> Self {
        assert!(!files.is_empty());
        assert!(files.windows(2).all(|w| w[0].bounds().1 < w[1].bounds().0));
        let ledger = files[0]._charge.ledger().clone();
        Self(Pages::from_iter_in(files, Some(&ledger)))
    }
    #[cfg(test)]
    pub(super) fn waiting(pool: &ChunkPool, files: Vec<Stream>) -> Self {
        assert!(files.iter().all(|f| f.n > 0));
        Self::from_data(pool, files.into_iter().map(Data::Waiting))
    }
    #[cfg(test)]
    pub(super) fn packed(pool: &ChunkPool, files: Vec<Packed>) -> Self {
        assert!(files.iter().all(|f| f.key_range().is_some()));
        Self::from_data(pool, files.into_iter().map(Data::Packed))
    }
    pub(super) fn from_data(pool: &ChunkPool, files: impl Iterator<Item = Data>) -> Self {
        Self::new(files.map(|data| File::new(pool.ledger(), data)).collect())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Form {
    Waiting,
    // A gather may finish ahead of an older part. It becomes eligible
    // for extensions and folds only when the older part is packed too.
    Gathered,
    Stripe,
}

impl Form {
    fn output(kind: Kind) -> Self {
        match kind {
            Kind::Merge => Self::Waiting,
            Kind::Gather => Self::Gathered,
            Kind::Fold => Self::Stripe,
            Kind::Flush => unreachable!("flush has no job output"),
        }
    }
}

#[derive(Clone)]
pub(super) struct Row {
    id: Id,
    form: Form,
    owner: Option<Id>,
    files: Pages<File>,
    // Rank in the packed cursor's concatenation of stripes.
    start: usize,
}

/// A deletion can disappear only when no older value can resurface.
/// Flushes must include earlier cohorts still waiting to publish.
pub(super) enum Coverage<'a> {
    Flush {
        first: &'a [u8],
        high: Option<&'a [u8]>,
    },
    Job {
        kind: Kind,
        older: &'a [Row],
        owned: &'a [Row],
    },
}

impl Coverage<'_> {
    pub(super) fn may_forget(self) -> bool {
        match self {
            Self::Flush { first, high } => high.is_none_or(|h| first > h),
            Self::Job {
                kind: Kind::Fold,
                older,
                ..
            } => older.is_empty(),
            Self::Job {
                kind: Kind::Gather,
                older,
                owned,
            } => {
                if older.is_empty() {
                    return true;
                }
                // Only ordered extensions can arrive below a bottom gather.
                // They must clear the inputs and any partial output.
                let high = owned
                    .iter()
                    .filter_map(|r| r.files.last().map(File::max_key))
                    .max();
                older.iter().all(|r| {
                    r.form == Form::Stripe
                        && r.files
                            .first()
                            .is_none_or(|f| high.is_none_or(|h| f.bounds().0 > h))
                })
            }
            // Key merges always carry the winning marker forward.
            Self::Job { .. } => false,
        }
    }
}

impl Plan {
    fn valid_bottom(&self, older: &[Row], owned: &[Row]) -> bool {
        if !self.bottom {
            // Only the final pass can fold a single stripe. It rewrites
            // slices so they never count the whole file a second time.
            return self.kind != Kind::Fold || self.inputs.len() > 1;
        }
        Coverage::Job {
            kind: self.kind,
            older,
            owned,
        }
        .may_forget()
    }
}

impl Row {
    fn find(rows: &[Self], ids: &[Id]) -> Option<usize> {
        let first = *ids.first()?;
        let at = rows.iter().position(|r| r.id == first)?;
        rows.get(at..at + ids.len())?
            .iter()
            .map(|r| r.id)
            .eq(ids.iter().copied())
            .then_some(at)
    }

    /// The first file that can contain this or a later probe.
    pub(super) fn at_or_after(&self, key: &[u8]) -> Option<&Held> {
        self.files
            .get(self.files.partition_point(|f| f.max_key() < key))
            .map(|file| &**file)
    }

    /// Positions of the files that reach into a span.
    fn touched(&self, span: Span<'_>) -> Range<usize> {
        // A resumed job may have repeated cuts.
        if span.is_empty() {
            return 0..0;
        }
        let start = self.files.partition_point(|f| f.bounds().1 < span.lo);
        let end = span.hi.map_or(self.files.len(), |hi| {
            self.files.partition_point(|f| f.bounds().0 < hi)
        });
        start..end
    }

    /// Takes a span out, given the keys next to it.
    fn clear(&mut self, span: Span<'_>, edges: &Edges) {
        let touched = self.touched(span);
        if touched.is_empty() {
            return;
        }
        let first = &self.files[touched.start];
        let last = &self.files[touched.end - 1];
        let below =
            (first.bounds().0 < span.lo).then(|| first.below(edges.below.as_ref().expect(CROSSED)));
        let above = span
            .hi
            .is_some_and(|hi| last.bounds().1 >= hi)
            .then(|| last.above(edges.above.as_ref().expect(CROSSED)));
        // Change entries in place first. Most intervals change one.
        let mut at = touched.start;
        let mut kept = below.into_iter().chain(above);
        for _ in touched {
            if let Some(file) = kept.next() {
                self.files.set(at, file);
                at += 1;
            } else {
                self.files.remove(at);
            }
        }
        for file in kept {
            self.files.insert(at, file);
        }
    }
}

const CROSSED: &str = "a file crossing the end of an interval has keys on both sides";

/// Around a finished interval, the last key below it, with the rows up to
/// it, and the first key above it, in the files that cross its ends.
#[derive(Default)]
struct Edges {
    below: Option<(Vec<u8>, usize)>,
    above: Option<Vec<u8>>,
}

/// A clone of the Arc is the only pin a reader needs.
pub(super) struct Picture {
    /// Ordered flushes change answers. Merges, gathers and folds preserve them.
    pub(super) generation: Id,
    space: SpaceId,
    rows: Vec<Row>,
    _charge: Charge,
}

impl Picture {
    pub(super) fn newest(&self) -> impl Iterator<Item = &Row> {
        self.rows.iter().rev()
    }

    fn new(ledger: &Arc<Ledger>, space: SpaceId, generation: Id, mut rows: Vec<Row>) -> Arc<Self> {
        let mut start = 0;
        let mut settled = true;
        for row in &mut rows {
            if settled && row.form == Form::Gathered && row.owner.is_none() {
                row.form = Form::Stripe;
            }
            settled &= row.form == Form::Stripe;
            row.start = start;
            if row.form != Form::Waiting {
                start += row.files.len();
            }
        }
        let bytes = size_of::<Self>() + 2 * size_of::<usize>() + rows.capacity() * size_of::<Row>();
        Arc::new(Self {
            space,
            generation,
            rows,
            _charge: ledger.charge(Account::Directory, bytes),
        })
    }

    /// Waiting rows have no stripe index. Number packed rows from the bottom
    /// so engines can align keyspaces with different stripe counts.
    pub(super) fn files(&self) -> impl Iterator<Item = (Option<usize>, &Held)> {
        let mut bottom = 0;
        self.rows.iter().flat_map(move |row| {
            let depth = (row.form != Form::Waiting && !row.files.is_empty()).then(|| {
                bottom += 1;
                bottom - 1
            });
            row.files.iter().map(move |file| (depth, &**file))
        })
    }

    pub(super) fn depth(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.form != Form::Waiting && !r.files.is_empty())
            .count()
    }

    pub(super) fn waiting_rows(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.form == Form::Waiting && !r.files.is_empty())
            .count()
    }

    pub(super) fn dictionary_storage(&self, space: &super::KeyspaceState) -> usize {
        let mut seen = std::collections::HashSet::new();
        let mut bytes = 0;
        let mut count = |d: &Arc<crate::run::SharedDictionary>| {
            if seen.insert(d.id) {
                bytes += d.bytes.len();
            }
        };
        if let Some(active) = space.dictionaries.active() {
            count(&active);
        }
        for (_, file) in self.files() {
            match &file.data {
                Data::Waiting(keys) => keys.dictionaries().for_each(&mut count),
                Data::Packed(run) => run.dictionary().into_iter().for_each(&mut count),
            }
        }
        bytes
    }

    pub(super) fn detail(
        &self,
        space: &super::KeyspaceState,
        dictionaries: usize,
    ) -> super::KeyspaceDetail {
        let mut seen = std::collections::HashSet::new();
        let mut waiting = waiting::Memory::default();
        let mut bounds = Vec::new();
        let mut detail = super::KeyspaceDetail {
            name: space.name.to_string(),
            runs: 0,
            run_bytes: dictionaries,
            held_bytes: 0,
            filter_bytes: 0,
            index_bytes: 0,
            chunk_bytes_held: 0,
            block_bytes_live: 0,
            max_overlap: 0,
            waiting_rows: self.waiting_rows(),
            waiting_files: 0,
            stripes: self.depth(),
        };
        for (_, file) in self.files() {
            let (lo, hi) = file.bounds();
            bounds.extend([(lo, false), (hi, true)]);
            match &file.data {
                Data::Waiting(keys) if seen.insert((true, Arc::as_ptr(keys) as usize)) => {
                    detail.waiting_files += 1;
                    keys.measure(&mut waiting);
                }
                Data::Packed(run) if seen.insert((false, run.storage_id())) => {
                    detail.run_bytes += run.stored_len();
                    detail.held_bytes += run.held_bytes();
                    detail.index_bytes += run.index_bytes();
                    detail.filter_bytes += run.filter_bytes() + run.prefix_filter_bytes();
                    detail.chunk_bytes_held += run.chunk_capacity();
                    detail.block_bytes_live += run.frame_bytes();
                }
                _ => (),
            }
        }
        detail.runs = seen.len();
        detail.run_bytes += waiting.index + waiting.encoded + waiting.frames;
        detail.held_bytes += waiting.held;
        detail.index_bytes += waiting.index;
        detail.filter_bytes += waiting.filters + waiting.prefixes;
        detail.chunk_bytes_held += waiting.frames;
        detail.block_bytes_live += waiting.frames;
        detail.max_overlap = super::overlap(bounds);
        detail
    }

    /// Count physical allocations reachable only through replaced pictures.
    /// A merge can reuse value pages even after replacing all the key files.
    pub(super) fn retained<'a>(
        live: impl Iterator<Item = &'a Arc<Self>>,
        past: &[Arc<Self>],
    ) -> super::Retained {
        let mut files = std::collections::HashSet::new();
        let mut memory = waiting::Memory::default();
        let mut total = super::Retained::default();
        for (old, picture) in live
            .map(|p| (false, p))
            .chain(past.iter().map(|p| (true, p)))
        {
            for (_, file) in picture.files() {
                match &file.data {
                    Data::Waiting(keys) if files.insert((true, Arc::as_ptr(keys) as usize)) => {
                        let before = memory.index + memory.encoded + memory.frames;
                        let held = memory.held;
                        keys.measure(&mut memory);
                        if old {
                            total.sources += 1;
                            total.run_bytes +=
                                memory.index + memory.encoded + memory.frames - before;
                            total.held_bytes += memory.held - held;
                        }
                    }
                    Data::Packed(run) if files.insert((false, run.storage_id())) && old => {
                        total.sources += 1;
                        total.run_bytes += run.stored_len();
                        total.held_bytes += run.held_bytes();
                    }
                    _ => (),
                }
            }
        }
        total.bytes = total.run_bytes + total.held_bytes;
        total
    }

    /// Count physical files once even while a piece has split their views.
    pub(super) fn storage(&self) -> (usize, usize, usize) {
        Self::inventory(self.rows.iter().flat_map(|r| r.files.iter()))
    }

    fn inventory<'a>(entries: impl Iterator<Item = &'a File>) -> (usize, usize, usize) {
        let mut files = std::collections::HashSet::new();
        let mut values = std::collections::HashSet::new();
        let mut stored = 0;
        let mut logical = 0;
        for file in entries {
            match &file.data {
                Data::Waiting(keys) if files.insert((true, Arc::as_ptr(keys) as usize)) => {
                    stored += keys.stored(&mut values);
                    logical += keys.weight as usize - keys.n * crate::run::RECORD_INPUT_OVERHEAD;
                }
                Data::Packed(run) if files.insert((false, run.storage_id())) => {
                    stored += run.stored_len();
                    logical += run.payload_bytes();
                }
                _ => (),
            }
        }
        (files.len(), stored, logical)
    }

    /// Deduplicated packed runs in age order (oldest first).
    pub(super) fn packed_runs(&self) -> Vec<Packed> {
        let mut seen = std::collections::HashSet::new();
        let mut runs = Vec::new();
        for row in &self.rows {
            if row.form == Form::Waiting {
                continue;
            }
            for file in row.files.iter() {
                if let Data::Packed(run) = &file.data
                    && seen.insert(run.storage_id())
                {
                    runs.push(run.clone());
                }
            }
        }
        runs
    }

    /// Stored and raw bytes held by waiting rows, deduplicated across shared
    /// value sources.
    pub(super) fn waiting_training_stats(&self) -> (usize, u64) {
        let mut files = std::collections::HashSet::new();
        let mut values = std::collections::HashSet::new();
        let mut stored = 0usize;
        let mut raw = 0u64;
        for row in &self.rows {
            if row.form != Form::Waiting {
                continue;
            }
            for file in row.files.iter() {
                if let Data::Waiting(keys) = &file.data
                    && files.insert(Arc::as_ptr(keys) as usize)
                {
                    stored = stored.saturating_add(keys.stored(&mut values));
                    raw = raw.saturating_add(keys.weight);
                }
            }
        }
        (stored, raw)
    }

    /// For each settled stripe, returns `(row_id, stale_stored_bytes)` for files
    /// whose dictionary id differs from `active`.
    pub(super) fn stale_dict_stripes(&self, active: Option<u64>) -> Vec<(Id, u64)> {
        self.rows
            .iter()
            .filter(|row| row.form == Form::Stripe && row.owner.is_none())
            .map(|row| {
                let stale: u64 = row
                    .files
                    .iter()
                    .filter_map(|file| match &file.data {
                        Data::Packed(run) if run.dictionary().map(|d| d.id) != active => {
                            Some(run.stored_len() as u64)
                        }
                        _ => None,
                    })
                    .sum();
                (row.id, stale)
            })
            .collect()
    }

    /// Builds evenly spaced settled-layout blocks from waiting files for
    /// dictionary training, calibrating block length to `target_compressed`.
    pub(super) fn sample_waiting_blocks(
        &self,
        limit: usize,
        target_compressed: usize,
        encoding: crate::run::Encoding,
        sample: &mut super::dictionaries::Sample,
    ) -> Result<(), crate::run::CorruptRun> {
        let mut files = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for row in &self.rows {
            if row.form != Form::Waiting {
                continue;
            }
            for file in row.files.iter() {
                if let Data::Waiting(keys) = &file.data
                    && file.end() > 0
                    && seen.insert(Arc::as_ptr(keys) as usize)
                {
                    files.push((keys, file.bounds().0, file.end()));
                }
            }
        }
        if files.is_empty() || limit == 0 {
            return Ok(());
        }
        let mut key_buf = Vec::new();
        let mut values = waiting::Values::default();
        values.begin_scan();
        let mut block = crate::block::BlockBuilder::new();
        // Calibrate target raw block size from the first file so held-out
        // evaluation matches real settled block sizes.
        let mut block_target = crate::run::SAMPLE_CHUNK;
        let mut rec_per_block = 1usize;
        if let Some((file, start, end)) = files.first()
            && let Some(mut pos) = waiting::Position::seek_with(file, start, *end, &mut key_buf)?
        {
            loop {
                let val = values.load(&pos)?;
                let (key, _, _) = pos.head();
                if !block.is_empty() && block.encoded_len() >= crate::run::SAMPLE_CHUNK {
                    break;
                }
                let p = block.project(key, 0, val);
                if block.append_projected(key, 0, val, p).is_err() {
                    break;
                }
                if block.encoded_len() >= crate::run::SAMPLE_CHUNK || !pos.advance()? {
                    break;
                }
            }
            key_buf = pos.take_key();
            if !block.is_empty() {
                let count = block.len();
                block.seal();
                let raw_len = block.sealed().len();
                let stored =
                    crate::run::dictionary_size(&[block.sealed().to_vec()], None, encoding)
                        .saturating_add(8);
                block_target = (target_compressed.saturating_mul(raw_len) / stored.max(1)).clamp(
                    target_compressed.min(crate::run::SAMPLE_CHUNK),
                    crate::run::SAMPLE_CHUNK,
                );
                rec_per_block = ((count * block_target) / raw_len.max(1)).max(1);
                block.clear_sealed();
            }
        }
        let total_weight: u64 = files.iter().map(|(f, _, _)| f.weight).sum::<u64>().max(1);
        let mut remaining_weight = total_weight;
        let mut ordinal = 0usize;
        for (file, start, end) in files {
            if sample.bytes() >= limit {
                break;
            }
            let remaining = limit - sample.bytes();
            let file_budget = ((u128::from(remaining as u64) * u128::from(file.weight))
                .div_ceil(u128::from(remaining_weight)) as usize)
                .clamp(1, remaining);
            remaining_weight = remaining_weight.saturating_sub(file.weight).max(1);
            let want_blocks = file_budget.div_ceil(block_target.max(1)).max(1);
            let stride = if want_blocks.saturating_mul(rec_per_block) >= end {
                0
            } else {
                end.saturating_sub(rec_per_block) / want_blocks
            };
            let Some(mut pos) = waiting::Position::seek_with(file, start, end, &mut key_buf)?
            else {
                continue;
            };
            let mut file_bytes = 0usize;
            let mut more = true;
            while more && file_bytes < file_budget && sample.bytes() < limit {
                let mut added = 0usize;
                while more {
                    let val = values.load(&pos)?;
                    if matches!(val, crate::engine::Value::Tombstone) {
                        added += 1;
                        more = pos.advance()?;
                        continue;
                    }
                    let (key, _, _) = pos.head();
                    if !block.is_empty() && block.encoded_len() >= block_target {
                        break;
                    }
                    let p = block.project(key, 0, val);
                    if block.append_projected(key, 0, val, p).is_err() {
                        if block.is_empty() {
                            more = pos.advance()?;
                        }
                        break;
                    }
                    added += 1;
                    more = pos.advance()?;
                    if block.encoded_len() >= block_target {
                        break;
                    }
                }
                if !block.is_empty() {
                    block.seal();
                    let sealed = block.sealed();
                    let take = sealed
                        .len()
                        .min(crate::run::SAMPLE_CHUNK)
                        .min(limit - sample.bytes());
                    let offset = if sealed.len() > take {
                        ordinal.saturating_mul(crate::run::SAMPLE_CHUNK) % (sealed.len() - take + 1)
                    } else {
                        0
                    };
                    sample.push(&sealed[offset..offset + take]);
                    file_bytes += take;
                    ordinal += 1;
                    block.clear_sealed();
                }
                if stride > added {
                    let mut skip = stride - added;
                    while skip > 0 && more {
                        more = pos.advance()?;
                        skip -= 1;
                    }
                }
            }
            key_buf = pos.take_key();
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn filtered_files(&self) -> Vec<(bool, usize)> {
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

    /// Uses the planner's oldest-first inputs after the first claim.
    pub(super) fn prepare(
        &self,
        pool: &ChunkPool,
        piece: Piece,
        plan: Arc<Plan>,
    ) -> Result<Prepared, Error> {
        let ids = &plan.inputs;
        if plan.space != self.space
            || piece.job != plan.id
            || piece.kind != plan.kind
            || piece.of == 0
            || piece.index >= piece.of
            || piece.kind == Kind::Flush
            || ids.is_empty()
            || self.rows.iter().any(|r| r.id == piece.job)
        {
            return Err(Error::Stale);
        }
        let at = Row::find(&self.rows, ids).ok_or(Error::Stale)?;
        let inputs = &self.rows[at..at + ids.len()];
        let expected = if piece.kind == Kind::Fold {
            Form::Stripe
        } else {
            Form::Waiting
        };
        if !plan.valid_bottom(&self.rows[..at], inputs)
            || inputs
                .iter()
                .any(|r| r.owner.is_some() || r.form != expected)
        {
            return Err(Error::Stale);
        }
        let (cuts, raw) = cuts::choose(pool, inputs, piece.of as usize)?;
        let done = vec![false; cuts.len() + 1];
        let active = Active::new(pool.ledger(), plan, cuts, raw, done, inputs);
        Ok(Prepared {
            inputs: inputs.iter().map(|r| r.files.clone()).collect(),
            active,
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

struct Intervals {
    plan: Arc<Plan>,
    cuts: Box<[Vec<u8>]>,
    #[cfg(any(test, feature = "diagnostics"))]
    stored: u64,
    #[cfg(feature = "diagnostics")]
    started: std::time::Instant,
    /// Cut weight. Packed blocks and logical records have different sizes.
    raw: u64,
    _charge: Charge,
}

impl Intervals {
    fn span(&self, index: usize) -> Span<'_> {
        Span {
            lo: index.checked_sub(1).map_or(&[], |i| &self.cuts[i]),
            hi: self.cuts.get(index).map(Vec::as_slice),
        }
    }
}

pub(super) struct Prepared {
    inputs: Vec<Pages<File>>,
    active: Active,
}

pub(super) struct Active {
    job: Arc<Intervals>,
    done: Box<[bool]>,
}

impl Active {
    fn new(
        ledger: &Arc<Ledger>,
        plan: Arc<Plan>,
        cuts: Vec<Vec<u8>>,
        raw: u64,
        done: Vec<bool>,
        _inputs: &[Row],
    ) -> Self {
        let bytes = size_of::<Plan>()
            + size_of::<Intervals>()
            + size_of::<Self>()
            // The shared plan and intervals each have an Arc header.
            + 4 * size_of::<usize>()
            + size_of_val(plan.inputs.as_slice())
            + done.len()
            + size_of_val(cuts.as_slice())
            + cuts.iter().map(Vec::len).sum::<usize>();
        let job = Arc::new(Intervals {
            plan,
            cuts: cuts.into_boxed_slice(),
            raw,
            #[cfg(any(test, feature = "diagnostics"))]
            stored: Picture::inventory(_inputs.iter().flat_map(|row| row.files.iter())).1 as u64,
            #[cfg(feature = "diagnostics")]
            started: std::time::Instant::now(),
            _charge: ledger.charge(Account::Directory, bytes),
        });
        Self {
            job,
            done: done.into_boxed_slice(),
        }
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn elapsed_ns(&self) -> u64 {
        self.job.started.elapsed().as_nanos() as u64
    }
}

pub(super) struct Work {
    job: Arc<Intervals>,
    index: usize,
    /// Of each input row, the files that reach into the interval.
    inputs: Vec<Vec<File>>,
    older: Vec<Pages<File>>,
}

impl Work {
    pub(super) fn is_bottom(&self) -> bool {
        self.job.plan.bottom
    }
}

pub(super) struct Output {
    job: Arc<Intervals>,
    index: usize,
    files: Vec<File>,
    edges: Vec<Edges>,
    pub(super) size: u64,
    pub(super) replaced: u64,
}

#[cfg(any(test, feature = "diagnostics"))]
impl Output {
    /// Each input belongs to the job once, however many intervals read it.
    pub(super) fn work(&self, _pool: &ChunkPool) -> (u64, u64) {
        let stored = Picture::inventory(self.files.iter()).1;
        #[cfg(feature = "diagnostics")]
        {
            let slot = crate::chunk::work_slot(Some(1), self.job.plan.bottom);
            let raw_in = if self.index == 0 { self.job.raw } else { 0 };
            let raw_out = self
                .files
                .iter()
                .map(|file| match &file.data {
                    Data::Packed(r) => r.raw_block_bytes() as usize,
                    Data::Waiting(k) => k.weight as usize,
                })
                .sum();
            _pool.work(slot, raw_in as usize, raw_out, stored);
        }
        (
            if self.index == 0 { self.job.stored } else { 0 },
            stored as u64,
        )
    }
}

pub(super) struct Catalog {
    current: Arc<Picture>,
    jobs: Vec<Active>,
}

impl Catalog {
    pub(super) fn new(pool: &ChunkPool, space: SpaceId) -> Self {
        Self {
            current: Picture::new(pool.ledger(), space, 0, vec![]),
            jobs: vec![],
        }
    }

    pub(super) fn pin(&self) -> Arc<Picture> {
        self.current.clone()
    }

    #[cfg(test)]
    pub(super) fn damage_largest_run(&mut self) {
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

    fn publish(&mut self, generation: Id, rows: Vec<Row>) -> Arc<Picture> {
        let next = Picture::new(
            self.current._charge.ledger(),
            self.current.space,
            generation,
            rows,
        );
        std::mem::replace(&mut self.current, next)
    }

    /// Publish a whole table, in planner order. The caller routes by
    /// never-reused space id. A dropped space leaves no publisher.
    pub(super) fn flush(
        &mut self,
        space: SpaceId,
        table: Id,
        stripe: Option<Id>,
        batch: Batch,
    ) -> Result<Arc<Picture>, Error> {
        if space != self.current.space
            || table <= self.current.generation
            || self.current.rows.iter().any(|r| r.id == table)
        {
            return Err(Error::Stale);
        }
        let mut rows = self.current.rows.clone();
        if let Some(id) = stripe {
            let first = batch.0.first().unwrap();
            if !matches!(first.data, Data::Packed(_))
                || rows.iter().any(|r| {
                    r.files
                        .last()
                        .is_some_and(|f| f.max_key() >= first.bounds().0)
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
                        files: batch.0,
                        start: 0,
                    },
                );
            } else {
                let last = rows[..at]
                    .last_mut()
                    .filter(|r| r.id == id && r.owner.is_none())
                    .ok_or(Error::Stale)?;
                for file in batch.0.iter() {
                    last.files.push(file.clone());
                }
            }
        } else {
            let form = match batch.0.first().unwrap().data {
                Data::Waiting(_) => Form::Waiting,
                Data::Packed(_) => Form::Gathered,
            };
            rows.push(Row {
                id: table,
                form,
                owner: None,
                files: batch.0,
                start: 0,
            });
        }
        Ok(self.publish(table, rows))
    }

    /// Install the actual interval count before any sibling can be claimed.
    pub(super) fn install(
        &mut self,
        planner: &mut Planner,
        piece: &mut Piece,
        prepared: Prepared,
    ) -> Result<Arc<Picture>, Error> {
        let of = prepared.active.done.len() as u32;
        let old = self.begin(prepared)?;
        planner.installed(piece, of);
        Ok(old)
    }

    fn begin(&mut self, prepared: Prepared) -> Result<Arc<Picture>, Error> {
        let Prepared { inputs, active } = prepared;
        let job = &active.job;
        let at = Row::find(&self.current.rows, &job.plan.inputs).ok_or(Error::Stale)?;
        if job.plan.space != self.current.space
            || self.current.rows.iter().any(|r| r.id == job.plan.id)
        {
            return Err(Error::Stale);
        }
        let mut rows = self.current.rows.clone();
        let end = at + inputs.len();
        for (r, seen) in rows[at..end].iter_mut().zip(&inputs) {
            if r.owner.is_some() || !r.files.same_root(seen) {
                return Err(Error::Stale);
            }
            r.owner = Some(job.plan.id);
        }
        let form = Form::output(job.plan.kind);
        rows.insert(
            end,
            Row {
                id: job.plan.id,
                form,
                owner: Some(job.plan.id),
                files: Pages::default(),
                start: 0,
            },
        );
        self.jobs.push(active);
        Ok(self.publish(self.current.generation, rows))
    }

    pub(super) fn active(&self, id: Id) -> bool {
        self.jobs.iter().any(|a| a.job.plan.id == id)
    }

    pub(super) fn take(&self, piece: Piece) -> Result<Work, Error> {
        let index = piece.index as usize;
        let active = self
            .jobs
            .iter()
            .find(|a| a.job.plan.id == piece.job)
            .ok_or(Error::Stale)?;
        let job = &active.job;
        if job.plan.kind != piece.kind
            || active.done.len() != piece.of as usize
            || active.done.get(index) != Some(&false)
        {
            return Err(Error::Stale);
        }
        let at = Row::find(&self.current.rows, &job.plan.inputs).ok_or(Error::Stale)?;
        let inputs = self.current.rows[at..at + job.plan.inputs.len()]
            .iter()
            .map(|r| r.files.range(r.touched(job.span(index))).cloned().collect())
            .collect();
        Ok(Work {
            job: job.clone(),
            index,
            inputs,
            older: if piece.kind == Kind::Gather {
                self.current.rows[..at]
                    .iter()
                    .filter(|r| r.form == Form::Stripe)
                    .map(|r| r.files.clone())
                    .collect()
            } else {
                Vec::new()
            },
        })
    }

    /// The planner owns the count, the catalog the identity of finished
    /// intervals. Nothing changes on either side until both accept the piece.
    pub(super) fn finish(
        &mut self,
        planner: &mut Planner,
        piece: Piece,
        output: Output,
    ) -> Result<(Arc<Picture>, Option<Active>), Error> {
        let plan = &output.job.plan;
        if piece.job != plan.id || piece.index as usize != output.index {
            return Err(Error::Stale);
        }
        let size = output.size;
        let replaced = output.replaced;
        let last = planner
            .publication(plan, output.job.cuts.len() + 1, size)
            .ok_or(Error::Stale)?;
        let retired = self.exchange(output, last)?;
        let finished = planner.finish(piece, size, replaced);
        debug_assert!(finished);
        Ok(retired)
    }

    /// Completion is atomic with the last interval. A duplicate (even of
    /// an empty piece) or work from another incarnation cannot be applied.
    fn exchange(
        &mut self,
        output: Output,
        last: bool,
    ) -> Result<(Arc<Picture>, Option<Active>), Error> {
        let Output {
            job,
            index,
            files,
            edges,
            ..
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
        let at = Row::find(&self.current.rows, &job.plan.inputs).ok_or(Error::Stale)?;
        let end = at + job.plan.inputs.len();
        let mut rows = self.current.rows.clone();
        if rows.get(end).is_none_or(|r| r.id != job.plan.id)
            || rows[at..=end].iter().any(|r| r.owner != Some(job.plan.id))
        {
            return Err(Error::Stale);
        }
        for (row, edges) in rows[at..end].iter_mut().zip(&edges) {
            row.clear(job.span(index), edges);
        }
        let out = &mut rows[end].files;
        if let Some(first) = files.first() {
            let at = out.partition_point(|f| f.max_key() < first.bounds().0);
            for (i, file) in files.into_iter().enumerate() {
                out.insert(at + i, file);
            }
        }
        active.done[index] = true;
        let finished = last.then(|| {
            rows[end].owner = None;
            let empty = rows[end].files.is_empty() && job.plan.kind != Kind::Merge;
            rows.drain(at..end + usize::from(empty));
            self.jobs.swap_remove(slot)
        });
        Ok((self.publish(self.current.generation, rows), finished))
    }
}
