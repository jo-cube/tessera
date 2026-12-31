//! A worker reads its interval from the files that reach into it, and looks
//! up which keys remain next to it in those that cross. Outputs are sealed
//! before they can enter the publisher.
use super::*;
use crate::block::Value;
use crate::run::{
    LookupWorkspace, MergeCursor, MergeWorkspace, ReadWorkspace, RunBuilder, RunList, input_len,
};
use std::ops::Bound;

/// Files a key run has at least. A file is freed as a whole, so this bounds
/// what a later job holds back behind its frontier to a share of each run.
const FILES: u64 = 16;

/// Except that a small run is not cut into files of fewer raw bytes.
const SMALLEST_FILE: u64 = 64 << 10;

struct Stripes<'a> {
    files: Vec<&'a File>,
    groups: Vec<Range<usize>>,
}
impl std::fmt::Debug for Stripes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(&self.groups).finish()
    }
}
impl RunList for Stripes<'_> {
    fn run(&self, position: usize) -> &Packed {
        self.files[position].run()
    }
}

/// A fold can mix re-encoded winners, copied blocks and whole files.
/// Only a nonempty builder can be sealed or retried after RunFull.
struct FoldOutput<'a, B> {
    build: B,
    out: RunBuilder<'a>,
    files: Vec<Data>,
    bytes: usize,
    size: u64,
}

impl<'a, B: Fn() -> RunBuilder<'a>> FoldOutput<'a, B> {
    fn new(build: B) -> Self {
        let mut out = build();
        out.batch_accounting();
        Self {
            build,
            out,
            files: Vec::new(),
            bytes: 0,
            size: 0,
        }
    }

    fn seal(&mut self) {
        if self.bytes != 0 {
            let next = (self.build)();
            let full = std::mem::replace(&mut self.out, next);
            self.files.push(Data::Packed(full.finish()));
            self.out.batch_accounting();
            self.bytes = 0;
        }
    }

    fn room(&self) -> usize {
        super::super::TARGET_RUN_LEN.saturating_sub(self.bytes)
    }

    fn count(&mut self, weight: usize) {
        self.size += weight as u64;
        self.bytes += weight;
    }

    fn add(&mut self, cursor: &mut MergeCursor<'_>) -> Result<(), waiting::Error> {
        let (r, copy) = cursor.for_fold(&mut self.out)?;
        let weight = match r.value {
            Value::Bytes(v) if copy => {
                r.key.len() + crate::run::words::original(v) + crate::run::RECORD_INPUT_OVERHEAD
            }
            _ => input_len(r.key, r.value),
        };
        let append = |b: &mut RunBuilder<'_>| {
            if copy {
                b.add_encoded(r.key, r.value)
            } else {
                b.add(r.key, r.value)
            }
        };
        if weight > self.room() {
            self.seal();
        }
        match append(&mut self.out) {
            Err(crate::block::BuildError::RunFull) if self.bytes != 0 => {
                self.seal();
                append(&mut self.out)?;
            }
            result => result?,
        }
        self.count(weight);
        Ok(())
    }

    fn finish(mut self) -> (Vec<Data>, u64) {
        if self.bytes != 0 {
            self.files.push(Data::Packed(self.out.finish()));
        }
        (self.files, self.size)
    }
}

/// Per-worker scratch reused across consecutive gathers and folds so page
/// buffers and decompression contexts are not reallocated per piece.
#[derive(Default)]
pub(in crate::engine) struct Scratch {
    gather: waiting::Values,
    gather_charge: Option<Charge>,
    fold: MergeWorkspace,
    edges: ReadWorkspace,
    sample: LookupWorkspace,
}

impl Scratch {
    pub(in crate::engine) fn limit_gather(&mut self, bytes: usize) {
        self.gather.limit_gather(bytes);
    }

    /// Drops cached gather pages and large fold buffers when a worker goes idle.
    pub(in crate::engine) fn release(&mut self) {
        self.gather.release_cache(&mut self.gather_charge);
        self.fold.trim(0);
        self.edges.trim(0);
        self.sample.trim(0);
    }

    pub(in crate::engine) fn release_gather(&mut self) {
        self.gather.release_cache(&mut self.gather_charge);
    }
}

impl Work {
    pub(in crate::engine) fn build_with<'a>(
        self,
        pool: &ChunkPool,
        scratch: &mut Scratch,
        prefix: crate::PrefixFilter,
        active: &'a crate::run::Dictionaries,
        builder: impl Fn(Option<&'a Arc<crate::run::SharedDictionary>>) -> RunBuilder<'a>,
    ) -> Result<Output, waiting::Error> {
        let span = self.job.span(self.index);
        // Split only the build. The worker still publishes the original interval
        // and accounts for its two outer edges exactly once. A merge moves keys
        // without re-encoding any values.
        let mut lo = span.lo;
        let mut files = Vec::new();
        let mut size = 0;
        let mut replaced = 0u64;
        loop {
            let (dict, end) = active.at(lo);
            let cut = end
                .filter(|&k| self.job.plan.kind != Kind::Merge && span.hi.is_none_or(|hi| k < hi));
            let part = Span {
                lo,
                hi: cut.or(span.hi),
            };
            let (data, bytes, dead) =
                self.build_range(pool, scratch, prefix, part, || builder(dict))?;
            files.extend(data.into_iter().map(|data| File::new(pool.ledger(), data)));
            size += bytes;
            replaced = replaced.saturating_add(dead);
            let Some(next) = cut else { break };
            lo = next;
        }
        let edges = self
            .inputs
            .iter()
            .map(|row| edges(row, span, &mut scratch.edges));
        Ok(Output {
            edges: edges.collect::<Result<_, _>>()?,
            job: self.job,
            index: self.index,
            files,
            size,
            replaced,
        })
    }

    fn build_range<'a>(
        &self,
        pool: &ChunkPool,
        scratch: &mut Scratch,
        prefix: crate::PrefixFilter,
        span: Span<'_>,
        builder: impl Fn() -> RunBuilder<'a>,
    ) -> Result<(Vec<Data>, u64, u64), waiting::Error> {
        let mut replaced = 0u64;
        let (data, size) = if self.job.plan.kind == Kind::Fold {
            scratch.release_gather();
            self.fold(scratch, &builder, span)?
        } else {
            let inputs: Vec<_> = self
                .inputs
                .iter()
                .flatten()
                .map(|f| f.keys().clone())
                .collect();
            let data = waiting::split_full(&inputs, span, &mut |span| {
                if self.job.plan.kind == Kind::Merge {
                    scratch.release_gather();
                    let target = (self.job.raw / FILES).max(SMALLEST_FILE);
                    return Ok(waiting::merge(pool, &inputs, span, target, prefix)?
                        .into_iter()
                        .map(Data::Waiting)
                        .collect());
                }
                let keep = |_: &[u8]| !self.job.plan.bottom;
                let mut sampled = 0u64;
                let mut rows = 0u64;
                let mut shadowed = 0u64;
                let mut tombstones = 0u64;
                // Count retained markers exactly. Sample the size of the
                // *previous* record: a short delete may hide a large value.
                let sample = |key: &[u8], delete: bool| {
                    if self.job.plan.bottom {
                        return;
                    }
                    if delete {
                        tombstones += input_len(key, Value::Tombstone) as u64;
                    }
                    if rows.is_multiple_of(1024) {
                        sampled += 1;
                        shadowed += self.shadowed_bytes(key, &mut scratch.sample);
                    }
                    rows += 1;
                };
                let (run, _) = waiting::gather::build(
                    pool,
                    &inputs,
                    span,
                    builder(),
                    &mut scratch.gather,
                    &mut scratch.gather_charge,
                    keep,
                    sample,
                )?;
                // A failed oversized attempt will be retried as two spans.
                // Only successful spans contribute their estimates.
                replaced = replaced.saturating_add(
                    tombstones.saturating_add(
                        (u128::from(shadowed) * u128::from(rows) / u128::from(sampled.max(1)))
                            .min(u128::from(u64::MAX)) as u64,
                    ),
                );
                Ok(if run.logical_len() == 0 {
                    vec![]
                } else {
                    vec![Data::Packed(run)]
                })
            })?;
            let size = data
                .iter()
                .map(|d| match d {
                    Data::Waiting(k) => k.weight,
                    Data::Packed(r) => r.logical_len() as u64,
                })
                .sum();
            (data, size)
        };
        Ok((data, size, replaced))
    }

    /// A filter can rule out a key but cannot establish its presence.
    /// Stop at the first version, even if it is an already counted marker.
    fn shadowed_bytes(&self, key: &[u8], sample: &mut LookupWorkspace) -> u64 {
        let mut hash = None;
        for files in self.older.iter().rev() {
            let i = files.partition_point(|f| f.max_key() < key);
            let Some(file) = files.get(i).filter(|f| f.bounds().0 <= key) else {
                continue;
            };
            let run = file.run();
            if run.filter_matches(&mut hash, key) != Some(false)
                && let Ok(Some(found)) = sample.get(run.view(), key, 0, None)
            {
                return match sample.value(found) {
                    Value::Tombstone => 0,
                    value => input_len(key, value) as u64,
                };
            }
        }
        0
    }

    /// Use a single packed cursor per stripe even for very many files.
    fn fold<'a>(
        &self,
        scratch: &mut Scratch,
        builder: impl Fn() -> RunBuilder<'a>,
        span: Span<'_>,
    ) -> Result<(Vec<Data>, u64), waiting::Error> {
        if self.inputs.len() == 1 {
            return self.fold_single(scratch, builder, span);
        }
        let mut end = 0;
        let groups = self
            .inputs
            .iter()
            .map(|files| {
                let start = end;
                end += files.len();
                start..end
            })
            .filter(|group| !group.is_empty())
            .collect();
        let stripes = Stripes {
            files: self.inputs.iter().flatten().collect(),
            groups,
        };
        let mut cursor = MergeCursor::grouped(
            &stripes,
            stripes.groups.iter().rev().cloned(),
            &mut scratch.fold,
        );
        let hi = span.hi.map_or(Bound::Unbounded, Bound::Excluded);
        cursor.seek_range(span.lo, hi, None)?;

        let mut output = FoldOutput::new(builder);
        let mut previous = None::<Vec<u8>>;
        while cursor.advance()? {
            // Equal keys are different ages. The first input wins, even
            // for a tombstone that is itself discarded at the bottom.
            let (key, delete) = cursor.current_key().unwrap();
            if previous.as_deref() == Some(key) {
                continue;
            }
            let last = previous.get_or_insert_default();
            last.clear();
            last.extend_from_slice(key);
            if delete && self.job.plan.bottom {
                continue;
            }
            if self.job.plan.bottom
                && let Some(weight) = output.out.copy_large_winner(&cursor, output.room())?
            {
                output.count(weight);
                continue;
            }
            output.add(&mut cursor)?;
        }
        Ok(output.finish())
    }

    /// Re-encodes the bottom stripe, passing through whole interior files
    /// that already match the target dictionary and filter policy.
    fn fold_single<'a>(
        &self,
        scratch: &mut Scratch,
        builder: impl Fn() -> RunBuilder<'a>,
        span: Span<'_>,
    ) -> Result<(Vec<Data>, u64), waiting::Error> {
        debug_assert!(self.job.plan.bottom);
        let mut output = FoldOutput::new(builder);
        let target_dict = output.out.dictionary_id();
        let hi = span.hi.map_or(Bound::Unbounded, Bound::Excluded);
        for file in &self.inputs[0] {
            let run = file.run();
            let interior =
                file.bounds().0 >= span.lo && span.hi.is_none_or(|hi| file.bounds().1 < hi);
            let fresh = interior
                && run.dictionary().map(|d| d.id) == target_dict
                && run.filter().is_none()
                && !run.reclaimable();
            if fresh {
                output.seal();
                output.size += run.logical_len() as u64;
                output.files.push(Data::Packed(run.clone()));
                continue;
            }
            let stripes = Stripes {
                files: vec![file],
                groups: std::iter::once(0..1).collect(),
            };
            let mut cursor =
                MergeCursor::grouped(&stripes, std::iter::once(0..1), &mut scratch.fold);
            cursor.seek_range(span.lo, hi, None)?;
            while cursor.advance()? {
                let (_, delete) = cursor.current_key().unwrap();
                if !delete {
                    output.add(&mut cursor)?;
                }
            }
        }
        Ok(output.finish())
    }
}

/// Reads at most a group or two blocks at each end of the interval.
pub(super) fn edges(
    row: &[File],
    span: Span<'_>,
    scratch: &mut ReadWorkspace,
) -> Result<Edges, waiting::Error> {
    let mut edges = Edges::default();
    if let Some(file) = row.first().filter(|f| f.bounds().0 < span.lo) {
        edges.below = match &file.data {
            Data::Waiting(keys) => keys.around(span.lo)?.0,
            Data::Packed(run) => run
                .bounded(None, Some(span.lo), scratch)?
                .map(|r| (r.key_range().unwrap().max.to_vec(), 0)),
        };
    }
    if let (Some(file), Some(hi)) = (row.last(), span.hi)
        && file.bounds().1 >= hi
    {
        edges.above = match &file.data {
            Data::Waiting(keys) => keys.around(hi)?.1,
            Data::Packed(run) => run
                .bounded(Some(hi), None, scratch)?
                .map(|r| r.key_range().unwrap().min.to_vec()),
        };
    }
    Ok(edges)
}
