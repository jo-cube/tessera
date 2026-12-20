//! A worker reads its interval from the files that reach into it, and looks
//! up which keys remain next to it in those that cross. Outputs are sealed
//! before they can enter the publisher.
use super::*;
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
    #[cfg(test)]
    pub(in crate::engine) fn build(self, pool: &ChunkPool) -> Result<Output, waiting::Error> {
        let mut scratch = Scratch::default();
        self.build_with(pool, &mut scratch, crate::PrefixFilter::None, || {
            RunBuilder::in_pool(
                crate::run::Codec::Zstd,
                crate::run::TARGET_BLOCK_COMPRESSED,
                pool,
            )
        })
    }

    pub(in crate::engine) fn build_with<'a>(
        self,
        pool: &ChunkPool,
        scratch: &mut Scratch,
        prefix: crate::PrefixFilter,
        builder: impl Fn() -> RunBuilder<'a>,
    ) -> Result<Output, waiting::Error> {
        let span = self.job.span(self.index);
        let mut sampled = 0u64;
        let mut hits = 0u64;
        let (data, size) = if self.job.kind == Kind::Fold {
            scratch.release_gather();
            self.fold(scratch, &builder, span)?
        } else {
            let inputs: Vec<_> = self
                .inputs
                .iter()
                .flatten()
                .map(|f| f.keys().clone())
                .collect();
            let mut rows = 0usize;
            let data = waiting::split_full(&inputs, span, &mut |span| {
                if self.job.kind == Kind::Merge {
                    scratch.release_gather();
                    let target = (self.job.size / FILES).max(SMALLEST_FILE);
                    return Ok(
                        waiting::merge(pool, &inputs, span, target, prefix, |_| true)?
                            .into_iter()
                            .map(Data::Waiting)
                            .collect(),
                    );
                }
                let keep = |_: &[u8]| !self.job.bottom;
                // Sample older stripes to estimate dead bytes. Kept tombstones
                // in a non-bottom stripe are always dead weight; upper stripes
                // answer from their filters and a filterless bottom stripe does
                // a point probe once per sample interval.
                let sample = |key: &[u8], delete: bool| {
                    if !self.job.bottom && rows.is_multiple_of(1024) {
                        sampled += 1;
                        let mut hash = None;
                        let hit = delete
                            || self.older.iter().rev().any(|files| {
                                let i = files.partition_point(|f| f.max_key() < key);
                                files.get(i).is_some_and(|f| {
                                    if f.bounds().0 > key {
                                        return false;
                                    }
                                    let run = f.run();
                                    if run.filter().is_some() {
                                        !run.excludes(key, &mut hash)
                                    } else {
                                        scratch
                                            .sample
                                            .get(run.view(), key, 0, None)
                                            .ok()
                                            .flatten()
                                            .is_some()
                                    }
                                })
                            });
                        hits += u64::from(hit);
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
        let edges = self
            .inputs
            .iter()
            .map(|row| edges(row, span, &mut scratch.edges));
        Ok(Output {
            edges: edges.collect::<Result<_, _>>()?,
            job: self.job,
            index: self.index,
            files: data
                .into_iter()
                .map(|data| File::new(pool.ledger(), data))
                .collect(),
            size,
            replaced: ((u128::from(size) * u128::from(hits)) / u128::from(sampled.max(1))) as u64,
        })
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

        let mut out = builder();
        out.batch_accounting();
        let mut files = vec![];
        let mut previous = None::<Vec<u8>>;
        let mut size = 0;
        let mut bytes = 0;
        while cursor.advance()? {
            // Equal keys are different ages. The first input wins, even
            // for a tombstone that is itself discarded at the bottom.
            let (key, _, delete) = cursor.current_key().unwrap();
            if previous.as_deref() == Some(key) {
                continue;
            }
            let last = previous.get_or_insert_default();
            last.clear();
            last.extend_from_slice(key);
            if delete && self.job.bottom {
                continue;
            }
            #[cfg(test)]
            let original = stripes.run(cursor.current_input().unwrap()).original(key);
            #[cfg(not(test))]
            let original = 0;
            let r = cursor.current()?.unwrap();
            let weight = input_len(r.key, r.value);
            if bytes != 0 && bytes + weight > super::super::TARGET_RUN_LEN {
                files.push(Data::Packed(out.finish()));
                out = builder();
                out.batch_accounting();
                bytes = 0;
            }
            match out.add_catalog(r.key, original, r.value) {
                Err(crate::block::BuildError::RunFull) if bytes > 0 => {
                    files.push(Data::Packed(out.finish()));
                    out = builder();
                    out.batch_accounting();
                    bytes = 0;
                    out.add_catalog(r.key, original, r.value)?;
                }
                result => result?,
            }
            size += weight as u64;
            bytes += weight;
        }
        if bytes > 0 {
            files.push(Data::Packed(out.finish()));
        }
        Ok((files, size))
    }

    /// Re-encodes one stripe in place, passing through whole interior files
    /// that already match the target dictionary and filter policy.
    fn fold_single<'a>(
        &self,
        scratch: &mut Scratch,
        builder: impl Fn() -> RunBuilder<'a>,
        span: Span<'_>,
    ) -> Result<(Vec<Data>, u64), waiting::Error> {
        let mut out = builder();
        out.batch_accounting();
        let target_dict = out.dictionary_id();
        let want_filter = !self.job.bottom;
        let hi = span.hi.map_or(Bound::Unbounded, Bound::Excluded);
        let mut files = Vec::new();
        let mut size = 0u64;
        let mut bytes = 0usize;
        for file in &self.inputs[0] {
            let run = file.run();
            let interior =
                file.bounds().0 >= span.lo && span.hi.is_none_or(|hi| file.bounds().1 < hi);
            let fresh = interior
                && run.dictionary().map(|d| d.id) == target_dict
                && run.filter().is_some() == want_filter
                && (!self.job.bottom || !run.reclaimable());
            if fresh {
                if bytes > 0 {
                    files.push(Data::Packed(out.finish()));
                    out = builder();
                    out.batch_accounting();
                    bytes = 0;
                }
                size += run.logical_len() as u64;
                files.push(Data::Packed(run.clone()));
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
                let (key, _, delete) = cursor.current_key().unwrap();
                if delete && self.job.bottom {
                    continue;
                }
                #[cfg(test)]
                let original = run.original(key);
                #[cfg(not(test))]
                let original = {
                    let _ = key;
                    0
                };
                let r = cursor.current()?.unwrap();
                let weight = input_len(r.key, r.value);
                if bytes != 0 && bytes + weight > super::super::TARGET_RUN_LEN {
                    files.push(Data::Packed(out.finish()));
                    out = builder();
                    out.batch_accounting();
                    bytes = 0;
                }
                match out.add_catalog(r.key, original, r.value) {
                    Err(crate::block::BuildError::RunFull) if bytes > 0 => {
                        files.push(Data::Packed(out.finish()));
                        out = builder();
                        out.batch_accounting();
                        bytes = 0;
                        out.add_catalog(r.key, original, r.value)?;
                    }
                    result => result?,
                }
                size += weight as u64;
                bytes += weight;
            }
        }
        if bytes > 0 {
            files.push(Data::Packed(out.finish()));
        }
        Ok((files, size))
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
