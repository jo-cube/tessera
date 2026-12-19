//! A worker reads its interval from the files that reach into it, and looks
//! up which keys remain next to it in those that cross. Outputs are sealed
//! before they can enter the publisher.
use super::*;
use crate::run::{MergeCursor, MergeWorkspace, ReadWorkspace, RunBuilder, RunList, input_len};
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

impl Work {
    #[cfg(test)]
    pub(in crate::engine) fn build(self, pool: &ChunkPool) -> Result<Output, waiting::Error> {
        self.build_with(pool, || {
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
        builder: impl Fn() -> RunBuilder<'a>,
    ) -> Result<Output, waiting::Error> {
        let span = self.job.span(self.index);
        let (data, size) = if self.job.kind == Kind::Fold {
            self.fold(&builder, span)?
        } else {
            let inputs: Vec<_> = self
                .inputs
                .iter()
                .flatten()
                .map(|f| f.keys().clone())
                .collect();
            if self.job.kind == Kind::Merge {
                let target = (self.job.size / FILES).max(SMALLEST_FILE);
                let files = waiting::merge(pool, &inputs, span, target, |_| true)?;
                let size = files.iter().map(|f| f.weight).sum();
                (files.into_iter().map(Data::Waiting).collect(), size)
            } else {
                let keep = |_: &[u8]| !self.job.bottom;
                let (run, _) =
                    waiting::gather::build(pool, &inputs, span, builder(), keep, |_, s| s)?;
                let size = run.logical_len() as u64;
                let files = if size == 0 {
                    vec![]
                } else {
                    vec![Data::Packed(run)]
                };
                (files, size)
            }
        };
        let edges = self.inputs.iter().map(|row| edges(row, span));
        Ok(Output {
            edges: edges.collect::<Result<_, _>>()?,
            job: self.job,
            index: self.index,
            files: data
                .into_iter()
                .map(|data| File::new(pool.ledger(), data))
                .collect(),
            size,
        })
    }

    /// Use a single packed cursor per stripe even for very many files.
    fn fold<'a>(
        &self,
        builder: impl Fn() -> RunBuilder<'a>,
        span: Span<'_>,
    ) -> Result<(Vec<Data>, u64), waiting::Error> {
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
        let mut scratch = MergeWorkspace::default();
        let mut cursor =
            MergeCursor::grouped(&stripes, stripes.groups.iter().cloned(), &mut scratch);
        let hi = span.hi.map_or(Bound::Unbounded, Bound::Excluded);
        cursor.seek_range(span.lo, hi, None)?;

        let mut out = builder();
        let mut files = vec![];
        let mut previous = None::<Vec<u8>>;
        let mut size = 0;
        let mut bytes = 0;
        while cursor.advance()? {
            cursor.collapse_copies()?;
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
            let r = cursor.current()?.unwrap();
            let weight = input_len(r.key, r.value);
            if bytes != 0 && bytes + weight > super::super::TARGET_RUN_LEN {
                files.push(Data::Packed(out.finish()));
                out = builder();
                bytes = 0;
            }
            out.add(r.key, r.seq, r.value)?;
            size += weight as u64;
            bytes += weight;
        }
        if bytes > 0 {
            files.push(Data::Packed(out.finish()));
        }
        Ok((files, size))
    }
}

/// Reads at most a group or two blocks at each end of the interval.
pub(super) fn edges(row: &[File], span: Span<'_>) -> Result<Edges, waiting::Error> {
    let mut edges = Edges::default();
    let mut scratch = ReadWorkspace::default();
    if let Some(file) = row.first().filter(|f| f.bounds().0 < span.lo) {
        edges.below = match &file.data {
            Data::Waiting(keys) => keys.around(span.lo)?.0,
            Data::Packed(run) => run
                .bounded(None, Some(span.lo), &mut scratch)?
                .map(|r| (r.key_range().unwrap().max.to_vec(), 0)),
        };
    }
    if let (Some(file), Some(hi)) = (row.last(), span.hi)
        && file.bounds().1 >= hi
    {
        edges.above = match &file.data {
            Data::Waiting(keys) => keys.around(hi)?.1,
            Data::Packed(run) => run
                .bounded(Some(hi), None, &mut scratch)?
                .map(|r| r.key_range().unwrap().min.to_vec()),
        };
    }
    Ok(edges)
}
