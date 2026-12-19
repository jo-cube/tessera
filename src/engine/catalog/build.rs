//! A worker owns only the groups in its interval. Outputs are sealed
//! before they can enter the publisher.
use super::*;
use crate::run::{
    Codec, MergeCursor, MergeWorkspace, RunBuilder, RunList, TARGET_BLOCK_COMPRESSED, input_len,
};
use std::ops::Range;

struct Stripes<'a> {
    batches: &'a [Batch],
    groups: Vec<Range<usize>>,
}
impl std::fmt::Debug for Stripes<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(&self.groups).finish()
    }
}
impl RunList for Stripes<'_> {
    fn run(&self, position: usize) -> &Packed {
        let i = self.groups.partition_point(|r| r.end <= position);
        self.batches[i].files[position - self.groups[i].start].run()
    }
}

impl Work {
    pub(in crate::engine) fn build(self, pool: &ChunkPool) -> Result<Output, waiting::Error> {
        let index = self.index;
        let (files, size) = if self.job.kind == Kind::Fold {
            self.fold(pool)?
        } else {
            let inputs: Vec<_> = self
                .inputs
                .iter()
                .flat_map(|b| b.files.iter())
                .map(|file| {
                    let File::Waiting(keys) = file else {
                        unreachable!("waiting inputs")
                    };
                    keys.clone()
                })
                .collect();
            if self.job.kind == Kind::Merge {
                let keys = waiting::merge(pool, &inputs, |_| true)?;
                let size = keys.weights().map(|(_, w)| w).sum();
                (vec![File::Waiting(keys)], size)
            } else {
                let (run, _) =
                    waiting::gather::gather(pool, &inputs, None, |_| !self.job.bottom, |_, s| s)?;
                let size = run.logical_len() as u64;
                (vec![File::packed(run, pool.ledger())], size)
            }
        };
        let batch = (size != 0).then(|| Batch::new(pool, index, files));
        Ok(Output {
            job: self.job,
            index,
            batch,
            size,
        })
    }

    /// Use a single packed cursor per stripe even for very many files.
    fn fold(&self, pool: &ChunkPool) -> Result<(Vec<File>, u64), waiting::Error> {
        let mut end = 0;
        let groups = self
            .inputs
            .iter()
            .map(|b| {
                let start = end;
                end += b.files.len();
                start..end
            })
            .collect();
        let stripes = Stripes {
            batches: &self.inputs,
            groups,
        };
        let mut scratch = MergeWorkspace::default();
        let mut cursor =
            MergeCursor::grouped(&stripes, stripes.groups.iter().cloned(), &mut scratch);
        let builder = || RunBuilder::in_pool(Codec::Zstd, TARGET_BLOCK_COMPRESSED, pool);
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
                files.push(File::packed(out.finish(), pool.ledger()));
                out = builder();
                bytes = 0;
            }
            out.add(r.key, r.seq, r.value)?;
            size += weight as u64;
            bytes += weight;
        }
        if bytes > 0 {
            files.push(File::packed(out.finish(), pool.ledger()));
        }
        Ok((files, size))
    }
}
