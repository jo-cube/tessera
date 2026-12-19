//! Flush boundaries, common to every worker for the lifetime of a table.
use super::*;
use crate::memtable::{HeapEntry, pop_and_advance};
use std::collections::BinaryHeap;

pub(super) struct Plan {
    cuts: Vec<Vec<u8>>,
    spaces: BTreeMap<u32, Target>,
}

struct Target {
    above: bool,
    dictionary: Option<Arc<SharedDictionary>>,
}

pub(super) struct Bounds {
    cuts: Vec<Vec<u8>>,
    ranges: Vec<Range>,
}

struct Range {
    id: u32,
    first: Vec<u8>,
    last: Vec<u8>,
    ascending: bool,
}

impl Bounds {
    pub(super) fn choose(cohort: &Cohort, of: u32) -> Self {
        let cuts = flush_job::split_keys(cohort, of as usize);
        let mut ranges = Vec::new();
        for &id in cohort.accepted.keys() {
            let prefix = KeyPrefix::new(id);
            // Prefixes end with a byte below 128, so this cannot overflow.
            let mut end = prefix.as_bytes().to_vec();
            *end.last_mut().unwrap() += 1;
            // With no older keys, disjointness alone says nothing about
            // append order. Sample the first few keys in each partition
            // during the lower-bound seek. A mistaken prediction costs
            // work only. The high key still proves every later extension.
            let mut ascending = true;
            let first = cohort
                .tables()
                .filter_map(|t| {
                    let mut rows = t.iter_from_in(prefix.key(&[])).peekable();
                    let first = rows.peek()?.key;
                    ascending = ascending
                        && rows
                            .take(8)
                            .take_while(|r| r.key.starts_with(prefix.as_bytes()))
                            .is_sorted_by_key(|r| r.seq);
                    Some(first)
                })
                .min()
                .and_then(|k| k.strip_prefix(prefix.as_bytes()));
            if let Some(first) = first {
                let last = cohort
                    .tables()
                    .filter_map(|t| t.before(&end))
                    .max()
                    .unwrap();
                ranges.push(Range {
                    id,
                    first: first.to_vec(),
                    last: last[prefix.as_bytes().len()..].to_vec(),
                    ascending,
                });
            }
        }
        Self { cuts, ranges }
    }

    pub(super) fn install(self, state: &mut State) -> Plan {
        let mut spaces = BTreeMap::new();
        for Range {
            id,
            first,
            last,
            ascending,
        } in self.ranges
        {
            let Some(space) = state.spaces.get_mut(&id) else {
                continue;
            };
            let above = space.high.as_ref().map_or(ascending, |high| first > *high);
            if space.high.as_ref().is_none_or(|high| last > *high) {
                space.high = Some(last);
            }
            spaces.insert(
                id,
                Target {
                    above,
                    dictionary: space.context.active(),
                },
            );
        }
        Plan {
            cuts: self.cuts,
            spaces,
        }
    }
}

pub(super) type Slice = Vec<(u32, catalog::Data)>;

impl Plan {
    pub(super) fn build(
        &self,
        core: &Core,
        cohort: &Cohort,
        index: usize,
    ) -> Result<Slice, waiting::Error> {
        let mut slice = Slice::new();
        if index > self.cuts.len() {
            return Ok(slice);
        }
        let lo = index.checked_sub(1).map_or(&[][..], |i| &self.cuts[i]);
        let mut iters: Vec<_> = cohort
            .tables()
            .map(|t| t.iter_from_in(Key::plain(lo)))
            .collect();
        let mut heap = BinaryHeap::new();
        for (i, iter) in iters.iter_mut().enumerate() {
            if let Some(r) = iter.next() {
                heap.push(HeapEntry(r, i));
            }
        }
        let mut rows = Vec::new();
        let mut current = None;
        while let Some(mut r) = pop_and_advance(&mut heap, &mut iters) {
            if self
                .cuts
                .get(index)
                .is_some_and(|end| r.key >= end.as_slice())
            {
                break;
            }
            while heap.peek().is_some_and(|e| e.0.key == r.key) {
                pop_and_advance(&mut heap, &mut iters);
            }
            let (id, key) = KeyPrefix::split(r.key).unwrap();
            if current != Some(id) {
                if let Some(previous) = current {
                    self.encode(core, previous, &rows, &mut slice)?;
                    rows.clear();
                }
                current = Some(id);
            }
            r.key = key;
            rows.push(r);
        }
        if let Some(id) = current {
            self.encode(core, id, &rows, &mut slice)?;
        }
        Ok(slice)
    }

    fn encode(
        &self,
        core: &Core,
        id: u32,
        rows: &[Record<'_>],
        slice: &mut Slice,
    ) -> Result<(), waiting::Error> {
        match self.file(core, id, rows, slice) {
            Err(waiting::Error::Build(crate::block::BuildError::RunFull)) if rows.len() > 1 => {
                let (left, right) = rows.split_at(rows.len() / 2);
                self.encode(core, id, left, slice)?;
                self.encode(core, id, right, slice)
            }
            result => result,
        }
    }

    fn file(
        &self,
        core: &Core,
        id: u32,
        rows: &[Record<'_>],
        slice: &mut Slice,
    ) -> Result<(), waiting::Error> {
        let Some(target) = self.spaces.get(&id) else {
            return Ok(());
        };
        let dictionary = target.dictionary.as_ref();
        if target.above {
            let mut files = vec![];
            let mut builder = packed(core, dictionary);
            let mut bytes = 0;
            for r in rows {
                let n = crate::run::input_len(r.key, r.value);
                if bytes != 0 && bytes + n > core.target_run_len {
                    files.push(builder.finish());
                    builder = packed(core, dictionary);
                    bytes = 0;
                }
                builder.add_catalog(r.key, r.seq, r.value)?;
                bytes += n;
            }
            files.push(builder.finish());
            slice.extend(files.into_iter().map(|r| (id, catalog::Data::Packed(r))));
        } else {
            let mut encoder = waiting::values::Flush::new(core.encoding, dictionary);
            let stream = encoder.flush(&core.chunks, rows.iter().copied())?;
            slice.push((id, catalog::Data::Waiting(stream)));
        }
        Ok(())
    }
}

pub(super) type Batches = Vec<(u32, FlushReport, catalog::Batch)>;

/// Account from the sealed files, once per table and outside the pool lock.
pub(super) fn assemble(pool: &ChunkPool, slices: BTreeMap<u32, Slice>) -> (Vec<Flushed>, Batches) {
    let mut spaces = BTreeMap::new();
    for (id, file) in slices.into_values().flatten() {
        spaces.entry(id).or_insert_with(Vec::new).push(file);
    }
    spaces
        .into_iter()
        .map(|(id, files)| {
            let batch = catalog::Batch::from_data(pool, files.into_iter());
            let (held, report) = batch.report(id);
            (held, (id, report, batch))
        })
        .unzip()
}
