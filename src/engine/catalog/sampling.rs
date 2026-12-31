//! What dictionary training reads of a picture: its files, their sizes and
//! a sample of neighbouring rows from packed runs and waiting files.

use super::{Data, Form, Id, Packed, Picture};
use crate::block::{BlockPosition, BlockView, Value};
use crate::engine::dictionaries::Sample;
use crate::run::Run;
use crate::run::waiting::{self, Stream};
use crate::run::{CorruptRun, Dictionaries};
use std::sync::Arc;

/// What a picture holds, each file counted once.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::engine) struct Holding {
    pub(in crate::engine) stored: usize,
    /// Bytes of the packed blocks and of the waiting records, uncompressed.
    pub(in crate::engine) packed: u64,
    expansion: u64,
    pub(in crate::engine) waiting: u64,
    pub(in crate::engine) largest_block: usize,
    pub(in crate::engine) settled: bool,
}

impl Holding {
    /// Turnover counts input bytes. A column block can yield many
    /// times its decoded length in records.
    pub(in crate::engine) fn input(&self) -> u64 {
        self.raw() + self.expansion
    }

    pub(in crate::engine) fn raw(&self) -> u64 {
        self.packed + self.waiting
    }
}

impl super::Held {
    fn stale_bytes(&self, active: &Dictionaries) -> u64 {
        let Data::Packed(run) = &self.data else {
            return 0;
        };
        let (lo, hi) = self.bounds();
        let (dict, end) = active.at(lo);
        if run.dictionary().map(|d| d.id) != dict.map(|d| d.id) || end.is_some_and(|k| k <= hi) {
            run.stored_len() as u64
        } else {
            0
        }
    }
}

impl super::Batch {
    /// A bulk build can span a change of dictionary, even between files.
    pub(in crate::engine) fn has_stale_run(&self, active: &Dictionaries) -> bool {
        self.0.iter().any(|file| file.stale_bytes(active) != 0)
    }
}

impl Picture {
    /// Deduplicated packed runs in age order (oldest first).
    pub(in crate::engine) fn packed_runs(&self) -> Vec<Packed> {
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

    pub(in crate::engine) fn settled(&self) -> bool {
        self.rows.len() == 1 && self.rows[0].form == Form::Stripe && self.rows[0].owner.is_none()
    }

    /// Sizes up everything a training would sample.
    pub(in crate::engine) fn holding(&self) -> Holding {
        let mut holding = Holding {
            settled: self.settled(),
            ..Holding::default()
        };
        for run in self.packed_runs() {
            holding.stored += run.stored_len();
            holding.packed += run.raw_block_bytes();
            holding.expansion += run.column_expansion();
            holding.largest_block = holding.largest_block.max(run.largest_block());
        }
        let mut values = std::collections::HashSet::new();
        for (keys, ..) in self.waiting_files() {
            holding.stored += keys.stored(&mut values);
            holding.waiting += keys.weight;
        }
        holding
    }

    /// Waiting files, each once, with the first key and the rows left of it.
    fn waiting_files(&self) -> Vec<(&Stream, &[u8], usize)> {
        let mut seen = std::collections::HashSet::new();
        let rows = self.rows.iter().filter(|row| row.form == Form::Waiting);
        rows.flat_map(|row| row.files.iter())
            .filter_map(|file| match &file.data {
                Data::Waiting(keys)
                    if file.end() > 0 && seen.insert(Arc::as_ptr(keys) as usize) =>
                {
                    Some((keys, file.bounds().0, file.end()))
                }
                _ => None,
            })
            .collect()
    }

    /// For each settled stripe, returns `(row_id, stale_stored_bytes)` for files
    /// that cross a cut or use an outdated dictionary.
    pub(in crate::engine) fn stale_dict_stripes(&self, active: &Dictionaries) -> Vec<(Id, u64)> {
        self.rows
            .iter()
            .filter(|row| row.form == Form::Stripe && row.owner.is_none())
            .map(|row| {
                let stale: u64 = row.files.iter().map(|file| file.stale_bytes(active)).sum();
                (row.id, stale)
            })
            .collect()
    }

    /// Start at physical block boundaries or waiting keys. Reserve the
    /// entire neighbourhood of a trial, even when it spans several blocks.
    pub(in crate::engine) fn sample(
        &self,
        packed: usize,
        limit: usize,
        target: usize,
        encoding: crate::run::Encoding,
        sample: &mut Sample,
    ) -> Result<(), CorruptRun> {
        let runs = self.packed_runs();
        let count: usize = runs.iter().map(|r| r.block_count()).sum();
        let weight = runs.iter().map(Run::sample_weight).sum::<u64>().max(1);
        let slices = (packed as u64).div_ceil(weight) as usize;
        let neighbourhood = crate::run::raw_block_cap(target).max(crate::run::SAMPLE_CHUNK);
        let mut builder = crate::run::RunBuilder::sampler(encoding, target);
        let mut workspace = crate::run::ReadWorkspace::new();
        let mut value = Vec::new();
        let mut base = 0;
        let mut at = 0;
        for run in runs.iter().rev() {
            let end = base + run.block_count();
            let words = run.dictionary().and_then(|d| d.words.as_deref());
            while at < end && sample.bytes < packed {
                let mut place = sample.start();
                let first = at - base;
                'blocks: while at < end {
                    let index = at - base;
                    let block = run.sample_block(index, &mut workspace)?;
                    at += 1;
                    if words.is_none() && index == first {
                        let raw = run.view().settled_block(index).map_or(0, |(_, n)| n);
                        sample.chunks(block, raw, slices, packed);
                    }
                    if block.len() > crate::run::MAX_RAW_BLOCK_CAP || words.is_none() && !place.take
                    {
                        break;
                    }
                    let view = BlockView::open(block).map_err(Sample::error)?;
                    let mut pos = BlockPosition::new();
                    while let Some(row) = pos.next_record(view).map_err(Sample::error)? {
                        let Value::Bytes(mut v) = row.value else {
                            continue;
                        };
                        if let Some(words) = words {
                            if crate::run::words::original(v) > MAX_ROW {
                                continue;
                            }
                            words.unpack(row.key, v, &mut value);
                            v = &value;
                            place.pack(&mut builder, row.key, v);
                        }
                        sample.observe(&mut place, row.key, v);
                        if words.is_some() && !place.more(neighbourhood)
                            || words.is_none() && !place.take
                        {
                            break 'blocks;
                        }
                    }
                    if words.is_none() && (!place.held || place.read >= neighbourhood) {
                        break;
                    }
                }
                if words.is_some() {
                    sample.collect(&mut builder, packed);
                }
                at = at.max((sample.bytes as u128 * count as u128 / packed as u128) as usize);
            }
            base = end;
        }

        let mut key_buf = Vec::new();
        let mut values = waiting::Values::scan();
        let files = self.waiting_files();
        let mut weight = files.iter().map(|(f, ..)| f.weight).sum::<u64>();
        for (file, start, end) in files {
            if sample.bytes >= limit {
                break;
            }
            let begin = sample.bytes;
            let budget = ((limit - begin) as u128 * u128::from(file.weight))
                .div_ceil(u128::from(weight.max(1))) as usize;
            weight -= file.weight;
            let Some(mut pos) = waiting::Position::seek_with(file, start, end, &mut key_buf)?
            else {
                continue;
            };
            let mut more = true;
            let mut row = 0;
            while more && sample.bytes - begin < budget {
                let mut place = sample.start();
                while more && place.more(neighbourhood) {
                    let (key, deleted) = pos.head();
                    if !deleted
                        && pos.weight() <= MAX_ROW as u64
                        && let Value::Bytes(v) = values.load(&pos)?
                    {
                        place.pack(&mut builder, key, v);
                        sample.observe(&mut place, key, v);
                    }
                    row += 1;
                    more = pos.advance()?;
                }
                sample.collect(&mut builder, limit);
                let next = (sample.bytes - begin) as u128 * end as u128 / budget as u128;
                while more && (row as u128) < next {
                    row += 1;
                    more = pos.advance()?;
                }
            }
            key_buf = pos.into_spare();
        }
        Ok(())
    }
}

// Leave room for a decoded page, the expanded value and the open block.
const MAX_ROW: usize = 1 << 20;
