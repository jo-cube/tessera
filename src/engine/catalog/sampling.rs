//! What dictionary training reads of a picture: its files, their sizes and
//! a sample of neighbouring rows from packed runs and waiting files.

use super::{Data, Form, Id, Packed, Picture};
use crate::block::{BlockBuilder, BlockPosition, BlockView, Value};
use crate::engine::dictionaries::Sample;
use crate::run::CorruptRun;
use crate::run::waiting::{self, Stream};
use crate::run::{Run, SAMPLE_CHUNK};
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

impl super::Batch {
    /// A bulk build can span a change of dictionary, even between files.
    pub(in crate::engine) fn has_stale_run(&self, active: Option<u64>) -> bool {
        self.0.iter().any(|file| {
            matches!(&file.data, Data::Packed(run) if run.dictionary().map(|d| d.id) != active)
        })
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
    /// whose dictionary id differs from `active`.
    pub(in crate::engine) fn stale_dict_stripes(&self, active: Option<u64>) -> Vec<(Id, u64)> {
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

    /// Sample disjoint neighbourhoods. Space the starts by the bytes the
    /// new blocks contributed, independent of the old cuts between rows.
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
        let mut group = Group::new(target, encoding);
        let mut workspace = crate::run::ReadWorkspace::new();
        let mut value = Vec::new();
        let mut base = 0;
        let mut at = 0;
        for run in runs.iter().rev() {
            let end = base + run.block_count();
            let words = run.dictionary().and_then(|d| d.words.as_deref());
            while at < end && sample.bytes() < packed {
                'blocks: while at < end {
                    let block = run.sample_block(at - base, &mut workspace)?;
                    at += 1;
                    // A large singleton already occupies the decoded scratch.
                    // Slice it in place rather than copying it into a builder.
                    if block.len() > crate::run::MAX_RAW_BLOCK_CAP {
                        if words.is_none() && group.block.is_empty() {
                            sample.chunks(block, block.len(), slices, packed);
                        }
                        break;
                    }
                    let error = |e: crate::block::CorruptBlock| CorruptRun {
                        offset: 0,
                        kind: crate::run::RunCorruption::Block(e.kind),
                    };
                    let view = BlockView::open(block).map_err(error)?;
                    let mut pos = BlockPosition::new();
                    while let Some(row) = pos.next_record(view).map_err(error)? {
                        let Value::Bytes(mut v) = row.value else {
                            continue;
                        };
                        if let Some(words) = words {
                            if crate::run::words::original(v) > MAX_ROW {
                                continue;
                            }
                            words.unpack(row.key, v, &mut value);
                            v = &value;
                        }
                        if !group.add(row.key, v, sample) {
                            break 'blocks;
                        }
                    }
                }
                group.finish(sample, packed, slices);
                at = at.max((sample.bytes() as u128 * count as u128 / packed as u128) as usize);
            }
            base = end;
        }

        let mut key_buf = Vec::new();
        let mut values = waiting::Values::scan();
        let files = self.waiting_files();
        let mut weight = files.iter().map(|(f, ..)| f.weight).sum::<u64>();
        for (file, start, end) in files {
            if sample.bytes() >= limit {
                break;
            }
            let begin = sample.bytes();
            let budget = ((limit - begin) as u128 * u128::from(file.weight))
                .div_ceil(u128::from(weight.max(1))) as usize;
            weight -= file.weight;
            let Some(mut pos) = waiting::Position::seek_with(file, start, end, &mut key_buf)?
            else {
                continue;
            };
            let mut more = true;
            let mut row = 0;
            while more && sample.bytes() - begin < budget {
                let mut full = false;
                while more && !full {
                    let (key, deleted) = pos.head();
                    if !deleted
                        && pos.weight() <= MAX_ROW as u64
                        && let Value::Bytes(v) = values.load(&pos)?
                    {
                        full = !group.add(key, v, sample);
                    }
                    row += 1;
                    more = pos.advance()?;
                }
                group.finish(sample, limit, 1);
                let next = (sample.bytes() - begin) as u128 * end as u128 / budget as u128;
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

struct Group {
    block: BlockBuilder,
    program: Vec<u8>,
    columns: bool,
    target: usize,
    encoding: crate::run::Encoding,
    cut: usize,
}

impl Group {
    fn new(target: usize, encoding: crate::run::Encoding) -> Self {
        Self {
            block: BlockBuilder::new(),
            program: Vec::new(),
            columns: false,
            target,
            encoding,
            cut: SAMPLE_CHUNK,
        }
    }

    fn add(&mut self, k: &[u8], v: &[u8], sample: &mut Sample) -> bool {
        let value = Value::Bytes(v);
        if self.block.len() == 1 {
            self.columns = self.block.try_columns(value, false);
        }
        if self.columns
            && (!BlockBuilder::column_row(k, value)
                || self.block.project(k, value).after > crate::run::MAX_RAW_BLOCK_CAP)
            || self.block.append(k, value).is_err()
        {
            return false;
        }
        sample.observe(self.block.len() == 1, k, v);
        if self.columns {
            self.block.len() < BlockBuilder::COLUMN_ROWS
        } else {
            self.block.encoded_len() < self.cut
        }
    }

    fn finish(&mut self, sample: &mut Sample, limit: usize, slices: usize) {
        if self.block.is_empty() {
            return;
        }
        let block = &mut self.block;
        let raw = block.encoded_len();
        if !self.columns
            || !block.seal_columns(
                &mut self.program,
                crate::run::raw_block_cap(self.target),
                true,
            )
        {
            block.seal_packed(true);
        }
        self.columns = false;
        let bytes = block.sealed();
        if sample.bytes() == 0 {
            let stored = crate::run::dictionary_size(&[bytes], None, self.encoding) + 8;
            self.cut = (self.target.saturating_mul(raw) / stored).clamp(self.target, SAMPLE_CHUNK);
        }
        sample.chunks(bytes, raw, slices, limit);
        block.clear_sealed();
    }
}
