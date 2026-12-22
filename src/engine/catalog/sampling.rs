//! What dictionary training reads of a picture: its files, their sizes and
//! an even sample of the records that still wait.

use super::{Data, Form, Id, Packed, Picture};
use crate::run::waiting::{self, Stream};
use crate::run::{Run, SAMPLE_CHUNK};
use std::sync::Arc;

/// What a picture holds, each file counted once.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::engine) struct Holding {
    pub(in crate::engine) stored: usize,
    /// Bytes of the packed blocks and of the waiting records, uncompressed.
    pub(in crate::engine) packed: u64,
    pub(in crate::engine) waiting: u64,
    pub(in crate::engine) largest_block: usize,
}

impl Holding {
    pub(in crate::engine) fn raw(&self) -> u64 {
        self.packed + self.waiting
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

    /// Sizes up everything a training would sample.
    pub(in crate::engine) fn holding(&self) -> Holding {
        let mut holding = Holding::default();
        for run in self.packed_runs() {
            holding.stored += run.stored_len();
            holding.packed += run.raw_block_bytes();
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

    /// Takes chunks of evenly spaced blocks of the packed files, up to `limit`
    /// bytes, more than one from a block only if there are too few.
    pub(in crate::engine) fn sample_packed_blocks(
        &self,
        limit: usize,
        sample: &mut crate::engine::dictionaries::Sample,
    ) -> Result<(), crate::run::ReadError> {
        let runs = self.packed_runs();
        let count: usize = runs.iter().map(|r| r.view().block_count()).sum();
        if count == 0 || limit == 0 {
            return Ok(());
        }
        let weight = runs.iter().map(Run::sample_weight).sum::<u64>().max(1);
        let samples = (limit as u128 * count as u128)
            .div_ceil(u128::from(weight))
            .clamp(1, count as u128) as usize;
        let slices_per_block = (limit as u64).div_ceil(weight) as usize;
        let mut selected = 0;
        let mut base = 0;
        let mut workspace = crate::run::ReadWorkspace::new();
        for run in runs.iter().rev() {
            let blocks_in_run = run.view().block_count();
            while selected < samples && sample.bytes() < limit {
                let ordinal = if samples == 1 {
                    count / 2
                } else {
                    (selected as u128 * (count - 1) as u128 / (samples - 1) as u128) as usize
                };
                if ordinal >= base + blocks_in_run {
                    break;
                }
                let block = run.sample_block(ordinal - base, &mut workspace)?;
                let available = (block.len() / SAMPLE_CHUNK).max(1);
                let chunks = slices_per_block.min(available);
                for chunk in 0..chunks {
                    let take = block
                        .len()
                        .min(SAMPLE_CHUNK)
                        .min(limit.saturating_sub(sample.bytes()));
                    if take == 0 {
                        break;
                    }
                    // Spread bounded chunks across large blocks and oversized
                    // records; their common vocabulary need not be a prefix.
                    if chunks == 1 {
                        let start = ordinal.saturating_mul(SAMPLE_CHUNK) % (block.len() - take + 1);
                        sample.push(block, start..start + take);
                    } else {
                        let start = chunk * (block.len() - take) / (chunks - 1);
                        sample.push(&block[start..start + take], 0..take);
                    }
                }
                selected += 1;
            }
            base += blocks_in_run;
        }
        Ok(())
    }

    /// Builds evenly spaced settled-layout blocks from waiting files for
    /// dictionary training, calibrating block length to `target_compressed`.
    pub(in crate::engine) fn sample_waiting_blocks(
        &self,
        limit: usize,
        target_compressed: usize,
        encoding: crate::run::Encoding,
        sample: &mut crate::engine::dictionaries::Sample,
    ) -> Result<(), crate::run::CorruptRun> {
        let files = self.waiting_files();
        if files.is_empty() || limit == 0 {
            return Ok(());
        }
        let mut key_buf = Vec::new();
        let mut values = waiting::Values::default();
        values.begin_scan();
        let mut block = crate::block::BlockBuilder::new();
        // Calibrate target raw block size from the first file so held-out
        // evaluation matches real settled block sizes.
        let mut block_target = SAMPLE_CHUNK;
        let mut rec_per_block = 1usize;
        if let Some((file, start, end)) = files.first()
            && let Some(mut pos) = waiting::Position::seek_with(file, start, *end, &mut key_buf)?
        {
            loop {
                let val = values.load(&pos)?;
                let (key, _, _) = pos.head();
                if !block.is_empty() && block.encoded_len() >= SAMPLE_CHUNK {
                    break;
                }
                let p = block.project(key, 0, val);
                if block.append_projected(key, 0, val, p).is_err() {
                    break;
                }
                if block.encoded_len() >= SAMPLE_CHUNK || !pos.advance()? {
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
                block_target = (target_compressed.saturating_mul(raw_len) / stored.max(1))
                    .clamp(target_compressed.min(SAMPLE_CHUNK), SAMPLE_CHUNK);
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
                        .min(SAMPLE_CHUNK)
                        .min(limit.saturating_sub(sample.bytes()));
                    let offset = if sealed.len() > take {
                        ordinal.saturating_mul(SAMPLE_CHUNK) % (sealed.len() - take + 1)
                    } else {
                        0
                    };
                    sample.push(sealed, offset..offset + take);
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
}
