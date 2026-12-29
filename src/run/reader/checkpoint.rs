//! A checkpoint stores the run verbatim, then six little-endian u64 totals,
//! the tombstone flag and the width of a settled entry (one byte each),
//! the settled entries and the original run length as a little-endian u32.
//! The footer already holds both counts (records and blocks) and the minimum key length.

use super::*;
use crate::ledger::Account;
use crate::persist::Decoder;
use std::io::{self, Write};

impl Run {
    pub(crate) fn write_checkpoint(&self, out: &mut impl Write) -> io::Result<()> {
        for bytes in self.chunks() {
            out.write_all(bytes)?;
        }
        for field in [
            self.logical_len() as u64,
            self.payload_bytes() as u64,
            self.largest_block() as u64,
            self.sample_weight(),
            self.raw_block_bytes(),
            self.column_expansion(),
        ] {
            out.write_all(&field.to_le_bytes())?;
        }
        let counts = self.backing.settled.as_ref();
        out.write_all(&[u8::from(self.reclaimable), counts.map_or(0, |c| c.width)])?;
        if let Some(counts) = counts {
            out.write_all(&counts.bytes)?;
        }
        out.write_all(&(self.stored_len() as u32).to_le_bytes())
    }

    /// Retain the file buffer for the frames and copy out the index and counts.
    pub(crate) fn open_checkpoint(
        mut file: Vec<u8>,
        filters: PersistedFilters<'_>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<Self, CorruptRun> {
        let invalid = corrupt(0, RunCorruption::InvalidIndex);
        let (body, len) = file.split_last_chunk().ok_or(invalid)?;
        let (bytes, counts) = body
            .split_at_checked(u32::from_le_bytes(*len) as usize)
            .ok_or(invalid)?;
        let view = RunView::open(bytes)?;
        if view.dictionary_id != dictionary.as_ref().map_or(0, |d| d.id) {
            return Err(corrupt(0, RunCorruption::MissingDictionary));
        }
        view.key_range()?;
        for block in (0..view.block_count()).step_by(RESTART_INTERVAL) {
            view.unshared_key(block)?;
        }
        let mut input = Decoder(counts);
        let mut sizes = BlockSizes {
            logical_len: input.number().ok_or(invalid)?,
            payload_bytes: input.number().ok_or(invalid)?,
            largest_block: input.number().ok_or(invalid)?,
            sample_weight: input.word().ok_or(invalid)?,
            raw_block_bytes: input.word().ok_or(invalid)?,
            column_expansion: input.word().ok_or(invalid)?,
            settled: None,
        };
        let (&[flag, width], entries) = input.0.split_first_chunk().ok_or(invalid)?;
        if flag > 1
            || !matches!(width, 0 | 3..=6)
            || view.block_count().checked_mul(width as usize) != Some(entries.len())
        {
            return Err(invalid);
        }
        let reclaimable = flag != 0;
        if width != 0 {
            sizes.settled = Some(SettledCounts {
                width,
                bytes: entries.into(),
            });
        }
        let (filter, prefix, _rule) = filters.decode(bytes.len())?;
        #[cfg(test)]
        {
            let checked = prefix
                .as_ref()
                .zip(_rule)
                .map(|(p, rule)| (p.filter(), rule, p.levels()));
            let derived =
                super::recover::validate(bytes, filter.as_ref(), checked, dictionary.as_deref())?;
            if derived.0 != reclaimable || derived.1 != sizes {
                return Err(invalid);
            }
        }
        let frames = view.frames.len();
        file.truncate(bytes.len());
        let tail = file.split_off(frames);
        let data = Segmented::recovered(file, tail.into_boxed_slice());
        let charge = pool.ledger().charge(Account::BuildOutput, 0);
        Ok(Self::from_builder(
            data,
            charge,
            dictionary,
            (filter, prefix),
            reclaimable,
            sizes,
        ))
    }
}
