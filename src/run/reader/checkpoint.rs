//! The checkpoint keeps the frames and index keys verbatim. Storing lengths
//! in place of absolute offsets makes room for the counts used by folds.
//! The manifest supplies the dictionary ID. The final eight bytes are the
//! original index CRC and the offset of the counts, both little-endian.

use super::*;
use crate::block::varint;
use crate::ledger::Account;
use std::io::{self, Write};

impl Run {
    pub(crate) fn write_checkpoint(&self, out: &mut impl Write) -> io::Result<()> {
        let data = &self.backing.data;
        for bytes in data.frame_chunks() {
            out.write_all(bytes)?;
        }
        let view = self.view();
        let mut index = Vec::with_capacity(size_of_val(view.table) + FOOTER_LEN);
        for field in [
            self.len() as u64,
            (self.block_count() as u64) << 1 | u64::from(self.reclaimable),
            view.min_key.len() as u64,
            self.payload_bytes() as u64,
            self.largest_block() as u64,
            self.backing.sample_weight,
            self.raw_block_bytes(),
            self.column_expansion(),
        ] {
            varint::write(&mut index, field);
        }
        let mut previous = view.min_key.len();
        for (i, &entry) in view.table.iter().enumerate() {
            let end = view
                .table
                .get(i + 1)
                .map_or(data.frames_len, |&e| frame_offset(e));
            let (records, payload) = view.settled_block(i).unwrap_or_default();
            varint::write(&mut index, (end - frame_offset(entry)) as u64);
            varint::write(&mut index, (key_end(entry) - previous) as u64);
            varint::write(&mut index, records as u64);
            varint::write(&mut index, payload as u64);
            previous = key_end(entry);
        }
        out.write_all(&index)?;
        out.write_all(view.keys)?;
        let footer = data.tail.last_chunk::<FOOTER_LEN>().expect(VALIDATED);
        out.write_all(&footer[28..32])?;
        out.write_all(&footer[..4])
    }

    /// Retain the file buffer as the frame region. Only the small index
    /// and filters need different representations for random access.
    pub(crate) fn open_checkpoint(
        mut file: Vec<u8>,
        filters: PersistedFilters<'_>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<Self, CorruptRun> {
        let invalid = corrupt(0, RunCorruption::InvalidIndex);
        let (filter, prefix, _rule) = filters.decode(file.len())?;
        let (body, footer) = file.split_last_chunk::<8>().ok_or(invalid)?;
        let frames_len = read_u32(footer, 4) as usize;
        let mut input = body.get(frames_len..).ok_or(invalid)?;
        let mut next = || varint::read(&mut input).map_err(|_| invalid);
        let records = usize::try_from(next()?).map_err(|_| invalid)?;
        let flags = next()?;
        let reclaimable = flags & 1 != 0;
        let blocks = u32::try_from(flags >> 1).map_err(|_| invalid)?;
        let min = u32::try_from(next()?).map_err(|_| invalid)?;
        let payload_bytes = usize::try_from(next()?).map_err(|_| invalid)?;
        let mut sizes = BlockSizes {
            logical_len: payload_bytes
                .saturating_add(records.saturating_mul(crate::run::RECORD_INPUT_OVERHEAD)),
            payload_bytes,
            largest_block: usize::try_from(next()?).map_err(|_| invalid)?,
            sample_weight: next()?,
            raw_block_bytes: next()?,
            column_expansion: next()?,
            settled: None,
        };
        let count = blocks as usize;
        if count == 0
            || count > input.len() / 4
            || count > frames_len / frame::HEADER_LEN
            || records < count
        {
            return Err(invalid);
        }
        let mut tail = Vec::with_capacity(count * TABLE_ENTRY_LEN + input.len() + FOOTER_LEN);
        let mut settled = Vec::with_capacity(count);
        let mut frame = 0u32;
        let mut key = min;
        for _ in 0..count {
            let mut field = || {
                varint::read(&mut input)
                    .ok()
                    .and_then(|n| u32::try_from(n).ok())
                    .ok_or(invalid)
            };
            let len = field()?;
            if len < frame::HEADER_LEN as u32 {
                return Err(invalid);
            }
            key = key.checked_add(field()?).ok_or(invalid)?;
            tail.extend_from_slice(&frame.to_le_bytes());
            tail.extend_from_slice(&key.to_le_bytes());
            frame = frame.checked_add(len).ok_or(invalid)?;
            settled.push((field()?, field()? as usize));
        }
        if frame as usize != frames_len || key as usize != input.len() {
            return Err(invalid);
        }
        sizes.settled = SettledCounts::from_blocks(&settled);
        drop(settled);
        tail.extend_from_slice(input);
        tail.extend_from_slice(&frame.to_le_bytes());
        tail.extend_from_slice(&(records as u64).to_le_bytes());
        tail.extend_from_slice(&blocks.to_le_bytes());
        tail.extend_from_slice(&min.to_le_bytes());
        tail.extend_from_slice(&dictionary.as_ref().map_or(0, |d| d.id).to_le_bytes());
        tail.extend_from_slice(&footer[..4]);
        tail.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        tail.extend_from_slice(&MAGIC.to_le_bytes());
        file.truncate(frames_len);
        let data = Segmented::recovered(file, tail.into_boxed_slice());
        let view = RunView::open_segmented(&data)?;
        view.key_range()?;
        for block in (0..count).step_by(RESTART_INTERVAL) {
            view.unshared_key(block)?;
        }
        #[cfg(test)]
        {
            let bytes: Vec<_> = data.chunks().flatten().copied().collect();
            let checked = prefix
                .as_ref()
                .zip(_rule)
                .map(|(p, rule)| (p.filter(), rule, p.levels()));
            let derived =
                super::recover::validate(&bytes, filter.as_ref(), checked, dictionary.as_deref())?;
            if derived.0 != reclaimable || derived.1 != sizes {
                return Err(invalid);
            }
        }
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
