//! Borrowed run access by sparse index and frame offset.

use super::*;

impl<'a> RunView<'a> {
    /// Returns the number of stored records, as declared by the footer.
    #[cfg_attr(not(feature = "diagnostics"), allow(dead_code))]
    pub fn len(self) -> usize {
        self.record_count
    }

    /// Compressed frame bytes, excluding dictionaries and the index.
    pub(in crate::run) fn frame_bytes(self) -> usize {
        self.frames.len()
    }

    /// Returns the number of blocks.
    pub fn block_count(self) -> usize {
        self.table.len()
    }

    /// Returns the number of segments.
    #[cfg(any(test, feature = "diagnostics"))]
    #[cfg(test)]
    pub(crate) fn segment_count(self) -> usize {
        0
    }

    /// The `(records, payload_bytes)` of `block` if every record has
    /// sequence 0 and a value, or `None`. Views of borrowed bytes report
    /// `None` for every block.
    pub(in crate::run) fn settled_block(self, block: usize) -> Option<(usize, usize)> {
        self.settled.and_then(|counts| counts.block(block))
    }

    /// Whether whole blocks of this view may be copied into a merge's
    /// output: it shows the whole run with its stored sequences, and some
    /// block is settled.
    pub(in crate::run) fn copies_forward(self) -> bool {
        self.settled.is_some() && self.slice.is_none()
    }

    /// Returns the decoded length of the largest block, which is the most a
    /// reader of this run must hold for one block. A view of a [`Run`] reads
    /// the length recorded when the run was built or validated; a view of
    /// borrowed bytes checks every frame header without decoding.
    pub fn largest_block_len(self) -> Result<usize, CorruptRun> {
        if let Some(largest) = self.largest_block {
            return Ok(largest);
        }
        (0..self.table.len()).try_fold(0, |largest, block| {
            Ok(largest.max(self.frame(block)?.decoded_len))
        })
    }

    /// Returns the bytes used by the table and key area.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn index_len(self) -> usize {
        size_of_val(self.table) + self.keys.len()
    }

    /// Returns the smallest and largest user keys, or `None` for an empty run.
    /// Decodes nothing.
    pub fn key_range(self) -> Result<Option<KeyRange<'a>>, CorruptRun> {
        if let Some(range) = self.slice {
            return Ok(Some(range));
        }
        let Some(last) = self.table.len().checked_sub(1) else {
            return Ok(None);
        };
        Ok(Some(KeyRange {
            min: self.min_key,
            max: self.unshared_key(last)?,
        }))
    }

    /// Returns whether every key sorts above all keys with `prefix`.
    ///
    /// Keys with a prefix are contiguous. A key above the prefix that does not
    /// start with it is above that whole interval, which needs no successor
    /// of the prefix, so a prefix of `0xFF` bytes needs no special case.
    pub(super) fn min_above_prefix(self, prefix: &[u8]) -> bool {
        let min = self.slice.map_or(self.min_key, |r| r.min);
        !self.table.is_empty() && min > prefix && !min.starts_with(prefix)
    }

    /// Returns the index of the only block that can contain `target`, or
    /// `None` if `target` sorts after every key in the run.
    ///
    /// This is the first block whose upper separator is at or above `target`.
    /// An earlier block ends below `target`, so it cannot hold the key, and
    /// any later block holds only older versions.
    pub fn locate(self, target: &[u8]) -> Result<Option<usize>, CorruptRun> {
        // Find the first restart key >= target. Its preceding interval may
        // already hold the key, including versions spanning restart points.
        let restarts = self.table.len().div_ceil(RESTART_INTERVAL);
        let target_head = head(target);
        let (mut low, mut high) = (0, restarts);
        while low < high {
            let middle = low + (high - low) / 2;
            let before = match self.restart_heads {
                Some(heads) if heads[middle] != target_head => heads[middle] < target_head,
                _ => self.unshared_key(middle * RESTART_INTERVAL)? < target,
            };
            if before {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let start = low.saturating_sub(1) * RESTART_INTERVAL;
        let end = (low * RESTART_INTERVAL).min(self.table.len());
        // Track the common prefix length with `target` while keys stay below
        // it, just as `BlockView::get` does: any entry sharing more bytes than
        // `matched` keeps the earlier byte that was already below `target`.
        let mut prev_len = 0usize;
        let mut matched = 0usize;
        for block in start..end {
            let (shared, suffix) = self.index_entry(block)?;
            let len = shared
                .checked_add(suffix.len())
                .ok_or(self.invalid_index(block))?;
            if shared > prev_len || len > MAX_KEY_LEN {
                return Err(self.invalid_index(block));
            }
            prev_len = len;
            if shared > matched {
                continue;
            }
            let target_rest = &target[shared..];
            let common = common_prefix_len(suffix, target_rest);
            matched = shared + common;
            if suffix.get(common) >= target_rest.get(common) {
                return Ok(Some(block));
            }
        }
        Ok((low < restarts).then_some(low * RESTART_INTERVAL))
    }

    /// Returns a block's index key. `block` must be below the block count.
    pub(in crate::run) fn last_key(self, block: usize) -> Result<IndexKey<'a>, CorruptRun> {
        let mut key = IndexKey::new();
        for at in block / RESTART_INTERVAL * RESTART_INTERVAL..=block {
            self.append_index_key(at, &mut key)?;
        }
        Ok(key)
    }

    pub(super) fn index_entry(self, block: usize) -> Result<(usize, &'a [u8]), CorruptRun> {
        let entry = self.table.get(block).ok_or(self.invalid_index(block))?;
        let start = block
            .checked_sub(1)
            .map_or(self.min_key.len(), |previous| key_end(self.table[previous]));
        let bytes = self
            .keys
            .get(start..key_end(*entry))
            .ok_or(self.invalid_index(block))?;
        let (shared, suffix) = bytes
            .split_first_chunk::<2>()
            .ok_or(self.invalid_index(block))?;
        let shared = u16::from_le_bytes(*shared) as usize;
        if ((block.is_multiple_of(RESTART_INTERVAL) || block + 1 == self.table.len())
            && shared != 0)
            || suffix.len() > MAX_KEY_LEN
        {
            return Err(self.invalid_index(block));
        }
        Ok((shared, suffix))
    }
    pub(super) fn unshared_key(self, block: usize) -> Result<&'a [u8], CorruptRun> {
        let (shared, suffix) = self.index_entry(block)?;
        if shared != 0 {
            return Err(self.invalid_index(block));
        }
        Ok(suffix)
    }
    pub(in crate::run) fn append_index_key(
        self,
        block: usize,
        key: &mut IndexKey<'a>,
    ) -> Result<(), CorruptRun> {
        let (shared, suffix) = self.index_entry(block)?;
        key.append(shared, suffix).ok_or(self.invalid_index(block))
    }

    /// Finds a frame and checks its header. `block` must be below the block
    /// count.
    pub(in crate::run) fn frame(self, block: usize) -> Result<Frame<'a>, CorruptRun> {
        let start = frame_offset(self.table[block]);
        let end = self
            .table
            .get(block + 1)
            .map_or(self.frames.len(), |&next| frame_offset(next));
        let (header, stored) = self
            .frames
            .get(start..end)
            .and_then(<[u8]>::split_first_chunk::<{ frame::HEADER_LEN }>)
            .ok_or(self.invalid_index(block))?;
        let mut frame = Frame::parse(start, header, stored)?;
        if frame.codec == Codec::Zstd {
            if self.dictionary_id != self.dictionary.map_or(0, |d| d.id) {
                return Err(corrupt(0, RunCorruption::MissingDictionary));
            }
            frame.dictionary = self.dictionary;
        }
        Ok(frame)
    }

    pub(super) fn table_offset(self) -> usize {
        self.frames.len()
    }

    pub(super) fn invalid_key_range(self) -> CorruptRun {
        corrupt(
            self.table_offset() + size_of_val(self.table),
            RunCorruption::InvalidKeyRange,
        )
    }

    pub(super) fn invalid_index(self, block: usize) -> CorruptRun {
        corrupt(
            self.table_offset() + block * TABLE_ENTRY_LEN,
            RunCorruption::InvalidIndex,
        )
    }
}
