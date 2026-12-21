//! Fixed-width ranges with consecutive big-endian suffixes.
use super::*;
use crate::block::{SERIES, SERIES_VALUES, low_word};

fn invalid() -> CorruptBlock {
    corrupt(0, Corruption::InvalidRestarts)
}

impl<'a> BlockView<'a> {
    pub(super) fn open_series(bytes: &'a [u8]) -> Result<Self, CorruptBlock> {
        let flags = bytes[0];
        let count = number(bytes, 1)?;
        let key = number(bytes, 5)?;
        let ranges = number(bytes, 9)?;
        let width = *bytes.get(HEADER_LEN).ok_or_else(invalid)? as usize;
        if (flags != SERIES | SERIES_VALUES && flags != SERIES | BYTE_PLANES)
            || !(1..=u16::MAX as usize).contains(&count)
            || !(4..=255).contains(&key)
            || !(1..=count).contains(&ranges)
            || !(4..=MAX_PLANE_WIDTH).contains(&width)
        {
            return Err(invalid());
        }
        let stride = key + 2;
        let mut values = &bytes[HEADER_LEN + 1..];
        let directory = take(&mut values, ranges * stride)?;
        let bases = if flags & SERIES_VALUES != 0 {
            ranges
        } else {
            count
        };
        if values.len() != bases * width || directory[..2] != [0, 0] {
            return Err(invalid());
        }
        Ok(Self {
            metadata: &[],
            suffixes: &[],
            directory,
            stride,
            values,
            common_tag: Some(width as u64 + 1),
            flags,
            count,
            values_start: bytes.len() - values.len(),
        })
    }

    fn bases(self) -> usize {
        self.directory.len() / self.stride
    }

    fn base(self, range: usize) -> &'a [u8] {
        &self.directory[range * self.stride + 2..(range + 1) * self.stride]
    }

    fn ordinal(self, range: usize) -> usize {
        if range == self.bases() {
            return self.count;
        }
        let at = range * self.stride;
        u16::from_le_bytes([self.directory[at], self.directory[at + 1]]) as usize
    }

    fn width(self) -> usize {
        self.common_tag.expect("series width") as usize - 1
    }

    /// Find the last base at or below the probe, then compute its offset.
    /// A shorter probe sorts before its zero extension. A longer one sorts
    /// after the key formed by truncating it.
    pub(super) fn series_seek(self, target: &[u8]) -> Result<(State, bool), CorruptBlock> {
        let (mut lo, mut hi) = (0, self.bases());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.base(mid) <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            return Ok((State::default(), false));
        }
        let range = lo - 1;
        let base = self.base(range);
        let start = self.ordinal(range);
        let end = self.ordinal(lo);
        if start >= end || end > self.count {
            return Err(invalid());
        }
        let prefix = base.len() - 4;
        if target.starts_with(&base[..prefix]) {
            let mut word = [0; 4];
            let tail = &target[prefix..target.len().min(base.len())];
            word[..tail.len()].copy_from_slice(tail);
            let delta = u32::from_be_bytes(word)
                .checked_sub(low_word(base))
                .ok_or_else(invalid)?;
            let offset = u64::from(delta) + u64::from(target.len() > base.len());
            if offset < (end - start) as u64 {
                return Ok((
                    State {
                        index: start + offset as usize,
                        meta: range,
                        ..State::default()
                    },
                    target.len() == base.len(),
                ));
            }
        }
        Ok((
            State {
                index: end,
                meta: lo,
                ..State::default()
            },
            false,
        ))
    }

    pub(super) fn gather_series(self, index: usize, out: &mut ValueBuffer) -> usize {
        let (mut lo, mut hi) = (0, self.bases());
        while lo + 1 < hi {
            let mid = (lo + hi) / 2;
            if self.ordinal(mid) <= index {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        let width = self.width();
        let v = &self.values[lo * width..(lo + 1) * width];
        out.small[..width].copy_from_slice(v);
        let n = low_word(v).wrapping_add((index - self.ordinal(lo)) as u32);
        out.small[width - 4..width].copy_from_slice(&n.to_be_bytes());
        width
    }
}

impl BlockPosition {
    pub(super) fn series_head(
        &mut self,
        block: BlockView<'_>,
    ) -> Result<Option<Head>, CorruptBlock> {
        let range = self.state.meta;
        let index = self.state.index;
        // A series has no suffix stream. Use its offset for the exclusive
        // end of the current range. A seek or reset clears it.
        if index < self.state.suffix {
            let tail = self.key.last_chunk_mut::<4>().ok_or_else(invalid)?;
            let word = u32::from_be_bytes(*tail)
                .checked_add(1)
                .ok_or_else(invalid)?;
            *tail = word.to_be_bytes();
        } else {
            if range >= block.bases() {
                return Err(invalid());
            }
            let start = block.ordinal(range);
            let end = block.ordinal(range + 1);
            if !(start..end).contains(&index) || end > block.count {
                return Err(invalid());
            }
            let base = block.base(range);
            let word = low_word(base)
                .checked_add((index - start) as u32)
                .ok_or_else(invalid)?;
            self.key.clear();
            self.key.extend_from_slice(&base[..base.len() - 4]);
            self.key.extend_from_slice(&word.to_be_bytes());
            self.state.suffix = end;
        }
        self.gathered_len = 0;
        self.state.index += 1;
        self.state.meta += usize::from(self.state.index == self.state.suffix);
        Ok(Some(Head {
            seq: 0,
            tombstone: false,
        }))
    }
}

impl RecordWalk {
    pub(super) fn validate_series(
        &mut self,
        block: BlockView<'_>,
        mut visit: impl FnMut(&[u8]),
    ) -> Result<usize, CorruptBlock> {
        let mut position = BlockPosition::new();
        self.block_settled = true;
        // A rising value shares its base for the whole range. Check
        // its last offset once, before any lookup can use the fast path.
        if block.flags & SERIES_VALUES != 0 {
            for (range, base) in block.values.chunks_exact(block.width()).enumerate() {
                let start = block.ordinal(range);
                let end = block.ordinal(range + 1);
                if start >= end
                    || low_word(base)
                        .checked_add((end - start - 1) as u32)
                        .is_none()
                {
                    return Err(invalid());
                }
            }
        }
        while position.next_head(block)?.is_some() {
            if self.record_count > 0 {
                match cmp_internal(&self.key, self.seq, position.key(), 0) {
                    Ordering::Less => {}
                    Ordering::Equal => return Err(corrupt(0, Corruption::DuplicateKey)),
                    Ordering::Greater => return Err(corrupt(0, Corruption::OutOfOrder)),
                }
                self.reclaimable |= self.key == position.key();
            }
            self.key.clone_from(&position.key);
            visit(&self.key);
            self.payload_bytes = self
                .payload_bytes
                .saturating_add(self.key.len() + block.width());
            self.seq = 0;
            self.min_seq = 0;
            self.record_count += 1;
        }
        if position.state.meta != block.bases() {
            return Err(invalid());
        }
        Ok(block.count)
    }
}
