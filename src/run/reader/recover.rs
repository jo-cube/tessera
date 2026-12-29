//! Footer and filter decoding.

use super::*;

/// A run's filters as a checkpoint stores them.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PersistedFilters<'a> {
    /// The key filter's words, empty for none.
    pub(crate) keys: &'a [u8],
    /// The prefix filter's words, empty for none.
    pub(crate) prefix: &'a [u8],
    /// [`PrefixFilter::tag`](crate::PrefixFilter) of the rule that built the
    /// prefix filter (0 when `prefix` is empty).
    pub(crate) tag: u64,
}

impl PersistedFilters<'_> {
    pub(in crate::run) fn decode(self, offset: usize) -> Result<Filters, CorruptRun> {
        let filters = self;
        let decode = |bytes: &[u8]| {
            if bytes.is_empty() {
                return Ok(None);
            }
            KeyFilter::decode(bytes)
                .map(Some)
                .ok_or(corrupt(offset, RunCorruption::InvalidFilter))
        };
        let filter = decode(filters.keys)?;
        let prefix_filter = if filters.prefix.is_empty() {
            if filters.tag != 0 {
                return Err(corrupt(offset, RunCorruption::InvalidFilter));
            }
            None
        } else {
            let Some(rule) = crate::PrefixFilter::from_tag(filters.tag)
                .filter(|&rule| rule != crate::PrefixFilter::None)
            else {
                return Err(corrupt(offset, RunCorruption::InvalidFilter));
            };
            let pf = match rule {
                crate::PrefixFilter::SegmentsUpTo { count, .. } => {
                    let Some((head, body)) = filters.prefix.split_first_chunk::<8>() else {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    };
                    let levels = u64::from_le_bytes(*head);
                    if levels == 0 || (levels & !allowed_levels_mask(count)) != 0 {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    }
                    let Some(decoded) = decode(body)? else {
                        return Err(corrupt(offset, RunCorruption::InvalidFilter));
                    };
                    RunPrefixFilter::with_levels(decoded, filters.tag, levels)
                }
                _ => {
                    let decoded = decode(filters.prefix)?.expect("non-empty prefix filter bytes");
                    RunPrefixFilter::new(decoded, filters.tag)
                }
            };
            Some(pf)
        };

        Ok((filter, prefix_filter))
    }
}

impl<'a> RunView<'a> {
    /// Checks the footer and the index ends without allocating or decoding.
    pub fn open(bytes: &'a [u8]) -> Result<Self, CorruptRun> {
        Self::open_parts(bytes, None)
    }

    pub(in crate::run) fn open_segmented(data: &'a Segmented) -> Result<Self, CorruptRun> {
        Self::open_parts(&data.tail, Some(data))
    }

    fn open_parts(bytes: &'a [u8], physical: Option<&'a Segmented>) -> Result<Self, CorruptRun> {
        let Some((body, footer)) = bytes.split_last_chunk::<FOOTER_LEN>() else {
            return Err(corrupt(0, RunCorruption::Truncated));
        };
        let offset = body.len() + physical.map_or(0, |p| p.frames_len);
        if read_u32(footer, 36) != MAGIC {
            return Err(corrupt(offset, RunCorruption::InvalidMagic));
        }
        if read_u32(footer, 32) != FORMAT_VERSION {
            return Err(corrupt(offset, RunCorruption::UnsupportedVersion));
        }
        let invalid = corrupt(offset, RunCorruption::InvalidFooter);
        if offset.saturating_add(FOOTER_LEN) > u32::MAX as usize {
            return Err(invalid);
        }
        let record_count = usize::try_from(read_u64(footer, 4)).map_err(|_| invalid)?;
        let index_offset = read_u32(footer, 0) as usize;
        let dictionary_id = read_u64(footer, 20);
        let (frames, index) = if let Some(data) = physical {
            if index_offset != data.frames_len {
                return Err(invalid);
            }
            (Region::Frames(data), body)
        } else {
            let (frames, index) = body.split_at_checked(index_offset).ok_or(invalid)?;
            (Region::Contiguous(frames), index)
        };
        let table_len = (read_u32(footer, 12) as usize)
            .checked_mul(TABLE_ENTRY_LEN)
            .ok_or(invalid)?;
        let (table, keys) = index.split_at_checked(table_len).ok_or(invalid)?;
        let min_key = Some(read_u32(footer, 16) as usize)
            .filter(|&n| n <= MAX_KEY_LEN)
            .and_then(|n| keys.get(..n))
            .ok_or(invalid)?;
        let view = Self {
            cache_id: 0,
            residency: None,
            filtered: false,
            dictionary_id,
            dictionary: None,
            frames,
            table: table.as_chunks().0,
            keys,
            min_key,
            record_count,
            restart_heads: None,
            settled: None,
            slice: None,
            #[cfg(feature = "diagnostics")]
            storage_id: 0,
        };
        match (view.table.first(), view.table.last()) {
            (Some(&first), Some(&last)) => {
                if frame_offset(first) != 0 {
                    return Err(view.invalid_index(0));
                }
                if key_end(last) != keys.len() {
                    return Err(view.invalid_index(view.table.len() - 1));
                }
                if view.last_key(0)?.cmp(min_key).is_lt() {
                    return Err(view.invalid_key_range());
                }
            }
            _ if frames.is_empty() && keys.is_empty() && record_count == 0 => {}
            _ => return Err(invalid),
        }
        Ok(view)
    }
}
