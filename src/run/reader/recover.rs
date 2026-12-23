//! Footer, filter and full record checks before publishing recovered runs.

use super::*;

impl Run<Vec<u8>> {
    /// Checks `data` as [`new`](Self::new) does, then walks its records once
    /// more to rebuild the key filter a builder would have made, returning
    /// the run and its largest sequence number (0 if empty). For runs read
    /// back from storage.
    #[cfg(test)]
    pub(crate) fn recover(data: Vec<u8>) -> Result<(Self, u64), CorruptRun> {
        Self::recover_in(data, &ChunkPool::new(0))
    }

    #[cfg(test)]
    pub(crate) fn recover_in(data: Vec<u8>, pool: &ChunkPool) -> Result<(Self, u64), CorruptRun> {
        let (seqs, reclaimable, sizes) = validate(&data, None, None, None)?;
        let mut hashes = KeyHashes::new();
        {
            let mut workspace = ReadWorkspace::new();
            let view = RunView::open(&data)?;
            let mut cursor = view.cursor(&mut workspace);
            while let Some(record) = cursor.next_record()? {
                hashes.add(record.key);
            }
        }
        let filters = (hashes.finish(), None);
        Self::pack_recovered(data, pool, None, filters, seqs, reclaimable, sizes)
    }

    #[cfg(test)]
    pub(crate) fn recover_checkpoint_in(
        data: Vec<u8>,
        filter: &[u8],
        pool: &ChunkPool,
    ) -> Result<(Self, u64), CorruptRun> {
        Self::recover_with_dictionary(data, filter, pool, None)
    }

    #[cfg(test)]
    pub(crate) fn recover_with_dictionary(
        data: Vec<u8>,
        filter: &[u8],
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<(Self, u64), CorruptRun> {
        let filters = PersistedFilters {
            keys: filter,
            prefix: &[],
            tag: 0,
        };
        Self::recover_persisted(data, filters, pool, dictionary)
    }

    /// Checks `data` and its persisted filters as [`new`](Self::new) does,
    /// and verifies every key against the key filter and every record's prefix
    /// against the prefix filter under the rule decoded from `filters.tag`.
    pub(crate) fn recover_persisted(
        data: Vec<u8>,
        filters: PersistedFilters<'_>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<(Self, u64), CorruptRun> {
        let (filter, prefix_filter, rule) = filters.decode(data.len())?;
        let checked = prefix_filter
            .as_ref()
            .zip(rule)
            .map(|(pf, rule)| (pf.filter(), rule, pf.levels()));
        let (seqs, reclaimable, sizes) =
            validate(&data, filter.as_ref(), checked, dictionary.as_deref())?;
        let filters = (filter, prefix_filter);
        Self::pack_recovered(data, pool, dictionary, filters, seqs, reclaimable, sizes)
    }

    fn pack_recovered(
        data: Vec<u8>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
        filter: (Option<KeyFilter>, Option<RunPrefixFilter>),
        seqs: Seqs,
        reclaimable: bool,
        sizes: BlockSizes,
    ) -> Result<(Self, u64), CorruptRun> {
        let view = RunView::open(&data)?;
        let mut packing = Packing::new(pool);
        for block in 0..view.block_count() {
            let start = frame_offset(view.table[block]);
            let end = view
                .table
                .get(block + 1)
                .map_or(view.frames.len(), |&e| frame_offset(e));
            packing.frame(&data[start..end]);
        }
        let tail_start = view.frames.len();
        let (parts, charge) = packing.finish(data[tail_start..].into());
        let run = Self::from_builder(
            RunData::Segmented(parts),
            charge,
            dictionary,
            filter,
            seqs,
            reclaimable,
            sizes,
        );
        Ok((run, seqs.max))
    }
}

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
type DecodedFilters = (
    Option<KeyFilter>,
    Option<RunPrefixFilter>,
    Option<crate::PrefixFilter>,
);
impl PersistedFilters<'_> {
    pub(in crate::run) fn decode(self, offset: usize) -> Result<DecodedFilters, CorruptRun> {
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
        let (prefix_filter, rule) = if filters.prefix.is_empty() {
            if filters.tag != 0 {
                return Err(corrupt(offset, RunCorruption::InvalidFilter));
            }
            (None, None)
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
            (Some(pf), Some(rule))
        };

        Ok((filter, prefix_filter, rule))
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
        if read_u32(footer, 44) != MAGIC {
            return Err(corrupt(offset, RunCorruption::InvalidMagic));
        }
        if read_u32(footer, 40) != FORMAT_VERSION {
            return Err(corrupt(offset, RunCorruption::UnsupportedVersion));
        }
        let invalid = corrupt(offset, RunCorruption::InvalidFooter);
        if offset.saturating_add(FOOTER_LEN) > u32::MAX as usize {
            return Err(invalid);
        }
        let record_count = usize::try_from(read_u64(footer, 8)).map_err(|_| invalid)?;
        let index_offset = usize::try_from(read_u64(footer, 0)).map_err(|_| invalid)?;
        let dictionary_id = read_u64(footer, 24);
        if read_u32(footer, 32) != 0 {
            return Err(invalid);
        }
        let (frames, index) = if let Some(data) = physical {
            if index_offset != data.frames_len {
                return Err(invalid);
            }
            (Region::Frames(data), body)
        } else {
            let (frames, index) = body.split_at_checked(index_offset).ok_or(invalid)?;
            (Region::Contiguous(frames), index)
        };
        let table_len = (read_u32(footer, 16) as usize)
            .checked_mul(TABLE_ENTRY_LEN)
            .ok_or(invalid)?;
        let (table, keys) = index.split_at_checked(table_len).ok_or(invalid)?;
        let min_key = Some(read_u32(footer, 20) as usize)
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
            largest_block: None,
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

/// Checks every invariant in the module documentation.
///
/// Frames tile the frame region because the first starts at 0, each ends where
/// the next starts and each must hold its header. The key area is tiled the
/// same way, and matching every index key against its block completes the
/// index checks.
///
/// Requires the matching validated dictionary before decoding any frame.
pub(super) fn validate(
    bytes: &[u8],
    filter: Option<&KeyFilter>,
    prefix_filter: Option<(&KeyFilter, crate::PrefixFilter, u64)>,
    dictionary: Option<&SharedDictionary>,
) -> Result<(Seqs, bool, BlockSizes), CorruptRun> {
    let view = RunView {
        dictionary,
        ..RunView::open(bytes)?
    };
    if view.dictionary_id != dictionary.map_or(0, |d| d.id) {
        return Err(corrupt(0, RunCorruption::MissingDictionary));
    }
    let footer_at = bytes.len() - FOOTER_LEN;
    let expected = u32::from_le_bytes(bytes[footer_at + 36..footer_at + 40].try_into().unwrap());
    let mut crc = crc32fast::Hasher::new();
    crc.update(&view.dictionary_id.to_le_bytes());
    crc.update(&bytes[view.table_offset()..footer_at]);
    if crc.finalize() != expected {
        return Err(corrupt(
            view.table_offset(),
            RunCorruption::ChecksumMismatch,
        ));
    }
    let mut workspace = ReadWorkspace::new();
    let mut walk = RecordWalk::default();
    let mut sizes = BlockSizes::default();
    let mut settled = Vec::with_capacity(view.table.len());
    let mut index_key = IndexKey::new();
    // Equality with the next block's first key is legal only for a key
    // spanning both blocks. Remember whether the separator was exact.
    let mut exact_separator = false;
    let mut prefix_changes =
        prefix_filter.and_then(|(_, rule, _)| PrefixChanges::for_validation(rule));
    for block in 0..view.table.len() {
        let frame = view.frame(block)?;
        sizes.largest_block = sizes.largest_block.max(frame.decoded_len);
        sizes.sample_weight += frame.decoded_len.min(crate::run::SAMPLE_CHUNK) as u64;
        sizes.raw_block_bytes += frame.decoded_len as u64;
        // Decoding verifies compressed frames.
        if frame.codec == Codec::None {
            frame.verify_checksum()?;
        }
        let decoded = if frame.layout.is_split() {
            // Check the keys-only boundary before decoding the full block.
            // Both decodes read the same checksummed frame.
            workspace.open(&frame, true)?;
            workspace.load_values(&frame)?;
            loaded_bytes(&workspace.scratch, &frame)
        } else {
            workspace.load(&frame)?
        };

        let records_before = walk.record_count;
        let payload_before = walk.payload_bytes;
        let mut min_key_mismatch = false;
        let mut filter_mismatch = false;
        let mut last_hashed: Option<u64> = None;
        if let Some(changes) = &mut prefix_changes {
            changes.reset();
        }
        let mut first_in_block = true;
        let mut separator_mismatch = false;
        walk.validate_block_with(decoded, |key| {
            if first_in_block {
                first_in_block = false;
                if block == 0 {
                    min_key_mismatch = key != view.min_key;
                } else {
                    let order = index_key.cmp(key);
                    separator_mismatch = order.is_gt() || (order.is_eq() && !exact_separator);
                }
            }
            if !filter_mismatch && let Some(filter) = filter {
                let hash = crate::run::filter::hash(key);
                if last_hashed != Some(hash) {
                    if !filter.may_contain(hash) {
                        filter_mismatch = true;
                    } else {
                        last_hashed = Some(hash);
                    }
                }
            }
            if !filter_mismatch
                && let Some((filter, _, levels)) = prefix_filter
                && let Some(changes) = &mut prefix_changes
            {
                changes.for_each_new(key, |entry| {
                    if !filter_mismatch
                        && (levels == 0 || (levels & (1u64 << entry.level())) != 0)
                        && !filter.may_contain(entry.hash())
                    {
                        filter_mismatch = true;
                    }
                });
            }
        })
        .map_err(|error| frame.block_error(error))?;
        if walk.record_count == records_before {
            return Err(frame.error(RunCorruption::EmptyBlock));
        }
        if min_key_mismatch {
            return Err(view.invalid_key_range());
        }
        if filter_mismatch {
            return Err(corrupt(bytes.len(), RunCorruption::InvalidFilter));
        }
        settled.push(if walk.block_settled {
            (
                u32::try_from(walk.record_count - records_before).unwrap_or(u32::MAX),
                walk.payload_bytes - payload_before,
            )
        } else {
            (0, 0)
        });
        view.append_index_key(block, &mut index_key)?;
        let order = index_key.cmp(&walk.key);
        exact_separator = order.is_eq();
        if separator_mismatch
            || order.is_lt()
            || (block + 1 == view.block_count() && !order.is_eq())
        {
            return Err(view.invalid_index(block));
        }
    }
    if walk.record_count != view.record_count {
        return Err(corrupt(
            bytes.len() - FOOTER_LEN,
            RunCorruption::RecordCountMismatch,
        ));
    }
    let seqs = Seqs {
        min: walk.min_seq,
        max: walk.max_seq,
    };
    sizes.logical_len = walk.payload_bytes.saturating_add(
        walk.record_count
            .saturating_mul(crate::run::RECORD_INPUT_OVERHEAD),
    );
    sizes.payload_bytes = walk.payload_bytes;
    sizes.settled = SettledCounts::from_blocks(&settled);
    Ok((seqs, walk.reclaimable, sizes))
}
