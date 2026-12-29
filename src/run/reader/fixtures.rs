//! What the crate's own tests ask of a run beyond its library interface.

use std::sync::Weak;

use super::*;
use crate::{block::RecordWalk, run::storage::Packing};

impl Run {
    /// The run `bytes` hold, fully validated without filters.
    pub(crate) fn recover(bytes: impl AsRef<[u8]>) -> Result<Self, CorruptRun> {
        Self::recover_with(bytes, &[], &ChunkPool::new(0), None)
    }

    /// Recovers `bytes` into `pool` with a stored key filter and dictionary.
    pub(crate) fn recover_with(
        bytes: impl AsRef<[u8]>,
        keys: &[u8],
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<Self, CorruptRun> {
        let filters = PersistedFilters {
            keys,
            prefix: &[],
            tag: 0,
        };
        let bytes = bytes.as_ref().to_vec();
        Self::recover_persisted(bytes, filters, pool, dictionary)
    }

    pub(crate) fn has_columns(&self) -> bool {
        let mut workspace = ReadWorkspace::new();
        (0..self.block_count()).any(|block| {
            let bytes = self.sample_block(block, &mut workspace).unwrap();
            bytes[0] & crate::block::COLUMNS != 0
        })
    }

    /// Independent count of uncompressed key and value bytes decoded from
    /// every block of the physical run, ignoring any slice bounds.
    pub(crate) fn decoded_payload_bytes(&self) -> usize {
        let view = self.view();
        let mut workspace = ReadWorkspace::new();
        let mut total = 0usize;
        let mut expanded = vec![];
        for block in 0..view.block_count() {
            let frame = view.frame(block).expect(VALIDATED);
            let bytes = workspace.load(&frame).expect(VALIDATED);
            let block_view = BlockView::open(bytes).expect(VALIDATED);
            let mut pos = BlockPosition::new();
            while let Some(record) = pos.next_record(block_view).expect(VALIDATED) {
                if let Value::Bytes(v) = record.value
                    && let Some(w) = self.dictionary().and_then(|d| d.words.as_deref())
                {
                    w.unpack(record.key, v, &mut expanded);
                    total += record.key.len() + expanded.len();
                } else {
                    total += crate::run::payload_len(record.key, record.value);
                }
            }
        }
        total
    }

    /// Whether the run provably holds no record for `key`: the key is outside
    /// its range, or its filter rules the key out. This opens nothing, and
    /// `hash` caches the key's hash across runs.
    pub(crate) fn excludes(&self, key: &[u8], hash: &mut Option<u64>) -> bool {
        let Some(range) = self.key_range() else {
            return true;
        };
        if key < range.min || key > range.max {
            return true;
        }
        self.filter_matches(hash, key) == Some(false)
    }

    /// Returns the record for `user_key`, which may be a tombstone, or
    /// `None` if the run has no record for that key.
    ///
    /// Decodes at most one block, and none for a key outside the run's range
    /// or one its filter excludes. Once the workspace has grown to the largest
    /// block read, this performs no heap allocation.
    pub fn get<'r>(
        &'r self,
        user_key: &[u8],
        workspace: &'r mut LookupWorkspace,
    ) -> Result<Option<Value<'r>>, CorruptRun> {
        if self.excludes(user_key, &mut None) {
            return Ok(None);
        }
        self.view().get(user_key, workspace)
    }

    /// The lifetime of physical storage, shared by all its bounded views.
    pub(crate) fn retirement(&self) -> Weak<dyn Send + Sync> {
        Arc::downgrade(&self.backing) as Weak<dyn Send + Sync>
    }

    /// The run with one stored byte inverted and everything found at
    /// validation kept, as memory damaged after a run was published would
    /// read.
    pub(crate) fn damaged_at(&self, offset: usize) -> Run {
        let keys: Vec<u8> = self.filter_words().flatten().collect();
        let prefix: Vec<u8> = self.prefix_filter_words().flatten().collect();
        let filters = PersistedFilters {
            keys: &keys,
            prefix: &prefix,
            tag: self.prefix_filter().map_or(0, RunPrefixFilter::tag),
        };
        let (pool, dictionary) = (ChunkPool::new(0), self.dictionary().cloned());
        let run = Self::recover_persisted(self.as_bytes(), filters, &pool, dictionary);
        let mut run = run.unwrap();
        run.slice.clone_from(&self.slice);
        let data = &mut Arc::get_mut(&mut run.backing).unwrap().data;
        let mut frames = data.frames.iter();
        match frames.find(|piece| (piece.start..piece.start + piece.range.len()).contains(&offset))
        {
            Some(piece) => {
                let bytes = data.allocations[piece.allocation].bytes_mut();
                bytes[piece.range.start + offset - piece.start] ^= 0xFF;
            }
            None => data.tail[offset - data.frames_len] ^= 0xFF,
        }
        run
    }

    /// The frames, fixed-width index and in-memory footer.
    pub fn as_bytes(&self) -> Vec<u8> {
        self.chunks().flatten().copied().collect()
    }
}

impl<'a> RunView<'a> {
    /// The record for `target`, looked up as a reader does.
    pub fn get<'r>(
        self,
        target: &[u8],
        workspace: &'r mut LookupWorkspace,
    ) -> Result<Option<Value<'r>>, CorruptRun>
    where
        'a: 'r,
    {
        let Some(found) = workspace.get(self, target, 0, None)? else {
            return Ok(None);
        };
        let value = workspace.value(found);
        Ok(Some(value))
    }
}

impl Run {
    /// Checks all of `data` and its persisted filters,
    /// and verifies every key against the key filter and every record's prefix
    /// against the prefix filter under the rule decoded from `filters.tag`.
    pub(crate) fn recover_persisted(
        data: Vec<u8>,
        filters: PersistedFilters<'_>,
        pool: &ChunkPool,
        dictionary: Option<Arc<SharedDictionary>>,
    ) -> Result<Self, CorruptRun> {
        let filters = filters.decode(data.len())?;
        let (reclaimable, sizes) = validate(&data, &filters, dictionary.as_deref())?;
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
        Ok(Self::from_builder(
            parts,
            charge,
            dictionary,
            filters,
            reclaimable,
            sizes,
        ))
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
    (filter, prefix): &Filters,
    dictionary: Option<&SharedDictionary>,
) -> Result<(bool, BlockSizes), CorruptRun> {
    let view = RunView {
        dictionary,
        ..RunView::open(bytes)?
    };
    if view.dictionary_id != dictionary.map_or(0, |d| d.id) {
        return Err(corrupt(0, RunCorruption::MissingDictionary));
    }
    let footer_at = bytes.len() - FOOTER_LEN;
    let expected = u32::from_le_bytes(bytes[footer_at + 28..footer_at + 32].try_into().unwrap());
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
    let mut rows = BlockPosition::new();
    let mut sizes = BlockSizes::default();
    let mut settled = Vec::with_capacity(view.table.len());
    let mut index_key = IndexKey::new();
    let mut prefixes = prefix.as_ref().map(RunPrefixFilter::check_prefixes);
    for block in 0..view.table.len() {
        let frame = view.frame(block)?;
        sizes.largest_block = sizes.largest_block.max(frame.decoded_len);
        sizes.sample_weight += frame.decoded_len.min(crate::run::SAMPLE_CHUNK) as u64;
        sizes.raw_block_bytes += frame.decoded_len as u64;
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
        let mut first_in_block = true;
        let mut separator_mismatch = false;
        walk.validate_block_with(decoded, |key| {
            if first_in_block {
                first_in_block = false;
                if block == 0 {
                    min_key_mismatch = key != view.min_key;
                } else {
                    let order = index_key.cmp(key);
                    separator_mismatch = order.is_ge();
                }
            }
            filter_mismatch |= filter
                .as_ref()
                .is_some_and(|f| !f.may_contain(key_filter::hash(key)))
                || prefixes.as_mut().is_some_and(|check| !check(key));
        })
        .map_err(|error| frame.block_error(error))?;
        let words = dictionary.and_then(|d| d.words.as_deref());
        // A literal escape adds one physical byte at the user limit.
        // Only such large ordinary blocks need a second length check.
        if words.is_some() || decoded.len() > crate::block::MAX_VALUE_LEN {
            let invalid = || frame.error(RunCorruption::CorruptPayload);
            let block = BlockView::open(decoded).map_err(|e| frame.block_error(e))?;
            rows.reset();
            let mut payload = payload_before;
            while let Some(row) = rows.next_record(block).map_err(|e| frame.block_error(e))? {
                payload = payload.checked_add(row.key.len()).ok_or_else(invalid)?;
                if let Value::Bytes(v) = row.value {
                    let size = match words {
                        Some(w) => w.validate(row.key, v).ok_or_else(invalid)?,
                        None if v.len() <= crate::block::MAX_VALUE_LEN => v.len(),
                        None => return Err(invalid()),
                    };
                    payload = payload.checked_add(size).ok_or_else(invalid)?;
                }
            }
            walk.payload_bytes = payload;
        }
        if words.is_some() || decoded[0] & crate::block::COLUMNS != 0 {
            let payload = walk.payload_bytes.saturating_sub(payload_before);
            sizes.column_expansion += payload.saturating_sub(decoded.len()) as u64;
        }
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
    sizes.logical_len = walk.payload_bytes.saturating_add(
        walk.record_count
            .saturating_mul(crate::run::RECORD_INPUT_OVERHEAD),
    );
    sizes.payload_bytes = walk.payload_bytes;
    sizes.settled = SettledCounts::from_blocks(&settled);
    Ok((walk.reclaimable, sizes))
}
