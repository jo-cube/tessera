//! What the crate's own tests ask of a run beyond its library interface.

use std::sync::Weak;

use super::*;

impl Run {
    /// The run `bytes` hold, checked as recovery checks it, without filters.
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
