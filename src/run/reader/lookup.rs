//! Point and batch reads, including the two memoized lookup slots.

use super::*;

#[cfg(test)]
#[path = "../tests/memo.rs"]
mod memo_tests;

#[cfg(test)]
#[path = "../tests/split.rs"]
mod split_tests;

/// Consecutive misses in unfiltered runs before a reader starts decoding split
/// blocks' keys alone. One or two stray misses in a hit-mostly workload keep
/// whole-block reads instead of paying double decodes.
pub(super) const ABSENT_STREAK: u8 = 3;

/// Reusable storage for point lookups across any number of runs, created
/// once per reader: two decoded-block buffers and one decompression context.
///
/// A point lookup can keep the bottom block in one buffer while probing
/// other rows in the second. The decoder serves both buffers.
#[derive(Default)]
pub(crate) struct LookupWorkspace {
    buffers: [DecodeSlot; 2],
    gathered: [ValueBuffer; 2],
    expanded: [Vec<u8>; 2],
    /// The common point get loads one block; the second buffer preserves a
    /// block while checking another run. Neither entry owns its source.
    memo: [Option<Memo>; 2],
    /// Consecutive keys absent from unfiltered runs. Once this reaches
    /// [`ABSENT_STREAK`], the next lookup starts with a split block's keys
    /// alone; a present key resets it, as whole-block decode is cheaper then.
    absent_streak: u8,
    decoder: Decoder,
}

/// The block a lookup buffer holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Memo {
    cache_id: u64,
    block: usize,
    /// Whether only its lengths and keys have been decoded.
    keys_only: bool,
}

/// Decoded bytes borrowed by a point lookup: a block the slot decoded into
/// its own scratch, or a block shared with the block cache. Shared bytes are
/// immutable; decoding into the slot releases them and reuses the scratch.
#[derive(Default)]
struct DecodeSlot {
    owned: Vec<u8>,
    shared: Option<Arc<CachedBlock>>,
}

impl DecodeSlot {
    fn bytes(&self) -> &[u8] {
        match &self.shared {
            Some(block) => block,
            None => &self.owned,
        }
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        self.shared = None;
        &mut self.owned
    }

    fn share(&mut self, block: Arc<CachedBlock>) {
        self.shared = Some(block);
    }

    /// Only owned capacity belongs to the reader's memory account.
    fn capacity(&self) -> usize {
        self.owned.capacity()
    }

    /// Retains shared bytes only while the cache still owns them. A later
    /// eviction may leave up to two uncharged blocks pinned per idle thread
    /// and engine, until that thread reads again or exits.
    fn trim(&mut self, limit: usize) -> bool {
        let shared = self
            .shared
            .as_ref()
            .is_some_and(|block| !block.is_resident());
        if shared {
            self.shared = None;
        }
        let oversized = self.owned.capacity() > limit;
        if oversized {
            self.owned = Vec::new();
        }
        shared || (oversized && self.shared.is_none())
    }
}

/// A record [`LookupWorkspace::get`] found, located rather than borrowed so
/// that the workspace can decode into its other buffer while this is held.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Found<'a> {
    /// The buffer the block was read into, whether or not it was decoded.
    pub(crate) buffer: usize,
    value: Located<'a>,
}

#[derive(Clone, Copy, Debug)]
enum Located<'a> {
    Tombstone,
    /// In a stored block, so in the run itself.
    Stored(&'a [u8]),
    /// At these offsets in the buffer.
    Decoded(usize, usize),
    /// Assembled in the slot's value buffer.
    Gathered(u16),
    Expanded,
}

impl LookupWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.capacity()
    }

    /// Returns owned decoding capacity; shared block bytes are excluded.
    pub(crate) fn capacity(&self) -> usize {
        self.expanded.iter().map(Vec::capacity).sum::<usize>()
            + self.buffers.iter().map(DecodeSlot::capacity).sum::<usize>()
            + self
                .gathered
                .iter()
                .map(ValueBuffer::capacity)
                .sum::<usize>()
    }

    /// Returns the bytes held by the decompression context, outside the Rust
    /// heap.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn context_bytes(&self) -> usize {
        self.decoder.context_bytes()
    }

    /// Returns how many blocks lookups through this workspace have loaded.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn blocks_loaded(&self) -> u64 {
        self.decoder.blocks_loaded
    }

    /// Returns how many times they decoded a block's values.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn values_loaded(&self) -> u64 {
        self.decoder.values_loaded
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn decoded_bytes(&self) -> u64 {
        self.decoder.decoded_bytes
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn crc_bytes(&self) -> u64 {
        self.decoder.crc_bytes
    }

    /// Returns the location of
    /// `target` in `view`, decoding into `buffer`
    /// (0 or 1) and leaving the other buffer as it was. A block not
    /// memoized is looked up in `cache`, if given, before it is decoded.
    pub(crate) fn get<'a>(
        &mut self,
        view: RunView<'a>,
        target: &[u8],
        buffer: usize,
        cache: Option<&BlockCache>,
    ) -> Result<Option<Found<'a>>, CorruptRun> {
        let found = view.find_located(target, self, buffer, cache)?;
        if !view.filtered {
            if found.is_none() {
                self.absent_streak = self.absent_streak.saturating_add(1);
            } else {
                self.absent_streak = 0;
            }
        }
        Ok(found.map(|value| Found { buffer, value }))
    }

    /// Returns the value of a record [`get`](Self::get) found. Its buffer
    /// must not have been decoded into since.
    pub(crate) fn value<'s, 'a: 's>(&'s self, found: Found<'a>) -> Value<'s> {
        match found.value {
            Located::Expanded => Value::Bytes(&self.expanded[found.buffer]),
            Located::Tombstone => Value::Tombstone,
            Located::Stored(value) => Value::Bytes(value),
            Located::Decoded(start, end) => {
                Value::Bytes(&self.buffers[found.buffer].bytes()[start..end])
            }
            Located::Gathered(len) => {
                Value::Bytes(self.gathered[found.buffer].as_slice(usize::from(len)))
            }
        }
    }

    /// Releases evicted shared blocks and owned scratch larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        for buf in &mut self.expanded {
            if buf.capacity() > bytes {
                *buf = Vec::new();
            }
        }
        for (buffer, memo) in self.buffers.iter_mut().zip(&mut self.memo) {
            if buffer.trim(bytes) {
                *memo = None;
            }
        }
    }
}

impl fmt::Debug for LookupWorkspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupWorkspace")
            .field("capacity", &self.capacity())
            .finish_non_exhaustive()
    }
}

impl<'a> RunView<'a> {
    /// Probes sorted indices, loading each candidate block once. Callbacks
    /// borrow a block only until the next callback or decode.
    pub(crate) fn get_many<K: AsRef<[u8]>>(
        self,
        keys: &[K],
        indices: &[usize],
        workspace: &mut ReadWorkspace,
        mut found: impl FnMut(usize, Option<Value<'_>>),
    ) -> Result<(), CorruptRun> {
        let mut gathered = std::mem::take(&mut workspace.gathered);
        let mut expanded = std::mem::take(&mut workspace.expanded);
        let mut next = 0;
        while next < indices.len() {
            let key = keys[indices[next]].as_ref();
            if key < self.min_key || self.slice.is_some_and(|r| key < r.min || key > r.max) {
                found(indices[next], None);
                next += 1;
                continue;
            }
            let Some(block) = self.locate(key)? else {
                break;
            };
            let last = self.last_key(block)?;
            let start = next;
            while next < indices.len() && !last.cmp(keys[indices[next]].as_ref()).is_lt() {
                next += 1;
            }
            let frame = self.frame(block)?;
            #[cfg(feature = "diagnostics")]
            observer::record(
                self.storage_id,
                block,
                frame.decoded_len,
                frame.codec != Codec::None,
            );
            let raw_values = frame.layout.raw_values(frame.stored);
            let mut keys_only = raw_values.is_none()
                && workspace.absent_streak >= ABSENT_STREAK
                && !self.filtered
                && frame.layout.is_split();
            let mut view = workspace.open(&frame, keys_only || raw_values.is_some())?;
            gathered.new_block();
            let mut absent = true;
            for &index in &indices[start..next] {
                let key = keys[index].as_ref();
                if self.slice.is_some_and(|r| key > r.max) {
                    found(index, None);
                    continue;
                }
                let Some(location) = view.locate(key).map_err(|e| frame.block_error(e))? else {
                    found(index, None);
                    continue;
                };
                absent = false;
                if keys_only && !matches!(location, LocatedValue::Tombstone) {
                    // Only the first live hit can need a second decode.
                    // The location is relative to the unchanged layout.
                    let layout = view.layout();
                    workspace.load_values(&frame)?;
                    view = layout.view(loaded_bytes(&workspace.scratch, &frame));
                    keys_only = false;
                }
                let value = view
                    .value(location, key, &mut gathered)
                    .map_err(|error| frame.block_error(error))?;
                if let Value::Bytes(v) = value
                    && let Some(words) = self.dictionary.and_then(|d| d.words.as_deref())
                {
                    words.unpack(key, v, &mut expanded);
                    found(index, Some(Value::Bytes(&expanded)));
                } else {
                    found(index, Some(value));
                }
            }
            if !self.filtered {
                if absent {
                    workspace.absent_streak = workspace.absent_streak.saturating_add(1);
                } else {
                    workspace.absent_streak = 0;
                }
            }
        }
        workspace.gathered = gathered;
        workspace.expanded = expanded;
        Ok(())
    }

    /// Point lookup returning a value located directly in the run (for
    /// uncompressed frames) or at an offset inside `scratch` (for compressed
    /// frames), without scanning physical pieces.
    fn find_located(
        self,
        target: &[u8],
        workspace: &mut LookupWorkspace,
        buffer: usize,
        cache: Option<&BlockCache>,
    ) -> Result<Option<Located<'a>>, CorruptRun> {
        let scratch = &mut workspace.buffers[buffer];
        let memo = &mut workspace.memo[buffer];
        let gathered = &mut workspace.gathered[buffer];
        let decoder = &mut workspace.decoder;
        if target < self.min_key || self.slice.is_some_and(|r| target < r.min || target > r.max) {
            return Ok(None);
        }
        let Some(block) = self.locate(target)? else {
            return Ok(None);
        };
        let frame = self.frame(block)?;
        let whole = Memo {
            cache_id: self.cache_id,
            block,
            keys_only: false,
        };
        let mut held = memo.filter(|memo| {
            self.cache_id != 0 && (memo.cache_id, memo.block) == (self.cache_id, block)
        });
        #[cfg(feature = "diagnostics")]
        LOOKUP_SINK.with(|s| {
            if let Some(sink) = &mut *s.borrow_mut() {
                sink(LookupBlock {
                    cache_id: self.cache_id,
                    block,
                    decoded_bytes: frame.decoded_len,
                    compressed: frame.codec != Codec::None,
                    buffer,
                    memo_hit: held.is_some(),
                });
            }
        });
        // Uncompressed values borrow from the run, so only decoded blocks
        // are shared.
        let cache = cache.filter(|cache| {
            self.cache_id != 0 && frame.codec != Codec::None && cache.admits(frame.decoded_len)
        });
        let mut admit = None;
        if held.is_none() {
            gathered.new_block();
            // A failed decode must never leave an identity for overwritten bytes.
            *memo = None;
            match cache.map(|cache| (cache, cache.get(self.cache_id, block))) {
                Some((_, Probe::Hit(shared))) => {
                    scratch.share(shared);
                    *memo = Some(whole);
                    held = Some(whole);
                }
                Some((cache, Probe::Admit)) => admit = Some(cache),
                Some((_, Probe::Miss)) | None => {}
            }
        }
        if crate::COUNT_WORK && held.is_none() {
            decoder.blocks_loaded += 1;
            #[cfg(feature = "diagnostics")]
            observer::record(
                self.storage_id,
                block,
                frame.decoded_len,
                frame.codec != Codec::None,
            );
        }
        let retained = frame.codec != Codec::None
            && self.cache_id != 0
            && frame.decoded_len <= crate::run::RETAINED_BUFFER_BYTES;
        let raw_values = frame.layout.raw_values(frame.stored);
        let mut decoded = frame.decoded_len;
        let keys_only = match held {
            Some(memo) => memo.keys_only,
            None => {
                // A filter's answer is nearly always right, and the cache
                // takes whole blocks.
                let keys_only = admit.is_none()
                    && (raw_values.is_some()
                        || (workspace.absent_streak >= ABSENT_STREAK
                            && !self.filtered
                            && frame.layout.is_split()));
                decoded = decoder.decode(scratch.scratch(), &frame, keys_only, false)?;
                if let Some(cache) = admit {
                    cache.admit_run(
                        self.cache_id,
                        block,
                        &scratch.bytes()[..frame.decoded_len],
                        self.residency.expect("an owned view has residency"),
                        self.block_count(),
                    );
                }
                keys_only
            }
        };
        let bytes = loaded_bytes(scratch.bytes(), &frame);
        let view = open_decoded(&frame, bytes, decoded)?;
        // Only now is it known that the keys decoded are all of them.
        if held.is_none() {
            *memo = retained.then_some(Memo { keys_only, ..whole });
        }
        let Some(value) = view
            .locate(target)
            .map_err(|error| frame.block_error(error))?
        else {
            return Ok(None);
        };
        let view = if keys_only && raw_values.is_none() && !matches!(value, LocatedValue::Tombstone)
        {
            let layout = view.layout();
            *memo = None;
            decoder.decode(scratch.scratch(), &frame, false, held.is_none())?;
            *memo = retained.then_some(whole);
            layout.view(loaded_bytes(scratch.bytes(), &frame))
        } else {
            view
        };
        if let Some(words) = self.dictionary.and_then(|d| d.words.as_deref()) {
            let value = view
                .value(value, target, gathered)
                .map_err(|error| frame.block_error(error))?;
            if let Value::Bytes(v) = value {
                words.unpack(target, v, &mut workspace.expanded[buffer]);
                return Ok(Some(Located::Expanded));
            }
        }
        let located = match value {
            LocatedValue::Tombstone => Located::Tombstone,
            LocatedValue::Bytes(start, end) => {
                let offset = view.values_start();
                if let Some(raw) = raw_values {
                    Located::Stored(&raw[start..end])
                } else if frame.codec == Codec::None {
                    Located::Stored(&frame.stored[offset + start..offset + end])
                } else {
                    Located::Decoded(offset + start, offset + end)
                }
            }
            LocatedValue::Gather(index) => Located::Gathered(
                view.gather_value(index, target, gathered)
                    .map_err(|error| frame.block_error(error))? as u16,
            ),
        };
        Ok(Some(located))
    }
}
