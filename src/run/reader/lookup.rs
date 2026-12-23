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
/// A lookup keeps the newest version found so far in one buffer and decodes
/// the next run it reads into the other, so two suffice however many runs
/// there are. The context serves both buffers and every codec and
/// dictionary, since each call names its dictionary.
#[derive(Default)]
pub(crate) struct LookupWorkspace {
    /// Reused directory traversal scratch, storing ranks rather than sources.
    pub(in crate::run) candidates: crate::run::logical::LookupQueue,
    buffers: [DecodeSlot; 2],
    gathered: [ValueBuffer; 2],
    /// The common point get loads one block; the second buffer preserves a
    /// winner while checking another run. Neither entry owns its source.
    memo: [Option<Memo>; 2],
    /// Consecutive keys absent from unfiltered runs. Once this reaches
    /// [`ABSENT_STREAK`], the next lookup starts with a split block's keys
    /// alone; a present key resets it, as whole-block decode is cheaper then.
    absent_streak: u8,
    decompressor: Decompressor,
    blocks_loaded: u64,
    values_loaded: u64,
    decoded_bytes: u64,
    #[cfg(feature = "diagnostics")]
    crc_bytes: u64,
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

/// A version [`LookupWorkspace::get`] found, located rather than borrowed so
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
}

impl LookupWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.capacity() + self.candidates.capacity() * size_of::<(u64, usize, usize)>()
    }

    /// Returns owned decoding capacity; shared block bytes are excluded.
    pub(crate) fn capacity(&self) -> usize {
        self.buffers.iter().map(DecodeSlot::capacity).sum::<usize>()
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
        self.decompressor.context_bytes()
    }

    /// Returns how many blocks lookups through this workspace have loaded.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn blocks_loaded(&self) -> u64 {
        self.blocks_loaded
    }

    /// Returns how many times they decoded a block's values.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn values_loaded(&self) -> u64 {
        self.values_loaded
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(crate) fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn crc_bytes(&self) -> u64 {
        self.crc_bytes
    }

    /// Returns the sequence number and location of the newest version of
    /// `target` in `view`, decoding into `buffer`
    /// (0 or 1) and leaving the other buffer as it was. A block not
    /// memoized is looked up in `cache`, if given, before it is decoded.
    pub(crate) fn get<'a>(
        &mut self,
        view: RunView<'a>,
        target: &[u8],
        buffer: usize,
        cache: Option<&BlockCache>,
    ) -> Result<Option<(u64, Found<'a>)>, CorruptRun> {
        let scratch = &mut self.buffers[buffer];
        let gathered = &mut self.gathered[buffer];
        let found = view.find_located(
            target,
            scratch,
            gathered,
            &mut self.memo[buffer],
            self.absent_streak >= ABSENT_STREAK,
            cache,
            &mut self.decompressor,
            &mut self.blocks_loaded,
            &mut self.values_loaded,
            &mut self.decoded_bytes,
            #[cfg(feature = "diagnostics")]
            buffer,
            #[cfg(feature = "diagnostics")]
            &mut self.crc_bytes,
        )?;
        if !view.filtered {
            if found.is_none() {
                self.absent_streak = self.absent_streak.saturating_add(1);
            } else {
                self.absent_streak = 0;
            }
        }
        Ok(found.map(|(seq, value)| (seq, Found { buffer, value })))
    }

    /// Returns the value of a version [`get`](Self::get) found. Its buffer
    /// must not have been decoded into since.
    pub(crate) fn value<'s, 'a: 's>(&'s self, found: Found<'a>) -> Value<'s> {
        match found.value {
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
        self.candidates.clear();
        if self.candidates.capacity() * size_of::<(u64, usize, usize)>() > bytes {
            self.candidates = crate::run::logical::LookupQueue::new();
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
    /// Returns the newest version of `target`, which may be a tombstone, or
    /// `None` if the run has no record for that key.
    ///
    /// Decodes at most one block and never walks it, and none for a key
    /// outside the run's range, so damage in such a run is not noticed by this
    /// lookup. Once the workspace has grown to the largest block read, this
    /// performs no heap allocation.
    #[cfg(test)]
    pub fn get<'r>(
        self,
        target: &[u8],
        workspace: &'r mut ReadWorkspace,
    ) -> Result<Option<Version<'r>>, CorruptRun>
    where
        'a: 'r,
    {
        let ReadWorkspace {
            scratch,
            gathered,
            decompressor,
            blocks_loaded,
            values_loaded,
            decoded_bytes,
            #[cfg(feature = "diagnostics")]
            crc_bytes,
            ..
        } = workspace;
        let mut slot = DecodeSlot {
            owned: std::mem::take(scratch),
            shared: None,
        };
        let result = self.find_located(
            target,
            &mut slot,
            gathered,
            &mut None,
            false,
            None,
            decompressor,
            blocks_loaded,
            values_loaded,
            decoded_bytes,
            #[cfg(feature = "diagnostics")]
            0,
            #[cfg(feature = "diagnostics")]
            crc_bytes,
        );
        *scratch = std::mem::take(slot.scratch());
        let Some((seq, located)) = result? else {
            return Ok(None);
        };
        let value = match located {
            Located::Tombstone => Value::Tombstone,
            Located::Stored(bytes) => Value::Bytes(bytes),
            Located::Decoded(start, end) => Value::Bytes(&scratch[start..end]),
            Located::Gathered(len) => Value::Bytes(gathered.as_slice(usize::from(len))),
        };
        Ok(Some(Version { seq, value }))
    }

    /// Probes sorted indices, loading each candidate block once. Callbacks
    /// borrow a block only until the next callback or decode.
    pub(crate) fn get_many<K: AsRef<[u8]>>(
        self,
        keys: &[K],
        indices: &[usize],
        workspace: &mut ReadWorkspace,
        mut found: impl FnMut(usize, Option<Version<'_>>),
    ) -> Result<(), CorruptRun> {
        let mut gathered = std::mem::take(&mut workspace.gathered);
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
            let keys_only = raw_values.is_none()
                && workspace.absent_streak >= ABSENT_STREAK
                && !self.filtered
                && frame.layout.is_split();
            let mut absent = true;
            if !keys_only {
                let view = workspace.open(&frame, raw_values.is_some())?;
                for &index in &indices[start..next] {
                    let key = keys[index].as_ref();
                    if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                        found(index, None);
                        continue;
                    }
                    let version = view
                        .get(key, &mut gathered)
                        .map_err(|error| frame.block_error(error))?;
                    absent &= version.is_none();
                    found(index, version);
                }
            } else {
                let layout = workspace.open(&frame, true)?.layout();
                let bytes = loaded_bytes(&workspace.scratch, &frame);
                let view = layout.view(bytes);
                let probes = &indices[start..next];
                let mut upgrade = None;
                for (offset, &index) in probes.iter().enumerate() {
                    let key = keys[index].as_ref();
                    if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                        found(index, None);
                        continue;
                    }
                    match view.locate(key).map_err(|error| frame.block_error(error))? {
                        None => found(index, None),
                        Some((seq, LocatedValue::Tombstone)) => {
                            absent = false;
                            found(
                                index,
                                Some(Version {
                                    seq,
                                    value: Value::Tombstone,
                                }),
                            );
                        }
                        Some((seq, value)) => {
                            absent = false;
                            let located = match value {
                                LocatedValue::Bytes(value) => {
                                    let range =
                                        subslice(bytes, value).expect("a value lies in its block");
                                    Ok(range)
                                }
                                LocatedValue::Gather(at) => Err(at),
                                LocatedValue::Tombstone => unreachable!(),
                            };
                            upgrade = Some((offset, index, seq, located));
                            break;
                        }
                    }
                }
                if let Some((offset, index, seq, located)) = upgrade {
                    workspace.load_values(&frame)?;
                    let bytes = loaded_bytes(&workspace.scratch, &frame);
                    let view = layout.view(bytes);
                    let value = match located {
                        Ok(range) => Value::Bytes(&bytes[range]),
                        Err(at) => {
                            let len = view.gather_value(at, &mut gathered);
                            Value::Bytes(gathered.as_slice(len))
                        }
                    };
                    found(index, Some(Version { seq, value }));
                    for &index in &probes[offset + 1..] {
                        let key = keys[index].as_ref();
                        if self.slice.is_some_and(|r| key < r.min || key > r.max) {
                            found(index, None);
                            continue;
                        }
                        let version = view
                            .get(key, &mut gathered)
                            .map_err(|error| frame.block_error(error))?;
                        found(index, version);
                    }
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
        Ok(())
    }

    /// Point lookup returning a value located directly in the run (for
    /// uncompressed frames) or at an offset inside `scratch` (for compressed
    /// frames), without scanning physical pieces.
    #[allow(clippy::too_many_arguments)]
    fn find_located(
        self,
        target: &[u8],
        scratch: &mut DecodeSlot,
        gathered: &mut ValueBuffer,
        memo: &mut Option<Memo>,
        expects_absent: bool,
        cache: Option<&BlockCache>,
        decompressor: &mut Decompressor,
        blocks_loaded: &mut u64,
        values_loaded: &mut u64,
        decoded_bytes: &mut u64,
        #[cfg(feature = "diagnostics")] buffer: usize,
        #[cfg(feature = "diagnostics")] crc_bytes: &mut u64,
    ) -> Result<Option<(u64, Located<'a>)>, CorruptRun> {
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
        // Uncompressed values borrow from the run, so only decoded blocks
        // are shared.
        let cache = cache.filter(|cache| {
            self.cache_id != 0 && frame.codec != Codec::None && cache.admits(frame.decoded_len)
        });
        let mut admit = None;
        if held.is_none() {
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
        if crate::COUNT_WORK && held.is_none() {
            *blocks_loaded += 1;
            #[cfg(feature = "diagnostics")]
            observer::record(
                self.storage_id,
                block,
                frame.decoded_len,
                frame.codec != Codec::None,
            );
        }
        if frame.codec == Codec::None {
            if crate::COUNT_WORK {
                *decoded_bytes += frame.decoded_len as u64;
                *values_loaded += 1;
            }
            let view = BlockView::open(frame.stored).map_err(|error| frame.block_error(error))?;
            let found = view
                .locate(target)
                .map_err(|error| frame.block_error(error))?;
            return Ok(found.map(|(seq, value)| {
                let located = match value {
                    LocatedValue::Tombstone => Located::Tombstone,
                    LocatedValue::Bytes(bytes) => Located::Stored(bytes),
                    LocatedValue::Gather(index) => {
                        let len = view.gather_value(index, gathered);
                        Located::Gathered(len as u16)
                    }
                };
                (seq, located)
            }));
        }
        let mut load = |scratch: &mut DecodeSlot, keys_only: bool, verified: bool| {
            // A shared block is let go before anything can fail.
            let bytes = scratch.scratch();
            if !verified {
                #[cfg(feature = "diagnostics")]
                {
                    *crc_bytes += 8 + frame.stored.len() as u64;
                }
                frame.verify_checksum()?;
            }
            let decoded = decode(&frame, keys_only, bytes, decompressor)?;
            if crate::COUNT_WORK {
                *decoded_bytes += decoded as u64;
                *values_loaded += u64::from(!keys_only);
            }
            Ok::<_, CorruptRun>(decoded)
        };
        let retained = self.cache_id != 0 && frame.decoded_len <= crate::run::RETAINED_BUFFER_BYTES;
        let raw_values = frame.layout.raw_values(frame.stored);
        let mut decoded = frame.decoded_len;
        let keys_only = match held {
            Some(memo) => memo.keys_only,
            None => {
                // A filter's answer is nearly always right, and the cache
                // takes whole blocks.
                let keys_only = admit.is_none()
                    && (raw_values.is_some()
                        || (expects_absent && !self.filtered && frame.layout.is_split()));
                decoded = load(scratch, keys_only, false)?;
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
        let bytes = &scratch.bytes()[..frame.decoded_len];
        let view = open_decoded(&frame, bytes, decoded)?;
        // Only now is it known that the keys decoded are all of them.
        if held.is_none() {
            *memo = retained.then_some(Memo { keys_only, ..whole });
        }
        let Some((seq, value)) = view
            .locate(target)
            .map_err(|error| frame.block_error(error))?
        else {
            return Ok(None);
        };
        if !keys_only || raw_values.is_some() {
            let located = match value {
                LocatedValue::Tombstone => Located::Tombstone,
                LocatedValue::Bytes(value) => {
                    if let Some(raw) = raw_values {
                        Located::Stored(&raw[subslice(raw, value).expect("value in raw section")])
                    } else {
                        let range = subslice(bytes, value).expect("a value lies in its block");
                        Located::Decoded(range.start, range.end)
                    }
                }
                LocatedValue::Gather(index) => {
                    let len = view.gather_value(index, gathered);
                    Located::Gathered(len as u16)
                }
            };
            return Ok(Some((seq, located)));
        }
        // Where the value lies does not depend on its bytes being there yet.
        let layout = view.layout();
        let located = match value {
            LocatedValue::Tombstone => return Ok(Some((seq, Located::Tombstone))),
            LocatedValue::Bytes(value) => {
                let range = subslice(bytes, value).expect("a value lies in its block");
                Ok(Located::Decoded(range.start, range.end))
            }
            LocatedValue::Gather(index) => Err(index),
        };
        *memo = None;
        load(scratch, false, held.is_none())?;
        *memo = retained.then_some(whole);
        let located = located.unwrap_or_else(|index| {
            let view = layout.view(&scratch.bytes()[..frame.decoded_len]);
            Located::Gathered(view.gather_value(index, gathered) as u16)
        });
        Ok(Some((seq, located)))
    }
}
