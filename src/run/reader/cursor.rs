//! Lending scans with prefix, range and slice limits.

use super::*;

/// Where a cursor's range ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum EndBound {
    #[default]
    Unbounded,
    /// Below the end key.
    Below,
    /// Up to and including the end key.
    Through,
}

/// Whether `key` starts with `prefix` and is within the end bound.
fn admits(prefix: &[u8], end: &[u8], bound: EndBound, key: &[u8]) -> bool {
    key.starts_with(prefix)
        && match bound {
            EndBound::Unbounded => true,
            EndBound::Below => key < end,
            EndBound::Through => key <= end,
        }
}

impl ReadWorkspace {
    /// Whether `key` has the cursor's prefix and is within its end.
    fn admits(&self, key: &[u8]) -> bool {
        admits(&self.prefix, &self.end, self.end_bound, key)
    }

    /// The selected block's separator is at or above the seek key.
    /// If it passes the end, check individual keys in this block and stop
    /// before the next. Later blocks start strictly above the separator.
    fn ends_in(&self, view: RunView<'_>, index: usize) -> Result<bool, CorruptRun> {
        if !self.prefix.is_empty() {
            // The preceding separator was below the prefix or matched it.
            // The bytes shared by the two separators therefore match the
            // prefix up to the shorter length. Only the suffix can end it.
            let (shared, suffix) = view.index_entry(index)?;
            if shared < self.prefix.len() && !suffix.starts_with(&self.prefix[shared..]) {
                return Ok(true);
            }
        }
        if self.end_bound == EndBound::Unbounded && view.slice.is_none() {
            return Ok(false);
        }
        let separator = view.last_key(index)?;
        Ok(view.slice.is_some_and(|r| separator.cmp(r.max).is_ge())
            || match self.end_bound {
                EndBound::Unbounded => false,
                EndBound::Below | EndBound::Through => separator.cmp(&self.end).is_ge(),
            })
    }

    fn clear_bounds(&mut self) {
        self.prefix.clear();
        self.end.clear();
        self.end_bound = EndBound::Unbounded;
    }
}

/// Ordered traversal of every record in a run, across block boundaries.
///
/// This is a lending cursor rather than an [`Iterator`]: each [`Record`]
/// borrows the key rebuilt in the cursor's single reusable buffer, and its
/// value from the run or the workspace. The cursor holds the current block
/// between steps. A keys-only decode can be upgraded once for a live value.
///
/// [`seek`](Self::seek) and [`seek_prefix`](Self::seek_prefix) reposition a
/// cursor any number of times, forward or backward. Records include tombstones.
#[derive(Debug)]
pub struct RunCursor<'a> {
    view: RunView<'a>,
    workspace: &'a mut ReadWorkspace,
    next_block: usize,
    loaded: Option<LoadedBlock<'a>>,
    failure: Option<CorruptRun>,
    /// The next record, already decoded by a peek. Its key is in the position's
    /// buffer and its value ends at the position's offset, so holding it
    /// borrows and copies nothing.
    pub(super) head: Option<Head>,
    /// Whether the next block is decoded whole at once rather than its keys
    /// first, because its values are probably wanted: the last block gave up
    /// one, or the reader said so.
    expects_values: bool,
    expanded: bool,
}

/// The block a cursor is walking.
#[derive(Clone, Copy, Debug)]
struct LoadedBlock<'a> {
    frame: Frame<'a>,
    /// The decoded block's sections, found once when it was loaded.
    layout: BlockLayout,
    check_end: bool,
    /// Whether only its lengths and keys have been decoded.
    keys_only: bool,
    raw_values: Option<&'a [u8]>,
}

impl<'a> LoadedBlock<'a> {
    fn view<'r>(&self, scratch: &'r [u8]) -> BlockView<'r>
    where
        'a: 'r,
    {
        let view = self.layout.view(loaded_bytes(scratch, &self.frame));
        match self.raw_values {
            Some(values) => view.with_values(values).expect("checked on load"),
            None => view,
        }
    }
}

impl<'a> RunCursor<'a> {
    /// Moves before the first record whose user key is at or above `target`
    /// and iterates without a bound.
    ///
    /// Uses the sparse index and decodes at most one block, or none if the
    /// target is already in the block being walked or above every key. If this
    /// fails, subsequent reads report the same error until a
    /// later seek succeeds.
    pub fn seek(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        self.workspace.clear_bounds();
        self.reposition(target)
    }

    /// Moves before the first record whose user key is at or above
    /// `target`, as [`seek`](Self::seek) does, and iterates only while keys
    /// are within `end`. An end key longer than [`MAX_KEY_LEN`] is cut to
    /// that length and included, which admits the same keys.
    ///
    /// A run whose first key is past `end` decodes nothing.
    pub fn seek_range(&mut self, target: &[u8], end: Bound<&[u8]>) -> Result<(), CorruptRun> {
        let workspace = &mut *self.workspace;
        workspace.clear_bounds();
        let (key, bound) = match end {
            Bound::Unbounded => (&[][..], EndBound::Unbounded),
            Bound::Included(key) | Bound::Excluded(key) if key.len() > MAX_KEY_LEN => {
                (&key[..MAX_KEY_LEN], EndBound::Through)
            }
            Bound::Included(key) => (key, EndBound::Through),
            Bound::Excluded(key) => (key, EndBound::Below),
        };
        workspace.end.extend_from_slice(key);
        workspace.end_bound = bound;
        let start = target.max(self.view.slice.map_or(self.view.min_key, |r| r.min));
        if !self.workspace.admits(start) {
            self.failure = None;
            self.finish();
            return Ok(());
        }
        self.reposition(target)
    }

    /// Moves to the first record whose user key starts with `prefix` and
    /// iterates only while keys do.
    ///
    /// An empty prefix selects the whole run. Keys are treated as raw bytes.
    /// A separator outside the prefix rules out every later block.
    /// Otherwise the next key can still extend the last matching key.
    /// A seek clears any bound set earlier.
    ///
    /// A run whose keys all sort below or above the prefix's interval decodes
    /// nothing, so damage in that run is not noticed by this scan.
    pub fn seek_prefix(&mut self, prefix: &[u8]) -> Result<(), CorruptRun> {
        self.workspace.clear_bounds();
        if prefix.len() > MAX_KEY_LEN || self.view.min_above_prefix(prefix) {
            // No key in this run can match. An oversized prefix is refused
            // here so the buffer stays bounded.
            self.failure = None;
            self.finish();
            return Ok(());
        }
        self.workspace.prefix.extend_from_slice(prefix);
        self.reposition(prefix)
    }

    fn reposition(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        self.failure = None;
        self.head = None;
        let result = self.position_at(target);
        if let Err(error) = result {
            self.failure = Some(error);
        }
        result
    }

    fn position_at(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        let target = if let Some(range) = self.view.slice {
            if target > range.max {
                self.finish();
                return Ok(());
            }
            target.max(range.min)
        } else {
            target
        };
        let first_block_held = self.loaded.is_some() && self.next_block == 1;
        if !self.view.table.is_empty() && target <= self.view.min_key && !first_block_held {
            // The whole run is at or above the target, so its first record is
            // the answer and no block has to be decoded to find that out.
            self.head = None;
            self.loaded = None;
            self.next_block = 0;
            self.workspace.position.reset();
            return Ok(());
        }
        let Some(index) = self.view.locate(target)? else {
            self.finish();
            return Ok(());
        };
        if let Some(block) = &mut self.loaded
            && self.next_block == index + 1
        {
            block.check_end = self.workspace.ends_in(self.view, index)?;
        } else {
            self.load_block(index)?;
        }
        let block = self.loaded.as_ref().expect("block at seek target");
        let workspace = &mut *self.workspace;
        let view = block.view(&workspace.scratch);
        workspace
            .position
            .seek(view, target)
            .map_err(|error| block.frame.block_error(error))
    }

    /// Moves to before the first record of `view`, reusing the workspace and
    /// keeping the prefix bound, for a group cursor that has finished one run
    /// and continues into the next in key order. Decodes nothing.
    pub(in crate::run) fn continue_into(&mut self, view: RunView<'a>) {
        self.view = view;
        self.next_block = 0;
        self.loaded = None;
        self.failure = None;
        self.head = None;
        self.workspace.position.reset();
    }

    /// Returns the prefix the cursor iterates within, empty for none.
    pub(in crate::run) fn prefix(&self) -> &[u8] {
        &self.workspace.prefix
    }

    /// Whether `key` is within the cursor's prefix and end.
    pub(in crate::run) fn admits(&self, key: &[u8]) -> bool {
        self.workspace.admits(key)
    }

    /// Moves past the last record with no bound, as a seek that finds no
    /// key in bounds does. Decodes nothing.
    pub(in crate::run) fn exhaust(&mut self) {
        self.workspace.clear_bounds();
        self.failure = None;
        self.finish();
    }

    /// Moves past the last record of the run.
    fn finish(&mut self) {
        self.head = None;
        self.loaded = None;
        self.next_block = self.view.table.len();
    }

    /// Advances to the next record, or returns `None` at the end of the run or
    /// of the prefix. After `None`, it keeps returning `None` until a seek.
    pub fn next_record(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        self.fill_head()?;
        self.load_value()?;
        let head = self.head.take();
        Ok(head.map(|head| self.record_of(head)))
    }

    /// Returns the record [`next_record`](Self::next_record) would return,
    /// without advancing. Repeated peeks decode nothing further.
    #[cfg(test)]
    pub fn peek(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        self.fill_head()?;
        self.load_value()?;
        Ok(self.head.map(|head| self.record_of(head)))
    }

    /// Decodes the next record into the head, unless one is already held.
    pub(in crate::run) fn fill_head(&mut self) -> Result<(), CorruptRun> {
        if self.head.is_some() {
            return Ok(());
        }
        if let Some(error) = self.failure {
            return Err(error);
        }
        if self
            .loaded
            .as_ref()
            .is_none_or(|b| self.workspace.position.offset() == b.layout.count)
        {
            self.next_nonempty_block()?;
        }
        let Some(block) = &self.loaded else {
            return Ok(());
        };
        let workspace = &mut *self.workspace;
        let view = block.view(&workspace.scratch);
        let Some(head) = workspace
            .position
            .next_head(view)
            .map_err(|error| block.frame.block_error(error))?
        else {
            return Ok(());
        };
        let key = workspace.position.key();
        if !block.check_end
            || (workspace.admits(key) && self.view.slice.is_none_or(|range| key <= range.max))
        {
            self.head = Some(head);
        } else {
            self.finish();
        }
        Ok(())
    }

    /// Consumes the head and decodes the record after it.
    pub(in crate::run) fn advance_head(&mut self) -> Result<(), CorruptRun> {
        self.head = None;
        self.fill_head()
    }

    /// Returns the head's key, if a head is held.
    pub(in crate::run) fn head_key(&self) -> Option<&[u8]> {
        self.head.map(|_| self.workspace.position.key())
    }

    /// Whether the head, if one is held, is a tombstone.
    pub(in crate::run) fn head_is_tombstone(&self) -> bool {
        self.head.is_some_and(|head| head.tombstone)
    }

    /// Sets whether the next block is expected to give up a value.
    pub(in crate::run) fn expect_values(&mut self, expected: bool) {
        self.expects_values = expected;
    }

    /// Load the winning value. A hidden head never needs its byte planes
    /// gathered or its shared suffix copied, even in a fully decoded block.
    /// Must precede [`head_record`](Self::head_record).
    pub(in crate::run) fn load_value(&mut self) -> Result<(), CorruptRun> {
        self.load_for(|_, _, _| false).map(|_| ())
    }

    /// Returns whether the builder can take the encoded value directly.
    pub(in crate::run) fn load_for(
        &mut self,
        copy: impl FnOnce(&SharedDictionary, &[u8], &mut Vec<u8>) -> bool,
    ) -> Result<bool, CorruptRun> {
        self.expanded = false;
        if self.head.is_none_or(|head| head.tombstone) {
            return Ok(false);
        }
        self.expects_values = true;
        let block = self.loaded.as_mut().expect("a head has a loaded block");
        let workspace = &mut *self.workspace;
        if block.keys_only {
            if let Err(error) = workspace.load_values(&block.frame) {
                self.failure = Some(error);
                return Err(error);
            }
            block.keys_only = false;
        }
        if block.layout.needs_gather() {
            workspace
                .position
                .fetch_value(block.view(&workspace.scratch))
                .map_err(|error| block.frame.block_error(error))?;
        }
        if let Some(d) = self.view.dictionary
            && let Some(words) = &d.words
        {
            let values = block.raw_values.unwrap_or_else(|| {
                block
                    .layout
                    .values(loaded_bytes(&workspace.scratch, &block.frame))
            });
            let v = workspace.position.value_bytes(values);
            if copy(d, v, &mut workspace.expanded) {
                self.expanded = !workspace.expanded.is_empty();
                return Ok(true);
            }
            words.unpack(workspace.position.key(), v, &mut workspace.expanded);
            self.expanded = true;
        }
        Ok(false)
    }

    /// Returns the run's first key if nothing has been decoded since the
    /// cursor stood before its first record, so that decoding can wait until
    /// the merge reaches that key.
    pub(in crate::run) fn deferred_key(&self) -> Option<&'a [u8]> {
        // Loading any block advances `next_block`, so zero means none has been.
        (self.next_block == 0).then_some(self.view.slice.map_or(self.view.min_key, |r| r.min))
    }

    /// The held record must occupy the entire physical block. A seek
    /// into the last record of a larger block does not suffice.
    pub(in crate::run) fn oversized_singleton(&self, cap: usize) -> Option<(Frame<'a>, usize)> {
        let frame = self.loaded?.frame;
        if frame.decoded_len <= cap || !self.view.copies_forward() {
            return None;
        }
        let (1, payload) = self.view.settled_block(self.next_block - 1)? else {
            return None;
        };
        Some((frame, payload))
    }

    /// Returns the held head, if any, once its value is
    /// [loaded](Self::load_value).
    pub(in crate::run) fn head_record(&self) -> Option<Record<'_>> {
        self.head.map(|head| self.record_of(head))
    }

    /// Rebuilds a head as a record. A head belongs to the loaded block.
    fn record_of(&self, head: Head) -> Record<'_> {
        let block = self
            .loaded
            .as_ref()
            .expect("a head is decoded from the loaded block");
        let workspace = &*self.workspace;
        let value = if head.tombstone {
            Value::Tombstone
        } else if self.expanded {
            Value::Bytes(&workspace.expanded)
        } else {
            assert!(!block.keys_only, "a value is loaded before it is read");
            let values = block.raw_values.unwrap_or_else(|| {
                block
                    .layout
                    .values(loaded_bytes(&workspace.scratch, &block.frame))
            });
            Value::Bytes(workspace.position.value_bytes(values))
        };
        Record {
            key: workspace.position.key(),
            value,
        }
    }

    /// Leave a block with an unread row in place, or none at end of run.
    fn next_nonempty_block(&mut self) -> Result<(), CorruptRun> {
        if self.next_block == 0
            && let Some(range) = self.view.slice.filter(|r| r.min > self.view.min_key)
        {
            self.position_at(range.min)?;
        }
        loop {
            if let Some(block) = &self.loaded {
                if self.workspace.position.offset() < block.layout.count {
                    return Ok(());
                }
                if block.check_end {
                    self.finish();
                    return Ok(());
                }
                self.loaded = None;
                self.workspace.position.reset();
            }
            if self.next_block >= self.view.table.len() {
                return Ok(());
            }
            self.load_block(self.next_block)?;
        }
    }

    /// Decodes block `index`, or its keys alone for a filtered run unless a
    /// value is expected of it, and makes it the one being walked. The
    /// previous block is forgotten first, because decoding overwrites it.
    pub(super) fn load_block(&mut self, index: usize) -> Result<(), CorruptRun> {
        self.loaded = None;
        let frame = self.view.frame(index)?;
        #[cfg(feature = "diagnostics")]
        observer::record(
            self.view.storage_id,
            index,
            frame.decoded_len,
            frame.codec != Codec::None,
        );
        let check_end = self.workspace.ends_in(self.view, index)?;
        let raw_values = frame.layout.raw_values(frame.stored);
        let keys_only = raw_values.is_none()
            && frame.layout.is_split()
            && !self.expects_values
            && self.view.filtered;
        let view = self
            .workspace
            .open(&frame, keys_only || raw_values.is_some())?;
        let block = LoadedBlock {
            frame,
            layout: view.layout(),
            check_end,
            keys_only,
            raw_values,
        };
        self.expects_values = false;
        self.next_block = index + 1;
        self.loaded = Some(block);
        Ok(())
    }
}

impl<'a> RunView<'a> {
    /// Returns a cursor positioned before the first record.
    pub fn cursor<'r>(self, workspace: &'r mut ReadWorkspace) -> RunCursor<'r>
    where
        'a: 'r,
    {
        workspace.position.reset();
        workspace.clear_bounds();
        RunCursor {
            view: self,
            workspace,
            next_block: 0,
            loaded: None,
            failure: None,
            head: None,
            expects_values: true,
            expanded: false,
        }
    }
}
