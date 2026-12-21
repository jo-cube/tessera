//! Internal-key merging with one decoded block per disjoint run group.
//! A heap orders active heads and range bounds delay unopened inputs; equal
//! internal keys retain input order for the logical reader to reconcile.

use std::ops::Range;

use crate::block::{Record, cmp_internal};

use super::filter::PrefixProbe;
use super::group::{GroupCursor, RunList};
use super::logical::conflict;
use super::reader::{ReadWorkspace, RunCursor, RunView};
use super::{CorruptRun, ReadError};

/// Reusable storage for merging runs: a decoding buffer per input and the
/// merge order. It retains the largest fan-in it has served. A group of
/// key-disjoint runs is one input.
#[derive(Debug, Default)]
pub struct MergeWorkspace {
    runs: Vec<ReadWorkspace>,
    heap: Vec<usize>,
    pending: Vec<usize>,
}

impl MergeWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.runs.capacity() * size_of::<ReadWorkspace>()
            + self
                .runs
                .iter()
                .map(ReadWorkspace::retained_bytes)
                .sum::<usize>()
            + (self.heap.capacity() + self.pending.capacity()) * size_of::<usize>()
    }

    /// Creates an empty workspace, which allocates nothing until first used.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the decoded-block bytes retained across all inputs.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn capacity(&self) -> usize {
        self.runs.iter().map(ReadWorkspace::capacity).sum()
    }

    /// Returns how many of those blocks had their values decoded too.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn values_loaded(&self) -> u64 {
        self.runs.iter().map(ReadWorkspace::values_loaded).sum()
    }

    /// Returns how many blocks reads through this workspace have loaded.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn blocks_loaded(&self) -> u64 {
        self.runs.iter().map(ReadWorkspace::blocks_loaded).sum()
    }

    /// Raw bytes in blocks loaded through this workspace.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn decoded_bytes(&self) -> u64 {
        self.runs.iter().map(ReadWorkspace::decoded_bytes).sum()
    }

    /// Bytes verified by CRC-32 across compressed blocks loaded through this workspace.
    #[cfg(feature = "diagnostics")]
    pub fn crc_bytes(&self) -> u64 {
        self.runs.iter().map(ReadWorkspace::crc_bytes).sum()
    }

    /// Returns the bytes held by decompression contexts, which Zstandard
    /// allocates outside the Rust heap.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn context_bytes(&self) -> usize {
        self.runs.iter().map(ReadWorkspace::context_bytes).sum()
    }

    /// Returns one read workspace per input, creating any that are missing.
    pub(super) fn reads(&mut self, inputs: usize) -> &mut [ReadWorkspace] {
        if self.runs.len() < inputs {
            self.runs.resize_with(inputs, ReadWorkspace::default);
        }
        &mut self.runs[..inputs]
    }

    /// Releases decoding buffers larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        for run in &mut self.runs {
            run.trim(bytes);
        }
    }
}

/// Empty between scans. Like the reader's table cursors, these keep
/// their allocation but never retain references into an old view.
#[derive(Default)]
pub(crate) struct Groups(Vec<GroupCursor<'static>>);

impl Groups {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.0.capacity() * size_of::<GroupCursor<'static>>()
    }
}

/// An ordered stream over several runs, which may overlap and may use
/// different codecs and block sizes.
///
/// Records are yielded in internal order: user key ascending, then sequence
/// number descending. Every physical record is yielded, including all versions
/// and tombstones; a merge applies no visibility rule.
///
/// Identical internal keys in different inputs are all yielded, ordered by
/// input position, earliest first. A run cannot hold duplicates, but nothing
/// prevents two runs from holding the same key and sequence number, even with
/// different values. A merge does not compare values or report conflicts. A
/// user key and sequence number must name one logical record; a caller that
/// needs one record per user key should read through a
/// [`LogicalCursor`](super::LogicalCursor), which collapses identical copies
/// and rejects conflicting ones. A caller writing a merged stream to a new run must
/// resolve duplicates first, because a run rejects them.
///
/// This is a lending cursor like [`RunCursor`](super::reader::RunCursor).
/// Each input holds its head, the next record it would yield, decoded in its
/// own workspace, and the merge compares heads in place. Its state is one
/// cursor and at most one decoded block per input, and values are never
/// copied. Records need no allocation; creating a cursor makes one, and
/// [`seek`](Self::seek) makes none on a warm workspace.
#[derive(Debug)]
pub struct MergeCursor<'a> {
    cursors: Vec<GroupCursor<'a>>,
    /// A binary min-heap of input positions holding a head. Heads live in the
    /// cursors, so the heap holds no keys of its own.
    heap: &'a mut Vec<usize>,
    /// Inputs not decoded yet, largest first key first. Each joins the heap
    /// when the merge reaches its first key.
    pending: &'a mut Vec<usize>,
    positioned: bool,
    /// Whether the heap's first entry has been yielded and not yet advanced.
    yielded: bool,
    failure: Option<CorruptRun>,
    /// Inputs whose blocks may be passed over whole; see
    /// [`next_step`](Self::next_step).
    copies: Vec<bool>,
    /// An input of `copies` standing before an undecoded block, out of the
    /// heap until the caller takes or keeps that block.
    boundary: Option<Boundary>,
}

#[derive(Clone, Copy, Debug)]
struct Boundary {
    input: usize,
    /// The block cannot begin with an older version of a key already
    /// merged: the input's previous record has sequence 0, or the block is
    /// the input's first and the merge has passed no key at or above it.
    fresh: bool,
}

/// Where [`MergeCursor::next_step`] stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
    /// The next record, read with [`MergeCursor::current`].
    Record,
    /// Input `input` stands before its undecoded block `block`. With
    /// `clear`, every other input's next key sorts above the block's last
    /// key, and the block cannot begin with a key already merged, so its
    /// records come next in the merged stream and no other input holds any
    /// of their keys.
    Block {
        input: usize,
        block: usize,
        clear: bool,
    },
}

impl<'a> MergeCursor<'a> {
    /// Creates a cursor before the first record of the merged stream.
    ///
    /// The order of `runs` decides only how identical internal keys are
    /// ordered. Nothing is decoded until the cursor is read or positioned.
    pub fn new<I>(runs: I, workspace: &'a mut MergeWorkspace) -> Self
    where
        I: IntoIterator<Item = RunView<'a>>,
        I::IntoIter: ExactSizeIterator,
    {
        let runs = runs.into_iter();
        workspace.reads(runs.len());
        let MergeWorkspace {
            runs: workspaces,
            heap,
            pending,
        } = workspace;
        let cursors = runs
            .zip(workspaces.iter_mut())
            .enumerate()
            .map(|(input, (run, workspace))| GroupCursor::one(run.cursor(workspace), input))
            .collect();
        Self::from_cursors(cursors, heap, pending)
    }

    /// Creates a cursor over groups of runs, each a range of positions in
    /// `runs` read as one input with one decoding buffer.
    ///
    /// Each group's runs must have strictly disjoint key ranges, in key order,
    /// and no group may be empty. Callers checking for conflicting copies
    /// use ascending ranges to report the lower run position first.
    /// Catalogs instead supply newest groups first to break ties.
    pub(crate) fn grouped<I>(
        runs: &'a dyn RunList,
        groups: I,
        workspace: &'a mut MergeWorkspace,
    ) -> Self
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: ExactSizeIterator,
    {
        Self::reuse(runs, groups, workspace, &mut Groups::default())
    }

    pub(crate) fn reuse<I>(
        runs: &'a dyn RunList,
        groups: I,
        workspace: &'a mut MergeWorkspace,
        spare: &mut Groups,
    ) -> Self
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: ExactSizeIterator,
    {
        let groups = groups.into_iter();
        workspace.reads(groups.len());
        let MergeWorkspace {
            runs: workspaces,
            heap,
            pending,
        } = workspace;
        let mut cursors: Vec<GroupCursor<'a>> = std::mem::take(&mut spare.0);
        cursors.extend(
            groups
                .zip(workspaces.iter_mut())
                .map(|(members, workspace)| GroupCursor::many(runs, members, workspace)),
        );
        Self::from_cursors(cursors, heap, pending)
    }

    pub(crate) fn recycle(&mut self, spare: &mut Groups) {
        self.cursors.clear();
        spare.0 = std::mem::take(&mut self.cursors)
            .into_iter()
            .map(|_| unreachable!("group cursors were cleared"))
            .collect();
    }

    fn from_cursors(
        cursors: Vec<GroupCursor<'a>>,
        heap: &'a mut Vec<usize>,
        pending: &'a mut Vec<usize>,
    ) -> Self {
        Self {
            cursors,
            heap,
            pending,
            positioned: false,
            yielded: false,
            failure: None,
            copies: Vec::new(),
            boundary: None,
        }
    }

    /// Lets [`next_step`](Self::next_step) stop before each block of the
    /// inputs `copies` marks, which must each be one run.
    pub(super) fn copy_blocks(&mut self, copies: Vec<bool>) {
        self.copies = copies;
    }

    /// Advances like [`next_record`](Self::next_record), except before
    /// decoding a block of an input marked by
    /// [`copy_blocks`](Self::copy_blocks): there it reports the block, and the
    /// caller must [`take_block`](Self::take_block) or
    /// [`keep_block`](Self::keep_block) before stepping again.
    pub(super) fn next_step(&mut self) -> Result<Option<Step>, CorruptRun> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        if self.boundary.is_none()
            && let Err(error) = self.step()
        {
            self.failure = Some(error);
            return Err(error);
        }
        let Some(boundary) = self.boundary else {
            return Ok(self.heap.first().map(|_| Step::Record));
        };
        let clear = self.clear(boundary).inspect_err(|&error| {
            self.failure = Some(error);
        })?;
        Ok(Some(Step::Block {
            input: boundary.input,
            block: self.boundary_cursor(boundary).next_block(),
            clear,
        }))
    }

    fn boundary_cursor(&self, boundary: Boundary) -> &RunCursor<'a> {
        self.cursors[boundary.input]
            .single_ref()
            .expect("copied inputs are single runs")
    }

    /// Whether no other input's next key is at or below the last key of the
    /// boundary's block.
    fn clear(&self, boundary: Boundary) -> Result<bool, CorruptRun> {
        if !boundary.fresh {
            return Ok(false);
        }
        let cursor = self.boundary_cursor(boundary);
        let last = cursor.view().last_key(cursor.next_block())?;
        let above = |key: Option<&[u8]>| key.is_none_or(|key| last.cmp(key).is_lt());
        let head = self
            .heap
            .first()
            .and_then(|&root| self.cursors[root].head_key())
            .map(|(key, _)| key);
        let pending = self
            .pending
            .last()
            .and_then(|&input| self.cursors[input].deferred_key());
        Ok(above(head) && above(pending))
    }

    /// Recovers the exact maximum using the boundary cursor's existing
    /// workspace, passing every key of the block to `keys` if given.
    pub(super) fn block_max(
        &mut self,
        out: &mut Vec<u8>,
        keys: Option<super::reader::KeyVisitor<'_>>,
    ) -> Result<(), CorruptRun> {
        let b = self.boundary.expect("standing before a block");
        self.cursors[b.input]
            .single()
            .expect("one run")
            .block_max(out, keys)
    }

    /// Passes over the reported block undecoded. The caller takes only a
    /// block whose records all have sequence 0.
    pub(super) fn take_block(&mut self) {
        let boundary = self.boundary.expect("standing before a block");
        let cursor = self.cursors[boundary.input]
            .single()
            .expect("copied inputs are single runs");
        cursor.skip_block();
        self.boundary = (cursor.next_block() < cursor.view().block_count()).then_some(Boundary {
            input: boundary.input,
            fresh: true,
        });
    }

    /// Decodes the reported block, returning its input to the merge.
    pub(super) fn keep_block(&mut self) -> Result<(), CorruptRun> {
        let Some(boundary) = self.boundary.take() else {
            return Ok(());
        };
        let input = boundary.input;
        if let Err(error) = self.cursors[input].fill_head() {
            self.failure = Some(error);
            return Err(error);
        }
        if self.cursors[input].head_key().is_some() {
            let at = self.heap.len();
            self.heap.push(input);
            sift_up(self.heap, &self.cursors, at);
        }
        Ok(())
    }

    /// Moves every input before its first record at or above `target` and
    /// iterates without a bound.
    ///
    /// An input whose keys are all below `target` is skipped without decoding.
    /// An input whose keys are all at or above `target` waits, undecoded, until
    /// the merge reaches its first key. Any other input decodes one block. If
    /// this fails, [`next_record`](Self::next_record) reports the same error
    /// until a later seek succeeds.
    pub fn seek(&mut self, target: &[u8]) -> Result<(), CorruptRun> {
        self.reposition(|cursor| cursor.seek(target))
    }

    /// Moves to the first record whose user key starts with `prefix` and
    /// iterates only while keys do, with the behavior of
    /// [`RunCursor::seek_prefix`](super::reader::RunCursor::seek_prefix)
    /// applied to every input. `prefix_probe`, if known, is the tagged prefix
    /// hash every key with the prefix shares: a group whose run there rules it
    /// out by its prefix filter decodes nothing.
    pub fn seek_prefix(
        &mut self,
        prefix: &[u8],
        prefix_probe: Option<&PrefixProbe>,
    ) -> Result<(), CorruptRun> {
        self.reposition(|cursor| cursor.seek_prefix(prefix, prefix_probe))
    }

    /// Moves every input before its first record at or above `target` and
    /// iterates only while keys are within `end`, with the behavior of
    /// [`RunCursor::seek_range`](super::reader::RunCursor::seek_range)
    /// applied to every input, and `prefix_probe` as for
    /// [`seek_prefix`](Self::seek_prefix), for every key in bounds.
    pub fn seek_range(
        &mut self,
        target: &[u8],
        end: std::ops::Bound<&[u8]>,
        prefix_probe: Option<&PrefixProbe>,
    ) -> Result<(), CorruptRun> {
        self.reposition(|cursor| cursor.seek_range(target, end, prefix_probe))
    }

    fn reposition(
        &mut self,
        mut seek: impl FnMut(&mut GroupCursor<'a>) -> Result<(), CorruptRun>,
    ) -> Result<(), CorruptRun> {
        self.failure = None;
        self.yielded = false;
        self.positioned = true;
        self.boundary = None;
        // One input gives every record, so its values are wanted. Of several,
        // most are opened only to learn their next key.
        let sole = self.cursors.len() == 1;
        let result = self
            .cursors
            .iter_mut()
            .try_for_each(|cursor| {
                cursor.expect_values(sole);
                seek(cursor)
            })
            .and_then(|()| self.build_heap());
        if let Err(error) = result {
            self.failure = Some(error);
        }
        result
    }

    /// Advances to the next record of the merged stream, or returns `None`
    /// when no input has one left. After `None`, it keeps returning `None`
    /// until a seek.
    #[cfg(test)]
    pub fn next_record(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        self.advance()?;
        self.current()
    }

    /// Advances to the next record of the merged stream and returns whether
    /// there is one, without decoding its value for that. A failure in any
    /// input is returned here and repeated until a later seek succeeds,
    /// because the merge cannot order what it cannot read.
    pub(crate) fn advance(&mut self) -> Result<bool, CorruptRun> {
        if let Some(error) = self.failure {
            return Err(error);
        }
        if let Err(error) = self.step() {
            self.failure = Some(error);
            return Err(error);
        }
        Ok(!self.heap.is_empty())
    }

    /// Returns the record the last step stopped on, decoding its value if
    /// only the keys of its block have been decoded.
    pub(crate) fn current(&mut self) -> Result<Option<Record<'_>>, CorruptRun> {
        let Some(&input) = self.heap.first() else {
            return Ok(None);
        };
        self.load_value(input)?;
        Ok(self.cursors[input].head_record())
    }

    /// The user key and sequence number of that record and whether it is a
    /// tombstone, without its value.
    pub(crate) fn current_key(&self) -> Option<(&[u8], u64, bool)> {
        let cursor = &self.cursors[*self.heap.first()?];
        let (key, seq) = cursor.head_key()?;
        Some((key, seq, cursor.head_is_tombstone()))
    }

    fn load_value(&mut self, input: usize) -> Result<(), CorruptRun> {
        self.cursors[input].load_value().inspect_err(|&error| {
            self.failure = Some(error);
        })
    }

    pub(super) fn current_run(&self) -> &RunCursor<'a> {
        self.cursors[self.heap[0]].current_run()
    }

    /// The input position holding the current record.
    pub(crate) fn current_input(&self) -> Option<usize> {
        Some(self.cursors[*self.heap.first()?].position())
    }

    /// Finds another copy of the current record: the same user key and
    /// sequence number, held by another input. Returns its heap position.
    ///
    /// Every entry equal to the root has only equal entries above it, so if
    /// any copy exists, one of the root's children is a copy. Sequence numbers
    /// are compared first, so distinct records cost no key comparison unless
    /// their sequence numbers happen to match.
    pub(super) fn next_copy(&self) -> Option<usize> {
        let (key, seq) = self.cursors[*self.heap.first()?].head_key()?;
        (1..self.heap.len().min(3)).find(|&at| {
            let copy = self.cursors[self.heap[at]].head_key();
            copy.is_some_and(|(copy_key, copy_seq)| copy_seq == seq && copy_key == key)
        })
    }

    /// Returns the current record and the copy at heap position `at`, each
    /// with the position of the run holding it.
    pub(super) fn copies(
        &mut self,
        at: usize,
    ) -> Result<Option<[(usize, Record<'_>); 2]>, CorruptRun> {
        let inputs = [self.heap[0], self.heap[at]];
        for input in inputs {
            self.load_value(input)?;
        }
        let [first, other] = inputs.map(|input| &self.cursors[input]);
        Ok(first
            .head_record()
            .zip(other.head_record())
            .map(|(record, copy)| [(first.position(), record), (other.position(), copy)]))
    }

    /// Removes the copy at heap position `at` from the stream.
    pub(super) fn drop_copy(&mut self, at: usize) -> Result<(), CorruptRun> {
        self.advance_at(at)
    }

    /// Removes identical copies of the current internal key, rejecting any
    /// disagreement, and returns the number removed.
    pub(crate) fn collapse_copies(&mut self) -> Result<usize, ReadError> {
        self.collapse_copies_with(|_, _| {})
    }

    /// Also counts work from each identical copy before advancing it.
    pub(super) fn collapse_copies_with(
        &mut self,
        mut consumed: impl FnMut(usize, Record<'_>),
    ) -> Result<usize, ReadError> {
        let mut count = 0;
        while let Some(at) = self.next_copy() {
            if let Some([(first, record), (other, copy)]) = self.copies(at)? {
                if record.value != copy.value {
                    return Err(conflict(record.key, record.seq, first, other));
                }
                consumed(other, copy);
            }
            self.drop_copy(at)?;
            count += 1;
        }
        Ok(count)
    }

    /// Makes the heap's first entry the record to return.
    fn step(&mut self) -> Result<(), CorruptRun> {
        if !self.positioned {
            self.positioned = true;
            self.build_heap()?;
        } else if self.yielded {
            self.yielded = false;
            self.advance_at(0)?;
        }
        if self.boundary.is_none() {
            self.admit_pending()?;
        }
        self.yielded = self.boundary.is_none() && !self.heap.is_empty();
        Ok(())
    }

    fn build_heap(&mut self) -> Result<(), CorruptRun> {
        self.heap.clear();
        self.pending.clear();
        for (input, cursor) in self.cursors.iter_mut().enumerate() {
            if cursor.deferred_key().is_some() {
                self.pending.push(input);
                continue;
            }
            cursor.fill_head()?;
            if cursor.head_key().is_some() {
                self.heap.push(input);
            }
        }
        for at in (0..self.heap.len() / 2).rev() {
            sift_down(self.heap, &self.cursors, at);
        }
        let cursors = &self.cursors;
        self.pending
            .sort_unstable_by(|&a, &b| cursors[b].deferred_key().cmp(&cursors[a].deferred_key()));
        Ok(())
    }

    /// Decodes every waiting input whose first key could sort before or tie
    /// with the current first record. A tie matters: the waiting input may hold
    /// a newer version of that key.
    fn admit_pending(&mut self) -> Result<(), CorruptRun> {
        while let Some(&input) = self.pending.last() {
            let first = self.cursors[input].deferred_key();
            let root = self.heap.first();
            let waits = root.is_some_and(|&root| {
                let key = self.cursors[root].head_key().map(|(key, _)| key);
                first > key
            });
            if waits {
                break;
            }
            self.pending.pop();
            if self.copies.get(input) == Some(&true) {
                // The merge has passed no key at or above this input's first.
                self.boundary = Some(Boundary { input, fresh: true });
                return Ok(());
            }
            self.cursors[input].fill_head()?;
            if self.cursors[input].head_key().is_some() {
                let at = self.heap.len();
                self.heap.push(input);
                sift_up(self.heap, &self.cursors, at);
            }
        }
        Ok(())
    }

    /// Advances the input at heap position `at`, which must be the root or a
    /// child of it, so an entry moved here never needs to rise.
    fn advance_at(&mut self, at: usize) -> Result<(), CorruptRun> {
        let input = self.heap[at];
        if at == 0
            && self.copies.get(input) == Some(&true)
            && let Some(cursor) = self.cursors[input].single()
            && cursor.head_ends_block()
        {
            let fresh = cursor.head_key().is_some_and(|(_, seq)| seq == 0);
            cursor.consume_head();
            self.heap.swap_remove(0);
            sift_down(self.heap, &self.cursors, 0);
            self.boundary = Some(Boundary { input, fresh });
            return Ok(());
        }
        self.cursors[input].advance_head()?;
        if self.cursors[input].head_key().is_none() {
            self.heap.swap_remove(at);
        }
        sift_down(self.heap, &self.cursors, at);
        Ok(())
    }
}

/// Restores the heap above `at`. Every entry must hold a head.
fn sift_up(heap: &mut [usize], cursors: &[GroupCursor<'_>], mut at: usize) {
    while at > 0 {
        let parent = (at - 1) / 2;
        if !precedes(cursors, heap[at], heap[parent]) {
            return;
        }
        heap.swap(at, parent);
        at = parent;
    }
}

/// Restores the heap below `at`. Every entry must hold a head.
fn sift_down(heap: &mut [usize], cursors: &[GroupCursor<'_>], mut at: usize) {
    loop {
        let mut first = at;
        for child in [2 * at + 1, 2 * at + 2] {
            if child < heap.len() && precedes(cursors, heap[child], heap[first]) {
                first = child;
            }
        }
        if first == at {
            return;
        }
        heap.swap(at, first);
        at = first;
    }
}

/// Internal order, then input position, so identical keys have one order.
fn precedes(cursors: &[GroupCursor<'_>], a: usize, b: usize) -> bool {
    let (a_key, a_seq) = cursors[a].head_key().expect("heap entries hold a head");
    let (b_key, b_seq) = cursors[b].head_key().expect("heap entries hold a head");
    cmp_internal(a_key, a_seq, b_key, b_seq)
        .then(a.cmp(&b))
        .is_lt()
}
