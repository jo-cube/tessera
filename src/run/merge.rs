//! Key merging with one decoded block per disjoint run group.
//! A heap orders active heads and range bounds delay unopened inputs; equal
//! keys retain input order, for the reader to take the first.

use std::ops::Range;

use crate::block::Record;

use super::CorruptRun;
use super::filter::PrefixProbe;
use super::group::{GroupCursor, RunList};
use super::reader::{ReadWorkspace, RunCursor};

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
    #[cfg(any(test, feature = "diagnostics"))]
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
/// Records are yielded in key order, including tombstones. Ties are
/// ordered by input position, earliest first. A fold supplies inputs newest
/// first and takes the first record of a key.
///
/// This is a lending cursor like [`RunCursor`](super::reader::RunCursor).
/// Each input holds its head, the next record it would yield, decoded in its
/// own workspace, and the merge compares heads in place. Its state is one
/// cursor and at most one decoded block per input. A winning value is
/// borrowed from its block or assembled in reusable cursor scratch.
/// A seek makes no allocations on a warm workspace.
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
}

impl<'a> MergeCursor<'a> {
    /// Creates a cursor over groups of runs, each a range of positions in
    /// `runs` read as one input with one decoding buffer.
    ///
    /// Each group's runs must have strictly disjoint key ranges, in key order,
    /// and no group may be empty. The order of the groups breaks ties.
    /// Nothing is decoded until the cursor is read or positioned.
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
        }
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

    /// A matching output dictionary can copy a winner without rendering it.
    pub(crate) fn for_fold(
        &mut self,
        target: &mut super::RunBuilder<'_>,
    ) -> Result<(Record<'_>, bool), CorruptRun> {
        let copy = self
            .current_run()
            .dictionary()
            .is_some_and(|d| target.accepts_words(d));
        let cursor = &mut self.cursors[self.heap[0]];
        cursor.load_for(copy)?;
        Ok((cursor.head_record().expect("positioned winner"), copy))
    }

    /// The key of that record and whether it is a
    /// tombstone, without its value.
    pub(crate) fn current_key(&self) -> Option<(&[u8], bool)> {
        let cursor = &self.cursors[*self.heap.first()?];
        let key = cursor.head_key()?;
        Some((key, cursor.head_is_tombstone()))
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

    /// Makes the heap's first entry the record to return.
    fn step(&mut self) -> Result<(), CorruptRun> {
        if !self.positioned {
            self.positioned = true;
            self.build_heap()?;
        } else if self.yielded {
            self.yielded = false;
            self.advance_at(0)?;
        }
        self.admit_pending()?;
        self.yielded = !self.heap.is_empty();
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
                let key = self.cursors[root].head_key();
                first > key
            });
            if waits {
                break;
            }
            self.pending.pop();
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

/// Key order, then input position, so identical keys have one order.
fn precedes(cursors: &[GroupCursor<'_>], a: usize, b: usize) -> bool {
    let a_key = cursors[a].head_key().expect("heap entries hold a head");
    let b_key = cursors[b].head_key().expect("heap entries hold a head");
    a_key.cmp(b_key).then(a.cmp(&b)).is_lt()
}
