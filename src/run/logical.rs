//! Latest-value resolution over immutable runs. Sequence bounds and filters
//! prune only inputs that cannot decide a key; equal deciding sequences are
//! checked for conflicting copies so input order cannot choose a value.

use std::collections::BinaryHeap;
use std::fmt;
use std::ops::Range;

use crate::block::Value;

use super::CorruptRun;
use super::cache::BlockCache;
use super::filter::PrefixProbe;
use super::group::RunList;
use super::merge::{MergeCursor, MergeWorkspace};
use super::reader::{Found, LookupWorkspace, Run, RunView};

/// A fixed collection of immutable runs, read as the latest state of each key.
///
/// The newest version of a user key, by sequence number, decides its state: a
/// value makes the key live and a tombstone hides it, whichever run holds the
/// older versions and whatever order the runs are given in. Nothing can change
/// under a reader, because the runs are immutable and borrowed for its life.
///
/// A user key and nonzero sequence number name one logical update. Sequence
/// zero denotes settled data with no competing older version. Runs may hold
/// identical copies of a record, which count once. Copies that differ in value
/// or in kind have no correct winner, so the read returns
/// [`ReadError::ConflictingCopies`] rather than letting run order choose. A
/// tombstone and an empty value differ. Only the newest version of a key is
/// checked, because no older copy can affect a result.
#[derive(Clone, Copy, Debug)]
#[cfg(test)]
pub struct RunSet<'a> {
    runs: &'a [RunView<'a>],
}

/// Reusable storage for logical reads: a [`MergeWorkspace`] for scans, which
/// keeps a buffer per run, storage for point lookups, which keeps two
/// whatever the number of runs, and one key.
#[derive(Debug, Default)]
pub struct LogicalWorkspace {
    pub(crate) merge: MergeWorkspace,
    lookup: LookupWorkspace,
    pub(crate) key: Vec<u8>,
    #[cfg(feature = "diagnostics")]
    filter_probes: u64,
    #[cfg(feature = "diagnostics")]
    filter_false_positives: u64,
}

/// The latest live value of a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveValue<'a> {
    /// The deciding version's sequence, or 0 when bottom-level compaction
    /// erased it from settled data. This is not a stable update identifier.
    pub seq: u64,
    /// The value, borrowed from a decoded block or the run itself.
    pub value: &'a [u8],
}

/// A live key and its latest value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveRecord<'a> {
    /// The user key.
    pub key: &'a [u8],
    /// The deciding version's sequence, or 0 when bottom-level compaction
    /// erased it from settled data. This is not a stable update identifier.
    pub seq: u64,
    /// The value, borrowed from a decoded block or the run itself.
    pub value: &'a [u8],
}

/// Why a logical read could not produce a correct result.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum ReadError {
    /// An input run is damaged.
    Corrupt(CorruptRun),
    /// Two runs disagree about one logical update.
    ConflictingCopies(ConflictingCopies),
}

/// Two copies of one internal key that differ in value or kind.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) struct ConflictingCopies {
    /// The user key.
    pub key: Vec<u8>,
    /// The sequence number both copies carry.
    pub seq: u64,
    /// Positions of two disagreeing runs in the run set, lower first.
    pub inputs: (usize, usize),
}

impl From<CorruptRun> for ReadError {
    fn from(error: CorruptRun) -> Self {
        Self::Corrupt(error)
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(error) => error.fmt(f),
            Self::ConflictingCopies(conflict) => write!(
                f,
                "runs {} and {} hold different records for sequence {} of a key",
                conflict.inputs.0, conflict.inputs.1, conflict.seq
            ),
        }
    }
}

impl std::error::Error for ReadError {}

/// Lookup order can differ from directory rank; reports always name the
/// lower position first.
pub(super) fn conflict(key: &[u8], seq: u64, lower: usize, higher: usize) -> ReadError {
    ReadError::ConflictingCopies(ConflictingCopies {
        key: key.to_vec(),
        seq,
        inputs: (lower.min(higher), lower.max(higher)),
    })
}

impl LogicalWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.merge.retained_bytes() + self.lookup.retained_bytes() + self.key.capacity()
    }

    /// Creates an empty workspace, which allocates nothing until first used.
    #[cfg(test)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the decoded-block bytes retained across all inputs.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn capacity(&self) -> usize {
        self.merge.capacity() + self.lookup.capacity()
    }

    /// Returns the bytes held by decompression contexts, which Zstandard
    /// allocates outside the Rust heap.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn context_bytes(&self) -> usize {
        self.merge.context_bytes() + self.lookup.context_bytes()
    }

    /// Returns how many blocks reads through this workspace have loaded.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn blocks_loaded(&self) -> u64 {
        self.merge.blocks_loaded() + self.lookup.blocks_loaded()
    }

    /// Returns how many times they decoded a block's values.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn values_loaded(&self) -> u64 {
        self.merge.values_loaded() + self.lookup.values_loaded()
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn filter_probes(&self) -> u64 {
        self.filter_probes
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn filter_false_positives(&self) -> u64 {
        self.filter_false_positives
    }

    #[cfg(feature = "diagnostics")]
    pub(crate) fn crc_bytes(&self) -> u64 {
        self.merge.crc_bytes() + self.lookup.crc_bytes()
    }

    /// Raw bytes in blocks loaded through this workspace.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn decoded_bytes(&self) -> u64 {
        self.merge.decoded_bytes() + self.lookup.decoded_bytes()
    }

    /// Releases decoding buffers larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        self.merge.trim(bytes);
        self.lookup.trim(bytes);
    }
}

#[cfg(test)]
impl<'a> RunSet<'a> {
    /// Creates a set over `runs`. Their order does not affect any result.
    pub fn new(runs: &'a [RunView<'a>]) -> Self {
        Self { runs }
    }

    /// Returns the latest value of `key`, or `None` if it is absent or its
    /// newest version is a tombstone.
    ///
    /// Every run whose key range holds `key` decodes one block, because any
    /// of them may hold the newest version. A run outside that range decodes
    /// nothing, so damage in it cannot fail this lookup. Once the workspace has
    /// grown to the largest block read, this performs no heap allocation.
    pub fn get<'r>(
        self,
        key: &[u8],
        workspace: &'r mut LogicalWorkspace,
    ) -> Result<Option<LiveValue<'r>>, ReadError>
    where
        'a: 'r,
    {
        latest_in(self.runs.iter().copied(), key, workspace)
    }

    /// Returns a cursor before the first live key. Nothing is decoded until
    /// it is read or positioned. Creating one makes a single allocation, and a
    /// cursor can be repositioned without any.
    pub fn cursor<'r>(self, workspace: &'r mut LogicalWorkspace) -> LogicalCursor<'r>
    where
        'a: 'r,
    {
        LogicalCursor::over(self.runs.iter().copied(), workspace)
    }
}

/// Finds the latest value of `key` across `runs`, as [`RunSet::get`] does,
/// skipping a run only where its key range or filter proves the key absent,
/// or where its bound, the largest sequence number it holds, is below that
/// of a version already found. Neither check opens the run.
///
/// Such a run cannot change the result. Every version in it is older than
/// the one found, so it cannot be newest; and a copy of the newest version
/// shares its sequence number, so it can only be in a run whose bound is at
/// least that one, which is still read and checked for a conflict. This
/// holds for runs given in any order and with interleaved sequence ranges;
/// visiting them in descending order of their bounds makes it prune most.
/// A bound of `u64::MAX` never prunes.
///
/// A lookup checks the integrity only of the blocks it decodes, so damage in
/// a skipped run, like damage outside the key's range, cannot fail it. Every
/// record of a run is validated when the run is loaded, and compaction reads
/// every record of its inputs.
///
/// The workspace keeps two block buffers whatever the number of runs. The
/// newest version found so far stays in one, and the next run read decodes
/// into the other, so a copy with the same sequence number can be compared
/// with it. Once the workspace is warm this performs no heap allocation, and
/// the value returned borrows whichever buffer holds the winner.
#[cfg(test)]
pub(crate) fn latest_in<'a, 'r, I>(
    runs: I,
    key: &[u8],
    workspace: &'r mut LogicalWorkspace,
) -> Result<Option<LiveValue<'r>>, ReadError>
where
    I: IntoIterator<Item: LookupInput<'a>>,
    'a: 'r,
{
    latest_from(InOrder(runs.into_iter().enumerate()), key, workspace, None)
}

/// Finds the latest version over the runs `source` offers, each with its
/// position, which a conflict reports. The source is told the sequence number of the newest
/// version found so far, and may stop offering runs once none it has left can
/// hold a version at or above it; one that does can still be checked for a
/// conflicting copy. Blocks are shared through `cache`, if given.
pub(crate) fn latest_from<'a, 'r, S>(
    mut source: S,
    key: &[u8],
    workspace: &'r mut LogicalWorkspace,
    cache: Option<&BlockCache>,
) -> Result<Option<LiveValue<'r>>, ReadError>
where
    S: LookupSource<'a>,
    'a: 'r,
{
    let lookup = &mut workspace.lookup;
    lookup.candidates.clear();
    let mut newest = None;
    let mut hash = None;
    // Held until every run is read: a later run may supersede both copies.
    let mut disagreement = None;
    while let Some((input, run)) =
        source.next_run(key, newest.map(|(_, seq, _)| seq), &mut lookup.candidates)
    {
        if newest.is_some_and(|(_, seq, _)| run.max_seq() < seq) {
            continue;
        }
        #[cfg(feature = "diagnostics")]
        let probed = run.probes_filter(key);
        #[cfg(feature = "diagnostics")]
        if probed {
            workspace.filter_probes += 1;
        }
        if run.excludes(key, &mut hash) {
            continue;
        }
        // Decodes into the buffer the newest version is not in.
        let buffer = newest.map_or(0, |(_, _, found): (_, _, Found<'_>)| 1 - found.buffer);
        let Some((seq, found)) = lookup.get(run.view(), key, buffer, cache)? else {
            #[cfg(feature = "diagnostics")]
            if probed {
                workspace.filter_false_positives += 1;
            }
            continue;
        };
        match newest {
            Some((_, newest_seq, _)) if newest_seq > seq => {}
            Some((other, newest_seq, held)) if newest_seq == seq => {
                if lookup.value(held) != lookup.value(found) && disagreement.is_none() {
                    disagreement = Some((seq, other, input));
                }
            }
            _ => {
                newest = Some((input, seq, found));
                disagreement = None;
            }
        }
    }
    if let Some((seq, lower, higher)) = disagreement {
        return Err(conflict(key, seq, lower, higher));
    }
    let lookup: &'r LookupWorkspace = lookup;
    Ok(
        newest.and_then(|(_, seq, found)| match lookup.value(found) {
            Value::Bytes(value) => Some(LiveValue { seq, value }),
            Value::Tombstone => None,
        }),
    )
}

/// Reports whether any run `source` offers holds a version of `key` with
/// sequence number at least `floor` (including tombstones).
pub(crate) fn has_version_at<'a, S>(
    mut source: S,
    key: &[u8],
    floor: u64,
    workspace: &mut LogicalWorkspace,
) -> Result<bool, CorruptRun>
where
    S: LookupSource<'a>,
{
    let lookup = &mut workspace.lookup;
    lookup.candidates.clear();
    let mut hash = None;
    while let Some((_, run)) = source.next_run(key, Some(floor), &mut lookup.candidates) {
        if run.max_seq() < floor || run.excludes(key, &mut hash) {
            continue;
        }
        if let Some((seq, _)) = lookup.get(run.view(), key, 0, None)?
            && seq >= floor
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Reusable pending bounds and rank ranges. A zero-length range names a run;
/// a nonempty range names an index page. No entry owns or borrows a source.
pub(crate) type LookupQueue = BinaryHeap<(u64, usize, usize)>;

/// The runs a lookup reads, offered one at a time.
pub(crate) trait LookupSource<'a> {
    type Run: LookupInput<'a>;

    /// Returns the next run that may hold a version of `key`, with its
    /// position, or `None` when none is left. With `floor`, the sequence
    /// number of the newest version found, a source may end early once every
    /// run it has left holds only older versions; it must still offer a run
    /// that may hold a version with exactly that sequence number.
    fn next_run(
        &mut self,
        key: &[u8],
        floor: Option<u64>,
        queue: &mut LookupQueue,
    ) -> Option<(usize, Self::Run)>;
}

/// Every run, in the order given; positions count from 0.
#[cfg(test)]
struct InOrder<I>(I);

#[cfg(test)]
impl<'a, R, I> LookupSource<'a> for InOrder<I>
where
    R: LookupInput<'a>,
    I: Iterator<Item = (usize, R)>,
{
    type Run = R;

    fn next_run(&mut self, _: &[u8], _: Option<u64>, _: &mut LookupQueue) -> Option<(usize, R)> {
        self.0.next()
    }
}

/// A run as [`latest_from`] reads it: what rules it out without opening it,
/// and the view it reads otherwise.
pub(crate) trait LookupInput<'a>: Copy {
    /// The largest sequence number of any record, `u64::MAX` if unknown.
    fn max_seq(self) -> u64;

    /// Whether the run provably holds no version of `key`. `hash` caches the
    /// key's hash across runs.
    fn excludes(self, key: &[u8], hash: &mut Option<u64>) -> bool;

    fn view(self) -> RunView<'a>;

    #[cfg(feature = "diagnostics")]
    fn probes_filter(self, _key: &[u8]) -> bool {
        false
    }
}

/// A bare view has no filter and no sequence bound, so it is always read; a
/// key outside its range still decodes nothing.
#[cfg(test)]
impl<'a> LookupInput<'a> for RunView<'a> {
    fn max_seq(self) -> u64 {
        u64::MAX
    }

    fn excludes(self, _: &[u8], _: &mut Option<u64>) -> bool {
        false
    }

    fn view(self) -> RunView<'a> {
        self
    }
}

impl<'a, B: AsRef<[u8]>> LookupInput<'a> for &'a Run<B> {
    fn max_seq(self) -> u64 {
        Run::max_seq(self)
    }

    fn excludes(self, key: &[u8], hash: &mut Option<u64>) -> bool {
        Run::excludes(self, key, hash)
    }

    #[cfg(feature = "diagnostics")]
    fn probes_filter(self, key: &[u8]) -> bool {
        self.filter().is_some()
            && self
                .key_range()
                .is_some_and(|range| range.min <= key && key <= range.max)
    }

    fn view(self) -> RunView<'a> {
        Run::view(self)
    }
}

/// Iterates live keys in ascending order, each once with its latest value.
///
/// This is a filter over a [`MergeCursor`]. Each physical record costs one key
/// comparison against the key just decided, and values are neither decoded for
/// records passed over, nor compared unless two runs hold the same internal
/// key. One key is copied per
/// distinct user key, into a buffer in the workspace, because moving past a
/// record overwrites the buffer holding its key.
///
/// A failure is returned and repeated until a later seek succeeds.
#[derive(Debug)]
pub struct LogicalCursor<'a> {
    merge: MergeCursor<'a>,
    key: &'a mut Vec<u8>,
    has_key: bool,
    failure: Option<ReadError>,
}

impl<'r> LogicalCursor<'r> {
    /// Creates a cursor over `runs`, as [`RunSet::cursor`] does.
    #[cfg(test)]
    pub(crate) fn over<I>(runs: I, workspace: &'r mut LogicalWorkspace) -> Self
    where
        I: IntoIterator<Item = RunView<'r>>,
        I::IntoIter: ExactSizeIterator,
    {
        let LogicalWorkspace { merge, key, .. } = workspace;
        Self::merging(MergeCursor::new(runs, merge), key)
    }

    /// Creates a cursor over groups of key-disjoint runs, as
    /// [`MergeCursor::grouped`] reads them: one decoding buffer per group.
    pub(crate) fn grouped<I>(
        runs: &'r dyn RunList,
        groups: I,
        workspace: &'r mut LogicalWorkspace,
    ) -> Self
    where
        I: IntoIterator<Item = Range<usize>>,
        I::IntoIter: ExactSizeIterator,
    {
        let LogicalWorkspace { merge, key, .. } = workspace;
        Self::merging(MergeCursor::grouped(runs, groups, merge), key)
    }

    fn merging(merge: MergeCursor<'r>, key: &'r mut Vec<u8>) -> Self {
        Self {
            merge,
            key,
            has_key: false,
            failure: None,
        }
    }

    /// Moves before the first live key at or above `target`, with no bound.
    #[cfg(test)]
    pub fn seek(&mut self, target: &[u8]) -> Result<(), ReadError> {
        self.reposition(|merge| merge.seek(target))
    }

    /// Moves before the first live key at or above `target` and iterates
    /// only while keys are within `end`. `prefix_probe` is as for
    /// [`seek_prefix`](Self::seek_prefix), for every key in bounds.
    pub fn seek_range(
        &mut self,
        target: &[u8],
        end: std::ops::Bound<&[u8]>,
        prefix_probe: Option<&PrefixProbe>,
    ) -> Result<(), ReadError> {
        self.reposition(|merge| merge.seek_range(target, end, prefix_probe))
    }

    /// Moves before the first live key starting with `prefix` and iterates
    /// only while keys do. `prefix_probe`, if known, is the tagged prefix hash
    /// every key with the prefix shares, as [`MergeCursor::seek_prefix`] takes
    /// it.
    pub fn seek_prefix(
        &mut self,
        prefix: &[u8],
        prefix_probe: Option<&PrefixProbe>,
    ) -> Result<(), ReadError> {
        self.reposition(|merge| merge.seek_prefix(prefix, prefix_probe))
    }

    fn reposition(
        &mut self,
        seek: impl FnOnce(&mut MergeCursor<'_>) -> Result<(), CorruptRun>,
    ) -> Result<(), ReadError> {
        self.failure = None;
        self.has_key = false;
        // A failed seek stays in the merge cursor, which repeats it on read.
        seek(&mut self.merge).map_err(ReadError::Corrupt)
    }

    /// Advances to the next live key, or returns `None` when none is left.
    /// After `None`, it keeps returning `None` until a seek.
    #[cfg(test)]
    pub fn next_record(&mut self) -> Result<Option<LiveRecord<'_>>, ReadError> {
        self.advance()?;
        self.live()
    }

    /// Advances to the next live key, if any is left, without its value.
    pub(crate) fn advance(&mut self) -> Result<(), ReadError> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        self.find_live().inspect_err(|error| {
            self.failure = Some(error.clone());
        })
    }

    /// Moves the merge to the next record that decides a live key.
    fn find_live(&mut self) -> Result<(), ReadError> {
        while self.merge.advance()? {
            let (key, _, tombstone) = self.merge.current_key().expect("a record was found");
            if self.has_key && key == self.key.as_slice() {
                continue;
            }
            self.key.clear();
            self.key.extend_from_slice(key);
            self.has_key = true;
            self.merge.collapse_copies()?;
            if !tombstone {
                break;
            }
        }
        Ok(())
    }

    /// The key of the record the last read stopped on, if it found one.
    pub(crate) fn live_key(&self) -> Option<&[u8]> {
        self.merge.current_key().map(|(key, ..)| key)
    }

    /// Returns that record, decoding its value if that has not been done.
    pub(crate) fn live(&mut self) -> Result<Option<LiveRecord<'_>>, ReadError> {
        let failure = &mut self.failure;
        let record = self.merge.current().inspect_err(|&error| {
            *failure = Some(error.into());
        })?;
        Ok(record.and_then(|record| match record.value {
            Value::Bytes(value) => Some(LiveRecord {
                key: record.key,
                seq: record.seq,
                value,
            }),
            Value::Tombstone => None,
        }))
    }
}
