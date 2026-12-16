//! Latest-state compaction over immutable inputs. Conflicting copies fail
//! before publication, and tombstones survive while unselected runs may hold
//! older values. Disjoint output ranges share a bounded workspace allowance.
//! A merge into the bottom level copies settled input blocks that no other
//! input touches into the output, decoding only to recover exact block bounds.

use super::OutputBudget;
use crate::block::{Record, Value};
use crate::chunk::ChunkPool;
use std::sync::Arc;

use super::codec::CDICT_ALLOWANCE;
use super::filter::{self as key_filter, KeyFilter, PrefixChanges, PrefixEntry};
use super::frame::Frame;
use super::merge::Step;
use super::{
    Codec, CorruptRun, Encoding, MAX_TARGET_RUN_LEN, MergeCursor, MergeWorkspace,
    RECORD_INPUT_OVERHEAD, ReadError, Run, RunBuilder, RunView,
};

/// Bytes an output builder may hold for prefix hashes even where the
/// workspace leaves no room for filter scratch: 8,192 prefixes per run,
/// beyond the admitted workspace by at most this much per builder.
const PREFIX_HASH_FLOOR: usize = 64 << 10;

const BUILDABLE: &str = "merged records are ordered, within the limits, and fit in one run";

/// Internal run sizing and workspace policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactLimits {
    /// Input per output run, as for a flush, reduced to
    /// [`MAX_TARGET_RUN_LEN`] if larger.
    pub target_run_len: usize,
    /// Workspace allowance, raised to the minimum serial estimate. Parallel
    /// builders and filter hashes share its remaining room. A filter needing
    /// more scratch is omitted; the merge still succeeds.
    pub max_workspace_bytes: usize,
    /// How the output runs encode their blocks.
    pub encoding: Encoding,
    /// Estimated compressed bytes per output block.
    pub target_block_compressed: usize,
    /// The output goes into the bottom level: write sequence 0 for every
    /// record that no unselected run can contest (see [`SeqFloor`]). Older
    /// views retain their own runs.
    pub zero_seq: bool,
    /// Copy settled blocks forward: with `zero_seq`, an output without a
    /// key filter and no cuts beside the target length, a block whose
    /// records all have sequence 0 and a value, and whose key range holds no
    /// other input's record, is copied into the output with its compressed bytes unchanged. An input
    /// frame must use the output run's captured immutable dictionary ID.
    pub copy_forward: bool,
}

/// An unselected run overlapping a job into the bottom level. A record of
/// key k and sequence s keeps s if some such run covers k, may hold k by its
/// filter, and has a record as old as s; otherwise any version of k outside
/// the inputs is newer than s and wins against 0 as it does against s.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SeqFloor<'a> {
    pub(crate) min_key: &'a [u8],
    pub(crate) max_key: &'a [u8],
    /// No record of the run is older.
    pub(crate) min_seq: u64,
    /// Without a filter the run may hold every key in its range.
    pub(crate) filter: Option<&'a KeyFilter>,
}

impl<'a> SeqFloor<'a> {
    /// The floor of `run`, or `None` if it has no records.
    pub(crate) fn of(run: &'a Run<Vec<u8>>) -> Option<Self> {
        let range = run.key_range()?;
        Some(Self {
            min_key: range.min,
            max_key: range.max,
            min_seq: run.min_seq(),
            filter: run.filter(),
        })
    }
}

/// Decides each output record's sequence in key order, with a forward-only
/// cursor over floors sorted by `min_key`.
struct Eraser<'f> {
    enabled: bool,
    floors: &'f [SeqFloor<'f>],
    /// The first floor whose range has not yet been entered.
    next: usize,
    /// Indexes of the entered floors whose ranges may still cover the key.
    covering: Vec<usize>,
    #[cfg(feature = "diagnostics")]
    counts: crate::chunk::Erasure,
}

impl<'f> Eraser<'f> {
    fn new(enabled: bool, floors: &'f [SeqFloor<'f>]) -> Self {
        debug_assert!(floors.is_sorted_by_key(|floor| floor.min_key));
        Self {
            enabled,
            floors,
            next: 0,
            covering: Vec::with_capacity(if enabled { floors.len() } else { 0 }),
            #[cfg(feature = "diagnostics")]
            counts: crate::chunk::Erasure::default(),
        }
    }

    /// The sequence to write for the record (`key`, `seq`). Keys must come
    /// in ascending order.
    fn seq(&mut self, key: &[u8], seq: u64) -> u64 {
        if !self.enabled {
            return seq;
        }
        #[cfg(feature = "diagnostics")]
        {
            self.counts.records += 1;
        }
        let out = self.decide(key, seq);
        #[cfg(feature = "diagnostics")]
        if out == 0 {
            self.counts.erased += 1;
        }
        out
    }

    fn decide(&mut self, key: &[u8], seq: u64) -> u64 {
        if seq == 0 || self.floors.is_empty() {
            return 0;
        }
        let floors = self.floors;
        while let Some(floor) = floors.get(self.next)
            && floor.min_key <= key
        {
            self.covering.push(self.next);
            self.next += 1;
        }
        self.covering.retain(|&at| key <= floors[at].max_key);
        let contesting = || {
            self.covering
                .iter()
                .map(|&at| &floors[at])
                .filter(|floor| floor.min_seq <= seq)
        };
        // A run without a filter refuses without a probe.
        if contesting().any(|floor| floor.filter.is_none()) {
            #[cfg(feature = "diagnostics")]
            {
                self.counts.kept_unfiltered += 1;
            }
            return seq;
        }
        let mut hash = None;
        for floor in contesting() {
            let filter = floor.filter.expect("runs without a filter refused above");
            #[cfg(feature = "diagnostics")]
            {
                self.counts.probes += 1;
            }
            if filter.may_contain(*hash.get_or_insert_with(|| key_filter::hash(key))) {
                #[cfg(feature = "diagnostics")]
                {
                    self.counts.kept_filtered += 1;
                }
                return seq;
            }
        }
        0
    }

    fn finish(self, _pool: &ChunkPool) {
        #[cfg(feature = "diagnostics")]
        if self.enabled {
            _pool.erasure(self.counts);
        }
    }
}

/// Conservative allowance for a Zstandard compression or decompression context.
pub const CONTEXT_ALLOWANCE: usize = 2 << 20;

/// Upper estimate beside the output: a block and context per input, plus
/// raw buffers, a compression context and independent probe scratch.
/// Reads the largest block lengths recorded for built and validated runs, and
/// otherwise checks frame headers without decoding. Existing retained
/// workspace capacity is excluded.
#[cfg(test)]
pub fn workspace_bytes(inputs: &[RunView<'_>], block_size: usize) -> Result<usize, CorruptRun> {
    workspace_bytes_for(inputs, block_size)
}

fn workspace_bytes_for(inputs: &[RunView<'_>], block_size: usize) -> Result<usize, CorruptRun> {
    let blocks = inputs
        .iter()
        .map(|input| input.largest_block_len())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(workspace_estimate_for(blocks, block_size))
}

/// [`workspace_bytes`] from each input's largest decoded block length, using
/// the default stored block target.
#[cfg(test)]
pub fn workspace_estimate(largest_blocks: impl IntoIterator<Item = usize>) -> usize {
    workspace_estimate_for(largest_blocks, super::TARGET_BLOCK_COMPRESSED)
}

/// [`workspace_bytes`] from each input's largest decoded block length and the
/// configured stored block target `block_size`.
pub fn workspace_estimate_for(
    largest_blocks: impl IntoIterator<Item = usize>,
    block_size: usize,
) -> usize {
    let raw_cap = super::raw_block_cap(block_size);
    let total = largest_blocks
        .into_iter()
        .fold(CONTEXT_ALLOWANCE + CDICT_ALLOWANCE, |total, block| {
            total.saturating_add(block.saturating_add(1 << 20))
        });
    // Streaming single-block builder: open block, sealed/re-cut scratch and
    // frame buffer sized from the configured raw cap, plus open-block
    // metadata entries. A block holding one record longer than the raw cap
    // is charged by its builder while it holds it.
    total
        .saturating_add(raw_cap.saturating_mul(6))
        .saturating_add(crate::block::BlockBuilder::metadata_allowance(raw_cap))
}

/// Where a compaction's output runs end, beside the target length.
///
/// Every cut falls between two user keys: an output holds one version per
/// key, so no key's versions are ever split across runs, and an empty run
/// is never written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutputCuts {
    pub(crate) dictionaries: Option<Arc<super::dictionary::DictionaryContext>>,
    /// Keys, ascending, at which a new output run starts: the first record
    /// whose key is at least a cut starts a new run unless the run being
    /// built is empty.
    pub at: Vec<Vec<u8>>,
    /// The smallest keys of the runs one level below the output's level,
    /// ascending. A run being built ends before a record once its range has
    /// reached more than `max_overlapped` of them, so that its own next
    /// merge stays bounded.
    pub overlapped: Vec<Vec<u8>>,
    /// How many of `overlapped` one output run may reach; ignored if
    /// `overlapped` is empty.
    pub max_overlapped: usize,
    /// Write one run whatever its length: for merging two small runs into
    /// one, which must lower the run count to be worth doing.
    pub single: bool,
    /// The destination is the bottom level at selection time: output runs
    /// get no key filter.
    pub omit_filter: bool,
    /// The rule output runs build their prefix filters by, at every level.
    pub(crate) prefix_filter: crate::PrefixFilter,
    /// Inputs whose consumed logical bytes are returned as publication work.
    /// Empty when the caller needs no input progress count.
    pub(crate) progress_inputs: Vec<bool>,
}

/// What a compaction read and wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CompactStats {
    /// Physical records read, counting every copy.
    pub records_read: usize,
    /// Logical input bytes consumed from the inputs selected for progress,
    /// including older versions and identical copies dropped by the merge.
    pub(crate) source_input_bytes: usize,
    /// Records written to the output.
    pub records_written: usize,
    /// Older versions of a key dropped because a newer one was read.
    pub versions_dropped: usize,
    /// Identical copies of an internal key removed.
    pub copies_collapsed: usize,
    /// Newest versions that were tombstones and were not kept.
    pub tombstones_dropped: usize,
}

/// The runs a compaction built.
#[derive(Debug)]
pub struct Compacted {
    /// Output runs, in key order, with disjoint key ranges.
    pub runs: Vec<Run<Vec<u8>>>,
    /// Their total stored length.
    pub output_bytes: usize,
    /// Their [`Run::held_bytes`]: key filters and physical segment metadata.
    pub held_bytes: usize,
    /// Their records' logical bytes, as run lengths count them.
    pub logical_bytes: usize,
    /// The workspace estimate checked before decoding.
    pub workspace_bytes: usize,
    /// What was read and written.
    pub stats: CompactStats,
    /// Blocks copied forward.
    pub(crate) copied: CopyStats,
    /// The keys at which a build in pieces cut its inputs.
    #[cfg(test)]
    pub(crate) pieces: Vec<Vec<u8>>,
}

/// What copying forward did in one merge.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CopyStats {
    /// Input blocks copied, and their raw and stored frame bytes.
    pub(crate) blocks: u64,
    pub(crate) raw: u64,
    pub(crate) stored: u64,
    /// Input run scopes judged, and those compatible with output copying.
    pub(crate) segments: u64,
    pub(crate) inherited: u64,
}

impl CopyStats {
    pub(crate) fn add(&mut self, other: Self) {
        self.blocks += other.blocks;
        self.raw += other.raw;
        self.stored += other.stored;
        self.segments += other.segments;
        self.inherited += other.inherited;
    }
}

/// Merges `inputs` into new runs with the limits' codec and block length, keeping
/// only the newest version of each user key.
///
/// - Older versions are dropped. This assumes no reader needs anything but the
///   latest state of these inputs; snapshots retain their own immutable sources.
/// - Identical copies of an internal key count once. Copies that differ fail
///   the compaction at any version, newest or not, because nothing can choose
///   between them.
/// - A newest version that is a tombstone is written only if
///   `keep_tombstone(key)` returns true. The caller must keep every tombstone
///   that may hide an older value outside `inputs`, or that value returns.
///
/// Output is split like a flush and holds disjoint, ascending key ranges.
/// Beside the output, the merge holds one decoded block and decompression
/// context per input in `workspace`, and one run builder is open; see
/// [`workspace_bytes`]. The builder's key hashes are held within what the
/// estimate leaves of the workspace allowance. Inputs always fit the minimum
/// serial workspace; tighter allowances reduce concurrency and filter scratch.
/// On a read error partial output is dropped.
///
/// Output runs end before a record that would
/// take them past the target length, unless they hold no record yet.
#[cfg(test)]
pub fn compact<'a>(
    inputs: &[RunView<'a>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    workspace: &'a mut MergeWorkspace,
) -> Result<Compacted, ReadError> {
    compact_with(
        inputs,
        keep_tombstone,
        limits,
        &OutputCuts::default(),
        workspace,
    )
}

/// [`compact`], with output runs also cut as `cuts` asks.
#[cfg(test)]
pub(crate) fn compact_with<'a>(
    inputs: &[RunView<'a>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    workspace: &'a mut MergeWorkspace,
) -> Result<Compacted, ReadError> {
    compact_with_in(
        inputs,
        keep_tombstone,
        limits,
        cuts,
        workspace,
        (&ChunkPool::new(0), &[]),
    )
}

/// [`compact_with`], erasing bottom-level sequences against `floors`.
#[cfg(test)]
pub(crate) fn compact_erasing<'a>(
    inputs: &[RunView<'a>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    floors: &[SeqFloor<'_>],
    workspace: &'a mut MergeWorkspace,
) -> Result<Compacted, ReadError> {
    compact_with_in(
        inputs,
        keep_tombstone,
        limits,
        cuts,
        workspace,
        (&ChunkPool::new(0), floors),
    )
}

pub(crate) fn compact_with_in<'a>(
    inputs: &[RunView<'a>],
    mut keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    workspace: &'a mut MergeWorkspace,
    (pool, floors): (&ChunkPool, &[SeqFloor<'_>]),
) -> Result<Compacted, ReadError> {
    compact_range(
        inputs,
        &mut keep_tombstone,
        limits,
        cuts,
        workspace,
        BuildRange {
            pool,
            floors,
            start: None,
            end: None,
            needed: workspace_bytes_for(inputs, limits.target_block_compressed)?,
        },
    )
}

/// A job either has no useful split, cannot afford partition metadata, or
/// has fixed cuts that can be built with as many workers as fit.
pub(crate) enum BuildPlan {
    Serial,
    Workspace,
    Parts(PiecePlan),
}

/// Boundaries depend only on the input, so the output is the same for any
/// number of builders. Only concurrent workspace scales with worker count.
#[derive(Debug)]
pub(crate) struct PiecePlan {
    starts: Vec<Vec<u8>>,
    /// Pieces that may build at once within the workspace allowance.
    pub(crate) workers: usize,
    room: usize,
    needed: usize,
    metadata: usize,
    limits: CompactLimits,
}

impl PiecePlan {
    pub(crate) fn pieces(&self) -> usize {
        self.starts.len() + 1
    }
}

/// Give each estimated full run a task, leaving the partial run at the end.
pub(crate) fn plan_pieces(
    inputs: &[RunView<'_>],
    limits: CompactLimits,
    cuts: &OutputCuts,
    threads: usize,
    estimated_run_bytes: usize,
) -> Result<BuildPlan, ReadError> {
    let needed = workspace_bytes_for(inputs, limits.target_block_compressed)?;
    let limits = CompactLimits {
        max_workspace_bytes: limits.max_workspace_bytes.max(needed),
        ..limits
    };
    let stored: usize = inputs.iter().map(|input| input.frame_bytes()).sum();
    // The planner's stored size of a full run in the destination level.
    let estimated_run_bytes = estimated_run_bytes.max(1);
    let pieces = stored / estimated_run_bytes;
    if pieces < 2 || cuts.single {
        return Ok(BuildPlan::Serial);
    }
    // Size the sparse-index key buffer before allocating partition scratch so
    // Vec growth cannot exceed max_workspace_bytes and any serial fallback
    // starts only after every partition buffer has been dropped.
    let count: usize = inputs.iter().map(|input| input.block_count()).sum();
    let max_metadata = limits.max_workspace_bytes.saturating_sub(needed);
    let fixed_metadata = count.saturating_mul(size_of::<(std::ops::Range<usize>, usize)>());
    if fixed_metadata > max_metadata {
        return Ok(BuildPlan::Workspace);
    }
    let mut key_bytes = 0usize;
    for input in inputs {
        let mut key = super::index::IndexKey::new();
        for block in 0..input.block_count() {
            input.append_index_key(block, &mut key)?;
            key_bytes = key_bytes.saturating_add(key.len());
            if fixed_metadata.saturating_add(key_bytes) > max_metadata {
                return Ok(BuildPlan::Workspace);
            }
        }
    }
    let pieces = pieces.min(count);
    if pieces <= 1 {
        return Ok(BuildPlan::Serial);
    }
    let mut boundary_bytes = Vec::new();
    boundary_bytes.reserve_exact(key_bytes);
    let mut boundaries = Vec::new();
    boundaries.reserve_exact(count);
    for input in inputs {
        let mut key = super::index::IndexKey::new();
        for block in 0..input.block_count() {
            input.append_index_key(block, &mut key)?;
            let start = boundary_bytes.len();
            key.extend_into(&mut boundary_bytes);
            boundaries.push((start..boundary_bytes.len(), input.block_bytes(block)));
        }
    }
    let starts_bytes = (pieces - 1) * size_of::<&[u8]>();
    let peak_metadata = boundary_bytes
        .capacity()
        .saturating_add(boundaries.capacity() * size_of::<(std::ops::Range<usize>, usize)>())
        .saturating_add(starts_bytes);
    if peak_metadata > max_metadata {
        return Ok(BuildPlan::Workspace);
    }
    boundaries
        .sort_unstable_by(|a, b| boundary_bytes[a.0.clone()].cmp(&boundary_bytes[b.0.clone()]));
    let starts = partition_with(
        boundaries.len(),
        |at| &boundary_bytes[boundaries[at].0.clone()],
        |at| boundaries[at].1,
        estimated_run_bytes,
        pieces,
    );
    drop(boundaries);
    if starts.is_empty() {
        return Ok(BuildPlan::Serial);
    }
    // Charged as the index keys and start slices it was planned from, which
    // hold more than the owned starts kept.
    let metadata = boundary_bytes
        .capacity()
        .saturating_add(starts.capacity() * size_of::<&[u8]>());
    if metadata > max_metadata {
        return Ok(BuildPlan::Workspace);
    }
    // Every builder holds a full segment, as a serial build does; as many
    // run at once as the threads and the workspace allow.
    let room = limits.max_workspace_bytes.saturating_sub(metadata);
    let workers = threads
        .min(starts.len() + 1)
        .min(room / needed.max(1))
        .max(1);
    Ok(BuildPlan::Parts(PiecePlan {
        starts: starts.into_iter().map(<[u8]>::to_vec).collect(),
        workers,
        room,
        needed,
        metadata,
        limits,
    }))
}

/// Builds piece `at` of `plan` with a workspace of its own.
pub(crate) fn compact_piece(
    inputs: &[RunView<'_>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    plan: &PiecePlan,
    at: usize,
    cuts: &OutputCuts,
    (pool, floors, budget): (&ChunkPool, &[SeqFloor<'_>], Option<Arc<OutputBudget>>),
) -> Result<Compacted, CompactBuildError> {
    compact_range_checked(
        inputs,
        keep_tombstone,
        CompactLimits {
            max_workspace_bytes: plan.room / plan.workers,
            ..plan.limits
        },
        cuts,
        &mut MergeWorkspace::new(),
        BuildRange {
            pool,
            floors,
            start: at.checked_sub(1).map(|i| plan.starts[i].as_slice()),
            end: plan.starts.get(at).map(Vec::as_slice),
            needed: plan.needed,
        },
        budget,
    )
}

/// Joins the pieces of `plan`, built in any order, as one output in key order.
pub(crate) fn assemble_pieces<E>(
    plan: &PiecePlan,
    parts: Vec<Result<Compacted, E>>,
) -> Result<Compacted, E> {
    let mut out = Compacted {
        runs: Vec::new(),
        output_bytes: 0,
        held_bytes: 0,
        logical_bytes: 0,
        workspace_bytes: plan.metadata,
        stats: CompactStats::default(),
        copied: CopyStats::default(),
        #[cfg(test)]
        pieces: plan.starts.clone(),
    };
    for (at, part) in parts.into_iter().enumerate() {
        let part = part?;
        if at < plan.workers {
            // The most workspace `workers` builders hold at once.
            out.workspace_bytes += part.workspace_bytes;
        }
        out.runs.extend(part.runs);
        out.output_bytes += part.output_bytes;
        out.held_bytes += part.held_bytes;
        out.logical_bytes += part.logical_bytes;
        out.stats.records_read += part.stats.records_read;
        out.stats.source_input_bytes += part.stats.source_input_bytes;
        out.stats.records_written += part.stats.records_written;
        out.stats.versions_dropped += part.stats.versions_dropped;
        out.stats.copies_collapsed += part.stats.copies_collapsed;
        out.stats.tombstones_dropped += part.stats.tombstones_dropped;
        out.copied.add(part.copied);
    }
    Ok(out)
}

/// Approximate serial run boundaries with the same size estimate as planning.
/// Balance whole runs, not arbitrary byte fractions: the final partial run
/// belongs to the last builder. Repeated index keys always stay together.
#[cfg(test)]
pub(super) fn partition_starts<K: AsRef<[u8]>>(
    boundaries: &[(K, usize)],
    target: usize,
    threads: usize,
) -> Vec<&[u8]> {
    partition_with(
        boundaries.len(),
        |at| boundaries[at].0.as_ref(),
        |at| boundaries[at].1,
        target,
        threads,
    )
}

fn partition_with<'a>(
    len: usize,
    key_at: impl Fn(usize) -> &'a [u8],
    bytes_at: impl Fn(usize) -> usize,
    target: usize,
    threads: usize,
) -> Vec<&'a [u8]> {
    let full_runs = (0..len).map(&bytes_at).sum::<usize>() / target;
    let mut starts = Vec::new();
    starts.reserve_exact(threads - 1);
    let mut seen = 0;
    let mut at = 0;
    while at < len && starts.len() < threads - 1 {
        let key = key_at(at);
        while at < len && key_at(at) == key {
            seen += bytes_at(at);
            at += 1;
        }
        let split_run = (full_runs as u128 * (starts.len() + 1) as u128 / threads as u128) as usize;
        if seen >= split_run * target && (at < len || starts.is_empty()) {
            // Splitting before the first key would create an empty builder.
            if key != key_at(0) {
                starts.push(key);
            }
        }
    }
    starts
}

/// A read failure or a bounded builder exhausting its output reservation.
#[derive(Debug)]
pub(crate) enum CompactBuildError {
    Read(ReadError),
    OutputLimit { bytes: usize, limit: usize },
}
impl From<ReadError> for CompactBuildError {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}
impl From<super::CorruptRun> for CompactBuildError {
    fn from(error: super::CorruptRun) -> Self {
        Self::Read(error.into())
    }
}

pub(crate) fn compact_limited_in<'a>(
    inputs: &[RunView<'a>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    (workspace, pool, floors): (&'a mut MergeWorkspace, &ChunkPool, &[SeqFloor<'_>]),
    budget: Arc<OutputBudget>,
) -> Result<Compacted, CompactBuildError> {
    compact_range_checked(
        inputs,
        keep_tombstone,
        limits,
        cuts,
        workspace,
        BuildRange {
            pool,
            floors,
            start: None,
            end: None,
            needed: workspace_bytes_for(inputs, limits.target_block_compressed)?,
        },
        Some(budget),
    )
}

struct BuildRange<'a> {
    pool: &'a ChunkPool,
    /// Sorted by `min_key`; only read when `zero_seq` is set.
    floors: &'a [SeqFloor<'a>],
    start: Option<&'a [u8]>,
    end: Option<&'a [u8]>,
    needed: usize,
}

fn compact_range<'a>(
    inputs: &[RunView<'a>],
    keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    workspace: &'a mut MergeWorkspace,
    range: BuildRange<'_>,
) -> Result<Compacted, ReadError> {
    compact_range_checked(inputs, keep_tombstone, limits, cuts, workspace, range, None).map_err(
        |error| match error {
            CompactBuildError::Read(error) => error,
            CompactBuildError::OutputLimit { .. } => unreachable!("unlimited output"),
        },
    )
}

fn compact_range_checked<'a>(
    inputs: &[RunView<'a>],
    mut keep_tombstone: impl FnMut(&[u8]) -> bool,
    limits: CompactLimits,
    cuts: &OutputCuts,
    workspace: &'a mut MergeWorkspace,
    range: BuildRange<'_>,
    budget: Option<Arc<OutputBudget>>,
) -> Result<Compacted, CompactBuildError> {
    let limits = CompactLimits {
        max_workspace_bytes: limits.max_workspace_bytes.max(range.needed),
        ..limits
    };
    let mut merge = MergeCursor::new(inputs.iter().copied(), workspace);
    if let Some(start) = range.start {
        merge.seek(start)?;
    }
    let mut output = Output::new(&range, limits, cuts, budget.clone());
    let refused = || {
        let budget = budget.as_ref().expect("only bounded output refuses");
        CompactBuildError::OutputLimit {
            bytes: budget.refused_bytes(),
            limit: budget.limit(),
        }
    };
    let mut stats = CompactStats::default();
    let mut key = Vec::new();
    let mut has_key = false;
    let mut eraser = Eraser::new(limits.zero_seq, range.floors);
    #[cfg(feature = "diagnostics")]
    let mut audit = super::copy_audit::CopyAudit::new(inputs, range.start);
    let copy = limits.copy_forward
        && limits.zero_seq
        && limits.encoding.codec == Codec::Zstd
        && cuts.omit_filter
        && !cuts.single
        && cuts.at.is_empty()
        && cuts.overlapped.is_empty();
    let copies: Vec<bool> = inputs
        .iter()
        .enumerate()
        .map(|(at, input)| {
            copy && !cuts.progress_inputs.get(at).copied().unwrap_or(false)
                && input.copies_forward()
        })
        .collect();
    let mut forward = Forward {
        end: range.end,
        judged: None,
        copied_scope: false,
        stats: CopyStats::default(),
        last_key: Vec::new(),
        prefixes: Vec::new(),
        changes: PrefixChanges::new(cuts.prefix_filter),
    };
    if copies.contains(&true) {
        merge.copy_blocks(copies);
    }

    let mut pending_record: Option<u64> = None;
    let mut pending_block: Option<(usize, usize, bool)> = None;
    'runs: loop {
        let captured = cuts.dictionaries.as_ref().map(|ctx| ctx.capture());
        let mut builder = None::<RunBuilder<'_>>;
        loop {
            if let Some(seq) = pending_record.take() {
                let record = merge.current()?.expect("the merge stands on a record");
                let finished = output
                    .append(&mut builder, captured.as_ref(), Record { seq, ..record })
                    .map_err(|()| refused())?;
                stats.records_written += 1;
                if finished {
                    continue 'runs;
                }
                continue;
            }
            let step = if let Some((input, block, clear)) = pending_block.take() {
                Some(Step::Block {
                    input,
                    block,
                    clear,
                })
            } else {
                merge.next_step()?
            };
            match step {
                None => {
                    output.finish_run(&mut builder).map_err(|()| refused())?;
                    break 'runs;
                }
                Some(Step::Record) => {}
                Some(Step::Block {
                    input,
                    block,
                    clear,
                }) => {
                    match forward
                        .offer(
                            inputs,
                            input,
                            block,
                            clear,
                            &mut output,
                            &mut builder,
                            captured.as_ref(),
                            &mut merge,
                        )
                        .map_err(|halt| match halt {
                            Halt::Refused => refused(),
                            Halt::Corrupt(error) => error.into(),
                        })? {
                        Offer::Copied {
                            records,
                            finished_run,
                        } => {
                            merge.take_block();
                            stats.records_read += records;
                            stats.records_written += records;
                            if finished_run {
                                continue 'runs;
                            }
                        }
                        Offer::Decode => {
                            merge.keep_block()?;
                        }
                        Offer::SplitRun => {
                            pending_block = Some((input, block, clear));
                            continue 'runs;
                        }
                    }
                    continue;
                }
            }
            let progress = merge
                .current_input()
                .is_some_and(|input| cuts.progress_inputs.get(input).copied().unwrap_or(false));
            let record = merge.current()?.expect("the merge stands on a record");
            if range.end.is_some_and(|end| record.key >= end) {
                output.finish_run(&mut builder).map_err(|()| refused())?;
                break 'runs;
            }
            stats.records_read += 1;
            if progress {
                stats.source_input_bytes += super::input_len(record.key, record.value);
            }
            let newest = !has_key || record.key != key.as_slice();
            if newest {
                key.clear();
                key.extend_from_slice(record.key);
                has_key = true;
            }
            let copies = merge.collapse_copies_with(|input, record| {
                if cuts.progress_inputs.get(input).copied().unwrap_or(false) {
                    stats.source_input_bytes += super::input_len(record.key, record.value);
                }
            })?;
            stats.records_read += copies;
            stats.copies_collapsed += copies;
            #[cfg(feature = "diagnostics")]
            if let Some(audit) = audit.as_mut()
                && let (Some(input), Some(record)) = (merge.current_input(), merge.current()?)
            {
                audit.record(
                    input,
                    record.key,
                    record.seq,
                    record.value == Value::Tombstone,
                );
            }
            if !newest {
                stats.versions_dropped += 1;
                continue;
            }
            let record = merge
                .current()?
                .expect("the merge stands on the record just read");
            if record.value == Value::Tombstone && !keep_tombstone(record.key) {
                stats.tombstones_dropped += 1;
                continue;
            }
            let seq = eraser.seq(record.key, record.seq);
            let len = super::input_len(record.key, record.value);
            if output.should_split_before(builder.is_some(), record.key, len) {
                output.finish_run(&mut builder).map_err(|()| refused())?;
                pending_record = Some(seq);
                continue 'runs;
            }
            let finished = output
                .append(&mut builder, captured.as_ref(), Record { seq, ..record })
                .map_err(|()| refused())?;
            stats.records_written += 1;
            if finished {
                continue 'runs;
            }
        }
    }
    eraser.finish(range.pool);
    #[cfg(feature = "diagnostics")]
    range.pool.copied(forward.stats);
    #[cfg(feature = "diagnostics")]
    if let Some(audit) = audit {
        audit.finish(range.end);
    }
    Ok(Compacted {
        runs: output.runs,
        output_bytes: output.bytes - output.held_bytes,
        held_bytes: output.held_bytes,
        logical_bytes: output.logical,
        workspace_bytes: range.needed,
        stats,
        copied: forward.stats,
        #[cfg(test)]
        pieces: Vec::new(),
    })
}

/// Why offering a block to the output stopped the merge.
enum Halt {
    Refused,
    Corrupt(CorruptRun),
}

impl From<CorruptRun> for Halt {
    fn from(error: CorruptRun) -> Self {
        Self::Corrupt(error)
    }
}

enum Offer {
    Copied { records: usize, finished_run: bool },
    Decode,
    SplitRun,
}

/// Copies settled, untouched blocks with the output dictionary's identity.
struct Forward<'e> {
    end: Option<&'e [u8]>,
    /// The input scope visited last, for diagnostic counts.
    judged: Option<usize>,
    copied_scope: bool,
    stats: CopyStats,
    last_key: Vec<u8>,
    /// The hashes of the prefixes in the block offered last.
    prefixes: Vec<PrefixEntry>,
    /// Finds them, under the output's prefix filter rule.
    changes: Option<PrefixChanges>,
}

impl Forward<'_> {
    /// Offers block `block` of input `input`, which the merge reports before
    /// decoding it, to the output.
    ///
    /// Compatibility is checked for every output builder, so a new run may
    /// capture a newly active dictionary while older input runs remain valid.
    #[allow(clippy::too_many_arguments)]
    fn offer<'d>(
        &mut self,
        inputs: &[RunView<'_>],
        input: usize,
        block: usize,
        clear: bool,
        output: &mut Output<'_>,
        builder: &mut Option<RunBuilder<'d>>,
        captured: Option<&'d super::CapturedDictionary>,
        merge: &mut MergeCursor<'_>,
    ) -> Result<Offer, Halt> {
        let view = inputs[input];
        let frame = view.frame(block)?;
        if frame.codec != Codec::Zstd {
            return Ok(Offer::Decode);
        }
        if self.judged != Some(input) {
            self.judged = Some(input);
            self.copied_scope = false;
            self.stats.segments += 1;
        }
        let Some((records, payload_bytes)) = view.settled_block(block) else {
            return Ok(Offer::Decode);
        };
        if !clear {
            return Ok(Offer::Decode);
        }
        let last = view.last_key(block)?;
        if self.end.is_some_and(|end| last.cmp(end).is_ge()) {
            return Ok(Offer::Decode);
        }
        let first = (block == 0).then(|| view.min_key());
        if !output.copy_compatible(builder, captured, &frame) {
            return Ok(Offer::Decode);
        }
        let block_input =
            payload_bytes.saturating_add(records.saturating_mul(RECORD_INPUT_OVERHEAD));
        if output.input != 0
            && output.input.saturating_add(block_input) > output.limits.target_run_len
        {
            output.finish_run(builder).map_err(|()| Halt::Refused)?;
            return Ok(Offer::SplitRun);
        }
        // The block is decoded for its last key; its prefixes are read from it
        // too under the output's rule, so a copy keeps the output's prefix
        // filter and never leaks an older rule's hashes.
        let prefixes = &mut self.prefixes;
        prefixes.clear();
        let mut note = self.changes.as_mut().map(|changes| {
            changes.reset();
            move |key: &[u8]| changes.for_each_new(key, |entry| prefixes.push(entry))
        });
        let keys = note.as_mut().map(|note| note as &mut dyn FnMut(&[u8]));
        merge.block_max(&mut self.last_key, keys)?;
        let Some(finished_run) = output.copy(
            builder,
            captured,
            &frame,
            &self.last_key,
            records,
            payload_bytes,
            first,
            &self.prefixes,
        )?
        else {
            return Ok(Offer::Decode);
        };
        self.stats.inherited += u64::from(!self.copied_scope);
        self.copied_scope = true;
        self.stats.blocks += 1;
        self.stats.raw += frame.decoded_len as u64;
        self.stats.stored += view.block_bytes(block) as u64;
        Ok(Offer::Copied {
            records,
            finished_run,
        })
    }
}

struct Output<'c> {
    pool: ChunkPool,
    limits: CompactLimits,
    cuts: &'c OutputCuts,
    /// The next of `cuts.at` not yet passed.
    next_cut: usize,
    /// The next of `cuts.overlapped` not yet passed, and how many of them
    /// the run being built has reached past its first record.
    next_overlapped: usize,
    overlapped: usize,
    /// The most bytes the open builder may hold for key hashes.
    hash_bytes: usize,
    input: usize,
    /// Logical bytes of the finished runs.
    logical: usize,
    runs: Vec<Run<Vec<u8>>>,
    /// Stored and filter bytes of the finished runs.
    bytes: usize,
    held_bytes: usize,
    budget: Option<Arc<OutputBudget>>,
}

impl<'c> Output<'c> {
    fn new(
        range: &BuildRange<'_>,
        limits: CompactLimits,
        cuts: &'c OutputCuts,
        budget: Option<Arc<OutputBudget>>,
    ) -> Self {
        let target_run_len = if cuts.single {
            MAX_TARGET_RUN_LEN
        } else {
            limits.target_run_len.min(MAX_TARGET_RUN_LEN)
        };
        Self {
            pool: range.pool.clone(),
            limits: CompactLimits {
                target_run_len,
                ..limits
            },
            cuts,
            next_cut: 0,
            next_overlapped: 0,
            overlapped: 0,
            hash_bytes: limits.max_workspace_bytes - range.needed,
            input: 0,
            logical: 0,
            runs: Vec::new(),
            bytes: 0,
            held_bytes: 0,
            budget,
        }
    }

    /// Advances cut and overlap tracking for `key` and reports whether an open
    /// run must end before a record of length `len`.
    fn should_split_before(&mut self, has_builder: bool, key: &[u8], len: usize) -> bool {
        let mut cut = false;
        while let Some(at) = self.cuts.at.get(self.next_cut)
            && at.as_slice() <= key
        {
            self.next_cut += 1;
            cut = true;
        }
        while let Some(start) = self.cuts.overlapped.get(self.next_overlapped)
            && start.as_slice() <= key
        {
            self.next_overlapped += 1;
            self.overlapped += 1;
        }
        let over = !self.cuts.single
            && ((!self.cuts.overlapped.is_empty() && self.overlapped > self.cuts.max_overlapped)
                || self.input + len > self.limits.target_run_len);
        has_builder && !self.cuts.single && (cut || over)
    }

    /// Appends `record` to the current run, ending it once it reaches the
    /// target length. Returns whether the run was finished.
    fn append<'d>(
        &mut self,
        builder: &mut Option<RunBuilder<'d>>,
        captured: Option<&'d super::CapturedDictionary>,
        record: Record<'_>,
    ) -> Result<bool, ()> {
        let len = super::input_len(record.key, record.value);
        if builder.is_none() {
            // The run starts here: only the runs below it from this key on
            // count against it.
            self.overlapped = 0;
        }
        let open = self.open_builder(builder, captured);
        open.add(record.key, record.seq, record.value)
            .expect(BUILDABLE);
        if open.output_refused() {
            return Err(());
        }
        self.input += len;
        if self.input >= self.limits.target_run_len {
            self.finish_run(builder)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// The open builder, created for a new run if there is none.
    fn open_builder<'b, 'd>(
        &self,
        builder: &'b mut Option<RunBuilder<'d>>,
        captured: Option<&'d super::CapturedDictionary>,
    ) -> &'b mut RunBuilder<'d> {
        builder.get_or_insert_with(|| {
            let mut builder = RunBuilder::in_pool(
                self.limits.encoding,
                self.limits.target_block_compressed,
                &self.pool,
            );
            if let Some(captured) = captured {
                builder.set_captured(captured);
            }
            if let Some(budget) = &self.budget {
                builder.limit_output(budget.clone());
            }
            builder.prefix_filter(self.cuts.prefix_filter, self.cuts.omit_filter);
            // Bottom runs have no key filter, so prefix hashes can use the
            // remaining workspace (at least the floor); upper runs share the
            // workspace between key hashes and prefix hashes.
            let prefix_bytes = if self.cuts.prefix_filter == crate::PrefixFilter::None {
                0
            } else if self.cuts.omit_filter {
                self.hash_bytes.max(PREFIX_HASH_FLOOR)
            } else {
                (self.hash_bytes / 4).max(PREFIX_HASH_FLOOR)
            };
            builder.limit_prefix_build_bytes(prefix_bytes);
            builder.limit_filter_build_bytes(if self.cuts.omit_filter {
                0
            } else {
                self.hash_bytes.saturating_sub(prefix_bytes)
            });
            builder
        })
    }

    fn copy_compatible<'d>(
        &self,
        builder: &mut Option<RunBuilder<'d>>,
        captured: Option<&'d super::CapturedDictionary>,
        frame: &Frame<'_>,
    ) -> bool {
        self.open_builder(builder, captured).copy_compatible(frame)
    }

    /// Copies a compatible frame. Returns `Some(finished_run)` if copied, or
    /// `None` if it must be decoded.
    #[allow(clippy::too_many_arguments)]
    fn copy<'d>(
        &mut self,
        builder: &mut Option<RunBuilder<'d>>,
        captured: Option<&'d super::CapturedDictionary>,
        frame: &Frame<'_>,
        last: &[u8],
        records: usize,
        payload_bytes: usize,
        first: Option<&[u8]>,
        prefixes: &[PrefixEntry],
    ) -> Result<Option<bool>, Halt> {
        let input = payload_bytes.saturating_add(records.saturating_mul(RECORD_INPUT_OVERHEAD));
        let open = self.open_builder(builder, captured);
        let copied = open.copy_frame(frame, last, records, payload_bytes, first, prefixes)?;
        if open.output_refused() {
            return Err(Halt::Refused);
        }
        if !copied {
            return Ok(None);
        }
        self.input = self.input.saturating_add(input);
        if self.input >= self.limits.target_run_len {
            self.finish_run(builder).map_err(|()| Halt::Refused)?;
            return Ok(Some(true));
        }
        Ok(Some(false))
    }

    fn finish_run(&mut self, builder: &mut Option<RunBuilder<'_>>) -> Result<(), ()> {
        // A declined copy may have opened a builder without adding a record.
        let Some(builder) = builder.take().filter(RunBuilder::has_records) else {
            return Ok(());
        };
        let run = builder.finish_checked()?;
        self.logical += self.input;
        self.input = 0;
        self.held_bytes += run.held_bytes();
        self.bytes += run.stored_len() + run.held_bytes();
        self.runs.push(run);
        Ok(())
    }
}
