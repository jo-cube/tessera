//! Repository diagnostics: work and memory by level, detailed statistics,
//! explicit flushes and compactions, and reader counters.
//! Built only with the `diagnostics` feature; not part of the stable API.

pub use super::checkpoint::CheckpointReport;
pub use super::read::ReaderCounters;
pub use super::shared_writes::SharedWrites;
pub use super::stats::{EngineStats, FlushReport, KeyspaceDetail};
pub use super::worker::BackgroundStatus;
use super::{CheckpointReport as Report, Engine, Reader};
pub use crate::chunk::{BuildCounters, Erasure};
pub use crate::memtable::{ENTRY_OVERHEAD, MemoryUsage, TreeWork, take_tree_work};
pub use crate::run::{
    BlockDecode, LookupBlock, MergeWorkspace, with_block_observer, with_lookup_observer,
};

/// Writes the calling thread has made so far to memory the engine's other
/// threads also use; see [`SharedWrites`].
pub fn shared_writes() -> SharedWrites {
    super::shared_writes::this_thread()
}

/// OS unparks this thread has issued while leading wide-batch groups.
pub fn wide_leader_wakes() -> u64 {
    super::batch::wide::leader_wakes_this_thread()
}

/// Engine operations for tools and tests.
pub trait EngineDiagnostics {
    /// Detailed statistics, totalled over keyspaces.
    fn engine_stats(&self) -> EngineStats;
    /// Each live keyspace's runs and levels, in name order.
    fn keyspace_stats(&self) -> Vec<KeyspaceDetail>;
    /// Waits until everything written before the call is in runs, and
    /// reports what the flushes it waited for published.
    ///
    /// # Errors
    /// [`ErrorKind::Stopped`](crate::ErrorKind::Stopped) after [`Engine::close`];
    /// [`ErrorKind::Background`](crate::ErrorKind::Background) if the flush
    /// worker panicked.
    fn flush(&self) -> crate::Result<FlushReport>;
    /// Requests a complete compaction pass and waits for it. On wave
    /// catalogs this seals open waves and waits for queued tables and
    /// training. It leaves future paid folds on their deadlines and can
    /// return with work parked for lack of memory.
    ///
    /// On the leveled path it neither
    /// flushes active memtables nor waits for frozen cohorts or quiet-tail
    /// flushes, and returns once no compaction is due, possibly with a
    /// dictionary training attempt in flight: what that adopts changes only
    /// later builds.
    ///
    /// # Errors
    /// [`ErrorKind::Stopped`](crate::ErrorKind::Stopped) after [`Engine::close`],
    /// a worker panic or the failure that ended the pass.
    fn wait_for_compaction(&self) -> crate::Result<()>;
    /// What the compaction worker has done.
    fn background_status(&self) -> Option<BackgroundStatus>;
    /// The report of the latest checkpoint this engine committed.
    fn last_checkpoint(&self) -> Option<CheckpointReport>;
}

impl EngineDiagnostics for Engine {
    fn engine_stats(&self) -> EngineStats {
        self.core.stats()
    }

    fn keyspace_stats(&self) -> Vec<KeyspaceDetail> {
        self.core.keyspace_stats()
    }

    fn flush(&self) -> crate::Result<FlushReport> {
        let _open = self.shared.enter()?;
        Ok(self.core.flush()?)
    }

    fn wait_for_compaction(&self) -> crate::Result<()> {
        let _open = self.shared.enter()?;
        Ok(self.core.complete_compaction()?)
    }

    fn background_status(&self) -> Option<BackgroundStatus> {
        self.core
            .waves
            .as_ref()
            .map(|p| p.status())
            .or_else(|| self.core.background.as_ref().map(|signal| signal.status()))
    }

    fn last_checkpoint(&self) -> Option<Report> {
        *self
            .shared
            .last_checkpoint
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Reader counters for tools and tests.
pub trait ReaderDiagnostics {
    /// Work this reader has done, and memory its buffers hold.
    fn counters(&self) -> ReaderCounters;
}

impl ReaderDiagnostics for Reader<'_> {
    fn counters(&self) -> ReaderCounters {
        self.reader_counters()
    }
}

/// Bytes one purpose read and wrote.
#[derive(Clone, Copy, Debug, Default)]
pub struct Work {
    /// Raw block bytes of the inputs, decoded by compaction.
    pub raw_in: u64,
    /// Raw block bytes compressed into the output.
    pub raw_out: u64,
    /// Stored bytes written.
    pub stored: u64,
}

/// Work by destination: index 0 is flush; `n` is compaction into level `n`
/// above the bottom, and `n + 8` into level `n` as the bottom level.
/// Waves use slots 0 (flush), 1 (upper) and 9 (bottom). Waiting files
/// contribute logical weight and referenced storage, including page
/// references carried forward without decoding. Input counts once per
/// job when its first interval publishes.
pub fn work(engine: &Engine) -> Vec<Work> {
    engine
        .core
        .chunks
        .work_counters()
        .iter()
        .map(|&[raw_in, raw_out, stored]| Work {
            raw_in,
            raw_out,
            stored,
        })
        .collect()
}

/// Stored bytes of one level's runs by component.
#[derive(Clone, Copy, Debug, Default)]
pub struct LevelMemory {
    /// Runs in the level.
    pub runs: usize,
    /// Stored records, counting every version.
    pub records: usize,
    /// Raw bytes of their blocks.
    pub raw: usize,
    /// Compressed frames, including headers.
    pub frames: usize,
    /// Shared dictionary bytes, counted once at their first referenced level.
    pub dictionaries: usize,
    /// Reserved; zero for runs with shared dictionaries.
    pub segment_table: usize,
    /// Block index entries, keys and rebuilt restart heads.
    pub index: usize,
    /// Whole-key Bloom filters.
    pub filters: usize,
    /// Prefix Bloom filters.
    pub prefix_filters: usize,
    /// Footers.
    pub footer: usize,
    /// Physical chunk metadata and prepared dictionary memory.
    pub physical: usize,
    /// Blocks in the level's runs.
    pub blocks: usize,
}

/// Pinned roots for all keyspaces.
type Pictures = std::collections::BTreeMap<u32, std::sync::Arc<super::catalog::Picture>>;
type Packed = crate::run::Run<Vec<u8>>;

/// Every keyspace's runs by level, level 0 first and the bottom level
/// last: a keyspace with fewer levels adds its levels below level 0 to the
/// deepest ones, so that every keyspace's bottom level is the last.
fn aligned_levels<'a>(
    state: &'a super::SharedState,
    pictures: Option<&'a Pictures>,
) -> Vec<Vec<&'a Packed>> {
    if let Some(pictures) = pictures {
        let depth = pictures
            .values()
            .map(|p| p.depth())
            .max()
            .unwrap_or(0)
            .max(1);
        let mut levels = vec![Vec::new(); depth + 1];
        for pic in pictures.values() {
            for (level, file) in pic.files() {
                if let (Some(n), super::catalog::Data::Packed(run)) = (level, &file.data) {
                    levels[depth - n].push(run);
                }
            }
        }
        return levels;
    }
    let depth = state
        .keyspaces
        .values()
        .map(|space| space.levels.depth())
        .max()
        .unwrap_or(1);
    let mut levels = vec![Vec::new(); depth + 1];
    for space in state.keyspaces.values() {
        levels[0].extend(space.levels.level0().runs().map(|r| &r.run));
        for (n, runs) in space.levels.deeper().iter().rev().enumerate() {
            levels[depth - n].extend(runs.iter().map(|r| &r.run));
        }
    }
    levels
}

fn unique<'a>(runs: &[&'a Packed]) -> impl Iterator<Item = &'a Packed> {
    let mut seen = std::collections::HashSet::new();
    runs.iter()
        .copied()
        .filter(move |r| seen.insert(r.storage_id()))
}

fn waiting_level(
    pictures: &Pictures,
    dictionaries: &mut std::collections::HashSet<u64>,
) -> LevelMemory {
    let mut level = LevelMemory::default();
    let mut memory = crate::run::waiting::Memory::default();
    let mut files = std::collections::HashSet::new();
    for pic in pictures.values() {
        for (_, file) in pic.files() {
            if let super::catalog::Data::Waiting(keys) = &file.data
                && files.insert(std::sync::Arc::as_ptr(keys))
            {
                keys.measure(&mut memory);
                level.records += keys.n;
                level.raw += keys.weight as usize;
                for d in keys.dictionaries() {
                    if dictionaries.insert(d.id) {
                        level.dictionaries += d.bytes.len();
                        level.physical += d.memory() - d.bytes.len();
                    }
                }
            }
        }
    }
    level.runs = files.len();
    level.frames = memory.encoded + memory.frames;
    level.blocks = memory.blocks;
    level.index = memory.index;
    level.filters = memory.filters;
    level.prefix_filters = memory.prefixes;
    level.physical += memory.held - memory.filters - memory.prefixes;
    level
}

/// Memory of each level over every keyspace, level 0 first and the bottom
/// level last, as [`streaming_shape`] aligns them.
pub fn levels(engine: &Engine) -> Vec<LevelMemory> {
    let state = engine.core.read_shared();
    let pictures = engine.core.waves.as_ref().map(|pool| pool.pictures());
    let mut dictionaries = std::collections::HashSet::new();
    let waiting = pictures
        .as_ref()
        .map(|pics| waiting_level(pics, &mut dictionaries));
    let mut levels: Vec<_> = aligned_levels(&state, pictures.as_ref())
        .iter()
        .map(|runs| {
            let mut level = LevelMemory {
                runs: runs.len(),
                ..LevelMemory::default()
            };
            for run in unique(runs) {
                let m = run.memory();
                level.records += m.records;
                level.raw += m.raw;
                level.frames += m.frames;
                level.dictionaries += m.dictionaries;
                level.segment_table += m.segment_table;
                level.index += m.index;
                level.filters += m.filters;
                level.prefix_filters += m.prefix_filters;
                level.footer += m.footer;
                level.physical += m.physical;
                level.blocks += run.view().block_count();
                if let Some(dictionary) = run.dictionary()
                    && dictionaries.insert(dictionary.id)
                {
                    level.dictionaries += dictionary.bytes.len();
                    level.physical += dictionary.memory() - dictionary.bytes.len();
                }
            }
            level
        })
        .collect();
    if let Some(waiting) = waiting {
        levels[0] = waiting;
    }
    for space in state.keyspaces.values() {
        if let Some(dictionary) = space.dictionaries.active()
            && dictionaries.insert(dictionary.id)
        {
            let level = levels.last_mut().expect("a bottom level");
            level.dictionaries += dictionary.bytes.len();
            level.physical += dictionary.memory() - dictionary.bytes.len();
        }
    }
    levels
}

/// Maps each physical run's storage identity to its aligned level index
/// (`0` for level 0 through `depth` for the bottom level), returning
/// `(depth, map)`.
pub fn run_levels(engine: &Engine) -> (usize, std::collections::HashMap<usize, usize>) {
    let state = engine.core.read_shared();
    let pictures = engine.core.waves.as_ref().map(|pool| pool.pictures());
    let levels = aligned_levels(&state, pictures.as_ref());
    let depth = levels.len().saturating_sub(1);
    let mut map = std::collections::HashMap::new();
    for (level, runs) in levels.iter().enumerate() {
        for run in unique(runs) {
            map.insert(run.storage_id(), level);
        }
    }
    (depth, map)
}

/// Published run shape, aligned at the bottom level.
#[derive(Clone, Debug, Default)]
pub struct StreamingShape {
    /// Published run counts, level 0 first and bottom level last.
    pub runs_per_level: Vec<usize>,
    /// Maximum number of runs whose key ranges overlap.
    pub max_overlap: usize,
    /// Number of level-0 runs or waiting files.
    pub level0_runs: usize,
    /// Number of physical bottom runs.
    pub bottom_runs: usize,
    /// Mean serialized bytes per physical bottom run.
    pub bottom_mean_stored_bytes: usize,
    /// Published bounded views (aliases of a physical run).
    pub bounded_views: usize,
    /// Serialized bytes of all published physical runs.
    pub stored_bytes: usize,
}

/// Summarizes the currently published shape after the caller drains the
/// engine, over every keyspace: levels align at the bottom, as in
/// [`levels`], and `max_overlap` is the most of any keyspace.
pub fn streaming_shape(engine: &Engine) -> StreamingShape {
    let state = engine.core.read_shared();
    let pictures = engine.core.waves.as_ref().map(|pool| pool.pictures());
    let levels = aligned_levels(&state, pictures.as_ref());
    let bottom = levels.last().map_or(&[][..], Vec::as_slice);
    // Bounded views keep their physical run's ID, so each physical run
    // counts once however many views of it are published.
    let mut seen = std::collections::HashSet::new();
    let stored_bytes: usize = levels
        .iter()
        .flatten()
        .filter(|run| seen.insert(run.storage_id()))
        .map(|run| run.stored_len())
        .sum();
    seen.clear();
    let physical_bottom: Vec<_> = bottom
        .iter()
        .filter(|run| seen.insert(run.storage_id()))
        .collect();
    let bottom_runs = physical_bottom.len();
    let bottom_bytes: usize = physical_bottom.iter().map(|run| run.stored_len()).sum();
    let mut counts: Vec<_> = levels.iter().map(Vec::len).collect();
    let max_overlap = if let Some(pictures) = &pictures {
        counts[0] = pictures
            .values()
            .map(|p| p.files().filter(|(level, _)| level.is_none()).count())
            .sum();
        pictures
            .values()
            .map(|p| {
                super::overlap(
                    p.files()
                        .flat_map(|(_, f)| {
                            let (lo, hi) = f.bounds();
                            [(lo, false), (hi, true)]
                        })
                        .collect(),
                )
            })
            .max()
            .unwrap_or(0)
    } else {
        state
            .keyspaces
            .values()
            .map(|space| super::deepest_overlap(&space.runs))
            .max()
            .unwrap_or(0)
    };
    let waiting = pictures
        .as_ref()
        .map(|p| waiting_level(p, &mut Default::default()))
        .unwrap_or_default();
    StreamingShape {
        max_overlap,
        level0_runs: counts[0],
        runs_per_level: counts,
        bottom_runs,
        bottom_mean_stored_bytes: bottom_bytes.checked_div(bottom_runs).unwrap_or(0),
        bounded_views: levels
            .iter()
            .flatten()
            .filter(|run| run.slice().is_some())
            .count(),
        stored_bytes: stored_bytes + waiting.frames + waiting.index,
    }
}

/// Sequence erasure in leveled bottom jobs. Zero for wave catalogs.
pub fn erasure(engine: &Engine) -> Erasure {
    engine.core.chunks.erasure_counters()
}

pub use crate::chunk::CopyForward;

/// What merges into the bottom level copied forward.
pub fn copy_forward(engine: &Engine) -> CopyForward {
    engine.core.chunks.copy_counters()
}

pub use crate::run::SegmentSample;
pub use crate::run::copy_audit::SegmentCopy;

/// Starts auditing, for every later merge into the bottom level in this
/// process, which bottom input blocks could be copied verbatim.
pub fn enable_copy_audit() {
    crate::run::copy_audit::enable();
}

/// Drains the bottom input segments audited so far, one entry per segment
/// and merge (a segment split between parallel builders appears twice), and
/// the raw bytes of the other (upper-level) inputs' blocks those merges
/// decoded.
pub fn take_copy_audit() -> (Vec<SegmentCopy>, u64) {
    crate::run::copy_audit::take()
}

/// Every `every`-th Zstandard segment of every keyspace's bottom-level
/// physical runs, decoded, with its dictionary and the builder's
/// block-size hint.
pub fn bottom_segments(engine: &Engine, every: usize) -> Vec<SegmentSample> {
    let state = engine.core.read_shared();
    let pictures = engine.core.waves.as_ref().map(|pool| pool.pictures());
    let levels = aligned_levels(&state, pictures.as_ref());
    let bottom = levels.last().map_or(&[][..], Vec::as_slice);
    let mut out = Vec::new();
    let mut ordinal = 0usize;
    let mut keep = || {
        ordinal += 1;
        (ordinal - 1).is_multiple_of(every.max(1))
    };
    for run in unique(bottom) {
        run.segment_samples(&mut keep, &mut out);
    }
    out
}

/// Raw block bytes of every keyspace's bottom-level physical runs.
pub fn bottom_raw(engine: &Engine) -> usize {
    let state = engine.core.read_shared();
    let pictures = engine.core.waves.as_ref().map(|pool| pool.pictures());
    let levels = aligned_levels(&state, pictures.as_ref());
    let bottom = levels.last().map_or(&[][..], Vec::as_slice);
    unique(bottom).map(|run| run.raw_len()).sum()
}

static MEMORY_OBSERVER: std::sync::OnceLock<fn(&str, EngineStats)> = std::sync::OnceLock::new();

/// Install a process-wide maintenance boundary sampler for repository tools.
pub fn set_memory_observer(observer: fn(&str, EngineStats)) {
    assert!(MEMORY_OBSERVER.set(observer).is_ok());
}
pub(super) fn observe_flush(core: &super::Core) {
    if let Some(observer) = MEMORY_OBSERVER.get() {
        observer("flush_after_build", core.stats());
    }
}
pub(super) fn observe(reason: &str, stats: EngineStats) {
    if let Some(observer) = MEMORY_OBSERVER.get() {
        observer(reason, stats);
    }
}
/// One completed bottom job, including all its separately published pieces.
#[derive(Clone, Copy, Debug)]
pub struct BottomJob {
    /// Atomic range publications.
    pub pieces: usize,
    /// Stored bytes of bottom inputs rewritten, counted once.
    pub bottom_bytes: usize,
    /// Stored output of all pieces.
    pub output_bytes: usize,
    /// Largest piece output, including held metadata, before publication.
    pub peak_output_bytes: usize,
}
static JOB_OBSERVER: std::sync::OnceLock<fn(BottomJob)> = std::sync::OnceLock::new();
/// Install the repository tool's per-job counter sink.
pub fn set_bottom_job_observer(observer: fn(BottomJob)) {
    assert!(JOB_OBSERVER.set(observer).is_ok());
}
pub(super) fn bottom_job(
    pieces: usize,
    bottom_bytes: usize,
    output_bytes: usize,
    peak_output_bytes: usize,
) {
    if let Some(observer) = JOB_OBSERVER.get() {
        observer(BottomJob {
            pieces,
            bottom_bytes,
            output_bytes,
            peak_output_bytes,
        });
    }
}

/// Activity within a single publication, including budgeted parts.
#[derive(Default)]
pub(super) struct BuildActivity {
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
    parts: std::sync::atomic::AtomicUsize,
    busy: std::sync::atomic::AtomicU64,
    limited: std::sync::atomic::AtomicBool,
}

impl BuildActivity {
    pub(super) fn measure<T>(&self, build: impl FnOnce() -> T) -> T {
        use std::sync::atomic::Ordering::Relaxed;
        let active = self.active.fetch_add(1, Relaxed) + 1;
        self.peak.fetch_max(active, Relaxed);
        let started = std::time::Instant::now();
        let result = build();
        self.active.fetch_sub(1, Relaxed);
        self.busy
            .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
        result
    }

    pub(super) fn planned(&self, parts: usize, limited: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        self.parts.store(parts, Relaxed);
        self.limited.store(limited, Relaxed);
    }

    pub(super) fn record(&self, job: &mut PieceJob) {
        use std::sync::atomic::Ordering::Relaxed;
        if self.limited.load(Relaxed) {
            job.mode = "workspace";
        }
        let parts = self.parts.load(Relaxed);
        if parts > 1 {
            job.pieces = parts;
            job.max_active = self.peak.load(Relaxed);
            job.piece_build_ns = self.busy.load(Relaxed);
        }
    }
}

/// Per-job piece concurrency and admission statistics.
#[derive(Clone, Debug)]
pub struct PieceJob {
    /// Execution path: `"concurrent"`, `"serial"`, or `"single"`. A build
    /// forced to one worker by partition scratch or workspace reports `"workspace"`.
    pub mode: &'static str,
    /// Destination level index, or `usize::MAX` if not a level.
    pub dest_level: usize,
    /// Whether the destination is the bottom level.
    pub bottom: bool,
    /// Number of build pieces, including parts of a single publication.
    pub pieces: usize,
    /// Peak simultaneous builders for one publication, or peak admitted
    /// pieces when the merge publishes several ranges.
    pub max_active: usize,
    /// Total job wall time in nanoseconds.
    pub wall_ns: u64,
    /// Sum of individual piece build times in nanoseconds.
    pub piece_build_ns: u64,
    /// Pieces that waited in admission for capacity.
    pub waited_pieces: usize,
    /// Total worker-thread nanoseconds spent waiting in admission for capacity.
    pub take_wait_ns: u64,
    /// Pipeline shared capacity in bytes (`0` outside the concurrent pipeline).
    pub capacity: usize,
    /// Per-piece output budget floor in bytes (`0` outside the concurrent pipeline).
    pub output_budget: usize,
    /// Initial per-piece output requests in bytes.
    pub requests: Vec<usize>,
    /// Piece retries after an output limit was reached.
    pub retries: usize,
    /// Stored input bytes of this merge.
    pub input_bytes: usize,
    /// Stored output bytes of this merge.
    pub output_bytes: usize,
}
static PIECE_JOB_OBSERVER: std::sync::OnceLock<fn(PieceJob)> = std::sync::OnceLock::new();
/// Install the repository tool's per-merge piece concurrency sink.
pub fn set_piece_job_observer(observer: fn(PieceJob)) {
    assert!(PIECE_JOB_OBSERVER.set(observer).is_ok());
}
pub(super) fn piece_job(job: PieceJob) {
    if let Some(observer) = PIECE_JOB_OBSERVER.get() {
        observer(job);
    }
}

/// Concurrent-piece memory and writer-backpressure counters.
#[derive(Clone, Copy, Debug, Default)]
pub struct Maintenance {
    /// Current unpublished bytes, including conservative metadata allowances.
    pub unpublished_bytes: usize,
    /// Peak of that counter, measured before output copies are allocated.
    pub peak_unpublished_bytes: usize,
    /// Largest job's aggregate output allowance.
    pub output_limit: usize,
    /// Largest sum of running pieces' output reservations.
    pub peak_reserved_bytes: usize,
    /// Most simultaneously building pieces.
    pub peak_active_pieces: usize,
    /// Pieces retried after an estimate proved too small.
    pub piece_retries: usize,
    /// Sum of writer nanoseconds waiting at admission, frozen tables and L0 stop.
    pub writer_wait_ns: u64,
    /// Writer waits at the level-0 stop (one per loop iteration).
    pub level0_waits: u64,
    /// Writer nanoseconds waiting at the level-0 stop.
    pub level0_wait_ns: u64,
    /// Writer nanoseconds waiting on frozen memtable flushes.
    pub flush_wait_ns: u64,
    /// Flush worker nanoseconds spent building and publishing flushes.
    pub flush_busy_ns: u64,
    /// Compaction worker nanoseconds spent executing merges.
    pub merge_busy_ns: u64,
    /// Sum of merge worker thread nanoseconds spent building and publishing pieces.
    pub merge_thread_busy_ns: u64,
    /// Writer nanoseconds waiting on memory-limit admission or reclamation.
    pub memory_wait_ns: u64,
    /// Reader acquisitions that entered the writer-priority gate.
    pub gate_waits: u64,
    /// Exclusive state-lock acquisitions.
    pub write_locks: u64,
    /// Nanoseconds exclusive acquisitions spent from entry until they held
    /// the state lock, the writer-priority gate included. Timing costs two
    /// clock reads per acquisition in diagnostics builds.
    pub write_lock_wait_ns: u64,
    /// Shared state-lock acquisitions.
    pub read_locks: u64,
    /// Catalog read-lock acquisitions, including writer admission and readers.
    pub catalog_read_locks: u64,
    /// Nanoseconds shared acquisitions spent waiting for the state lock, the
    /// writer-priority gate included. A lock that was free at once adds
    /// nothing and reads no clock.
    pub read_lock_wait_ns: u64,
    /// Write groups executed through a partition's write queue.
    pub write_groups: u64,
    /// Write requests applied through a partition's write queue.
    pub grouped_writes: u64,
    /// Combined group-size counts: sizes 1..=8, then 9..=16 and 17+.
    pub write_group_sizes: [u64; super::write_queue::GROUP_SIZE_BUCKETS],
    /// Output bytes published by timing- or pressure-driven compactions.
    pub forced_compaction_bytes: u64,
    /// Output bytes published by the tail cascades of complete passes.
    pub tail_compaction_bytes: u64,
    /// Merges of two small neighbouring runs.
    pub neighbour_merges: u64,
    /// Dictionary training attempts that compared a candidate.
    pub dictionary_trainings: u64,
    /// Of those, attempts that adopted the candidate.
    pub dictionary_adoptions: u64,
    /// Record cache lookups that hit.
    pub record_cache_hits: u64,
    /// Record cache lookups that missed.
    pub record_cache_misses: u64,
    /// Bytes charged to the record cache.
    pub record_cache_bytes: usize,
}
/// Read counters without acquiring the engine state lock.
pub fn maintenance(engine: &Engine) -> Maintenance {
    use std::sync::atomic::Ordering::Relaxed;
    let p = &engine.core.resources;
    let (current, peak) = p.outputs.snapshot();
    let records = engine.core.records.as_ref();
    let (hits, misses) = records.map_or((0, 0), |records| records.lookups());
    Maintenance {
        unpublished_bytes: current,
        peak_unpublished_bytes: peak,
        output_limit: p.output_limit.load(Relaxed),
        peak_reserved_bytes: p.peak_reserved.load(Relaxed),
        peak_active_pieces: p.peak_active.load(Relaxed),
        piece_retries: p.piece_retries.load(Relaxed),
        writer_wait_ns: p.writer_wait_ns.load(Relaxed),
        level0_waits: p.level0_waits.load(Relaxed),
        level0_wait_ns: p.level0_wait_ns.load(Relaxed),
        flush_wait_ns: p.flush_wait_ns.load(Relaxed),
        flush_busy_ns: p.flush_busy_ns.load(Relaxed),
        merge_busy_ns: p.merge_busy_ns.load(Relaxed),
        merge_thread_busy_ns: p.merge_thread_busy_ns.load(Relaxed),
        memory_wait_ns: p.memory_wait_ns.load(Relaxed),
        gate_waits: p.gate_waits.load(Relaxed),
        write_locks: p.write_locks.load(Relaxed),
        write_lock_wait_ns: p.write_lock_wait_ns.load(Relaxed),
        read_locks: p.read_locks(),
        catalog_read_locks: p.catalog_read_locks.load(Relaxed),
        read_lock_wait_ns: p.read_lock_wait_ns.load(Relaxed),
        write_groups: p.write_groups.load(Relaxed),
        grouped_writes: p.grouped_writes.load(Relaxed),
        write_group_sizes: std::array::from_fn(|i| p.write_group_sizes[i].load(Relaxed)),
        forced_compaction_bytes: p.forced_compaction_bytes.load(Relaxed),
        tail_compaction_bytes: p.tail_compaction_bytes.load(Relaxed),
        neighbour_merges: p.neighbour_merges.load(Relaxed),
        dictionary_trainings: p.dictionary_trainings.load(Relaxed),
        dictionary_adoptions: p.dictionary_adoptions.load(Relaxed),
        record_cache_hits: hits,
        record_cache_misses: misses,
        record_cache_bytes: records.map_or(0, |records| records.charged()),
    }
}

/// Generation cascades opened by live keyspaces on the leveled path.
/// With wave catalogs, the current number of keyspaces owing a final
/// fold, including single stripes due for a dictionary rewrite.
pub fn cascades(engine: &Engine) -> u64 {
    if let Some(pool) = &engine.core.waves {
        return pool.pending_folds();
    }
    let state = engine.core.read_shared();
    state
        .keyspaces
        .values()
        .map(|space| space.levels.cascades)
        .sum()
}

/// Output bytes published by timing- or pressure-driven compactions.
pub fn forced_compaction_bytes(engine: &Engine) -> u64 {
    engine
        .core
        .resources
        .forced_compaction_bytes
        .load(std::sync::atomic::Ordering::Relaxed)
}

/// Returns the peak level-0 ticket count (waiting rows in any one wave
/// catalog), resetting the peak to the current count.
pub fn take_max_level0_flushes(engine: &Engine) -> usize {
    if let Some(pool) = &engine.core.waves {
        return pool.take_peak_waiting();
    }
    let mut shared = engine.core.write_shared();
    let current = shared.level0_flushes;
    std::mem::replace(&mut shared.max_level0_flushes, current)
}

/// Resets the recorded peak of charged build workspace to the current
/// charge and returns it.
pub fn take_peak_build_workspace(engine: &Engine) -> usize {
    engine.core.chunks.ledger().take_workspace_peak()
}

/// Flush groups the deepest keyspace's level 0 holds runs of now.
pub fn level0_flushes(engine: &Engine) -> usize {
    if let Some(pool) = &engine.core.waves {
        return pool
            .pictures()
            .values()
            .map(|p| p.waiting_rows())
            .max()
            .unwrap_or(0);
    }
    engine.core.read_shared().level0_flushes
}

/// Only the leveled scheduler uses this lock. On that path it holds
/// off new compaction jobs until the guard drops, after any job in
/// progress has begun. Writers still stop at the level-0 stop, so a caller
/// that writes while holding it must stay below the stop or deadlock.
pub fn hold_compaction(engine: &Engine) -> std::sync::MutexGuard<'_, ()> {
    engine
        .core
        .compacting
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Performs one eager compaction step with the caller's workspace, and
/// returns whether one was eligible. Serializes with other compactions.
/// On wave catalogs drains the pool, advances outstanding final fold
/// deadlines once and reports whether the advance published work. The
/// pool uses its own workspaces and still respects the memory limit.
///
/// # Errors
/// [`ErrorKind::Corruption`](crate::ErrorKind::Corruption) for a read
/// failure.
///
/// # Panics
/// Panics if the state lock is poisoned or a synchronous builder panics.
pub fn compact_step(engine: &Engine, workspace: &mut MergeWorkspace) -> crate::Result<bool> {
    if let Some(pool) = &engine.core.waves {
        let _open = engine.shared.enter()?;
        return Ok(pool.eager(&engine.core)?);
    }
    Ok(engine.core.compact_step(workspace)?.is_some())
}

/// Cumulative cohorts frozen, level-0 tags (including recovered tags), and
/// timing-determined rotations. Wave catalogs have no tags, so the middle
/// count is zero. Flush job count is `EngineStats::flushes`.
pub fn flush_ticket_counts(engine: &Engine) -> (u64, u64, u64) {
    let core = &engine.core;
    let (rotations, timing_rotations) = core.cohorts.counts();
    (
        rotations,
        core.read_shared()
            .keyspaces
            .values()
            .map(|s| s.levels.next_flush())
            .sum(),
        timing_rotations,
    )
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use crate::engine::Options;

    #[test]
    fn point_filter_probes_exclude_range_and_sequence_pruning() {
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.test_keyspace();
        for value in [b"old", b"new"] {
            ks.put(b"a", value).unwrap();
            ks.put(b"z", value).unwrap();
            engine.flush().unwrap();
        }
        let mut reader = engine.reader();
        assert!(reader.get(&ks, b"b").unwrap().is_none());
        // A packed bottom row has no key filter. Only the newer
        // waiting row contributes a probe on that layout.
        let probes = if engine.core.waves.is_some() { 1 } else { 2 };
        assert_eq!(reader.counters().filter_probes, probes);
        assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"new"[..]));
        assert_eq!(reader.counters().filter_probes, probes + 1);
        assert!(reader.get(&ks, b"0").unwrap().is_none());
        assert_eq!(reader.counters().filter_probes, probes + 1);
        let shape = streaming_shape(&engine);
        assert_eq!(
            shape.runs_per_level.iter().sum::<usize>(),
            engine.engine_stats().runs
        );
        assert_eq!(shape.stored_bytes, engine.engine_stats().run_bytes);
        assert_eq!(shape.bounded_views, 0);
    }

    #[test]
    fn streaming_shape_reports_key_overlap_not_flush_count() {
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.test_keyspace();
        for key in [b"a", b"m", b"z"] {
            ks.put(key, b"value").unwrap();
            engine.flush().unwrap();
        }
        let shape = streaming_shape(&engine);
        if engine.core.waves.is_some() {
            assert_eq!((shape.level0_runs, shape.bottom_runs), (0, 3));
        } else {
            assert_eq!(shape.level0_runs, 3);
        }
        assert_eq!(shape.max_overlap, 1);
        assert_eq!(shape.max_overlap, engine.engine_stats().max_overlap);
    }

    #[test]
    fn block_observer_reports_run_levels_crc_and_false_positives() {
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.test_keyspace();
        for i in 0..2_000u32 {
            let k = (i * 2).to_be_bytes();
            ks.put(&k, b"value payload for compression test").unwrap();
        }
        engine.flush().unwrap();
        let (depth, map) = run_levels(&engine);
        assert!(depth >= 1);
        assert_eq!(map.len(), 1);
        let (&run_id, &level) = map.iter().next().unwrap();
        assert_eq!(level, usize::from(engine.core.waves.is_some()));

        let seen = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let sink = std::rc::Rc::clone(&seen);
        let mut reader = engine.reader();
        let mut repeated = 0;
        with_block_observer(Box::new(move |ev| sink.borrow_mut().push(ev)), || {
            assert!(reader.get(&ks, &20u32.to_be_bytes()).unwrap().is_some());
            assert!(reader.get(&ks, &20u32.to_be_bytes()).unwrap().is_some());
            repeated = seen.borrow().len();
            for i in 0..2_000u32 {
                let odd = (i * 2 + 1).to_be_bytes();
                assert!(reader.get(&ks, &odd).unwrap().is_none());
            }
        });
        let events = seen.borrow();
        // The repeated lookup reuses the block the first one decoded.
        assert_eq!(repeated, 1);
        assert!(events.len() >= 2);
        assert_eq!(events[0].run_id, run_id);
        assert!(events[0].compressed);
        assert!(events[0].decoded_bytes > 0);
        let counters = reader.counters();
        assert_eq!(counters.blocks_loaded as usize, events.len());
        assert!(counters.crc_bytes > 0);
        if engine.core.waves.is_some() {
            assert_eq!(
                (counters.filter_probes, counters.filter_false_positives),
                (0, 0)
            );
        } else {
            assert!(counters.filter_probes >= 2_000);
            assert!(counters.filter_false_positives > 0);
            assert!(counters.filter_false_positives < 100);
        }
        assert!(maintenance(&engine).write_locks >= 2_000);
    }
}

/// A changed keyspace directory. Removed identities are absent from the new
/// directory; snapshots and active readers can still retain their backings.
#[derive(Clone, Debug)]
pub struct Publication {
    /// Engine-local keyspace number.
    pub keyspace: u32,
    /// New record-cache generation.
    pub generation: u64,
    /// Backings no longer in this keyspace directory.
    pub removed: Vec<u64>,
}

static PUBLICATION_OBSERVER: std::sync::OnceLock<fn(Publication)> = std::sync::OnceLock::new();

/// Installs a process-wide publication sampler. Called under the publication
/// lock: the callback must not call back into the engine.
pub fn set_publication_observer(observer: fn(Publication)) {
    assert!(PUBLICATION_OBSERVER.set(observer).is_ok());
}

pub(super) fn observe_publication(id: u32, old: &super::RunDirectory, new: &super::RunDirectory) {
    if let Some(observer) = PUBLICATION_OBSERVER.get() {
        let identities = |directory: &super::RunDirectory| -> std::collections::BTreeSet<u64> {
            directory
                .group_slices()
                .flat_map(|(_, _, runs)| runs.iter())
                .map(|r| r.run.cache_identity())
                .collect()
        };
        let removed = identities(old)
            .difference(&identities(new))
            .copied()
            .collect();
        observer(Publication {
            keyspace: id,
            generation: new.generation(),
            removed,
        });
    }
}

pub(super) fn observe_catalog(
    id: u32,
    old: Option<&super::catalog::Picture>,
    new: Option<&super::catalog::Picture>,
) {
    let Some(observer) = PUBLICATION_OBSERVER.get() else {
        return;
    };
    let identities = |picture: Option<&super::catalog::Picture>| {
        picture
            .into_iter()
            .flat_map(|p| p.files())
            .filter_map(|(_, f)| match &f.data {
                super::catalog::Data::Packed(run) => Some(run.cache_identity()),
                super::catalog::Data::Waiting(_) => None,
            })
            .collect::<std::collections::BTreeSet<_>>()
    };
    observer(Publication {
        keyspace: id,
        generation: new.map_or(0, |p| p.generation),
        removed: identities(old)
            .difference(&identities(new))
            .copied()
            .collect(),
    });
}

/// Current directory generations in engine-local keyspace-number order.
pub fn directory_generations(engine: &Engine) -> Vec<(u32, u64)> {
    engine
        .core
        .read_shared()
        .keyspaces
        .iter()
        .map(|(&id, s)| {
            (
                id,
                engine.core.waves.as_ref().map_or_else(
                    || s.directory.generation(),
                    |pool| pool.picture(id).map_or(0, |p| p.generation),
                ),
            )
        })
        .collect()
}

/// The record cache's actual randomized hash of a stored key, for policy replay.
/// Returns `None` when the record cache is disabled.
pub fn record_hash(engine: &Engine, keyspace: u32, key: &[u8]) -> Option<u64> {
    let mut stored = super::KeyPrefix::new(keyspace).as_bytes().to_vec();
    stored.extend_from_slice(key);
    engine.core.records.as_ref().map(|r| r.hash(&stored))
}

/// Empties the block cache, if enabled, so that a replay starts cold.
pub fn clear_block_cache(engine: &Engine) {
    if let Some(blocks) = &engine.core.blocks {
        blocks.shed(usize::MAX);
    }
}

/// Returns and resets `(prefix_hashes, records_visited)` computed while
/// building runs (excluding checkpoint validation).
pub fn take_prefix_hashes_built() -> (u64, u64) {
    crate::run::take_prefix_hashes_built()
}

#[cfg(test)]
mod cache_trace_tests {
    use super::*;
    use crate::{Compression, Options};
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::Mutex;

    #[test]
    fn lookup_observers_include_memo_hits_and_restore_outer_sinks() {
        for compression in [Compression::Zstd, Compression::Uncompressed] {
            let engine = Engine::in_memory(Options {
                compression,
                background_compaction: None,
                ..Options::default()
            })
            .unwrap();
            let ks = engine.keyspace("data").unwrap();
            for i in 0..1000u32 {
                ks.put(&i.to_be_bytes(), b"a repeated value that compresses well")
                    .unwrap();
            }
            engine.flush().unwrap();
            ks.put(b"active", b"in memory").unwrap();
            let outer = Rc::new(RefCell::new(Vec::new()));
            let inner = Rc::new(RefCell::new(Vec::new()));
            let outer_sink = Rc::clone(&outer);
            let inner_sink = Rc::clone(&inner);
            let mut reader = engine.reader();
            with_lookup_observer(Box::new(move |b| outer_sink.borrow_mut().push(b)), || {
                assert_eq!(reader.get(&ks, b"active").unwrap(), Some(&b"in memory"[..]));
                assert!(reader.get(&ks, &10u32.to_be_bytes()).unwrap().is_some());
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    with_lookup_observer(
                        Box::new(move |b| inner_sink.borrow_mut().push(b)),
                        || {
                            assert!(reader.get(&ks, &10u32.to_be_bytes()).unwrap().is_some());
                            panic!("restore the outer observer");
                        },
                    );
                }));
                assert!(result.is_err());
                assert!(reader.get(&ks, &10u32.to_be_bytes()).unwrap().is_some());
            });
            assert_eq!(outer.borrow().len(), 2);
            assert_eq!(inner.borrow().len(), 1);
            let first = outer.borrow()[0];
            assert!(first.cache_id > 0);
            assert_eq!(first.buffer, 0);
            assert_eq!(first.compressed, compression == Compression::Zstd);
            assert_eq!(outer.borrow()[1].cache_id, first.cache_id);
            assert_eq!(inner.borrow()[0].block, first.block);
            assert_eq!(
                reader.counters().blocks_loaded,
                if first.compressed { 1 } else { 3 }
            );
            assert!(reader.get(&ks, &10u32.to_be_bytes()).unwrap().is_some());
            assert_eq!(outer.borrow().len(), 2);
        }
    }

    #[test]
    fn publications_report_removed_backings_and_preserve_unchanged_ones() {
        static EVENTS: Mutex<Vec<Publication>> = Mutex::new(Vec::new());
        set_publication_observer(|p| EVENTS.lock().unwrap().push(p));
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let ks = engine.keyspace("data").unwrap();
        ks.put(b"a", b"first").unwrap();
        engine.flush().unwrap();
        let first_generation = directory_generations(&engine)[0].1;
        let source = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&source);
        let mut reader = engine.reader();
        with_lookup_observer(Box::new(move |b| sink.borrow_mut().push(b)), || {
            assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"first"[..]));
        });
        let source = source.borrow()[0].cache_id;
        ks.put(b"z", b"second").unwrap();
        engine.flush().unwrap();
        let second_generation = directory_generations(&engine)[0].1;
        assert_ne!(first_generation, second_generation);
        let events = EVENTS.lock().unwrap();
        assert!(events.iter().any(|p| p.generation == first_generation));
        let second = events
            .iter()
            .find(|p| p.generation == second_generation)
            .unwrap();
        assert!(!second.removed.contains(&source));
        drop(events);
        if let Some(pool) = &engine.core.waves {
            // An ordered extension needs no rewrite. Overwrite the first
            // key, then track the fold independently of record invalidation.
            ks.put(b"a", b"first").unwrap();
            engine.flush().unwrap();
            let overwrite = directory_generations(&engine)[0].1;
            pool.tidy(&engine.core);
            assert_eq!(directory_generations(&engine)[0].1, overwrite);
        } else {
            let mut merge = MergeWorkspace::new();
            while compact_step(&engine, &mut merge).unwrap() {}
            engine.wait_for_compaction().unwrap();
        }
        let generation = directory_generations(&engine)[0].1;
        assert_ne!(generation, second_generation);
        assert!(
            EVENTS
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.generation > second_generation && p.removed.contains(&source))
        );
        assert_eq!(reader.get(&ks, b"a").unwrap(), Some(&b"first"[..]));
    }
}
