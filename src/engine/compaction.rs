//! Compaction policy, jobs, reports and errors.

use super::*;

/// Soft bounds on optional fan-in and parallel workspace, never refusals.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CompactionPolicy {
    pub(super) max_inputs: usize,
    pub(super) max_input_bytes: usize,
    pub(super) max_workspace_bytes: usize,
    pub(super) max_overlap: usize,
    pub(super) reclaim: bool,
}
impl Default for CompactionPolicy {
    fn default() -> Self {
        Self::for_memory(None)
    }
}
impl CompactionPolicy {
    pub(super) fn for_memory(limit: Option<usize>) -> Self {
        Self {
            max_inputs: MAX_COMPACTION_INPUTS,
            max_input_bytes: limit.map_or(COMPACTION_INPUT_BYTES, |n| {
                (n / 8).clamp(1, COMPACTION_INPUT_BYTES)
            }),
            max_workspace_bytes: limit.map_or(COMPACTION_WORKSPACE_BYTES, |n| {
                (n / 8).clamp(1, COMPACTION_WORKSPACE_BYTES)
            }),
            max_overlap: COMPACTION_TRIGGER,
            reclaim: false,
        }
    }
    /// Parallel builders share an allowance capped by the admission budget.
    pub(super) fn for_threads(limit: Option<usize>, threads: usize) -> Self {
        let workspace = COMPACTION_WORKSPACE_BYTES.saturating_mul(threads.max(1));
        Self {
            max_workspace_bytes: limit.map_or(workspace, |n| (n / 8).clamp(1, workspace)),
            ..Self::for_memory(limit)
        }
    }
    #[cfg(test)]
    pub(super) fn with_test_policy(self, policy: Self) -> Self {
        let max_workspace_bytes = if policy.max_workspace_bytes == COMPACTION_WORKSPACE_BYTES {
            self.max_workspace_bytes
        } else {
            self.max_workspace_bytes.min(policy.max_workspace_bytes)
        };
        Self {
            max_input_bytes: self.max_input_bytes.min(policy.max_input_bytes),
            max_workspace_bytes,
            ..policy
        }
    }
    pub(super) fn fit(&self, target_run_len: usize, level0_stop: usize) -> Fit {
        Fit {
            max_inputs: self.max_inputs,
            max_bytes: self.max_input_bytes,
            max_workspace_bytes: self.max_workspace_bytes,
            trigger: self.max_overlap,
            level0_stop,
            target_run_len,
            block_size: TARGET_BLOCK_COMPRESSED,
        }
    }
}

/// Why a compaction stopped. Earlier pieces of a bottom job remain published.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum CompactionError {
    /// An input run is damaged, or two runs disagree about one update. The
    /// current piece is unchanged; earlier pieces stay published. Retrying
    /// damaged inputs meets the same corruption.
    Read(ReadError),
    /// The selected runs do not occupy their expected positions at
    /// publication. This piece was not published; compactions are serialized,
    /// so this is a defect, reported rather than published.
    Stale,
    /// A single indivisible range exceeds the job's bounded output allowance.
    /// Earlier pieces remain published and this piece changes nothing.
    #[non_exhaustive]
    OutputLimit {
        /// Conservative output bytes needed before the next allocation.
        bytes: usize,
        /// The whole job's unpublished-output allowance.
        limit: usize,
    },
}

impl From<crate::run::CompactBuildError> for CompactionError {
    fn from(error: crate::run::CompactBuildError) -> Self {
        match error {
            crate::run::CompactBuildError::Read(error) => Self::Read(error),
            crate::run::CompactBuildError::OutputLimit { bytes, limit } => {
                Self::OutputLimit { bytes, limit }
            }
        }
    }
}

impl From<ReadError> for CompactionError {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl fmt::Display for CompactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => error.fmt(f),
            Self::OutputLimit { bytes, limit } => write!(
                f,
                "compaction output needs {bytes} bytes, allowance is {limit}"
            ),
            Self::Stale => f.write_str("compaction piece found its inputs moved"),
        }
    }
}

impl std::error::Error for CompactionError {}

/// What kind of step a compaction took.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum CompactionKind {
    /// Runs of one level merged with the runs of the next that they
    /// overlap, into the next.
    #[default]
    Merge,
    /// A run relabelled to the next level, which it overlaps nowhere:
    /// nothing was read or written.
    Move,
    /// Two adjacent small runs of one level merged into one.
    Neighbours,
}

/// What a compaction replaced.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CompactionReport {
    /// What kind of step it was. A move replaces nothing, and every count
    /// below is 0.
    #[cfg(test)]
    pub kind: CompactionKind,
    /// The level the step took its runs from.
    #[cfg(test)]
    pub level: usize,
    /// Runs removed.
    #[cfg(test)]
    pub inputs: usize,
    /// Their stored bytes.
    pub input_bytes: usize,
    /// What they held beside that: key filters and physical segment metadata.
    #[cfg(test)]
    pub input_held_bytes: usize,
    /// Runs published in their place.
    #[cfg(test)]
    pub outputs: usize,
    /// Their stored bytes.
    pub output_bytes: usize,
    /// What they hold beside that: key filters and physical segment metadata.
    pub output_held_bytes: usize,
    /// Whether no other run overlapped the inputs, so that every tombstone
    /// could be dropped.
    #[cfg(test)]
    pub complete: bool,
    /// What the merge read and wrote.
    #[cfg(test)]
    pub stats: CompactStats,
}

/// A compaction whose inputs are chosen and whose output is not built yet.
///
/// It owns the current inputs and overlapping unselected runs. A piecewise
/// job releases each completed range's inputs before building the next.
/// Holding it blocks other compactions, including the background worker's,
/// but not reads, writes or flushes. Abandoning a build changes no directory;
/// pieces published earlier remain visible.
pub(super) struct CompactionJob<'e> {
    pub(super) engine: &'e Core,
    pub(super) _serial: LockGuard<MutexGuard<'e, ()>>,
    /// The keyspace whose runs it compacts.
    pub(super) keyspace: u32,
    /// Cleared when that keyspace is dropped.
    pub(super) live: Arc<AtomicBool>,
    pub(super) inputs: Vec<SharedRun>,
    /// Unselected runs whose key ranges overlap the inputs' span. They may
    /// hold older versions that the inputs' tombstones hide.
    pub(super) others: Vec<SharedRun>,
    pub(super) options: CompactionPolicy,
    #[cfg(test)]
    pub(super) kind: CompactionKind,
    pub(super) level: usize,
    /// Where the output goes.
    pub(super) dest: Dest,
    /// Output into the bottom level, which erases uncontested sequences.
    pub(super) zero_seq: bool,
    pub(super) cuts: OutputCuts,
    /// The source's largest key to advance the source level's cursor past.
    pub(super) cursor: Option<Vec<u8>>,
    /// Stored size of a full target-length run in the destination level.
    pub(super) estimated_run_bytes: usize,
    /// Number of leading level-0 sources, for bottom-range publication.
    pub(super) source_count: usize,
    #[cfg(feature = "diagnostics")]
    pub(super) activity: Arc<diagnostics::BuildActivity>,
    /// Whether settled destination blocks may be copied forward: overlapping
    /// merges into the bottom always do, and disjoint adjacent-bottom merges
    /// do once an absorbed bottom run reaches the minimum copy-forward size.
    pub(super) copy_forward_dests: bool,
    /// Whether it is a step of a tail cascade.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) tail: bool,
    #[cfg(test)]
    pub(super) trace_inputs: Vec<RunIdentity>,
    #[cfg(test)]
    pub(super) trace_outputs: Mutex<Vec<SharedRun>>,
    #[cfg(test)]
    pub(super) trace_cuts: Mutex<Vec<Vec<u8>>>,
}

/// A compaction step chosen under the lock: a job to build or a finished move.
pub(super) enum Begun<'e> {
    Job(Box<CompactionJob<'e>>),
    Done(CompactionReport),
}

impl<'e> CompactionJob<'e> {
    /// Whether its keyspace was dropped since the job began. Keyspace IDs
    /// are never reused, so one re-created under the same name is not it.
    pub(super) fn dropped(&self) -> bool {
        !self.live.load(Ordering::Acquire)
    }

    pub(super) fn input_bytes(&self) -> usize {
        physical_runs(&self.inputs)
            .map(|run| run.run.stored_len())
            .sum()
    }

    #[cfg(test)]
    pub(super) fn input_held_bytes(&self) -> usize {
        physical_runs(&self.inputs)
            .map(|run| run.run.held_bytes())
            .sum()
    }

    pub(super) fn begin_report(&self) -> CompactionReport {
        CompactionReport {
            #[cfg(test)]
            kind: self.kind,
            #[cfg(test)]
            level: self.level,
            #[cfg(test)]
            inputs: self.inputs.len(),
            input_bytes: self.input_bytes(),
            #[cfg(test)]
            input_held_bytes: self.input_held_bytes(),
            #[cfg(test)]
            complete: self.is_complete(),
            ..CompactionReport::default()
        }
    }

    pub(super) fn report(
        &self,
        inputs: &[SharedRun],
        output: &crate::run::Compacted,
    ) -> CompactionReport {
        CompactionReport {
            #[cfg(test)]
            kind: self.kind,
            #[cfg(test)]
            level: self.level,
            #[cfg(test)]
            inputs: inputs.len(),
            input_bytes: physical_runs(inputs).map(|r| r.run.stored_len()).sum(),
            #[cfg(test)]
            input_held_bytes: physical_runs(inputs).map(|r| r.run.held_bytes()).sum(),
            #[cfg(test)]
            outputs: output.runs.len(),
            output_bytes: output.output_bytes,
            output_held_bytes: output.held_bytes,
            #[cfg(test)]
            complete: self.is_complete(),
            #[cfg(test)]
            stats: output.stats,
        }
    }

    /// Returns whether no other run overlaps the inputs, so that every
    /// tombstone can be dropped.
    #[cfg(test)]
    pub(super) fn is_complete(&self) -> bool {
        self.others.is_empty()
    }

    /// Whether the merge copies settled bottom blocks forward: it merges an
    /// upper level into overlapping bottom runs or into absorbed adjacent
    /// bottom runs large enough to preserve their existing frames. Smaller
    /// disjoint merges re-pack blocks together instead of carrying tiny runs
    /// forward.
    pub(super) fn copy_forward(&self) -> bool {
        #[cfg(test)]
        if !self
            .engine
            .copy_forward
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return false;
        }
        self.zero_seq && self.copy_forward_dests
    }

    /// Merges the inputs without the state lock.
    ///
    /// A tombstone is kept if any run in `self.others` (overlapping runs
    /// outside `inputs` that may hold a record at or below the inputs'
    /// newest sequence) has a key range covering its key, since that run may
    /// hold an older value; runs with strictly newer sequences, and flushes
    /// published while the merge builds, hold only newer updates. On an
    /// error nothing is built and the engine is unchanged.
    pub(super) fn build(
        self,
        workspace: &mut MergeWorkspace,
    ) -> Result<BuiltCompaction<'e>, CompactionError> {
        let threads = self.engine.background_threads;
        self.build_with_threads(workspace, Some(threads))
    }

    /// Builds the output in pieces from the inputs, `threads` at once, or
    /// with `None` in one piece.
    pub(super) fn build_with_threads(
        self,
        workspace: &mut MergeWorkspace,
        threads: Option<usize>,
    ) -> Result<BuiltCompaction<'e>, CompactionError> {
        let (output, charge) = self.build_inputs(
            &self.inputs,
            workspace,
            threads,
            self.options.max_workspace_bytes,
            None,
        )?;
        Ok(BuiltCompaction {
            job: self,
            output,
            charge,
        })
    }

    pub(super) fn build_inputs(
        &self,
        inputs: &[SharedRun],
        workspace: &mut MergeWorkspace,
        threads: Option<usize>,
        workspace_allowance: usize,
        budget: Option<Arc<crate::run::OutputBudget>>,
    ) -> Result<(crate::run::Compacted, resources::BuildCharge), CompactionError> {
        let (spec, mut charge) = self.build_spec(inputs, workspace_allowance, budget.as_ref());
        let output = self.build_parallel(Arc::new(spec), workspace, threads);
        // The workspace's buffers and contexts are charged only as part of
        // this build, so they do not outlive it.
        *workspace = MergeWorkspace::new();
        let output = output?;
        self.built(&mut charge);
        Ok((output, charge))
    }

    /// Admission class for this compaction's builds.
    pub(super) fn build_class(&self) -> crate::ledger::BuildClass {
        if self.options.reclaim {
            crate::ledger::BuildClass::Reclaim
        } else {
            crate::ledger::BuildClass::Piece
        }
    }

    /// What building `inputs` reads, and its admitted workspace allowance.
    pub(super) fn build_spec(
        &self,
        inputs: &[SharedRun],
        workspace_allowance: usize,
        budget: Option<&Arc<crate::run::OutputBudget>>,
    ) -> (BuildSpec, resources::BuildCharge) {
        let workspace_bytes = workspace_allowance
            .min(self.engine.resources.piece_bound())
            .max(self.workspace_need(inputs));
        let charge = self
            .engine
            .resources
            .admit_build(self.build_class(), workspace_bytes);
        (self.spec(inputs, workspace_bytes, budget), charge)
    }

    /// The workspace that building `inputs` needs at least.
    pub(super) fn workspace_need(&self, inputs: &[SharedRun]) -> usize {
        crate::run::workspace_estimate_for(
            inputs.iter().map(|run| run.largest_block),
            self.engine.target_block_compressed,
        )
    }

    /// What building `inputs` within `workspace_bytes` reads, for a charge
    /// the caller holds.
    pub(super) fn spec(
        &self,
        inputs: &[SharedRun],
        workspace_bytes: usize,
        budget: Option<&Arc<crate::run::OutputBudget>>,
    ) -> BuildSpec {
        let mut cuts = self.cuts.clone();
        if self.level == 0 && !matches!(self.dest, Dest::Level(0)) {
            let state = self.engine.read_shared();
            if let Some(space) = state.keyspaces.get(&self.keyspace) {
                cuts.progress_inputs = inputs
                    .iter()
                    .map(|input| {
                        space.levels.level0().runs().any(|run| {
                            let source = run.run.key_range().expect(NOT_EMPTY);
                            let view = input.run.key_range().expect(NOT_EMPTY);
                            run.id == input.id && source.min <= view.min && view.max <= source.max
                        })
                    })
                    .collect();
            }
        }
        BuildSpec {
            inputs: inputs.to_vec(),
            others: self.others.clone(),
            // A level-0 tail run keeps every tombstone.
            tail_run: matches!(self.dest, Dest::Level(0)),
            zero_seq: self.zero_seq,
            limits: CompactLimits {
                target_run_len: self.engine.target_run_len,
                max_workspace_bytes: workspace_bytes,
                encoding: self.engine.encoding,
                target_block_compressed: self.engine.target_block_compressed,
                zero_seq: self.zero_seq,
                copy_forward: self.copy_forward(),
            },
            cuts,
            chunks: self.engine.chunks.clone(),
            budget: budget.cloned(),
            #[cfg(feature = "diagnostics")]
            bottom: (crate::run::copy_audit::enabled() && self.copy_forward())
                .then(|| {
                    let state = self.engine.read_shared();
                    // A keyspace dropped since the job began is not audited.
                    let space = state.keyspace(self.keyspace).ok()?;
                    let bottom = space.levels.bottom();
                    Some(
                        inputs
                            .iter()
                            .map(|run| bottom.iter().any(|b| Arc::ptr_eq(b, run)))
                            .collect(),
                    )
                })
                .flatten(),
        }
    }

    /// Each publisher drops its input references before dropping this
    /// charge. The charge's final drop wakes memory waiters.
    pub(super) fn built(&self, charge: &mut resources::BuildCharge) {
        #[cfg(test)]
        {
            let hook = self.engine.after_build.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        charge.begin_publication();
    }

    /// Builds `spec` in pieces on the builder pool, up to `threads` at once,
    /// or in one piece here with `threads` of `None` or a job of one piece.
    pub(super) fn build_parallel(
        &self,
        spec: Arc<BuildSpec>,
        workspace: &mut MergeWorkspace,
        threads: Option<usize>,
    ) -> Result<crate::run::Compacted, CompactionError> {
        let Some(threads) = threads else {
            return spec.build(workspace, None);
        };
        let views: Vec<RunView<'_>> = spec.inputs.iter().map(|run| run.run.view()).collect();
        // Level estimates include indexes and filters. The partitioner
        // weighs only frames, so use the same units for its run target.
        let total: usize = spec
            .inputs
            .iter()
            .map(|r| r.run.stored_len() + r.run.held_bytes())
            .sum();
        let frames: usize = spec.inputs.iter().map(|r| r.run.frame_bytes()).sum();
        let run_bytes =
            (self.estimated_run_bytes as u128 * frames as u128 / total.max(1) as u128) as usize;
        // Each input can have a block straddling the chosen fence. Leave
        // room for those records to avoid a short extra output run, capped
        // at a sixteenth so high fan-in cannot drive the target to zero.
        let slack = spec
            .limits
            .target_block_compressed
            .saturating_mul(views.len());
        let run_bytes = run_bytes.saturating_sub(slack.min(run_bytes / 16));
        let plan = crate::run::plan_pieces(&views, spec.limits, &spec.cuts, threads, run_bytes)?;
        let crate::run::BuildPlan::Parts(plan) = plan else {
            #[cfg(feature = "diagnostics")]
            self.activity.planned(
                1,
                threads > 1 && matches!(plan, crate::run::BuildPlan::Workspace),
            );
            return spec.build(workspace, None);
        };
        #[cfg(feature = "diagnostics")]
        self.activity
            .planned(plan.pieces(), threads > 1 && plan.workers == 1);
        let plan = Arc::new(plan);
        let pieces = (0..plan.pieces()).map(|at| {
            let (spec, plan) = (Arc::clone(&spec), Arc::clone(&plan));
            #[cfg(feature = "diagnostics")]
            let activity = Arc::clone(&self.activity);
            #[cfg(test)]
            let hook = self.engine.before_parallel_piece.lock().unwrap().clone();
            move || {
                #[cfg(test)]
                if let Some(hook) = hook {
                    hook(at);
                }
                let build = || spec.build(&mut MergeWorkspace::new(), Some((&plan, at)));
                #[cfg(feature = "diagnostics")]
                let build = || activity.measure(build);
                build()
            }
        });
        let priority = builders::Priority::Compaction;
        let parts = self.engine.builders.run_all(priority, plan.workers, pieces);
        crate::run::assemble_pieces(&plan, parts)
    }
}

/// What one compaction build reads, owned so that a pool thread can build
/// it or a piece of it.
pub(super) struct BuildSpec {
    inputs: Vec<SharedRun>,
    /// Unselected overlapping runs, which keep tombstones and contest
    /// erasing sequences.
    others: Vec<SharedRun>,
    tail_run: bool,
    zero_seq: bool,
    limits: CompactLimits,
    cuts: OutputCuts,
    chunks: crate::chunk::ChunkPool,
    budget: Option<Arc<crate::run::OutputBudget>>,
    #[cfg(feature = "diagnostics")]
    bottom: Option<Vec<bool>>,
}

impl BuildSpec {
    /// Builds piece `at` of a plan, or with `None` the whole job, within
    /// the budget if any.
    pub(super) fn build(
        &self,
        workspace: &mut MergeWorkspace,
        piece: Option<(&crate::run::PiecePlan, usize)>,
    ) -> Result<crate::run::Compacted, CompactionError> {
        let views: Vec<RunView<'_>> = self.inputs.iter().map(|run| run.run.view()).collect();
        let ranges: Vec<_> = self
            .others
            .iter()
            .map(|run| run.run.key_range().expect(NOT_EMPTY))
            .collect();
        let keep = |key: &[u8]| {
            self.tail_run
                || ranges
                    .iter()
                    .any(|range| range.min <= key && key <= range.max)
        };
        let floors = seq_floors(self.zero_seq, &self.others, &self.inputs);
        let (limits, cuts, build) = (self.limits, &self.cuts, (&self.chunks, &floors[..]));
        #[cfg(feature = "diagnostics")]
        crate::run::copy_audit::set_bottom_inputs(self.bottom.clone());
        let built = match (&self.budget, piece) {
            (budget, Some((plan, at))) => {
                let build = (build.0, build.1, budget.clone());
                crate::run::compact_piece(&views, keep, plan, at, cuts, build).map_err(Into::into)
            }
            (Some(budget), None) => {
                let build = (workspace, build.0, build.1);
                crate::run::compact_limited_in(&views, keep, limits, cuts, build, budget.clone())
                    .map_err(CompactionError::from)
            }
            (None, None) => {
                crate::run::compact_with_in(&views, keep, limits, cuts, workspace, build)
                    .map_err(Into::into)
            }
        };
        #[cfg(feature = "diagnostics")]
        crate::run::copy_audit::set_bottom_inputs(None);
        built
    }
}

/// The runs of `others` that may contest erasing an output sequence of
/// `inputs`, sorted by smallest key. A run whose records are all newer than
/// every input's cannot, nor can any run once the output is not the bottom.
pub(super) fn seq_floors<'a>(
    zero_seq: bool,
    others: &'a [SharedRun],
    inputs: &[SharedRun],
) -> Vec<SeqFloor<'a>> {
    if !zero_seq {
        return Vec::new();
    }
    let newest = inputs.iter().map(|run| run.run.max_seq()).max();
    let mut floors: Vec<_> = others
        .iter()
        .filter(|run| Some(run.run.min_seq()) <= newest)
        .filter_map(|run| SeqFloor::of(&run.run))
        .collect();
    floors.sort_unstable_by_key(|floor| floor.min_key);
    floors
}

impl fmt::Debug for CompactionJob<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompactionJob")
            .field("level", &self.level)
            .field("inputs", &self.inputs.len())
            .field("input_bytes", &self.input_bytes())
            .field("others", &self.others.len())
            .finish_non_exhaustive()
    }
}

/// A compaction with its output built but not visible to anyone.
pub(super) struct BuiltCompaction<'e> {
    pub(super) job: CompactionJob<'e>,
    pub(super) output: crate::run::Compacted,
    // Last even when the job is abandoned without publishing.
    pub(super) charge: resources::BuildCharge,
}

impl BuiltCompaction<'_> {
    /// Publish an ordinary atomic job through the same path as a range piece.
    pub(super) fn publish(self) -> Result<CompactionReport, CompactionError> {
        let Self {
            charge,
            job,
            output,
        } = self;
        let report = job.publish_inputs(&job.inputs, output, true)?;
        #[cfg(test)]
        job.emit_trace(report.output_bytes);
        drop(job);
        drop(charge);
        Ok(report)
    }
}

impl<'e> CompactionJob<'e> {
    #[cfg(test)]
    pub(super) fn emit_trace(&self, output_bytes: usize) {
        let hook = self.engine.on_compaction_step.lock().unwrap().clone();
        let Some(hook) = hook else {
            return;
        };
        let outputs = std::mem::take(&mut *self.trace_outputs.lock().unwrap());
        let cuts = std::mem::take(&mut *self.trace_cuts.lock().unwrap());
        hook(CompactionStepTrace {
            cuts,
            keyspace: self.keyspace,
            level: self.level,
            kind: self.kind,
            inputs: self.trace_inputs.clone(),
            outputs,
            output_bytes,
        });
    }

    pub(super) fn publish_inputs(
        &self,
        inputs: &[SharedRun],
        output: crate::run::Compacted,
        _record_job: bool,
    ) -> Result<CompactionReport, CompactionError> {
        let report = self.report(inputs, &output);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe("job_before_publish", self.engine.stats());
        let mut state = self.engine.write_shared();
        // A keyspace dropped during the build retired the inputs already, and
        // its ID is never reused: the output is discarded unpublished.
        let Some(space) = state.keyspaces.get_mut(&self.keyspace) else {
            drop((state, output));
            return Ok(CompactionReport::default());
        };
        if !space.runs.contains_all(inputs) {
            drop(state);
            unreachable!("compactions are serialized, so only this one removes runs");
        }
        #[cfg(feature = "diagnostics")]
        let bottom_bytes = if self.zero_seq {
            let bottom: Vec<_> = inputs
                .iter()
                .filter(|r| space.levels.is_bottom(r))
                .collect();
            if matches!(self.dest, Dest::Level(d) if self.level < d) {
                let (mut blocks, mut raw, mut segments) = (0, 0, 0);
                for run in bottom.iter().copied() {
                    let view = run.run.view();
                    blocks += view.block_count() as u64;
                    raw += run.run.merged_raw_len() as u64;
                    segments += view.segment_count() as u64;
                }
                self.engine.chunks.bottom_inputs(blocks, raw, segments);
            }
            bottom.iter().copied().map(|r| r.run.stored_len()).sum()
        } else {
            0
        };
        #[cfg(feature = "diagnostics")]
        let copied_raw = output.copied.raw as usize;
        #[cfg(test)]
        let output_pieces = output.pieces;
        let outputs: Vec<SharedRun> = published(output.runs).collect();
        if space.levels.replace(inputs, &outputs, self.dest).is_err() {
            return Err(CompactionError::Stale);
        }
        if let Some(key) = &self.cursor {
            space.levels.advance(self.level, key);
        }
        #[allow(irrefutable_let_patterns, reason = "test-only destinations")]
        if let Dest::Level(level) = self.dest {
            let stored = output.output_bytes + output.held_bytes;
            space
                .levels
                .record_merge(level, output.logical_bytes, stored);
        }
        #[cfg(feature = "diagnostics")]
        #[allow(irrefutable_let_patterns, reason = "test-only destinations")]
        if let Dest::Level(level) = self.dest {
            self.engine.chunks.work(
                crate::chunk::work_slot(Some(level), self.cuts.omit_filter),
                inputs
                    .iter()
                    .map(|run| run.run.merged_raw_len())
                    .sum::<usize>()
                    - copied_raw,
                outputs.iter().map(|run| run.run.raw_len()).sum::<usize>() - copied_raw,
                report.output_bytes,
            );
        }
        let space = state.space_mut(self.keyspace);
        space.runs.remove_named(inputs);
        #[cfg(test)]
        self.trace_outputs
            .lock()
            .unwrap()
            .extend(outputs.iter().cloned());
        #[cfg(test)]
        self.trace_cuts.lock().unwrap().extend(output_pieces);
        space.runs.extend(outputs);
        state.published(
            [self.keyspace],
            &self.engine.gates.level0_flushes,
            &self.engine.gates.dir_version,
        );
        self.engine.pacing.release(output.stats.source_input_bytes);
        state.retire_runs(self.keyspace, inputs);
        drop(state);
        self.engine.evict_reader_caches();
        #[cfg(feature = "diagnostics")]
        if _record_job && self.zero_seq {
            diagnostics::bottom_job(
                1,
                bottom_bytes,
                report.output_bytes,
                report.output_bytes + report.output_held_bytes,
            );
        }
        Ok(report)
    }
}

impl fmt::Debug for BuiltCompaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltCompaction")
            .field("runs", &self.output.runs.len())
            .field("output_bytes", &self.output.output_bytes)
            .finish_non_exhaustive()
    }
}
