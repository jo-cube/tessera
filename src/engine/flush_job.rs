//! Flushes staged outside the state lock and their publication.

use super::*;
use crate::memtable::SpaceRuns;

/// A flush whose tables are frozen and whose runs are not built yet: the
/// staging that lets a flush compress without the state lock.
///
/// Dropping it abandons the flush and keeps the tables frozen. Holding it
/// blocks other flushes, and writers once the frozen-cohort limit is reached,
/// but not reads, writes below that limit, or snapshots.
pub(super) struct FlushJob<'e> {
    pub(super) engine: &'e Core,
    pub(super) _serial: LockGuard<MutexGuard<'e, ()>>,
    /// Claimed oldest cohort; dropping without publishing returns it to `Frozen`.
    pub(super) claim: cohorts::FlushClaim<'e>,
    /// The keyspaces live when the flush began, sorted by prefix, and where
    /// to split each one's runs, from its level 1 then. Level 1 may change
    /// before the flush publishes; level 0 allows any overlap, so stale cuts
    /// change only how well the runs fit, never a read. Records of other
    /// keyspaces, which were dropped, are left out.
    pub(super) spaces: Vec<keyspaces::FlushSpaceOf>,
}

impl<'e> FlushJob<'e> {
    /// A flush of the claimed oldest cohort, holding `serial`.
    pub(super) fn new(
        engine: &'e Core,
        serial: LockGuard<MutexGuard<'e, ()>>,
        claim: cohorts::FlushClaim<'e>,
        shared: &SharedState,
        quiet: bool,
    ) -> Self {
        Self {
            engine,
            _serial: serial,
            claim,
            spaces: shared.flush_spaces(engine.target_run_len, quiet),
        }
    }

    /// Builds the runs, compressing without the state lock, in key ranges
    /// built at once on the builder pool (see [`SLICE_BLOCKS`]). Several
    /// tables are merged as one, keeping each key's newest update.
    pub(super) fn build(self) -> BuiltFlush<'e> {
        let (engine, cohort) = (self.engine, Arc::clone(self.claim.cohort()));
        let input: usize = (cohort.tables())
            .map(|table| table.memory().payload + table.len() * crate::run::RECORD_INPUT_OVERHEAD)
            .sum();
        let min_slice = SLICE_BLOCKS * crate::run::raw_block_cap(engine.target_block_compressed);
        let cut = (self.spaces.iter()).any(|(_, _, cuts, _)| !cuts.at.is_empty());
        let slices = if cut {
            1
        } else {
            (input / min_slice.max(1)).clamp(1, MAX_FLUSH_SLICES)
        };
        let splits = split_keys(&cohort, slices.max(1));
        let workspace = crate::run::workspace_estimate_for([], engine.target_block_compressed);
        let target = (
            engine.target_run_len,
            engine.encoding,
            engine.target_block_compressed,
        );
        let slices = Arc::new(Slices {
            spaces: self.spaces.clone(),
            cohort,
            splits,
            target,
            partition_key: engine.partition_key,
            chunks: engine.chunks.clone(),
            #[cfg(test)]
            hook: engine.before_flush_slice.lock().unwrap().clone(),
        });
        let parts = if slices.splits.is_empty() {
            let _admitted = engine
                .resources
                .admit_build(crate::ledger::BuildClass::Flush, workspace);
            vec![slices.build(0)]
        } else {
            let total = slices.splits.len() + 1;
            let max_workers = total.min(engine.background_threads).max(1);
            let batch = builders::Batch::new(&engine.builders, builders::Priority::Flush);
            let mut out: Vec<Option<Vec<SpaceRuns>>> = (0..total).map(|_| None).collect();
            let mut next = 0;
            let mut running = 0;
            while next < total || running > 0 {
                while next < total && running < max_workers {
                    let admitted = if running == 0 {
                        Some(
                            engine
                                .resources
                                .admit_build(crate::ledger::BuildClass::Flush, workspace),
                        )
                    } else {
                        engine
                            .resources
                            .try_admit_build(crate::ledger::BuildClass::Flush, workspace)
                    };
                    let Some(admitted) = admitted else {
                        break;
                    };
                    let at = next;
                    next += 1;
                    running += 1;
                    let slices = Arc::clone(&slices);
                    batch.submit(move || {
                        let _admitted = admitted;
                        (at, slices.build(at))
                    });
                }
                let (at, part) = batch.next().expect("a slice in flight");
                running -= 1;
                out[at] = Some(part);
            }
            out.into_iter()
                .map(|part| part.expect("built slice"))
                .collect()
        };
        let mut built: Vec<_> = self.spaces.iter().map(|_| SpaceRuns::default()).collect();
        for (space, part) in parts.into_iter().flat_map(|part| (0..part.len()).zip(part)) {
            built[space].runs.extend(part.runs);
            built[space].logical += part.logical;
        }
        let spaces: Vec<(u32, SpaceRuns)> = self
            .spaces
            .iter()
            .map(|(id, ..)| *id)
            .zip(built)
            .filter(|(_, space)| !space.runs.is_empty())
            .collect();
        #[cfg(feature = "diagnostics")]
        diagnostics::observe("flush_after_build", engine.stats());
        BuiltFlush { job: self, spaces }
    }
}

/// The fewest raw-cap blocks of input in a flush slice (8 MiB at the default
/// block size), so that its fixed costs stay under about 1% of its work: a
/// builder calibrating on one raw-cap block, a short last block and a short
/// run per keyspace it crosses. Slice boundaries depend only on the cohort's
/// input, so builder count changes concurrency without changing block cuts or
/// dictionary samples. A flush cut at level 1's runs builds as one slice.
const SLICE_BLOCKS: usize = 128;
/// Bound short runs and sampling metadata while retaining parallel ranges
/// for up to 32 builders, independently of the configured thread count.
const MAX_FLUSH_SLICES: usize = 32;

/// A cohort's key ranges, owned so that any builder thread can build one.
struct Slices {
    cohort: Arc<cohorts::Cohort>,
    spaces: Vec<keyspaces::FlushSpaceOf>,
    /// Ascending stored keys, each starting the next range.
    splits: Vec<Vec<u8>>,
    /// The run length, encoding and block size of flush runs.
    target: (usize, Encoding, usize),
    /// The rule flush runs build their partition filters by.
    partition_key: crate::PartitionKey,
    chunks: crate::chunk::ChunkPool,
    #[cfg(test)]
    hook: Option<SliceHook>,
}

impl Slices {
    fn build(&self, at: usize) -> Vec<SpaceRuns> {
        #[cfg(test)]
        let _held = self.hook.as_ref().map(|hook| hook(at));
        let tables: Vec<&FrozenMemtable> = self.cohort.tables().map(Arc::as_ref).collect();
        let spaces: Vec<FlushSpace<'_>> = (self.spaces.iter())
            .map(|(_, prefix, cuts, dictionaries)| FlushSpace {
                dictionaries: Some(dictionaries),
                prefix: prefix.as_bytes(),
                cuts,
                partition_key: self.partition_key,
            })
            .collect();
        let start = at.checked_sub(1).map_or(&[][..], |i| &self.splits[i]);
        let range = (start, self.splits.get(at).map(Vec::as_slice));
        let (target, encoding, block) = self.target;
        flush_merged(
            &tables,
            target,
            encoding,
            block,
            &spaces,
            range,
            &self.chunks,
        )
    }
}

/// Up to `slices - 1` ascending stored keys that cut the cohort's input into
/// about equal parts, from keys spread over each table and weighted by its
/// input per key.
fn split_keys(cohort: &cohorts::Cohort, slices: usize) -> Vec<Vec<u8>> {
    let mut samples = Vec::new();
    for table in cohort.tables().filter(|_| slices > 1) {
        let keys = table.split_keys(16 * slices);
        let input = table.memory().payload + table.len() * crate::run::RECORD_INPUT_OVERHEAD;
        let weight = input / (keys.len() + 1);
        samples.extend(keys.into_iter().map(|key| (key, weight)));
    }
    samples.sort_unstable();
    let total: usize = samples.iter().map(|(_, weight)| weight).sum();
    let (mut seen, mut splits) = (0, Vec::<Vec<u8>>::new());
    for (key, weight) in samples {
        seen += weight;
        if splits.len() + 1 < slices
            && seen * slices >= total * (splits.len() + 1)
            && splits.last().is_none_or(|last| last.as_slice() < key)
        {
            splits.push(key.to_vec());
        }
    }
    splits
}

impl fmt::Debug for FlushJob<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushJob")
            .field("tables", &self.claim.cohort().tables().count())
            .finish_non_exhaustive()
    }
}

/// A flush with its runs built but not visible to anyone.
pub(super) struct BuiltFlush<'e> {
    job: FlushJob<'e>,
    /// Each keyspace with records in the tables, and its runs.
    pub(super) spaces: Vec<(u32, crate::memtable::SpaceRuns)>,
}

/// One keyspace's kept flush runs, and their level-0 flush number if
/// published to the live state.
pub(super) struct Kept {
    pub(super) keyspace: u32,
    pub(super) flush: Option<u64>,
    pub(super) runs: Vec<SharedRun>,
}

impl<'e> BuiltFlush<'e> {
    /// The runs built, over every keyspace.
    #[cfg(test)]
    pub(super) fn runs(&self) -> impl Iterator<Item = &Run<Vec<u8>>> {
        self.spaces.iter().flat_map(|(_, space)| &space.runs)
    }

    /// Publishes the runs and removes the frozen tables in one step.
    ///
    pub(super) fn publish(self) -> FlushReport {
        self.publish_inner(true, false).0
    }

    /// Publishes a quiet tail flush run by the compaction worker itself,
    /// without queuing an ordinary compaction request ahead of its settle.
    pub(super) fn publish_quiet(self) -> FlushReport {
        self.publish_inner(false, false).0
    }

    /// The checkpoint keeps the exact outputs and serializes its next cohort.
    pub(super) fn publish_kept(self) -> (FlushReport, Vec<Kept>, LockGuard<MutexGuard<'e, ()>>) {
        self.publish_inner(true, true)
    }

    fn publish_inner(
        self,
        notify_compaction: bool,
        keep: bool,
    ) -> (FlushReport, Vec<Kept>, LockGuard<MutexGuard<'e, ()>>) {
        let Self { job, spaces } = self;
        let FlushJob {
            engine,
            _serial,
            claim,
            ..
        } = job;
        let runs = || spaces.iter().flat_map(|(_, space)| &space.runs);
        let report = FlushReport {
            tables: claim.cohort().tables().count(),
            records: claim.cohort().tables().map(|t| t.len()).sum(),
            runs: runs().count(),
            run_bytes: runs().map(Run::stored_len).sum(),
            held_bytes: runs().map(Run::held_bytes).sum(),
            filter_build_bytes: runs().map(Run::filter_build_bytes).max().unwrap_or(0),
        };
        #[cfg(feature = "diagnostics")]
        let raw: usize = runs().map(Run::raw_len).sum();
        let mut shared = engine.write_shared();
        let mut published_ids = Vec::with_capacity(spaces.len());
        let mut kept = Vec::new();
        for (keyspace, space) in spaces {
            // A dropped keyspace's outputs belong only to the checkpoint.
            // Its ID is never reused, so a re-created keyspace is not matched.
            let target = shared.keyspaces.get_mut(&keyspace);
            if target.is_none() && !keep {
                continue;
            }
            let runs: Vec<SharedRun> = published(space.runs).collect();
            let flush = target.map(|target| {
                let flush = target.levels.next_flush();
                target.levels.push_flush(&runs, space.logical);
                target
                    .levels
                    .record_ticket(claim.cohort().accepted[&keyspace], claim.cohort().timing);
                target.runs.extend(runs.iter().cloned());
                published_ids.push(keyspace);
                flush
            });
            if flush.is_none() {
                shared.retire_runs(keyspace, &runs);
            }
            if keep {
                kept.push(Kept {
                    keyspace,
                    flush,
                    runs,
                });
            }
        }
        if !published_ids.is_empty() {
            shared.published(
                published_ids,
                &engine.gates.level0_flushes,
                &engine.gates.dir_version,
            );
        }
        #[cfg(feature = "diagnostics")]
        engine.chunks.work(0, 0, raw, report.run_bytes);
        shared.flushes += 1;
        shared.flushed_bytes += report.run_bytes as u64;
        shared.flush_totals.add(report);
        // Publish runs and bump `dir_version` before removing the cohort from
        // visible cohorts, so readers always see either the cohort or its runs.
        let (cohort, _release) = claim.publish();
        for table in cohort.tables() {
            table.retire();
            // `Cohort` holds the engine's sole `Arc<FrozenMemtable>` (queue,
            // job and reader caches share `Arc<Cohort>`), and snapshots clone
            // the table under `shared.read()`, so a count above 1 means a
            // snapshot holds the whole table.
            let charged = table.memory().charged;
            let held = if Arc::strong_count(table) > 1 {
                charged
            } else {
                table.held_by_snapshots()
            };
            shared.retire(table.family() as Weak<dyn Send + Sync>, held, None);
            // `cohort` frees the table after the lock is released; until then
            // the rest of its charge is counted through the table itself.
            if held < charged {
                shared.retire(
                    Arc::downgrade(table) as Weak<dyn Send + Sync>,
                    charged - held,
                    None,
                );
            }
        }
        if notify_compaction {
            // Requested under the lock so a reader who sees the run also sees
            // the compaction request.
            engine.notify_worker();
        }
        // Release the lock, then drop the cohort so its tables free before
        // `_release` marks it `Released`.
        drop(shared);
        let _cohort = cohort;
        #[cfg(test)]
        {
            let hook = engine.after_flush_publish.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        drop(_cohort);
        drop(_release);
        engine.resources.changed();
        (report, kept, _serial)
    }
}

impl fmt::Debug for BuiltFlush<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BuiltFlush")
            .field("keyspaces", &self.spaces.len())
            .finish_non_exhaustive()
    }
}
