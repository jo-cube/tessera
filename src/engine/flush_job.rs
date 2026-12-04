//! Flushes staged outside the state lock and their publication.

use super::*;
use std::collections::HashMap;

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
    pub(super) spaces: Vec<(u32, KeyPrefix, FlushCuts)>,
    pub(super) dictionaries: HashMap<u32, Arc<crate::run::DictionaryContext>>,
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
            dictionaries: shared
                .keyspaces
                .iter()
                .map(|(id, space)| (*id, space.dictionaries.clone()))
                .collect(),
            spaces: shared.flush_spaces(engine.target_run_len, quiet),
        }
    }

    /// Builds the runs, compressing without the state lock. Several tables
    /// are merged as one, keeping each key's newest update.
    pub(super) fn build(self) -> BuiltFlush<'e> {
        let cohort = self.claim.cohort();
        let estimate = cohort.tables().fold(0usize, |sum, table| {
            sum.saturating_add(table.memory().payload.saturating_mul(4))
                .saturating_add(table.len().saturating_mul(256))
        });
        let mut charge = self.engine.resources.build(
            estimate,
            crate::run::workspace_estimate_for([], self.engine.target_block_compressed),
        );
        let tables: Vec<&FrozenMemtable> = cohort.tables().map(Arc::as_ref).collect();
        let spaces: Vec<FlushSpace<'_>> = self
            .spaces
            .iter()
            .map(|(id, prefix, cuts)| FlushSpace {
                dictionaries: self.dictionaries.get(id),
                prefix: prefix.as_bytes(),
                cuts,
            })
            .collect();
        let built = flush_merged(
            &tables,
            self.engine.target_run_len,
            self.engine.encoding,
            self.engine.target_block_compressed,
            &spaces,
            &self.engine.chunks,
        );
        let spaces: Vec<(u32, crate::memtable::SpaceRuns)> = self
            .spaces
            .iter()
            .map(|(id, _, _)| *id)
            .zip(built)
            .filter(|(_, space)| !space.runs.is_empty())
            .collect();
        charge.finished(
            spaces
                .iter()
                .flat_map(|(_, space)| &space.runs)
                .map(|run| run.stored_len() + run.held_bytes())
                .sum(),
            0,
        );
        BuiltFlush {
            job: self,
            spaces,
            charge,
        }
    }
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
    charge: resources::BuildCharge<'e>,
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
        let Self {
            job,
            spaces,
            charge,
        } = self;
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
        drop(charge);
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
