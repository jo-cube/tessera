//! Flushes staged outside the state lock and their publication.

use super::*;

/// A flush whose tables are frozen and whose runs are not built yet: the
/// staging that lets a flush compress without the state lock.
///
/// Dropping it abandons the flush and keeps the tables frozen. Holding it
/// blocks other flushes, and writers once the frozen-cohort limit is reached,
/// but not reads, writes below that limit, or snapshots.
pub(super) struct FlushJob<'e> {
    pub(super) engine: &'e Core,
    pub(super) _serial: LockGuard<MutexGuard<'e, ()>>,
    /// Frozen tables taken from every partition, oldest first within each
    /// partition. Keys across partitions are disjoint.
    pub(super) tables: Vec<Arc<FrozenMemtable>>,
    /// Number of oldest frozen tables taken from each partition.
    pub(super) per_part: Box<[usize]>,
    /// Number of oldest frozen cohorts covered by `per_part`.
    pub(super) cohorts: usize,
    accepted: BTreeMap<u32, usize>,
    timing: bool,
    /// The keyspaces live when the flush began, sorted by prefix, and where
    /// to split each one's runs, from its level 1 then. Level 1 may change
    /// before the flush publishes; level 0 allows any overlap, so stale cuts
    /// change only how well the runs fit, never a read. Records of other
    /// keyspaces, which were dropped, are left out.
    pub(super) spaces: Vec<(u32, KeyPrefix, FlushCuts)>,
}

impl<'e> FlushJob<'e> {
    /// A flush of the oldest frozen cohort across `parts`, holding `serial`.
    pub(super) fn new<G: std::ops::Deref<Target = PartState>>(
        engine: &'e Core,
        serial: LockGuard<MutexGuard<'e, ()>>,
        parts: &[G],
        shared: &SharedState,
    ) -> Self {
        Self::with_cuts(engine, serial, parts, shared, false)
    }

    /// A quiet tail flush aligned to pending level-0 slice boundaries.
    pub(super) fn new_quiet<G: std::ops::Deref<Target = PartState>>(
        engine: &'e Core,
        serial: LockGuard<MutexGuard<'e, ()>>,
        parts: &[G],
        shared: &SharedState,
    ) -> Self {
        Self::with_cuts(engine, serial, parts, shared, true)
    }

    fn with_cuts<G: std::ops::Deref<Target = PartState>>(
        engine: &'e Core,
        serial: LockGuard<MutexGuard<'e, ()>>,
        parts: &[G],
        shared: &SharedState,
        quiet: bool,
    ) -> Self {
        let oldest = parts
            .iter()
            .filter_map(|p| p.frozen_tickets.first())
            .map(|ticket| ticket.cohort)
            .min();
        let mut tables = Vec::new();
        let mut per_part = Vec::with_capacity(parts.len());
        let mut accepted = BTreeMap::new();
        let mut timing = false;
        for part in parts {
            let ticket = part
                .frozen_tickets
                .first()
                .filter(|t| Some(t.cohort) == oldest);
            per_part.push(usize::from(ticket.is_some()));
            if let Some(ticket) = ticket {
                tables.push(Arc::clone(&part.frozen[0]));
                timing |= ticket.timing;
                for (&keyspace, &mass) in &ticket.accepted {
                    *accepted.entry(keyspace).or_default() += mass;
                }
            }
        }
        Self {
            engine,
            _serial: serial,
            tables,
            per_part: per_part.into_boxed_slice(),
            cohorts: usize::from(oldest.is_some()),
            accepted,
            timing,
            spaces: shared.flush_spaces(engine.target_run_len, quiet),
        }
    }

    /// Builds the runs, compressing without the state lock. Several tables
    /// are merged as one, keeping each key's newest update.
    pub(super) fn build(self) -> BuiltFlush<'e> {
        let estimate = self.tables.iter().fold(0usize, |sum, table| {
            sum.saturating_add(table.memory().payload.saturating_mul(4))
                .saturating_add(table.len().saturating_mul(256))
        });
        let mut charge = self
            .engine
            .resources
            .build(estimate, crate::run::workspace_estimate([]));
        let tables: Vec<&FrozenMemtable> = self.tables.iter().map(Arc::as_ref).collect();
        let spaces: Vec<FlushSpace<'_>> = self
            .spaces
            .iter()
            .map(|(_, prefix, cuts)| FlushSpace {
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

    /// The records in the tables, counting a key once per table.
    fn records(&self) -> usize {
        self.tables.iter().map(|table| table.len()).sum()
    }
}

impl fmt::Debug for FlushJob<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushJob")
            .field("tables", &self.tables.len())
            .field("records", &self.records())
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
        let runs = || spaces.iter().flat_map(|(_, space)| &space.runs);
        let report = FlushReport {
            tables: job.tables.len(),
            records: job.records(),
            runs: runs().count(),
            run_bytes: runs().map(Run::stored_len).sum(),
            held_bytes: runs().map(Run::held_bytes).sum(),
            filter_build_bytes: runs().map(Run::filter_build_bytes).max().unwrap_or(0),
        };
        #[cfg(feature = "diagnostics")]
        let raw: usize = runs().map(Run::raw_len).sum();
        let mut parts = job.engine.write_all_partitions();
        let mut shared = job.engine.write_shared();
        let mut offset = 0usize;
        for (part, &count) in parts.iter().zip(&job.per_part) {
            assert!(
                part.frozen[..count]
                    .iter()
                    .zip(&job.tables[offset..offset + count])
                    .all(|(held, flushed)| Arc::ptr_eq(held, flushed)),
                "a flush's tables are the oldest frozen ones"
            );
            offset += count;
        }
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
                    .record_ticket(job.accepted[&keyspace], job.timing);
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
                &job.engine.gates.level0_flushes,
                &job.engine.gates.dir_version,
            );
        }
        #[cfg(feature = "diagnostics")]
        job.engine.chunks.work(0, 0, raw, report.run_bytes);
        shared.flushes += 1;
        shared.flushed_bytes += report.run_bytes as u64;
        shared.flush_totals.add(report);
        for (slot, (part, &count)) in parts.iter_mut().zip(&job.per_part).enumerate() {
            if count == 0 {
                continue;
            }
            part.frozen_tickets.drain(..count);
            for table in part.frozen.drain(..count).collect::<Vec<_>>() {
                // This and the job's are the engine's references, and snapshots
                // are taken only under the lock, so any other is a snapshot's,
                // which keeps the whole table. Otherwise only views of it can
                // remain, which share its family, so this follows all of them.
                let charged = table.memory().charged;
                let held = if Arc::strong_count(&table) > 2 {
                    charged
                } else {
                    table.held_by_snapshots()
                };
                shared.retire(table.family() as Weak<dyn Send + Sync>, held, None);
                // `job` frees the table after the lock is released; until then
                // the rest of its charge is counted through the table itself.
                if held < charged {
                    shared.retire(
                        Arc::downgrade(&table) as Weak<dyn Send + Sync>,
                        charged - held,
                        None,
                    );
                }
            }
            job.engine.sync_memtable_charged(slot, part);
        }
        let remaining_cohorts = job
            .engine
            .gates
            .frozen_cohorts
            .fetch_sub(job.cohorts, Ordering::AcqRel)
            - job.cohorts;
        debug_assert_eq!(
            remaining_cohorts == 0,
            parts.iter().all(|part| part.frozen.is_empty()),
            "frozen cohort count matches frozen tables across partitions"
        );
        drop(charge);
        if notify_compaction {
            // Requested under the lock, as flushes and admission do, so that a
            // reader who sees the run also sees the compaction request.
            job.engine.notify_worker();
        } else if remaining_cohorts > 0 {
            job.engine.flush_signal.request();
        }
        // Unless a snapshot holds them, `job` has the last references, so the
        // tables are freed after this releases the locks. Notify completion
        // only once `tables` are dropped, even if a test hook unwinds.
        drop(shared);
        drop(parts);
        struct Complete<'a>(&'a flusher::Signal);
        impl Drop for Complete<'_> {
            fn drop(&mut self) {
                self.0.complete();
            }
        }
        let FlushJob {
            engine,
            _serial,
            tables,
            ..
        } = job;
        let _complete = Complete(&engine.flush_signal);
        let _tables = tables;
        #[cfg(test)]
        if let Some(hook) = engine.after_flush_publish.lock().unwrap().take() {
            hook();
        }
        drop(_tables);
        drop(_complete);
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
