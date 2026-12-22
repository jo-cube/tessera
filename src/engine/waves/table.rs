//! The way of a frozen table into the catalogs: cut, built slice by slice,
//! assembled and published in the order in which tables froze.
use super::*;
use std::panic::resume_unwind;

/// A frozen table on its way into the catalogs. Readers and waiting writers
/// see it in the [`cohorts::CohortQueue`] until it is published. The planner
/// says which slice to build next and which tables may be published.
pub(super) struct Table {
    /// Every write up to this one is in the catalogs once it is published.
    pub(super) through: u64,
    pub(super) cohort: Arc<Cohort>,
    pub(super) built: Built,
}

/// How far the files of a table are. A step that fails is repeated from the
/// state before it.
pub(super) enum Built {
    /// No worker has chosen where to cut it.
    Uncut,
    /// Some slices are built. The last one stays claimed until all are
    /// assembled, so there is always a worker or a claim to finish the table.
    Slices(Arc<flush::Plan>, BTreeMap<u32, flush::Slice>),
    /// Waits for older tables to be published, or for nothing.
    Whole(Arc<flush::Plan>, flush::Batches),
}

/// What a publication replaced. Dropping it can take long, so it outlives
/// the locks. The guards go last: they tell that the tables are gone.
struct Replaced<'a> {
    _slices: Built,
    _pictures: Vec<Arc<Picture>>,
    _discarded: Vec<catalog::Batch>,
    released: Vec<(Arc<Cohort>, cohorts::ReleaseGuard<'a>)>,
}

impl Pool {
    pub(super) fn flush(&self, core: &Core, piece: Piece) -> Result<(), CompactionError> {
        #[cfg(test)]
        core.cohorts.wait_unpaused();
        let (cohort, plan) = self.cut_table(piece);
        let slice = plan
            .build(core, &cohort, piece.index as usize)
            .map_err(data_error)?;
        drop(cohort);
        let mut s = self.lock();
        let State {
            planner, tables, ..
        } = &mut *s;
        let Built::Slices(_, slices) = &mut tables.get_mut(&piece.job).unwrap().built else {
            unreachable!("a claimed slice keeps its table from being whole");
        };
        slices.insert(piece.index, slice);
        if !planner.finish_slice(piece) {
            // No cohort can publish yet. At most one additional worker
            // may now work ahead, and this worker asks again immediately.
            return Ok(());
        }
        let slices: Vec<_> = slices.values().cloned().collect();
        drop(s);
        let (held, batches) = flush::assemble(&core.chunks, &slices);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe_flush(core);
        #[cfg(test)]
        {
            let hook = self.before_flush_publish.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.publish(core, piece.job, held, batches);
        Ok(())
    }

    /// The table of a slice and the plan to build it by, which the first
    /// worker makes while the other slices are held back.
    fn cut_table(&self, piece: Piece) -> (Arc<Cohort>, Arc<flush::Plan>) {
        let s = self.lock();
        let table = &s.tables[&piece.job];
        let cohort = table.cohort.clone();
        if let Built::Slices(plan, _) = &table.built {
            return (cohort, plan.clone());
        }
        drop(s);
        let bounds = flush::Bounds::choose(&cohort, piece.of);
        let mut s = self.lock();
        let plan = Arc::new(bounds.install(&mut s));
        let table = s.tables.get_mut(&piece.job).unwrap();
        table.built = Built::Slices(plan.clone(), BTreeMap::new());
        s.planner.preparing(piece, false);
        drop(s);
        self.work.notify_one();
        (cohort, plan)
    }

    /// Hands over an assembled table, and publishes every table that has only
    /// published ones before it.
    fn publish(&self, core: &Core, id: Id, held: Vec<Flushed>, batches: flush::Batches) {
        let mut shared = core.write_shared();
        // Only totals change in the shared metadata. A panic must not poison
        // it as well: readers need it.
        let exchange = || self.exchange(core, &mut shared, id, held, batches);
        let outcome = catch_unwind(AssertUnwindSafe(exchange));
        drop(shared);
        let replaced = outcome.unwrap_or_else(|panic| resume_unwind(panic));
        if !replaced.released.is_empty() {
            core.evict_reader_caches();
            #[cfg(test)]
            {
                let hook = core.after_flush_publish.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
        }
    }

    fn exchange<'a>(
        &self,
        core: &'a Core,
        shared: &mut SharedState,
        id: Id,
        held: Vec<Flushed>,
        batches: flush::Batches,
    ) -> Replaced<'a> {
        let mut s = self.lock();
        #[cfg(test)]
        self.run_under_lock();
        let table = s.tables.get_mut(&id).unwrap();
        let Built::Slices(plan, _) = &table.built else {
            unreachable!("a table is assembled once");
        };
        let whole = Built::Whole(plan.clone(), batches);
        let slices = std::mem::replace(&mut table.built, whole);
        let mut retired = vec![];
        let mut released = vec![];
        let mut discarded = vec![];
        let mut refresh = vec![];
        let mut hold = vec![];
        for published in s.planner.flushed(id, held) {
            let table = s.tables.remove(&published.table).unwrap();
            let Built::Whole(plan, batches) = table.built else {
                unreachable!("the planner publishes assembled tables");
            };
            plan.publish_bounds(&mut s);
            let mut report = FlushReport {
                tables: table.cohort.tables().count(),
                records: table.cohort.tables().map(|t| t.len()).sum(),
                ..Default::default()
            };
            for (id, size, part, batch) in batches {
                let Some(space) = s.spaces.get_mut(&id) else {
                    discarded.push(batch);
                    continue;
                };
                let stripe = published
                    .extended
                    .binary_search_by_key(&id, |e| e.0)
                    .ok()
                    .map(|i| published.extended[i].1);
                report.add(part);
                if core.encoding.codec == Codec::Zstd {
                    space.context.arrive(size);
                }
                retired.push(
                    space
                        .catalog
                        .flush(id, published.table, stripe, batch)
                        .expect("planner and catalog agree"),
                );
                self.show(id, &space.catalog);
                if core.encoding.codec == Codec::Zstd {
                    if stripe.is_none()
                        && dictionaries::due(&space.context, &space.catalog.pin(), false).is_some()
                    {
                        hold.push(id);
                    }
                    s.train_check.insert(id);
                }
                if stripe.is_some() {
                    refresh.push(id);
                }
            }
            shared.flushed_bytes = shared.flushed_bytes.wrapping_add(report.run_bytes as u64);
            shared.flushes = shared.flushes.wrapping_add(1);
            shared.flush_totals.add(report);
            // Invalidate before removing the frozen table. Readers that
            // miss it must already see the new picture generation.
            core.gates.dir_version.fetch_add(1, Ordering::Release);
            let release = core.cohorts.publish(&table.cohort);
            self.published.store(table.through, Ordering::Release);
            for t in table.cohort.tables() {
                t.retire();
                shared.retire(t.retained_credit());
            }
            released.push((table.cohort, release));
        }
        for id in hold {
            s.planner.set_hold_gather(id, true);
        }
        for id in refresh {
            s.refresh_stale(id);
            s.schedule_tidy(id);
        }
        self.changed(&mut s);
        Replaced {
            _slices: slices,
            _pictures: retired,
            _discarded: discarded,
            released,
        }
    }
}
