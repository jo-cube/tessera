//! Preserve logical weights and wave boundaries. Only jobs with installed
//! cuts survive. Reservations, worker claims and queue entries are rebuilt.
use super::*;
use crate::engine::catalog::Form;
use crate::persist::{Decoder, Encoder};

fn stripe(out: &mut Encoder, s: Stripe) {
    out.word(s.id);
    out.word(s.size);
}
fn read_stripe(input: &mut Decoder<'_>) -> Option<Stripe> {
    Some(Stripe {
        id: input.word()?,
        size: input.word()?,
        stale: 0,
    })
}

/// Stands for a merge or gather, which need no reason.
const OTHER: u64 = 1;

impl Reason {
    fn code(self) -> u64 {
        match self {
            Self::Tidy => 0,
            Self::Stripes => 1,
            Self::Space => 3,
        }
    }

    fn from_code(code: u64) -> Option<Self> {
        let all = [Self::Tidy, Self::Stripes, Self::Space];
        all.into_iter().find(|reason| reason.code() == code)
    }
}

impl Planner {
    pub(in crate::engine) fn limits(&self) -> Limits {
        self.limits
    }

    pub(in crate::engine) fn watermark(&self) -> Id {
        self.last_id
    }

    /// The most tables that any part of the open wave has data from, and the
    /// bytes of all parts. Both follow from the restored parts again.
    pub(in crate::engine) fn wave_progress(&self) -> (usize, u64) {
        let parts = self.wave.spaces.iter().map(|id| &self.spaces[id].open);
        (
            parts.map(|part| part.tables).max().unwrap_or(0),
            self.wave.size,
        )
    }

    /// Checks the restored keyspaces together, once all are there, and what
    /// was saved of the wave against its parts.
    pub(in crate::engine) fn check_restored(&self, tables: usize, bytes: u64) -> Option<()> {
        // Gathers that finished out of order join the packed total only
        // when their predecessors finish. Include them in the bound now.
        let mut packed = self.packed;
        for part in self.spaces.values().flat_map(|s| &s.sealed) {
            if let Stage::Gathered { stripe, .. } = part.stage {
                packed = packed.checked_add(stripe.size)?;
            }
        }
        let (most, _) = self.wave_progress();
        (packed <= i64::MAX as u64 / 4
            && tables >= most
            && (tables == 0) == (most == 0)
            && (tables > 0 || bytes == 0))
            .then_some(())
    }

    pub(in crate::engine) fn start_at(&mut self, id: Id) -> Option<()> {
        if id > i64::MAX as u64 {
            return None;
        }
        self.last_id = id;
        Some(())
    }

    pub(in crate::engine) fn save_space(&self, id: SpaceId, out: &mut Encoder) {
        let space = &self.spaces[&id];
        out.word(space.credit);
        out.word(space.dead);
        out.count(space.stripes.len());
        for &s in &space.stripes {
            stripe(out, s);
        }
        out.count(space.sealed.len() + 1);
        for part in space.sealed.iter().chain([&space.open]) {
            if let Stage::Gathered {
                stripe: s,
                replaced,
            } = part.stage
            {
                out.word(1);
                stripe(out, s);
                out.word(replaced);
            } else {
                out.word(0);
                out.count(part.tables);
                out.word(part.cost);
                out.word(part.records);
                out.count(part.runs.len());
                for r in &part.runs {
                    out.word(r.id);
                    out.word(u64::from(r.level));
                    out.word(r.size);
                }
            }
        }
    }

    pub(in crate::engine) fn save_progress(&self, id: Id, out: &mut Encoder) {
        let job = &self.jobs[&id];
        out.word(job.output);
        out.word(job.replaced);
        let fold = self.spaces[&job.plan.space].fold.as_ref();
        let reason = fold.filter(|fold| fold.job == id).map(|fold| fold.reason);
        out.word(reason.map_or(OTHER, Reason::code));
    }

    /// Logical rows, excluding outputs whose jobs still own the inputs.
    /// A completed gather behind an older one may have produced no file.
    pub(in crate::engine) fn restore_space(
        &mut self,
        id: SpaceId,
        input: &mut Decoder<'_>,
    ) -> Option<Vec<(Id, Form, u64)>> {
        let mut space = Space {
            writers: Writers::Light,
            credit: input.word()?,
            dead: input.word()?,
            ..Space::default()
        };
        let mut rows = vec![];
        for _ in 0..input.count()? {
            let s = read_stripe(input)?;
            // An empty gather may still await promotion, but a settled
            // stripe must have a first file when the next fold samples it.
            if s.size == 0 {
                return None;
            }
            self.packed = self.packed.checked_add(s.size)?;
            rows.push((s.id, Form::Stripe, s.size));
            space.stripes.push(s);
        }
        let parts = input.count()?;
        if parts == 0 {
            return None;
        }
        for i in 0..parts {
            let open = i + 1 == parts;
            let mut part = Part::default();
            match input.word()? {
                1 if !open && i != 0 => {
                    let stripe = read_stripe(input)?;
                    if stripe.size > 0 {
                        rows.push((stripe.id, Form::Gathered, stripe.size));
                    }
                    part.stage = Stage::Gathered {
                        stripe,
                        replaced: input.word()?,
                    };
                }
                0 => {
                    part.tables = input.number()?;
                    part.cost = input.word()?;
                    part.records = input.word()?;
                    for _ in 0..input.count()? {
                        let run = Run {
                            id: input.word()?,
                            level: input.word()?.try_into().ok()?,
                            size: input.word()?,
                            merge: None,
                        };
                        if run.level > MERGE_LEVELS || run.size == 0 {
                            return None;
                        }
                        rows.push((run.id, Form::Waiting, run.size));
                        part.size = part.size.checked_add(run.size)?;
                        part.runs.push(run);
                    }
                    if part.runs.is_empty() && (!open || part.cost != 0 || part.records != 0)
                        || part.records < part.tables as u64
                        || part.tables
                            != part
                                .runs
                                .iter()
                                .map(|r| MERGE_WIDTH.pow(r.level.into()))
                                .sum::<usize>()
                    {
                        return None;
                    }
                    self.waiting = self.waiting.checked_add(part.size)?;
                    self.waiting_records = self.waiting_records.checked_add(part.records)?;
                    self.waiting_cost = self.waiting_cost.checked_add(part.cost)?;
                }
                _ => return None,
            }
            if open {
                if part.tables > 0 {
                    self.wave.spaces.insert(id);
                    self.wave.size += part.size;
                    self.wave.cost += part.cost;
                    self.wave.records += part.records;
                }
                space.open = part;
            } else {
                space.sealed.push_back(part);
            }
        }
        if [
            self.packed,
            self.waiting,
            self.waiting_records,
            self.waiting_cost,
        ]
        .iter()
        .any(|n| *n > i64::MAX as u64 / 4)
        {
            return None;
        }
        self.spaces.insert(id, space);
        Some(rows)
    }

    pub(in crate::engine) fn resume(
        &mut self,
        plan: Arc<Plan>,
        done: &[bool],
        output: u64,
        replaced: u64,
        reason: u64,
    ) -> Option<u64> {
        let id = plan.id;
        if id == 0 || id > self.last_id || self.jobs.contains_key(&id) || plan.inputs.is_empty() {
            return None;
        }
        let s = self.spaces.get_mut(&plan.space)?;
        let mut due = None;
        let (lane, size) = match plan.kind {
            Kind::Flush => return None,
            Kind::Fold => {
                let start = s.stripes.iter().position(|t| t.id == plan.inputs[0])?;
                let range = start..start + plan.inputs.len();
                let stripes = s.stripes.get(range.clone())?;
                if s.fold.is_some() || !stripes.iter().map(|t| t.id).eq(plan.inputs.iter().copied())
                {
                    return None;
                }
                let reason = Reason::from_code(reason)?;
                let size = stripes.iter().map(|t| t.size).sum();
                due = Some(s.due(reason, size, &self.limits));
                s.fold = Some(Fold {
                    job: id,
                    stripes: range,
                    reason,
                });
                (reason.lane(), size)
            }
            Kind::Gather => {
                let (at, part) =
                    s.sealed.iter_mut().enumerate().find(|(_, p)| {
                        p.runs.iter().map(|r| r.id).eq(plan.inputs.iter().copied())
                    })?;
                if plan.bottom && at != 0
                    || part.stage != Stage::Collecting
                    || part.runs.iter().any(|run| run.merge.is_some())
                {
                    return None;
                }
                part.stage = Stage::Gathering(id);
                (Lane::Gathers, part.size)
            }
            Kind::Merge => {
                if plan.bottom || plan.inputs.len() != MERGE_WIDTH {
                    return None;
                }
                let runs = s.sealed.iter_mut().chain([&mut s.open]).find_map(|p| {
                    let at = p.runs.iter().position(|t| t.id == plan.inputs[0])?;
                    (p.stage == Stage::Collecting).then_some(())?;
                    p.runs.get_mut(at..at + MERGE_WIDTH)
                })?;
                let level = runs[0].level;
                if level >= MERGE_LEVELS {
                    return None;
                }
                for (run, &name) in runs.iter_mut().zip(&plan.inputs) {
                    if run.level != level || run.id != name || run.merge.replace(id).is_some() {
                        return None;
                    }
                }
                (Lane::Merges, runs.iter().map(|run| run.size).sum())
            }
        };
        let of = u32::try_from(done.len()).ok()?;
        let returned: Vec<u32> = (0..of).rev().filter(|i| !done[*i as usize]).collect();
        if returned.is_empty() || output > size || (due.is_none() && reason != OTHER) {
            return None;
        }
        let pieces = Pieces {
            of,
            next: of,
            unfinished: returned.len() as u32,
            returned,
            preparing: false,
        };
        let job = Job {
            plan,
            size,
            lane,
            due: due.unwrap_or(size),
            pieces,
            output,
            replaced,
        };
        if job.plan.kind == Kind::Gather {
            self.waiting -= size - job.left();
        }
        self.jobs.insert(id, job);
        self.queues[lane as usize].jobs.push_back(id);
        Some(size)
    }

    pub(in crate::engine) fn restart(&mut self, id: SpaceId) {
        self.review(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn restored(space: Space) -> Option<Planner> {
        let mut planner = Planner::new(Limits::new(4096, 1));
        planner.spaces.insert(1, space);
        let mut saved = Encoder::default();
        planner.save_space(1, &mut saved);
        let mut reader = Planner::new(Limits::new(4096, 1));
        reader.start_at(100)?;
        reader.restore_space(1, &mut Decoder(&saved.0))?;
        let (tables, bytes) = reader.wave_progress();
        reader.check_restored(tables, bytes)?;
        Some(reader)
    }

    fn waiting(id: Id, level: u8) -> Run {
        Run {
            id,
            level,
            size: 100,
            merge: None,
        }
    }

    #[test]
    fn a_finished_gather_cannot_overflow_the_packed_total() {
        let mut space = Space::default();
        space.stripes.push(Stripe {
            id: 1,
            size: 100,
            stale: 0,
        });
        space.sealed.push_back(Part {
            tables: 1,
            size: 100,
            cost: 20,
            records: 1,
            runs: vec![waiting(2, 0)],
            ..Part::default()
        });
        space.sealed.push_back(Part {
            stage: Stage::Gathered {
                stripe: Stripe {
                    id: 3,
                    size: u64::MAX,
                    stale: 0,
                },
                replaced: 0,
            },
            ..Part::default()
        });
        assert!(restored(space).is_none());
    }

    #[test]
    fn a_settled_stripe_must_have_input_to_sample() {
        let mut space = Space::default();
        space.stripes.push(Stripe {
            id: 1,
            size: 0,
            stale: 0,
        });
        assert!(restored(space).is_none());
    }

    #[test]
    fn an_empty_wave_cannot_charge_records_to_the_next_table() {
        let mut space = Space::default();
        space.open.records = 1;
        assert!(restored(space).is_none());
    }

    #[test]
    fn a_smaller_table_budget_can_drain_a_restored_open_wave() {
        // The checkpoint was written with a larger table budget. With the
        // new one, even the first frozen table takes us over the raw limit.
        let space = Space {
            open: Part {
                tables: 1,
                cost: 1 << 20,
                records: 1024,
                runs: vec![Run {
                    size: Limits::new(4096, 1).most_waiting(),
                    ..waiting(1, 0)
                }],
                ..Part::default()
            },
            ..Space::default()
        };
        let mut planner = restored(space).unwrap();
        planner.restart(1);
        let table = planner.add_table(4096);
        assert_eq!(planner.flush_stop(), Some(Stop::Waiting));
        let mut first = planner.claim().expect("the raw ceiling needs a gather");
        assert_eq!(first.kind, Kind::Gather);
        planner.installed(&mut first, 1);
        assert!(planner.finish(first, 0, 0));
        assert_eq!(planner.claim().unwrap().job, table);
    }

    #[test]
    fn resuming_a_gather_preserves_its_waiting_charge_until_the_last_piece() {
        let mut space = Space::default();
        space.stripes.push(Stripe {
            id: 1,
            size: 128 << 10,
            stale: 0,
        });
        space.sealed.push_back(Part {
            tables: 1,
            records: 256,
            cost: 8192,
            saving: 6144,
            runs: vec![Run {
                size: 16384,
                ..waiting(2, 0)
            }],
            ..Part::default()
        });
        let mut planner = restored(space).unwrap();
        let plan = Arc::new(Plan {
            space: 1,
            id: 3,
            kind: Kind::Gather,
            bottom: false,
            inputs: vec![2],
        });
        planner
            .resume(plan, &[true, false], 8192, 0, OTHER)
            .unwrap();
        planner.set_writers(1, Writers::Light);
        planner.restart(1);
        // The cost survives a checkpoint. The sampling hint starts afresh.
        assert_eq!((planner.waiting_cost, planner.saving), (8192, 0));
        let last = planner.claim().unwrap();
        assert_eq!((last.job, last.index), (3, 1));
        assert!(planner.finish(last, 8192, 0));
        assert_eq!(planner.flush_stop(), None);
        assert_eq!((planner.waiting_records, planner.waiting_cost), (0, 0));
    }

    #[test]
    fn a_resumed_gather_cannot_drop_deletions_above_older_waiting_keys() {
        let mut space = Space::default();
        for id in 1..=2 {
            space.sealed.push_back(Part {
                tables: 1,
                size: 100,
                cost: 20,
                records: 1,
                runs: vec![waiting(id, 0)],
                ..Part::default()
            });
        }
        let request = Arc::new(Plan {
            space: 1,
            id: 3,
            kind: Kind::Gather,
            bottom: true,
            inputs: vec![2],
        });
        assert!(
            restored(space)
                .unwrap()
                .resume(request, &[false], 0, 0, 1)
                .is_none()
        );
    }

    #[test]
    fn a_resumed_merge_must_leave_the_table_count_unchanged() {
        for (first, others, valid) in [
            (0, 0, true),
            (1, 0, false),
            (MERGE_LEVELS, MERGE_LEVELS, false),
        ] {
            let mut space = Space::default();
            let inputs: Vec<_> = (1..=MERGE_WIDTH as u64).collect();
            for &id in &inputs {
                let level = if id == 1 { first } else { others };
                space.open.runs.push(waiting(id, level));
                space.open.tables += MERGE_WIDTH.pow(level.into());
            }
            space.open.cost = 100;
            space.open.records = space.open.tables as u64;
            let mut planner = restored(space).unwrap();
            let request = Arc::new(Plan {
                space: 1,
                id: 20,
                kind: Kind::Merge,
                inputs,
                bottom: false,
            });
            assert_eq!(planner.resume(request, &[false], 0, 0, 1).is_some(), valid);
        }
    }
}
