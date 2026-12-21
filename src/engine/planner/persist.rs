//! Preserve logical weights and wave boundaries. Only jobs with installed
//! cuts survive. Reservations, worker claims and queue entries are rebuilt.
use super::*;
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

pub(in crate::engine) struct Resume {
    pub id: Id,
    pub kind: Kind,
    pub inputs: Vec<Id>,
    pub bottom: bool,
    pub output: u64,
    pub replaced: u64,
    pub rate: u64,
}

impl Planner {
    pub(in crate::engine) fn watermark(&self) -> Id {
        self.last_id
    }

    /// A cohort can cross spaces and several cohorts can share a merged
    /// key stream. Neither the largest part nor their sum gives the number
    /// of cohorts accepted since the wave started.
    pub(in crate::engine) fn wave_progress(&self) -> (usize, u64) {
        if self.wave.is_empty() {
            (0, 0)
        } else {
            (self.wave_tables, self.wave_size)
        }
    }

    pub(in crate::engine) fn restore_progress(&mut self, tables: usize, bytes: u64) -> Option<()> {
        if self.wave.is_empty() != (tables == 0)
            || tables < self.wave_tables
            || tables > u32::MAX as usize
            || bytes > i64::MAX as u64 / 4
        {
            return None;
        }
        self.wave_tables = tables;
        self.wave_size = bytes;
        Some(())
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
        let tidy = job.kind == Kind::Fold && !self.spaces[&job.space].writers_pay_for(id);
        out.word(if tidy { 0 } else { job.rate });
    }

    /// Logical rows, excluding outputs whose jobs still own the inputs.
    /// A completed gather behind an older one may have produced no file.
    pub(in crate::engine) fn restore_space(
        &mut self,
        id: SpaceId,
        input: &mut Decoder<'_>,
    ) -> Option<Vec<(Id, bool)>> {
        let mut space = Space {
            writers: Writers::Light,
            credit: input.word()?,
            dead: input.word()?,
            ..Space::default()
        };
        let mut rows = vec![];
        for _ in 0..input.count()? {
            let s = read_stripe(input)?;
            self.packed = self.packed.checked_add(s.size)?;
            rows.push((s.id, false));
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
                        rows.push((stripe.id, false));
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
                        if run.level > MERGE_LEVELS {
                            return None;
                        }
                        rows.push((run.id, true));
                        part.size = part.size.checked_add(run.size)?;
                        part.runs.push(run);
                    }
                    if part.runs.is_empty() && !open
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
                    self.wave.insert(id);
                    self.wave_tables = self.wave_tables.max(part.tables);
                    self.open_records = self.open_records.checked_add(part.records)?;
                    self.open_cost = self.open_cost.checked_add(part.cost)?;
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
        space: SpaceId,
        r: Resume,
        done: &[bool],
    ) -> Option<()> {
        let id = r.id;
        if id == 0 || id > self.last_id || self.jobs.contains_key(&id) || r.inputs.is_empty() {
            return None;
        }
        let s = self.spaces.get_mut(&space)?;
        let size = match r.kind {
            Kind::Flush => return None,
            Kind::Fold => {
                let start = s.stripes.iter().position(|t| t.id == r.inputs[0])?;
                let range = start..start + r.inputs.len();
                let stripes = s.stripes.get(range.clone())?;
                if s.fold.is_some() || !stripes.iter().map(|t| t.id).eq(r.inputs.iter().copied()) {
                    return None;
                }
                let reason = match r.rate {
                    0 => Reason::Tidy,
                    1 => Reason::Stripes,
                    RECLAIM_RATE => Reason::Space,
                    _ => return None,
                };
                s.fold = Some(Fold {
                    job: id,
                    stripes: range,
                    reason,
                });
                let lane = if reason == Reason::Tidy {
                    &mut self.tidy
                } else {
                    &mut self.folds
                };
                lane.queue.push_back(id);
                stripes.iter().map(|t| t.size).sum()
            }
            Kind::Gather => {
                let part = s
                    .sealed
                    .iter_mut()
                    .find(|p| p.runs.iter().map(|r| r.id).eq(r.inputs.iter().copied()))?;
                if part.stage != Stage::Collecting
                    || part.runs.iter().any(|run| run.merge.is_some())
                {
                    return None;
                }
                part.stage = Stage::Gathering(id);
                self.gathers.queue.push_back(id);
                part.size
            }
            Kind::Merge => {
                if r.inputs.len() != MERGE_WIDTH {
                    return None;
                }
                let runs = s.sealed.iter_mut().chain([&mut s.open]).find_map(|p| {
                    let at = p.runs.iter().position(|t| t.id == r.inputs[0])?;
                    (p.stage == Stage::Collecting).then_some(())?;
                    p.runs.get_mut(at..at + MERGE_WIDTH)
                })?;
                for (run, &name) in runs.iter_mut().zip(&r.inputs) {
                    if run.id != name || run.merge.replace(id).is_some() {
                        return None;
                    }
                }
                self.merges.queue.push_back(id);
                runs.iter().map(|run| run.size).sum()
            }
        };
        let of = u32::try_from(done.len()).ok()?;
        let returned: Vec<u32> = (0..of).rev().filter(|i| !done[*i as usize]).collect();
        if returned.is_empty() || r.output > size || (r.kind != Kind::Fold && r.rate != 1) {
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
            space,
            kind: r.kind,
            inputs: r.inputs,
            size,
            bottom: r.bottom,
            rate: r.rate.max(1),
            pieces,
            output: r.output,
            replaced: r.replaced,
        };
        if r.kind == Kind::Gather {
            self.waiting -= size - job.left();
        }
        self.jobs.insert(id, job);
        Some(())
    }

    pub(in crate::engine) fn restart(&mut self, id: SpaceId) {
        self.review(id);
    }
}
