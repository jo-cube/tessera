//! The order and bounds of visible files and the disjoint intervals
//! already exchanged by a job. A partial output is itself a visible row.
use super::*;
use crate::engine::{
    checkpoint,
    planner::{Planner, Resume},
};
use crate::persist::{Decoder, Encoder};
use std::collections::{BTreeMap, HashMap, HashSet};
use waiting::persist::Object;

pub(in crate::engine) type Runs = Vec<(u64, crate::run::Run<Vec<u8>>)>;

impl Catalog {
    pub(in crate::engine) fn save_jobs(&self, planner: &Planner, out: &mut Encoder) {
        out.count(self.jobs.len());
        for a in &self.jobs {
            let j = &a.job;
            out.word(j.id);
            out.word(match j.kind {
                Kind::Merge => 1,
                Kind::Gather => 2,
                Kind::Fold => 3,
                Kind::Flush => unreachable!(),
            });
            out.word(u64::from(j.bottom));
            out.word(j.size);
            planner.save_progress(j.id, out);
            out.count(j.ids.len());
            for id in &j.ids {
                out.word(*id);
            }
            out.count(j.cuts.len());
            for cut in &j.cuts {
                out.bytes(cut);
            }
            out.count(a.done.len());
            out.0.extend(a.done.iter().copied().map(u8::from));
        }
    }

    pub(in crate::engine) fn restore(
        pool: &ChunkPool,
        space: SpaceId,
        planner: &mut Planner,
        input: &mut Decoder<'_>,
        runs: Runs,
        keys: &mut HashMap<u128, Stream>,
        high: Option<&[u8]>,
    ) -> Option<Self> {
        let schedule = Schedule::read(pool.ledger(), space, planner, input)?;
        let mut rows = Vec::new();
        let mut runs = runs.into_iter();
        for at in 0..input.count()? {
            let id = input.word()?;
            let form = match input.word()? {
                0 => Form::Stripe,
                1 => Form::Waiting,
                2 => Form::Gathered,
                _ => return None,
            };
            let mut files = vec![];
            for _ in 0..input.number()? {
                let file = if form == Form::Waiting {
                    let stream = keys.get(&input.id()?)?.clone();
                    let end = input.number()?;
                    let rest = if end == 0 {
                        None
                    } else {
                        Some(Rest {
                            first: input.key()?,
                            last: input.key()?,
                            end,
                        })
                    };
                    File::part(pool.ledger(), Data::Waiting(stream), rest)
                } else {
                    let (group, run) = runs.next()?;
                    if group != at as u64 + 1 {
                        return None;
                    }
                    File::new(pool.ledger(), Data::Packed(run))
                };
                files.push(file);
            }
            rows.push(Row {
                id,
                form,
                owner: schedule.owner.get(&id).copied(),
                files: Pages::from_iter_in(files, Some(pool.ledger())),
                start: 0,
            });
        }
        if runs.next().is_some() {
            return None;
        }
        schedule.check(&rows, high, keys)?;
        Some(Self {
            current: Picture::new(pool.ledger(), space, 0, rows),
            last_table: 0,
            jobs: schedule.jobs,
        })
    }
}

/// The same schedule is decoded at checkpoint and open. Only open needs
/// to build a file directory. The writer already has its immutable rows.
struct Schedule {
    watermark: Id,
    logical: Vec<(Id, Form, u64)>,
    owner: HashMap<Id, Id>,
    outputs: HashMap<Id, u64>,
    jobs: Vec<Active>,
}

impl Schedule {
    fn read(
        ledger: &Arc<Ledger>,
        space: SpaceId,
        planner: &mut Planner,
        input: &mut Decoder<'_>,
    ) -> Option<Self> {
        let logical = planner.restore_space(space, input)?;
        let mut jobs = vec![];
        let mut owner = HashMap::new();
        let mut outputs = HashMap::new();
        for _ in 0..input.count()? {
            let id = input.word()?;
            let kind = match input.word()? {
                1 => Kind::Merge,
                2 => Kind::Gather,
                3 => Kind::Fold,
                _ => return None,
            };
            let bottom = match input.word()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let size = input.word()?;
            let output = input.word()?;
            let replaced = input.word()?;
            let rate = input.word()?;
            let ids = (0..input.count()?)
                .map(|_| input.word())
                .collect::<Option<Vec<_>>>()?;
            let cuts = (0..input.count()?)
                .map(|_| input.key())
                .collect::<Option<Vec<_>>>()?;
            let count = input.count()?;
            if cuts.len() + 1 != count || !cuts.is_sorted() {
                return None;
            }
            let done = input
                .0
                .split_off(..count)?
                .iter()
                .map(|b| match b {
                    0 => Some(false),
                    1 => Some(true),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            for &name in ids.iter().chain([&id]) {
                if owner.insert(name, id).is_some() {
                    return None;
                }
            }
            outputs.insert(id, output);
            let input_size = planner.resume(
                space,
                Resume {
                    id,
                    kind,
                    bottom,
                    inputs: ids.clone(),
                    output,
                    replaced,
                    rate,
                },
                &done,
            )?;
            // Waiting jobs choose cuts by logical input size. Folds use
            // raw block bytes instead.
            if kind != Kind::Fold && size != input_size {
                return None;
            }
            let bytes = size_of::<Job>()
                + size_of::<Active>()
                + size_of_val(ids.as_slice())
                + count
                + size_of_val(cuts.as_slice())
                + cuts.iter().map(Vec::len).sum::<usize>();
            let job = Arc::new(Job {
                space,
                id,
                kind,
                ids: ids.into(),
                bottom,
                cuts,
                size,
                #[cfg(any(test, feature = "diagnostics"))]
                stored: 0,
                #[cfg(feature = "diagnostics")]
                started: std::time::Instant::now(),
                _charge: ledger.charge(Account::Directory, bytes),
            });
            jobs.push(Active {
                job,
                left: done.iter().filter(|d| !**d).count() as u32,
                done,
            });
        }
        Some(Self {
            watermark: planner.watermark(),
            logical,
            owner,
            outputs,
            jobs,
        })
    }

    fn check(
        &self,
        rows: &[Row],
        high: Option<&[u8]>,
        keys: &mut HashMap<u128, Stream>,
    ) -> Option<()> {
        let mut logical = self.logical.iter();
        let mut names = HashSet::new();
        for row in rows {
            let id = row.id;
            if id == 0
                || id > self.watermark
                || !names.insert(id)
                || row.owner != self.owner.get(&id).copied()
            {
                return None;
            }
            let output = self.outputs.get(&id);
            let job_input = row.owner.is_some() && output.is_none();
            let expected = if let Some(&size) = output {
                size
            } else {
                let &(name, form, size) = logical.next()?;
                if name != id || form != row.form {
                    return None;
                }
                size
            };
            let mut actual = 0u64;
            let mut previous = None;
            for file in row.files.iter() {
                let whole = match &file.data {
                    Data::Waiting(stream) if row.form == Form::Waiting => {
                        if !Arc::ptr_eq(keys.get(&stream.file_id())?, stream) {
                            return None;
                        }
                        if let Some(Rest { first, last, end }) = &file.rest {
                            if *end == 0
                                || *end > stream.n
                                || first > last
                                || !stream.check_bounds(first, last, *end)
                            {
                                return None;
                            }
                            None
                        } else {
                            Some(stream.weight)
                        }
                    }
                    Data::Packed(run) if row.form != Form::Waiting && run.max_seq() == 0 => {
                        run.slice().is_none().then(|| run.logical_len() as u64)
                    }
                    _ => return None,
                };
                if let Some(size) = whole {
                    actual = actual.checked_add(size)?;
                } else if !job_input {
                    return None;
                }
                let (lo, hi) = file.bounds();
                if high.is_none_or(|h| h < hi) || previous.is_some_and(|p| p >= lo) {
                    return None;
                }
                previous = Some(hi);
            }
            // Only an input may have lost files. Whole survivors give a lower bound.
            if actual > expected || !job_input && actual != expected {
                return None;
            }
            // Slices of one key file can coexist only within a single row.
            if row.form == Form::Waiting {
                for file in row.files.iter() {
                    keys.remove(&file.keys().file_id());
                }
            }
        }
        if logical.next().is_some() {
            return None;
        }
        for active in &self.jobs {
            let job = &active.job;
            let at = Row::find(rows, &job.ids)?;
            let end = at + job.ids.len();
            let out = rows.get(end)?;
            if out.id != job.id
                || job.bottom && at != 0 && job.kind != Kind::Gather
                || out.form != Form::output(job.kind)
            {
                return None;
            }
            // A packed extension installed below an already started
            // bottom gather must be strictly above all its keys.
            if job.bottom && at != 0 {
                let highest = rows[at..=end]
                    .iter()
                    .filter_map(|r| r.files.last().map(File::max_key))
                    .max();
                if rows[..at].iter().any(|r| {
                    r.form != Form::Stripe
                        || r.files
                            .first()
                            .is_some_and(|f| highest.is_some_and(|h| f.bounds().0 <= h))
                }) {
                    return None;
                }
            }
            // Every visible endpoint must be on the proper side of the
            // frontier. A retained file may cross several unfinished cuts,
            // and finished intervals that are empty: those divide no file.
            for row in &rows[at..=end] {
                let output = row.id == job.id;
                for file in row.files.iter() {
                    let (lo, hi) = file.bounds();
                    let start = job.cuts.partition_point(|k| k.as_slice() <= lo);
                    let stop = job.cuts.partition_point(|k| k.as_slice() <= hi);
                    if (start..=stop)
                        .any(|i| active.done[i] != output && (output || !job.span(i).is_empty()))
                    {
                        return None;
                    }
                }
            }
        }
        Some(())
    }
}

impl Picture {
    pub(in crate::engine) fn check_schedule(
        &self,
        planner: &mut Planner,
        input: &mut Decoder<'_>,
        high: Option<&[u8]>,
        objects: &BTreeMap<u128, Object>,
    ) -> Option<()> {
        let mut keys = objects
            .iter()
            .filter_map(|(&id, object)| match object {
                Object::Keys(keys) => Some((id, keys.clone())),
                Object::Pages(_) => None,
            })
            .collect();
        let schedule = Schedule::read(&Ledger::new(), self.space, planner, input)?;
        schedule.check(&self.rows, high, &mut keys)?;
        keys.is_empty().then_some(())
    }

    pub(in crate::engine) fn save_files(
        &self,
        out: &mut Encoder,
        runs: &mut Runs,
        objects: &mut BTreeMap<u128, Object>,
    ) {
        out.count(self.rows.len());
        for (i, row) in self.rows.iter().enumerate() {
            out.word(row.id);
            out.word(match row.form {
                Form::Stripe => 0,
                Form::Waiting => 1,
                Form::Gathered => 2,
            });
            out.count(row.files.len());
            for file in row.files.iter() {
                match &file.data {
                    Data::Packed(run) => {
                        runs.push((i as u64 + 1, run.clone()));
                    }
                    Data::Waiting(stream) => {
                        out.id(stream.objects(objects, checkpoint::new_run_id));
                        if let Some(rest) = &file.rest {
                            out.count(rest.end);
                            out.bytes(&rest.first);
                            out.bytes(&rest.last);
                        } else {
                            out.count(0);
                        }
                    }
                }
            }
        }
    }
}
