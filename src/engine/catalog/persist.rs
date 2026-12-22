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
        let mut logical = planner.restore_space(space, input)?.into_iter();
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
                _charge: pool.ledger().charge(Account::Directory, bytes),
            });
            jobs.push(Active {
                job,
                left: done.iter().filter(|d| !**d).count() as u32,
                done,
            });
        }
        let mut rows = Vec::new();
        let mut runs = runs.into_iter();
        let mut names = HashSet::new();
        for at in 0..input.count()? {
            let id = input.word()?;
            if id == 0 || id > planner.watermark() || !names.insert(id) {
                return None;
            }
            let form = match input.word()? {
                0 => Form::Stripe,
                1 => Form::Waiting,
                2 => Form::Gathered,
                _ => return None,
            };
            let output = outputs.get(&id);
            let job_input = owner.contains_key(&id) && output.is_none();
            let expected = if let Some(&size) = output {
                size
            } else {
                let (name, waiting, size) = logical.next()?;
                if name != id || waiting != (form == Form::Waiting) {
                    return None;
                }
                size
            };
            let mut actual = 0u64;
            let mut files: Vec<File> = vec![];
            // Packed entries are in the manifest run table.
            for _ in 0..input.number()? {
                let file = if form == Form::Waiting {
                    let stream = keys.get(&input.id()?)?.clone();
                    let end = input.number()?;
                    let rest = if end == 0 {
                        None
                    } else {
                        let first = input.key()?;
                        let last = input.key()?;
                        if !job_input
                            || end > stream.n
                            || first > last
                            || !stream.check_bounds(&first, &last, end)
                        {
                            return None;
                        }
                        Some(Rest { first, last, end })
                    };
                    if rest.is_none() {
                        actual = actual.checked_add(stream.weight)?;
                    }
                    File::part(pool.ledger(), Data::Waiting(stream), rest)
                } else {
                    let (group, run) = runs.next()?;
                    if group != at as u64 + 1 || run.max_seq() != 0 {
                        return None;
                    }
                    if run.slice().is_none() {
                        actual = actual.checked_add(run.logical_len() as u64)?;
                    } else if !job_input {
                        return None;
                    }
                    File::new(pool.ledger(), Data::Packed(run))
                };
                if high.is_none_or(|h| h < file.max_key())
                    || files.last().is_some_and(|p| p.max_key() >= file.bounds().0)
                {
                    return None;
                }
                files.push(file);
            }
            // Only a job input may have lost files or parts of files.
            // Its surviving whole files give a lower bound on its size.
            if actual > expected || !job_input && actual != expected {
                return None;
            }
            // A partially merged row can retain several disjoint slices
            // of one key file. No other row may claim that file.
            if form == Form::Waiting {
                for file in &files {
                    keys.remove(&file.keys().file_id());
                }
            }
            rows.push(Row {
                id,
                form,
                owner: owner.get(&id).copied(),
                files: Pages::from_iter_in(files, Some(pool.ledger())),
                start: 0,
            });
        }
        if runs.next().is_some() || logical.next().is_some() {
            return None;
        }
        let current = Picture::new(pool.ledger(), space, 0, rows);
        for active in &jobs {
            let job = &active.job;
            let at = current.find(&job.ids)?;
            let end = at + job.ids.len();
            let out = current.rows.get(end)?;
            if out.id != job.id
                || job.bottom && at != 0 && job.kind != Kind::Gather
                || (out.form == Form::Waiting) != (job.kind == Kind::Merge)
            {
                return None;
            }
            // A packed extension installed below an already started
            // bottom gather must be strictly above all its keys.
            if job.bottom && at != 0 {
                let highest = current.rows[at..=end]
                    .iter()
                    .filter_map(|r| r.files.last().map(File::max_key))
                    .max();
                if current.rows[..at].iter().any(|r| {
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
            for row in &current.rows[at..=end] {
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
        Some(Self {
            current,
            last_table: 0,
            jobs,
        })
    }
}

impl Picture {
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
