//! A checkpoint pins the published pictures. Workers may finish more
//! intervals as soon as those pins have been taken.
use super::*;
use crate::persist::{Decoder, Encoder};
use waiting::persist::{Files, Object};

struct Pinned {
    space: u32,
    picture: Arc<Picture>,
    /// Where its part of `schedules` ends.
    end: usize,
}

pub(in crate::engine) struct Snapshot {
    limits: Limits,
    through: u64,
    watermark: Id,
    progress: (usize, u64),
    /// In the order of keyspace IDs, with their schedules one after another:
    /// writers wait while these are taken.
    spaces: Vec<Pinned>,
    schedules: Vec<u8>,
}

fn high_key(input: &mut Decoder<'_>) -> Option<Option<Vec<u8>>> {
    match input.word()? {
        0 => Some(None),
        1 => Some(Some(input.key()?)),
        _ => None,
    }
}

fn header(
    input: &mut Decoder<'_>,
    planner: &mut Planner,
    ceiling: u64,
) -> Option<(u64, usize, u64)> {
    let through = input.word()?;
    if through > ceiling {
        return None;
    }
    planner.start_at(input.word()?)?;
    Some((through, input.number()?, input.word()?))
}

impl Pool {
    /// `None` once the schedule may be at odds with the files.
    pub(in crate::engine) fn checkpoint(&self) -> Option<Snapshot> {
        let state = self.lock();
        if matches!(state.mode, Mode::Broken) {
            return None;
        }
        let mut spaces = Vec::with_capacity(state.spaces.len());
        let mut schedule = Encoder::default();
        for (&id, s) in &state.spaces {
            schedule.word(u64::from(s.published_high.is_some()));
            if let Some(high) = &s.published_high {
                schedule.bytes(high);
            }
            state.planner.save_space(id, &mut schedule);
            s.catalog.save_jobs(&state.planner, &mut schedule);
            spaces.push(Pinned {
                space: id,
                picture: s.catalog.pin(),
                end: schedule.0.len(),
            });
        }
        Some(Snapshot {
            limits: state.planner.limits(),
            through: self.published.load(Ordering::Acquire),
            watermark: state.planner.watermark(),
            progress: state.planner.wave_progress(),
            spaces,
            schedules: schedule.0,
        })
    }

    pub(in crate::engine) fn restore(
        &self,
        core: &Core,
        bytes: &[u8],
        stripes: Vec<(u32, catalog::Runs)>,
        mut waiting: Files,
    ) -> Option<()> {
        let _writers = core.lock_writers();
        let shared = core.read_shared();
        let mut state = self.lock();
        let now = Instant::now();
        let mut input = Decoder(bytes);
        let (through, tables, bytes) = header(&mut input, &mut state.planner, core.current_seq())?;
        self.published.store(through, Ordering::Release);
        for (id, runs) in stripes {
            match input.word()? {
                0 if runs.is_empty() => continue,
                1 => (),
                _ => return None,
            }
            let high = high_key(&mut input)?;
            let catalog = Catalog::restore(
                &core.chunks,
                id,
                &mut state.planner,
                &mut input,
                runs,
                &mut waiting.keys,
                high.as_deref(),
            )?;
            let live = &shared.keyspaces[&id];
            dictionaries::recovered(&live.dictionaries, &catalog.pin());
            self.show(id, &catalog);
            state.spaces.insert(
                id,
                Space {
                    catalog,
                    published_high: high.clone(),
                    high,
                    context: live.dictionaries.clone(),
                    prefix: live.prefix_filter.clone(),
                    live: live.live.clone(),
                    silence: None,
                    tidy: None,
                },
            );
            state.writing(core, id, live, now, Writers::Light);
        }
        state.refresh_directory();
        state.planner.check_restored(tables, bytes)?;
        if !input.0.is_empty() || !waiting.keys.is_empty() {
            return None;
        }
        for id in state.spaces.keys().copied().collect::<Vec<_>>() {
            state.planner.restart(id);
            state.refresh_stale(core, id);
        }
        drop(state);
        drop(shared);
        let frozen = core.cohorts.visible();
        if frozen.is_empty() {
            self.published.store(core.current_seq(), Ordering::Release);
        }
        for (i, cohort) in frozen.iter().enumerate() {
            // Only the last publication can ever cover the entire cut.
            let through = if i + 1 == frozen.len() {
                core.current_seq()
            } else {
                through
            };
            self.enqueue_through(core, cohort.clone(), through);
        }
        Some(())
    }
}

impl Snapshot {
    pub(in crate::engine) fn encode<'a>(
        &self,
        ceiling: u64,
        spaces: impl Iterator<Item = (u32, &'a mut catalog::Runs, &'a mut BTreeMap<u128, Object>)>,
    ) -> Option<Vec<u8>> {
        let mut out = Encoder::default();
        out.word(self.through);
        out.word(self.watermark);
        out.count(self.progress.0);
        out.word(self.progress.1);
        // Replay only scheduler metadata. Workers and writers have already
        // been released and can replace any of the pinned pictures.
        let mut planner = Planner::new(self.limits);
        let (_, tables, bytes) = header(&mut Decoder(&out.0), &mut planner, ceiling)?;
        for (id, runs, objects) in spaces {
            let Ok(at) = self.spaces.binary_search_by_key(&id, |pin| pin.space) else {
                out.word(0);
                continue;
            };
            let pin = &self.spaces[at];
            let start = at
                .checked_sub(1)
                .map_or(0, |before| self.spaces[before].end);
            let schedule = &self.schedules[start..pin.end];
            out.word(1);
            out.0.extend_from_slice(schedule);
            pin.picture.save_files(&mut out, runs, objects);
            let mut input = Decoder(schedule);
            let high = high_key(&mut input)?;
            pin.picture
                .check_schedule(&mut planner, &mut input, high.as_deref(), objects)?;
            if !input.0.is_empty() {
                return None;
            }
        }
        planner.check_restored(tables, bytes)?;
        Some(out.0)
    }
}
