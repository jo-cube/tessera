//! A checkpoint pins the published pictures. Workers may finish more
//! intervals as soon as those pins have been taken.
use super::*;
use crate::persist::{Decoder, Encoder};
use waiting::persist::{Files, Object};

struct Pinned {
    picture: Arc<Picture>,
    schedule: Encoder,
}

pub(in crate::engine) struct Snapshot {
    through: u64,
    watermark: Id,
    progress: (usize, u64),
    spaces: BTreeMap<u32, Pinned>,
}

impl Pool {
    pub(in crate::engine) fn checkpoint(&self) -> Snapshot {
        let state = self.state.lock().unwrap();
        let mut spaces = BTreeMap::new();
        for (&id, s) in &state.spaces {
            let mut schedule = Encoder::default();
            schedule.word(u64::from(s.published_high.is_some()));
            if let Some(high) = &s.published_high {
                schedule.bytes(high);
            }
            state.planner.save_space(id, &mut schedule);
            s.catalog.save_jobs(&state.planner, &mut schedule);
            spaces.insert(
                id,
                Pinned {
                    picture: s.catalog.pin(),
                    schedule,
                },
            );
        }
        Snapshot {
            through: self.published.load(Ordering::Acquire),
            watermark: state.planner.watermark(),
            progress: state.planner.wave_progress(),
            spaces,
        }
    }

    pub(in crate::engine) fn restore(
        &self,
        core: &Core,
        bytes: &[u8],
        stripes: Vec<(u32, catalog::Runs)>,
        mut waiting: Files,
    ) -> Option<()> {
        let parts = core.write_all_partitions();
        core.show_actives(&parts);
        let shared = core.read_shared();
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        let mut input = Decoder(bytes);
        let through = input.word()?;
        if through > core.current_seq() {
            return None;
        }
        self.published.store(through, Ordering::Release);
        state.planner.start_at(input.word()?)?;
        let tables = input.number()?;
        let bytes = input.word()?;
        for (id, runs) in stripes {
            match input.word()? {
                0 if runs.is_empty() => continue,
                1 => (),
                _ => return None,
            }
            let high = match input.word()? {
                0 => None,
                1 => Some(input.key()?),
                _ => return None,
            };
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
        state.planner.restore_progress(tables, bytes)?;
        if !input.0.is_empty() || !waiting.keys.is_empty() {
            return None;
        }
        for id in state.spaces.keys().copied().collect::<Vec<_>>() {
            state.planner.restart(id);
            state.refresh_stale(id);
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
        spaces: impl Iterator<Item = (u32, &'a mut catalog::Runs, &'a mut BTreeMap<u128, Object>)>,
    ) -> Vec<u8> {
        let mut out = Encoder::default();
        out.word(self.through);
        out.word(self.watermark);
        out.count(self.progress.0);
        out.word(self.progress.1);
        for (id, runs, objects) in spaces {
            let Some(pin) = self.spaces.get(&id) else {
                out.word(0);
                continue;
            };
            out.word(1);
            out.0.extend_from_slice(&pin.schedule.0);
            pin.picture.save_files(&mut out, runs, objects);
        }
        out.0
    }
}
