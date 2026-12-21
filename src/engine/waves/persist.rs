//! A checkpoint pins the published pictures. Workers may finish more
//! intervals as soon as those pins have been taken.
use super::*;
use std::io;

type Runs = Vec<(usize, u64, SharedRun)>;
pub(in crate::engine) struct Snapshot {
    spaces: BTreeMap<u32, (Arc<Picture>, Option<Vec<u8>>)>,
    busy: bool,
}

impl Pool {
    pub(in crate::engine) fn checkpoint(&self) -> Snapshot {
        let state = self.state.lock().unwrap();
        Snapshot {
            spaces: state
                .spaces
                .iter()
                .map(|(&id, s)| (id, (s.catalog.pin(), s.high.clone())))
                .collect(),
            busy: state.spaces.values().any(|s| !s.catalog.settled()),
        }
    }

    pub(in crate::engine) fn restore(
        &self,
        core: &Core,
        mut bytes: &[u8],
        stripes: Vec<(u32, Runs)>,
    ) -> Option<()> {
        let parts = core.write_all_partitions();
        core.show_actives(&parts);
        let shared = core.read_shared();
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if bytes.split_off_first()? != &1 {
            return None;
        }
        for (id, runs) in stripes {
            let len = u32::from_le_bytes(bytes.split_off(..4)?.try_into().ok()?) as usize;
            let high = if len == 0 {
                None
            } else {
                Some(bytes.split_off(..len - 1)?.to_vec())
            };
            let mut batches = Vec::new();
            let mut sizes = Vec::new();
            for group in runs.chunk_by(|a, b| a.1 == b.1) {
                if group[0].1 != batches.len() as u64 + 1
                    || group.iter().any(|(level, _, r)| {
                        *level != 0
                            || r.run.max_seq() != 0
                            || Some(r.run.key_range().unwrap().max) > high.as_deref()
                    })
                {
                    return None;
                }
                let batch = catalog::Batch::from_data(
                    &core.chunks,
                    group
                        .iter()
                        .map(|(_, _, r)| catalog::Data::Packed(r.run.clone())),
                );
                sizes.push(batch.report(id).0.size);
                batches.push(batch);
            }
            let names = state.planner.add_space(id, &sizes);
            let catalog =
                Catalog::from_stripes(&core.chunks, id, names.into_iter().zip(batches).collect());
            let live = &shared.keyspaces[&id];
            self.show(id, &catalog);
            state.spaces.insert(
                id,
                Space {
                    catalog,
                    high,
                    context: live.dictionaries.clone(),
                    prefix: live.prefix_filter.clone(),
                    live: live.live.clone(),
                    last: None,
                    tidy: None,
                },
            );
            state.writing(core, id, live, now, Writers::Light);
            state.refresh_stale(id);
        }
        if !bytes.is_empty() {
            return None;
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
                0
            };
            self.enqueue_through(core, cohort.clone(), through);
        }
        Some(())
    }
}

impl Snapshot {
    pub(in crate::engine) fn encode<'a>(
        &self,
        bytes: &mut Vec<u8>,
        spaces: impl Iterator<Item = (u32, &'a mut Runs)>,
    ) -> io::Result<()> {
        bytes.push(1);
        for (id, runs) in spaces {
            let entry = self.spaces.get(&id);
            let high = entry.and_then(|(_, high)| high.as_deref());
            bytes.extend_from_slice(&high.map_or(0, |k| k.len() as u32 + 1).to_le_bytes());
            bytes.extend_from_slice(high.unwrap_or_default());
            if let Some((picture, _)) = entry {
                for (depth, file) in picture.files() {
                    let (Some(depth), catalog::Data::Packed(run)) = (depth, &file.data) else {
                        return Err(io::Error::other(
                            "waiting rows have no packed representation",
                        ));
                    };
                    if self.busy || run.slice().is_some() {
                        return Err(io::Error::other("unfinished catalog interval"));
                    }
                    let (id, crc) = run.checkpoint(checkpoint::new_run_id);
                    runs.push((
                        0,
                        depth as u64 + 1,
                        Arc::new(Published {
                            id: *id,
                            checkpoint_crc: crc.clone(),
                            largest_block: run.largest_block(),
                            run: run.clone(),
                        }),
                    ));
                }
            }
        }
        Ok(())
    }
}
