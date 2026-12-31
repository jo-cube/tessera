//! Flush boundaries, common to every worker for the lifetime of a table.
use super::*;
pub(super) struct Plan {
    cuts: Vec<Vec<u8>>,
    spaces: BTreeMap<u32, Target>,
}

enum Destination {
    Waiting { drop_tombstones: bool },
    // Extensions always clear the high key. The position affects filters only.
    Packed { bottom: bool },
}

struct Target {
    raised: Option<Vec<u8>>,
    destination: Destination,
    active: crate::run::Dictionaries,
    prefix: crate::PrefixFilter,
}

pub(super) struct Bounds {
    cuts: Vec<Vec<u8>>,
    ranges: Vec<Range>,
}

struct Range {
    id: u32,
    first: Vec<u8>,
    last: Vec<u8>,
    ascending: bool,
}

impl Bounds {
    pub(super) fn choose(cohort: &Cohort, of: u32) -> Self {
        let cuts = split_keys(cohort, of as usize);
        let mut ranges = Vec::new();
        for &id in cohort.accepted.keys() {
            let prefix = KeyPrefix::new(id);
            // Prefixes end with a byte below 128, so this cannot overflow.
            let mut end = prefix.as_bytes().to_vec();
            *end.last_mut().unwrap() += 1;
            // With no older keys, disjointness alone says nothing about
            // append order. Sample the first few keys in the keyspace
            // during the lower-bound seek. A mistaken prediction costs
            // work only. The high key still proves every later extension.
            let mut rows = cohort.table.iter_from_in(prefix.key(&[])).peekable();
            if let Some(first) = rows
                .peek()
                .and_then(|r| r.key.strip_prefix(prefix.as_bytes()))
            {
                let ascending = rows
                    .take(8)
                    .take_while(|r| r.key.starts_with(prefix.as_bytes()))
                    .is_sorted_by_key(|r| r.seq);
                let last = cohort.table.before(&end).unwrap();
                ranges.push(Range {
                    id,
                    first: first.to_vec(),
                    last: last[prefix.as_bytes().len()..].to_vec(),
                    ascending,
                });
            }
        }
        Self { cuts, ranges }
    }

    pub(super) fn install(self, state: &mut State) -> Plan {
        let mut spaces = BTreeMap::new();
        for Range {
            id,
            first,
            last,
            ascending,
        } in self.ranges
        {
            let Some(space) = state.spaces.get_mut(&id) else {
                continue;
            };
            let drop_tombstones = catalog::Coverage::Flush {
                first: &first,
                high: space.high.as_deref(),
            }
            .may_forget();
            let destination = if drop_tombstones && (space.high.is_some() || ascending) {
                Destination::Packed {
                    bottom: state.planner.is_bottom_extension(id),
                }
            } else {
                Destination::Waiting { drop_tombstones }
            };
            let raised = space
                .high
                .as_ref()
                .is_none_or(|high| last > *high)
                .then(|| {
                    space.high = Some(last.clone());
                    last
                });
            spaces.insert(
                id,
                Target {
                    raised,
                    destination,
                    prefix: space.prefix_rule(),
                    active: space.context.current(),
                },
            );
        }
        Plan {
            cuts: self.cuts,
            spaces,
        }
    }
}

type Files = Vec<(u32, catalog::Data)>;

/// The files of one key interval, by keyspace. Shared, as they stay with
/// their table until it is published.
pub(super) type Slice = Arc<Files>;

struct SpaceRows<'a, 'm> {
    merge: &'m mut dyn Iterator<Item = Record<'a>>,
    id: u32,
    next: &'m mut Option<(u32, Record<'a>)>,
}

impl<'a> Iterator for SpaceRows<'a, '_> {
    type Item = Record<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if let Some((id, r)) = self.next.take() {
            if id == self.id {
                return Some(r);
            }
            *self.next = Some((id, r));
            return None;
        }
        let mut r = self.merge.next()?;
        let (id, key) = KeyPrefix::split(r.key).unwrap();
        r.key = key;
        if id == self.id {
            Some(r)
        } else {
            *self.next = Some((id, r));
            None
        }
    }
}

impl Plan {
    pub(super) fn publish_bounds(&self, state: &mut State) {
        for (id, target) in &self.spaces {
            if let Some(last) = &target.raised
                && let Some(space) = state.spaces.get_mut(id)
            {
                space.published_high = Some(last.clone());
            }
        }
    }

    pub(super) fn build(
        &self,
        core: &Core,
        cohort: &Cohort,
        index: usize,
    ) -> Result<Slice, waiting::Error> {
        let mut slice = Files::new();
        if index > self.cuts.len() {
            return Ok(slice.into());
        }
        let lo = index.checked_sub(1).map_or(&[][..], |i| &self.cuts[i]);
        let end = self.cuts.get(index).map(Vec::as_slice);
        let mut merge = cohort
            .table
            .iter_from_in(Key::plain(lo))
            .take_while(|r| end.is_none_or(|e| r.key < e));
        let mut pending: Option<(u32, Record<'_>)> = None;
        while let Some((id, first)) = pending.take().or_else(|| {
            let mut r = merge.next()?;
            let (id, key) = KeyPrefix::split(r.key).unwrap();
            r.key = key;
            Some((id, r))
        }) {
            pending = Some((id, first));
            let mut rows = SpaceRows {
                merge: &mut merge,
                id,
                next: &mut pending,
            };
            self.encode_stream(core, id, &mut rows, &mut slice)?;
            // Drain remaining keys for a space removed before install.
            for _ in rows {}
        }
        Ok(slice.into())
    }

    fn encode_stream<'a>(
        &self,
        core: &Core,
        id: u32,
        rows: impl Iterator<Item = Record<'a>>,
        slice: &mut Files,
    ) -> Result<(), waiting::Error> {
        let Some(target) = self.spaces.get(&id) else {
            return Ok(());
        };
        let keep = matches!(
            target.destination,
            Destination::Waiting {
                drop_tombstones: false
            }
        );
        let mut rows = rows
            .filter(|r| keep || !matches!(r.value, Value::Tombstone))
            .peekable();
        while let Some(first) = rows.peek() {
            let (dictionary, end) = target.active.at(first.key);
            let part = std::iter::from_fn(|| rows.next_if(|r| end.is_none_or(|k| r.key < k)));
            Self::encode_range(core, id, target, dictionary, part, slice)?;
        }
        Ok(())
    }

    fn encode_range<'a>(
        core: &Core,
        id: u32,
        target: &Target,
        dictionary: Option<&Arc<SharedDictionary>>,
        rows: impl Iterator<Item = Record<'a>>,
        slice: &mut Files,
    ) -> Result<(), waiting::Error> {
        if let Destination::Packed { bottom } = target.destination {
            let mut builder = packed(core, dictionary, bottom, target.prefix);
            let mut bytes = 0;
            for r in rows {
                let n = crate::run::input_len(r.key, r.value);
                if bytes != 0 && bytes + n > core.target_run_len {
                    slice.push((id, catalog::Data::Packed(builder.finish())));
                    builder = packed(core, dictionary, bottom, target.prefix);
                    bytes = 0;
                }
                match builder.add(r.key, r.value) {
                    Ok(()) => {}
                    Err(crate::block::BuildError::RunFull) if bytes != 0 => {
                        slice.push((id, catalog::Data::Packed(builder.finish())));
                        builder = packed(core, dictionary, bottom, target.prefix);
                        bytes = 0;
                        builder.add(r.key, r.value)?;
                    }
                    Err(err) => return Err(err.into()),
                }
                bytes += n;
            }
            if bytes != 0 {
                slice.push((id, catalog::Data::Packed(builder.finish())));
            }
        } else {
            let mut encoder = waiting::values::Flush::new(core.encoding, dictionary);
            let mut streams = Vec::new();
            encoder.flush_streams(&core.chunks, target.prefix, rows, &mut streams)?;
            slice.extend(streams.into_iter().map(|s| (id, catalog::Data::Waiting(s))));
        }
        Ok(())
    }
}

pub(super) type Batches = Vec<(u32, u64, FlushReport, catalog::Batch)>;

/// Spend less than one percent of the input on a contiguous packing trial.
/// A run builder sees adjacent keys just as it would during a gather.
const SAMPLE_SHARE: u64 = 128;

impl Plan {
    fn saving(&self, core: &Core, held: &Flushed, file: &catalog::Data) -> Option<u64> {
        let catalog::Data::Waiting(keys) = file else {
            return None;
        };
        let limit = (held.size / SAMPLE_SHARE).min(crate::chunk::CHUNK_BYTES as u64);
        if core.memory_limit.is_some() || limit < core.target_block_compressed as u64 {
            return None;
        }
        let target = &self.spaces[&held.space];
        // Estimate the space for surviving values. Deletion markers break
        // up groups of similar neighbours until the bottom removes them.
        let mut out = packed(
            core,
            target.active.at(keys.range()?.0).0,
            false,
            target.prefix,
        );
        let mut values = waiting::Values::scan();
        let mut pos = waiting::Position::seek(keys, &[]).ok()??;
        let mut size = 0;
        while pos.weight() <= limit - size {
            let (key, deleted) = pos.head();
            if !deleted {
                out.add(key, values.load(&pos).ok()?).ok()?;
            }
            size += pos.weight();
            if !pos.advance().ok()? {
                break;
            }
        }
        if size == 0 {
            return None;
        }
        let run = out.finish();
        let cost = (run.stored_len() + run.held_bytes()) as u128;
        let estimate = cost * u128::from(held.size) / u128::from(size);
        Some(
            held.waiting_cost
                .saturating_sub(u64::try_from(estimate).ok()?),
        )
    }

    /// Account from the sealed files, once per table and outside the pool lock.
    pub(super) fn assemble(
        &self,
        core: &Core,
        slices: &[Slice],
        table: Id,
    ) -> (Vec<Flushed>, Batches) {
        let pool = &core.chunks;
        let mut spaces = BTreeMap::new();
        for (id, file) in slices.iter().flat_map(|slice| slice.iter()) {
            spaces.entry(*id).or_insert_with(Vec::new).push(file);
        }
        spaces
            .into_iter()
            .map(|(id, files)| {
                #[cfg(feature = "diagnostics")]
                let raw = files
                    .iter()
                    .map(|data| match data {
                        catalog::Data::Waiting(k) => k.weight as usize,
                        catalog::Data::Packed(r) => r.raw_block_bytes() as usize,
                    })
                    .sum();
                let sample = files[table as usize % files.len()];
                let batch = catalog::Batch::from_data(pool, files.into_iter().cloned());
                let (mut held, report) = batch.report(id);
                held.saving = self.saving(core, &held, sample).unwrap_or(0);
                #[cfg(feature = "diagnostics")]
                pool.work(0, 0, raw, report.run_bytes);
                (held, (id, held.size, report, batch))
            })
            .unzip()
    }
}

fn split_keys(cohort: &Cohort, slices: usize) -> Vec<Vec<u8>> {
    cohort
        .table
        .split_keys(slices)
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect()
}

#[test]
fn a_packing_estimate_distinguishes_markers_from_small_random_values() {
    let mut rng = crate::test_support::Rng(23);
    let mut keys: Vec<_> = (0..32768).map(|_| rng.next().to_be_bytes()).collect();
    keys.sort_unstable();
    let values: Vec<_> = (0..keys.len()).map(|_| rng.next().to_be_bytes()).collect();
    for memory_limit in [None, Some(64 << 20)] {
        let core = Core::new(&Options {
            memory_limit,
            ..Options::default()
        });
        let plan = Plan {
            cuts: vec![],
            spaces: BTreeMap::from([(
                1,
                Target {
                    destination: Destination::Waiting {
                        drop_tombstones: false,
                    },
                    raised: None,
                    active: Default::default(),
                    prefix: crate::PrefixFilter::None,
                },
            )]),
        };
        for deletes in [false, true] {
            let rows = keys.iter().zip(&values).map(|(key, value)| Record {
                key,
                value: if deletes {
                    Value::Tombstone
                } else {
                    Value::Bytes(value)
                },
                seq: 1,
            });
            let mut files = Files::new();
            plan.encode_stream(&core, 1, rows, &mut files).unwrap();
            let (held, _) = plan.assemble(&core, &[Arc::new(files)], 1);
            let part = held[0];
            assert_eq!(part.records, keys.len() as u64);
            assert_eq!(
                part.saving > part.waiting_cost / 3,
                deletes && memory_limit.is_none()
            );
        }
    }
}
