//! Flush boundaries, common to every worker for the lifetime of a table.
use super::*;
use crate::memtable::Records;

#[inline(always)]
fn key_head(key: &[u8]) -> u64 {
    if let Some(first) = key.first_chunk::<8>() {
        u64::from_be_bytes(*first)
    } else {
        let mut buf = [0u8; 8];
        buf[..key.len()].copy_from_slice(key);
        u64::from_be_bytes(buf)
    }
}

struct PartitionMerge<'a> {
    iters: Vec<Records<'a>>,
    current: Vec<Option<Record<'a>>>,
    prefixes: Vec<u64>,
    tree: Vec<u32>,
    k: usize,
    end: Option<&'a [u8]>,
    end_head: u64,
    touch: u8,
}

impl<'a> PartitionMerge<'a> {
    fn new(mut iters: Vec<Records<'a>>, end: Option<&'a [u8]>) -> Self {
        let k = iters.len().max(1).next_power_of_two();
        let end_head = end.map_or(u64::MAX, key_head);
        let mut current = Vec::with_capacity(k);
        let mut prefixes = Vec::with_capacity(k);
        for iter in &mut iters {
            match iter.next() {
                Some(r) => {
                    let h = key_head(r.key);
                    if h < end_head || end.is_none_or(|e| r.key < e) {
                        prefixes.push(h);
                        current.push(Some(r));
                    } else {
                        prefixes.push(u64::MAX);
                        current.push(None);
                    }
                }
                None => {
                    prefixes.push(u64::MAX);
                    current.push(None);
                }
            }
        }
        current.resize(k, None);
        prefixes.resize(k, u64::MAX);
        let mut merge = Self {
            iters,
            current,
            prefixes,
            tree: vec![0; k],
            k,
            end,
            end_head,
            touch: 0,
        };
        if k > 1 {
            let mut winners = vec![0u32; 2 * k];
            for i in 0..k {
                winners[k + i] = i as u32;
            }
            for node in (1..k).rev() {
                let l = winners[2 * node];
                let r = winners[2 * node + 1];
                if merge.before(l as usize, r as usize) {
                    winners[node] = l;
                    merge.tree[node] = r;
                } else {
                    winners[node] = r;
                    merge.tree[node] = l;
                }
            }
            merge.tree[0] = winners[1];
        }
        merge
    }

    #[inline(always)]
    fn before(&self, a: usize, b: usize) -> bool {
        let pa = self.prefixes[a];
        let pb = self.prefixes[b];
        if pa != pb {
            return pa < pb;
        }
        self.before_slow(a, b)
    }

    #[cold]
    fn before_slow(&self, a: usize, b: usize) -> bool {
        match (self.current[a], self.current[b]) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(ra), Some(rb)) => ra.key.cmp(rb.key).then(b.cmp(&a)).is_lt(),
        }
    }

    #[inline]
    fn advance_winner(&mut self) {
        let w = self.tree[0] as usize;
        match self.iters[w].next() {
            Some(r) => {
                self.touch ^= self.iters[w].touch_next_key();
                let h = key_head(r.key);
                if h < self.end_head || self.end.is_none_or(|e| r.key < e) {
                    self.prefixes[w] = h;
                    self.current[w] = Some(r);
                } else {
                    self.prefixes[w] = u64::MAX;
                    self.current[w] = None;
                }
            }
            None => {
                self.prefixes[w] = u64::MAX;
                self.current[w] = None;
            }
        }
        if self.k > 1 {
            let mut winner = w as u32;
            let mut wp = self.prefixes[w];
            let mut node = (w + self.k) >> 1;
            while node > 0 {
                let challenger = self.tree[node];
                let cp = self.prefixes[challenger as usize];
                let take = if cp != wp {
                    cp < wp
                } else {
                    self.before_slow(challenger as usize, winner as usize)
                };
                if take {
                    self.tree[node] = winner;
                    winner = challenger;
                    wp = cp;
                }
                node >>= 1;
            }
            self.tree[0] = winner;
        }
    }

    #[inline]
    fn next_unique(&mut self) -> Option<Record<'a>> {
        let w = self.tree[0] as usize;
        let r = self.current[w]?;
        let head = self.prefixes[w];
        self.advance_winner();
        loop {
            let nxt = self.tree[0] as usize;
            if self.prefixes[nxt] != head
                || self.current[nxt].is_none_or(|other| other.key != r.key)
            {
                break;
            }
            self.advance_winner();
        }
        Some(r)
    }
}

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
    dictionary: Option<Arc<SharedDictionary>>,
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
            // append order. Sample the first few keys in each partition
            // during the lower-bound seek. A mistaken prediction costs
            // work only. The high key still proves every later extension.
            let mut ascending = true;
            let first = cohort
                .tables()
                .filter_map(|t| {
                    let mut rows = t.iter_from_in(prefix.key(&[])).peekable();
                    let first = rows.peek()?.key;
                    ascending = ascending
                        && rows
                            .take(8)
                            .take_while(|r| r.key.starts_with(prefix.as_bytes()))
                            .is_sorted_by_key(|r| r.seq);
                    Some(first)
                })
                .min()
                .and_then(|k| k.strip_prefix(prefix.as_bytes()));
            if let Some(first) = first {
                let last = cohort
                    .tables()
                    .filter_map(|t| t.before(&end))
                    .max()
                    .unwrap();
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
            let dictionary = space.context.active();
            spaces.insert(
                id,
                Target {
                    raised,
                    destination,
                    prefix: space.prefix_rule(),
                    dictionary,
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
    merge: &'m mut PartitionMerge<'a>,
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
        let mut r = self.merge.next_unique()?;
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
        let iters: Vec<_> = cohort
            .tables()
            .map(|t| t.iter_from_in(Key::plain(lo)))
            .collect();
        let mut merge = PartitionMerge::new(iters, end);
        let mut pending: Option<(u32, Record<'_>)> = None;
        while let Some((id, first)) = pending.take().or_else(|| {
            let mut r = merge.next_unique()?;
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
        std::hint::black_box(merge.touch);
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
        let dictionary = target.dictionary.as_ref();
        let keep = matches!(
            target.destination,
            Destination::Waiting {
                drop_tombstones: false
            }
        );
        let rows = rows.filter(|r| keep || !matches!(r.value, Value::Tombstone));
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
        let mut out = packed(core, target.dictionary.as_ref(), false, target.prefix);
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

/// Up to `slices - 1` ascending stored keys that cut the cohort's input into
/// about equal parts, from keys spread over each table and weighted by its
/// input per key.
fn split_keys(cohort: &cohorts::Cohort, slices: usize) -> Vec<Vec<u8>> {
    let mut samples = Vec::new();
    for table in cohort.tables().filter(|_| slices > 1) {
        let keys = table.split_keys(16 * slices);
        let input = table.memory().payload + table.len() * crate::run::RECORD_INPUT_OVERHEAD;
        let weight = input / (keys.len() + 1);
        samples.extend(keys.into_iter().map(|key| (key, weight)));
    }
    samples.sort_unstable();
    let total: usize = samples.iter().map(|(_, weight)| weight).sum();
    let (mut seen, mut splits) = (0, Vec::<Vec<u8>>::new());
    for (key, weight) in samples {
        seen += weight;
        if splits.len() + 1 < slices
            && seen * slices >= total * (splits.len() + 1)
            && splits.last().is_none_or(|last| last.as_slice() < key)
        {
            splits.push(key.to_vec());
        }
    }
    splits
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
                    dictionary: None,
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
