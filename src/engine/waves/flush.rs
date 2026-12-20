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

struct Target {
    above: bool,
    bottom: bool,
    dictionary: CapturedDictionary,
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
        let cuts = flush_job::split_keys(cohort, of as usize);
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
            let above = space.high.as_ref().map_or(ascending, |high| first > *high);
            if space.high.as_ref().is_none_or(|high| last > *high) {
                space.high = Some(last);
            }
            let dictionary = space.context.capture();
            let bottom = above && state.planner.is_bottom_extension(id);
            spaces.insert(
                id,
                Target {
                    above,
                    bottom,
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

pub(super) type Slice = Vec<(u32, catalog::Data)>;

impl Plan {
    pub(super) fn build(
        &self,
        core: &Core,
        cohort: &Cohort,
        index: usize,
    ) -> Result<Slice, waiting::Error> {
        let mut slice = Slice::new();
        if index > self.cuts.len() {
            return Ok(slice);
        }
        let lo = index.checked_sub(1).map_or(&[][..], |i| &self.cuts[i]);
        let end = self.cuts.get(index).map(Vec::as_slice);
        let iters: Vec<_> = cohort
            .tables()
            .map(|t| t.iter_from_in(Key::plain(lo)))
            .collect();
        let mut merge = PartitionMerge::new(iters, end);
        let mut rows = Vec::new();
        let mut current = None;
        while let Some(mut r) = merge.next_unique() {
            let (id, key) = KeyPrefix::split(r.key).unwrap();
            if current != Some(id) {
                if let Some(previous) = current {
                    self.encode(core, previous, &rows, &mut slice)?;
                    rows.clear();
                }
                current = Some(id);
            }
            r.key = key;
            rows.push(r);
        }
        std::hint::black_box(merge.touch);
        if let Some(id) = current {
            self.encode(core, id, &rows, &mut slice)?;
        }
        Ok(slice)
    }

    fn encode(
        &self,
        core: &Core,
        id: u32,
        rows: &[Record<'_>],
        slice: &mut Slice,
    ) -> Result<(), waiting::Error> {
        match self.file(core, id, rows, slice) {
            Err(waiting::Error::Build(crate::block::BuildError::RunFull)) if rows.len() > 1 => {
                let (left, right) = rows.split_at(rows.len() / 2);
                self.encode(core, id, left, slice)?;
                self.encode(core, id, right, slice)
            }
            result => result,
        }
    }

    fn file(
        &self,
        core: &Core,
        id: u32,
        rows: &[Record<'_>],
        slice: &mut Slice,
    ) -> Result<(), waiting::Error> {
        let Some(target) = self.spaces.get(&id) else {
            return Ok(());
        };
        let dictionary = &target.dictionary;
        if target.above {
            let mut files = vec![];
            let mut builder = packed(core, dictionary, target.bottom);
            let mut bytes = 0;
            for r in rows {
                // There cannot be an older value for a key above the
                // high watermark, including in unpublished cohorts.
                if matches!(r.value, Value::Tombstone) {
                    continue;
                }
                let n = crate::run::input_len(r.key, r.value);
                if bytes != 0 && bytes + n > core.target_run_len {
                    files.push(builder.finish());
                    builder = packed(core, dictionary, target.bottom);
                    bytes = 0;
                }
                builder.add_catalog(r.key, r.seq, r.value)?;
                bytes += n;
            }
            if bytes != 0 {
                files.push(builder.finish());
            }
            slice.extend(files.into_iter().map(|r| (id, catalog::Data::Packed(r))));
        } else {
            let mut encoder =
                waiting::values::Flush::new(core.encoding, dictionary.active.as_ref());
            let stream = encoder.flush_slice(&core.chunks, rows)?;
            slice.push((id, catalog::Data::Waiting(stream)));
        }
        Ok(())
    }
}

pub(super) type Batches = Vec<(u32, FlushReport, catalog::Batch)>;

/// Account from the sealed files, once per table and outside the pool lock.
pub(super) fn assemble(pool: &ChunkPool, slices: BTreeMap<u32, Slice>) -> (Vec<Flushed>, Batches) {
    let mut spaces = BTreeMap::new();
    for (id, file) in slices.into_values().flatten() {
        spaces.entry(id).or_insert_with(Vec::new).push(file);
    }
    spaces
        .into_iter()
        .map(|(id, files)| {
            let batch = catalog::Batch::from_data(pool, files.into_iter());
            let (held, report) = batch.report(id);
            (held, (id, report, batch))
        })
        .unzip()
}
