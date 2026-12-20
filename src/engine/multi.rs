//! Batched lookups: one index sort, table passes, then one ordered pass per
//! run group. Values and metadata use reusable arenas; no per-key allocation.
use super::*;
use crate::run::{ReadWorkspace, waiting};
use records::RecordCache;
use std::ops::Range;

#[derive(Debug, Default, Clone)]
struct Hit {
    memory: bool,
    seq: Option<u64>,
    value: Option<Range<usize>>,
    input: usize,
    conflict: Option<(usize, usize)>,
    hash: Option<u64>,
}

#[derive(Default)]
pub(super) struct Workspace {
    order: Vec<usize>,
    probes: Vec<usize>,
    partitions: Vec<usize>,
    touched: Vec<usize>,
    hits: Vec<Hit>,
    values: Vec<u8>,
    unresolved: usize,
    read: ReadWorkspace,
    pub(super) waiting: Option<Box<waiting::Values>>,
    key: Vec<u8>,
}

impl Workspace {
    pub(super) fn retained_bytes(&self) -> usize {
        (self.order.capacity()
            + self.probes.capacity()
            + self.partitions.capacity()
            + self.touched.capacity())
            * size_of::<usize>()
            + self.hits.capacity() * size_of::<Hit>()
            + self.values.capacity()
            + self.read.retained_bytes()
            + self.key.capacity()
            + self
                .waiting
                .as_ref()
                .map_or(0, |w| size_of::<waiting::Values>() + w.retained_bytes())
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn capacity(&self) -> usize {
        self.read.capacity()
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn context_bytes(&self) -> usize {
        self.read.context_bytes()
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn blocks_loaded(&self) -> u64 {
        self.read.blocks_loaded()
    }

    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn values_loaded(&self) -> u64 {
        self.read.values_loaded()
    }

    /// Raw bytes in blocks loaded through this workspace.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn decoded_bytes(&self) -> u64 {
        self.read.decoded_bytes()
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn crc_bytes(&self) -> u64 {
        self.read.crc_bytes()
    }

    pub(super) fn prepare_empty(&mut self, len: usize) {
        self.order.clear();
        self.hits.clear();
        self.hits.resize_with(len, Hit::default);
        self.values.clear();
        self.unresolved = len;
    }

    pub(super) fn prepare<K: AsRef<[u8]>>(&mut self, keys: &[K]) {
        self.order.clear();
        self.order.extend(0..keys.len());
        if !keys
            .windows(2)
            .all(|pair| pair[0].as_ref() <= pair[1].as_ref())
        {
            self.order
                .sort_unstable_by(|&a, &b| keys[a].as_ref().cmp(keys[b].as_ref()));
        }
        self.hits.clear();
        self.hits.resize_with(keys.len(), Hit::default);
        self.values.clear();
        self.unresolved = keys.len();
    }

    #[cfg(test)]
    fn table<'a, K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        get: impl Fn(&[u8]) -> Option<Version<'a>>,
    ) {
        self.table_filtered(keys, None, |key, found| get(key).map(found));
    }

    pub(super) fn route_keys<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        rule: PartitionKey,
        count: usize,
    ) {
        self.partitions.clear();
        self.touched.clear();
        if count > 1 {
            self.partitions.reserve(keys.len());
            for key in keys {
                let p = rule.partition_of(key.as_ref(), count);
                self.partitions.push(p);
                if !self.touched.contains(&p) {
                    self.touched.push(p);
                }
            }
            self.touched.sort_unstable();
        } else {
            self.touched.push(0);
        }
    }

    /// Resolves keys of `partition` by `get`, which calls its argument with
    /// what it finds.
    fn table_filtered<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        partition: Option<usize>,
        get: impl Fn(&[u8], &mut dyn FnMut(Version<'_>)) -> Option<()>,
    ) {
        if self.unresolved == 0 {
            return;
        }
        for &index in &self.order {
            if self.hits[index].memory || partition.is_some_and(|p| self.partitions[index] != p) {
                continue;
            }
            let (hit, values) = (&mut self.hits[index], &mut self.values);
            let mut set = |version: Version<'_>| hit.set(version, 0, values);
            if get(keys[index].as_ref(), &mut set).is_some() {
                hit.memory = true;
                self.unresolved -= 1;
            }
        }
    }

    fn runs<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        directory: &RunDirectory,
    ) -> Result<(), ReadError> {
        if self.unresolved == 0 {
            return Ok(());
        }
        let mut any_found = false;
        for (group_max_seq, base, runs) in directory.group_slices() {
            if any_found {
                let min_seq = self
                    .hits
                    .iter()
                    .filter(|hit| !hit.memory)
                    .map(|hit| hit.seq)
                    .try_fold(u64::MAX, |min, seq| seq.map(|s| min.min(s)));
                if min_seq.is_some_and(|seq| seq > group_max_seq) {
                    break;
                }
            }
            let mut next = 0;
            let mut run_idx = 0;
            while next < self.order.len() && run_idx < runs.len() {
                while next < self.order.len() {
                    let hit = &self.hits[self.order[next]];
                    if hit.memory || hit.seq.is_some_and(|seq| seq > group_max_seq) {
                        next += 1;
                    } else {
                        break;
                    }
                }
                if next >= self.order.len() {
                    break;
                }
                let key = keys[self.order[next]].as_ref();
                let first_range = runs[run_idx].run.key_range().expect(NOT_EMPTY);
                let range = if first_range.max < key {
                    run_idx =
                        runs.partition_point(|r| r.run.key_range().expect(NOT_EMPTY).max < key);
                    if run_idx >= runs.len() {
                        break;
                    }
                    runs[run_idx].run.key_range().expect(NOT_EMPTY)
                } else {
                    first_range
                };
                let input = base + run_idx;
                let run = &runs[run_idx].run;
                run_idx += 1;
                while next < self.order.len() && keys[self.order[next]].as_ref() < range.min {
                    next += 1;
                }
                self.probes.clear();
                while next < self.order.len() && keys[self.order[next]].as_ref() <= range.max {
                    let index = self.order[next];
                    next += 1;
                    let hit = &mut self.hits[index];
                    if hit.memory || hit.seq.is_some_and(|seq| seq > run.max_seq()) {
                        continue;
                    }
                    if !run.excludes(keys[index].as_ref(), &mut hit.hash) {
                        self.probes.push(index);
                    }
                }
                if self.probes.is_empty() {
                    continue;
                }
                let Self {
                    read,
                    probes,
                    hits,
                    values,
                    ..
                } = self;
                run.view().get_many(keys, probes, read, |index, version| {
                    if let Some(version) = version {
                        hits[index].consider(version, input, values);
                        any_found = true;
                    }
                })?;
            }
        }
        for (index, hit) in self.hits.iter().enumerate() {
            if let Some(inputs) = hit.conflict {
                return Err(ReadError::ConflictingCopies(ConflictingCopies {
                    key: keys[index].as_ref().to_vec(),
                    seq: hit.seq.unwrap(),
                    inputs,
                }));
            }
        }
        Ok(())
    }
}

impl Hit {
    fn set(&mut self, version: Version<'_>, input: usize, values: &mut Vec<u8>) {
        self.seq = Some(version.seq);
        self.input = input;
        self.conflict = None;
        self.value = match version.value {
            Value::Tombstone => None,
            Value::Bytes(bytes) => {
                let start = values.len();
                values.extend_from_slice(bytes);
                Some(start..values.len())
            }
        };
    }
    fn consider(&mut self, version: Version<'_>, input: usize, values: &mut Vec<u8>) {
        match self.seq {
            Some(seq) if seq > version.seq => (),
            Some(seq) if seq == version.seq => {
                let equal = match (&self.value, version.value) {
                    (None, Value::Tombstone) => true,
                    (Some(range), Value::Bytes(bytes)) => &values[range.clone()] == bytes,
                    _ => false,
                };
                if !equal && self.conflict.is_none() {
                    self.conflict = Some((self.input.min(input), self.input.max(input)));
                }
            }
            _ => self.set(version, input, values),
        }
    }
}

impl Workspace {
    /// The value of each key prepared, in input order.
    pub(super) fn found(&self) -> impl Iterator<Item = Option<&[u8]>> {
        self.hits
            .iter()
            .map(|hit| hit.value.as_ref().map(|range| &self.values[range.clone()]))
    }

    /// Resolve distinct keys against their own tables in one cut. Duplicates
    /// share a range in the value arena, even for large values.
    fn cut<'a, K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        prefix: KeyPrefix,
        tables: impl Fn(usize) -> &'a [TableView],
        picture: Option<&catalog::Picture>,
        records: Option<&RecordCache>,
    ) -> Result<(), ReadError> {
        let mut previous: Option<usize> = None;
        self.order.retain(|&i| {
            if let Some(j) = previous
                && keys[i].as_ref() == keys[j].as_ref()
            {
                // The directory uses input for run ranks. In a cut its
                // only nonzero use is the one-based index of a duplicate's owner.
                self.hits[i].input = j + 1;
                self.hits[i].memory = true;
                self.unresolved -= 1;
                return false;
            }
            previous = Some(i);
            true
        });
        for &i in &self.order {
            let key = keys[i].as_ref();
            let p = self.partitions.get(i).copied().unwrap_or(0);
            let hit = &mut self.hits[i];
            for table in tables(p) {
                if table
                    .read(prefix.key(key), |v| hit.set(v, 0, &mut self.values))
                    .is_some()
                {
                    hit.memory = true;
                    self.unresolved -= 1;
                    break;
                }
            }
        }
        if self.unresolved > 0
            && let Some(picture) = picture
        {
            if let Some(records) = records {
                self.cached(keys, &prefix, picture.generation, records);
            }
            self.picture(keys, picture)?;
            if let Some(records) = records {
                self.record(keys, &prefix, picture.generation, records);
            }
        }
        if self.order.len() != keys.len() {
            for i in 0..keys.len() {
                let hit = &self.hits[i];
                if hit.input != 0 {
                    self.hits[i].value = self.hits[hit.input - 1].value.clone();
                }
            }
        }
        Ok(())
    }

    /// Visit files in key order within each row, newest row first. A deletion
    /// decides a key just like a value. Page addresses last only for this cut.
    fn picture<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        picture: &catalog::Picture,
    ) -> Result<(), ReadError> {
        use catalog::Data;
        if let Some(waiting) = &mut self.waiting {
            waiting.reset();
        }
        for row in picture.newest() {
            if self.unresolved == 0 {
                break;
            }
            let mut next = 0;
            while next < self.order.len() {
                let i = self.order[next];
                if self.hits[i].memory || self.hits[i].seq.is_some() {
                    next += 1;
                    continue;
                }
                let Some(held) = row.at_or_after(keys[i].as_ref()) else {
                    break;
                };
                let (first, last) = held.bounds();
                let data = &held.data;
                self.probes.clear();
                while next < self.order.len() {
                    let index = self.order[next];
                    let key = keys[index].as_ref();
                    if key > last {
                        break;
                    }
                    next += 1;
                    let hit = &mut self.hits[index];
                    if key < first || hit.memory || hit.seq.is_some() {
                        continue;
                    }
                    match data {
                        Data::Packed(run) => {
                            if !run.excludes(key, &mut hit.hash) {
                                self.probes.push(index);
                            }
                        }
                        Data::Waiting(file) => {
                            if file.filter_matches(&mut hit.hash, key) == Some(false) {
                                continue;
                            }
                            if let Some(mut pos) =
                                waiting::Position::seek_with(file, key, held.end(), &mut self.key)?
                            {
                                self.key = pos.take_key();
                                if self.key == key {
                                    let value = self.waiting.get_or_insert_default().load(&pos)?;
                                    hit.set(
                                        Version {
                                            seq: pos.head().1,
                                            value,
                                        },
                                        0,
                                        &mut self.values,
                                    );
                                    self.unresolved -= 1;
                                }
                            }
                        }
                    }
                }
                if let Data::Packed(run) = data
                    && !self.probes.is_empty()
                {
                    run.view()
                        .get_many(keys, &self.probes, &mut self.read, |i, found| {
                            if let Some(version) = found {
                                self.hits[i].set(version, 0, &mut self.values);
                                self.unresolved -= 1;
                            }
                        })?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn lookup_view<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        view: &View,
        partition: PartitionKey,
        prefix: KeyPrefix,
        runs: &RunDirectory,
    ) -> Result<(), ReadError> {
        self.prepare(keys);
        let count = view.part_ranges.as_ref().map_or(1, |r| r.len());
        self.route_keys(keys, partition, count);
        if view.pictures.is_some() {
            return self.cut(
                keys,
                prefix,
                |p| view.tables_for(p),
                view.picture(prefix),
                None,
            );
        }
        let filter = !self.partitions.is_empty();
        let touched = std::mem::take(&mut self.touched);
        for &p in &touched {
            for table in view.tables_for(p) {
                self.table_filtered(keys, filter.then_some(p), |key, found| {
                    table.read(prefix.key(key), found)
                });
            }
        }
        self.touched = touched;
        self.runs(keys, runs)
    }

    /// Resolves the keys the tables left that the record cache holds for
    /// the directory with `generation`.
    fn cached<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        prefix: &KeyPrefix,
        generation: u64,
        records: &RecordCache,
    ) {
        for (key, hit) in keys.iter().zip(&mut self.hits) {
            if hit.memory {
                continue;
            }
            let start = self.values.len();
            self.values.extend_from_slice(prefix.as_bytes());
            self.values.extend_from_slice(key.as_ref());
            match records.get(&mut self.values, start, generation) {
                Some(present) => {
                    hit.memory = true;
                    hit.value = present.then_some(start..self.values.len());
                    self.unresolved -= 1;
                }
                None => self.values.truncate(start),
            }
        }
    }

    /// Records in the record cache what the runs gave each key that neither
    /// the tables nor the cache resolved.
    fn record<K: AsRef<[u8]>>(
        &mut self,
        keys: &[K],
        prefix: &KeyPrefix,
        generation: u64,
        records: &RecordCache,
    ) {
        let Self { hits, values, .. } = self;
        for (key, hit) in keys.iter().zip(hits.iter()) {
            if hit.memory {
                continue;
            }
            let start = values.len();
            values.extend_from_slice(prefix.as_bytes());
            values.extend_from_slice(key.as_ref());
            let value = hit.value.clone().map(|range| &values[range]);
            records.insert(&values[start..], generation, value);
            values.truncate(start);
        }
    }

    /// Releases buffers whose capacity exceeds `bytes`.
    pub(super) fn trim(&mut self, bytes: usize) {
        if self.values.capacity() > bytes {
            self.values = Vec::new();
        }
        if self.hits.capacity() * size_of::<Hit>() > bytes {
            self.hits = Vec::new();
        }
        for buf in [
            &mut self.order,
            &mut self.probes,
            &mut self.partitions,
            &mut self.touched,
        ] {
            if buf.capacity() * size_of::<usize>() > bytes {
                *buf = Vec::new();
            }
        }
        self.read.trim(bytes);
        if self.key.capacity() > bytes {
            self.key = Vec::new();
        }
        if self
            .waiting
            .as_ref()
            .is_some_and(|w| w.retained_bytes() > bytes)
        {
            self.waiting = None;
        }
    }
}

impl Core {
    /// Looks up `keys` in keyspace `keyspace` from one state, leaving the
    /// values in `multi`. The caller resolves and routes keys before admission.
    pub(super) fn multi_get(
        &self,
        keyspace: u32,
        live: &std::sync::atomic::AtomicBool,
        keys: &[&[u8]],
        cache_slot: &mut Option<Arc<ReaderCache>>,
        multi: &mut Workspace,
    ) -> Result<()> {
        multi.prepare(keys);
        if keys.is_empty() {
            if !live.load(std::sync::atomic::Ordering::Acquire) {
                return Err(UpdateError::KeyspaceDropped.into());
            }
            return Ok(());
        }
        if cache_slot.is_none() {
            self.reader_cache(cache_slot);
        }
        let cache = cache_slot.as_ref().unwrap();
        if let Some(pool) = &self.waves {
            let first = multi.touched[0];
            let slots = first..multi.touched.last().unwrap() + 1;
            let pins = pins::Pins::take(self, pool, cache, keyspace, slots);
            if !live.load(Ordering::Acquire) {
                return Err(UpdateError::KeyspaceDropped.into());
            }
            let result = multi.cut(
                keys,
                KeyPrefix::new(keyspace),
                |p| pins.tables(Some(p)),
                pins.picture(keyspace),
                self.records.as_ref(),
            );
            pins.put(self, cache);
            return Ok(result?);
        }
        let taken;
        {
            let prefix = KeyPrefix::new(keyspace);
            let filter = !multi.partitions.is_empty();
            let touched = std::mem::take(&mut multi.touched);
            let mut inline: [Option<PartReadGuard<'_>>; 32] = [const { None }; 32];
            let mut overflow = Vec::new();
            if touched.len() <= inline.len() {
                for (slot, &p) in inline.iter_mut().zip(&touched) {
                    *slot = Some(self.read_partition_at(p));
                }
            } else {
                overflow = self.read_partitions(&touched);
            }
            let alive = live.load(std::sync::atomic::Ordering::Acquire);
            if !alive {
                multi.touched = touched;
                return Err(UpdateError::KeyspaceDropped.into());
            }
            for (idx, &p) in touched.iter().enumerate() {
                let part = inline
                    .get(idx)
                    .and_then(Option::as_ref)
                    .unwrap_or_else(|| &overflow[idx]);
                let by = filter.then_some(p);
                multi.table_filtered(keys, by, |key, found| {
                    part.active.read(prefix.key(key), found)
                });
            }
            if multi.unresolved > 0 && self.cohorts.has_frozen() {
                for cohort in self.cohorts.visible().iter().rev() {
                    for &p in &touched {
                        if let Some(table) = cohort.table(p) {
                            let by = filter.then_some(p);
                            multi.table_filtered(keys, by, |key, found| {
                                table.get_in(prefix.key(key)).map(found)
                            });
                        }
                    }
                }
            }
            multi.touched = touched;
            if multi.unresolved == 0 {
                return Ok(());
            }
            taken = self.take_directories(cache);
        }
        let Some(directory) = keyspaces::directory_of(taken.directories(), keyspace) else {
            return Err(UpdateError::KeyspaceDropped.into());
        };
        let (prefix, generation) = (KeyPrefix::new(keyspace), directory.generation());
        if let Some(records) = &self.records {
            multi.cached(keys, &prefix, generation, records);
        }
        multi.runs(keys, directory)?;
        if let Some(records) = &self.records {
            multi.record(keys, &prefix, generation, records);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run::RunBuilder;

    fn run(records: &[(&[u8], u64, Value<'_>)]) -> SharedRun {
        let mut builder = RunBuilder::default();
        for &(key, seq, value) in records {
            builder.add(key, seq, value).unwrap();
        }
        published(vec![builder.finish()]).next().unwrap()
    }

    #[test]
    fn conflicts_and_corruption_match_point_lookups() {
        let a = run(&[(b"a", 10, Value::Bytes(b"one"))]);
        let b = run(&[(b"a", 10, Value::Bytes(b"two"))]);
        let c = run(&[(b"a", 11, Value::Tombstone)]);
        let damaged_source = run(&[(b"z", 1, Value::Bytes(b"old"))]);
        let damaged = Arc::new(Published {
            id: crate::engine::checkpoint::new_run_id(),
            checkpoint_crc: std::sync::OnceLock::new(),
            run: damaged_source.run.damaged_at(16),
            largest_block: 0,
        });
        for runs in [
            vec![a.clone(), b.clone()],
            vec![a.clone(), b, c],
            vec![a, damaged],
        ] {
            let directory = RunDirectory::build(&runs);
            for key in [b"a", b"z", b"missing".as_slice()] {
                let mut logical = LogicalWorkspace::default();
                let expected = latest_from(directory.lookup(), key, &mut logical, None)
                    .map(|value| value.map(|v| v.value.to_vec()));
                let mut workspace = Workspace::default();
                workspace.prepare(&[key]);
                let result = workspace.runs(&[key], &directory);
                let actual = result.map(|()| workspace.found().next().unwrap().map(<[u8]>::to_vec));
                assert_eq!(actual, expected);
            }
        }
    }
    #[test]
    fn adjacent_keys_and_duplicates_decode_each_group_block_once() {
        let mut runs = Vec::new();
        let keys: Vec<_> = (0..120u64).map(u64::to_be_bytes).collect();
        for part in keys.chunks(40) {
            let mut builder = RunBuilder::with_raw_block_target(Codec::Zstd, 180);
            for (index, key) in part.iter().enumerate() {
                builder
                    .add(
                        key,
                        index as u64 + 1,
                        Value::Bytes(b"a moderately sized value"),
                    )
                    .unwrap();
            }
            runs.extend(published(vec![builder.finish()]));
        }
        let blocks: usize = runs.iter().map(|run| run.run.block_count()).sum();
        let directory = RunDirectory::build(&runs);
        assert_eq!(directory.group_count(), 1);
        let probes: Vec<_> = keys.iter().rev().chain(keys.iter()).collect();
        let mut workspace = Workspace::default();
        workspace.prepare(&probes);
        workspace.runs(&probes, &directory).unwrap();
        assert_eq!(workspace.blocks_loaded(), blocks as u64);
        for value in workspace.found() {
            assert_eq!(value, Some(&b"a moderately sized value"[..]));
        }
    }

    #[test]
    fn sparse_multi_get_prunes_disjoint_runs_and_older_groups() {
        let mut group0 = Vec::new();
        for i in 0..128u32 {
            let key = (i * 2).to_be_bytes();
            let val = format!("v{i:03}");
            group0.push(run(&[(&key, 10, Value::Bytes(val.as_bytes()))]));
        }
        // An older overlapping damaged run for keys already decided by group 0.
        let older_source = run(&[(&0u32.to_be_bytes(), 5, Value::Bytes(b"old"))]);
        let older_damaged = Arc::new(Published {
            id: crate::engine::checkpoint::new_run_id(),
            checkpoint_crc: std::sync::OnceLock::new(),
            run: older_source.run.damaged_at(16),
            largest_block: 0,
        });
        let mut all = group0;
        all.push(older_damaged);
        let directory = RunDirectory::build(&all);
        assert_eq!(directory.group_count(), 2);

        // Sparse probes: hits in group 0 (which prune the older damaged group)
        // plus misses between runs, unsorted and with duplicates.
        let probes = [
            250u32.to_be_bytes(),
            0u32.to_be_bytes(),
            129u32.to_be_bytes(), // miss between runs
            0u32.to_be_bytes(),   // duplicate
            256u32.to_be_bytes(), // above all runs
        ];
        let mut workspace = Workspace::default();
        workspace.prepare(&probes);
        workspace.runs(&probes, &directory).unwrap();
        let found: Vec<Option<Vec<u8>>> =
            workspace.found().map(|v| v.map(<[u8]>::to_vec)).collect();
        assert_eq!(
            found,
            vec![
                Some(b"v125".to_vec()),
                Some(b"v000".to_vec()),
                None,
                Some(b"v000".to_vec()),
                None,
            ]
        );
        // Only the two touched runs (0 and 125) decoded one block each.
        assert_eq!(workspace.blocks_loaded(), 2);

        // When every key is decided in memory, runs are never touched at all.
        let mut workspace = Workspace::default();
        workspace.prepare(&[0u32.to_be_bytes()]);
        workspace.table(&[0u32.to_be_bytes()], |_| {
            Some(Version {
                seq: 20,
                value: Value::Bytes(b"mem"),
            })
        });
        workspace.runs(&[0u32.to_be_bytes()], &directory).unwrap();
        assert_eq!(workspace.blocks_loaded(), 0);
        assert_eq!(workspace.found().next(), Some(Some(&b"mem"[..])));
    }
}
