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
}

impl Hit {
    fn set(&mut self, version: Version<'_>, input: usize, values: &mut Vec<u8>) {
        self.seq = Some(version.seq);
        self.input = input;
        self.value = match version.value {
            Value::Tombstone => None,
            Value::Bytes(bytes) => {
                let start = values.len();
                values.extend_from_slice(bytes);
                Some(start..values.len())
            }
        };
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
    ) -> Result<(), ReadError> {
        self.prepare(keys);
        let count = view.part_ranges.len();
        self.route_keys(keys, partition, count);
        self.cut(
            keys,
            prefix,
            |p| view.tables_for(p),
            view.picture(prefix),
            None,
        )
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
        let cache = self.reader_cache(cache_slot);
        let pool = &self.waves;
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
        Ok(result?)
    }
}
