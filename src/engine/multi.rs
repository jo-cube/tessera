//! Batched lookups: one index sort, table passes, then one ordered pass per
//! run group. Values and metadata use reusable arenas; no per-key allocation.
use super::*;
use crate::run::{ReadWorkspace, waiting};
use records::RecordCache;
use std::ops::Range;

/// The first answer wins, even when the value is a tombstone. Only a
/// catalog answer or a miss belongs in the record cache.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Source {
    #[default]
    Pending,
    Duplicate(usize),
    TableOrCache,
    Catalog,
}

#[derive(Debug, Default, Clone)]
struct Hit {
    source: Source,
    value: Option<Range<usize>>,
    hash: Option<u64>,
}

#[derive(Default)]
pub(super) struct Workspace {
    order: Vec<usize>,
    probes: Vec<usize>,
    partitions: Vec<usize>,
    hits: Vec<Hit>,
    values: Vec<u8>,
    unresolved: usize,
    read: ReadWorkspace,
    pub(super) waiting: Option<Box<waiting::Values>>,
    key: Vec<u8>,
}

impl Workspace {
    pub(super) fn retained_bytes(&self) -> usize {
        (self.order.capacity() + self.probes.capacity() + self.partitions.capacity())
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

    /// Sort indices once and route keys in caller order. The cut needs
    /// only the span of partition numbers, not a sorted set.
    pub(super) fn prepare(
        &mut self,
        keys: &[&[u8]],
        rule: PartitionKey,
        count: usize,
    ) -> Range<usize> {
        self.prepare_empty(keys.len());
        self.order.extend(0..keys.len());
        if !keys.is_sorted() {
            self.order.sort_unstable_by_key(|&i| keys[i]);
        }
        self.partitions.clear();
        if count == 1 || keys.is_empty() {
            return 0..1;
        }
        self.partitions.reserve(keys.len());
        let (mut first, mut last) = (count, 0);
        for key in keys {
            let p = rule.partition_of(key, count);
            self.partitions.push(p);
            first = first.min(p);
            last = last.max(p);
        }
        first..last + 1
    }
}

impl Hit {
    fn set(&mut self, value: Value<'_>, source: Source, values: &mut Vec<u8>) {
        self.source = source;
        self.value = match value {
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
    pub(super) fn cut<'a>(
        &mut self,
        keys: &[&[u8]],
        prefix: KeyPrefix,
        tables: impl Fn(usize) -> &'a [TableView],
        picture: Option<&catalog::Picture>,
        records: Option<&RecordCache>,
    ) -> Result<(), CorruptRun> {
        let mut previous: Option<usize> = None;
        self.order.retain(|&i| {
            if let Some(j) = previous
                && keys[i] == keys[j]
            {
                self.hits[i].source = Source::Duplicate(j);
                self.unresolved -= 1;
                return false;
            }
            previous = Some(i);
            true
        });
        for &i in &self.order {
            let key = keys[i];
            let p = self.partitions.get(i).copied().unwrap_or(0);
            let hit = &mut self.hits[i];
            if tables::lookup(tables(p), prefix.key(key), |v| {
                hit.set(v.value, Source::TableOrCache, &mut self.values)
            })
            .is_some()
            {
                self.unresolved -= 1;
            }
        }
        if self.unresolved > 0
            && let Some(picture) = picture
        {
            if let Some(records) = records {
                self.cached(keys, &prefix, picture.generation, records);
            }
            if self.unresolved > 0 {
                self.picture(keys, picture)?;
                if let Some(records) = records {
                    self.record(keys, &prefix, picture.generation, records);
                }
            }
        }
        if self.order.len() != keys.len() {
            for i in 0..keys.len() {
                if let Source::Duplicate(owner) = self.hits[i].source {
                    self.hits[i].value = self.hits[owner].value.clone();
                }
            }
        }
        Ok(())
    }

    /// Visit files in key order within each row, newest row first. A deletion
    /// decides a key just like a value. Page addresses last only for this cut.
    fn picture(&mut self, keys: &[&[u8]], picture: &catalog::Picture) -> Result<(), CorruptRun> {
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
                if self.hits[i].source != Source::Pending {
                    next += 1;
                    continue;
                }
                let Some(held) = row.at_or_after(keys[i]) else {
                    break;
                };
                let (first, last) = held.bounds();
                let data = &held.data;
                self.probes.clear();
                while next < self.order.len() {
                    let index = self.order[next];
                    let key = keys[index];
                    if key > last {
                        break;
                    }
                    next += 1;
                    let hit = &mut self.hits[index];
                    if key < first || hit.source != Source::Pending {
                        continue;
                    }
                    match data {
                        Data::Packed(run) => {
                            if run.filter_matches(&mut hit.hash, key) != Some(false) {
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
                                    hit.set(value, Source::Catalog, &mut self.values);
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
                                self.hits[i].set(version.value, Source::Catalog, &mut self.values);
                                self.unresolved -= 1;
                            }
                        })?;
                }
            }
        }
        Ok(())
    }

    pub(super) fn lookup_latest(
        &mut self,
        keys: &[&[u8]],
        shared: &handle::Shared,
        space: &Keyspace,
        slot: &mut Option<Arc<ReaderCache>>,
    ) -> Result<()> {
        // Nothing to pin or register. The caller already checked closed.
        if keys.is_empty() {
            if !space.live().load(Ordering::Acquire) {
                return Err(Error::keyspace_dropped(space.name()));
            }
            self.prepare_empty(0);
            return Ok(());
        }
        let core = &shared.core;
        let slots = self.prepare(keys, core.partition_key, core.partitions.len());
        let cache = core.reader_cache(slot);
        let (_open, pins) = cache.pin(shared, space, slots, None)?;
        let result = self.cut(
            keys,
            KeyPrefix::new(space.id()),
            |p| pins.tables(Some(p)),
            pins.picture(space.id()),
            core.records.as_ref(),
        );
        pins.put(core, cache);
        Ok(result?)
    }

    pub(super) fn lookup_view(
        &mut self,
        keys: &[&[u8]],
        view: &View,
        partition: PartitionKey,
        id: u32,
    ) -> Result<(), CorruptRun> {
        self.prepare(keys, partition, view.part_ranges.len());
        self.cut(
            keys,
            KeyPrefix::new(id),
            |p| view.tables_for(p),
            view.picture(id),
            None,
        )
    }

    /// Resolves the keys the tables left that the record cache holds for
    /// the directory with `generation`.
    fn cached(
        &mut self,
        keys: &[&[u8]],
        prefix: &KeyPrefix,
        generation: u64,
        records: &RecordCache,
    ) {
        for (key, hit) in keys.iter().zip(&mut self.hits) {
            if hit.source != Source::Pending {
                continue;
            }
            let start = self.values.len();
            self.values.extend_from_slice(prefix.as_bytes());
            self.values.extend_from_slice(key);
            match records.get(&mut self.values, start, generation) {
                Some(present) => {
                    hit.source = Source::TableOrCache;
                    hit.value = present.then_some(start..self.values.len());
                    self.unresolved -= 1;
                }
                None => self.values.truncate(start),
            }
        }
    }

    /// Records in the record cache what the runs gave each key that neither
    /// the tables nor the cache resolved.
    fn record(
        &mut self,
        keys: &[&[u8]],
        prefix: &KeyPrefix,
        generation: u64,
        records: &RecordCache,
    ) {
        let Self { hits, values, .. } = self;
        for (key, hit) in keys.iter().zip(hits.iter()) {
            if !matches!(hit.source, Source::Pending | Source::Catalog) {
                continue;
            }
            let start = values.len();
            values.extend_from_slice(prefix.as_bytes());
            values.extend_from_slice(key);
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
        for buf in [&mut self.order, &mut self.probes, &mut self.partitions] {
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
