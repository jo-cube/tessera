//! Key files hold the exact encoded stream, restart index, filters and
//! source offsets. Source bytes have independent identities: a key merge
//! that keeps a page in place need not checkpoint its bytes again.
use super::*;
use crate::chunk::Chunk;
use crate::persist::{Decoder as Input, Encoder as Output};
use crate::run::{PersistedFilters, filter::PrefixChanges};
use std::sync::OnceLock;
use values::{Backing, Pages};

#[derive(Default)]
pub(crate) struct Disk {
    id: OnceLock<u128>,
    pub stamp: OnceLock<(u64, u32)>,
}

impl Disk {
    fn restored(id: u128, len: usize, sum: u32) -> Self {
        Self {
            id: id.into(),
            stamp: (len as u64, sum).into(),
        }
    }
    pub fn id(&self) -> u128 {
        *self.id.get().unwrap()
    }
}

pub(crate) enum Object {
    Pages(Arc<Backing>),
    Keys(Stream),
}

impl Object {
    pub fn disk(&self) -> &Disk {
        match self {
            Self::Pages(b) => &b.disk,
            Self::Keys(k) => &k.disk,
        }
    }
    pub fn records(&self) -> usize {
        match self {
            Self::Pages(_) => 0,
            Self::Keys(k) => k.n,
        }
    }
    /// A small header followed by the immutable payload.
    pub fn parts(&self) -> (Vec<u8>, &[u8]) {
        let mut out = Output::default();
        let k = match self {
            Self::Pages(b) => {
                out.word(u64::from(b.pooled));
                return (
                    out.0,
                    &b.data.bytes()[..b.charge.bytes() - size_of::<Backing>()],
                );
            }
            Self::Keys(k) => k,
        };
        out.word(k.weight);
        out.bytes(&k.last);
        out.bytes(&k.heads);
        for r in &k.index {
            out.word(u64::from(r.start) | (u64::from(r.crc) << 32));
            out.word(u64::from(r.head.start) | (u64::from(r.head.end) << 32));
            out.word(r.before);
        }
        out.word(k.prefix.as_ref().map_or(0, |p| p.tag()));
        out.count(k.filter.as_ref().map_or(0, |f| f.bytes()));
        if let Some(f) = &k.filter {
            for w in f.encoded() {
                out.0.extend_from_slice(&w);
            }
        }
        out.count(k.prefix.as_ref().map_or(0, |p| p.encoded_bytes()));
        if let Some(p) = &k.prefix {
            for w in p.encoded() {
                out.0.extend_from_slice(&w);
            }
        }
        out.count(k.sources.len());
        for s in &k.sources {
            out.id(s.backing.disk.id());
            out.id(*s.pages.disk.get().unwrap());
            out.count(s.start);
            out.count(s.skipped);
            out.word(s.dictionary().map_or(0, |d| d.id));
            out.count(s.pages.ends.len());
            for end in &s.pages.ends {
                out.0.extend_from_slice(&end.to_le_bytes());
            }
        }
        (out.0, &k.data)
    }
}

impl Keys {
    pub(crate) fn file_id(&self) -> u128 {
        self.disk.id()
    }

    pub(crate) fn check_bounds(&self, first: &[u8], last: &[u8], end: usize) -> bool {
        let at = |key: &[u8]| {
            Cursor::seek(self, key)
                .ok()
                .flatten()
                .filter(|c| c.key.as_slice() == key)
                .map(|c| c.row)
        };
        at(first).is_some_and(|i| i <= end) && at(last) == Some(end)
    }

    pub(crate) fn objects(
        self: &Arc<Self>,
        objects: &mut std::collections::BTreeMap<u128, Object>,
        new_id: fn() -> u128,
    ) -> u128 {
        let id = *self.disk.id.get_or_init(new_id);
        if !objects.contains_key(&id) {
            for s in &self.sources {
                s.pages.disk.get_or_init(new_id);
                let backing = *s.backing.disk.id.get_or_init(new_id);
                objects
                    .entry(backing)
                    .or_insert_with(|| Object::Pages(s.backing.clone()));
            }
            objects.insert(id, Object::Keys(self.clone()));
        }
        id
    }
}

#[derive(Default)]
pub(crate) struct Files {
    pages: HashMap<u128, Arc<Pages>>,
    data: HashMap<u128, Arc<Backing>>,
    pub keys: HashMap<u128, Stream>,
}

impl Files {
    pub fn restore(
        &mut self,
        pool: &ChunkPool,
        dictionaries: &HashMap<u64, Arc<SharedDictionary>>,
        id: u128,
        records: usize,
        sum: u32,
        bytes: Vec<u8>,
    ) -> Option<()> {
        let disk = Disk::restored(id, bytes.len(), sum);
        let mut input = Input(&bytes);
        if records == 0 {
            let pooled = match input.word()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let len = input.0.len();
            self.data.insert(
                id,
                Arc::new(Backing {
                    disk,
                    pooled,
                    data: Chunk::exact(input.0),
                    charge: pool
                        .ledger()
                        .charge(Account::Runs, len + size_of::<Backing>()),
                }),
            );
            return Some(());
        }
        if records > bytes.len() / 4 {
            return None;
        }
        let weight = input.word()?;
        let last = input.key()?.into_boxed_slice();
        let heads: Box<[u8]> = input.bytes()?.into();
        let mut index = Vec::new();
        let mut head_end = 0;
        for group in 0..records.div_ceil(keys::INTERVAL) {
            let pair = input.word()?;
            let head = input.word()?;
            let head = head as u32..(head >> 32) as u32;
            if group == 0 && pair as u32 != 0
                || head.start != head_end
                || head.start > head.end
                || head.end as usize > heads.len()
            {
                return None;
            }
            head_end = head.end;
            index.push(keys::Restart {
                start: pair as u32,
                crc: (pair >> 32) as u32,
                head,
                before: input.word()?,
            });
        }
        if head_end as usize != heads.len() {
            return None;
        }
        let filters = PersistedFilters {
            tag: input.word()?,
            keys: input.bytes()?,
            prefix: input.bytes()?,
        };
        let (filter, prefix, _) = filters.decode(0).ok()?;
        let mut sources = Vec::new();
        let count = input.count()?;
        if count > 1 << 16 {
            return None;
        }
        for _ in 0..count {
            let backing = self.data.get(&input.id()?)?.clone();
            let pages_id = input.id()?;
            let start = input.number()?;
            let skipped = input.number()?;
            let dictionary = match input.word()? {
                0 => None,
                n => Some(dictionaries.get(&n)?.clone()),
            };
            let n = input.count()?;
            if !(1..=1024).contains(&n) {
                return None;
            }
            let ends: Box<[u32]> = input
                .0
                .split_off(..4 * n)?
                .as_chunks::<4>()
                .0
                .iter()
                .map(|w| u32::from_le_bytes(*w))
                .collect();
            // Only a pooled copy may omit pages at either end. Pooling
            // reads an original backing directly at its directory offsets.
            let len = backing.data.bytes().len();
            let last = *ends.last()? as usize;
            if ends[0] == 0
                || !ends.windows(2).all(|w| w[0] < w[1])
                || start >= len
                || skipped >= last
                || skipped != 0 && ends.binary_search(&(skipped as u32)).is_err()
                || !backing.pooled && (start != 0 || skipped != 0 || last != len)
            {
                return None;
            }
            let pages = match self.pages.entry(pages_id) {
                Occupied(p) => {
                    if p.get().ends != ends
                        || p.get().dictionary.as_ref().map(|d| d.id)
                            != dictionary.as_ref().map(|d| d.id)
                    {
                        return None;
                    }
                    p.get().clone()
                }
                Vacant(p) => p
                    .insert(Arc::new(Pages {
                        disk: pages_id.into(),
                        ends,
                        dictionary,
                        charge: pool
                            .ledger()
                            .charge(Account::Runs, size_of::<Pages>() + n * 4),
                    }))
                    .clone(),
            };
            sources.push(Source {
                pages,
                backing,
                start,
                skipped,
            });
        }
        let size = size_of::<Keys>()
            + input.0.len()
            + heads.len()
            + last.len()
            + index.len() * size_of::<keys::Restart>()
            + sources.capacity() * size_of::<Source>()
            + filter.as_ref().map_or(0, |f| f.bytes())
            + prefix
                .as_ref()
                .map_or(0, |p| size_of_val(p) + p.filter().bytes());
        let stream = Arc::new(Keys {
            disk,
            n: records,
            weight,
            #[cfg(test)]
            sequences: vec![0; records],
            #[cfg(test)]
            history: false,
            data: input.0.into(),
            index: index.into(),
            heads,
            last,
            filter,
            prefix: prefix.map(Box::new),
            sources,
            charge: pool.ledger().charge(Account::Runs, size),
        });
        self.keys.insert(id, stream);
        Some(())
    }
}

pub(crate) enum ValidationError {
    Data,
    Memory,
}

pub(crate) fn validate(stream: &Stream, available: Option<usize>) -> Result<(), ValidationError> {
    use ValidationError::{Data, Memory};
    let rule = stream
        .prefix
        .as_ref()
        .and_then(|p| crate::PrefixFilter::from_tag(p.tag()));
    let mut pos = Position::seek(stream, b"").map_err(|_| Data)?.ok_or(Data)?;
    let mut values = if available.is_some() {
        Values::default()
    } else {
        Values::scan()
    };
    let mut previous = Vec::new();
    let mut weight = 0;
    let mut changes = rule.and_then(PrefixChanges::for_validation);
    for row in 0..stream.n {
        let key = pos.head().0;
        if row.is_multiple_of(keys::INTERVAL) && stream.fence(row / keys::INTERVAL) != (key, weight)
        {
            return Err(Data);
        }
        if row > 0 && previous.as_slice() >= key
            || stream.filter_matches(&mut None, key) == Some(false)
        {
            return Err(Data);
        }
        if let (Some(changes), Some(filter)) = (&mut changes, &stream.prefix) {
            let mut missing = false;
            changes.for_each_new(key, |entry| {
                if filter.levels() == 0 || filter.levels() & (1 << entry.level()) != 0 {
                    missing |= !filter.filter().may_contain(entry.hash());
                }
            });
            if missing {
                return Err(Data);
            }
        }
        previous.clear();
        previous.extend_from_slice(key);
        weight += pos.weight();
        if let Some(available) = available {
            // Small values share a page. Oversized values own theirs.
            let needed = pos.1.meta.bytes().max(values::TARGET) + 3 * key.len();
            if needed > available {
                return Err(Memory);
            }
        }
        values.load(&pos).map_err(|_| Data)?;
        if pos.advance().map_err(|_| Data)? != (row + 1 < stream.n) {
            return Err(Data);
        }
    }
    (weight == stream.weight && previous.as_slice() == stream.last.as_ref())
        .then_some(())
        .ok_or(Data)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(pool: &ChunkPool, value: &[u8]) -> Source {
        let stream = values::Flush::new(Codec::None, None)
            .flush(
                pool,
                std::iter::once(Record {
                    key: b"a",
                    seq: 0,
                    value: Value::Bytes(value),
                }),
            )
            .unwrap();
        let source = stream.sources[0].clone();
        source.backing.disk.id.set(1).unwrap();
        source.pages.disk.set(2).unwrap();
        source
    }

    fn restore(pool: &ChunkPool, stream: Stream, padding: usize) -> Option<Stream> {
        let mut files = Files::default();
        let mut data = vec![0; 8 + padding];
        data.extend_from_slice(stream.sources[0].backing.data.bytes());
        files.restore(pool, &HashMap::new(), 1, 0, 0, data)?;
        let object = Object::Keys(stream);
        let (mut bytes, keys) = object.parts();
        bytes.extend_from_slice(keys);
        files.restore(pool, &HashMap::new(), 3, object.records(), 0, bytes)?;
        let stream = files.keys.remove(&3)?;
        validate(&stream, None).ok()?;
        Some(stream)
    }

    fn stream(pool: &ChunkPool, source: Source, len: usize, keys: &[&[u8]]) -> Stream {
        let mut encoder = Encoder::new(keys.len(), crate::PrefixFilter::None);
        let slot = Meta {
            len: len as u32,
            ..Meta::default()
        };
        for key in keys {
            encoder.push(key, slot).unwrap();
        }
        encoder.finish(pool, vec![source])
    }

    #[test]
    fn a_loose_page_must_begin_where_pooling_will_copy_it() {
        let pool = ChunkPool::new(0);
        for padding in [0, 1] {
            let mut source = page(&pool, b"value");
            source.start = padding;
            let keys = stream(&pool, source, 5, &[b"a"]);
            assert_eq!(restore(&pool, keys, padding).is_some(), padding == 0);
        }
    }

    #[test]
    fn the_first_restart_cannot_skip_bytes() {
        let pool = ChunkPool::new(0);
        let mut stream = stream(&pool, page(&pool, b"value"), 5, &[b"a"]);
        let keys = Arc::get_mut(&mut stream).unwrap();
        keys.index[0].start = 1;
        keys.data = [b"x".as_slice(), &keys.data].concat().into();
        assert!(restore(&pool, stream, 0).is_none());
    }
}
