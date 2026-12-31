//! Key files hold the exact encoded stream, restart index, filters and
//! source offsets. Source bytes have independent identities: a key merge
//! that keeps a page in place need not checkpoint its bytes again.
use super::*;
use crate::chunk::Chunk;
use crate::persist::{Decoder as Input, Encoder as Output};
use crate::run::PersistedFilters;
use std::sync::OnceLock;
use values::{Backing, Pages};

#[derive(Default)]
pub(crate) struct Disk {
    id: OnceLock<u128>,
    pub stamp: OnceLock<(u64, u64)>,
}

impl Disk {
    fn restored(id: u128, len: usize, sum: u64) -> Self {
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
    /// The immutable payload and its directory. Page data comes first on disk.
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
        sum: u64,
        mut bytes: Vec<u8>,
    ) -> Option<()> {
        let disk = Disk::restored(id, bytes.len(), sum);
        if records == 0 {
            let (data, flag) = bytes.split_last_chunk()?;
            let pooled = match u64::from_le_bytes(*flag) {
                0 => false,
                1 => true,
                _ => return None,
            };
            let len = data.len();
            bytes.truncate(len);
            self.data.insert(
                id,
                Arc::new(Backing {
                    disk,
                    pooled,
                    data: Chunk::exact(bytes),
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
        let mut input = Input(&bytes);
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
        let (filter, prefix) = filters.decode(0).ok()?;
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) enum ValidationError {
        Data,
        Memory,
    }

    /// Bytes retained from an original page directory, up to the last
    /// referenced page. A pooled copy may cover only part of the directory.
    pub(crate) struct Extent<'a> {
        id: usize,
        skipped: usize,
        bytes: &'a [u8],
    }

    /// Scans and gathers cache a page by its directory and page number.
    /// Within each directory, compare every overlap to the farthest end so far.
    pub(crate) fn consistent(extents: &mut [Extent<'_>]) -> bool {
        extents.sort_unstable_by_key(|e| (e.id, e.skipped));
        let Some(mut previous) = extents.first() else {
            return true;
        };
        for next in &extents[1..] {
            if previous.id == next.id {
                let offset = next.skipped - previous.skipped;
                if let Some(tail) = previous.bytes.get(offset..) {
                    let n = tail.len().min(next.bytes.len());
                    if tail[..n] != next.bytes[..n] {
                        return false;
                    }
                    if n == next.bytes.len() {
                        continue;
                    }
                }
            }
            previous = next;
        }
        true
    }

    impl Files {
        /// Worker results and the combined list briefly coexist.
        pub(crate) fn validation_space(&self) -> (usize, usize) {
            let sources = self.keys.values().map(|k| k.sources.len()).sum::<usize>();
            let per_source = 2 * size_of::<Extent<'_>>() + size_of::<Option<Meta>>();
            (sources, sources * per_source)
        }
    }

    pub(crate) fn validate(
        stream: &Stream,
        available: Option<usize>,
    ) -> Result<Vec<Extent<'_>>, ValidationError> {
        use ValidationError::{Data, Memory};
        let mut pos = Position::seek(stream, b"").map_err(|_| Data)?.ok_or(Data)?;
        let mut values = if available.is_some() {
            Values::default()
        } else {
            Values::scan()
        };
        let mut last = vec![None::<Meta>; stream.sources.len()];
        let mut previous = Vec::new();
        let mut weight = 0;
        let mut prefixes = stream.prefix.as_ref().map(|filter| filter.check_prefixes());
        for row in 0..stream.n {
            let key = pos.head().0;
            if row.is_multiple_of(keys::INTERVAL)
                && stream.fence(row / keys::INTERVAL) != (key, weight)
            {
                return Err(Data);
            }
            if row > 0 && previous.as_slice() >= key
                || stream.filter_matches(&mut None, key) == Some(false)
                || prefixes.as_mut().is_some_and(|check| !check(key))
            {
                return Err(Data);
            }
            previous.clear();
            previous.extend_from_slice(key);
            weight += pos.weight();
            let m = pos.1.meta;
            if m.has_page() {
                let prior = last[m.source()].replace(m);
                if prior.is_some_and(|p| p.addr >= m.addr) {
                    return Err(Data);
                }
                if prior.is_none_or(|p| p.page() != m.page()) {
                    // A cached page can hide a second, invalid address. Check
                    // the physical frame before using the cache or allocating.
                    let source = &stream.sources[m.source()];
                    let (start, bytes) = source.encoded(m.page()).map_err(|_| Data)?;
                    let (header, stored) = bytes.split_first_chunk().ok_or(Data)?;
                    let frame =
                        crate::run::frame::Frame::parse(start, header, stored).map_err(|_| Data)?;
                    let len = frame.decoded_len;
                    if frame.layout.keys.is_some()
                        || len
                            > crate::block::MAX_VALUE_LEN + usize::from(m.words(stream).is_some())
                        || m.words(stream).is_none()
                            && (len < m.bytes()
                                || len > values::MAX_PAGE && (m.slot() != 0 || m.bytes() != len))
                    {
                        return Err(Data);
                    }
                    if let Some(available) = available {
                        if len + 3 * key.len() > available {
                            return Err(Memory);
                        }
                        values.0.reserve_page(len);
                    }
                }
            }
            let v = values
                .0
                .value(std::slice::from_ref(stream), 0, m)
                .map_err(|_| Data)?;
            if let Value::Bytes(bytes) = v
                && let Some(d) = m.words(stream)
                && d.words.as_ref().unwrap().validate(key, bytes) != Some(m.bytes())
            {
                return Err(Data);
            }
            if pos.advance().map_err(|_| Data)? != (row + 1 < stream.n) {
                return Err(Data);
            }
        }
        if weight != stream.weight || previous.as_slice() != stream.last.as_ref() {
            return Err(Data);
        }
        let mut extents = Vec::with_capacity(stream.sources.len());
        for (source, last) in stream.sources.iter().zip(last) {
            let end = source.pages.ends[last.ok_or(Data)?.page()] as usize;
            let bytes = source
                .backing
                .data
                .bytes()
                .get(source.start..)
                .and_then(|b| b.get(..end.checked_sub(source.skipped)?))
                .ok_or(Data)?;
            extents.push(Extent {
                id: source.id(),
                skipped: source.skipped,
                bytes,
            });
        }
        Ok(extents)
    }

    fn page(pool: &ChunkPool, value: &[u8]) -> Source {
        copy(pool, value, 1)
    }

    fn copy(pool: &ChunkPool, value: &[u8], id: u128) -> Source {
        let row = (&b"a"[..], Value::Bytes(value));
        let stream = values::Flush::new(Codec::None, None).file(pool, [row]);
        let source = stream.sources[0].clone();
        source.backing.disk.id.set(id).unwrap();
        source.pages.disk.set(2).unwrap();
        source
    }

    fn restore(pool: &ChunkPool, stream: Stream, padding: usize) -> Option<Stream> {
        let mut files = Files::default();
        for source in &stream.sources {
            let mut data = vec![0; padding];
            data.extend_from_slice(source.backing.data.bytes());
            data.extend_from_slice(&0u64.to_le_bytes());
            files.restore(pool, &HashMap::new(), source.backing.disk.id(), 0, 0, data)?;
        }
        let object = Object::Keys(stream);
        let (mut bytes, keys) = object.parts();
        bytes.extend_from_slice(keys);
        files.restore(pool, &HashMap::new(), 3, object.records(), 0, bytes)?;
        let stream = files.keys.remove(&3)?;
        consistent(&mut validate(&stream, None).ok()?).then_some(stream)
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
    fn empty_values_and_deletes_accept_both_address_widths() {
        let pool = ChunkPool::new(0);
        for len in [0, DELETE] {
            let mut keys = Encoder::new(1, crate::PrefixFilter::None);
            keys.push(
                b"k",
                Meta {
                    len,
                    ..Meta::default()
                },
            )
            .unwrap();
            let mut stream = keys.finish(&pool, vec![]);
            assert_eq!(stream.data.len(), 5);
            assert!(restore(&pool, stream.clone(), 0).is_some());

            // The wide form stores the same zero address in four bytes.
            let keys = Arc::get_mut(&mut stream).unwrap();
            let mut data = keys.data.to_vec();
            data[1] &= 0x7f;
            data.splice(2..2, [0, 0]);
            keys.index[0].crc = crc32fast::hash(&data);
            keys.data = data.into();
            assert!(restore(&pool, stream, 0).is_some());
        }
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

    #[test]
    fn shared_page_ids_cannot_disagree_on_the_bytes_in_a_scan() {
        let pool = ChunkPool::new(0);
        let mut keys = Encoder::new(2, crate::PrefixFilter::None);
        for (addr, key) in [(0, b"a"), (1 << 16, b"b")] {
            keys.push(key, Meta { addr, len: 5 }).unwrap();
        }
        let sources = vec![page(&pool, b"first"), copy(&pool, b"other", 4)];
        let stream = keys.finish(&pool, sources);
        assert!(restore(&pool, stream, 0).is_none());

        // The second and third copies overlap beyond the end of the first.
        let extent = |skipped, bytes: &'static [u8]| Extent {
            id: 1,
            skipped,
            bytes,
        };
        let mut copies = [extent(0, b"ab"), extent(1, b"bcd"), extent(3, b"de")];
        assert!(consistent(&mut copies));
        copies[2].bytes = b"xe";
        assert!(!consistent(&mut copies));
    }

    #[test]
    fn each_key_must_name_a_distinct_slot_that_exists() {
        let pool = ChunkPool::new(0);
        let stream = stream(&pool, page(&pool, b"value"), 5, &[b"a", b"b"]);
        assert!(restore(&pool, stream, 0).is_none());

        // The page holds one value, in slot 0.
        let mut keys = Encoder::new(1, crate::PrefixFilter::None);
        keys.push(b"a", Meta { addr: 1, len: 5 }).unwrap();
        let stream = keys.finish(&pool, vec![page(&pool, b"value")]);
        assert!(restore(&pool, stream, 0).is_none());
    }

    #[test]
    fn a_large_value_must_match_its_page_before_reserving_space() {
        let pool = ChunkPool::new(0);
        let large = values::MAX_PAGE + 1024;
        for (claimed, actual) in [(large, 5), (5, large), (large, large)] {
            let source = page(&pool, &vec![9; actual]);
            let stream = stream(&pool, source, claimed, &[b"a"]);
            let result = validate(&stream, Some(values::MAX_PAGE + 128));
            if claimed == actual {
                assert!(matches!(result, Err(ValidationError::Memory)));
            } else {
                assert!(matches!(result, Err(ValidationError::Data)));
            }
        }
    }
}
