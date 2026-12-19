//! Each source holds up to 2048 frames. The low sixteen address bits
//! select a frame and one of its 32 slots. Small flush slices start exact.
//! A key merge moves them into chunks once one of its files fills a chunk.
//! No shared append cursor or partly filled chunk per range.
use super::*;
use crate::block::{BlockBuilder, MAX_VALUE_LEN};
use crate::chunk::{CHUNK_BYTES, Chunk};
use crate::run::{
    codec::{Compressor, Decompressor},
    frame::{self, Frame},
};
use std::collections::HashMap;

const SLOTS: usize = 32;
const DIRECTORY: usize = (SLOTS + 1) * 2;
const TARGET: usize = 32 << 10;
const MAX_PAGES: usize = 1 << 11;
const SCAN_PAGES: usize = 64;
// One page per table in a full wave, plus room for flush slice boundaries.
const GATHER_PAGES: usize = (40 << 20) / TARGET;

struct Backing {
    data: Chunk,
    pooled: bool,
    charge: Charge,
}
struct Pages {
    ends: Box<[u32]>,
    dictionary: Option<Arc<SharedDictionary>>,
    charge: Charge,
}
/// Pages as their flush wrote them, or the part of them that one key run
/// refers to. Page numbers stay those of the flush.
#[derive(Clone)]
pub(super) struct Source {
    pages: Arc<Pages>,
    backing: Arc<Backing>,
    start: usize,
    /// Bytes of the pages before the first one that is kept.
    skipped: usize,
}
impl Source {
    #[cfg(test)]
    pub(super) fn damage(&mut self) {
        let b = Arc::get_mut(&mut self.backing).unwrap();
        b.data.bytes_mut()[self.start + frame::HEADER_LEN] ^= 1;
    }
    #[cfg(test)]
    /// What holds a page, its bytes, and those of the page.
    pub(super) fn allocation(
        &self,
        page: usize,
    ) -> (std::sync::Weak<dyn Send + Sync>, usize, usize) {
        (
            Arc::downgrade(&self.backing) as std::sync::Weak<dyn Send + Sync>,
            self.backing.charge.bytes() - size_of::<Backing>(),
            self.offset(page + 1) - self.offset(page),
        )
    }
    pub(super) fn backing_bytes(&self) -> usize {
        self.backing.data.bytes().len()
    }
    fn bytes(&self) -> usize {
        self.pages.ends.last().copied().unwrap_or(0) as usize
    }
    /// Where a page starts in what the flush wrote.
    fn offset(&self, page: usize) -> usize {
        page.checked_sub(1)
            .map_or(0, |last| self.pages.ends[last] as usize)
    }
    /// Names the pages, wherever their bytes are.
    pub(super) fn id(&self) -> usize {
        Arc::as_ptr(&self.pages) as usize
    }
    /// The same pages in the same place.
    pub(super) fn identity(&self) -> (usize, usize) {
        (self.id(), Arc::as_ptr(&self.backing) as usize)
    }

    fn encoded(&self, page: usize) -> Result<(usize, &[u8]), CorruptRun> {
        let invalid = || damaged(page);
        let pages = &self.pages;
        let end = *pages.ends.get(page).ok_or_else(invalid)? as usize;
        let start = if page == 0 {
            0
        } else {
            pages.ends[page - 1] as usize
        };
        let slice = start
            .checked_sub(self.skipped)
            .zip(end.checked_sub(self.skipped))
            .and_then(|(a, b)| self.backing.data.bytes().get(self.start..)?.get(a..b))
            .ok_or_else(invalid)?;
        Ok((start, slice))
    }

    fn frame(&self, page: usize) -> Result<Frame<'_>, CorruptRun> {
        let invalid = || damaged(page);
        let (start, slice) = self.encoded(page)?;
        let (header, stored) = slice.split_first_chunk().ok_or_else(invalid)?;
        let mut f = Frame::parse(start, header, stored)?;
        f.verify_checksum()?;
        if f.layout.keys.is_some() || f.decoded_len > MAX_VALUE_LEN + DIRECTORY {
            return Err(invalid());
        }
        f.dictionary = self.pages.dictionary.as_deref();
        Ok(f)
    }
}

/// Values loose in allocations of a flush slice each are gathered in chunks
/// once a file refers to enough of them to fill one. The file copies only the
/// pages it refers to, so a neighbour sharing a slice keeps no second copy,
/// and a chunk never spans more keys than the file it was filled for.
pub(super) fn pool_pages(pool: &ChunkPool, sources: &mut [Source], used: &[Range<usize>]) {
    const FULL: usize = CHUNK_BYTES * 7 / 8;
    let loose: Vec<_> = sources
        .iter()
        .zip(used)
        .enumerate()
        .filter(|(_, (s, _))| !s.backing.pooled && s.bytes() <= CHUNK_BYTES)
        .map(|(i, (s, pages))| (i, s.offset(pages.start)..s.offset(pages.end)))
        .collect();
    if loose.iter().map(|(_, bytes)| bytes.len()).sum::<usize>() < FULL {
        return;
    }
    let mut rest = loose.as_slice();
    while !rest.is_empty() {
        let mut used = 0;
        let n = rest
            .iter()
            .take_while(|(_, bytes)| {
                used += bytes.len();
                used <= CHUNK_BYTES
            })
            .count();
        let (group, next) = rest.split_at(n);
        rest = next;
        let used = group.iter().map(|(_, bytes)| bytes.len()).sum();
        if let [(i, bytes)] = group
            && used < FULL
            && bytes.len() == sources[*i].bytes()
        {
            continue;
        }
        let parts: Vec<_> = group
            .iter()
            .map(|(i, bytes)| &sources[*i].backing.data.bytes()[bytes.clone()])
            .collect();
        #[cfg(test)]
        worked(|w| w.page_bytes_copied += used);
        let data = if used >= FULL {
            let mut chunk = pool.take();
            let mut at = 0;
            for part in parts {
                chunk.bytes_mut()[at..at + part.len()].copy_from_slice(part);
                at += part.len();
            }
            chunk.set_used_in(pool, used);
            chunk
        } else {
            Chunk::exact_parts(&parts)
        };
        let backing = Arc::new(Backing {
            data,
            pooled: true,
            charge: pool
                .ledger()
                .charge(Account::Runs, used + size_of::<Backing>()),
        });
        let mut at = 0;
        for (i, bytes) in group {
            sources[*i] = Source {
                pages: sources[*i].pages.clone(),
                backing: backing.clone(),
                start: at,
                skipped: bytes.start,
            };
            at += bytes.len();
        }
    }
}

/// Reuse the compressor and scratch across partitions of one sorted table.
pub(crate) struct Flush<'d> {
    encoder: Compressor<'d>,
    raw: Vec<u8>,
    compressed: Vec<u8>,
}
impl<'d> Flush<'d> {
    pub(crate) fn new(
        encoding: impl Into<crate::run::Encoding>,
        dictionary: Option<&'d Arc<SharedDictionary>>,
    ) -> Self {
        let encoding = encoding.into();
        let mut encoder = Compressor::new(encoding);
        if encoding.codec == Codec::Zstd {
            encoder.dictionary = dictionary;
        }
        encoder.begin_waiting(TARGET);
        Self {
            encoder,
            raw: Vec::new(),
            compressed: Vec::new(),
        }
    }
    fn seal(&mut self, data: &mut Vec<u8>, ends: &mut Vec<u32>) -> Result<(), BuildError> {
        let raw = &self.raw;
        let layout = self.encoder.encode(raw, raw.len(), &mut self.compressed);
        let hdr = frame::header(self.encoder.codec(), layout, raw.len(), &self.compressed);
        data.extend_from_slice(&hdr);
        data.extend_from_slice(&self.compressed);
        ends.push(u32::try_from(data.len()).map_err(|_| BuildError::RunFull)?);
        self.raw.clear();
        Ok(())
    }
    fn source(&self, pool: &ChunkPool, data: &[u8], ends: Vec<u32>) -> Source {
        let ledger = pool.ledger();
        Source {
            pages: Arc::new(Pages {
                charge: ledger.charge(Account::Runs, size_of::<Pages>() + ends.len() * 4),
                ends: ends.into(),
                dictionary: self.encoder.dictionary.cloned(),
            }),
            start: 0,
            skipped: 0,
            backing: Arc::new(Backing {
                data: Chunk::exact(data),
                pooled: false,
                charge: ledger.charge(Account::Runs, size_of::<Backing>() + data.len()),
            }),
        }
    }
    /// Input order is key ascending. The table has already resolved ties.
    pub(crate) fn flush<'a>(
        &mut self,
        pool: &ChunkPool,
        rows: impl Iterator<Item = Record<'a>>,
    ) -> Result<Stream, Error> {
        self.raw.clear();
        let n = rows.size_hint().0.min(1 << 20);
        let mut keys = Encoder::new(n);
        let mut sources = Vec::new();
        let mut data = Vec::with_capacity(n * 32);
        let mut ends = Vec::with_capacity(n.div_ceil(SLOTS).min(MAX_PAGES));
        let mut slot = 0;
        let mut prev = None;
        for Record { key, seq, value } in rows {
            BlockBuilder::check_limits(key, value)?;
            if let Some((k, s)) = prev {
                match cmp_internal(k, s, key, seq) {
                    std::cmp::Ordering::Less => (),
                    std::cmp::Ordering::Equal => return Err(BuildError::DuplicateKey.into()),
                    std::cmp::Ordering::Greater => return Err(BuildError::OutOfOrder.into()),
                }
            }
            prev = Some((key, seq));
            let mut m = Meta {
                #[cfg(test)]
                seq,
                addr: 0,
                len: DELETE,
            };
            if let Value::Bytes(v) = value {
                m.len = v.len() as u32;
                if !v.is_empty() {
                    if slot == SLOTS || slot > 0 && self.raw.len() + v.len() > TARGET {
                        self.seal(&mut data, &mut ends)?;
                        slot = 0;
                    }
                    if ends.len() == MAX_PAGES || data.len() >= crate::run::MAX_TARGET_RUN_LEN {
                        sources.push(self.source(pool, &data, std::mem::take(&mut ends)));
                        data.clear();
                    }
                    if sources.len() >= 65536 {
                        return Err(BuildError::RunFull.into());
                    }
                    m.addr = ((sources.len() << 16) | (ends.len() << 5) | slot) as u32;
                    // A singleton larger than the page payload has no
                    // offset directory. Padding makes its raw length
                    // larger than every ordinary page.
                    if v.len() > TARGET - DIRECTORY {
                        self.raw.resize(DIRECTORY, 0);
                        self.raw.extend_from_slice(v);
                        self.seal(&mut data, &mut ends)?;
                    } else {
                        if slot == 0 {
                            self.raw.resize(DIRECTORY, 0);
                            self.raw[..2].copy_from_slice(&(DIRECTORY as u16).to_le_bytes());
                        }
                        self.raw.extend_from_slice(v);
                        slot += 1;
                        let end = self.raw.len() as u16;
                        self.raw[2 * slot..2 * slot + 2].copy_from_slice(&end.to_le_bytes());
                    }
                }
            }
            keys.push(key, m)?;
        }
        if slot > 0 {
            self.seal(&mut data, &mut ends)?;
        }
        if !ends.is_empty() {
            sources.push(self.source(pool, &data, ends));
        }
        Ok(keys.finish(pool, sources))
    }
}

struct DecodedPage {
    id: (usize, u32),
    raw: Vec<u8>,
}
#[derive(Default)]
struct Cache {
    pages: Vec<DecodedPage>,
    slots: HashMap<usize, usize>,
    next: usize,
    limit: usize,
}

#[derive(Default)]
pub(super) struct Decoder {
    decoder: Decompressor,
    raw: Vec<u8>,
    last: Option<(usize, u32)>,
    cache: Option<Cache>,
    pub(super) loads: usize,
}
impl Decoder {
    /// A scan retains at most 64 ordinary pages in addition to its scratch.
    /// Oversized values use only the scratch and never enter the cache.
    pub(super) fn scan() -> Self {
        Self {
            cache: Some(Cache {
                limit: SCAN_PAGES,
                ..Default::default()
            }),
            ..Self::default()
        }
    }
    /// A gather borrows all its sources until the output file is sealed.
    /// Reserve the workspace for ordinary pages before decoding any of them.
    pub(super) fn gather(pool: &ChunkPool, inputs: &[Stream]) -> (Self, Charge) {
        let limit = inputs
            .iter()
            .map(|r| r.sources.len())
            .sum::<usize>()
            .min(GATHER_PAGES);
        let charge = pool.ledger().charge(
            Account::BuildWorkspace,
            limit * (TARGET + size_of::<DecodedPage>()) + TARGET,
        );
        let cache = Cache {
            limit,
            ..Default::default()
        };
        (
            Self {
                cache: Some(cache),
                ..Self::default()
            },
            charge,
        )
    }
    #[cfg(test)]
    pub(super) fn cached_bytes(&self) -> usize {
        self.cache
            .as_ref()
            .map_or(0, |c| c.pages.iter().map(|p| p.raw.capacity()).sum())
    }
    /// Source addresses identify pages only within one pinned picture.
    /// Keep the page buffers, but forget every address before reuse.
    pub(super) fn begin_scan(&mut self) {
        self.reset();
        self.loads = 0;
        let cache = self.cache.get_or_insert_with(Cache::default);
        cache.limit = SCAN_PAGES;
        cache.slots.clear();
        cache.next = 0;
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.raw.capacity()
            + self.decoder.context_bytes()
            + self
                .cache
                .as_ref()
                .map_or(0, |c| c.pages.iter().map(|p| p.raw.capacity()).sum())
    }
    pub(super) fn reset(&mut self) {
        self.last = None;
    }
    pub(super) fn value(
        &mut self,
        runs: &[Stream],
        input: usize,
        m: Meta,
    ) -> Result<Value<'_>, CorruptRun> {
        if m.len == DELETE {
            return Ok(Value::Tombstone);
        }
        if m.len == 0 {
            return Ok(Value::Bytes(&[]));
        }
        let invalid = || damaged(m.addr as usize);
        let raw = self.page(runs, input, m)?;
        let v = if raw.len() > TARGET {
            if m.slot() != 0 {
                return Err(invalid());
            }
            &raw[DIRECTORY..]
        } else {
            let at = m.slot() * 2;
            let [a, b, c, d] = *raw
                .get(at..)
                .and_then(|s| s.first_chunk())
                .ok_or_else(invalid)?;
            let lo = u16::from_le_bytes([a, b]) as usize;
            let hi = u16::from_le_bytes([c, d]) as usize;
            if lo < DIRECTORY {
                return Err(invalid());
            }
            raw.get(lo..hi).ok_or_else(invalid)?
        };
        if v.len() != m.bytes() {
            return Err(invalid());
        }
        Ok(Value::Bytes(v))
    }
    fn page(&mut self, runs: &[Stream], input: usize, m: Meta) -> Result<&[u8], CorruptRun> {
        let invalid = || damaged(m.addr as usize);
        let source = runs[input].sources.get(m.source()).ok_or_else(invalid)?;
        // A scan borrows all its inputs, so page identities cannot be reused.
        let id = (source.id(), m.page() as u32);
        let existing = self
            .cache
            .as_ref()
            .and_then(|c| c.slots.get(&id.0).copied());
        if let Some(slot) = existing
            && self.cache.as_ref().unwrap().pages[slot].id == id
        {
            return Ok(&self.cache.as_ref().unwrap().pages[slot].raw);
        }
        if self.last != Some(id) {
            self.last = None;
            let f = source.frame(m.page())?;
            if self.cache.is_some() && f.decoded_len <= TARGET {
                if self.raw.capacity() > TARGET {
                    self.raw = Vec::new();
                }
                self.raw
                    .reserve_exact(f.decoded_len.saturating_sub(self.raw.len()));
            }
            self.raw.resize(f.decoded_len, 0);
            match f.codec {
                Codec::None => self.raw.copy_from_slice(f.stored),
                Codec::Zstd => {
                    if self.decoder.decompress(
                        f.layout,
                        false,
                        f.stored,
                        &mut self.raw,
                        f.dictionary,
                    ) != Some(f.decoded_len)
                    {
                        return Err(f.error(RunCorruption::CorruptPayload));
                    }
                }
            }
            self.loads += 1;
            self.last = Some(id);
        }
        if let Some(cache) = &mut self.cache
            && self.raw.len() <= TARGET
        {
            let slot = if let Some(slot) = existing {
                slot
            } else if cache.slots.len() < cache.pages.len() {
                cache.slots.len()
            } else if cache.pages.len() < cache.limit {
                cache.pages.push(DecodedPage {
                    id,
                    raw: Vec::new(),
                });
                cache.pages.len() - 1
            } else {
                let slot = cache.next;
                cache.next = (slot + 1) % cache.limit;
                cache.slots.remove(&cache.pages[slot].id.0);
                slot
            };
            cache.slots.insert(id.0, slot);
            let page = &mut cache.pages[slot];
            page.id = id;
            std::mem::swap(&mut page.raw, &mut self.raw);
            self.last = None;
            return Ok(&page.raw);
        }
        Ok(&self.raw)
    }
}
