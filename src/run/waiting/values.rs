//! Each source holds up to 1024 frames. The low sixteen address bits
//! select a frame and one of its 64 slots. Small flush slices start exact.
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

pub(super) const SLOT_BITS: usize = 6;
pub(super) const SLOTS: usize = 1 << SLOT_BITS;
pub(super) const TARGET: usize = 32 << 10;
/// At this mean record size even all slots use at most half a page
/// in payload, leaving room for short rotations to share the cache.
pub(crate) const HALF_PAGE_RECORD: u64 = (TARGET / (2 * SLOTS)) as u64;
const SHORT_PAGE: usize = 1 << 10;
const MAX_PAGES: usize = 1 << (16 - SLOT_BITS);
const SCAN_PAGES: usize = (2 << 20) / TARGET;
// One page per table in a full wave, plus room for flush slice boundaries.
const GATHER_PAGES: usize = (40 << 20) / TARGET;
const EMPTY_SLOT: u16 = u16::MAX;

pub(crate) struct Backing {
    pub(super) disk: persist::Disk,
    pub(super) data: Chunk,
    pub(super) pooled: bool,
    pub(super) charge: Charge,
}
pub(super) struct Pages {
    pub(super) disk: std::sync::OnceLock<u128>,
    pub(super) ends: Box<[u32]>,
    pub(super) dictionary: Option<Arc<SharedDictionary>>,
    pub(super) charge: Charge,
}
/// Pages as their flush wrote them, or the part of them that one key run
/// refers to. Page numbers stay those of the flush.
#[derive(Clone)]
pub(super) struct Source {
    pub(super) pages: Arc<Pages>,
    pub(super) backing: Arc<Backing>,
    pub(super) start: usize,
    /// Bytes of the pages before the first one that is kept.
    pub(super) skipped: usize,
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
            self.backing_bytes(),
            self.offset(page + 1) - self.offset(page),
        )
    }
    pub(super) fn dictionary(&self) -> Option<&Arc<SharedDictionary>> {
        self.pages.dictionary.as_ref()
    }
    pub(super) fn page_index(&self) -> (usize, usize) {
        (self.pages.charge.bytes(), self.pages.ends.len())
    }
    pub(super) fn backing_charge(&self) -> usize {
        self.backing.charge.bytes()
    }
    pub(super) fn backing_bytes(&self) -> usize {
        // A pooled backing can end short of a full chunk. The unused
        // tail is already accounted for as pool slack.
        self.backing_charge() - size_of::<Backing>()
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

    pub(super) fn encoded(&self, page: usize) -> Result<(usize, &[u8]), CorruptRun> {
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
        if f.layout.keys.is_some() || f.decoded_len > MAX_VALUE_LEN {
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
            disk: Default::default(),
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
    offsets: [u8; SLOTS * 2],
    compressed_raw: usize,
    short_pages: bool,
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
            offsets: [0; SLOTS * 2],
            compressed_raw: 0,
            short_pages: false,
        }
    }
    fn full(&mut self, slots: usize, next: usize) -> bool {
        // Short fixed-width values can fill all the slots before bytes
        // become scarce. Keep at least four together to amortize the
        // frame. Variable-length records benefit from a wider window.
        // Leave the usual slot limit alone if shortening a full page
        // would save less than half of its payload.
        if !(2 * SHORT_PAGE / SLOTS..=TARGET / SLOTS).contains(&next)
            || self.raw.len() != slots * next
        {
            self.short_pages = false;
        }
        slots == SLOTS
            || slots > 0 && self.raw.len() + next + (slots + 2) * 2 > TARGET
            || self.short_pages && slots >= 4 && self.raw.len() + next > SHORT_PAGE
    }
    fn seal(
        &mut self,
        data: &mut Vec<u8>,
        ends: &mut Vec<u32>,
        slots: usize,
        singleton: Option<&[u8]>,
    ) -> Result<(), BuildError> {
        // Singletons need no directory: their length is in the key stream.
        // Otherwise the directory contains one end offset per occupied slot,
        // followed by the slot count. No padding for unoccupied slots.
        if slots > 1 {
            self.raw.extend_from_slice(&self.offsets[..slots * 2]);
            self.raw.extend_from_slice(&(slots as u16).to_le_bytes());
        }
        // A value that fills a page can be encoded from the table itself.
        let raw = singleton.unwrap_or(&self.raw);
        let layout = self.encoder.encode(raw, raw.len(), &mut self.compressed);
        if self.encoder.codec() == Codec::Zstd {
            self.compressed_raw += raw.len();
            self.short_pages &= self.compressed.len() * 8 > raw.len();
        }
        let hdr = frame::header(self.encoder.codec(), layout, raw.len(), &self.compressed);
        data.extend_from_slice(&hdr);
        data.extend_from_slice(&self.compressed);
        ends.push(u32::try_from(data.len()).map_err(|_| BuildError::RunFull)?);
        self.raw.clear();
        Ok(())
    }
    fn source(&mut self, pool: &ChunkPool, data: Vec<u8>, ends: Vec<u32>) -> Source {
        pool.compressed_many(
            ends.len() as u64,
            std::mem::take(&mut self.compressed_raw),
            data.len(),
        );
        let ledger = pool.ledger();
        Source {
            pages: Arc::new(Pages {
                disk: Default::default(),
                charge: ledger.charge(Account::Runs, size_of::<Pages>() + ends.len() * 4),
                ends: ends.into(),
                dictionary: self.encoder.dictionary.cloned(),
            }),
            start: 0,
            skipped: 0,
            backing: Arc::new(Backing {
                disk: Default::default(),
                charge: ledger.charge(Account::Runs, size_of::<Backing>() + data.len()),
                data: Chunk::exact(data),
                pooled: false,
            }),
        }
    }
    /// Streams records into one or more waiting streams without buffering the
    /// whole slice, splitting only if a stream reaches its encoding capacity.
    /// Keeps a fixed lookahead ring to overlap random memtable-arena fetches.
    pub(crate) fn flush_streams<'a>(
        &mut self,
        pool: &ChunkPool,
        prefix: crate::PrefixFilter,
        mut rows: impl Iterator<Item = Record<'a>>,
        out: &mut Vec<Stream>,
    ) -> Result<(), Error> {
        const AHEAD: usize = 16;
        let mut ring: [Option<Record<'a>>; AHEAD] = [None; AHEAD];
        let mut count = 0usize;
        let mut head = 0usize;
        let mut touch = 0u8;
        while count < AHEAD {
            let Some(r) = rows.next() else {
                break;
            };
            if let Value::Bytes(ahead) = r.value
                && !ahead.is_empty()
            {
                let last = ahead.len() - 1;
                touch ^= ahead[0] ^ ahead[ahead.len() / 2] ^ ahead[last];
            }
            ring[count] = Some(r);
            count += 1;
        }
        let mut tail = count % AHEAD;

        self.raw.clear();
        self.compressed_raw = 0;
        self.short_pages = self.encoder.codec() == Codec::Zstd;
        // Limit the bytes pinned by a reference to one surviving page.
        let backing = if pool.ledger().writer_limits().0 == usize::MAX {
            CHUNK_BYTES
        } else {
            TARGET * 2
        };
        let mut large = None::<Charge>;
        let mut keys = Encoder::new(0, prefix);
        let mut sources = Vec::new();
        let mut data = Vec::new();
        let mut ends = Vec::new();
        let mut slot = 0;
        let mut prev: Option<(&[u8], u64)> = None;

        while count > 0 {
            let Record { key, seq, value } = ring[head].take().unwrap();
            head = (head + 1) % AHEAD;
            if let Some(ahead_rec) = rows.next() {
                if let Value::Bytes(ahead) = ahead_rec.value
                    && !ahead.is_empty()
                {
                    let last = ahead.len() - 1;
                    touch ^= ahead[0] ^ ahead[ahead.len() / 2] ^ ahead[last];
                }
                ring[tail] = Some(ahead_rec);
                tail = (tail + 1) % AHEAD;
            } else {
                count -= 1;
            }

            BlockBuilder::check_limits(key, value)?;
            if let Some((k, s)) = prev {
                match cmp_internal(k, s, key, seq) {
                    std::cmp::Ordering::Less => (),
                    std::cmp::Ordering::Equal => return Err(BuildError::DuplicateKey.into()),
                    std::cmp::Ordering::Greater => return Err(BuildError::OutOfOrder.into()),
                }
            }
            prev = Some((key, seq));

            if !keys.is_empty() && (keys.would_overflow(key) || sources.len() >= 65535) {
                if slot > 0 {
                    self.seal(&mut data, &mut ends, slot, None)?;
                    slot = 0;
                }
                if !ends.is_empty() {
                    sources.push(self.source(
                        pool,
                        std::mem::take(&mut data),
                        std::mem::take(&mut ends),
                    ));
                }
                out.push(keys.finish(pool, std::mem::take(&mut sources)));
                keys = Encoder::new(0, prefix);
            }

            let mut m = Meta {
                #[cfg(test)]
                seq,
                addr: 0,
                len: DELETE,
            };
            if let Value::Bytes(v) = value {
                m.len = v.len() as u32;
                if !v.is_empty() && !m.embed(v) {
                    if self.full(slot, v.len()) {
                        self.seal(&mut data, &mut ends, slot, None)?;
                        slot = 0;
                    }
                    if ends.len() == MAX_PAGES
                        || data.len() >= backing
                        || !ends.is_empty() && v.len() > TARGET
                    {
                        sources.push(self.source(
                            pool,
                            std::mem::take(&mut data),
                            std::mem::take(&mut ends),
                        ));
                    }
                    if sources.len() >= 65536 {
                        return Err(BuildError::RunFull.into());
                    }
                    m.addr = ((sources.len() << 16) | (ends.len() << SLOT_BITS) | slot) as u32;
                    if v.len() > TARGET && large.as_ref().is_none_or(|c| c.bytes() < 2 * v.len()) {
                        // The encoded and staged buffers live together.
                        large
                            .get_or_insert_with(|| pool.ledger().charge(Account::BuildWorkspace, 0))
                            .resize(2 * v.len());
                    }
                    if v.len() > TARGET - 4 {
                        self.seal(&mut data, &mut ends, 1, Some(v))?;
                    } else {
                        self.raw.extend_from_slice(v);
                        let end = self.raw.len() as u16;
                        self.offsets[2 * slot..2 * slot + 2].copy_from_slice(&end.to_le_bytes());
                        slot += 1;
                    }
                }
            }
            keys.push(key, m)?;
        }
        std::hint::black_box(touch);
        if slot > 0 {
            self.seal(&mut data, &mut ends, slot, None)?;
        }
        if !ends.is_empty() {
            sources.push(self.source(pool, data, ends));
        }
        // The allowance for a large frame ends with this slice.
        if self.compressed.capacity() > 2 * TARGET {
            self.compressed = Vec::new();
        }
        if !keys.is_empty() {
            out.push(keys.finish(pool, sources));
        }
        Ok(())
    }

    /// Produce one stream for fixtures that need a single backing.
    #[cfg(test)]
    pub(crate) fn flush<'a>(
        &mut self,
        pool: &ChunkPool,
        rows: impl Iterator<Item = Record<'a>>,
    ) -> Result<Stream, Error> {
        let n = rows.size_hint().0.min(1 << 20);
        self.raw.clear();
        self.short_pages = self.encoder.codec() == Codec::Zstd;
        let mut keys = Encoder::new(n, crate::PrefixFilter::None);
        let mut sources = Vec::new();
        let mut data = Vec::new();
        let mut ends = Vec::new();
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
                    if data.capacity() == 0 {
                        // Avoid allocating value storage for key-only flushes.
                        data.reserve(n * (v.len().min(30) + 2));
                        ends.reserve(n.div_ceil(SLOTS).min(MAX_PAGES));
                    }
                    if self.full(slot, v.len()) {
                        self.seal(&mut data, &mut ends, slot, None)?;
                        slot = 0;
                    }
                    if ends.len() == MAX_PAGES || data.len() >= crate::run::MAX_TARGET_RUN_LEN {
                        sources.push(self.source(
                            pool,
                            std::mem::take(&mut data),
                            std::mem::take(&mut ends),
                        ));
                    }
                    if sources.len() >= 65536 {
                        return Err(BuildError::RunFull.into());
                    }
                    m.addr = ((sources.len() << 16) | (ends.len() << SLOT_BITS) | slot) as u32;
                    if v.len() > TARGET - 4 {
                        self.seal(&mut data, &mut ends, 1, Some(v))?;
                    } else {
                        self.raw.extend_from_slice(v);
                        let end = self.raw.len() as u16;
                        self.offsets[2 * slot..2 * slot + 2].copy_from_slice(&end.to_le_bytes());
                        slot += 1;
                    }
                }
            }
            keys.push(key, m)?;
        }
        if slot > 0 {
            self.seal(&mut data, &mut ends, slot, None)?;
        }
        if !ends.is_empty() {
            sources.push(self.source(pool, data, ends));
        }
        Ok(keys.finish(pool, sources))
    }
}

struct DecodedPage {
    id: (usize, u32),
    len: usize,
    raw: Vec<u8>,
}
#[derive(Default)]
struct Cache {
    pages: Vec<DecodedPage>,
    slots: HashMap<usize, usize>,
    /// Direct source index `(run_offsets[input] + source) -> page slot` for
    /// gathers where the input list is fixed for the whole piece.
    run_offsets: Vec<usize>,
    direct: Vec<u16>,
    next: usize,
    limit: usize,
}

#[derive(Default)]
pub(super) struct Decoder {
    inline: [u8; 8],
    pub(super) decoder: Decompressor,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) work: super::PageWork,
    raw: Vec<u8>,
    raw_len: usize,
    last: Option<(usize, u32)>,
    cache: Option<Cache>,
    pub(super) gather_bytes: Option<usize>,
    pub(super) loads: usize,
}
impl Decoder {
    /// A scan retains at most 2 MiB of ordinary pages in addition to its scratch.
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
    /// Prepares this decoder for a gather piece, reusing existing page buffers
    /// without zero-filling them and keeping `charge` matched to the limit.
    pub(super) fn prepare_gather(
        &mut self,
        pool: &ChunkPool,
        inputs: &[Stream],
        charge: &mut Option<Charge>,
    ) {
        let total_sources: usize = inputs.iter().map(|r| r.sources.len()).sum();
        let pages = self
            .gather_bytes
            .map_or(GATHER_PAGES, |b| (b / TARGET).clamp(1, GATHER_PAGES));
        let limit = total_sources.min(pages);
        let bytes = limit * (TARGET + size_of::<DecodedPage>()) + TARGET;
        match charge {
            Some(existing) => existing.resize(bytes),
            None => *charge = Some(pool.ledger().charge(Account::BuildWorkspace, bytes)),
        }
        self.reset();
        self.loads = 0;
        let cache = self.cache.get_or_insert_with(Cache::default);
        if cache.pages.len() > limit {
            cache.pages.truncate(limit);
            cache.pages.shrink_to_fit();
        }
        for page in &mut cache.pages {
            page.id = (0, u32::MAX);
            page.len = 0;
        }
        cache.slots.clear();
        cache.run_offsets.clear();
        cache.run_offsets.reserve(inputs.len());
        let mut off = 0usize;
        for r in inputs {
            cache.run_offsets.push(off);
            off += r.sources.len();
        }
        cache.direct.clear();
        cache.direct.resize(total_sources, EMPTY_SLOT);
        cache.next = 0;
        cache.limit = limit;
    }
    /// Releases cached page buffers when a worker goes idle or leaves gathers.
    pub(super) fn release_cache(&mut self, charge: &mut Option<Charge>) {
        self.reset();
        self.raw = Vec::new();
        self.raw_len = 0;
        if let Some(cache) = &mut self.cache {
            cache.pages = Vec::new();
            cache.slots = HashMap::new();
            cache.run_offsets = Vec::new();
            cache.direct = Vec::new();
            cache.next = 0;
            cache.limit = 0;
        }
        *charge = None;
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
        cache.run_offsets.clear();
        cache.direct.clear();
        for page in &mut cache.pages {
            page.id = (0, u32::MAX);
            page.len = 0;
        }
        cache.next = 0;
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.capacity()
            + self.decoder.context_bytes()
            + self.cache.as_ref().map_or(0, |c| {
                c.pages.capacity() * size_of::<DecodedPage>()
                    + c.slots.capacity() * size_of::<(usize, usize)>()
                    + c.run_offsets.capacity() * size_of::<usize>()
                    + c.direct.capacity() * size_of::<u16>()
            })
    }
    pub(super) fn capacity(&self) -> usize {
        self.raw.capacity()
            + self
                .cache
                .as_ref()
                .map_or(0, |c| c.pages.iter().map(|p| p.raw.capacity()).sum())
    }
    /// Keep a limited recovery from doubling its buffer on the next resize.
    pub(super) fn reserve_page(&mut self, len: usize) {
        if self.raw.capacity() < len {
            self.raw.reserve_exact(len - self.raw.len());
        }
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
        if !m.has_page() {
            self.inline = [0; 8];
            let start = if m.len == HIGH { 4 } else { 0 };
            self.inline[start..start + 4].copy_from_slice(&m.addr.to_le_bytes());
            return Ok(Value::Bytes(&self.inline[..m.bytes()]));
        }
        let invalid = || damaged(m.addr as usize);
        let raw = self.page(runs, input, m)?;
        let v = if m.slot() == 0 && raw.len() == m.bytes() {
            raw
        } else {
            let count = u16::from_le_bytes(*raw.last_chunk::<2>().ok_or_else(invalid)?) as usize;
            let slot = m.slot();
            if raw.len() > TARGET || !(2..=SLOTS).contains(&count) || slot >= count {
                return Err(invalid());
            }
            let split = raw.len().checked_sub((count + 1) * 2).ok_or_else(invalid)?;
            let (payload, directory) = raw.split_at(split);
            let end = |i: usize| {
                u16::from_le_bytes(directory[2 * i..2 * i + 2].try_into().unwrap()) as usize
            };
            let lo = if slot == 0 { 0 } else { end(slot - 1) };
            payload.get(lo..end(slot)).ok_or_else(invalid)?
        };
        if v.len() != m.bytes() {
            return Err(invalid());
        }
        Ok(Value::Bytes(v))
    }
    fn page(&mut self, runs: &[Stream], input: usize, m: Meta) -> Result<&[u8], CorruptRun> {
        let invalid = || damaged(m.addr as usize);
        let src_idx = m.source();
        let source = runs[input].sources.get(src_idx).ok_or_else(invalid)?;
        // A scan borrows all its inputs, so page identities cannot be reused.
        let id = (source.id(), m.page() as u32);
        let flat = self
            .cache
            .as_ref()
            .and_then(|c| c.run_offsets.get(input).map(|&off| off + src_idx));
        let direct_hit = self.cache.as_ref().zip(flat).and_then(|(cache, flat)| {
            let slot = cache.direct[flat];
            (slot != EMPTY_SLOT && cache.pages[usize::from(slot)].id == id)
                .then_some(usize::from(slot))
        });
        if let Some(slot) = direct_hit {
            let page = &self.cache.as_ref().unwrap().pages[slot];
            return Ok(&page.raw[..page.len]);
        }
        let existing = self
            .cache
            .as_ref()
            .and_then(|c| c.slots.get(&id.0).copied());
        if let Some(slot) = existing
            && self.cache.as_ref().unwrap().pages[slot].id == id
        {
            if let (Some(cache), Some(flat)) = (&mut self.cache, flat)
                && let Ok(s) = u16::try_from(slot)
            {
                cache.direct[flat] = s;
            }
            let page = &self.cache.as_ref().unwrap().pages[slot];
            return Ok(&page.raw[..page.len]);
        }
        if self.last != Some(id) {
            self.last = None;
            let f = source.frame(m.page())?;
            if self.cache.is_some() && f.decoded_len <= TARGET {
                if self.raw.capacity() > TARGET {
                    self.raw = Vec::new();
                }
                if self.raw.len() < f.decoded_len {
                    self.raw.reserve_exact(f.decoded_len - self.raw.len());
                    self.raw.resize(f.decoded_len, 0);
                }
            } else if self.raw.len() < f.decoded_len {
                self.raw.resize(f.decoded_len, 0);
            }
            let dst = &mut self.raw[..f.decoded_len];
            match f.codec {
                Codec::None => dst.copy_from_slice(f.stored),
                Codec::Zstd => {
                    if self
                        .decoder
                        .decompress(f.layout, false, f.stored, dst, f.dictionary)
                        != Some(f.decoded_len)
                    {
                        return Err(f.error(RunCorruption::CorruptPayload));
                    }
                }
            }
            self.raw_len = f.decoded_len;
            #[cfg(any(test, feature = "diagnostics"))]
            {
                self.loads += 1;
                self.work.loads += 1;
                self.work.decoded += f.decoded_len as u64;
                if f.codec != Codec::None {
                    self.work.crc += (frame::HEADER_LEN + f.stored.len()) as u64;
                }
            }
            self.last = Some(id);
        }
        if let Some(cache) = &mut self.cache
            && self.raw_len <= TARGET
        {
            let slot = if let Some(slot) = existing {
                slot
            } else if cache.slots.len() < cache.pages.len() {
                cache.slots.len()
            } else if cache.pages.len() < cache.limit {
                cache.pages.push(DecodedPage {
                    id,
                    len: 0,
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
            if let Some(flat) = flat
                && let Ok(s) = u16::try_from(slot)
            {
                cache.direct[flat] = s;
            }
            let page = &mut cache.pages[slot];
            page.id = id;
            page.len = self.raw_len;
            std::mem::swap(&mut page.raw, &mut self.raw);
            self.raw_len = 0;
            self.last = None;
            return Ok(&page.raw[..page.len]);
        }
        Ok(&self.raw[..self.raw_len])
    }
}

#[cfg(test)]
#[test]
fn flush_releases_large_frame_scratch_with_the_charge() {
    let pool = ChunkPool::new(0);
    let mut flush = Flush::new(Codec::Zstd, None);
    let value = vec![42; 16 * TARGET];
    let row = Record {
        key: b"k",
        seq: 1,
        value: Value::Bytes(&value),
    };
    let mut files = Vec::new();
    flush
        .flush_streams(
            &pool,
            crate::PrefixFilter::None,
            std::iter::once(row),
            &mut files,
        )
        .unwrap();
    assert_eq!(pool.ledger().held(Account::BuildWorkspace), 0);
    assert!(flush.compressed.capacity() <= 2 * TARGET);
}
