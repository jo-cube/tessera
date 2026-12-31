//! Each source holds up to 1024 frames. The low sixteen address bits
//! select a frame and one of its 64 slots.
//! A key merge can regroup encoded page ranges. Groups filling at least
//! seven eighths of a chunk can use the pool.
use super::*;
use crate::block::{BlockBuilder, MAX_VALUE_LEN};
use crate::chunk::{CHUNK_BYTES, Chunk};
use crate::run::{
    codec::{Compressor, Decompressor, Layout},
    frame::{self, Frame},
};
use std::collections::HashMap;

pub(super) const SLOT_BITS: usize = 6;
pub(super) const SLOTS: usize = 1 << SLOT_BITS;
// The directory limit also bounds a cache slot. Keep it independent of
// the cut so scans and gathers can still cache a full page on reopening.
pub(super) const MAX_PAGE: usize = 32 << 10;
// With a dictionary the page needs little history of its own. Allow
// four default packed blocks' worth of bytes to share the frame.
pub(super) const TARGET: usize = 4 << 10;
/// The planner budgets full cache slots. At this mean record size even
/// all slots together use at most half that allowance in payload.
pub(crate) const HALF_PAGE_RECORD: u64 = (MAX_PAGE / (2 * SLOTS)) as u64;
const SHORT_PAGE: usize = 1 << 10;
const MAX_PAGES: usize = 1 << (16 - SLOT_BITS);
const SCAN_PAGES: usize = (2 << 20) / MAX_PAGE;
// One page per table in a full wave, plus room for flush slice boundaries.
const GATHER_PAGES: usize = (40 << 20) / MAX_PAGE;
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
        let marker = usize::from(self.dictionary().is_some_and(|d| d.words.is_some()));
        if f.layout.keys.is_some() || f.decoded_len > MAX_VALUE_LEN + marker {
            return Err(invalid());
        }
        f.dictionary = self.pages.dictionary.as_deref();
        Ok(f)
    }
}

/// Group page ranges from eligible unpooled sources for one output file.
/// A neighbouring file can still hold the original backing.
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
    target: usize,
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
        encoder.begin_waiting(MAX_PAGE);
        Self {
            encoder,
            raw: Vec::new(),
            compressed: Vec::new(),
            offsets: [0; SLOTS * 2],
            compressed_raw: 0,
            short_pages: false,
            target: MAX_PAGE,
        }
    }
    fn full(&mut self, slots: usize, next: usize) -> bool {
        // Short fixed-width values can fill all the slots before bytes
        // become scarce. Keep at least four together to amortize the
        // frame. Variable-length records benefit from a wider window.
        // Leave the usual slot limit alone if shortening a full page
        // would save less than half of its payload.
        if !(2 * SHORT_PAGE / SLOTS..=MAX_PAGE / SLOTS).contains(&next)
            || self.raw.len() != slots * next
        {
            self.short_pages = false;
        }
        slots == SLOTS
            || slots > 0 && self.raw.len() + next + (slots + 2) * 2 > self.target
            || self.short_pages && slots >= 4 && self.raw.len() + next > SHORT_PAGE
    }
    fn seal(
        &mut self,
        data: &mut Vec<u8>,
        ends: &mut Vec<u32>,
        slots: usize,
        singleton: Option<&[u8]>,
    ) -> Result<(), BuildError> {
        // Packed keys give the original length. Reserve slot zero for
        // a large singleton and give every smaller page a directory.
        // Otherwise the directory contains one end offset per occupied slot,
        // followed by the slot count. No padding for unoccupied slots.
        if slots > 1
            || singleton.is_none() && self.encoder.dictionary.is_some_and(|d| d.words.is_some())
        {
            self.raw.extend_from_slice(&self.offsets[..slots * 2]);
            self.raw.extend_from_slice(&(slots as u16).to_le_bytes());
        }
        // A value that fills a page can be encoded from the table itself.
        let raw = singleton.unwrap_or(&self.raw);
        let codec = self.encoder.codec();
        let (layout, stored) = if codec == Codec::Zstd {
            let (layout, start) = self
                .encoder
                .encode_zstd(raw, raw.len(), &mut self.compressed);
            let stored = &self.compressed[start..];
            self.compressed_raw += raw.len();
            // Keep a full window only while the page itself supplies
            // useful compression history. Reconsider at every boundary.
            self.target = if self.encoder.dictionary.is_none() && stored.len() < raw.len() {
                MAX_PAGE
            } else {
                TARGET
            };
            self.short_pages &= stored.len() * 8 > raw.len();
            (layout, stored)
        } else {
            (Layout::default(), raw)
        };
        let hdr = frame::header(codec, layout, raw.len(), stored);
        data.extend_from_slice(&hdr);
        data.extend_from_slice(stored);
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
        self.target = if self.encoder.dictionary.is_some() {
            TARGET
        } else {
            MAX_PAGE
        };
        self.short_pages = self.encoder.codec() == Codec::Zstd;
        // Limit the bytes pinned by a reference to one surviving page.
        let backing = if pool.ledger().writer_limits().0 == usize::MAX {
            CHUNK_BYTES
        } else {
            MAX_PAGE * 2
        };
        let mut large = None::<Charge>;
        let words = self.encoder.dictionary.and_then(|d| d.words.as_deref());
        let mut packing = words.map(|w| {
            (
                w,
                crate::run::words::Packer::default(),
                pool.ledger().charge(Account::BuildWorkspace, 0),
            )
        });
        let mut keys = Encoder::new(0, prefix);
        let mut sources = Vec::new();
        let mut data = Vec::new();
        let mut ends = Vec::new();
        let mut slot = 0;
        let mut prev: Option<&[u8]> = None;

        while count > 0 {
            let Record { key, value, .. } = ring[head].take().unwrap();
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
            if let Some(k) = prev {
                match k.cmp(key) {
                    std::cmp::Ordering::Less => (),
                    std::cmp::Ordering::Equal => return Err(BuildError::DuplicateKey.into()),
                    std::cmp::Ordering::Greater => return Err(BuildError::OutOfOrder.into()),
                }
            }
            prev = Some(key);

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
                addr: 0,
                len: DELETE,
            };
            if let Value::Bytes(v) = value {
                m.len = v.len() as u32;
                if !v.is_empty() && !m.embed(v) {
                    let v = if let Some((words, packer, charge)) = &mut packing {
                        packer.pack(words, key, v);
                        charge.resize(packer.capacity());
                        &packer.out[..]
                    } else {
                        v
                    };
                    if words.is_some() && slot == SLOTS - 1 || self.full(slot, v.len()) {
                        self.seal(&mut data, &mut ends, slot, None)?;
                        slot = 0;
                    }
                    if ends.len() == MAX_PAGES
                        || data.len() >= backing
                        || !ends.is_empty() && v.len() > MAX_PAGE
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
                    if v.len() > MAX_PAGE && large.as_ref().is_none_or(|c| c.bytes() < 2 * v.len())
                    {
                        // The encoded and staged buffers live together.
                        large
                            .get_or_insert_with(|| pool.ledger().charge(Account::BuildWorkspace, 0))
                            .resize(2 * v.len());
                    }
                    if v.len() > MAX_PAGE - 4 {
                        self.seal(&mut data, &mut ends, 1, Some(v))?;
                    } else {
                        m.addr += u32::from(words.is_some());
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
        if self.compressed.capacity() > 2 * MAX_PAGE {
            self.compressed = Vec::new();
        }
        if !keys.is_empty() {
            out.push(keys.finish(pool, sources));
        }
        Ok(())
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
            .map_or(GATHER_PAGES, |b| (b / MAX_PAGE).clamp(1, GATHER_PAGES));
        let limit = total_sources.min(pages);
        let bytes = limit * (MAX_PAGE + size_of::<DecodedPage>()) + MAX_PAGE;
        match charge {
            Some(existing) => existing.resize(bytes),
            None => *charge = Some(pool.ledger().charge(Account::BuildWorkspace, bytes)),
        }
        let cache = self.begin(limit);
        cache.run_offsets.reserve(inputs.len());
        let mut off = 0usize;
        for r in inputs {
            cache.run_offsets.push(off);
            off += r.sources.len();
        }
        cache.direct.resize(total_sources, EMPTY_SLOT);
    }
    /// Releases cached page buffers when a worker goes idle or leaves gathers.
    pub(super) fn release_cache(&mut self, charge: &mut Option<Charge>) {
        self.reset();
        self.raw = Vec::new();
        self.raw_len = 0;
        self.cache = None;
        *charge = None;
    }
    /// Source addresses identify pages only within one pinned picture.
    /// Keep the page buffers, but forget every address before reuse.
    pub(super) fn begin_scan(&mut self) {
        self.begin(SCAN_PAGES);
    }

    fn begin(&mut self, limit: usize) -> &mut Cache {
        self.reset();
        self.loads = 0;
        let cache = self.cache.get_or_insert_with(Cache::default);
        if cache.pages.len() > limit {
            cache.pages.truncate(limit);
            cache.pages.shrink_to_fit();
        }
        cache.limit = limit;
        cache.slots.clear();
        cache.run_offsets.clear();
        cache.direct.clear();
        for page in &mut cache.pages {
            page.id = (0, u32::MAX);
            page.len = 0;
        }
        cache.next = 0;
        cache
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
        let packed = m.words(&runs[input]).is_some();
        let raw = self.page(runs, input, m)?;
        let v = if m.slot() == 0
            && (if packed {
                raw.len() > MAX_PAGE - 4
            } else {
                raw.len() == m.bytes()
            }) {
            raw
        } else {
            let count = u16::from_le_bytes(*raw.last_chunk::<2>().ok_or_else(invalid)?) as usize;
            let offset = usize::from(packed);
            let slot = m.slot().checked_sub(offset).ok_or_else(invalid)?;
            if raw.len() > MAX_PAGE
                || !(2 - offset..=SLOTS - offset).contains(&count)
                || slot >= count
            {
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
        if !packed && v.len() != m.bytes() {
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
            if self.cache.is_some() && f.decoded_len <= MAX_PAGE {
                if self.raw.capacity() > MAX_PAGE {
                    self.raw = Vec::new();
                }
                if self.raw.len() < f.decoded_len {
                    self.raw.reserve_exact(f.decoded_len - self.raw.len());
                    self.raw.resize(f.decoded_len, 0);
                }
            } else if self.raw.len() < f.decoded_len {
                self.reserve_page(f.decoded_len);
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
            && self.raw_len <= MAX_PAGE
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
mod tests {
    use super::*;

    impl Source {
        pub(crate) fn damage(&mut self) {
            let b = Arc::get_mut(&mut self.backing).unwrap();
            b.data.bytes_mut()[self.start + frame::HEADER_LEN] ^= 1;
        }

        /// What holds a page, its bytes, and those of the page.
        pub(crate) fn allocation(
            &self,
            page: usize,
        ) -> (std::sync::Weak<dyn Send + Sync>, usize, usize) {
            (
                Arc::downgrade(&self.backing) as std::sync::Weak<dyn Send + Sync>,
                self.backing_bytes(),
                self.offset(page + 1) - self.offset(page),
            )
        }
    }

    impl Decoder {
        pub(crate) fn cached_bytes(&self) -> usize {
            self.cache
                .as_ref()
                .map_or(0, |c| c.pages.iter().map(|p| p.raw.capacity()).sum())
        }
    }

    #[test]
    fn flush_releases_large_frame_scratch_with_the_charge() {
        let pool = ChunkPool::new(0);
        let mut flush = Flush::new(Codec::Zstd, None);
        let value = vec![42; 16 * MAX_PAGE];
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
        assert!(flush.compressed.capacity() <= 2 * MAX_PAGE);
    }
}
