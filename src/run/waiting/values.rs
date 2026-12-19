//! Each source holds up to 2048 frames. The low sixteen address bits
//! select a frame and one of its 32 slots. Small flush slices start exact.
//! A key merge groups whole slices into immutable chunks once enough are
//! available. No shared append cursor or partly filled chunk per range.
use super::*;
use crate::block::{BlockBuilder, MAX_VALUE_LEN};
use crate::chunk::{CHUNK_BYTES, Chunk};
use crate::run::{
    codec::{Compressor, Decompressor},
    frame::{self, Frame},
};

const SLOTS: usize = 32;
const DIRECTORY: usize = (SLOTS + 1) * 2;
const TARGET: usize = 32 << 10;
const MAX_PAGES: usize = 1 << 11;
const SCAN_PAGES: usize = 64;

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
#[derive(Clone)]
pub(super) struct Source {
    pages: Arc<Pages>,
    backing: Arc<Backing>,
    start: usize,
}
impl Source {
    #[cfg(test)]
    pub(super) fn damage(&mut self) {
        let b = Arc::get_mut(&mut self.backing).unwrap();
        b.data.bytes_mut()[self.start + frame::HEADER_LEN] ^= 1;
    }
    fn bytes(&self) -> usize {
        self.pages.ends.last().copied().unwrap_or(0) as usize
    }
    fn frame(&self, page: usize) -> Result<Frame<'_>, CorruptRun> {
        let invalid = || damaged(page);
        let pages = &self.pages;
        let end = *pages.ends.get(page).ok_or_else(invalid)? as usize;
        let start = if page == 0 {
            0
        } else {
            pages.ends[page - 1] as usize
        };
        let data = self.backing.data.bytes();
        let slice = data
            .get(self.start..)
            .and_then(|d| d.get(start..end))
            .ok_or_else(invalid)?;
        let (header, stored) = slice.split_first_chunk().ok_or_else(invalid)?;
        let mut f = Frame::parse(start, header, stored)?;
        f.verify_checksum()?;
        if f.layout.keys.is_some() || f.decoded_len > MAX_VALUE_LEN + DIRECTORY {
            return Err(invalid());
        }
        f.dictionary = pages.dictionary.as_deref();
        Ok(f)
    }
}

pub(super) fn pool_slices(pool: &ChunkPool, sources: &mut [Source]) {
    let mut group: Vec<usize> = Vec::new();
    let mut used = 0;
    for i in 0..sources.len() {
        let n = sources[i].bytes();
        if n == 0 || n > CHUNK_BYTES || sources[i].backing.pooled {
            continue;
        }
        if used + n > CHUNK_BYTES {
            if used >= CHUNK_BYTES * 7 / 8 {
                let mut chunk = pool.take();
                let mut at = 0;
                for &j in &group {
                    let s: &mut Source = &mut sources[j];
                    let end = at + s.bytes();
                    // Only unpooled, exact slices enter a group.
                    chunk.bytes_mut()[at..end].copy_from_slice(s.backing.data.bytes());
                    s.start = at;
                    at = end;
                }
                chunk.set_used_in(pool, used);
                let backing = Arc::new(Backing {
                    data: chunk,
                    pooled: true,
                    charge: pool
                        .ledger()
                        .charge(Account::Runs, used + size_of::<Backing>()),
                });
                for &j in &group {
                    sources[j].backing = backing.clone();
                }
            }
            group.clear();
            used = 0;
        }
        group.push(i);
        used += n;
    }
}

/// Reuse the compressor and scratch across partitions of one sorted table.
pub(crate) struct Flush<'d> {
    encoder: Compressor<'d>,
    raw: Vec<u8>,
    compressed: Vec<u8>,
}
impl<'d> Flush<'d> {
    pub(crate) fn new(codec: Codec, dictionary: Option<&'d Arc<SharedDictionary>>) -> Self {
        let mut encoder = Compressor::new(codec);
        if codec == Codec::Zstd {
            encoder.dictionary = dictionary;
        }
        encoder.begin_segment(TARGET);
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
            start: 0,
            pages: Arc::new(Pages {
                charge: ledger.charge(Account::Runs, size_of::<Pages>() + ends.len() * 4),
                ends: ends.into(),
                dictionary: self.encoder.dictionary.cloned(),
            }),
            backing: Arc::new(Backing {
                data: Chunk::exact(data),
                pooled: false,
                charge: ledger.charge(Account::Runs, size_of::<Backing>() + data.len()),
            }),
        }
    }
    /// Input order is key ascending, sequence descending. A low sequence
    /// hint saves space but does not constrain the accepted sequence range.
    pub(crate) fn flush<'a>(
        &mut self,
        pool: &ChunkPool,
        base: u64,
        rows: impl Iterator<Item = Record<'a>>,
    ) -> Result<Stream, Error> {
        self.raw.clear();
        let n = rows.size_hint().0.min(1 << 20);
        let mut keys = Encoder::new(n, base);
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
    next: usize,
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
            cache: Some(Cache::default()),
            ..Self::default()
        }
    }
    #[cfg(test)]
    pub(super) fn cached_bytes(&self) -> usize {
        self.cache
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
        let id = (input, m.addr >> 5);
        if let Some(slot) = self
            .cache
            .as_ref()
            .and_then(|c| c.pages.iter().position(|p| p.id == id))
        {
            return Ok(&self.cache.as_ref().unwrap().pages[slot].raw);
        }
        if self.last != Some(id) {
            self.last = None;
            let f = runs[input]
                .sources
                .get(m.source())
                .ok_or_else(invalid)?
                .frame(m.page())?;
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
            let slot = if cache.pages.len() < SCAN_PAGES {
                cache.pages.push(DecodedPage {
                    id,
                    raw: Vec::new(),
                });
                cache.pages.len() - 1
            } else {
                let slot = cache.next;
                cache.next = (slot + 1) % SCAN_PAGES;
                slot
            };
            let page = &mut cache.pages[slot];
            page.id = id;
            std::mem::swap(&mut page.raw, &mut self.raw);
            self.last = None;
            return Ok(&page.raw);
        }
        Ok(&self.raw)
    }
}
