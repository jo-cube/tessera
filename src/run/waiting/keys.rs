//! Restart groups are checksummed independently. The index and its restart
//! keys are constructed in memory, like the filter. Only the encoded byte
//! stream is parsed by readers.
use super::*;
use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, common_prefix_len};
use crate::run::filter::{KeyHashes, PrefixHashes};

pub(super) const INTERVAL: usize = 64;
// Two bytes hold three five-bit lengths and the address width. A
// saturated field is followed by its full length. The four highest
// ordinary value tags denote a deletion or an inline word.
const WIDE: u16 = 31;
const TOMBSTONE: u16 = WIDE - 1;
const INLINE_WORD: u16 = TOMBSTONE - 1;
const INLINE_LOW: u16 = TOMBSTONE - 2;
const INLINE_HIGH: u16 = TOMBSTONE - 3;
const INLINE_CAP: usize = 24;

/// First eight key bytes in big-endian order, zero-padded when shorter.
/// Ordered identically to the key's prefix for fast merge comparisons.
#[inline(always)]
pub(super) fn key_head(key: &[u8]) -> u64 {
    if let Some(first) = key.first_chunk::<8>() {
        u64::from_be_bytes(*first)
    } else {
        let mut buf = [0u8; 8];
        buf[..key.len()].copy_from_slice(key);
        u64::from_be_bytes(buf)
    }
}

/// Key storage keeping short keys inline with a cached 8-byte prefix head.
/// Longer keys spill to `heap` while keeping `buf[..8]` current.
#[derive(Default)]
pub(super) struct InlineKey {
    buf: [u8; INLINE_CAP],
    len: usize,
    heap: Vec<u8>,
}

impl InlineKey {
    #[inline(always)]
    pub(super) fn head(&self) -> u64 {
        u64::from_be_bytes(*self.buf.first_chunk::<8>().unwrap())
    }

    #[inline(always)]
    pub(super) fn as_slice(&self) -> &[u8] {
        if self.len <= INLINE_CAP {
            &self.buf[..self.len]
        } else {
            &self.heap[..self.len]
        }
    }

    #[inline(always)]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    #[inline(always)]
    pub(super) fn clear(&mut self) {
        self.len = 0;
        self.buf[..8].fill(0);
    }

    #[inline(always)]
    pub(super) fn set_from(&mut self, src: &Self) {
        self.buf = src.buf;
        self.len = src.len;
        if src.len > INLINE_CAP {
            self.heap.clear();
            self.heap.extend_from_slice(&src.heap[..src.len]);
        }
    }

    #[inline(always)]
    pub(super) fn set_slice(&mut self, src: &[u8]) {
        self.len = src.len();
        if src.len() <= INLINE_CAP {
            if src.len() < 8 {
                self.buf[..8].fill(0);
            }
            for (d, &s) in self.buf[..src.len()].iter_mut().zip(src) {
                *d = s;
            }
        } else {
            self.heap.clear();
            self.heap.extend_from_slice(src);
            self.buf[..8].copy_from_slice(&src[..8]);
        }
    }

    #[inline(always)]
    pub(super) fn truncate_and_append(&mut self, shared: usize, suffix: &[u8]) {
        let next = shared + suffix.len();
        if next <= INLINE_CAP {
            if self.len > INLINE_CAP {
                self.buf[..shared].copy_from_slice(&self.heap[..shared]);
            }
            for (d, &s) in self.buf[shared..next].iter_mut().zip(suffix) {
                *d = s;
            }
            if next < 8 {
                self.buf[next..8].fill(0);
            }
            self.len = next;
        } else {
            if self.len <= INLINE_CAP {
                self.heap.clear();
                self.heap.extend_from_slice(&self.buf[..shared]);
            } else {
                self.heap.truncate(shared);
            }
            self.heap.extend_from_slice(suffix);
            self.len = next;
            self.buf[..8].copy_from_slice(&self.heap[..8]);
        }
    }

    pub(super) fn into_vec(mut self) -> Vec<u8> {
        if self.len <= INLINE_CAP {
            self.heap.clear();
            self.heap.extend_from_slice(&self.buf[..self.len]);
            self.heap
        } else {
            self.heap.truncate(self.len);
            self.heap
        }
    }

    pub(super) fn take_vec(&mut self) -> Vec<u8> {
        let vec = if self.len <= INLINE_CAP {
            let mut v = std::mem::take(&mut self.heap);
            v.clear();
            v.extend_from_slice(&self.buf[..self.len]);
            v
        } else {
            self.heap.truncate(self.len);
            std::mem::take(&mut self.heap)
        };
        self.clear();
        vec
    }

    pub(super) fn adopt_spare(&mut self, spare: &mut Vec<u8>) {
        self.heap = std::mem::take(spare);
        self.clear();
    }

    pub(super) fn return_spare(self, spare: &mut Vec<u8>) {
        if self.heap.capacity() > spare.capacity() {
            *spare = self.heap;
        }
    }
}

impl std::ops::Deref for InlineKey {
    type Target = [u8];

    #[inline(always)]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

pub(super) struct Restart {
    pub(super) start: u32,
    pub(super) head: std::ops::Range<u32>,
    pub(super) crc: u32,
    /// Raw bytes of the records before this group.
    pub(super) before: u64,
}
impl Keys {
    pub(super) fn head(&self, r: &Restart) -> &[u8] {
        &self.heads[r.head.start as usize..r.head.end as usize]
    }
}

pub(super) struct Encoder {
    n: usize,
    pub(super) weight: u64,
    #[cfg(test)]
    sequences: Vec<u64>,
    prev: InlineKey,
    data: Vec<u8>,
    heads: Vec<u8>,
    index: Vec<Restart>,
    hashes: KeyHashes,
    prefixes: Option<PrefixHashes>,
}
impl Encoder {
    pub(super) fn new(n: usize, prefix: crate::PrefixFilter) -> Self {
        Self {
            n: 0,
            weight: 0,
            #[cfg(test)]
            sequences: Vec::new(),
            prev: InlineKey::default(),
            data: Vec::with_capacity(n.min(1 << 20) * 15),
            heads: vec![],
            index: Vec::with_capacity(n.div_ceil(INTERVAL)),
            hashes: KeyHashes::new(),
            prefixes: PrefixHashes::new(prefix, false),
        }
    }
    pub(super) fn is_empty(&self) -> bool {
        self.n == 0
    }
    pub(super) fn would_overflow(&self, key: &[u8]) -> bool {
        self.data.len() > u32::MAX as usize - key.len() - 32
    }
    fn seal(&mut self) {
        if let Some(r) = self.index.last_mut() {
            r.crc = crc32fast::hash(&self.data[r.start as usize..]);
        }
    }
    #[inline]
    pub(super) fn push(&mut self, key: &[u8], m: Meta) -> Result<(), BuildError> {
        if self.would_overflow(key) {
            return Err(BuildError::RunFull);
        }
        #[cfg(test)]
        worked(|w| w.keys_encoded += 1);
        let shared = if self.n.is_multiple_of(INTERVAL) {
            self.seal();
            let start = self.heads.len() as u32;
            self.heads.extend_from_slice(key);
            self.index.push(Restart {
                start: self.data.len() as u32,
                head: start..self.heads.len() as u32,
                crc: 0,
                before: self.weight,
            });
            0
        } else if self.prev.len() >= 8 && key.len() >= 8 {
            let diff = self.prev.head() ^ key_head(key);
            if diff != 0 {
                (diff.leading_zeros() / 8) as usize
            } else {
                8 + common_prefix_len(&self.prev.as_slice()[8..], &key[8..])
            }
        } else {
            common_prefix_len(self.prev.as_slice(), key)
        };
        let suffix = &key[shared..];
        let buf = &mut self.data;
        #[cfg(test)]
        self.sequences.push(m.seq);
        let len = match m.len {
            DELETE => TOMBSTONE,
            WORD => INLINE_WORD,
            LOW => INLINE_LOW,
            HIGH => INLINE_HIGH,
            n if n >= u32::from(INLINE_HIGH) => WIDE,
            n => n as u16,
        };
        let short = m.addr <= u16::MAX as u32 && m.bytes() != 0;
        let tag = (shared.min(31) as u16)
            | ((suffix.len().min(31) as u16) << 5)
            | (len << 10)
            | (u16::from(short) << 15);
        buf.reserve(6 + suffix.len());
        buf.extend_from_slice(&tag.to_le_bytes());
        if short {
            buf.extend_from_slice(&(m.addr as u16).to_le_bytes());
        } else {
            buf.extend_from_slice(&m.addr.to_le_bytes());
        }
        for n in [shared, suffix.len()] {
            if n >= 31 {
                buf.extend_from_slice(&(n as u32).to_le_bytes());
            }
        }
        if len == WIDE {
            buf.extend_from_slice(&(m.len.min(u16::MAX.into()) as u16).to_le_bytes());
            if m.len >= u32::from(u16::MAX) {
                buf.extend_from_slice(&m.len.to_le_bytes());
            }
        }
        buf.extend_from_slice(suffix);
        self.prev.set_slice(key);
        self.hashes.add(key);
        if let Some(prefixes) = &mut self.prefixes {
            prefixes.add(key);
        }
        self.weight += (key.len() + m.bytes() + crate::run::RECORD_INPUT_OVERHEAD) as u64;
        self.n += 1;
        Ok(())
    }
    pub(super) fn finish(mut self, pool: &ChunkPool, sources: Vec<Source>) -> Stream {
        self.seal();
        let filter = self.hashes.finish();
        let prefix = self.prefixes.and_then(|p| p.finish(self.n)).map(Box::new);
        let last = self.prev.into_vec();
        let bytes = size_of::<Keys>()
            + self.data.len()
            + self.heads.len()
            + last.len()
            + self.index.len() * size_of::<Restart>()
            + sources.capacity() * size_of::<Source>()
            + prefix
                .as_deref()
                .map_or(0, |f| size_of_val(f) + f.filter().bytes())
            + filter.as_ref().map_or(0, |f| f.bytes());
        Arc::new(Keys {
            disk: Default::default(),
            n: self.n,
            weight: self.weight,
            #[cfg(test)]
            sequences: self.sequences,
            #[cfg(test)]
            history: false,
            data: self.data.into(),
            index: self.index.into(),
            heads: self.heads.into(),
            last: last.into(),
            filter,
            prefix,
            sources,
            charge: pool.ledger().charge(Account::Runs, bytes),
        })
    }
}

pub(super) struct Cursor<'a> {
    run: &'a Keys,
    pub(super) row: usize,
    /// The row to stop at, for a reader of part of the file.
    pub(super) end: usize,
    data: &'a [u8],
    pub(super) key: InlineKey,
    pub(super) meta: Meta,
}
impl<'a> Cursor<'a> {
    fn at(run: &'a Keys, row: usize) -> Self {
        Self {
            run,
            row,
            end: run.n,
            data: &[],
            key: InlineKey::default(),
            meta: Meta::default(),
        }
    }
    pub(super) fn seek(run: &'a Keys, key: &[u8]) -> Result<Option<Self>, CorruptRun> {
        Self::seek_with(run, key, &mut Vec::new())
    }
    pub(super) fn seek_with(
        run: &'a Keys,
        key: &[u8],
        spare: &mut Vec<u8>,
    ) -> Result<Option<Self>, CorruptRun> {
        if &*run.last < key {
            return Ok(None);
        }
        // Start one group earlier on equality: a version chain may
        // already have begun at the end of that group.
        let page = run
            .index
            .partition_point(|r| run.head(r) < key)
            .saturating_sub(1);
        let mut c = Self::at(run, page * INTERVAL);
        c.key.adopt_spare(spare);
        // Only reconstruct the first key at or above the target. If a
        // suffix keeps the previous key's first differing byte, it is
        // still below the target. Otherwise the entire shared prefix
        // can be borrowed from the target itself.
        let mut matched = 0;
        let mut previous = 0;
        while let Some((shared, suffix)) = c.entry(previous)? {
            previous = shared + suffix.len();
            if shared > matched {
                continue;
            }
            let rest = &key[shared..];
            let same = common_prefix_len(suffix, rest);
            if suffix.get(same) >= rest.get(same) {
                c.key.set_slice(&key[..shared]);
                c.key.truncate_and_append(shared, suffix);
                return Ok(Some(c));
            }
            matched = shared + same;
        }
        c.key.return_spare(spare);
        Ok(None)
    }
    fn open(&mut self) -> Result<(), CorruptRun> {
        let i = self.row / INTERVAL;
        let r = self.run.index.get(i).ok_or_else(|| damaged(i))?;
        let start = r.start as usize;
        let end = self
            .run
            .index
            .get(i + 1)
            .map_or(self.run.data.len(), |r| r.start as usize);
        self.data = self
            .run
            .data
            .get(start..end)
            .ok_or_else(|| damaged(start))?;
        if crc32fast::hash(self.data) != r.crc {
            return Err(CorruptRun {
                offset: start,
                kind: RunCorruption::ChecksumMismatch,
            });
        }
        self.key.clear();
        Ok(())
    }
    #[inline]
    pub(super) fn step(&mut self) -> Result<bool, CorruptRun> {
        let Some((shared, suffix)) = self.entry(self.key.len())? else {
            return Ok(false);
        };
        self.key.truncate_and_append(shared, suffix);
        Ok(true)
    }

    #[inline]
    fn entry(&mut self, mut previous: usize) -> Result<Option<(usize, &'a [u8])>, CorruptRun> {
        if self.row == self.end {
            return Ok(None);
        }
        if self.row.is_multiple_of(INTERVAL) {
            self.open()?;
            previous = 0;
        }
        let invalid = || damaged(self.run.data.len() - self.data.len());
        fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
            let (word, rest) = bytes.split_first_chunk()?;
            *bytes = rest;
            Some(*word)
        }
        let mut bytes = self.data;
        let tag = u16::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?);
        let addr = if tag >> 15 != 0 {
            u32::from(u16::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?))
        } else {
            u32::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?)
        };
        let mut field = |n: u16| -> Result<usize, CorruptRun> {
            Ok(if n == WIDE {
                u32::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?) as usize
            } else {
                usize::from(n)
            })
        };
        let shared = field(tag & 31)?;
        let len = field((tag >> 5) & 31)?;
        let len_value = match (tag >> 10) & 31 {
            WIDE => {
                let n = u16::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?);
                let n = if n == u16::MAX {
                    u32::from_le_bytes(take(&mut bytes).ok_or_else(invalid)?)
                } else {
                    u32::from(n)
                };
                if n as usize > MAX_VALUE_LEN {
                    return Err(invalid());
                }
                n
            }
            TOMBSTONE => DELETE,
            INLINE_WORD => WORD,
            INLINE_LOW => LOW,
            INLINE_HIGH => HIGH,
            n => u32::from(n),
        };
        let m = Meta {
            #[cfg(test)]
            seq: self.run.sequences[self.row],
            addr,
            len: len_value,
        };
        if shared > previous
            || len > MAX_KEY_LEN - shared
            || m.bytes() > MAX_VALUE_LEN
            || (m.has_page() && m.source() >= self.run.sources.len())
        {
            return Err(invalid());
        }
        let (suffix, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
        self.meta = m;
        self.row += 1;
        if (self.row.is_multiple_of(INTERVAL) || self.row == self.run.n) && !rest.is_empty() {
            return Err(invalid());
        }
        self.data = rest;
        Ok(Some((shared, suffix)))
    }
}

impl Keys {
    /// Keys at which the raw bytes of everything before are known.
    pub(crate) fn fences(&self) -> usize {
        self.index.len()
    }
    pub(crate) fn fence(&self, i: usize) -> (&[u8], u64) {
        let r = &self.index[i];
        (self.head(r), r.before)
    }
    /// Raw bytes of the records below `key`, short by at most one group.
    pub(super) fn weight_below(&self, key: &[u8]) -> u64 {
        if &*self.last < key {
            return self.weight;
        }
        let i = self.index.partition_point(|r| self.head(r) <= key);
        self.index[i.saturating_sub(1)].before
    }

    /// The last key below `key` with the number of rows up to it, and the
    /// first key from `key` on. Reads one group and at most opens the next.
    pub(crate) fn around(&self, key: &[u8]) -> Result<Around, CorruptRun> {
        let mut below = None::<Vec<u8>>;
        let group = self.index.partition_point(|r| self.head(r) < key);
        let Some(group) = group.checked_sub(1) else {
            return Ok((None, self.index.first().map(|r| self.head(r).to_vec())));
        };
        let mut c = Cursor::at(self, group * INTERVAL);
        while c.step()? {
            if c.key.as_slice() >= key {
                return Ok((below.map(|k| (k, c.row - 1)), Some(c.key.into_vec())));
            }
            let k = below.get_or_insert_default();
            k.clear();
            k.extend_from_slice(&c.key);
        }
        Ok((below.map(|k| (k, self.n)), None))
    }
}
pub(crate) type Around = (Option<(Vec<u8>, usize)>, Option<Vec<u8>>);
