//! Restart groups are checksummed independently. The index and its restart
//! keys are constructed in memory, like the filter. Only the encoded byte
//! stream is parsed by readers.
use super::*;
use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, common_prefix_len};
use crate::run::filter::KeyHashes;

const INTERVAL: usize = 64;
const TOMBSTONE: u16 = u16::MAX - 1;
const WIDE: u16 = u16::MAX;

pub(super) struct Restart {
    start: u32,
    head: std::ops::Range<u32>,
    crc: u32,
    /// Raw bytes of the records before this group.
    before: u64,
}
impl Keys {
    pub(super) fn head(&self, r: &Restart) -> &[u8] {
        &self.heads[r.head.start as usize..r.head.end as usize]
    }
}

pub(super) struct Encoder {
    n: usize,
    pub(super) weight: u64,
    base: u64,
    prev: Vec<u8>,
    data: Vec<u8>,
    heads: Vec<u8>,
    index: Vec<Restart>,
    hashes: KeyHashes,
}
impl Encoder {
    pub(super) fn new(n: usize, base: u64) -> Self {
        Self {
            n: 0,
            weight: 0,
            base,
            prev: vec![],
            data: Vec::with_capacity(n.min(1 << 20) * 19),
            heads: vec![],
            index: Vec::with_capacity(n.div_ceil(INTERVAL)),
            hashes: KeyHashes::new(),
        }
    }
    fn seal(&mut self) {
        if let Some(r) = self.index.last_mut() {
            r.crc = crc32fast::hash(&self.data[r.start as usize..]);
        }
    }
    pub(super) fn push(&mut self, key: &[u8], m: Meta) -> Result<(), BuildError> {
        if self.data.len() > u32::MAX as usize - key.len() - 32 {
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
        } else {
            common_prefix_len(&self.prev, key)
        };
        let suffix = &key[shared..];
        let buf = &mut self.data;
        if shared < 16 && suffix.len() < 16 && (shared, suffix.len()) != (15, 15) {
            buf.push((shared * 16 + suffix.len()) as u8);
        } else {
            buf.push(255);
            buf.extend_from_slice(&(shared as u32).to_le_bytes());
            buf.extend_from_slice(&(suffix.len() as u32).to_le_bytes());
        }
        // Common case: delta, address, length. Escape to an absolute
        // sequence and full length for either overflow.
        let delta = m.seq.checked_sub(self.base).unwrap_or(u64::MAX);
        let len = if delta > u32::MAX as u64 {
            WIDE
        } else if m.len == DELETE {
            TOMBSTONE
        } else if m.len >= u32::from(TOMBSTONE) {
            WIDE
        } else {
            m.len as u16
        };
        buf.extend_from_slice(&(delta as u32).to_le_bytes());
        buf.extend_from_slice(&m.addr.to_le_bytes());
        buf.extend_from_slice(&len.to_le_bytes());
        if len == WIDE {
            buf.extend_from_slice(&m.seq.to_le_bytes());
            buf.extend_from_slice(&m.len.to_le_bytes());
        }
        buf.extend_from_slice(suffix);
        self.prev.clear();
        self.prev.extend_from_slice(key);
        self.hashes.add(key);
        self.weight += (key.len() + m.bytes() + crate::run::RECORD_INPUT_OVERHEAD) as u64;
        self.n += 1;
        Ok(())
    }
    pub(super) fn finish(mut self, pool: &ChunkPool, sources: Vec<Source>) -> Stream {
        self.seal();
        let filter = self.hashes.finish();
        let bytes = size_of::<Keys>()
            + self.data.len()
            + self.heads.len()
            + self.prev.len()
            + self.index.len() * size_of::<Restart>()
            + sources.capacity() * size_of::<Source>()
            + filter.as_ref().map_or(0, |f| f.bytes());
        Arc::new(Keys {
            n: self.n,
            weight: self.weight,
            base: self.base,
            data: self.data.into(),
            index: self.index.into(),
            heads: self.heads.into(),
            last: self.prev.into(),
            filter,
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
    pub(super) key: Vec<u8>,
    pub(super) meta: Meta,
}
impl<'a> Cursor<'a> {
    fn at(run: &'a Keys, row: usize) -> Self {
        Self {
            run,
            row,
            end: run.n,
            data: &[],
            key: Vec::new(),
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
        c.key = std::mem::take(spare);
        while c.step()? {
            if c.key.as_slice() >= key {
                return Ok(Some(c));
            }
        }
        *spare = c.key;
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
        if self.row == self.end {
            return Ok(false);
        }
        if self.row.is_multiple_of(INTERVAL) {
            self.open()?;
        }
        let invalid = || damaged(self.run.data.len() - self.data.len());
        let (&tag, mut bytes) = self.data.split_first().ok_or_else(invalid)?;
        let (shared, len) = if tag != 255 {
            ((tag >> 4) as usize, (tag & 15) as usize)
        } else {
            let (pair, rest) = bytes.split_first_chunk::<8>().ok_or_else(invalid)?;
            bytes = rest;
            (
                crate::run::read_u32(pair, 0) as usize,
                crate::run::read_u32(pair, 4) as usize,
            )
        };
        let (hdr, mut bytes) = bytes.split_first_chunk::<10>().ok_or_else(invalid)?;
        let addr = crate::run::read_u32(hdr, 4);
        let (seq, n) = match u16::from_le_bytes([hdr[8], hdr[9]]) {
            WIDE => {
                let (wide, rest) = bytes.split_first_chunk::<12>().ok_or_else(invalid)?;
                bytes = rest;
                (crate::run::read_u64(wide, 0), crate::run::read_u32(wide, 8))
            }
            n => (
                self.run
                    .base
                    .checked_add(u64::from(crate::run::read_u32(hdr, 0)))
                    .ok_or_else(invalid)?,
                if n == TOMBSTONE { DELETE } else { u32::from(n) },
            ),
        };
        let m = Meta { seq, addr, len: n };
        if shared > self.key.len()
            || len > MAX_KEY_LEN - shared
            || m.bytes() > MAX_VALUE_LEN
            || (m.bytes() > 0 && m.source() >= self.run.sources.len())
        {
            return Err(invalid());
        }
        let (suffix, rest) = bytes.split_at_checked(len).ok_or_else(invalid)?;
        self.key.truncate(shared);
        self.key.extend_from_slice(suffix);
        self.meta = m;
        self.row += 1;
        if (self.row.is_multiple_of(INTERVAL) || self.row == self.run.n) && !rest.is_empty() {
            return Err(invalid());
        }
        self.data = rest;
        Ok(true)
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
                return Ok((below.map(|k| (k, c.row - 1)), Some(c.key)));
            }
            let k = below.get_or_insert_default();
            k.clear();
            k.extend_from_slice(&c.key);
        }
        Ok((below.map(|k| (k, self.n)), None))
    }
}
pub(crate) type Around = (Option<(Vec<u8>, usize)>, Option<Vec<u8>>);
