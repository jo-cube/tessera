//! Immutable key runs and the value pages they address.
//!
//! A flush keeps internal order. Merges retain the newest version per key,
//! just as packed compaction does. A snapshot must keep its original inputs
//! before replacing them. Only a job with complete coverage may discard a
//! deletion or erase a sequence. Equal internal keys must agree even when
//! their payloads live in different dictionaries.
//!
//! Source numbers are local to a run. Merging assigns a new number on
//! first use, so an obsolete source costs nothing in the output.
//! A full table is a job boundary, never a wrapping identifier.

pub(crate) mod gather;
mod keys;
#[cfg(test)]
mod tests;
pub(crate) mod values;

use super::{
    Codec, CorruptRun, ReadError, RunCorruption, dictionary::SharedDictionary, logical::conflict,
};
use crate::block::{BuildError, Record, Value, Version, cmp_internal};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge};
use keys::{Cursor, Encoder};
use std::sync::Arc;
use values::{Decoder, Source};

pub(crate) type Stream = Arc<Keys>;

#[derive(Debug)]
pub(crate) enum Error {
    Build(BuildError),
    Read(ReadError),
}
impl From<BuildError> for Error {
    fn from(e: BuildError) -> Self {
        Self::Build(e)
    }
}
impl From<ReadError> for Error {
    fn from(e: ReadError) -> Self {
        Self::Read(e)
    }
}
impl From<CorruptRun> for Error {
    fn from(e: CorruptRun) -> Self {
        Self::Read(e.into())
    }
}
fn damaged(offset: usize) -> CorruptRun {
    CorruptRun {
        offset,
        kind: RunCorruption::InvalidFrame,
    }
}

const DELETE: u32 = u32::MAX;
#[derive(Default, Clone, Copy)]
struct Meta {
    seq: u64,
    addr: u32,
    len: u32,
}
impl Meta {
    fn source(self) -> usize {
        (self.addr >> 16) as usize
    }
    fn page(self) -> usize {
        (self.addr as u16 >> 5) as usize
    }
    fn slot(self) -> usize {
        (self.addr & 31) as usize
    }
    fn bytes(self) -> usize {
        if self.len == DELETE {
            0
        } else {
            self.len as usize
        }
    }
}

/// Sparse index and immutable backing. The charge excludes separately
/// reference-counted source storage and prepared dictionaries.
pub(crate) struct Keys {
    pub(crate) n: usize,
    /// Raw bytes of all records.
    pub(crate) weight: u64,
    base: u64,
    data: Box<[u8]>,
    index: Box<[keys::Restart]>,
    heads: Box<[u8]>,
    last: Box<[u8]>,
    filter: Option<super::filter::KeyFilter>,
    sources: Vec<Source>,
    charge: Charge,
}
impl Keys {
    pub(crate) fn sources(&self) -> usize {
        self.sources.len()
    }
    pub(crate) fn range(&self) -> Option<(&[u8], &[u8])> {
        Some((self.head(self.index.first()?), &self.last))
    }
}

/// A key-only merge. Values are fetched only to check duplicate copies.
/// The caller knows which unselected inputs may still contain a deleted key.
pub(crate) fn merge(
    pool: &ChunkPool,
    inputs: &[Stream],
    mut keep_delete: impl FnMut(&[u8]) -> bool,
) -> Result<Stream, Error> {
    let mut heads = Heads::new(inputs, &[], false)?;
    let mut out = Encoder::new(
        inputs.iter().map(|r| r.n).sum(),
        inputs.iter().map(|r| r.base).min().unwrap_or(0),
    );
    let mut mapping: Vec<_> = inputs.iter().map(|r| vec![None; r.sources.len()]).collect();
    let mut sources = Vec::new();
    while let Some((key, input, mut m)) = heads.next(u64::MAX)? {
        if m.len == DELETE && !keep_delete(key) {
            continue;
        }
        if m.bytes() > 0 {
            let dst = &mut mapping[input][m.source()];
            let id = if let Some(id) = *dst {
                id
            } else {
                let id = u16::try_from(sources.len()).map_err(|_| BuildError::RunFull)?;
                sources.push(inputs[input].sources[m.source()].clone());
                *dst = Some(id);
                id
            };
            m.addr = (u32::from(id) << 16) | (m.addr & 0xffff);
        }
        out.push(key, m)?;
    }
    values::pool_slices(pool, &mut sources);
    Ok(out.finish(pool, sources))
}

/// Borrowed key, input position and that input's local address.
type Entry<'a> = (&'a [u8], usize, Meta);

struct Head<'a> {
    input: usize,
    cursor: Cursor<'a>,
}

/// Only the minimum moves, so the heap needs just a sift down.
struct Heads<'a> {
    active: Vec<Head<'a>>,
    runs: &'a [Stream],
    key: Vec<u8>,
    copies: [Decoder; 2],
}
impl<'a> Heads<'a> {
    fn new(runs: &'a [Stream], start: &[u8], point: bool) -> Result<Self, Error> {
        let mut active = Vec::with_capacity(runs.len());
        let hash = point.then(|| super::filter::hash(start));
        for (input, run) in runs.iter().enumerate() {
            if hash.is_some_and(|h| run.filter.as_ref().is_some_and(|f| !f.may_contain(h))) {
                continue;
            }
            if let Some(cursor) = Cursor::seek(run, start)?
                && (!point || cursor.key == start)
            {
                active.push(Head { input, cursor });
            }
        }
        let mut heads = Self {
            active,
            runs,
            key: Vec::new(),
            copies: Default::default(),
        };
        for i in (0..heads.active.len() / 2).rev() {
            heads.sift(i);
        }
        Ok(heads)
    }
    fn advance(&mut self, i: usize) -> Result<(), CorruptRun> {
        if !self.active[i].cursor.step()? {
            self.active.swap_remove(i);
        }
        self.sift(i);
        Ok(())
    }
    fn sift(&mut self, mut i: usize) {
        let before = |a: &Head<'_>, b: &Head<'_>| {
            let (a, b) = (&a.cursor, &b.cursor);
            cmp_internal(&a.key, a.meta.seq, &b.key, b.meta.seq).is_lt()
        };
        while 2 * i + 1 < self.active.len() {
            let mut j = 2 * i + 1;
            if j + 1 < self.active.len() && before(&self.active[j + 1], &self.active[j]) {
                j += 1;
            }
            if !before(&self.active[j], &self.active[i]) {
                break;
            }
            self.active.swap(i, j);
            i = j;
        }
    }
    fn best(&self) -> Option<usize> {
        (!self.active.is_empty()).then_some(0)
    }
    /// Collapse identical copies before dropping older versions. Snapshot
    /// sequence filtering applies to the pinned input set only.
    fn next(&mut self, at: u64) -> Result<Option<Entry<'_>>, Error> {
        while let Some(i) = self.best() {
            self.key.clear();
            self.key.extend_from_slice(&self.active[i].cursor.key);
            let mut winner = None;
            let mut j = i;
            let mut previous: Option<(Meta, usize)> = None;
            loop {
                let m = self.active[j].cursor.meta;
                let input = self.active[j].input;
                if winner.is_none() && m.seq <= at {
                    winner = Some((input, m));
                }
                if let Some((last, k)) = previous
                    && last.seq == m.seq
                {
                    let [a, b] = &mut self.copies;
                    if a.value(self.runs, k, last)? != b.value(self.runs, input, m)? {
                        return Err(conflict(&self.key, m.seq, input.min(k), input.max(k)).into());
                    }
                }
                previous = Some((m, input));
                self.advance(j)?;
                let Some(next) = self.best() else { break };
                if self.active[next].cursor.key != self.key {
                    break;
                }
                j = next;
            }
            if let Some((input, m)) = winner {
                return Ok(Some((&self.key, input, m)));
            }
        }
        Ok(None)
    }
}

/// Ordered versions, including deletions so callers can combine packed inputs.
pub(crate) struct Scan<'a> {
    heads: Heads<'a>,
    at: u64,
    decoder: Decoder,
}
impl<'a> Scan<'a> {
    pub(crate) fn new(runs: &'a [Stream], start: &[u8], at: u64) -> Result<Self, Error> {
        Ok(Self {
            heads: Heads::new(runs, start, false)?,
            at,
            decoder: Decoder::scan(),
        })
    }
    pub(crate) fn next(&mut self) -> Result<Option<Record<'_>>, Error> {
        let Some((_, input, m)) = self.heads.next(self.at)? else {
            return Ok(None);
        };
        let value = self.decoder.value(self.heads.runs, input, m)?;
        Ok(Some(Record {
            key: &self.heads.key,
            seq: m.seq,
            value,
        }))
    }
}

#[derive(Default)]
pub(crate) struct Reader(Decoder);
impl Reader {
    pub(crate) fn get<'a>(
        &'a mut self,
        runs: &[Stream],
        key: &[u8],
        at: u64,
    ) -> Result<Option<Version<'a>>, Error> {
        let mut heads = Heads::new(runs, key, true)?;
        let Some((found, input, m)) = heads.next(at)? else {
            return Ok(None);
        };
        if found != key {
            return Ok(None);
        }
        self.0.reset();
        Ok(Some(Version {
            seq: m.seq,
            value: self.0.value(runs, input, m)?,
        }))
    }
}

/// A position in one file. Its value can wait until after arbitration
/// with other rows and the tables above them.
pub(crate) struct Position<'a>(&'a Stream, Cursor<'a>);
impl<'a> Position<'a> {
    pub(crate) fn seek(file: &'a Stream, start: &[u8]) -> Result<Option<Self>, CorruptRun> {
        Ok(Cursor::seek(file, start)?.map(|cursor| Self(file, cursor)))
    }
    pub(crate) fn head(&self) -> (&[u8], u64, bool) {
        (&self.1.key, self.1.meta.seq, self.1.meta.len == DELETE)
    }
    pub(crate) fn weight(&self) -> u64 {
        (self.1.key.len() + self.1.meta.bytes() + crate::run::RECORD_INPUT_OVERHEAD) as u64
    }
    #[cfg(test)]
    pub(crate) fn allocation(&self) -> (std::sync::Weak<dyn Send + Sync>, usize) {
        let m = self.1.meta;
        self.0.sources[m.source()].allocation(m.page())
    }

    #[cfg(test)]
    pub(crate) fn page(&self) -> Option<(usize, usize)> {
        let m = self.1.meta;
        (m.bytes() > 0).then(|| (self.0.sources[m.source()].id(), m.page()))
    }

    pub(crate) fn advance(&mut self) -> Result<bool, CorruptRun> {
        self.1.step()
    }
}

#[derive(Default)]
pub(crate) struct Values(Decoder);
impl Values {
    pub(crate) fn scan() -> Self {
        Self(Decoder::scan())
    }
    pub(crate) fn load(&mut self, pos: &Position<'_>) -> Result<Value<'_>, CorruptRun> {
        self.0.value(std::slice::from_ref(pos.0), 0, pos.1.meta)
    }
    pub(crate) fn reset(&mut self) {
        self.0.reset();
    }
    pub(crate) fn loads(&self) -> usize {
        self.0.loads
    }
}

impl Keys {
    pub(crate) fn filter_matches(&self, hash: &mut Option<u64>, key: &[u8]) -> Option<bool> {
        self.filter
            .as_ref()
            .map(|f| f.may_contain(*hash.get_or_insert_with(|| super::key_hash(key))))
    }
}

/// Splits a crossing file in one key pass. Separate compressed pages
/// at the first cut, including cuts between key-merge outputs. Later
/// splits share the same page allocations without copying their bytes.
pub(crate) fn partition(
    pool: &ChunkPool,
    file: &Stream,
    cuts: &[Vec<u8>],
) -> Result<Vec<(usize, Stream)>, Error> {
    if cuts.is_empty() {
        return Ok(vec![(0, file.clone())]);
    }
    let mut out = Vec::new();
    let Some(mut cursor) = Cursor::seek(file, &[])? else {
        return Ok(out);
    };
    let mut split: Vec<_> = (0..file.sources.len())
        .map(|_| values::Split::default())
        .collect();
    let mut mapping = vec![None; file.sources.len()];
    let mut more = true;
    while more {
        let at = cuts.partition_point(|k| k <= &cursor.key);
        let mut keys = Encoder::new(file.n / (cuts.len() + 1), file.base);
        let mut used = Vec::new();
        loop {
            let mut m = cursor.meta;
            if m.bytes() != 0 {
                let src = m.source();
                let dest = *mapping[src].get_or_insert_with(|| {
                    used.push(src);
                    used.len() - 1
                });
                split[src].include(pool, &file.sources[src], m.page())?;
                m.addr = ((dest as u32) << 16) | (m.addr & 0xffff);
            }
            keys.push(&cursor.key, m)?;
            more = cursor.step()?;
            if !more || cuts.get(at).is_some_and(|end| cursor.key >= *end) {
                break;
            }
        }
        let sources = used
            .into_iter()
            .map(|i| {
                mapping[i] = None;
                split[i].take(pool, &file.sources[i])
            })
            .collect();
        out.push((at, keys.finish(pool, sources)));
    }
    Ok(out)
}

#[cfg(test)]
impl Keys {
    pub(crate) fn damage_value(&mut self) {
        self.sources[0].damage();
    }
}
