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
use std::collections::HashMap;
use std::collections::hash_map::Entry::{Occupied, Vacant};
use std::ops::Range;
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

/// Work of this thread, for tests that state what a job costs.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Work {
    pub(crate) keys_encoded: usize,
    pub(crate) page_bytes_copied: usize,
    /// Fences or records whose key was read to choose cuts.
    pub(crate) samples: usize,
    /// Fences whose weight was looked at for that.
    pub(crate) probes: usize,
}
#[cfg(test)]
thread_local! {
    static WORK: std::cell::Cell<Work> = std::cell::Cell::default();
}
#[cfg(test)]
pub(crate) fn worked(add: impl FnOnce(&mut Work)) -> Work {
    WORK.with(|cell| {
        let mut work = cell.get();
        add(&mut work);
        cell.set(work);
        work
    })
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
    pub(crate) fn stored(&self, seen: &mut std::collections::HashSet<usize>) -> usize {
        self.data.len()
            + self.heads.len()
            + self.last.len()
            + std::mem::size_of_val(&*self.index)
            + self
                .sources
                .iter()
                .filter(|s| seen.insert(s.identity().1))
                .map(Source::backing_bytes)
                .sum::<usize>()
    }

    pub(crate) fn sources(&self) -> usize {
        self.sources.len()
    }
    pub(crate) fn range(&self) -> Option<(&[u8], &[u8])> {
        Some((self.head(self.index.first()?), &self.last))
    }
    /// Raw bytes within a span, give or take a group at either end.
    fn weight_in(&self, span: Span<'_>) -> u64 {
        span.hi.map_or(self.weight, |hi| self.weight_below(hi)) - self.weight_below(span.lo)
    }
}

/// The keys from `lo` up to but excluding `hi`. All of them by default.
#[derive(Clone, Copy, Default)]
pub(crate) struct Span<'a> {
    pub(crate) lo: &'a [u8],
    pub(crate) hi: Option<&'a [u8]>,
}

/// One output file of a merge. Its sources are numbered on first use, once
/// even if two inputs share one, and `used` holds the pages it refers to in
/// each.
struct Output {
    keys: Encoder,
    mapping: Vec<Vec<Option<u16>>>,
    shared: HashMap<(usize, usize), u16>,
    sources: Vec<Source>,
    used: Vec<Range<usize>>,
}
impl Output {
    fn new(inputs: &[Stream], rows: usize) -> Self {
        Self {
            keys: Encoder::new(rows, inputs.iter().map(|r| r.base).min().unwrap_or(0)),
            mapping: inputs.iter().map(|r| vec![None; r.sources.len()]).collect(),
            shared: HashMap::new(),
            sources: Vec::new(),
            used: Vec::new(),
        }
    }
    fn add(
        &mut self,
        inputs: &[Stream],
        input: usize,
        key: &[u8],
        mut m: Meta,
    ) -> Result<(), BuildError> {
        if m.bytes() > 0 {
            let dst = &mut self.mapping[input][m.source()];
            let id = if let Some(id) = *dst {
                id
            } else {
                let source = &inputs[input].sources[m.source()];
                let next = self.sources.len();
                let id = match self.shared.entry(source.identity()) {
                    Occupied(known) => *known.get(),
                    Vacant(free) => {
                        let id = u16::try_from(next).map_err(|_| BuildError::RunFull)?;
                        self.sources.push(source.clone());
                        self.used.push(m.page()..0);
                        *free.insert(id)
                    }
                };
                *dst = Some(id);
                id
            };
            // Keys and pages of a source rise together.
            self.used[usize::from(id)].end = m.page() + 1;
            m.addr = (u32::from(id) << 16) | (m.addr & 0xffff);
        }
        self.keys.push(key, m)
    }
    fn finish(mut self, pool: &ChunkPool) -> Stream {
        values::pool_pages(pool, &mut self.sources, &self.used);
        self.keys.finish(pool, self.sources)
    }
}

/// A key-only merge of one span, in sorted files of about `target` raw
/// bytes. A file is the unit in which keys and values are freed, so narrow
/// files let a later job give memory back as it goes. Values are fetched
/// only to check duplicate copies. The caller knows which unselected inputs
/// may still contain a deleted key.
pub(crate) fn merge(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    target: u64,
    mut keep_delete: impl FnMut(&[u8]) -> bool,
) -> Result<Vec<Stream>, Error> {
    let mut weight = 0;
    let mut rows = 0.0;
    for r in inputs {
        let part = r.weight_in(span);
        weight += part;
        rows += r.n as f64 * (part as f64 / r.weight.max(1) as f64);
    }
    // Share the span out evenly instead of leaving a short last file.
    let files = ((weight + target / 2) / target.max(1)).max(1);
    let rows = rows as usize / files as usize + 1;
    let limit = weight / files;
    let mut heads = Heads::new(inputs, span, false)?;
    let mut done = Vec::with_capacity(files as usize);
    let mut out = Output::new(inputs, rows);
    while let Some((key, input, m)) = heads.next(u64::MAX)? {
        if m.len == DELETE && !keep_delete(key) {
            continue;
        }
        if out.keys.weight >= limit && out.keys.weight > 0 && done.len() + 1 < files as usize {
            done.push(std::mem::replace(&mut out, Output::new(inputs, rows)).finish(pool));
        }
        out.add(inputs, input, key, m)?;
    }
    if out.keys.weight > 0 {
        done.push(out.finish(pool));
    }
    Ok(done)
}

/// Split only on overflow. Counting distinct winners keeps a version chain
/// together and guarantees both children are strictly smaller.
pub(crate) fn split_full<T>(
    inputs: &[Stream],
    span: Span<'_>,
    build: &mut impl FnMut(Span<'_>) -> Result<Vec<T>, Error>,
) -> Result<Vec<T>, Error> {
    match build(span) {
        Err(Error::Build(BuildError::RunFull)) => (),
        other => return other,
    }
    let mut heads = Heads::new(inputs, span, false)?;
    let mut count = 0;
    while heads.next(u64::MAX)?.is_some() {
        count += 1;
    }
    if count < 2 {
        return Err(BuildError::RunFull.into());
    }
    let mut heads = Heads::new(inputs, span, false)?;
    for _ in 0..count / 2 {
        heads.next(u64::MAX)?;
    }
    let mid = heads.next(u64::MAX)?.unwrap().0.to_vec();
    let mut left = split_full(
        inputs,
        Span {
            hi: Some(&mid),
            ..span
        },
        build,
    )?;
    left.extend(split_full(inputs, Span { lo: &mid, ..span }, build)?);
    Ok(left)
}

/// Borrowed key, input position and that input's local address.
type Entry<'a> = (&'a [u8], usize, Meta);

struct Head<'a> {
    input: usize,
    cursor: Cursor<'a>,
}
impl<'a> Head<'a> {
    /// The first key from `start` on in `runs[input]` or the files behind it.
    fn open(
        runs: &'a [Stream],
        mut input: usize,
        start: &[u8],
    ) -> Result<Option<Self>, CorruptRun> {
        loop {
            if let Some(cursor) = Cursor::seek(&runs[input], start)? {
                return Ok(Some(Self { input, cursor }));
            }
            if !continued(runs, input) {
                return Ok(None);
            }
            input += 1;
        }
    }
}

/// Whether the next input starts above this one, as files of one row do.
/// One position then reads both, which keeps the heap small.
fn continued(runs: &[Stream], input: usize) -> bool {
    let next = runs.get(input + 1).and_then(|r| r.range());
    let this = runs[input].range();
    next.zip(this).is_some_and(|(next, this)| this.1 < next.0)
}

/// Only the minimum moves, so the heap needs just a sift down.
struct Heads<'a> {
    active: Vec<Head<'a>>,
    runs: &'a [Stream],
    end: Option<&'a [u8]>,
    key: Vec<u8>,
    copies: [Decoder; 2],
}
impl<'a> Heads<'a> {
    fn new(runs: &'a [Stream], span: Span<'a>, point: bool) -> Result<Self, Error> {
        let mut active = Vec::with_capacity(runs.len());
        let hash = point.then(|| super::filter::hash(span.lo));
        for (input, run) in runs.iter().enumerate() {
            if let Some(hash) = hash {
                if run.filter.as_ref().is_none_or(|f| f.may_contain(hash))
                    && let Some(cursor) = Cursor::seek(run, span.lo)?
                    && cursor.key == span.lo
                {
                    active.push(Head { input, cursor });
                }
            } else if input == 0 || !continued(runs, input - 1) {
                active.extend(Head::open(runs, input, span.lo)?);
            }
        }
        let mut heads = Self {
            active,
            runs,
            end: span.hi,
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
            let input = self.active[i].input;
            let next = if continued(self.runs, input) {
                Head::open(self.runs, input + 1, &[])?
            } else {
                None
            };
            if let Some(next) = next {
                self.active[i] = next;
            } else {
                self.active.swap_remove(i);
            }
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
            let key = self.active[i].cursor.key.as_slice();
            if self.end.is_some_and(|end| key >= end) {
                break;
            }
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
    pub(crate) fn new(runs: &'a [Stream], start: &'a [u8], at: u64) -> Result<Self, Error> {
        Ok(Self {
            heads: Heads::new(
                runs,
                Span {
                    lo: start,
                    hi: None,
                },
                false,
            )?,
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
        let mut heads = Heads::new(runs, Span { lo: key, hi: None }, true)?;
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
        Self::seek_before(file, start, file.n)
    }
    /// Reads only the rows before `end`.
    pub(crate) fn seek_before(
        file: &'a Stream,
        start: &[u8],
        end: usize,
    ) -> Result<Option<Self>, CorruptRun> {
        Self::seek_with(file, start, end, &mut Vec::new())
    }
    pub(crate) fn seek_with(
        file: &'a Stream,
        start: &[u8],
        end: usize,
        spare: &mut Vec<u8>,
    ) -> Result<Option<Self>, CorruptRun> {
        let Some(mut cursor) = Cursor::seek_with(file, start, spare)? else {
            return Ok(None);
        };
        if cursor.row > end {
            *spare = cursor.key;
            return Ok(None);
        }
        cursor.end = end;
        Ok(Some(Self(file, cursor)))
    }
    pub(crate) fn take_key(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.1.key)
    }
    pub(crate) fn head(&self) -> (&[u8], u64, bool) {
        (&self.1.key, self.1.meta.seq, self.1.meta.len == DELETE)
    }
    pub(crate) fn weight(&self) -> u64 {
        (self.1.key.len() + self.1.meta.bytes() + crate::run::RECORD_INPUT_OVERHEAD) as u64
    }
    #[cfg(test)]
    pub(crate) fn allocation(&self) -> (std::sync::Weak<dyn Send + Sync>, usize, usize) {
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
    pub(crate) fn begin_scan(&mut self) {
        self.0.begin_scan();
    }
    pub(crate) fn load(&mut self, pos: &Position<'_>) -> Result<Value<'_>, CorruptRun> {
        self.0.value(std::slice::from_ref(pos.0), 0, pos.1.meta)
    }
    pub(crate) fn retained_bytes(&self) -> usize {
        self.0.retained_bytes()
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

#[cfg(test)]
impl Keys {
    pub(crate) fn held(&self) -> usize {
        self.charge.bytes()
    }
    pub(crate) fn damage_value(&mut self) {
        self.sources[0].damage();
    }
}
