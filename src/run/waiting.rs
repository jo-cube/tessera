//! Immutable key runs and the value pages they address.
//!
//! A flush emits the winner of each key in order. Inputs are oldest
//! first, with disjoint files of one row adjacent. On a tie the larger
//! input position wins. Snapshots pin the original inputs. Only a job
//! with complete coverage may discard a deletion.
//!
//! Source numbers are local to a run. Merging assigns a new number on
//! first use, so an obsolete source costs nothing in the output.
//! A full table is a job boundary, never a wrapping identifier.

pub(crate) mod gather;
mod keys;
pub(crate) mod persist;
#[cfg(test)]
mod tests;
pub(crate) mod values;

use super::{Codec, CorruptRun, ReadError, RunCorruption, dictionary::SharedDictionary};
use crate::block::{BuildError, Record, Value, cmp_internal};
use crate::chunk::ChunkPool;
use crate::ledger::{Account, Charge};
use keys::{Cursor, Encoder, InlineKey, key_head};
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
// A four-byte value fits in the address itself. So does either half of
// an eight-byte value if the other half is all zeroes.
const WORD: u32 = DELETE - 1;
const LOW: u32 = DELETE - 2;
const HIGH: u32 = DELETE - 3;
#[derive(Default, Clone, Copy)]
struct Meta {
    #[cfg(test)]
    seq: u64,
    addr: u32,
    len: u32,
}
impl Meta {
    fn sequence(self) -> u64 {
        #[cfg(test)]
        {
            self.seq
        }
        #[cfg(not(test))]
        {
            0
        }
    }

    fn source(self) -> usize {
        (self.addr >> 16) as usize
    }
    fn page(self) -> usize {
        (self.addr as u16 >> values::SLOT_BITS) as usize
    }
    fn slot(self) -> usize {
        self.addr as usize & (values::SLOTS - 1)
    }
    fn bytes(self) -> usize {
        match self.len {
            DELETE => 0,
            WORD => 4,
            LOW | HIGH => 8,
            len => len as usize,
        }
    }
    fn has_page(self) -> bool {
        self.len > 0 && self.len < HIGH
    }
    fn embed(&mut self, bytes: &[u8]) -> bool {
        let (tag, word) = match bytes {
            [a, b, c, d] => (WORD, [*a, *b, *c, *d]),
            [a, b, c, d, 0, 0, 0, 0] => (LOW, [*a, *b, *c, *d]),
            [0, 0, 0, 0, a, b, c, d] => (HIGH, [*a, *b, *c, *d]),
            _ => return false,
        };
        self.len = tag;
        self.addr = u32::from_le_bytes(word);
        true
    }
}

/// Sparse index and immutable backing. The charge excludes separately
/// reference-counted source storage and prepared dictionaries.
pub(crate) struct Keys {
    disk: persist::Disk,
    pub(crate) n: usize,
    /// Raw bytes of all records.
    pub(crate) weight: u64,
    /// Outside the encoded file. Catalogs check the selected update
    /// against a model. Only standalone history fixtures order by it.
    #[cfg(test)]
    history: bool,
    #[cfg(test)]
    sequences: Vec<u64>,
    data: Box<[u8]>,
    index: Box<[keys::Restart]>,
    heads: Box<[u8]>,
    last: Box<[u8]>,
    filter: Option<super::filter::KeyFilter>,
    prefix: Option<Box<super::filter::RunPrefixFilter>>,
    sources: Vec<Source>,
    charge: Charge,
}
/// Physical waiting allocations shared by key runs and their bounded views.
#[derive(Default)]
pub(crate) struct Memory {
    pages: std::collections::HashSet<usize>,
    backings: std::collections::HashSet<usize>,
    pub(crate) held: usize,
    pub(crate) index: usize,
    pub(crate) filters: usize,
    pub(crate) prefixes: usize,
    pub(crate) frames: usize,
    pub(crate) blocks: usize,
    pub(crate) encoded: usize,
}

impl Keys {
    pub(crate) fn dictionaries(&self) -> impl Iterator<Item = &Arc<SharedDictionary>> {
        self.sources.iter().filter_map(Source::dictionary)
    }

    pub(crate) fn measure(&self, memory: &mut Memory) {
        let index = self.heads.len() + self.last.len() + std::mem::size_of_val(&*self.index);
        memory.index += index;
        memory.encoded += self.data.len();
        memory.filters += self.filter.as_ref().map_or(0, |f| f.bytes());
        memory.prefixes += self.prefix.as_ref().map_or(0, |f| f.filter().bytes());
        memory.held += self.charge.bytes() - self.data.len() - index;
        for source in &self.sources {
            let (pages, backing) = source.identity();
            if memory.pages.insert(pages) {
                let (bytes, blocks) = source.page_index();
                memory.held += bytes;
                memory.blocks += blocks;
            }
            if memory.backings.insert(backing) {
                memory.held += source.backing_charge() - source.backing_bytes();
                memory.frames += source.backing_bytes();
            }
        }
    }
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

    /// Fresh files own their page indexes and backings outright. The key
    /// charge includes filters, restart keys and at least four encoded
    /// bytes per record, even for empty values and deletions. Merged files
    /// can share sources and must not be charged again here.
    pub(crate) fn waiting_cost(&self) -> u64 {
        let pages: usize = self
            .sources
            .iter()
            .map(|s| s.page_index().0 + s.backing_charge())
            .sum();
        (self.charge.bytes() + pages) as u64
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
impl Span<'_> {
    /// Whether no key can lie within, as between two equal cuts.
    pub(crate) fn is_empty(self) -> bool {
        self.hi.is_some_and(|hi| hi <= self.lo)
    }
}

/// One output file of a merge. Its sources are numbered on first use, once
/// even if two inputs share one, and `used` holds the pages it refers to in
/// each.
struct Output {
    #[cfg(test)]
    history: bool,
    keys: Encoder,
    mapping: Vec<Vec<Option<u16>>>,
    shared: HashMap<(usize, usize), u16>,
    sources: Vec<Source>,
    used: Vec<Range<usize>>,
}
impl Output {
    fn new(inputs: &[Stream], rows: usize, prefix: crate::PrefixFilter) -> Self {
        Self {
            #[cfg(test)]
            history: inputs.first().is_some_and(|s| s.history),
            keys: Encoder::new(rows, prefix),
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
        if m.has_page() {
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
        let keys = self.keys.finish(pool, self.sources);
        #[cfg(test)]
        let keys = tests::with_history(keys, self.history);
        keys
    }
}

/// A key-only merge of one span, in sorted files of about `target` raw
/// bytes. A file is the unit in which keys and values are freed, so narrow
/// files let a later job give memory back as it goes. The caller knows
/// which unselected inputs may still contain a deleted key.
pub(crate) fn merge(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    target: u64,
    prefix: crate::PrefixFilter,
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
    let mut heads = Heads::new(inputs, span)?;
    let mut done = Vec::with_capacity(files as usize);
    let mut out = Output::new(inputs, rows, prefix);
    while let Some((key, input, m)) = heads.next()? {
        if m.len == DELETE && !keep_delete(key) {
            continue;
        }
        if out.keys.weight >= limit && out.keys.weight > 0 && done.len() + 1 < files as usize {
            done.push(std::mem::replace(&mut out, Output::new(inputs, rows, prefix)).finish(pool));
        }
        out.add(inputs, input, key, m)?;
    }
    if out.keys.weight > 0 {
        done.push(out.finish(pool));
    }
    Ok(done)
}

fn split_middle(winners: usize) -> Result<usize, BuildError> {
    if winners < 2 {
        return Err(BuildError::RunFull);
    }
    Ok(winners / 2)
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
    let mut heads = Heads::new(inputs, span)?;
    let mut count = 0;
    while heads.next()?.is_some() {
        count += 1;
    }
    drop(heads);
    let middle = split_middle(count)?;
    let mut heads = Heads::new(inputs, span)?;
    for _ in 0..middle {
        heads.next()?;
    }
    let mid = heads.next()?.unwrap().0.to_vec();
    drop(heads);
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

/// Tournament (loser) tree over active runs. Only the winner advances,
/// touching `u64` key prefixes in one cache line without moving cursors.
struct Heads<'a> {
    active: Vec<Option<Head<'a>>>,
    /// First 8 bytes of each active head in big-endian, or `u64::MAX` when exhausted.
    prefixes: Vec<u64>,
    /// `tree[0]` is the winning slot; `tree[1..k]` holds each internal node's loser.
    tree: Vec<u32>,
    runs: &'a [Stream],
    end: Option<&'a [u8]>,
    end_head: u64,
    key: InlineKey,
    #[cfg(test)]
    history: tests::History,
}
impl<'a> Heads<'a> {
    fn new(runs: &'a [Stream], span: Span<'a>) -> Result<Self, Error> {
        let mut active = Vec::with_capacity(runs.len().clamp(1, 4));
        for input in 0..runs.len() {
            if (input == 0 || !continued(runs, input - 1))
                && let Some(head) = Head::open(runs, input, span.lo)?
            {
                active.push(Some(head));
            }
        }
        let k = active.len().next_power_of_two();
        active.resize_with(k, || None);
        let prefixes = active
            .iter()
            .map(|head| head.as_ref().map_or(u64::MAX, |h| h.cursor.key.head()))
            .collect();
        let mut heads = Self {
            active,
            prefixes,
            tree: vec![0; k],
            runs,
            end: span.hi,
            end_head: span.hi.map_or(u64::MAX, key_head),
            key: InlineKey::default(),
            #[cfg(test)]
            history: tests::History::default(),
        };
        if k > 1 {
            let mut winners = vec![0u32; 2 * k];
            for i in 0..k {
                winners[k + i] = i as u32;
            }
            for node in (1..k).rev() {
                let l = winners[2 * node];
                let r = winners[2 * node + 1];
                if heads.before(l as usize, r as usize) {
                    winners[node] = l;
                    heads.tree[node] = r;
                } else {
                    winners[node] = r;
                    heads.tree[node] = l;
                }
            }
            heads.tree[0] = winners[1];
        }
        Ok(heads)
    }

    #[inline(always)]
    fn before(&self, a: usize, b: usize) -> bool {
        let pa = self.prefixes[a];
        let pb = self.prefixes[b];
        if pa != pb {
            return pa < pb;
        }
        self.before_slow(a, b)
    }

    #[cold]
    fn before_slow(&self, a: usize, b: usize) -> bool {
        match (&self.active[a], &self.active[b]) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(a), Some(b)) => {
                let order = a.cursor.key.as_slice().cmp(b.cursor.key.as_slice());
                #[cfg(test)]
                let order = if self.runs[a.input].history {
                    order.then_with(|| b.cursor.meta.seq.cmp(&a.cursor.meta.seq))
                } else {
                    order
                };
                order.then(b.input.cmp(&a.input)).is_lt()
            }
        }
    }

    #[inline]
    fn advance_winner(&mut self) -> Result<(), CorruptRun> {
        let w = self.tree[0] as usize;
        let head = self.active[w].as_mut().unwrap();
        if head.cursor.step()? {
            self.prefixes[w] = head.cursor.key.head();
        } else {
            let input = head.input;
            let next = if continued(self.runs, input) {
                Head::open(self.runs, input + 1, &[])?
            } else {
                None
            };
            if let Some(next) = next {
                self.prefixes[w] = next.cursor.key.head();
                self.active[w] = Some(next);
            } else {
                self.prefixes[w] = u64::MAX;
                self.active[w] = None;
            }
        }
        if self.tree.len() > 1 {
            let mut winner = w as u32;
            let mut wp = self.prefixes[w];
            let mut node = (w + self.tree.len()) >> 1;
            while node > 0 {
                let challenger = self.tree[node];
                let cp = self.prefixes[challenger as usize];
                let take = if cp != wp {
                    cp < wp
                } else {
                    self.before_slow(challenger as usize, winner as usize)
                };
                // Unconditional store lets the compiler emit branchless csel.
                let loser = if take { winner } else { challenger };
                winner = if take { challenger } else { winner };
                wp = if take { cp } else { wp };
                self.tree[node] = loser;
                node >>= 1;
            }
            self.tree[0] = winner;
        }
        Ok(())
    }

    #[inline]
    fn next(&mut self) -> Result<Option<Entry<'_>>, Error> {
        loop {
            let w = self.tree[0] as usize;
            let Some(first) = self.active[w].as_ref() else {
                return Ok(None);
            };
            let first_head = self.prefixes[w];
            if first_head >= self.end_head
                && self
                    .end
                    .is_some_and(|end| first.cursor.key.as_slice() >= end)
            {
                return Ok(None);
            }
            self.key.set_from(&first.cursor.key);
            let key_head = first_head;
            let mut winner = None;
            #[cfg(test)]
            self.history.begin();
            loop {
                let cur = self.tree[0] as usize;
                let head = self.active[cur].as_ref().unwrap();
                let m = head.cursor.meta;
                #[cfg(test)]
                let visible = !self.runs[head.input].history
                    || self.history.check(self.runs, head, &self.key)?;
                #[cfg(not(test))]
                let visible = true;
                if visible && winner.is_none() {
                    winner = Some((head.input, m));
                }
                self.advance_winner()?;
                let nxt = self.tree[0] as usize;
                if self.prefixes[nxt] != key_head
                    || self.active[nxt]
                        .as_ref()
                        .is_none_or(|h| h.cursor.key.as_slice() != self.key.as_slice())
                {
                    break;
                }
            }
            if let Some((input, m)) = winner {
                return Ok(Some((self.key.as_slice(), input, m)));
            }
        }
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
            cursor.key.return_spare(spare);
            return Ok(None);
        }
        cursor.end = end;
        Ok(Some(Self(file, cursor)))
    }
    pub(crate) fn take_key(&mut self) -> Vec<u8> {
        self.1.key.take_vec()
    }
    pub(crate) fn head(&self) -> (&[u8], u64, bool) {
        (
            &self.1.key,
            self.1.meta.sequence(),
            self.1.meta.len == DELETE,
        )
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
        m.has_page()
            .then(|| (self.0.sources[m.source()].id(), m.page()))
    }

    pub(crate) fn advance(&mut self) -> Result<bool, CorruptRun> {
        self.1.step()
    }
}

/// Lifetime counters survive resets of the per-scan page cache.
#[cfg(any(test, feature = "diagnostics"))]
#[derive(Default)]
pub(crate) struct PageWork {
    pub(crate) loads: u64,
    pub(crate) decoded: u64,
    pub(crate) crc: u64,
}

#[derive(Default)]
pub(crate) struct Values(Decoder);
impl Values {
    pub(crate) fn limit_gather(&mut self, bytes: usize) {
        self.0.gather_bytes = Some(bytes);
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn work(&self) -> &PageWork {
        &self.0.work
    }
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn context_bytes(&self) -> usize {
        self.0.decoder.context_bytes()
    }
    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn capacity(&self) -> usize {
        self.0.capacity()
    }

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
    #[cfg(test)]
    pub(crate) fn loads(&self) -> usize {
        self.0.loads
    }
    pub(crate) fn release_cache(&mut self, charge: &mut Option<Charge>) {
        self.0.release_cache(charge);
    }
}

impl Keys {
    pub(crate) fn excludes_prefix(&self, probe: &super::PrefixProbe) -> bool {
        self.prefix
            .as_ref()
            .is_some_and(|filter| filter.excludes(probe))
    }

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
    /// Damages the first page of values and returns whether there is one.
    pub(crate) fn damage_value(&mut self) -> bool {
        self.sources
            .first_mut()
            .map(values::Source::damage)
            .is_some()
    }
}
