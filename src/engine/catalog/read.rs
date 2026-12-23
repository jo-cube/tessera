//! Read only the pinned picture. A point hit, including a deletion,
//! decides the result. A scan lends its winning head separately from
//! loading its record so a table can hide it without fetching a value.
use super::super::read::End;
use super::*;
use crate::block::{Record, Version};
use crate::run::{CorruptRun, LookupWorkspace, MergeCursor, MergeWorkspace, RunList};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use waiting::{Position, Values};

#[derive(Default)]
pub(in crate::engine) struct Point {
    packed: LookupWorkspace,
    waiting: Values,
    key: Vec<u8>,
    #[cfg(test)]
    pub(super) rows: usize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) filters: usize,
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) false_positives: usize,
}

impl Point {
    #[cfg(any(test, feature = "diagnostics"))]
    pub(in crate::engine) fn count(&self, total: &mut super::super::read::ReaderCounters) {
        total.add_pages(&self.waiting);
        total.blocks_loaded += self.packed.blocks_loaded();
        total.values_loaded += self.packed.values_loaded();
        total.decoded_bytes += self.packed.decoded_bytes();
        total.capacity += self.packed.capacity();
        total.context_bytes += self.packed.context_bytes();
        total.filter_probes += self.filters as u64;
        total.filter_false_positives += self.false_positives as u64;
        #[cfg(feature = "diagnostics")]
        {
            total.crc_bytes += self.packed.crc_bytes();
        }
    }

    pub(in crate::engine) fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.key.capacity()
            + self.packed.retained_bytes()
            + self.waiting.retained_bytes()
    }

    pub(in crate::engine) fn trim(&mut self, limit: usize) {
        self.packed.trim(limit);
        if self.key.capacity() > limit {
            self.key = Vec::new();
        }
        if self.waiting.retained_bytes() > limit {
            self.waiting = Values::default();
        }
    }

    #[cfg(test)]
    pub(in crate::engine) fn get<'a>(
        &'a mut self,
        picture: &'a Picture,
        key: &[u8],
    ) -> Result<Option<Version<'a>>, CorruptRun> {
        self.lookup(picture, key, None)
    }

    pub(in crate::engine) fn lookup<'a>(
        &'a mut self,
        picture: &'a Picture,
        key: &[u8],
        cache: Option<&crate::run::BlockCache>,
    ) -> Result<Option<Version<'a>>, CorruptRun> {
        let mut hash = None;
        for (rank, row) in picture.rows.iter().enumerate().rev() {
            #[cfg(test)]
            {
                self.rows += 1;
            }
            let Some(file) = row.at_or_after(key).filter(|f| f.bounds().0 <= key) else {
                continue;
            };
            match &file.data {
                Data::Waiting(s) => {
                    let probe = s.filter_matches(&mut hash, key);
                    #[cfg(any(test, feature = "diagnostics"))]
                    {
                        self.filters += usize::from(probe.is_some());
                    }
                    if probe == Some(false) {
                        continue;
                    }
                    if let Some(mut pos) = Position::seek_with(s, key, file.end(), &mut self.key)? {
                        self.key = pos.take_key();
                        if self.key == key {
                            self.waiting.reset();
                            return Ok(Some(Version {
                                seq: pos.head().1,
                                value: self.waiting.load(&pos)?,
                            }));
                        }
                    }
                    #[cfg(any(test, feature = "diagnostics"))]
                    {
                        self.false_positives += usize::from(probe.is_some());
                    }
                }
                Data::Packed(run) => {
                    let probe = run.filter_matches(&mut hash, key);
                    #[cfg(any(test, feature = "diagnostics"))]
                    {
                        self.filters += usize::from(probe.is_some());
                    }
                    if probe == Some(false) {
                        continue;
                    }
                    // A filtered stripe can interrupt a walk through the
                    // bottom block on every other key. Keep that block in
                    // the first slot while probing newer stripes.
                    let slot = usize::from(rank != 0);
                    if let Some((_seq, found)) = self.packed.get(run.view(), key, slot, cache)? {
                        return Ok(Some(Version {
                            #[cfg(test)]
                            seq: run.original(key),
                            #[cfg(not(test))]
                            seq: _seq,
                            value: self.packed.value(found),
                        }));
                    }
                    #[cfg(any(test, feature = "diagnostics"))]
                    {
                        self.false_positives += usize::from(probe.is_some());
                    }
                }
            }
        }
        Ok(None)
    }
    #[cfg(test)]
    pub(super) fn loads(&self) -> (u64, usize) {
        (self.packed.blocks_loaded(), self.waiting.loads())
    }
}

impl std::fmt::Debug for Picture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.rows.iter().map(|r| r.id))
            .finish()
    }
}
impl RunList for Picture {
    fn run(&self, position: usize) -> &Packed {
        let row = &self.rows[self.rows.partition_point(|r| r.start <= position) - 1];
        row.files[position - row.start].run()
    }
}

struct Head<'a> {
    row: &'a Row,
    age: usize,
    file: usize,
    pos: Position<'a>,
}
impl Ord for Head<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .pos
            .head()
            .0
            .cmp(self.pos.head().0)
            .then(self.age.cmp(&other.age))
    }
}
impl PartialOrd for Head<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Head<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Head<'_> {}

impl<'a> Head<'a> {
    fn seek(
        spare: &mut Vec<u8>,
        row: &'a Row,
        age: usize,
        file: usize,
        (start, probe): (&[u8], Option<&crate::run::PrefixProbe>),
        end: End<'_>,
    ) -> Result<Option<Self>, CorruptRun> {
        let Some(held) = row.files.get(file) else {
            return Ok(None);
        };
        let (first, last) = held.bounds();
        let from = start.max(first);
        if !end.admits(from) {
            return Ok(None);
        }
        // An endpoint in bounds proves a match without a filter. Otherwise
        // a negative rules out this file and all later ones in this row.
        if let Some(probe) = probe
            && first < start
            && !end.admits(last)
            && held.keys().excludes_prefix(probe)
        {
            return Ok(None);
        }
        let Some(mut pos) = Position::seek_with(held.keys(), from, held.end(), spare)? else {
            return Ok(None);
        };
        if !end.admits(pos.head().0) {
            *spare = pos.take_key();
            return Ok(None);
        }
        Ok(Some(Self {
            row,
            age,
            file,
            pos,
        }))
    }

    fn step(&mut self, keys: &mut Vec<Vec<u8>>, end: End<'_>) -> Result<bool, CorruptRun> {
        if self.pos.advance()? {
            if end.admits(self.pos.head().0) {
                return Ok(true);
            }
            keys.push(self.pos.take_key());
            return Ok(false);
        }
        let mut spare = self.pos.take_key();
        if let Some(next) = Self::seek(
            &mut spare,
            self.row,
            self.age,
            self.file + 1,
            (&[], None),
            end,
        )? {
            *self = next;
            Ok(true)
        } else {
            keys.push(spare);
            Ok(false)
        }
    }
}

#[derive(Default)]
pub(in crate::engine) struct Scratch {
    packed: crate::run::Groups,
    groups: Vec<Range<usize>>,
    heads: Vec<Head<'static>>,
    keys: Vec<Vec<u8>>,
    values: Values,
    previous: Vec<u8>,
}

impl Scratch {
    #[cfg(any(test, feature = "diagnostics"))]
    pub(in crate::engine) fn count(&self, total: &mut super::super::read::ReaderCounters) {
        total.add_pages(&self.values);
    }

    pub(in crate::engine) fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self.packed.retained_bytes()
            + self.groups.capacity() * size_of::<Range<usize>>()
            + self.heads.capacity() * size_of::<Head<'static>>()
            + self.keys.capacity() * size_of::<Vec<u8>>()
            + self.keys.iter().map(Vec::capacity).sum::<usize>()
            + self.values.retained_bytes()
            + self.previous.capacity()
    }
}

pub(in crate::engine) struct Scan<'a> {
    #[cfg(test)]
    picture: &'a Picture,
    packed: MergeCursor<'a>,
    waiting: BinaryHeap<Head<'a>>,
    scratch: &'a mut Scratch,
    end: End<'a>,
    started: bool,
    from_waiting: bool,
    failure: Option<CorruptRun>,
}

impl<'a> Scan<'a> {
    pub(in crate::engine) fn new(
        picture: &'a Picture,
        start: &[u8],
        end: End<'a>,
        probe: Option<&crate::run::PrefixProbe>,
        workspace: &'a mut MergeWorkspace,
        scratch: &'a mut Scratch,
    ) -> Result<Self, CorruptRun> {
        let groups = &mut scratch.groups;
        groups.clear();
        let mut heads: Vec<Head<'a>> = std::mem::take(&mut scratch.heads);
        for (age, row) in picture.rows.iter().enumerate().rev() {
            if row.files.is_empty() {
                continue;
            }
            if row.form == Form::Waiting {
                let at = row.files.partition_point(|f| f.max_key() < start);
                let mut spare = scratch.keys.pop().unwrap_or_default();
                if let Some(head) = Head::seek(&mut spare, row, age, at, (start, probe), end)? {
                    heads.push(head);
                } else if spare.capacity() != 0 {
                    scratch.keys.push(spare);
                }
            } else {
                groups.push(row.start..row.start + row.files.len());
            }
        }
        if !heads.is_empty() {
            scratch.values.begin_scan();
        }
        let mut packed = MergeCursor::reuse(
            picture,
            groups.iter().cloned(),
            workspace,
            &mut scratch.packed,
        );
        match end {
            End::Prefix(prefix) => packed.seek_prefix(prefix, probe)?,
            End::Range(bound) => packed.seek_range(start, bound, probe)?,
        }
        Ok(Self {
            #[cfg(test)]
            picture,
            packed,
            waiting: heads.into(),
            scratch,
            end,
            started: false,
            from_waiting: false,
            failure: None,
        })
    }

    fn step(&mut self) -> Result<bool, CorruptRun> {
        // Files in one packed row are disjoint and all sequences are
        // zero. Once no waiting input remains, each key occurs once.
        // There is no need to copy it to suppress older versions.
        if self.scratch.groups.len() == 1 && self.waiting.is_empty() {
            return self.packed.advance();
        }
        if self.started {
            let key = &self.scratch.previous;
            while self.waiting.peek().is_some_and(|h| h.pos.head().0 == key) {
                let mut top = self.waiting.peek_mut().unwrap();
                if !top.step(&mut self.scratch.keys, self.end)? {
                    std::collections::binary_heap::PeekMut::pop(top);
                }
            }
            while self.packed.current_key().is_some_and(|(k, ..)| k == key) {
                self.packed.advance()?;
            }
        } else {
            self.packed.advance()?;
        }
        let waiting = self.waiting.peek().map(|h| h.pos.head());
        // A gather can finish ahead of an older waiting row. Its files
        // then follow that row's start in the packed concatenation.
        self.from_waiting = self.waiting.peek().is_some_and(|head| {
            self.packed
                .current_key()
                .is_none_or(|(p, ..)| match head.pos.head().0.cmp(p) {
                    Ordering::Less => true,
                    Ordering::Greater => false,
                    Ordering::Equal => self.packed.current_input().unwrap() < head.row.start,
                })
        });
        let next = if self.from_waiting {
            waiting
        } else {
            self.packed.current_key()
        };
        let Some((key, ..)) = next else {
            return Ok(false);
        };
        self.started = true;
        let prev = &mut self.scratch.previous;
        prev.clear();
        prev.extend_from_slice(key);
        Ok(true)
    }

    /// Includes tombstones. An error poisons this cursor, including a
    /// failure deferred until the caller requested the winning value.
    pub(in crate::engine) fn advance(&mut self) -> Result<bool, CorruptRun> {
        if let Some(e) = self.failure {
            return Err(e);
        }
        self.step().inspect_err(|&e| self.failure = Some(e))
    }
    pub(in crate::engine) fn head(&self) -> Option<(&[u8], u64, bool)> {
        if self.from_waiting {
            Some(self.waiting.peek()?.pos.head())
        } else {
            let head = self.packed.current_key()?;
            #[cfg(test)]
            let head = (
                head.0,
                self.picture
                    .run(self.packed.current_input()?)
                    .original(head.0),
                head.2,
            );
            Some(head)
        }
    }
    pub(in crate::engine) fn record(&mut self) -> Result<Record<'_>, CorruptRun> {
        if let Some(e) = self.failure {
            return Err(e);
        }
        if self.from_waiting {
            let pos = &self.waiting.peek().unwrap().pos;
            let (key, seq, _) = pos.head();
            let value = self
                .scratch
                .values
                .load(pos)
                .inspect_err(|&e| self.failure = Some(e))?;
            Ok(Record { key, seq, value })
        } else {
            #[cfg(test)]
            let seq = self.head().expect("positioned scan").1;
            let record = self
                .packed
                .current()
                .inspect_err(|&e| self.failure = Some(e))?
                .expect("positioned scan");
            #[cfg(test)]
            let record = Record { seq, ..record };
            Ok(record)
        }
    }
    #[cfg(test)]
    pub(super) fn page(&self) -> Option<(usize, usize)> {
        if !self.from_waiting {
            return None;
        }
        self.waiting.peek()?.pos.page()
    }
    #[cfg(test)]
    pub(super) fn pages(&self) -> usize {
        self.scratch.values.loads()
    }
}

impl Drop for Scan<'_> {
    fn drop(&mut self) {
        self.packed.recycle(&mut self.scratch.packed);
        let mut heads = std::mem::take(&mut self.waiting).into_vec();
        for mut head in heads.drain(..) {
            self.scratch.keys.push(head.pos.take_key());
        }
        self.scratch.heads = heads
            .into_iter()
            .map(|_| unreachable!("waiting heads were cleared"))
            .collect();
    }
}
