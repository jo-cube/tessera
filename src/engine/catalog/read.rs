//! Read only the pinned picture. A point hit, including a deletion,
//! decides the result. A scan lends its winning head separately from
//! loading its record so a table can hide it without fetching a value.
use super::*;
use crate::block::{Record, Version, cmp_internal};
use crate::run::{CorruptRun, LookupWorkspace, MergeCursor, MergeWorkspace, RunList};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::ops::Bound;
use waiting::{Position, Values};

#[derive(Default)]
pub(in crate::engine) struct Point {
    packed: LookupWorkspace,
    waiting: Values,
    #[cfg(test)]
    pub(super) rows: usize,
    #[cfg(test)]
    pub(super) filters: usize,
    #[cfg(test)]
    pub(super) false_positives: usize,
}

impl Point {
    pub(in crate::engine) fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.packed.retained_bytes() + self.waiting.retained_bytes()
    }

    pub(in crate::engine) fn trim(&mut self, limit: usize) {
        self.packed.trim(limit);
        if self.waiting.retained_bytes() > limit {
            self.waiting = Values::default();
        }
    }

    pub(in crate::engine) fn get<'a>(
        &'a mut self,
        picture: &'a Picture,
        key: &[u8],
    ) -> Result<Option<Version<'a>>, CorruptRun> {
        let mut hash = None;
        for row in picture.rows.iter().rev() {
            #[cfg(test)]
            {
                self.rows += 1;
            }
            let i = row.files.partition_point(|f| f.max_key() < key);
            let Some(file) = row.files.get(i).filter(|f| f.bounds().0 <= key) else {
                continue;
            };
            match &file.data {
                Data::Waiting(s) => {
                    let probe = s.filter_matches(&mut hash, key);
                    #[cfg(test)]
                    {
                        self.filters += usize::from(probe.is_some());
                    }
                    if probe == Some(false) {
                        continue;
                    }
                    if let Some(pos) = Position::seek(s, key)?
                        && pos.head().0 == key
                    {
                        self.waiting.reset();
                        return Ok(Some(Version {
                            seq: pos.head().1,
                            value: self.waiting.load(&pos)?,
                        }));
                    }
                }
                Data::Packed(run) => {
                    #[cfg(test)]
                    {
                        self.filters += usize::from(run.filter().is_some());
                    }
                    if run.excludes(key, &mut hash) {
                        continue;
                    }
                    if let Some((seq, found)) = self.packed.get(run.view(), key, 0, None)? {
                        return Ok(Some(Version {
                            seq,
                            value: self.packed.value(found),
                        }));
                    }
                    #[cfg(test)]
                    {
                        self.false_positives += usize::from(run.filter().is_some());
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
    file: usize,
    pos: Position<'a>,
}
impl Ord for Head<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        let (a, s, _) = self.pos.head();
        let (b, t, _) = other.pos.head();
        cmp_internal(b, t, a, s)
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
    fn seek(row: &'a Row, file: usize, start: &[u8]) -> Result<Option<Self>, CorruptRun> {
        let Some(held) = row.files.get(file) else {
            return Ok(None);
        };
        let start = start.max(held.bounds().0);
        let pos = Position::seek_before(held.keys(), start, held.end())?;
        Ok(pos.map(|pos| Self { row, file, pos }))
    }

    fn step(&mut self) -> Result<bool, CorruptRun> {
        if self.pos.advance()? {
            return Ok(true);
        }
        if let Some(next) = Self::seek(self.row, self.file + 1, &[])? {
            *self = next;
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

pub(in crate::engine) struct Scan<'a> {
    packed: MergeCursor<'a>,
    waiting: BinaryHeap<Head<'a>>,
    values: Values,
    previous: Option<Vec<u8>>,
    from_waiting: bool,
    failure: Option<CorruptRun>,
}

impl<'a> Scan<'a> {
    pub(in crate::engine) fn new(
        picture: &'a Picture,
        start: &[u8],
        workspace: &'a mut MergeWorkspace,
    ) -> Result<Self, CorruptRun> {
        let mut groups = vec![];
        let mut heads = vec![];
        for row in &picture.rows {
            if row.files.is_empty() {
                continue;
            }
            if row.form == Form::Waiting {
                let at = row.files.partition_point(|f| f.max_key() < start);
                heads.extend(Head::seek(row, at, start)?);
            } else {
                groups.push(row.start..row.start + row.files.len());
            }
        }
        let mut packed = MergeCursor::grouped(picture, groups, workspace);
        packed.seek_range(start, Bound::Unbounded, None)?;
        Ok(Self {
            packed,
            waiting: heads.into(),
            values: Values::scan(),
            previous: None,
            from_waiting: false,
            failure: None,
        })
    }

    fn step(&mut self) -> Result<bool, CorruptRun> {
        if let Some(key) = &self.previous {
            while self.waiting.peek().is_some_and(|h| h.pos.head().0 == key) {
                let mut top = self.waiting.peek_mut().unwrap();
                if !top.step()? {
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
        self.from_waiting = waiting.is_some_and(|(k, s, _)| {
            self.packed
                .current_key()
                .is_none_or(|(p, t, _)| cmp_internal(k, s, p, t).is_lt())
        });
        let next = if self.from_waiting {
            waiting
        } else {
            self.packed.current_key()
        };
        let Some((key, ..)) = next else {
            return Ok(false);
        };
        let prev = self.previous.get_or_insert_default();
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
            self.packed.current_key()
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
                .values
                .load(pos)
                .inspect_err(|&e| self.failure = Some(e))?;
            Ok(Record { key, seq, value })
        } else {
            Ok(self
                .packed
                .current()
                .inspect_err(|&e| self.failure = Some(e))?
                .expect("positioned scan"))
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
        self.values.loads()
    }
}
