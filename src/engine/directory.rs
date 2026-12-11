//! Immutable read indexes shared by lookups, scans and snapshots.
//!
//! Level 0 has a shared interval index for point reads and a persistent
//! catalog of disjoint per-flush lists for scans. Each deeper level is one
//! sorted, disjoint group. Publication copies changed paths and O(levels)
//! descriptors; it never repartitions level 0 or walks unchanged runs.
//!
//! A point read visits only containing L0 entries and at most one candidate
//! per deeper level. Relative to the whole-set greedy group count, at most
//! one extra candidate per deeper level is visited; range rejection precedes
//! filters and decoding. Scans merge one lazy input per flush or deeper
//! level. Unopened runs decode nothing before their range reaches the merge.
//!
//! Directory ranks are scan order: flush tag then key in L0, followed by
//! deeper groups ranked by descending sequence bound and first key. Lookup
//! traversal need not follow rank order; conflict pairs are normalized.
//! A publication that changes the run set has a fresh cache generation; a
//! level-only move keeps the old one. Snapshots keep their roots.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{
    Levels, NOT_EMPTY, SharedRun,
    level0::{FlushGroup, GroupRank, Level0Index},
    pages::{Iter, Pages},
};
use crate::run::{LookupQueue, LookupSource, Run, RunList};

#[cfg(test)]
mod tests;

pub(super) struct RunDirectory {
    level0: Level0Index,
    groups: Box<[Group]>,
    generation: u64,
    #[cfg(test)]
    greedy: bool,
}

fn next_generation() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, Debug)]
struct Group {
    max_seq: u64,
    start: usize,
    end: usize,
    members: Pages<SharedRun>,
}

impl Group {
    fn candidate(&self, key: &[u8], check: &mut impl FnMut()) -> Option<(usize, &Run<Vec<u8>>)> {
        check();
        if self.members.first().unwrap().run.key_range().unwrap().min > key {
            return None;
        }
        check();
        if self.members.last().unwrap().run.key_range().unwrap().max < key {
            return None;
        }
        let at = if self.members.len() == 1 {
            0
        } else {
            self.members.partition_point(|run| {
                check();
                run.run.key_range().expect(NOT_EMPTY).max < key
            })
        };
        let run = &self.members.get(at)?.run;
        check();
        (run.key_range().expect(NOT_EMPTY).min <= key).then_some((self.start + at, run))
    }
}

impl RunDirectory {
    pub(super) fn empty() -> Self {
        Self::assemble(Level0Index::default(), &[], true)
    }

    /// Whole-set greedy partition, also used to validate recovered copies.
    pub(super) fn build<'a>(runs: impl IntoIterator<Item = &'a SharedRun>) -> Self {
        let runs: Vec<_> = runs.into_iter().cloned().collect();
        Self::assemble(Level0Index::default(), &Self::partition(&runs), true)
    }

    pub(super) fn from_levels(levels: &Levels) -> Self {
        Self::assemble(levels.level0().index().clone(), levels.deeper(), false)
    }

    /// Relabeling changes index layout but preserves the published run set.
    pub(super) fn relabeled(levels: &Levels, old: &Self) -> Self {
        let mut directory = Self::from_levels(levels);
        directory.generation = old.generation;
        directory
    }

    fn partition(runs: &[SharedRun]) -> Vec<Pages<SharedRun>> {
        super::pages::note(runs.len());
        let mut order: Vec<usize> = (0..runs.len()).collect();
        let range = |index: usize| runs[index].run.key_range().expect(NOT_EMPTY);
        order.sort_by(|&a, &b| {
            let (a_range, b_range) = (range(a), range(b));
            (a_range.min, a_range.max, a).cmp(&(b_range.min, b_range.max, b))
        });

        // Groups as lists of run indices, and a min-heap of each group's
        // largest key. Placing a run in the group that ends lowest keeps the
        // others free for runs that start lower; any group ending below the
        // run's smallest key would do as well.
        let mut members: Vec<Vec<usize>> = Vec::new();
        let mut ends: BinaryHeap<Reverse<(&[u8], usize)>> = BinaryHeap::new();
        for index in order {
            let run_range = range(index);
            let group = match ends.peek() {
                Some(&Reverse((end, group))) if end < run_range.min => {
                    ends.pop();
                    group
                }
                _ => {
                    members.push(Vec::new());
                    members.len() - 1
                }
            };
            members[group].push(index);
            ends.push(Reverse((run_range.max, group)));
        }
        drop(ends);

        members
            .into_iter()
            .map(|indices| indices.into_iter().map(|i| runs[i].clone()).collect())
            .collect()
    }

    fn assemble(level0: Level0Index, roots: &[Pages<SharedRun>], _greedy: bool) -> Self {
        let mut groups: Vec<_> = roots
            .iter()
            .filter(|runs| !runs.is_empty())
            .map(|runs| Group {
                max_seq: runs.max_seq(),
                start: 0,
                end: 0,
                members: runs.clone(),
            })
            .collect();
        groups.sort_by(|a, b| {
            b.max_seq.cmp(&a.max_seq).then_with(|| {
                a.members[0]
                    .run
                    .key_range()
                    .unwrap()
                    .min
                    .cmp(b.members[0].run.key_range().unwrap().min)
            })
        });
        let mut end = level0.groups.weight();
        for group in &mut groups {
            group.start = end;
            end += group.members.len();
            group.end = end;
        }
        Self {
            groups: groups.into(),
            level0,
            generation: next_generation(),
            #[cfg(test)]
            greedy: _greedy,
        }
    }
    pub(super) fn generation(&self) -> u64 {
        self.generation
    }
    #[cfg(test)]
    pub(super) fn runs(&self) -> Vec<SharedRun> {
        self.scan_slices()
            .flat_map(|(_, _, runs)| runs.iter().cloned())
            .collect()
    }
    pub(super) fn len(&self) -> usize {
        self.groups
            .last()
            .map_or(self.level0.groups.weight(), |g| g.end)
    }
    pub(super) fn group_count(&self) -> usize {
        self.level0.groups.len() + self.groups.len()
    }
    pub(super) fn max_seq(&self) -> u64 {
        self.level0
            .intervals
            .max_seq()
            .max(self.groups.first().map_or(0, |group| group.max_seq))
    }

    /// Requested reachable page/array payloads, excluding runs, Arc control
    /// words, allocator rounding and the outer directory. Each version counts
    /// its shared pages in its standalone footprint. Summing versions is not
    /// physical memory usage: each page charges its own allocation through final
    /// drop. Catalog pages include their nested run-list pages once; cached
    /// boundary descriptors add references, not another payload charge.
    #[cfg(test)]
    pub(super) fn heap_bytes(&self) -> usize {
        size_of_val::<[Group]>(&self.groups)
            + self.level0.intervals.heap_bytes()
            + self.level0.groups.heap_bytes()
            + self.level0.ranked.heap_bytes()
            + self
                .groups
                .iter()
                .map(|g| g.members.heap_bytes())
                .sum::<usize>()
    }
    pub(super) fn lookup(&self) -> Lookup<'_> {
        Lookup {
            directory: self,
            started: false,
            #[cfg(test)]
            groups_visited: 0,
            #[cfg(test)]
            range_checks: 0,
        }
    }
    pub(super) fn groups(&self) -> impl ExactSizeIterator<Item = Range<usize>> + '_ {
        self.scan_slices()
            .map(|(_, start, runs)| start..start + runs.len())
    }
    pub(super) fn group_slices(&self) -> RankedSlices<'_> {
        RankedSlices {
            ranked: self.level0.ranked.iter().peekable(),
            deeper: self.groups.iter().peekable(),
            groups: &self.level0.groups,
        }
    }
    fn scan_slices(&self) -> GroupSlices<'_> {
        GroupSlices {
            level0: self.level0.groups.iter(),
            deeper: self.groups.iter(),
            base: 0,
        }
    }
}

pub(super) struct GroupSlices<'a> {
    level0: Iter<'a, FlushGroup>,
    deeper: std::slice::Iter<'a, Group>,
    base: usize,
}
impl<'a> Iterator for GroupSlices<'a> {
    type Item = (u64, usize, &'a Pages<SharedRun>);
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(group) = self.level0.next() {
            let base = self.base;
            self.base += group.runs.len();
            return Some((group.runs.max_seq(), base, &group.runs));
        }
        self.deeper.next().map(|g| (g.max_seq, g.start, &g.members))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.level0.len() + self.deeper.len();
        (len, Some(len))
    }
}
impl ExactSizeIterator for GroupSlices<'_> {}

/// Groups by descending sequence bound, retaining their canonical ranks.
pub(super) struct RankedSlices<'a> {
    ranked: std::iter::Peekable<Iter<'a, GroupRank>>,
    deeper: std::iter::Peekable<std::slice::Iter<'a, Group>>,
    groups: &'a Pages<FlushGroup>,
}
impl<'a> Iterator for RankedSlices<'a> {
    type Item = (u64, usize, &'a Pages<SharedRun>);
    fn next(&mut self) -> Option<Self::Item> {
        let l0_first = match (self.ranked.peek(), self.deeper.peek()) {
            (Some(a), Some(b)) => a.bound >= b.max_seq,
            (Some(_), None) => true,
            _ => false,
        };
        if l0_first {
            let rank = self.ranked.next().unwrap();
            let at = self.groups.partition_point(|group| group.tag < rank.tag);
            let group = &self.groups[at];
            return Some((rank.bound, self.groups.prefix_weight(at), &group.runs));
        }
        self.deeper.next().map(|g| (g.max_seq, g.start, &g.members))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.ranked.len() + self.deeper.len();
        (len, Some(len))
    }
}
impl ExactSizeIterator for RankedSlices<'_> {}

impl RunList for RunDirectory {
    fn run(&self, position: usize) -> &Run<Vec<u8>> {
        if position < self.level0.groups.weight() {
            let (group, offset) = self.level0.groups.by_weight(position);
            return &group.runs[offset].run;
        }
        let at = self.groups.partition_point(|g| g.end <= position);
        let group = &self.groups[at];
        &group.members[position - group.start].run
    }
}
impl fmt::Debug for RunDirectory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunDirectory")
            .field("runs", &self.len())
            .field("groups", &self.group_count())
            .finish()
    }
}

pub(super) struct Lookup<'d> {
    directory: &'d RunDirectory,
    started: bool,
    #[cfg(test)]
    groups_visited: usize,
    #[cfg(test)]
    range_checks: usize,
}
impl fmt::Debug for Lookup<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lookup")
            .field("started", &self.started)
            .finish()
    }
}
impl<'d> LookupSource<'d> for Lookup<'d> {
    type Run = &'d Run<Vec<u8>>;
    fn next_run(
        &mut self,
        key: &[u8],
        floor: Option<u64>,
        queue: &mut LookupQueue,
    ) -> Option<(usize, Self::Run)> {
        let directory = self.directory;
        let l0_len = directory.level0.intervals.len();
        if !self.started {
            self.started = true;
            queue.clear();
            if directory.len() == 1 {
                let run = directory.run(0);
                #[cfg(test)]
                {
                    self.groups_visited += 1;
                }
                let range = run.key_range().expect(NOT_EMPTY);
                #[cfg(test)]
                {
                    self.range_checks += 1;
                }
                if range.min > key {
                    return None;
                }
                #[cfg(test)]
                {
                    self.range_checks += 1;
                }
                if key > range.max {
                    return None;
                }
                return floor
                    .is_none_or(|seq| run.max_seq() >= seq)
                    .then_some((0, run));
            }
            if l0_len == 0 && directory.groups.len() == 1 {
                let group = &directory.groups[0];
                #[cfg(test)]
                {
                    self.groups_visited += 1;
                }
                if floor.is_some_and(|seq| group.max_seq < seq) {
                    return None;
                }
                return group.candidate(key, &mut || {
                    #[cfg(test)]
                    {
                        self.range_checks += 1;
                    }
                });
            }
            if l0_len > 0 {
                queue.push((directory.level0.intervals.max_seq(), 0, l0_len));
            }
            for group in &directory.groups {
                if floor.is_some_and(|seq| group.max_seq < seq) {
                    break;
                }
                #[cfg(test)]
                {
                    self.groups_visited += 1;
                }
                if let Some((position, run)) = group.candidate(key, &mut || {
                    #[cfg(test)]
                    {
                        self.range_checks += 1;
                    }
                }) {
                    queue.push((run.max_seq(), position, position));
                }
            }
        }
        while let Some((bound, start, end)) = queue.pop() {
            if floor.is_some_and(|seq| bound < seq) {
                queue.clear();
                return None;
            }
            if start == end {
                if start < l0_len {
                    let interval = &directory.level0.intervals[start];
                    #[cfg(test)]
                    {
                        self.groups_visited += 1;
                    }
                    return Some((directory.level0.position(interval), &interval.run.run));
                }
                return Some((start, directory.run(start)));
            }
            directory
                .level0
                .intervals
                .expand_intervals(start, end, key, floor, queue, &mut || {
                    #[cfg(test)]
                    {
                        self.range_checks += 1;
                    }
                });
        }
        None
    }
}
