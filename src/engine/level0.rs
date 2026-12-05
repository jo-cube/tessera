//! Level 0: its runs, their flushes and everything counted from them, kept
//! by one owner through a few named operations.
//!
//! The runs live once, in [`Level0Index`]: flushes in tag order, each
//! flush's runs disjoint and in key order. That sequence is publication
//! order, checkpoint order and catalog order at once. Readers share the
//! index's pages through the run directory: a flush's run list is one lazy
//! scan input, and the interval index offers point readers only runs
//! containing their key. Physical bytes, flush tickets and the tail run's
//! ticket count are kept beside the index and change only with it.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    NOT_EMPTY, SharedRun,
    backings::Backings,
    pages::{Entry, Pages},
};

#[derive(Clone, Debug)]
pub(super) struct Interval {
    pub(super) run: SharedRun,
    pub(super) tag: u64,
}

impl Entry for Interval {
    fn sequence(&self) -> u64 {
        self.run.run.max_seq()
    }
    fn touches(count: usize) {
        super::pages::note(count);
    }
    fn min_key(&self) -> &[u8] {
        self.run.run.key_range().expect(NOT_EMPTY).min
    }
    fn max_key(&self) -> &[u8] {
        self.run.run.key_range().expect(NOT_EMPTY).max
    }
}

fn compare(a: &SharedRun, a_tag: u64, b: &SharedRun, b_tag: u64) -> Ordering {
    let a_range = a.run.key_range().expect(NOT_EMPTY);
    let b_range = b.run.key_range().expect(NOT_EMPTY);
    (a_range.min, a_range.max, a.id, a_tag).cmp(&(b_range.min, b_range.max, b.id, b_tag))
}

#[derive(Clone, Debug)]
pub(super) struct FlushGroup {
    pub(super) tag: u64,
    pub(super) runs: Pages<SharedRun>,
}

impl Entry for FlushGroup {
    fn sequence(&self) -> u64 {
        self.runs.max_seq()
    }
    fn touches(_: usize) {}
    fn weight(&self) -> usize {
        self.runs.len()
    }
    fn nested_heap(&self) -> usize {
        self.runs.heap_bytes()
    }
    #[cfg(test)]
    fn allocations(&self, out: &mut BTreeMap<usize, usize>) {
        self.runs.allocations(out);
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct GroupRank {
    pub(super) bound: u64,
    pub(super) tag: u64,
}
impl Entry for GroupRank {
    fn sequence(&self) -> u64 {
        self.bound
    }
    fn touches(_: usize) {}
}
fn rank_cmp(a: &GroupRank, b: &GroupRank) -> Ordering {
    b.bound.cmp(&a.bound).then(a.tag.cmp(&b.tag))
}

/// Level 0's runs, as readers share them.
#[derive(Clone, Default)]
pub(super) struct Level0Index {
    pub(super) intervals: Pages<Interval>,
    pub(super) groups: Pages<FlushGroup>,
    pub(super) ranked: Pages<GroupRank>,
}

impl Level0Index {
    fn recovered<'a>(entries: impl IntoIterator<Item = (&'a SharedRun, u64)>) -> Self {
        let mut intervals = Vec::new();
        let mut groups: BTreeMap<u64, Vec<SharedRun>> = BTreeMap::new();
        for (run, tag) in entries {
            intervals.push(Interval {
                run: run.clone(),
                tag,
            });
            groups.entry(tag).or_default().push(run.clone());
        }
        intervals.sort_by(|a, b| compare(&a.run, a.tag, &b.run, b.tag));
        let groups: Pages<FlushGroup> = groups
            .into_iter()
            .map(|(tag, runs)| FlushGroup {
                tag,
                runs: runs.into_iter().collect(),
            })
            .collect();
        let mut ranked: Vec<_> = groups
            .iter()
            .map(|group| GroupRank {
                tag: group.tag,
                bound: group.runs.max_seq(),
            })
            .collect();
        ranked.sort_by(rank_cmp);
        Self {
            intervals: intervals.into_iter().collect(),
            groups,
            ranked: ranked.into_iter().collect(),
        }
    }

    fn remove_rank(&mut self, group: &FlushGroup) {
        let rank = GroupRank {
            tag: group.tag,
            bound: group.runs.max_seq(),
        };
        let at = self.ranked.partition_point(|r| rank_cmp(r, &rank).is_lt());
        assert_eq!(self.ranked[at].tag, rank.tag);
        self.ranked.remove(at);
    }
    fn insert_rank(&mut self, group: &FlushGroup) {
        let rank = GroupRank {
            tag: group.tag,
            bound: group.runs.max_seq(),
        };
        let at = self.ranked.partition_point(|r| rank_cmp(r, &rank).is_lt());
        self.ranked.insert(at, rank);
    }

    /// The position of flush `tag` among the flushes, and whether it has runs.
    fn group(&self, tag: u64) -> (usize, bool) {
        let at = self.groups.partition_point(|group| group.tag < tag);
        (
            at,
            self.groups.get(at).is_some_and(|group| group.tag == tag),
        )
    }

    /// Indexes `run` of flush `tag` beside that flush's other runs, which it
    /// must not overlap.
    fn acquire(&mut self, run: &SharedRun, tag: u64) {
        let (group_at, existing) = self.group(tag);
        let range = run.run.key_range().expect(NOT_EMPTY);
        let mut group = match existing {
            true => self.groups[group_at].clone(),
            false => FlushGroup {
                tag,
                runs: Pages::default(),
            },
        };
        let member = group
            .runs
            .partition_point(|r| r.run.key_range().expect(NOT_EMPTY).min < range.min);
        let before = member.checked_sub(1).and_then(|m| group.runs.get(m));
        let after = group.runs.get(member);
        assert!(
            before.is_none_or(|r| r.run.key_range().expect(NOT_EMPTY).max < range.min)
                && after.is_none_or(|r| range.max < r.run.key_range().expect(NOT_EMPTY).min),
            "level-0 runs of flush {tag} overlap"
        );
        let interval_at = self
            .intervals
            .partition_point(|entry| compare(&entry.run, entry.tag, run, tag).is_lt());
        self.intervals.insert(
            interval_at,
            Interval {
                run: run.clone(),
                tag,
            },
        );
        if existing {
            self.remove_rank(&group);
        }
        group.runs.insert(member, run.clone());
        self.insert_rank(&group);
        if existing {
            self.groups.set(group_at, group);
        } else {
            self.groups.insert(group_at, group);
        }
    }

    fn release(&mut self, run: &SharedRun, tag: u64) {
        let at = self
            .intervals
            .partition_point(|entry| compare(&entry.run, entry.tag, run, tag).is_lt());
        assert!(
            Arc::ptr_eq(&self.intervals[at].run, run),
            "a live level-0 interval"
        );
        self.intervals.remove(at);
        let group_at = self.groups.partition_point(|group| group.tag < tag);
        let mut group = self.groups[group_at].clone();
        assert_eq!(group.tag, tag);
        self.remove_rank(&group);
        let at = group.runs.partition_point(|r| {
            r.run.key_range().expect(NOT_EMPTY).min < run.run.key_range().expect(NOT_EMPTY).min
        });
        assert!(Arc::ptr_eq(&group.runs[at], run), "a live flush member");
        group.runs.remove(at);
        if group.runs.is_empty() {
            self.groups.remove(group_at);
        } else {
            self.insert_rank(&group);
            self.groups.set(group_at, group);
        }
    }

    /// The flush tag of `run`, by its interval.
    fn tag_of(&self, run: &SharedRun) -> Option<u64> {
        let range = run.run.key_range()?;
        let key = (range.min, range.max, run.id);
        let at = self.intervals.partition_point(|entry| {
            let other = entry.run.run.key_range().expect(NOT_EMPTY);
            (other.min, other.max, entry.run.id) < key
        });
        self.intervals
            .range(at..)
            .take_while(|entry| {
                let other = entry.run.run.key_range().expect(NOT_EMPTY);
                (other.min, other.max, entry.run.id) == key
            })
            .find(|entry| Arc::ptr_eq(&entry.run, run))
            .map(|entry| entry.tag)
    }

    /// The position in publication order of `run` of flush `tag`.
    pub(super) fn find(&self, run: &SharedRun, tag: u64) -> Option<usize> {
        let (at, live) = self.group(tag);
        let group = self.groups.get(at).filter(|_| live)?;
        let min = run.run.key_range().expect(NOT_EMPTY).min;
        let member = group
            .runs
            .partition_point(|r| r.run.key_range().expect(NOT_EMPTY).min < min);
        group.runs.get(member).filter(|r| Arc::ptr_eq(r, run))?;
        Some(self.groups.prefix_weight(at) + member)
    }

    pub(super) fn position(&self, interval: &Interval) -> usize {
        self.find(&interval.run, interval.tag)
            .expect("an indexed level-0 run")
    }
}

/// Accepted bytes before updates were absorbed, and whether rotation used timing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(super) struct FlushTicket {
    pub(super) accepted: usize,
    pub(super) timing: bool,
}

/// Level 0's runs and what is counted from them, changed only by
/// [`Self::add_flush`], [`Self::replace`] and [`Self::merge_tail`].
#[derive(Default)]
pub(super) struct Level0 {
    index: Level0Index,
    /// Physical bytes of the runs.
    backings: Backings,
    next_tag: u64,
    /// The tickets of flushes that have runs; recovered runs have none.
    tickets: BTreeMap<u64, FlushTicket>,
    /// The flush of the tail run and how many tickets it counts as, while
    /// that flush has runs.
    tail: Option<(u64, usize)>,
}

impl Level0 {
    /// Level 0 holding `entries`, runs with their flush tags, flushes in tag
    /// order and each flush's runs disjoint and in key order.
    pub(super) fn recovered<'a>(entries: impl IntoIterator<Item = (&'a SharedRun, u64)>) -> Self {
        let mut level0 = Self::default();
        let entries: Vec<_> = entries.into_iter().collect();
        for &(run, tag) in &entries {
            level0.backings.acquire(run);
            level0.next_tag = level0.next_tag.max(tag + 1);
        }
        level0.index = Level0Index::recovered(entries);
        level0
    }

    /// The runs as readers share them.
    pub(super) fn index(&self) -> &Level0Index {
        &self.index
    }

    /// The tag the next flush gets.
    pub(super) fn next_tag(&self) -> u64 {
        self.next_tag
    }

    pub(super) fn is_empty(&self) -> bool {
        self.index.groups.is_empty()
    }

    /// How many runs level 0 holds.
    pub(super) fn len(&self) -> usize {
        self.index.groups.weight()
    }

    /// Stored and held bytes of the runs, each physical run once.
    pub(super) fn bytes(&self) -> usize {
        self.backings.total()
    }

    /// The tickets the runs of flush `tag` count as: those merged into the
    /// tail run, or one.
    fn tickets_of(&self, tag: u64) -> usize {
        match self.tail {
            Some((tail, tickets)) if tail == tag => tickets,
            _ => 1,
        }
    }

    /// How many flushes level 0 holds runs of, a tail run counting as every
    /// flush merged into it.
    pub(super) fn flushes(&self) -> usize {
        self.index.groups.len() + self.tail.map_or(0, |(_, tickets)| tickets - 1)
    }

    /// The tickets of flushes level 0 holds runs of.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn tickets(&self) -> &BTreeMap<u64, FlushTicket> {
        &self.tickets
    }

    /// The flushes in tag order, each with its runs in key order.
    pub(super) fn groups(&self) -> impl DoubleEndedIterator<Item = &FlushGroup> {
        self.index.groups.iter()
    }

    /// Every run with its flush tag, in publication order.
    pub(super) fn entries(&self) -> impl Iterator<Item = (u64, &SharedRun)> {
        self.groups()
            .flat_map(|group| group.runs.iter().map(move |run| (group.tag, run)))
    }

    /// Every run, in publication order.
    pub(super) fn runs(&self) -> impl Iterator<Item = &SharedRun> {
        self.groups().flat_map(|group| group.runs.iter())
    }

    /// How many flushes have tags up to `end`.
    fn flushes_through(&self, end: u64) -> usize {
        self.index.groups.partition_point(|group| group.tag <= end)
    }

    /// The runs of flushes up to `end` (or all if `None`), in publication order.
    pub(super) fn runs_through(&self, end: Option<u64>) -> impl Iterator<Item = &SharedRun> {
        let flushes = end.map_or(self.index.groups.len(), |end| self.flushes_through(end));
        self.index
            .groups
            .range(..flushes)
            .flat_map(|group| group.runs.iter())
    }

    /// How many runs flushes up to `end` hold.
    pub(super) fn len_through(&self, end: u64) -> usize {
        self.index.groups.prefix_weight(self.flushes_through(end))
    }

    /// The newest flush up to `end` that has runs.
    pub(super) fn last_tag_through(&self, end: u64) -> Option<u64> {
        let flushes = self.flushes_through(end);
        let at = flushes.checked_sub(1)?;
        Some(self.index.groups[at].tag)
    }

    /// Whether the runs of flushes up to `end` belong to at most one flush:
    /// with none up to `end`, whether level 0 is empty.
    pub(super) fn one_flush_through(&self, end: u64) -> bool {
        match self.flushes_through(end) {
            0 => self.is_empty(),
            flushes => flushes == 1,
        }
    }

    /// The tag of the flush at which the flushes from the oldest count as
    /// `n` tickets.
    pub(super) fn nth_flush_tag(&self, n: usize) -> Option<u64> {
        let mut count = 0;
        self.groups().map(|group| group.tag).find(|&tag| {
            count += self.tickets_of(tag);
            count >= n
        })
    }

    /// The flush tag of `run`, if level 0 holds it.
    pub(super) fn tag_of(&self, run: &SharedRun) -> Option<u64> {
        self.index.tag_of(run)
    }

    /// Adds a flush of `runs`, disjoint and in key order, and returns its tag.
    /// Panics if they are not.
    pub(super) fn add_flush(&mut self, runs: &[SharedRun]) -> u64 {
        let tag = self.next_tag;
        for pair in runs.windows(2) {
            let (left, right) = (
                pair[0].run.key_range().expect(NOT_EMPTY),
                pair[1].run.key_range().expect(NOT_EMPTY),
            );
            assert!(
                left.min <= right.min,
                "level-0 run of flush {tag} is out of publication order"
            );
            assert!(left.max < right.min, "level-0 runs of flush {tag} overlap");
        }
        self.next_tag += 1;
        for run in runs {
            self.backings.acquire(run);
            self.index.acquire(run, tag);
        }
        tag
    }

    /// Records the ticket of the newest flush, while it has runs.
    pub(super) fn record_ticket(&mut self, ticket: FlushTicket) {
        if let Some(tag) = self.next_tag.checked_sub(1)
            && self.index.group(tag).1
        {
            self.tickets.insert(tag, ticket);
        }
    }

    /// Replaces `run` with `with`, runs of its flush within its key range:
    /// none to remove it, one to narrow it, or disjoint views in key order.
    /// A flush left without runs drops its ticket.
    pub(super) fn replace(&mut self, run: &SharedRun, with: &[SharedRun]) {
        let tag = self.tag_of(run).expect("a level-0 run");
        self.backings.release(run);
        self.index.release(run, tag);
        for view in with {
            self.backings.acquire(view);
            self.index.acquire(view, tag);
        }
        if !self.index.group(tag).1 {
            self.tickets.remove(&tag);
            if self.tail.is_some_and(|(tail, _)| tail == tag) {
                self.tail = None;
            }
        }
    }

    /// Replaces `inputs`, every run of some adjacent flushes, with `outputs`,
    /// the tail run. It keeps the newest input's tag and ticket and counts as
    /// every ticket the inputs counted as. Panics if `inputs` leave a run of
    /// their flushes or skip a flush between them.
    pub(super) fn merge_tail(&mut self, inputs: &[SharedRun], outputs: &[SharedRun]) {
        let mut tags: Vec<u64> = inputs
            .iter()
            .map(|run| self.tag_of(run).expect("a level-0 run"))
            .collect();
        tags.sort_unstable();
        tags.dedup();
        let (Some(&first), Some(&last)) = (tags.first(), tags.last()) else {
            return;
        };
        assert_eq!(
            self.index.group(last).0 - self.index.group(first).0 + 1,
            tags.len(),
            "a level-0 tail replaces adjacent flushes"
        );
        let tickets = tags.iter().map(|&tag| self.tickets_of(tag)).sum();
        let ticket = self.tickets.get(&last).copied();
        for run in inputs {
            self.replace(run, &[]);
        }
        assert!(
            tags.iter().all(|&tag| !self.index.group(tag).1),
            "a level-0 tail replaces every run of its flushes"
        );
        if !outputs.is_empty() {
            for run in outputs {
                self.backings.acquire(run);
                self.index.acquire(run, last);
            }
            self.tail = Some((last, tickets));
            self.tickets.extend(ticket.map(|ticket| (last, ticket)));
        }
    }

    /// Checks the index and the counts kept beside it against a recount.
    pub(super) fn check(&self) {
        let index = &self.index;
        let mut previous: Option<u64> = None;
        for group in index.groups.iter() {
            assert!(!group.runs.is_empty(), "a flush group has runs");
            assert!(
                previous.is_none_or(|tag| tag < group.tag),
                "flush groups in tag order"
            );
            previous = Some(group.tag);
            for (a, b) in group.runs.iter().zip(group.runs.iter().skip(1)) {
                assert!(
                    a.run.key_range().expect(NOT_EMPTY).max
                        < b.run.key_range().expect(NOT_EMPTY).min,
                    "a flush group is sorted and disjoint"
                );
            }
            for run in group.runs.iter() {
                assert_eq!(self.tag_of(run), Some(group.tag), "an indexed interval");
            }
        }
        assert_eq!(index.intervals.len(), self.len(), "one interval per run");
        assert_eq!(index.ranked.len(), index.groups.len(), "one rank per flush");
        for rank in index.ranked.iter() {
            let (at, live) = index.group(rank.tag);
            assert!(live, "a ranked flush has runs");
            assert_eq!(index.groups[at].runs.max_seq(), rank.bound);
        }
        let bytes: usize = super::physical_runs(self.runs())
            .map(|run| run.run.stored_len() + run.run.held_bytes())
            .sum();
        assert_eq!(bytes, self.bytes(), "level-0 bytes");
        assert!(previous.is_none_or(|tag| tag < self.next_tag));
        assert!(
            self.tickets.keys().all(|&tag| index.group(tag).1),
            "tickets of live flushes"
        );
        assert!(
            self.tail
                .is_none_or(|(tag, tickets)| index.group(tag).1 && tickets >= 1),
            "the tail run is live"
        );
    }
}
