//! Level-0 read indexes. The scheduling owner applies named acquisitions and
//! releases to both roots. A flush's disjoint run list is one lazy scan input;
//! the interval index offers point readers only runs containing their key.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    NOT_EMPTY, SharedRun,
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

#[derive(Clone, Default)]
pub(super) struct Level0 {
    pub(super) intervals: Pages<Interval>,
    pub(super) groups: Pages<FlushGroup>,
    pub(super) ranked: Pages<GroupRank>,
}

impl Level0 {
    pub(super) fn recovered<'a>(entries: impl IntoIterator<Item = (&'a SharedRun, u64)>) -> Self {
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

    pub(super) fn acquire(&mut self, run: &SharedRun, tag: u64) {
        let at = self
            .intervals
            .partition_point(|entry| compare(&entry.run, entry.tag, run, tag).is_lt());
        self.intervals.insert(
            at,
            Interval {
                run: run.clone(),
                tag,
            },
        );
        let group_at = self.groups.partition_point(|group| group.tag < tag);
        let mut group = self
            .groups
            .get(group_at)
            .filter(|group| group.tag == tag)
            .cloned()
            .unwrap_or(FlushGroup {
                tag,
                runs: Pages::default(),
            });
        if !group.runs.is_empty() {
            self.remove_rank(&group);
        }
        let at = group.runs.partition_point(|r| {
            r.run.key_range().expect(NOT_EMPTY).min < run.run.key_range().expect(NOT_EMPTY).min
        });
        group.runs.insert(at, run.clone());
        self.insert_rank(&group);
        if self.groups.get(group_at).is_some_and(|g| g.tag == tag) {
            self.groups.set(group_at, group);
        } else {
            self.groups.insert(group_at, group);
        }
    }

    pub(super) fn release(&mut self, run: &SharedRun, tag: u64) {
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

    pub(super) fn find(&self, run: &SharedRun, tag: u64) -> Option<usize> {
        let at = self.groups.partition_point(|group| group.tag < tag);
        let group = self.groups.get(at).filter(|group| group.tag == tag)?;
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
