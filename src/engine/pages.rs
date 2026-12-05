//! Immutable, shared B+ pages with rank and ordered-key searches. A mutable
//! owner copies only the paths it edits; readers retain an earlier root.

use std::ops::{Bound, Index, RangeBounds};
use std::sync::Arc;

use super::SharedRun;

const LEAF: usize = 64;
const FANOUT: usize = 16;

pub(super) trait Entry: Clone {
    fn sequence(&self) -> u64;
    fn touches(count: usize);
}

impl Entry for SharedRun {
    fn sequence(&self) -> u64 {
        self.run.max_seq()
    }

    fn touches(count: usize) {
        note(count);
    }
}

impl Entry for u64 {
    fn sequence(&self) -> u64 {
        0
    }

    fn touches(_: usize) {}
}

#[cfg(test)]
thread_local! {
    static TOUCHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts entry inspections and copies, excluding explicit invariant oracles.
#[inline]
pub(super) fn note(_count: usize) {
    #[cfg(test)]
    TOUCHED.with(|n| n.set(n.get() + _count));
}

#[cfg(test)]
#[allow(dead_code)]
pub(super) fn touched() -> usize {
    TOUCHED.with(std::cell::Cell::get)
}

#[derive(Clone)]
enum Body<T> {
    Leaf(Vec<T>),
    Branch(Vec<Arc<Page<T>>>),
}

struct Page<T> {
    body: Body<T>,
    last: T,
    len: usize,
    max_seq: u64,
    heap: usize,
}

impl<T: Entry> Clone for Page<T> {
    fn clone(&self) -> Self {
        T::touches(match &self.body {
            Body::Leaf(entries) => entries.len() + 1,
            Body::Branch(_) => 1,
        });
        let mut page = Self {
            body: self.body.clone(),
            last: self.last.clone(),
            len: 0,
            max_seq: 0,
            heap: 0,
        };
        page.refresh();
        page
    }
}

impl<T: Entry> Page<T> {
    fn new(body: Body<T>) -> Self {
        let last = match &body {
            Body::Leaf(entries) => entries.last().unwrap().clone(),
            Body::Branch(children) => children.last().unwrap().last.clone(),
        };
        let mut page = Self {
            body,
            last,
            len: 0,
            max_seq: 0,
            heap: 0,
        };
        page.refresh();
        page
    }

    fn refresh(&mut self) {
        let (len, seq, heap, last) = match &self.body {
            Body::Leaf(entries) => {
                T::touches(entries.len());
                (
                    entries.len(),
                    entries.iter().map(Entry::sequence).max().unwrap_or(0),
                    entries.capacity() * size_of::<T>(),
                    entries.last(),
                )
            }
            Body::Branch(children) => (
                children.iter().map(|p| p.len).sum(),
                children.iter().map(|p| p.max_seq).max().unwrap_or(0),
                children.capacity() * size_of::<Arc<Page<T>>>()
                    + children.iter().map(|p| p.heap).sum::<usize>(),
                children.last().map(|p| &p.last),
            ),
        };
        if let Some(last) = last {
            self.last = last.clone();
        }
        self.len = len;
        self.max_seq = seq;
        self.heap = size_of::<Self>() + heap;
    }

    fn width(&self) -> usize {
        match &self.body {
            Body::Leaf(entries) => entries.len(),
            Body::Branch(children) => children.len(),
        }
    }

    fn limit(&self) -> usize {
        match self.body {
            Body::Leaf(_) => LEAF,
            Body::Branch(_) => FANOUT,
        }
    }

    fn insert(&mut self, mut at: usize, entry: T) -> Option<Arc<Self>> {
        match &mut self.body {
            Body::Leaf(entries) => {
                T::touches(entries.len() - at + 1);
                entries.insert(at, entry);
            }
            Body::Branch(children) => {
                let mut child = 0;
                while child + 1 < children.len() && at > children[child].len {
                    at -= children[child].len;
                    child += 1;
                }
                if let Some(right) = Arc::make_mut(&mut children[child]).insert(at, entry) {
                    children.insert(child + 1, right);
                }
            }
        }
        let split = if self.width() > self.limit() {
            let body = match &mut self.body {
                Body::Leaf(entries) => Body::Leaf(entries.split_off(entries.len() / 2)),
                Body::Branch(children) => Body::Branch(children.split_off(children.len() / 2)),
            };
            Some(Arc::new(Self::new(body)))
        } else {
            None
        };
        self.refresh();
        split
    }

    fn remove(&mut self, mut at: usize) -> T {
        let removed = match &mut self.body {
            Body::Leaf(entries) => {
                T::touches(entries.len() - at);
                entries.remove(at)
            }
            Body::Branch(children) => {
                let mut child = 0;
                while at >= children[child].len {
                    at -= children[child].len;
                    child += 1;
                }
                let removed = Arc::make_mut(&mut children[child]).remove(at);
                if children[child].width() < children[child].limit() / 2 && children.len() > 1 {
                    let left = child.min(children.len() - 2);
                    let (before, after) = children.split_at_mut(left + 1);
                    let a = Arc::make_mut(&mut before[left]);
                    let b = Arc::make_mut(&mut after[0]);
                    let limit = a.limit();
                    match (&mut a.body, &mut b.body) {
                        (Body::Leaf(a), Body::Leaf(b)) => {
                            T::touches(a.len() + b.len());
                            a.append(b);
                            if a.len() > limit {
                                *b = a.split_off(a.len() / 2);
                            }
                        }
                        (Body::Branch(a), Body::Branch(b)) => {
                            a.append(b);
                            if a.len() > limit {
                                *b = a.split_off(a.len() / 2);
                            }
                        }
                        _ => unreachable!("balanced page depth"),
                    }
                    a.refresh();
                    b.refresh();
                    if b.len == 0 {
                        children.remove(left + 1);
                    }
                }
                removed
            }
        };
        self.refresh();
        removed
    }

    fn leaf(&self, mut at: usize) -> (&[T], usize) {
        match &self.body {
            Body::Leaf(entries) => (entries, at),
            Body::Branch(children) => {
                for child in children {
                    if at < child.len {
                        return child.leaf(at);
                    }
                    at -= child.len;
                }
                unreachable!("rank within the page")
            }
        }
    }

    fn partition_point(&self, pred: &mut impl FnMut(&T) -> bool) -> usize {
        match &self.body {
            Body::Leaf(entries) => entries.partition_point(pred),
            Body::Branch(children) => {
                let child = children.partition_point(|p| pred(&p.last));
                let before = children[..child].iter().map(|p| p.len).sum::<usize>();
                before + children.get(child).map_or(0, |p| p.partition_point(pred))
            }
        }
    }
}

#[derive(Clone)]
pub(super) struct Pages<T>(Option<Arc<Page<T>>>);

impl<T> Default for Pages<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T: Entry> Pages<T> {
    pub(super) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.len)
    }
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub(super) fn get(&self, at: usize) -> Option<&T> {
        if at >= self.len() {
            return None;
        }
        let (leaf, offset) = self.0.as_ref().unwrap().leaf(at);
        Some(&leaf[offset])
    }
    pub(super) fn first(&self) -> Option<&T> {
        self.get(0)
    }
    pub(super) fn last(&self) -> Option<&T> {
        self.0.as_ref().map(|p| &p.last)
    }
    pub(super) fn partition_point(&self, mut pred: impl FnMut(&T) -> bool) -> usize {
        self.0.as_ref().map_or(0, |p| p.partition_point(&mut pred))
    }
    pub(super) fn iter(&self) -> Iter<'_, T> {
        self.range(..)
    }
    pub(super) fn range(&self, range: impl RangeBounds<usize>) -> Iter<'_, T> {
        let start = match range.start_bound() {
            Bound::Unbounded => 0,
            Bound::Included(n) => *n,
            Bound::Excluded(n) => n + 1,
        };
        let end = match range.end_bound() {
            Bound::Unbounded => self.len(),
            Bound::Excluded(n) => *n,
            Bound::Included(n) => n + 1,
        };
        assert!(start <= end && end <= self.len());
        Iter {
            pages: self,
            next: start,
            end,
            leaf: &[],
        }
    }
    pub(super) fn insert(&mut self, at: usize, entry: T) {
        assert!(at <= self.len());
        let Some(root) = &mut self.0 else {
            self.0 = Some(Arc::new(Page::new(Body::Leaf(vec![entry]))));
            return;
        };
        if let Some(right) = Arc::make_mut(root).insert(at, entry) {
            *root = Arc::new(Page::new(Body::Branch(vec![root.clone(), right])));
        }
    }
    pub(super) fn push(&mut self, entry: T) {
        self.insert(self.len(), entry);
    }
    pub(super) fn remove(&mut self, at: usize) -> T {
        assert!(at < self.len());
        let root = self.0.as_mut().unwrap();
        let removed = Arc::make_mut(root).remove(at);
        if root.len == 0 {
            self.0 = None;
        } else if let Body::Branch(children) = &root.body
            && children.len() == 1
        {
            self.0 = Some(children[0].clone());
        }
        removed
    }
    pub(super) fn splice(
        &mut self,
        range: std::ops::Range<usize>,
        entries: impl IntoIterator<Item = T>,
    ) {
        let start = range.start;
        for at in range.rev() {
            self.remove(at);
        }
        for (offset, entry) in entries.into_iter().enumerate() {
            self.insert(start + offset, entry);
        }
    }

    pub(super) fn to_vec(&self) -> Vec<T> {
        self.iter().cloned().collect()
    }
}

impl<T: Entry> Extend<T> for Pages<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, entries: I) {
        for entry in entries {
            self.push(entry);
        }
    }
}
impl<T: Entry> FromIterator<T> for Pages<T> {
    fn from_iter<I: IntoIterator<Item = T>>(entries: I) -> Self {
        let mut pages = Self::default();
        pages.extend(entries);
        pages
    }
}
impl<T: Entry> Index<usize> for Pages<T> {
    type Output = T;
    fn index(&self, at: usize) -> &T {
        self.get(at).expect("rank within the sequence")
    }
}
impl<T: Entry + std::fmt::Debug> std::fmt::Debug for Pages<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

pub(super) struct Iter<'a, T> {
    pages: &'a Pages<T>,
    next: usize,
    end: usize,
    leaf: &'a [T],
}
impl<'a, T: Entry> Iterator for Iter<'a, T> {
    type Item = &'a T;
    fn next(&mut self) -> Option<Self::Item> {
        if self.next == self.end {
            return None;
        }
        if self.leaf.is_empty() {
            let (leaf, offset) = self.pages.0.as_ref().unwrap().leaf(self.next);
            self.leaf = &leaf[offset..];
        }
        let (entry, rest) = self.leaf.split_first().unwrap();
        self.leaf = rest;
        self.next += 1;
        Some(entry)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.end - self.next;
        (len, Some(len))
    }
}
impl<T: Entry> DoubleEndedIterator for Iter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.next == self.end {
            return None;
        }
        self.end -= 1;
        self.pages.get(self.end)
    }
}
impl<T: Entry> ExactSizeIterator for Iter<'_, T> {}
impl<'a, T: Entry> IntoIterator for &'a Pages<T> {
    type Item = &'a T;
    type IntoIter = Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_edits_match_a_vector_and_keep_old_roots() {
        let mut pages = Pages::default();
        let mut model = Vec::new();
        let mut rng = 0xc0ffee_u64;
        let mut snapshots = Vec::new();
        for step in 0..12000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            if model.is_empty() || step < 5000 || rng % 3 != 0 {
                let at = rng as usize % (model.len() + 1);
                pages.insert(at, rng);
                model.insert(at, rng);
            } else {
                let at = rng as usize % model.len();
                assert_eq!(pages.remove(at), model.remove(at));
            }
            if step % 997 == 0 {
                snapshots.push((pages.clone(), model.clone()));
            }
            assert_eq!(pages.iter().copied().collect::<Vec<_>>(), model);
            assert_eq!(
                pages.iter().rev().copied().collect::<Vec<_>>(),
                model.iter().rev().copied().collect::<Vec<_>>()
            );
        }
        for (old, want) in snapshots {
            assert_eq!(old.to_vec(), want);
        }
        while !model.is_empty() {
            let at = model.len() / 2;
            assert_eq!(pages.remove(at), model.remove(at));
        }
        assert!(pages.is_empty());
    }

    #[test]
    fn ordered_search_crosses_pages_and_empty_roots() {
        let pages: Pages<u64> = (0..7000).map(|n| n * 2).collect();
        for n in 0..14002 {
            assert_eq!(
                pages.partition_point(|value| *value < n),
                ((n + 1) / 2).min(7000) as usize
            );
        }
        assert_eq!(Pages::<u64>::default().partition_point(|_| true), 0);
    }
}
