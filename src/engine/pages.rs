//! Immutable, shared B+ pages with rank and ordered-key searches. A mutable
//! owner copies only the paths it edits; readers retain an earlier root.

use std::ops::{Bound, Index, RangeBounds};
use std::sync::Arc;

use super::SharedRun;
use crate::ledger::{Account, Charge, Ledger};

const LEAF: usize = 64;
const FANOUT: usize = 16;

pub(super) trait Entry: Clone {
    fn ledger(&self) -> Option<&Arc<Ledger>> {
        None
    }
    fn sequence(&self) -> u64;
    fn touches(count: usize);
    fn min_key(&self) -> &[u8] {
        &[]
    }
    fn max_key(&self) -> &[u8] {
        &[]
    }
    fn weight(&self) -> usize {
        1
    }
    fn nested_heap(&self) -> usize {
        0
    }
    #[cfg(test)]
    fn allocations(&self, _: &mut std::collections::BTreeMap<usize, usize>) {}
}

impl Entry for SharedRun {
    fn ledger(&self) -> Option<&Arc<Ledger>> {
        self.run.ledger()
    }

    fn sequence(&self) -> u64 {
        self.run.max_seq()
    }

    fn touches(count: usize) {
        note(count);
    }
    fn min_key(&self) -> &[u8] {
        self.run.key_range().expect(super::NOT_EMPTY).min
    }
    fn max_key(&self) -> &[u8] {
        self.run.key_range().expect(super::NOT_EMPTY).max
    }
}

impl Entry for u64 {
    fn sequence(&self) -> u64 {
        0
    }

    fn touches(_: usize) {}
}

#[cfg(test)]
pub(super) fn page_count() -> usize {
    CREATED.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {
    static CREATED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TOUCHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts entry inspections and copies, excluding explicit invariant oracles.
#[inline]
pub(super) fn note(_count: usize) {
    #[cfg(test)]
    TOUCHED.with(|n| n.set(n.get() + _count));
}

#[cfg(test)]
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
    first: T,
    last: T,
    max_end: T,
    len: usize,
    weight: usize,
    max_seq: u64,
    heap: usize,
    // Own allocation only: shared children and nested pages charge themselves.
    charge: Option<Charge>,
}

impl<T: Entry> Clone for Page<T> {
    fn clone(&self) -> Self {
        T::touches(match &self.body {
            Body::Leaf(entries) => entries.len() + 3,
            Body::Branch(_) => 3,
        });
        #[cfg(test)]
        CREATED.with(|n| n.set(n.get() + 1));
        let mut page = Self {
            body: self.body.clone(),
            charge: self
                .charge
                .as_ref()
                .map(|c| c.ledger().charge(Account::Directory, 0)),
            first: self.first.clone(),
            last: self.last.clone(),
            max_end: self.max_end.clone(),
            len: 0,
            weight: 0,
            max_seq: 0,
            heap: 0,
        };
        page.refresh();
        page
    }
}

impl<T: Entry> Page<T> {
    fn new(body: Body<T>, ledger: Option<&Arc<Ledger>>) -> Self {
        let last = match &body {
            Body::Leaf(entries) => entries.last().unwrap().clone(),
            Body::Branch(children) => children.last().unwrap().last.clone(),
        };
        #[cfg(test)]
        CREATED.with(|n| n.set(n.get() + 1));
        let mut page = Self {
            body,
            charge: ledger.map(|l| l.charge(Account::Directory, 0)),
            first: last.clone(),
            max_end: last.clone(),
            last,
            len: 0,
            weight: 0,
            max_seq: 0,
            heap: 0,
        };
        page.refresh();
        page
    }

    fn refresh(&mut self) {
        let (len, weight, seq, heap, first, last, max_end) = match &self.body {
            Body::Leaf(entries) => {
                T::touches(entries.len());
                (
                    entries.len(),
                    entries.iter().map(Entry::weight).sum(),
                    entries.iter().map(Entry::sequence).max().unwrap_or(0),
                    entries.capacity() * size_of::<T>()
                        + entries.iter().map(Entry::nested_heap).sum::<usize>(),
                    entries.first(),
                    entries.last(),
                    entries.iter().max_by(|a, b| a.max_key().cmp(b.max_key())),
                )
            }
            Body::Branch(children) => (
                children.iter().map(|p| p.len).sum(),
                children.iter().map(|p| p.weight).sum(),
                children.iter().map(|p| p.max_seq).max().unwrap_or(0),
                children.capacity() * size_of::<Arc<Page<T>>>()
                    + children.iter().map(|p| p.heap).sum::<usize>(),
                children.first().map(|p| &p.first),
                children.last().map(|p| &p.last),
                children
                    .iter()
                    .max_by(|a, b| a.max_end.max_key().cmp(b.max_end.max_key()))
                    .map(|p| &p.max_end),
            ),
        };
        if let (Some(first), Some(last), Some(max_end)) = (first, last, max_end) {
            T::touches(3);
            self.first = first.clone();
            self.last = last.clone();
            self.max_end = max_end.clone();
        }
        self.len = len;
        self.weight = weight;
        self.max_seq = seq;
        self.heap = size_of::<Self>() + heap;
        if let Some(charge) = &mut self.charge {
            let capacity = match &self.body {
                Body::Leaf(entries) => entries.capacity() * size_of::<T>(),
                Body::Branch(children) => children.capacity() * size_of::<Arc<Page<T>>>(),
            };
            charge.resize(size_of::<Self>() + 2 * size_of::<usize>() + capacity);
        }
    }

    fn set(&mut self, mut at: usize, entry: T) {
        match &mut self.body {
            Body::Leaf(entries) => {
                T::touches(1);
                entries[at] = entry;
            }
            Body::Branch(children) => {
                for child in children {
                    if at < child.len {
                        Arc::make_mut(child).set(at, entry);
                        self.refresh();
                        return;
                    }
                    at -= child.len;
                }
                unreachable!("rank within a page");
            }
        }
        self.refresh();
    }

    fn by_weight(&self, mut at: usize) -> (&T, usize) {
        match &self.body {
            Body::Leaf(entries) => {
                for entry in entries {
                    if at < entry.weight() {
                        return (entry, at);
                    }
                    at -= entry.weight();
                }
            }
            Body::Branch(children) => {
                for child in children {
                    if at < child.weight {
                        return child.by_weight(at);
                    }
                    at -= child.weight;
                }
            }
        }
        unreachable!("weight within a page");
    }

    fn prefix_weight(&self, mut at: usize) -> usize {
        match &self.body {
            Body::Leaf(entries) => entries[..at].iter().map(Entry::weight).sum(),
            Body::Branch(children) => {
                let mut sum = 0;
                for child in children {
                    if at < child.len {
                        return sum + child.prefix_weight(at);
                    }
                    at -= child.len;
                    sum += child.weight;
                }
                sum
            }
        }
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
            Some(Arc::new(Self::new(
                body,
                self.charge.as_ref().map(Charge::ledger),
            )))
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

    fn at_range(&self, mut start: usize, len: usize) -> &Self {
        if start == 0 && len == self.len {
            return self;
        }
        if let Body::Branch(children) = &self.body {
            for child in children {
                if start < child.len {
                    return child.at_range(start, len);
                }
                start -= child.len;
            }
        }
        unreachable!("a pending page has an exact rank range");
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
    pub(super) fn ledger(&self) -> Option<&Arc<Ledger>> {
        self.0.as_ref()?.charge.as_ref().map(Charge::ledger)
    }

    pub(super) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.len)
    }
    pub(super) fn max_seq(&self) -> u64 {
        self.0.as_ref().map_or(0, |p| p.max_seq)
    }
    pub(super) fn heap_bytes(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.heap)
    }
    pub(super) fn same_root(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (None, None) => true,
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    #[cfg(test)]
    pub(super) fn allocations(&self, out: &mut std::collections::BTreeMap<usize, usize>) {
        fn visit<T: Entry>(
            page: &Arc<Page<T>>,
            out: &mut std::collections::BTreeMap<usize, usize>,
        ) {
            let own = size_of::<Page<T>>()
                + match &page.body {
                    Body::Leaf(entries) => entries.capacity() * size_of::<T>(),
                    Body::Branch(children) => children.capacity() * size_of::<Arc<Page<T>>>(),
                };
            if out.insert(Arc::as_ptr(page) as usize, own).is_some() {
                return;
            }
            match &page.body {
                Body::Branch(children) => {
                    for child in children {
                        visit(child, out);
                    }
                }
                Body::Leaf(entries) => {
                    for entry in entries {
                        entry.allocations(out);
                    }
                }
            }
        }
        if let Some(root) = &self.0 {
            visit(root, out);
        }
    }

    pub(super) fn get(&self, at: usize) -> Option<&T> {
        if at >= self.len() {
            return None;
        }
        let (leaf, offset) = self.0.as_ref().unwrap().leaf(at);
        Some(&leaf[offset])
    }
    pub(super) fn first(&self) -> Option<&T> {
        self.0.as_ref().map(|p| &p.first)
    }
    pub(super) fn weight(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.weight)
    }
    pub(super) fn by_weight(&self, at: usize) -> (&T, usize) {
        assert!(at < self.weight());
        self.0.as_ref().unwrap().by_weight(at)
    }
    pub(super) fn prefix_weight(&self, at: usize) -> usize {
        assert!(at <= self.len());
        self.0.as_ref().map_or(0, |p| p.prefix_weight(at))
    }
    pub(super) fn set(&mut self, at: usize, entry: T) {
        assert!(at < self.len());
        Arc::make_mut(self.0.as_mut().unwrap()).set(at, entry);
    }
    /// Enqueue a page's admitted children or containing runs, by rank.
    pub(super) fn expand_intervals(
        &self,
        start: usize,
        end: usize,
        key: &[u8],
        floor: Option<u64>,
        queue: &mut crate::run::LookupQueue,
        check: &mut impl FnMut(),
    ) {
        let page = self.0.as_ref().unwrap().at_range(start, end - start);
        check();
        if page.first.min_key() > key {
            return;
        }
        check();
        if page.max_end.max_key() < key {
            return;
        }
        match &page.body {
            Body::Leaf(entries) => {
                for (offset, entry) in entries.iter().enumerate() {
                    if floor.is_some_and(|seq| entry.sequence() < seq) {
                        continue;
                    }
                    check();
                    if entry.min_key() > key {
                        break;
                    }
                    check();
                    if entry.max_key() >= key {
                        queue.push((entry.sequence(), start + offset, start + offset));
                    }
                }
            }
            Body::Branch(children) => {
                let mut at = start;
                for child in children {
                    let lo = at;
                    at += child.len;
                    if floor.is_some_and(|seq| child.max_seq < seq) {
                        continue;
                    }
                    check();
                    if child.first.min_key() > key {
                        break;
                    }
                    check();
                    if child.max_end.max_key() >= key {
                        queue.push((child.max_seq, lo, at));
                    }
                }
            }
        }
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
        let ledger = entry.ledger().cloned();
        self.insert_in(at, entry, ledger.as_ref());
    }
    pub(super) fn insert_in(&mut self, at: usize, entry: T, ledger: Option<&Arc<Ledger>>) {
        assert!(at <= self.len());
        let Some(root) = &mut self.0 else {
            self.0 = Some(Arc::new(Page::new(Body::Leaf(vec![entry]), ledger)));
            return;
        };
        if let Some(right) = Arc::make_mut(root).insert(at, entry) {
            let ledger = root.charge.as_ref().map(|c| Arc::clone(c.ledger()));
            *root = Arc::new(Page::new(
                Body::Branch(vec![root.clone(), right]),
                ledger.as_ref(),
            ));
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
        let entries: Vec<_> = entries.into_iter().collect();
        let ledger = entries.first().and_then(Entry::ledger).cloned();
        Self::from_iter_in(entries, ledger.as_ref())
    }
}
impl<T: Entry> Pages<T> {
    pub(super) fn from_iter_in(
        entries: impl IntoIterator<Item = T>,
        ledger: Option<&Arc<Ledger>>,
    ) -> Self {
        let entries: Vec<_> = entries.into_iter().collect();
        if entries.is_empty() {
            return Self::default();
        }
        let mut remaining = entries.len();
        let mut count = remaining.div_ceil(LEAF);
        let mut entries = entries.into_iter();
        let mut pages = Vec::with_capacity(count);
        while count > 0 {
            let take = remaining.div_ceil(count);
            pages.push(Arc::new(Page::new(
                Body::Leaf(entries.by_ref().take(take).collect()),
                ledger,
            )));
            remaining -= take;
            count -= 1;
        }
        while pages.len() > 1 {
            let mut remaining = pages.len();
            let mut count = remaining.div_ceil(FANOUT);
            let mut children = pages.into_iter();
            pages = Vec::with_capacity(count);
            while count > 0 {
                let take = remaining.div_ceil(count);
                pages.push(Arc::new(Page::new(
                    Body::Branch(children.by_ref().take(take).collect()),
                    ledger,
                )));
                remaining -= take;
                count -= 1;
            }
        }
        Self(pages.pop())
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
    fn page_charges_follow_unique_allocations_through_shared_edits() {
        fn expected(versions: &[&Pages<u64>]) -> usize {
            let mut allocations = std::collections::BTreeMap::new();
            for pages in versions {
                pages.allocations(&mut allocations);
            }
            allocations.values().sum::<usize>() + allocations.len() * 2 * size_of::<usize>()
        }
        let ledger = Ledger::new();
        let mut pages = Pages::from_iter_in(0..4096, Some(&ledger));
        let before = ledger.held(Account::Directory);
        assert_eq!(before, expected(&[&pages]));
        let old = pages.clone();
        assert_eq!(ledger.held(Account::Directory), before);
        pages.set(100, 7);
        for _ in 0..2048 {
            pages.remove(0);
        }
        for n in 4096..6144 {
            pages.push(n);
        }
        assert_eq!(ledger.held(Account::Directory), expected(&[&pages, &old]));
        drop(pages);
        assert_eq!(ledger.held(Account::Directory), expected(&[&old]));
        drop(old);
        assert_eq!(ledger.held(Account::Directory), 0);
    }

    #[test]
    fn shared_edits_match_a_vector_and_keep_old_roots() {
        let mut pages = Pages::default();
        let mut model = Vec::new();
        let mut rng = 0xc0ffee_u64;
        let mut snapshots = Vec::new();
        assert!(pages.same_root(&pages.clone()));
        for step in 0..12000 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            if model.is_empty() || step < 5000 || !rng.is_multiple_of(3) {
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
            assert_eq!(pages.weight(), model.len());
            let at = rng as usize % model.len();
            assert_eq!(pages.prefix_weight(at), at);
            assert_eq!(pages.by_weight(at), (&model[at], 0));
            // Whole walks cost a pass over every page, so every few steps.
            if step % 61 == 0 {
                assert_eq!(pages.iter().copied().collect::<Vec<_>>(), model);
                assert_eq!(
                    pages.iter().rev().copied().collect::<Vec<_>>(),
                    model.iter().rev().copied().collect::<Vec<_>>()
                );
            }
        }
        assert_eq!(pages.iter().copied().collect::<Vec<_>>(), model);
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
                n.div_ceil(2).min(7000) as usize
            );
        }
        assert_eq!(Pages::<u64>::default().partition_point(|_| true), 0);
    }
}
