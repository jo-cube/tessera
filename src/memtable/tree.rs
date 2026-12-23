//! The ordered index of one table: a B+ tree whose one writer changes it in
//! place while any number of readers walk it without locks and without
//! writing anything shared.
//!
//! Every field a reader loads is atomic and only ever holds values that were
//! valid when stored, so a reader overtaken by the writer sees a mixture but
//! never a dangling one. It notices by a version and starts again: each leaf
//! has one, changed by inserts into it, and the tree has one for splits,
//! which are the only changes to branches. Replacing a record is one store
//! and disturbs nobody.
//!
//! Nodes are never freed or reused, a leaf's keys only ever move to new
//! leaves on its right, and each leaf links to the next. A cursor that copied
//! a leaf therefore goes on along the links, whatever was split meanwhile.
//!
//! Release stores of the root, children, next leaf and record addresses
//! publish their targets to acquire loads, even on a discarded walk.
//! Counts, prefixes and heads can be relaxed. Counts stay within the
//! arrays, a short probe is padded and a missing separator compares low.
//! The version fences catch mixtures. Only the writer copies whole nodes.
use std::cmp::Ordering as Order;
use std::sync::atomic::{AtomicU8, AtomicU16};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::Key;
use super::arena::{self, Arena, Reading, Row};
use super::credit::Credit;
use super::slots::Slots;
#[cfg(feature = "diagnostics")]
use super::work;
use crate::chunk::ChunkPool;
use crate::memtable::Record;
use crate::seqlock::SeqLock;

/// The most entries in a leaf or children in a branch.
pub(super) const NODE_CAPACITY: usize = 32;

/// Every node off the right edge holds at least half of [`NODE_CAPACITY`],
/// so a tree this deep would hold more entries than a budget can charge.
const MAX_DEPTH: usize = 16;

/// Nodes allocated together.
const SLAB: u32 = 4;

#[cfg(test)]
thread_local! {
    pub(super) static AFTER_ROUTE: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

struct Nodes<T>(Slots<OnceLock<Box<[T]>>>);

impl<T: Default> Nodes<T> {
    fn new() -> Self {
        Self(Slots::new())
    }

    #[inline]
    fn get(&self, id: u32) -> &T {
        let slab = self.0.get(id / SLAB).and_then(OnceLock::get);
        &slab.expect("a linked node exists")[(id % SLAB) as usize]
    }

    fn add(&self, id: u32) -> &T {
        let slab = self.0.add(id / SLAB);
        &slab.get_or_init(|| (0..SLAB).map(|_| T::default()).collect())[(id % SLAB) as usize]
    }
}

/// A search on a stable route lies between the node's split keys and
/// shares their common prefix, even on a miss. An open end has none.
#[derive(Clone, Copy, Default)]
struct Bounds {
    low: Row,
    high: Row,
}

impl Bounds {
    fn skip(self, arena: &Reading<'_>) -> u32 {
        if self.low.is_none() || self.high.is_none() {
            return 0;
        }
        let (low, high) = (arena.key(self.low), arena.key(self.high));
        low.iter().zip(high).take_while(|(a, b)| a == b).count() as u32
    }
}

/// Zero padding preserves order for unequal heads. Equal heads, including
/// a short key and its zero extension, require the full comparison.
#[inline]
fn search<H: Ord>(
    len: usize,
    head: H,
    head_at: impl Fn(usize) -> H,
    compare: impl Fn(usize) -> Order,
) -> Result<usize, usize> {
    #[cfg(feature = "diagnostics")]
    work::visit();
    let (mut low, mut high) = (0, len);
    while low < high {
        let mid = (low + high) / 2;
        let order = head_at(mid).cmp(&head);
        #[cfg(feature = "diagnostics")]
        work::compare(order.is_eq());
        match order.then_with(|| compare(mid)) {
            Order::Less => low = mid + 1,
            Order::Greater => high = mid,
            Order::Equal => return Ok(mid),
        }
    }
    Err(low)
}

/// How the key of the record at `row` compares with `key`. A reader racing
/// with the writer may find no record and gives any answer.
#[inline]
fn order(arena: &Reading<'_>, row: Row, key: Key<'_>) -> Order {
    if row.is_none() {
        return Order::Less;
    }
    key.order(arena.key(row))
}

/// The occupied prefix of each array has the same order.
#[derive(Default)]
struct Leaf {
    version: SeqLock,
    /// Bytes every key that belongs here starts with.
    skip: AtomicU32,
    /// The leaf to the right, or 0: the first leaf is nobody's neighbour.
    next: AtomicU32,
    count: AtomicU8,
    heads: [AtomicU16; NODE_CAPACITY],
    /// The latest record of each key.
    rows: [AtomicU64; NODE_CAPACITY],
}

/// A leaf being split, before its halves are stored.
struct LeafParts {
    skip: u32,
    next: u32,
    count: usize,
    heads: [u16; NODE_CAPACITY],
    rows: [Row; NODE_CAPACITY],
}

impl Leaf {
    #[inline]
    fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed) as usize
    }

    #[inline]
    fn row(&self, at: usize) -> Row {
        // With the store's release: the record is in the arena.
        Row::from_bits(self.rows[at].load(Ordering::Acquire))
    }

    #[inline]
    fn set_row(&self, at: usize, row: Row) {
        self.rows[at].store(row.bits(), Ordering::Release);
    }

    #[inline]
    fn search(&self, key: Key<'_>, arena: &Reading<'_>) -> Result<usize, usize> {
        search(
            self.len(),
            u16::from_be_bytes(key.head(self.skip.load(Ordering::Relaxed))),
            |i| self.heads[i].load(Ordering::Relaxed),
            |i| order(arena, self.row(i), key),
        )
    }

    fn add(&self, at: usize, key: Key<'_>, row: Row) {
        let n = self.len();
        let head = u16::from_be_bytes(key.head(self.skip.load(Ordering::Relaxed)));
        self.version.begin();
        for i in (at..n).rev() {
            self.set_row(i + 1, self.row(i));
            let head = self.heads[i].load(Ordering::Relaxed);
            self.heads[i + 1].store(head, Ordering::Relaxed);
        }
        self.set_row(at, row);
        self.heads[at].store(head, Ordering::Relaxed);
        self.count.store(n as u8 + 1, Ordering::Relaxed);
        self.version.end();
    }

    fn load(&self) -> LeafParts {
        LeafParts {
            skip: self.skip.load(Ordering::Relaxed),
            next: self.next.load(Ordering::Relaxed),
            count: self.len(),
            heads: std::array::from_fn(|i| self.heads[i].load(Ordering::Relaxed)),
            rows: std::array::from_fn(|i| self.row(i)),
        }
    }

    fn store(&self, parts: &LeafParts) {
        self.version.begin();
        self.skip.store(parts.skip, Ordering::Relaxed);
        // With the load's acquire: the leaf it names is complete.
        self.next.store(parts.next, Ordering::Release);
        self.count.store(parts.count as u8, Ordering::Relaxed);
        for i in 0..parts.count {
            self.heads[i].store(parts.heads[i], Ordering::Relaxed);
            self.set_row(i, parts.rows[i]);
        }
        self.version.end();
    }

    /// The rows from `at` on and the leaf that follows them.
    #[inline]
    fn copy(&self, at: usize) -> Rows {
        let mut rows = Rows {
            rows: [Row::NONE; NODE_CAPACITY],
            at: at as u8,
            count: self.len() as u8,
            next: self.next.load(Ordering::Acquire),
        };
        for i in at..rows.count as usize {
            rows.rows[i] = self.row(i);
        }
        rows
    }
}

impl LeafParts {
    fn add(&mut self, at: usize, key: Key<'_>, row: Row) {
        self.rows.copy_within(at..self.count, at + 1);
        self.heads.copy_within(at..self.count, at + 1);
        self.rows[at] = row;
        self.heads[at] = u16::from_be_bytes(key.head(self.skip));
        self.count += 1;
    }

    fn set_bounds(&mut self, bounds: Bounds, arena: &Reading<'_>) {
        let skip = bounds.skip(arena);
        if self.skip != skip {
            self.skip = skip;
            for (head, &row) in self.heads.iter_mut().zip(&self.rows[..self.count]) {
                *head = u16::from_be_bytes(Key::plain(arena.key(row)).head(skip));
            }
        }
    }

    /// Makes room before inserting, so a leaf needs no overflow slot. Returns
    /// the right half, whose first key separates the two.
    fn split(
        &mut self,
        at: usize,
        key: Key<'_>,
        row: Row,
        bounds: Bounds,
        arena: &Reading<'_>,
    ) -> LeafParts {
        let mid = if bounds.high.is_none() && at == NODE_CAPACITY {
            NODE_CAPACITY
        } else {
            NODE_CAPACITY / 2
        };
        let cut = mid - usize::from(at < mid);
        let mut right = LeafParts {
            skip: self.skip,
            next: self.next,
            count: NODE_CAPACITY - cut,
            heads: [0; NODE_CAPACITY],
            rows: [Row::NONE; NODE_CAPACITY],
        };
        right.rows[..NODE_CAPACITY - cut].copy_from_slice(&self.rows[cut..]);
        right.heads[..NODE_CAPACITY - cut].copy_from_slice(&self.heads[cut..]);
        self.count = cut;
        if at < mid {
            self.add(at, key, row);
        } else {
            right.add(at - mid, key, row);
        }
        let middle = right.rows[0];
        let (low, high) = (bounds.low, bounds.high);
        self.set_bounds(Bounds { low, high: middle }, arena);
        right.set_bounds(Bounds { low: middle, high }, arena);
        right
    }
}

/// Children are separated by full keys in the arena: each separator names a
/// record of its key, not always the latest. All fields change only while
/// the tree's version is odd.
#[derive(Default)]
struct Branch {
    skip: AtomicU32,
    count: AtomicU8,
    heads: [AtomicU32; NODE_CAPACITY],
    separators: [AtomicU64; NODE_CAPACITY],
    children: [AtomicU32; NODE_CAPACITY],
}

/// A branch being changed, before it is stored. One extra child fits.
struct BranchParts {
    skip: u32,
    count: usize,
    heads: [u32; NODE_CAPACITY],
    separators: [Row; NODE_CAPACITY],
    children: [u32; NODE_CAPACITY + 1],
}

impl Branch {
    #[inline]
    fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed) as usize
    }

    #[inline]
    fn child(&self, at: usize) -> u32 {
        // With the store's release: the child is complete.
        self.children[at].load(Ordering::Acquire)
    }

    #[inline]
    fn separator(&self, at: usize) -> Row {
        Row::from_bits(self.separators[at].load(Ordering::Acquire))
    }

    #[inline]
    fn route(&self, key: Key<'_>, arena: &Reading<'_>) -> usize {
        match search(
            self.len().saturating_sub(1),
            u32::from_be_bytes(key.head(self.skip.load(Ordering::Relaxed))),
            |i| self.heads[i].load(Ordering::Relaxed),
            |i| order(arena, self.separator(i), key),
        ) {
            Ok(i) => i + 1,
            Err(i) => i,
        }
    }

    fn load(&self) -> BranchParts {
        BranchParts {
            skip: self.skip.load(Ordering::Relaxed),
            count: self.len(),
            heads: std::array::from_fn(|i| self.heads[i].load(Ordering::Relaxed)),
            separators: std::array::from_fn(|i| self.separator(i)),
            children: std::array::from_fn(|i| {
                self.children
                    .get(i)
                    .map_or(0, |child| child.load(Ordering::Relaxed))
            }),
        }
    }

    fn store(&self, parts: &BranchParts) {
        self.skip.store(parts.skip, Ordering::Relaxed);
        for i in 0..parts.count - 1 {
            self.heads[i].store(parts.heads[i], Ordering::Relaxed);
            self.separators[i].store(parts.separators[i].bits(), Ordering::Release);
        }
        for i in 0..parts.count {
            self.children[i].store(parts.children[i], Ordering::Release);
        }
        self.count.store(parts.count as u8, Ordering::Relaxed);
    }
}

impl BranchParts {
    fn new(first: u32) -> Self {
        let mut children = [0; NODE_CAPACITY + 1];
        children[0] = first;
        Self {
            skip: 0,
            count: 1,
            heads: [0; NODE_CAPACITY],
            separators: [Row::NONE; NODE_CAPACITY],
            children,
        }
    }

    fn head(&self, separator: Row, arena: &Reading<'_>) -> u32 {
        u32::from_be_bytes(Key::plain(arena.key(separator)).head(self.skip))
    }

    fn add(&mut self, at: usize, separator: Row, right: u32, arena: &Reading<'_>) {
        let n = self.count;
        self.heads.copy_within(at..n - 1, at + 1);
        self.separators.copy_within(at..n - 1, at + 1);
        self.children.copy_within(at + 1..n, at + 2);
        self.heads[at] = self.head(separator, arena);
        self.separators[at] = separator;
        self.children[at + 1] = right;
        self.count += 1;
    }

    fn set_bounds(&mut self, bounds: Bounds, arena: &Reading<'_>) {
        let skip = bounds.skip(arena);
        if self.skip != skip {
            self.skip = skip;
            for i in 0..self.count - 1 {
                self.heads[i] = self.head(self.separators[i], arena);
            }
        }
    }

    /// Splits a branch holding the extra child, which is at `at + 1`.
    fn split(&mut self, at: usize, bounds: Bounds, arena: &Reading<'_>) -> (Row, BranchParts) {
        let mid = if bounds.high.is_none() && at + 1 == NODE_CAPACITY {
            NODE_CAPACITY
        } else {
            self.count / 2
        };
        let separator = self.separators[mid - 1];
        let (low, high) = (bounds.low, bounds.high);
        let mut right = Self::new(self.children[mid]);
        right.set_bounds(
            Bounds {
                low: separator,
                high,
            },
            arena,
        );
        for i in mid..NODE_CAPACITY {
            right.add(i - mid, self.separators[i], self.children[i + 1], arena);
        }
        self.count = mid;
        self.set_bounds(
            Bounds {
                low,
                high: separator,
            },
            arena,
        );
        (separator, right)
    }
}

/// Where a key is, or belongs.
pub(super) struct Place {
    /// The branches above the leaf, root first, and the child taken in each.
    path: [(u32, u8); MAX_DEPTH],
    depth: usize,
    leaf: u32,
    at: usize,
    /// The latest record of the key, if the tree holds it.
    pub(super) row: Row,
}

/// How many nodes the writer has added.
pub(super) struct NodeCounts {
    leaves: u32,
    branches: u32,
}

pub(super) struct Tree {
    /// Levels of branches and the node at the top.
    root: AtomicU64,
    /// Odd while a split is under way.
    splits: SeqLock,
    leaves: Nodes<Leaf>,
    branches: Nodes<Branch>,
    arena: Arena,
    /// Last, so that memory is given back before its charge is.
    credit: Arc<Credit>,
}

impl Tree {
    pub(super) fn new(pool: &ChunkPool, slot: usize) -> (Self, NodeCounts) {
        let tree = Self {
            root: AtomicU64::new(0),
            splits: SeqLock::default(),
            leaves: Nodes::new(),
            branches: Nodes::new(),
            arena: Arena::new(pool, slot),
            credit: Arc::new(Credit::new(pool.ledger())),
        };
        tree.leaves.add(0);
        let counts = NodeCounts {
            leaves: 1,
            branches: 0,
        };
        (tree, counts)
    }

    pub(super) fn arena(&self) -> &Arena {
        &self.arena
    }

    pub(super) fn credit(&self) -> &Arc<Credit> {
        &self.credit
    }

    #[inline]
    fn root(&self) -> (usize, u32) {
        let root = self.root.load(Ordering::Acquire);
        ((root >> 32) as usize, root as u32)
    }

    /// The leaf `key` belongs in and the version it had then. Both hold as
    /// long as that version does, because a split changes it too.
    #[inline]
    fn leaf_for(&self, key: Key<'_>, arena: &Reading<'_>) -> (&Leaf, u64) {
        loop {
            let splits = self.splits.stable();
            let (depth, mut id) = self.root();
            for _ in 0..depth {
                let branch = self.branches.get(id);
                id = branch.child(branch.route(key, arena));
            }
            let leaf = self.leaves.get(id);
            let version = leaf.version.stable();
            if self.splits.unchanged(splits) {
                #[cfg(test)]
                if let Some(pause) = AFTER_ROUTE.take() {
                    pause();
                }
                return (leaf, version);
            }
        }
    }

    /// The latest record of `key`.
    #[inline]
    pub(super) fn find(&self, key: Key<'_>, arena: &Reading<'_>) -> Option<Row> {
        loop {
            let (leaf, version) = self.leaf_for(key, arena);
            let found = leaf.search(key, arena).map(|at| leaf.row(at));
            if leaf.version.unchanged(version) {
                return found.ok();
            }
        }
    }

    /// The latest record of each key at or above `start`, in key order. Keys
    /// added while it runs may or may not be among them.
    #[inline]
    pub(super) fn rows_from(&self, start: Key<'_>) -> Rows {
        let arena = &self.arena.reading();
        loop {
            let (leaf, version) = self.leaf_for(start, arena);
            let at = leaf.search(start, arena).unwrap_or_else(|at| at);
            let rows = leaf.copy(at);
            if leaf.version.unchanged(version) {
                return rows;
            }
        }
    }

    /// Finds `key` for the writer. `last` says that it lies above every key
    /// of the tree, which saves the search.
    pub(super) fn locate(&self, key: Key<'_>, last: bool) -> Place {
        let arena = &self.arena.reading();
        let mut path = [(0, 0); MAX_DEPTH];
        let (depth, mut id) = self.root();
        for step in &mut path[..depth] {
            let branch = self.branches.get(id);
            let at = if last {
                branch.len() - 1
            } else {
                branch.route(key, arena)
            };
            *step = (id, at as u8);
            id = branch.child(at);
        }
        let leaf = self.leaves.get(id);
        let found = if last {
            Err(leaf.len())
        } else {
            leaf.search(key, arena)
        };
        let (at, row) = match found {
            Ok(at) => (at, leaf.row(at)),
            Err(at) => (at, Row::NONE),
        };
        Place {
            path,
            depth,
            leaf: id,
            at,
            row,
        }
    }

    /// Adds a record of `key` at the place [`locate`](Self::locate) found
    /// for it. Only the table's writer may call this, and no other record may
    /// have been added in between.
    pub(super) fn put(
        &self,
        place: &Place,
        key: Key<'_>,
        seq: u64,
        value: Option<&[u8]>,
        counts: &mut NodeCounts,
    ) {
        let row = self.arena.append(key, seq, value, place.row);
        let leaf = self.leaves.get(place.leaf);
        if !place.row.is_none() {
            leaf.set_row(place.at, row);
        } else if leaf.len() < NODE_CAPACITY {
            leaf.add(place.at, key, row);
        } else {
            self.split(place, key, row, counts);
        }
    }

    /// The split keys around the node the steps of `path` lead to.
    fn bounds(&self, path: &[(u32, u8)]) -> Bounds {
        let mut bounds = Bounds::default();
        for &(id, at) in path {
            let (branch, at) = (self.branches.get(id), at as usize);
            if at > 0 {
                bounds.low = branch.separator(at - 1);
            }
            if at + 1 < branch.len() {
                bounds.high = branch.separator(at);
            }
        }
        bounds
    }

    fn split(&self, place: &Place, key: Key<'_>, row: Row, counts: &mut NodeCounts) {
        let arena = &self.arena.reading();
        let path = &place.path[..place.depth];
        let leaf = self.leaves.get(place.leaf);
        let mut left = leaf.load();
        let right = left.split(place.at, key, row, self.bounds(path), arena);
        let id = counts.leaves;
        counts.leaves += 1;
        self.leaves.add(id).store(&right);
        left.next = id;
        let mut added = Some((right.rows[0], id));

        // Readers wait while the parts change places, so all of them are
        // ready before, and only stores, which cannot fail, are left.
        let mut changed = Vec::with_capacity(1);
        for (level, &(id, at)) in path.iter().enumerate().rev() {
            let Some((separator, right)) = added.take() else {
                break;
            };
            let branch = self.branches.get(id);
            let mut parts = branch.load();
            parts.add(at as usize, separator, right, arena);
            if parts.count > NODE_CAPACITY {
                let bounds = self.bounds(&path[..level]);
                let (separator, right) = parts.split(at as usize, bounds, arena);
                added = Some((separator, self.add_branch(&right, counts)));
            }
            changed.push((branch, parts));
        }
        let root = added.map(|(separator, right)| {
            let (depth, top) = self.root();
            assert!(depth + 2 < MAX_DEPTH, "a budget cannot fill a deeper tree");
            let mut parts = BranchParts::new(top);
            parts.add(0, separator, right, arena);
            let id = self.add_branch(&parts, counts);
            (depth as u64 + 1) << 32 | u64::from(id)
        });

        self.splits.begin();
        leaf.store(&left);
        for (branch, parts) in &changed {
            branch.store(parts);
        }
        if let Some(root) = root {
            self.root.store(root, Ordering::Release);
        }
        self.splits.end();
    }

    fn add_branch(&self, parts: &BranchParts, counts: &mut NodeCounts) -> u32 {
        let id = counts.branches;
        counts.branches += 1;
        let branch = self.branches.add(id);
        branch.store(parts);
        // A reader may see a larger count before the new child. Give even
        // unused slots a child one level down. The link that first makes
        // this branch reachable publishes these stores too.
        for child in &branch.children[parts.count..] {
            child.store(parts.children[0], Ordering::Relaxed);
        }
        id
    }

    /// The latest record of the greatest key below `end`. For a tree that
    /// takes no more writes.
    pub(super) fn before(&self, end: Key<'_>) -> Option<Row> {
        let place = self.locate(end, false);
        if place.at > 0 {
            return Some(self.leaves.get(place.leaf).row(place.at - 1));
        }
        let level = (0..place.depth).rev().find(|&i| place.path[i].1 > 0)?;
        let (id, at) = place.path[level];
        let mut id = self.branches.get(id).child(at as usize - 1);
        for _ in level + 1..place.depth {
            let branch = self.branches.get(id);
            id = branch.child(branch.len() - 1);
        }
        let leaf = self.leaves.get(id);
        Some(leaf.row(leaf.len() - 1))
    }

    /// The separators of the first level of branches with `want` of them, or
    /// else of the last. For a tree that takes no more writes.
    pub(super) fn separators(&self, want: usize) -> Vec<Row> {
        let (depth, top) = self.root();
        let (mut level, mut rows) = (vec![top], Vec::new());
        for _ in 0..depth {
            if rows.len() >= want {
                break;
            }
            let branches = || level.iter().map(|&id| self.branches.get(id));
            rows = branches()
                .flat_map(|b| (0..b.len() - 1).map(|i| b.separator(i)))
                .collect();
            level = branches()
                .flat_map(|b| (0..b.len()).map(|i| b.child(i)))
                .collect();
        }
        rows
    }

    /// The number of entries in each leaf, left to right.
    #[cfg(test)]
    pub(super) fn leaf_sizes(&self) -> Vec<usize> {
        let (mut sizes, mut id) = (Vec::new(), 0);
        loop {
            let leaf = self.leaves.get(id);
            sizes.push(leaf.len());
            id = leaf.next.load(Ordering::Relaxed);
            if id == 0 {
                return sizes;
            }
        }
    }
}

/// What is left of one copied leaf, and the leaf to copy next.
#[derive(Default)]
pub(super) struct Rows {
    rows: [Row; NODE_CAPACITY],
    at: u8,
    count: u8,
    next: u32,
}

impl Rows {
    #[inline]
    pub(super) fn next(&mut self, tree: &Tree) -> Option<Row> {
        while self.at >= self.count {
            if self.next == 0 {
                return None;
            }
            let leaf = tree.leaves.get(self.next);
            loop {
                let version = leaf.version.stable();
                let rows = leaf.copy(0);
                if leaf.version.unchanged(version) {
                    *self = rows;
                    break;
                }
            }
        }
        let row = self.rows[self.at as usize];
        self.at += 1;
        Some(row)
    }

    /// The row after the last one returned, if its leaf was copied already.
    #[inline]
    pub(super) fn peek(&self) -> Option<Row> {
        (self.at < self.count).then(|| self.rows[self.at as usize])
    }
}

/// A position in the records of a table as of one of its states. Holds a
/// copy of its record if that is still in the page being filled.
#[derive(Default)]
pub(super) struct Position {
    rows: Rows,
    row: Row,
    copy: Vec<u8>,
}

impl Position {
    /// Moves before the first key at or above `start`.
    #[inline]
    pub(super) fn seek(&mut self, tree: &Tree, start: Key<'_>) {
        self.rows = tree.rows_from(start);
        self.row = Row::NONE;
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.copy.capacity()
    }

    /// Moves to the next key that has a record at or below `bound`.
    #[inline]
    pub(super) fn advance(&mut self, tree: &Tree, bound: u64) -> bool {
        while let Some(row) = self.rows.next(tree) {
            let arena = tree.arena.reading();
            if let Some(row) = arena.version(row, bound) {
                self.row = row;
                arena.copy_open(row, &mut self.copy);
                return true;
            }
        }
        self.row = Row::NONE;
        false
    }

    /// The record moved to last, if there was one.
    #[inline]
    pub(super) fn record<'a>(&'a self, tree: &'a Tree) -> Option<Record<'a>> {
        if self.row.is_none() {
            None
        } else if self.copy.is_empty() {
            tree.arena.borrow(self.row)
        } else {
            Some(arena::copied(&self.copy))
        }
    }
}

/// A reader can see the next count before it sees the corresponding
/// child store. Follow the old contents of that slot, as it would do
/// before checking the split version.
#[test]
fn a_stale_child_slot_still_leads_down_one_level() {
    let mut table = super::Memtable::new(8 << 20, None);
    let n = NODE_CAPACITY.pow(3) as u64 + 1;
    for i in 0..n {
        table.put(&(2 * i).to_be_bytes(), i, b"").unwrap();
    }
    // A split near the start gives branch zero a child whose leaf id
    // is beyond the end of the much smaller array of branches.
    let middle = 2 * (NODE_CAPACITY / 2 - 2) * NODE_CAPACITY + 1;
    table.put(&(middle as u64).to_be_bytes(), n, b"").unwrap();
    let tree = &table.0.tree.0;
    let (depth, top) = tree.root();
    assert_eq!(depth, 3);
    let root = tree.branches.get(top);
    let slot = root.len();
    let stale = root.child(slot);
    for i in n..2 * n {
        table.put(&(2 * i).to_be_bytes(), i + 1, b"").unwrap();
    }
    let tree = &table.0.tree.0;
    let arena = &tree.arena.reading();
    let key = Key::plain(&[0xff; 8]);
    assert_eq!(tree.branches.get(top).route(key, arena), slot);
    let mut id = stale;
    for _ in 1..depth {
        let branch = tree.branches.get(id);
        id = branch.child(branch.route(key, arena));
    }
    tree.leaves.get(id);
}
