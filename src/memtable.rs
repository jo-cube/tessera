//! Bounded mutable storage and its conversion into immutable runs.
//!
//! A [`Memtable`] accepts updates. [`Memtable::freeze`] consumes it and returns
//! a [`FrozenMemtable`], which has no way to change, and
//! [`FrozenMemtable::flush_with`] builds compressed runs from it.
//!
//! # Versions
//!
//! A table is a copy-on-write B+ tree. Snapshots share every node and the
//! arena's chunk handles; copying the handles costs O(number of chunks).
//! Later writes copy shared nodes on their path and, when appending to a
//! shared partial chunk, copy that chunk first. No record straddles chunks.
//! Each tree holds only the latest update of each key it saw: the versions are
//! the trees, not chains inside one.
//!
//! An update replaces the previous update of its key in the table. A delete is
//! stored as a tombstone, even when the table holds nothing for that key,
//! because older runs may.
//!
//! # Sequence numbers
//!
//! The caller assigns sequence numbers, and a memtable only checks them. Every
//! accepted update must have a sequence number above all earlier ones in the
//! table, and above the `after` given to its constructor, so that a table can
//! continue from its frozen predecessor. Updates are never reordered.
//!
//! Every value of `u64` is usable. After `u64::MAX` no number is larger, so
//! every further update is rejected as
//! [`SequenceNotIncreasing`](TableError::SequenceNotIncreasing). Nothing is
//! ever incremented, so nothing can wrap.
//!
//! A rejected update changes nothing, and its sequence number stays unused, so
//! it may be retried with the same number.
//!
//! # Memory
//!
//! A table admits an update only if its charged bytes stay within the budget.
//! The charge is arena bytes used (including overwritten garbage), plus
//! [`ENTRY_OVERHEAD`] per live key and any history pinned by snapshots.
//! Overwrites and deletes append key/value bytes and never free old payloads.
//! A full table must be rotated even when an overwrite would shrink its value.
//!
//! A write descends the tree once, copying shared nodes as it goes. While
//! snapshots share storage, it is admitted on an upper bound, every node on
//! its path and the partial arena chunk, and only when that does not fit on
//! its exact charge, which takes one more descent; a refusal always reports
//! the exact charge.
//!
//! Copied nodes and the used part of a copied arena chunk are charged as
//! [`MemoryUsage::pinned`] until the oldest snapshot needing them is gone.
//! This is an upper estimate when snapshots are dropped out of order; it
//! falls to zero when all snapshots are dropped. Arena garbage remains charged.
//!
//! The charge estimates used bytes, not resident memory. Chunk padding and
//! the bounded free reserve are reported by the engine's pool counters.
//! Records larger than a chunk have exact allocations outside the pool.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, Record, Value, Version};
use crate::chunk::ChunkPool;

#[cfg(test)]
use crate::run::TARGET_BLOCK_COMPRESSED;
use crate::run::{Encoding, RECORD_INPUT_OVERHEAD, Run, RunBuilder};
mod arena;
#[cfg(feature = "diagnostics")]
mod work;
use arena::{Arena, Location};
#[cfg(feature = "diagnostics")]
pub use work::{TreeWork, take_tree_work};
pub(crate) mod credit;
use credit::Credit;

#[cfg(test)]
mod tests;

/// Bytes charged per entry beyond its key and value.
///
/// On 64-bit targets a half-full leaf costs about 54 bytes per key.
/// The remaining allowance covers branches and typical allocator rounding.
pub const ENTRY_OVERHEAD: usize = 80;

/// Input per output run suggested for [`FrozenMemtable::flush_with`].
pub const TARGET_RUN_LEN: usize = 64 << 20;

pub use crate::run::MAX_TARGET_RUN_LEN;

const FLUSHABLE: &str = "records are ordered, within the limits, and fit in one run";

/// The most entries in a leaf or children in a branch.
const NODE_CAPACITY: usize = 32;

/// Every node off the right edge holds at least half of [`NODE_CAPACITY`],
/// so a tree this deep would hold more entries than a budget can charge.
const MAX_DEPTH: usize = 16;

/// The bytes of a reference-counted allocation's counts.
const ARC_HEADER: usize = 2 * size_of::<usize>();

/// Each node occupies one allocation, including its arrays.
const NODE_BYTES: usize = ARC_HEADER + size_of::<Node>();

/// A key as a table stores it: a prefix, such as a keyspace's, followed
/// by the caller's key. Comparisons treat it as the two concatenated,
/// without building that.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Key<'a> {
    pub(crate) prefix: &'a [u8],
    pub(crate) key: &'a [u8],
}

impl<'a> Key<'a> {
    /// `key` with no prefix.
    pub(crate) fn plain(key: &'a [u8]) -> Self {
        Self { prefix: &[], key }
    }

    fn len(&self) -> usize {
        self.prefix.len() + self.key.len()
    }

    /// First N bytes after a known common prefix, possibly crossing the
    /// boundary between the keyspace and user key.
    #[inline]
    fn head<const N: usize>(self, skip: u32) -> [u8; N] {
        let skip = skip as usize;
        let mut bytes = [0; N];
        if skip >= self.prefix.len() {
            let suffix = &self.key[skip - self.prefix.len()..];
            if let Some(head) = suffix.first_chunk() {
                return *head;
            }
            bytes[..suffix.len()].copy_from_slice(suffix);
        } else {
            let prefix = &self.prefix[skip..];
            let n = N.min(prefix.len());
            bytes[..n].copy_from_slice(&prefix[..n]);
            let m = (N - n).min(self.key.len());
            bytes[n..n + m].copy_from_slice(&self.key[..m]);
        }
        bytes
    }

    /// How a stored key compares with this one.
    fn order(&self, stored: &[u8]) -> Ordering {
        if let &[prefix] = self.prefix {
            return match stored.split_first() {
                Some((&first, rest)) => first.cmp(&prefix).then_with(|| rest.cmp(self.key)),
                None => Ordering::Less,
            };
        }
        let shared = self.prefix.len().min(stored.len());
        match stored[..shared].cmp(&self.prefix[..shared]) {
            Ordering::Equal if stored.len() < self.prefix.len() => Ordering::Less,
            Ordering::Equal => stored[shared..].cmp(self.key),
            order => order,
        }
    }
}

/// High bit of [`Slot::key_len_and_flag`] marks a tombstone; stored keys are
/// at most `MAX_KEY_LEN + MAX_PREFIX_LEN`, far below `1 << 31`.
const TOMBSTONE_BIT: u32 = 1 << 31;

/// The latest update of one key in one tree. The arena also keeps overwritten
/// payloads until its last table or snapshot is dropped.
#[derive(Clone, Copy, Default)]
struct Slot {
    seq: u64,
    data: Location,
    key_len_and_flag: u32,
}

impl Slot {
    fn new(key: Key<'_>, seq: u64, value: Option<&[u8]>, arena: &mut Arena) -> (Self, usize) {
        let (data, copied) = arena.append(&[key.prefix, key.key, value.unwrap_or_default()]);
        let key_len = key.len() as u32;
        debug_assert!(key_len & TOMBSTONE_BIT == 0);
        (
            Self {
                seq,
                data,
                key_len_and_flag: key_len | if value.is_none() { TOMBSTONE_BIT } else { 0 },
            },
            copied,
        )
    }
    fn key_len(&self) -> usize {
        (self.key_len_and_flag & !TOMBSTONE_BIT) as usize
    }
    fn key_location(&self) -> Location {
        self.data.prefix(self.key_len())
    }
    fn is_tombstone(&self) -> bool {
        self.key_len_and_flag & TOMBSTONE_BIT != 0
    }
    fn key<'a>(&self, arena: &'a Arena) -> &'a [u8] {
        &arena.get(self.data)[..self.key_len()]
    }
    fn value<'a>(&self, arena: &'a Arena) -> Value<'a> {
        if self.is_tombstone() {
            Value::Tombstone
        } else {
            Value::Bytes(&arena.get(self.data)[self.key_len()..])
        }
    }
    fn value_len(&self, arena: &Arena) -> usize {
        arena.get(self.data).len() - self.key_len()
    }
}

/// Every search reaching a node lies between its two split keys. It
/// therefore shares their common prefix, even on a miss. An open end
/// uses the empty key (a separator always has a smaller key to its left).
#[derive(Clone, Copy, Default)]
struct Bounds {
    low: Location,
    high: Location,
}

impl Bounds {
    fn skip(self, arena: &Arena) -> u32 {
        arena
            .get(self.low)
            .iter()
            .zip(arena.get(self.high))
            .take_while(|(a, b)| a == b)
            .count() as u32
    }
}

enum Node {
    Leaf(Leaf),
    Branch(Branch),
}

/// The occupied prefix of each array has the same order.
#[derive(Clone, Default)]
struct Leaf {
    skip: u32,
    count: u8,
    heads: [u16; NODE_CAPACITY],
    slots: [Slot; NODE_CAPACITY],
}

/// Children are separated by full keys in the arena. The separator stays
/// valid on overwrite because the arena is append-only. One extra child
/// fits during a split.
#[derive(Clone)]
struct Branch {
    skip: u32,
    count: u8,
    heads: [u32; NODE_CAPACITY],
    separators: [Location; NODE_CAPACITY],
    children: [Option<Arc<Node>>; NODE_CAPACITY + 1],
}

impl Clone for Node {
    fn clone(&self) -> Self {
        #[cfg(feature = "diagnostics")]
        work::copied(NODE_BYTES);
        match self {
            Self::Leaf(leaf) => Self::Leaf(leaf.clone()),
            Self::Branch(branch) => Self::Branch(branch.clone()),
        }
    }
}

/// Zero padding preserves order for unequal heads. Equal heads, including
/// a short key and its zero extension, require the full comparison.
#[inline]
fn search<H: Ord>(
    heads: &[H],
    head: H,
    compare: impl Fn(usize) -> Ordering,
) -> Result<usize, usize> {
    #[cfg(feature = "diagnostics")]
    work::visit();
    let (mut low, mut high) = (0, heads.len());
    while low < high {
        let mid = (low + high) / 2;
        let order = heads[mid].cmp(&head);
        #[cfg(feature = "diagnostics")]
        work::compare(order.is_eq());
        match order.then_with(|| compare(mid)) {
            Ordering::Less => low = mid + 1,
            Ordering::Greater => high = mid,
            Ordering::Equal => return Ok(mid),
        }
    }
    Err(low)
}

impl Leaf {
    fn len(&self) -> usize {
        self.count as usize
    }

    fn search(&self, key: Key<'_>, arena: &Arena) -> Result<usize, usize> {
        search(
            &self.heads[..self.len()],
            u16::from_be_bytes(key.head(self.skip)),
            |i| key.order(self.slots[i].key(arena)),
        )
    }

    fn add(&mut self, at: usize, key: Key<'_>, slot: Slot) {
        let n = self.len();
        self.slots.copy_within(at..n, at + 1);
        self.heads.copy_within(at..n, at + 1);
        self.slots[at] = slot;
        self.heads[at] = u16::from_be_bytes(key.head(self.skip));
        self.count += 1;
    }

    fn set_bounds(&mut self, bounds: Bounds, arena: &Arena) {
        let skip = bounds.skip(arena);
        if self.skip != skip {
            self.skip = skip;
            for i in 0..self.len() {
                let key = Key::plain(self.slots[i].key(arena));
                self.heads[i] = u16::from_be_bytes(key.head(skip));
            }
        }
    }

    /// Make room before inserting so a leaf needs no overflow slot.
    fn split(
        &mut self,
        at: usize,
        key: Key<'_>,
        slot: Slot,
        bounds: Bounds,
        arena: &Arena,
    ) -> Split {
        let mid = if bounds.high.is_empty() && at == NODE_CAPACITY {
            NODE_CAPACITY
        } else {
            NODE_CAPACITY / 2
        };
        let cut = mid - usize::from(at < mid);
        let mut right = Leaf {
            skip: self.skip,
            count: (NODE_CAPACITY - cut) as u8,
            ..Leaf::default()
        };
        let n = right.len();
        right.slots[..n].copy_from_slice(&self.slots[cut..]);
        right.heads[..n].copy_from_slice(&self.heads[cut..]);
        self.count = cut as u8;
        if at < mid {
            self.add(at, key, slot);
        } else {
            right.add(at - mid, key, slot);
        }
        let sep = right.slots[0].key_location();
        self.set_bounds(
            Bounds {
                high: sep,
                ..bounds
            },
            arena,
        );
        right.set_bounds(Bounds { low: sep, ..bounds }, arena);
        (sep, Arc::new(Node::Leaf(right)))
    }
}

impl Branch {
    fn new(first: Arc<Node>) -> Self {
        let mut children = [const { None }; NODE_CAPACITY + 1];
        children[0] = Some(first);
        Self {
            skip: 0,
            count: 1,
            heads: [0; NODE_CAPACITY],
            separators: [Location::default(); NODE_CAPACITY],
            children,
        }
    }

    fn len(&self) -> usize {
        self.count as usize
    }

    fn child(&self, at: usize) -> &Arc<Node> {
        self.children[at].as_ref().expect("occupied child")
    }

    fn route(&self, key: Key<'_>, arena: &Arena) -> usize {
        match search(
            &self.heads[..self.len() - 1],
            u32::from_be_bytes(key.head(self.skip)),
            |i| key.order(arena.get(self.separators[i])),
        ) {
            Ok(i) => i + 1,
            Err(i) => i,
        }
    }

    fn bounds(&self, at: usize, parent: Bounds) -> Bounds {
        Bounds {
            low: if at == 0 {
                parent.low
            } else {
                self.separators[at - 1]
            },
            high: if at + 1 == self.len() {
                parent.high
            } else {
                self.separators[at]
            },
        }
    }

    fn add(&mut self, at: usize, sep: Location, right: Arc<Node>, arena: &Arena) {
        let n = self.len();
        self.heads.copy_within(at..n - 1, at + 1);
        self.separators.copy_within(at..n - 1, at + 1);
        self.children[at + 1..=n].rotate_right(1);
        self.children[at + 1] = Some(right);
        self.separators[at] = sep;
        self.heads[at] = u32::from_be_bytes(Key::plain(arena.get(sep)).head(self.skip));
        self.count += 1;
    }

    fn set_bounds(&mut self, bounds: Bounds, arena: &Arena) {
        let skip = bounds.skip(arena);
        if self.skip != skip {
            self.skip = skip;
            for i in 0..self.len() - 1 {
                let key = Key::plain(arena.get(self.separators[i]));
                self.heads[i] = u32::from_be_bytes(key.head(skip));
            }
        }
    }

    fn split(&mut self, at: usize, bounds: Bounds, arena: &Arena) -> Split {
        let mid = if bounds.high.is_empty() && at + 1 == NODE_CAPACITY {
            NODE_CAPACITY
        } else {
            self.len() / 2
        };
        let sep = self.separators[mid - 1];
        let mut right = Self::new(self.children[mid].take().unwrap());
        right.set_bounds(Bounds { low: sep, ..bounds }, arena);
        for i in mid..NODE_CAPACITY {
            right.add(
                i - mid,
                self.separators[i],
                self.children[i + 1].take().unwrap(),
                arena,
            );
        }
        self.count = mid as u8;
        self.set_bounds(
            Bounds {
                high: sep,
                ..bounds
            },
            arena,
        );
        (sep, Arc::new(Node::Branch(right)))
    }
}

#[cfg(test)]
thread_local! {
    /// Root-to-leaf descents that writes on this thread made: plans and writes.
    static DESCENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts one descent of a write on this thread.
fn note_descent() {
    #[cfg(test)]
    DESCENTS.with(|count| count.set(count.get() + 1));
}

/// The descents writes on this thread have made so far.
#[cfg(test)]
pub(crate) fn descents() -> usize {
    DESCENTS.with(std::cell::Cell::get)
}

/// Returns the node to change in place, copying it first if another tree
/// shares it, and adds what the copy leaves to the sharers to `detached`.
///
/// Snapshots, the only other source of references, need shared access to
/// the table and so cannot be taken during a write, and nodes have no weak
/// ones, so a count above one can only fall before the copy is decided. It
/// then counts a copy that is not made, which overstates `detached`, as the
/// plan does.
fn unshare<'n>(node: &'n mut Arc<Node>, detached: &mut usize) -> &'n mut Node {
    if Arc::strong_count(node) > 1 {
        *detached += NODE_BYTES;
    }
    Arc::make_mut(node)
}

type Split = (Location, Arc<Node>);

/// Copy shared nodes on the path to the update. Return the old value
/// length on replacement and the new right sibling on a split.
fn insert(
    node: &mut Arc<Node>,
    key: Key<'_>,
    slot: Slot,
    append: bool,
    bounds: Bounds,
    detached: &mut usize,
    arena: &Arena,
) -> (Option<usize>, Option<Split>) {
    match unshare(node, detached) {
        Node::Leaf(leaf) => {
            let found = if append {
                Err(leaf.len())
            } else {
                leaf.search(key, arena)
            };
            match found {
                Ok(at) => {
                    let old = std::mem::replace(&mut leaf.slots[at], slot);
                    (Some(old.value_len(arena)), None)
                }
                Err(at) if leaf.len() == NODE_CAPACITY => {
                    (None, Some(leaf.split(at, key, slot, bounds, arena)))
                }
                Err(at) => {
                    leaf.add(at, key, slot);
                    (None, None)
                }
            }
        }
        Node::Branch(branch) => {
            let at = if append {
                branch.len() - 1
            } else {
                branch.route(key, arena)
            };
            let child_bounds = branch.bounds(at, bounds);
            let (released, split) = insert(
                branch.children[at].as_mut().expect("occupied child"),
                key,
                slot,
                append,
                child_bounds,
                detached,
                arena,
            );
            let Some((separator, right)) = split else {
                return (released, None);
            };
            branch.add(at, separator, right, arena);
            (
                released,
                (branch.len() > NODE_CAPACITY).then(|| branch.split(at, bounds, arena)),
            )
        }
    }
}

/// A snapshot as its table tracks it.
struct View {
    /// Dead once the snapshot is dropped.
    pin: Weak<()>,
    /// The table's `detached` when it was taken.
    mark: usize,
}

impl View {
    fn is_alive(&self) -> bool {
        self.pin.strong_count() > 0
    }
}

/// The snapshots taken since the table last changed. All hold the tree as it
/// is now, so each one's `mark` equals the table's `detached`.
#[derive(Default)]
struct Recent {
    views: Vec<View>,
    /// The latest of them, handed to every snapshot until the table changes.
    latest: Weak<FrozenMemtable>,
}

/// The charge and pins of the trees of one table.
struct Table {
    arena: Arena,
    root: Arc<Node>,
    /// Highest key written, still valid after an overwrite.
    maximum: Option<Location>,
    /// A snapshot releases its view after its allocations, before its credit.
    _pin: Option<Arc<()>>,
    depth: usize,
    len: usize,
    /// Charged for the entries of this tree.
    live: usize,
    budget: usize,
    last_seq: Option<u64>,
    /// Bytes this table has copied or replaced while another tree shared
    /// them, ever. Only grows.
    detached: usize,
    /// Each snapshot not yet seen dropped, oldest first, except those still
    /// in `recent`. What was detached since the oldest live one may still be
    /// held. Only the writer changes it.
    views: VecDeque<View>,
    /// Snapshots take shared access to the table, so they record themselves
    /// here; the writer moves them to `views` before it changes anything.
    /// Leaving them out of `views` until then changes no charge: their marks
    /// equal `detached`, so they pin nothing yet.
    recent: Mutex<Recent>,
    /// Held by the table and by every tree taken from it, so that a source
    /// handed to others can be followed until the last of them is dropped.
    /// Keep this after `arena` and `root` so a snapshot drops both before
    /// releasing the family reference used by batch admission.
    family: Arc<()>,
    credit: Credit,
}

impl Table {
    fn new(budget: usize, last_seq: Option<u64>, pool: &ChunkPool, slot: usize) -> Self {
        Self {
            arena: Arena::with_slot(pool, slot),
            root: Arc::new(Node::Leaf(Leaf::default())),
            maximum: None,
            _pin: None,
            depth: 1,
            len: 0,
            live: 0,
            budget,
            last_seq,
            detached: 0,
            views: VecDeque::new(),
            recent: Mutex::default(),
            family: Arc::new(()),
            credit: Credit::new(pool.ledger()),
        }
    }

    /// Moves the snapshots taken since the last change to `views`, so that
    /// none is handed out again once the table changes.
    fn settle_views(&mut self) {
        let recent = self
            .recent
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if !recent.views.is_empty() {
            self.views.retain(View::is_alive);
            self.views.extend(recent.views.drain(..));
            recent.latest = Weak::new();
        }
    }

    fn pinned(&self) -> usize {
        self.views
            .iter()
            .find(|view| view.is_alive())
            .map_or(0, |view| self.detached - view.mark)
    }

    /// Whether `key` has a slot, and what writing it would detach: every
    /// node from the first shared one down. Others can only drop references,
    /// so the write itself detaches no more than this.
    fn plan(&self, key: Key<'_>) -> (bool, usize) {
        note_descent();
        let (mut node, mut shared, mut detach) = (&self.root, false, 0);
        loop {
            shared |= Arc::strong_count(node) > 1;
            if shared {
                detach += NODE_BYTES;
            }
            match &**node {
                Node::Branch(branch) => node = branch.child(branch.route(key, &self.arena)),
                Node::Leaf(leaf) => return (leaf.search(key, &self.arena).is_ok(), detach),
            }
        }
    }

    /// The most nodes one write can detach: every node on its path. Nodes a
    /// write creates are its own, so a path holds no more shared nodes than
    /// the tree had levels before the write.
    fn detach_bound(&self) -> usize {
        self.depth * NODE_BYTES
    }

    fn write(&mut self, key: Key<'_>, seq: u64, value: Value<'_>) -> Result<(), TableError> {
        let bytes = match value {
            Value::Bytes(bytes) => Some(bytes),
            Value::Tombstone => None,
        };
        let value_len = bytes.map_or(0, <[u8]>::len);
        // The prefix is the table user's, so the limit is on the caller's key.
        if key.key.len() > MAX_KEY_LEN {
            return Err(TableError::KeyTooLong { len: key.key.len() });
        }
        if value_len > MAX_VALUE_LEN {
            return Err(TableError::ValueTooLong { len: value_len });
        }
        if let Some(last) = self.last_seq.filter(|&last| seq <= last) {
            return Err(TableError::SequenceNotIncreasing { seq, last });
        }
        // Both lengths are within the limits above, so this cannot overflow.
        let appended = key.len() + value_len;
        let charge = appended + ENTRY_OVERHEAD;
        if charge > self.budget {
            return Err(TableError::RecordExceedsBudget {
                charge,
                budget: self.budget,
            });
        }
        self.settle_views();
        while self.views.front().is_some_and(|view| !view.is_alive()) {
            self.views.pop_front();
        }
        let available = self.budget.saturating_sub(self.memory().charged);
        // An upper bound that needs no descent: a new entry and, while another
        // tree may share storage, every node on the path and the partial
        // chunk. Only when it does not fit is the exact charge planned, so
        // refusals follow the exact charge.
        let shared = !self.views.is_empty() || Arc::get_mut(&mut self.family).is_none();
        let bound = if shared {
            charge + self.detach_bound() + self.arena.copy_charge(appended)
        } else {
            charge
        };
        let reserve = if bound <= available {
            bound
        } else {
            let (found, detach) = self.plan(key);
            let needed = appended
                + usize::from(!found) * ENTRY_OVERHEAD
                + detach
                + self.arena.copy_charge(appended);
            if needed > available {
                return Err(TableError::BudgetExceeded { needed, available });
            }
            needed
        };
        self.credit.reserve(reserve);
        note_descent();
        // One comparison bypasses every search on an ascending write,
        // including nodes with no upper bound to shorten their heads.
        let append = self.maximum.is_none_or(|last| {
            #[cfg(feature = "diagnostics")]
            work::compare(true);
            key.order(self.arena.get(last)).is_lt()
        });
        let (slot, copied) = Slot::new(key, seq, bytes, &mut self.arena);
        self.detached += copied;
        if append {
            self.maximum = Some(slot.key_location());
        }
        let (released, split) = insert(
            &mut self.root,
            key,
            slot,
            append,
            Bounds::default(),
            &mut self.detached,
            &self.arena,
        );
        if let Some((separator, right)) = split {
            let mut root = Branch::new(Arc::clone(&self.root));
            root.add(0, separator, right, &self.arena);
            self.root = Arc::new(Node::Branch(root));
            self.depth += 1;
            assert!(self.depth < MAX_DEPTH, "a budget cannot fill a deeper tree");
        }
        match released {
            Some(old_value_len) => self.live = self.live - old_value_len + value_len,
            None => {
                self.len += 1;
                self.live += charge;
            }
        }
        self.last_seq = Some(seq);
        self.credit
            .spent(self.arena.used() + self.len * ENTRY_OVERHEAD, self.detached);
        Ok(())
    }

    fn get(&self, key: Key<'_>) -> Option<Version<'_>> {
        let mut node = &*self.root;
        loop {
            match node {
                Node::Branch(branch) => node = branch.child(branch.route(key, &self.arena)),
                Node::Leaf(leaf) => {
                    let slot = &leaf.slots[leaf.search(key, &self.arena).ok()?];
                    return Some(Version {
                        seq: slot.seq,
                        value: slot.value(&self.arena),
                    });
                }
            }
        }
    }

    fn iter_from(&self, start: Key<'_>) -> Records<'_> {
        let mut path = [None; MAX_DEPTH];
        let mut depth = 0;
        let mut node = &*self.root;
        loop {
            match node {
                Node::Branch(branch) => {
                    let at = branch.route(start, &self.arena);
                    path[depth] = Some((branch, at));
                    depth += 1;
                    node = branch.child(at);
                }
                Node::Leaf(leaf) => {
                    let at = leaf.search(start, &self.arena).unwrap_or_else(|at| at);
                    return Records {
                        arena: &self.arena,
                        path,
                        depth,
                        leaf,
                        at,
                    };
                }
            }
        }
    }

    /// A tree sharing every node with this one, which this table's later
    /// writes do not change.
    fn share(&self, credit: Credit, pin: Arc<()>) -> Self {
        Self {
            arena: self.arena.clone(),
            root: Arc::clone(&self.root),
            maximum: self.maximum,
            _pin: Some(pin),
            depth: self.depth,
            len: self.len,
            live: self.live,
            budget: self.budget,
            last_seq: self.last_seq,
            detached: 0,
            views: VecDeque::new(),
            recent: Mutex::default(),
            family: Arc::clone(&self.family),
            credit,
        }
    }

    fn memory(&self) -> MemoryUsage {
        let pinned = self.pinned();
        MemoryUsage {
            payload: self.live - self.len * ENTRY_OVERHEAD,
            arena_bytes: self.arena.used(),
            charged: self.arena.used() + self.len * ENTRY_OVERHEAD + pinned,
            pinned,
            budget: self.budget,
        }
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("len", &self.len)
            .field("memory", &self.memory())
            .field("last_seq", &self.last_seq)
            .finish_non_exhaustive()
    }
}

/// How much memory a table accounts for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryUsage {
    /// Key and value bytes of the table's entries.
    pub payload: usize,
    /// Arena bytes used, including overwritten keys/values and deletes.
    /// Unused chunk capacity is reported in the engine pool counters.
    pub arena_bytes: usize,
    /// Bytes charged against the budget, pinned bytes included.
    pub charged: usize,
    /// The part of `charged` that only snapshots of the table still need:
    /// nodes and used arena bytes its writes copied since the oldest live
    /// snapshot. See [Memory](crate::engine#memory).
    pub pinned: usize,
    /// The table's budget.
    pub budget: usize,
}

/// Why an update was rejected. The table is unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableError {
    /// The key exceeds [`MAX_KEY_LEN`].
    KeyTooLong {
        /// Length of the rejected key.
        len: usize,
    },
    /// The value exceeds [`MAX_VALUE_LEN`].
    ValueTooLong {
        /// Length of the rejected value.
        len: usize,
    },
    /// The sequence number is not above the last one accepted.
    SequenceNotIncreasing {
        /// The rejected sequence number.
        seq: u64,
        /// The sequence number it must exceed.
        last: u64,
    },
    /// The record alone exceeds the budget, so no empty table of this budget
    /// could admit it.
    RecordExceedsBudget {
        /// What the record would be charged in an empty table.
        charge: usize,
        /// The table's budget.
        budget: usize,
    },
    /// The update does not fit now. A new table may admit it, and so may this
    /// one once its snapshots are dropped; arena garbage is never reclaimed here.
    BudgetExceeded {
        /// Appended bytes and node overhead the update needs, including bytes it would pin.
        needed: usize,
        /// Bytes remaining in the budget.
        available: usize,
    },
}

impl fmt::Display for TableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::KeyTooLong { len } => {
                write!(f, "key of {len} bytes exceeds limit of {MAX_KEY_LEN}")
            }
            Self::ValueTooLong { len } => {
                write!(f, "value of {len} bytes exceeds limit of {MAX_VALUE_LEN}")
            }
            Self::SequenceNotIncreasing { seq, last } => {
                write!(f, "sequence number {seq} is not above {last}")
            }
            Self::RecordExceedsBudget { charge, budget } => {
                write!(
                    f,
                    "record charged {charge} bytes exceeds budget of {budget}"
                )
            }
            Self::BudgetExceeded { needed, available } => {
                write!(
                    f,
                    "update needs {needed} bytes and {available} are available"
                )
            }
        }
    }
}

impl std::error::Error for TableError {}

/// An ordered, bounded table of the latest update to each key.
///
/// See the [module documentation](self) for its version, sequence number and
/// memory rules. Writes take `&mut self`: this type is single-writer.
#[derive(Debug)]
pub struct Memtable(Table);

impl Memtable {
    /// Creates an empty table limited to `budget` charged bytes.
    ///
    /// Updates must have sequence numbers above `after`. A table that follows
    /// a frozen one should pass [`FrozenMemtable::last_seq`] here.
    #[cfg(test)]
    pub fn new(budget: usize, after: Option<u64>) -> Self {
        Self::in_pool(budget, after, &ChunkPool::new(0))
    }

    #[cfg(test)]
    pub(crate) fn in_pool(budget: usize, after: Option<u64>, pool: &ChunkPool) -> Self {
        Self::in_pool_slot(budget, after, pool, 0)
    }

    pub(crate) fn in_pool_slot(
        budget: usize,
        after: Option<u64>,
        pool: &ChunkPool,
        slot: usize,
    ) -> Self {
        Self(Table::new(budget, after, pool, slot))
    }

    /// Sets `key` to `value` at sequence number `seq`.
    ///
    /// Key and value limits are checked first, then the sequence number, then
    /// the budget. A rejected update changes nothing.
    #[cfg(test)]
    pub fn put(&mut self, key: &[u8], seq: u64, value: &[u8]) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Bytes(value))
    }

    /// Stores a tombstone for `key` at sequence number `seq`, under the same
    /// rules as [`put`](Self::put).
    #[cfg(test)]
    pub fn delete(&mut self, key: &[u8], seq: u64) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Tombstone)
    }

    /// Sets `key` to `value`, or stores a tombstone for it, at sequence
    /// number `seq`, as [`put`](Self::put) and [`delete`](Self::delete) do.
    /// The limit on key length applies to `key.key` alone.
    pub(crate) fn write(
        &mut self,
        key: Key<'_>,
        seq: u64,
        value: Value<'_>,
    ) -> Result<(), TableError> {
        self.0.write(key, seq, value)
    }

    /// Returns the latest update of `key`, which may be a tombstone, or `None`
    /// if the table holds nothing for it.
    #[cfg(test)]
    pub fn get(&self, key: &[u8]) -> Option<Version<'_>> {
        self.0.get(Key::plain(key))
    }

    /// [`get`](Self::get) for a prefixed key.
    pub(crate) fn get_in(&self, key: Key<'_>) -> Option<Version<'_>> {
        self.0.get(key)
    }

    /// Returns each key's latest update, in ascending key order.
    #[cfg(test)]
    pub fn iter(&self) -> Records<'_> {
        self.0.iter_from(Key::plain(&[]))
    }

    /// [`iter_from`](Self::iter_from) for a prefixed key.
    pub(crate) fn iter_from_in(&self, start: Key<'_>) -> Records<'_> {
        self.0.iter_from(start)
    }

    /// Returns the number of keys held, including tombstones.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.0.len
    }

    /// Returns whether the table holds no keys.
    pub fn is_empty(&self) -> bool {
        self.0.len == 0
    }

    /// Returns the sequence number every update must exceed, if any.
    #[cfg(test)]
    pub fn last_seq(&self) -> Option<u64> {
        self.0.last_seq
    }

    /// Returns the table's memory accounting.
    pub fn memory(&self) -> MemoryUsage {
        self.0.memory()
    }

    /// Whether batch admission must allow for copy-on-write storage.
    pub(crate) fn has_shared_storage(&mut self) -> bool {
        // The uniqueness check synchronizes with snapshot teardown. Its
        // family reference is released after its nodes and pages.
        Arc::get_mut(&mut self.0.family).is_none()
    }

    /// What `ops` more updates can copy while a snapshot shares the table,
    /// without descending it: every node on each one's path and the shared
    /// partial chunk, which is copied at most once.
    pub(crate) fn shared_write_bound(&self, ops: usize) -> usize {
        ops.saturating_mul(self.0.detach_bound())
            .saturating_add(self.0.arena.copy_charge(1))
    }

    /// A conservative upper bound on the charge of one additional update,
    /// split into its per-operation cost (including nodes a live snapshot
    /// could pin) and the one-time copy of a shared active arena chunk.
    pub(crate) fn write_charge(&self, key: Key<'_>, value: Value<'_>) -> (usize, usize) {
        let bytes = match value {
            Value::Bytes(bytes) => bytes.len(),
            Value::Tombstone => 0,
        };
        let len = key.len().saturating_add(bytes);
        let op = len
            .saturating_add(ENTRY_OVERHEAD)
            .saturating_add(self.0.plan(key).1);
        (op, self.0.arena.copy_charge(len))
    }

    /// Shares every tree node and copies the arena chunk handles, leaving the
    /// table writable. Later updates do not change the snapshot; what
    /// they copy or replace for it is charged to this table as
    /// [`pinned`](MemoryUsage::pinned) until the snapshot is dropped.
    ///
    /// Needs only shared access, so snapshots may be taken concurrently with
    /// each other and with reads. Until the table changes, every snapshot is
    /// the same one while any holder keeps it.
    pub fn snapshot(&self) -> Arc<FrozenMemtable> {
        let table = &self.0;
        let mut recent = table.recent.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(snapshot) = recent.latest.upgrade() {
            return snapshot;
        }
        recent.views.retain(View::is_alive);
        let live = table.arena.used() + table.len * ENTRY_OVERHEAD;
        let pin = Arc::new(());
        recent.views.push(View {
            pin: Arc::downgrade(&pin),
            mark: table.detached,
        });
        let credit = table.credit.view(table.detached, live);
        let snapshot = Arc::new(FrozenMemtable {
            table: table.share(credit, pin),
        });
        recent.latest = Arc::downgrade(&snapshot);
        snapshot
    }

    /// Ends the table's mutable life, in constant time and without copying.
    pub fn freeze(mut self) -> FrozenMemtable {
        self.0.settle_views();
        self.0.credit.freeze();
        FrozenMemtable { table: self.0 }
    }
}

/// A memtable that cannot change: a frozen table, or a snapshot of a
/// table that may still be written.
#[derive(Debug)]
pub struct FrozenMemtable {
    table: Table,
}

impl FrozenMemtable {
    /// A frozen table of `records`, whose stored keys must ascend strictly,
    /// in any sequence order. It is built leaf by leaf, so every node off the
    /// right edge is full, and its last sequence number is the highest of
    /// theirs. Charged like a table that admitted them by writes.
    pub(crate) fn from_sorted<'a>(
        records: impl IntoIterator<Item = Record<'a>>,
        pool: &ChunkPool,
        slot: usize,
    ) -> Self {
        let mut table = Table::new(0, None, pool, slot);
        // One tree level at a time: its nodes and the first key of each but
        // the first.
        let mut level = Vec::new();
        let mut separators = Vec::new();
        let mut leaf = Leaf::default();
        let mut low = Location::default();
        let mut previous: Option<&[u8]> = None;
        for record in records {
            assert!(
                previous.is_none_or(|key| key < record.key),
                "keys ascend strictly"
            );
            previous = Some(record.key);
            let value = match record.value {
                Value::Bytes(bytes) => Some(bytes),
                Value::Tombstone => None,
            };
            let key = Key::plain(record.key);
            let slot = Slot::new(key, record.seq, value, &mut table.arena).0;
            if leaf.len() == NODE_CAPACITY {
                let high = slot.key_location();
                leaf.set_bounds(Bounds { low, high }, &table.arena);
                level.push(Arc::new(Node::Leaf(std::mem::take(&mut leaf))));
                separators.push(high);
                low = high;
            }
            leaf.add(leaf.len(), key, slot);
            table.maximum = Some(slot.key_location());
            table.len += 1;
            table.live += key.len() + value.map_or(0, <[u8]>::len) + ENTRY_OVERHEAD;
            table.last_seq = table.last_seq.max(Some(record.seq));
        }
        level.push(Arc::new(Node::Leaf(leaf)));
        while level.len() > 1 {
            let (mut children, mut keys) = (level.into_iter(), separators.into_iter());
            (level, separators) = (Vec::new(), Vec::new());
            let mut low = Location::default();
            while let Some(first) = children.next() {
                let mut branch = Branch::new(first);
                for child in children.by_ref().take(NODE_CAPACITY - 1) {
                    branch.add(
                        branch.len() - 1,
                        keys.next().expect("separator"),
                        child,
                        &table.arena,
                    );
                }
                if let Some(high) = keys.next() {
                    branch.set_bounds(Bounds { low, high }, &table.arena);
                    separators.push(high);
                    low = high;
                }
                level.push(Arc::new(Node::Branch(branch)));
            }
            table.depth += 1;
        }
        assert!(
            table.depth < MAX_DEPTH,
            "a budget cannot fill a deeper tree"
        );
        table.root = level.pop().expect("a tree has a root");
        table.budget = table.live;
        table
            .credit
            .spent(table.arena.used() + table.len * ENTRY_OVERHEAD, 0);
        Memtable(table).freeze()
    }

    /// Moves this family's charge when the table leaves the visible cohorts.
    pub(crate) fn retire(&self) {
        self.table.credit.retire();
    }
    /// Returns the latest update of `key`, which may be a tombstone, or `None`
    /// if the table holds nothing for it.
    #[cfg(test)]
    pub fn get(&self, key: &[u8]) -> Option<Version<'_>> {
        self.table.get(Key::plain(key))
    }

    /// [`get`](Self::get) for a prefixed key.
    pub(crate) fn get_in(&self, key: Key<'_>) -> Option<Version<'_>> {
        self.table.get(key)
    }

    /// Returns each key's latest update, in ascending key order.
    pub fn iter(&self) -> Records<'_> {
        self.table.iter_from(Key::plain(&[]))
    }

    /// Returns each update whose key is at or above `start`, in ascending key
    /// order.
    #[cfg(test)]
    pub fn iter_from(&self, start: &[u8]) -> Records<'_> {
        self.table.iter_from(Key::plain(start))
    }

    /// [`iter_from`](Self::iter_from) for a prefixed key.
    pub(crate) fn iter_from_in(&self, start: Key<'_>) -> Records<'_> {
        self.table.iter_from(start)
    }

    /// Greatest stored key strictly below the exclusive end of a prefix.
    pub(crate) fn before(&self, end: &[u8]) -> Option<&[u8]> {
        let position = self.iter_from_in(Key::plain(end));
        if position.at > 0 {
            return Some(position.leaf.slots[position.at - 1].key(position.arena));
        }
        let &(branch, child) = position.path[..position.depth]
            .iter()
            .rev()
            .flatten()
            .find(|(_, i)| *i != 0)?;
        let mut node = &**branch.child(child - 1);
        loop {
            match node {
                Node::Branch(b) => node = b.child(b.len() - 1),
                Node::Leaf(l) => return Some(l.slots[l.len() - 1].key(position.arena)),
            }
        }
    }

    /// Stored keys, ascending, that cut it into parts of about equal record
    /// counts: the separators of the first branch level with `want` of them.
    pub(crate) fn split_keys(&self, want: usize) -> Vec<&[u8]> {
        let (mut level, mut keys) = (vec![&*self.table.root], Vec::new());
        while keys.len() < want
            && let Node::Branch(_) = level[0]
        {
            let branches = level.iter().map(|node| match node {
                Node::Branch(branch) => branch,
                Node::Leaf(_) => unreachable!("every leaf is at one depth"),
            });
            keys = (branches.clone())
                .flat_map(|b| {
                    b.separators[..b.len() - 1]
                        .iter()
                        .map(|&k| self.table.arena.get(k))
                })
                .collect();
            level = branches
                .flat_map(|b| (0..b.len()).map(move |i| &**b.child(i)))
                .collect();
        }
        keys
    }

    /// Returns the number of keys held, including tombstones.
    pub fn len(&self) -> usize {
        self.table.len
    }

    /// Returns whether the table holds no keys.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.table.len == 0
    }

    /// Returns the sequence number a successor's updates must exceed, if any.
    pub fn last_seq(&self) -> Option<u64> {
        self.table.last_seq
    }

    /// Returns the table's memory accounting. A frozen table still reports
    /// what its earlier snapshots pin; a snapshot reports no pinned bytes.
    pub fn memory(&self) -> MemoryUsage {
        self.table.memory()
    }

    /// Observes this family's charge after publication, until its last view drops.
    pub(crate) fn retained_credit(&self) -> credit::RetainedCredit {
        self.table.credit.retained()
    }

    /// Returns an iterator that builds this table's runs one at a time, with
    /// the default codec and block length, as [`Self::flush_with`] does.
    #[cfg(test)]
    pub fn flush(&self, target_run_len: usize) -> Flush<'_> {
        self.flush_with(target_run_len, Encoding::default(), TARGET_BLOCK_COMPRESSED)
    }

    /// Returns an iterator that builds this table's runs one at a time, with
    /// `encoding` and an estimated compressed target of `target_block_compressed` bytes
    /// (see [`RunBuilder::with_target_block_compressed`]).
    ///
    /// A run ends once its records reach `target_run_len` bytes of input,
    /// reduced to [`MAX_TARGET_RUN_LEN`] if larger, so runs hold disjoint key
    /// ranges. An empty table produces no runs. Every tombstone is written.
    ///
    /// The table is only borrowed. A caller that cannot use a run can drop the
    /// iterator and flush again, which produces identical runs. The table and
    /// the runs built so far coexist until the caller drops the table.
    #[cfg(test)]
    pub fn flush_with(
        &self,
        target_run_len: usize,
        encoding: impl Into<Encoding>,
        target_block_compressed: usize,
    ) -> Flush<'_> {
        Flush {
            records: self.iter(),
            pool: ChunkPool::new(0),
            target: target_run_len.min(MAX_TARGET_RUN_LEN),
            encoding: encoding.into(),
            target_block_compressed,
        }
    }
}

/// Where a flush ends runs early, beside the target length: before the
/// first record at or above each of `at`, as long as the run would hold at
/// least `min_piece` bytes of input and the rest of the flush would too,
/// and one target length of input is cut into at most `max_pieces` runs.
/// Cuts change only how records are grouped into runs, never which records
/// are written, so any keys are correct, current or stale.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FlushCuts {
    /// Ascending keys.
    pub(crate) at: Vec<Vec<u8>>,
    pub(crate) min_piece: usize,
    pub(crate) max_pieces: usize,
}

/// One key space of a flush: the keys that start with `prefix`, built into
/// runs of their own, without the prefix, and split at `cuts`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FlushSpace<'a> {
    pub(crate) dictionaries: Option<&'a crate::run::CapturedDictionary>,
    pub(crate) prefix: &'a [u8],
    pub(crate) cuts: &'a FlushCuts,
    /// The rule runs build their prefix filters by.
    pub(crate) prefix_filter: crate::PrefixFilter,
}

/// What a flush built for one [`FlushSpace`].
#[derive(Debug, Default)]
pub(crate) struct SpaceRuns {
    /// In key order.
    pub(crate) runs: Vec<Run<Vec<u8>>>,
    /// The input of the space's records in every table, counting a key once
    /// per table that holds it, as run lengths count input.
    pub(crate) logical: usize,
}

/// The space `key` belongs to and the key without its prefix. `spaces` are
/// sorted by prefix, and no prefix starts another, so the only candidate is
/// the last prefix at or below `key`. `current` remembers the last space
/// found, which ascending keys mostly stay in.
fn locate<'k>(
    spaces: &[FlushSpace<'_>],
    current: &mut Option<usize>,
    key: &'k [u8],
) -> Option<(usize, &'k [u8])> {
    if let Some(at) = *current
        && let Some(rest) = key.strip_prefix(spaces[at].prefix)
    {
        return Some((at, rest));
    }
    let at = spaces
        .partition_point(|space| space.prefix <= key)
        .checked_sub(1)?;
    let rest = key.strip_prefix(spaces[at].prefix)?;
    *current = Some(at);
    Some((at, rest))
}

/// Min-heap entry for k-way flush merging: smallest key first, newest table wins ties.
pub(crate) struct HeapEntry<'a>(pub(crate) Record<'a>, pub(crate) usize);

impl PartialEq for HeapEntry<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.1 == other.1 && self.0.key == other.0.key
    }
}
impl Eq for HeapEntry<'_> {}
impl Ord for HeapEntry<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        other
            .0
            .key
            .cmp(self.0.key)
            .then_with(|| self.1.cmp(&other.1))
    }
}
impl PartialOrd for HeapEntry<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) fn pop_and_advance<'a>(
    heap: &mut std::collections::BinaryHeap<HeapEntry<'a>>,
    iters: &mut [Records<'a>],
) -> Option<Record<'a>> {
    let mut top = heap.peek_mut()?;
    let HeapEntry(record, table) = *top;
    match iters[table].next() {
        Some(next) => *top = HeapEntry(next, table),
        None => drop(std::collections::binary_heap::PeekMut::pop(top)),
    }
    Some(record)
}

/// Builds runs from several frozen tables as if they were one, a separate
/// set for each of `spaces`, splitting them as [`FrozenMemtable::flush_with`]
/// does and at each space's cuts, from stored key `start` up to `end` (a
/// narrower range than all keys needs spaces without cuts). `tables` is
/// ordered oldest first, and where tables share a key the newest update is
/// the one written. Records
/// in no space are left out. The result is in the order of `spaces`, which
/// are sorted by prefix, with prefixes of which none starts another.
pub(crate) fn flush_merged(
    tables: &[&FrozenMemtable],
    target_run_len: usize,
    encoding: Encoding,
    target_block_compressed: usize,
    spaces: &[FlushSpace<'_>],
    (start, end): (&[u8], Option<&[u8]>),
    pool: &ChunkPool,
) -> Vec<SpaceRuns> {
    let target = target_run_len.min(MAX_TARGET_RUN_LEN);
    let mut out: Vec<SpaceRuns> = spaces.iter().map(|_| SpaceRuns::default()).collect();
    // Input still to come in each space, for the rule that a cut leaves a
    // piece after it: exact for one table, an overestimate where tables
    // share keys.
    let rests: Vec<usize> = if spaces.iter().all(|space| space.cuts.at.is_empty()) {
        vec![0; spaces.len()]
    } else if let [space] = spaces {
        vec![
            tables
                .iter()
                .map(|table| {
                    (table.memory().payload + table.len() * RECORD_INPUT_OVERHEAD)
                        .saturating_sub(table.len() * space.prefix.len())
                })
                .sum(),
        ]
    } else {
        let mut rests = vec![0; spaces.len()];
        for table in tables {
            let mut current = None;
            for record in table.iter() {
                if let Some((at, key)) = locate(spaces, &mut current, record.key)
                    && !spaces[at].cuts.at.is_empty()
                {
                    rests[at] += crate::run::input_len(key, record.value);
                }
            }
        }
        rests
    };
    let mut iters: Vec<_> = tables
        .iter()
        .map(|table| table.iter_from_in(Key::plain(start)))
        .collect();
    let mut heap = std::collections::BinaryHeap::with_capacity(iters.len());
    for (table, iter) in iters.iter_mut().enumerate() {
        if let Some(record) = iter.next() {
            heap.push(HeapEntry(record, table));
        }
    }
    let mut current = None;
    // The space being built, its next cut, the input in the run being
    // built, in the piece being built and still to come, and the runs
    // begun in this target length.
    let mut space = None::<usize>;
    let (mut next_cut, mut input, mut piece, mut rest, mut pieces) = (0, 0, 0, 0, 1);
    let mut builder = None::<RunBuilder<'_>>;
    while let Some(record) = pop_and_advance(&mut heap, &mut iters) {
        let stored = record.key;
        if end.is_some_and(|end| stored >= end) {
            break;
        }
        let located = locate(spaces, &mut current, stored);
        while heap.peek().is_some_and(|other| other.0.key == stored) {
            let older = pop_and_advance(&mut heap, &mut iters).expect("peeked entry");
            if let Some((at, key)) = located {
                out[at].logical += crate::run::input_len(key, older.value);
            }
        }
        let Some((at, key)) = located else {
            continue;
        };
        let len = crate::run::input_len(key, record.value);
        out[at].logical += len;
        if space != Some(at) {
            if let Some(done) = space {
                out[done]
                    .runs
                    .extend(builder.take().map(RunBuilder::finish));
            }
            space = Some(at);
            (next_cut, input, piece, rest, pieces) = (0, 0, 0, rests[at], 1);
        }
        let cuts = spaces[at].cuts;
        let mut cut = false;
        while cuts.at.get(next_cut).is_some_and(|at| at.as_slice() <= key) {
            next_cut += 1;
            cut = true;
        }
        if cut
            && builder.is_some()
            && piece >= cuts.min_piece
            && rest >= cuts.min_piece
            && pieces < cuts.max_pieces
        {
            out[at].runs.extend(builder.take().map(RunBuilder::finish));
            piece = 0;
            pieces += 1;
        }
        builder
            .get_or_insert_with(|| {
                let mut builder = RunBuilder::in_pool(encoding, target_block_compressed, pool);
                builder.split_any_keys();
                if let Some(context) = spaces[at].dictionaries {
                    builder.set_captured(context);
                }
                builder.prefix_filter(spaces[at].prefix_filter, false);
                builder
            })
            .add(key, record.seq, record.value)
            .expect(FLUSHABLE);
        (input, piece, rest) = (input + len, piece + len, rest.saturating_sub(len));
        if input >= target {
            // A full run starts the next target length with its own pieces.
            out[at].runs.extend(builder.take().map(RunBuilder::finish));
            (input, piece, pieces) = (0, 0, 1);
        }
    }
    if let Some(done) = space {
        out[done].runs.extend(builder.map(RunBuilder::finish));
    }
    out
}

/// Iterates a table's latest updates in ascending key order. Holds the path
/// from the root inline, so creating one allocates nothing.
pub struct Records<'a> {
    arena: &'a Arena,
    /// Each branch above the leaf, root first, and the child taken.
    path: [Option<(&'a Branch, usize)>; MAX_DEPTH],
    depth: usize,
    leaf: &'a Leaf,
    at: usize,
}

impl<'a> Iterator for Records<'a> {
    type Item = Record<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.at == self.leaf.len() {
            // Climb to the nearest branch with a child to the right, then
            // descend to that child's first leaf.
            loop {
                let (branch, child) = self.path[self.depth.checked_sub(1)?]?;
                if child + 1 < branch.len() {
                    self.path[self.depth - 1] = Some((branch, child + 1));
                    let mut node = &**branch.child(child + 1);
                    while let Node::Branch(branch) = node {
                        self.path[self.depth] = Some((branch, 0));
                        self.depth += 1;
                        node = branch.child(0);
                    }
                    let Node::Leaf(leaf) = node else {
                        unreachable!("the loop above stops at a leaf")
                    };
                    self.leaf = leaf;
                    self.at = 0;
                    break;
                }
                self.depth -= 1;
            }
        }
        let slot = &self.leaf.slots[self.at];
        self.at += 1;
        Some(Record {
            key: slot.key(self.arena),
            seq: slot.seq,
            value: slot.value(self.arena),
        })
    }
}

impl Records<'_> {
    /// Touches the next key in the current leaf so its arena cache line is
    /// already in flight before this iterator advances again.
    #[inline]
    pub(crate) fn touch_next_key(&self) -> u8 {
        self.leaf
            .slots
            .get(self.at)
            .and_then(|slot| slot.key(self.arena).first().copied())
            .unwrap_or(0)
    }
}

impl fmt::Debug for Records<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Records").finish_non_exhaustive()
    }
}

/// The runs of a [`FrozenMemtable`], built as they are requested.
#[cfg(test)]
pub struct Flush<'a> {
    pool: ChunkPool,
    records: Records<'a>,
    target: usize,
    encoding: Encoding,
    target_block_compressed: usize,
}

#[cfg(test)]
impl Iterator for Flush<'_> {
    type Item = Run<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut record = self.records.next()?;
        let mut builder =
            RunBuilder::in_pool(self.encoding, self.target_block_compressed, &self.pool);
        let mut input = 0;
        loop {
            builder
                .add(record.key, record.seq, record.value)
                .expect(FLUSHABLE);
            input += crate::run::input_len(record.key, record.value);
            if input >= self.target {
                break;
            }
            let Some(next) = self.records.next() else {
                break;
            };
            record = next;
        }
        Some(builder.finish())
    }
}

#[cfg(test)]
impl fmt::Debug for Flush<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Flush")
            .field("target", &self.target)
            .finish_non_exhaustive()
    }
}
