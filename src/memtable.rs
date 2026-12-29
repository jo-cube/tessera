//! Ordered shared write table. Every new key or version is installed by
//! changing one radix edge. A group has one publication stamp. Snapshots
//! keep a bound and the pages, so no update has to copy an older tree.
//!
//! Admission reserves payload plus ENTRY_OVERHEAD per operation. The ledger
//! counts the arena and allocated index pages, including versions. Spare
//! chunk capacity belongs to the pool.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use crate::block::Value;
use crate::chunk::ChunkPool;

pub(crate) mod shared;
mod slots;
#[cfg(feature = "diagnostics")]
mod work;
use shared::{Clock, Path, Table};
#[cfg(feature = "diagnostics")]
pub use work::{TreeWork, take_tree_work};
pub(crate) mod credit;

#[cfg(test)]
mod fixtures;
#[cfg(test)]
use fixtures::TableError;
#[cfg(test)]
mod tests;

/// One update visible at its sequence number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    /// The stored key, including any keyspace prefix.
    pub key: &'a [u8],
    /// The record's sequence number.
    pub seq: u64,
    /// The record's value or tombstone.
    pub value: Value<'a>,
}

/// The sequence number and payload of a record that a lookup found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Version<'a> {
    /// The record's sequence number.
    pub seq: u64,
    /// The record's value or tombstone.
    pub value: Value<'a>,
}

/// Bytes charged per key beyond the key and its value.
///
/// Bounds a row header, its slot and a fork or history with room for
/// directory entries. This is the admission price even on replacement.
pub const ENTRY_OVERHEAD: usize = 80;

/// Input per packed file of a flush, a fold or an ingestion.
pub const TARGET_RUN_LEN: usize = 64 << 20;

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

/// How much memory a table accounts for.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemoryUsage {
    /// Key and value bytes of all updates, including replaced ones.
    pub payload: usize,
    /// Arena bytes used, including replaced keys and values, what links them,
    /// and deletes. Unused chunk capacity is reported in the engine pool
    /// counters.
    pub arena_bytes: usize,
    /// Bytes of payload and allocated index pages.
    pub charged: usize,
    /// The table's budget.
    pub budget: usize,
}

pub(crate) struct Memtable {
    tree: Arc<Table>,
    budget: usize,
    #[cfg(test)]
    after: Option<u64>,
}

impl Memtable {
    pub(crate) fn active(budget: usize, pool: &ChunkPool, clock: &Arc<Clock>) -> Self {
        Self {
            tree: Arc::new(Table::create(pool, clock.clone())),
            budget,
            #[cfg(test)]
            after: None,
        }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.tree.count() == 0
    }
    pub(crate) fn used(&self) -> usize {
        self.tree.used()
    }
    pub(crate) fn memory(&self) -> MemoryUsage {
        self.tree.memory(self.budget)
    }
    pub(crate) fn return_unused_credit(&self) {
        self.tree.settle()
    }
    pub(crate) fn last_seq(&self) -> Option<u64> {
        #[cfg(test)]
        if self.is_empty() {
            return self.after;
        }
        (!self.is_empty()).then(|| self.tree.clock.current())
    }
    pub(crate) fn view(&self) -> TableView {
        TableView {
            tree: self.tree.clone(),
            bound: self.tree.clock.current(),
        }
    }
    pub(crate) fn write_group<'a, P: AsRef<[u8]>>(
        &self,
        charge: usize,
        limit: usize,
        ops: impl ExactSizeIterator<Item = (P, &'a [u8], Option<&'a [u8]>)>,
    ) -> Option<u64> {
        let first = self.tree.reserve(ops.len(), charge, limit)?;
        Some(self.tree.install(first, ops, &mut shared::Work::default()))
    }
    pub(crate) fn freeze(&self) -> FrozenMemtable {
        self.tree.arena.seal();
        self.tree.settle();
        FrozenMemtable {
            tree: self.tree.clone(),
            last: self.last_seq(),
            memory: self.memory(),
        }
    }
}
impl fmt::Debug for Memtable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.memory().fmt(f)
    }
}

/// A table as of one sequence number: later updates are not in it. Shares
/// the table, which may still be written.
#[derive(Clone)]
pub(crate) struct TableView {
    tree: Arc<Table>,
    bound: u64,
}

impl TableView {
    /// Calls `read` with the latest update of `key` in this view, which may be
    /// a tombstone, if there is one. The page the table is filling may be
    /// locked meanwhile, so `read` must not wait for anything.
    #[inline]
    pub(crate) fn read<R>(&self, key: Key<'_>, read: impl FnOnce(Version<'_>) -> R) -> Option<R> {
        let row = self.tree.view(self.bound).find(key)?;
        Some(read(Version {
            seq: row.seq,
            value: row.data.value().map_or(Value::Tombstone, Value::Bytes),
        }))
    }

    /// Limits the view to the updates up to sequence number `bound`.
    #[inline]
    pub(crate) fn set_bound(&mut self, bound: u64) {
        self.bound = bound;
    }

    /// Puts `cursor` before the first key at or above `start`.
    #[inline]
    pub(crate) fn seek(&self, start: Key<'_>, cursor: &mut Cursor) {
        cursor.path.seek(self.tree.view(self.bound), start);
        cursor.at = false;
    }

    /// Moves `cursor` to its next update and returns whether there was one.
    #[inline]
    #[cfg(test)]
    pub(crate) fn advance(&self, cursor: &mut Cursor) -> bool {
        self.advance_cached(cursor, &mut None)
    }

    /// Keep the record already decoded during the step when its page
    /// can lend it for the whole scan. An open page lends only to the
    /// cursor's copy, so no guard survives a call to the reader.
    #[inline]
    pub(crate) fn advance_cached<'a>(
        &'a self,
        cursor: &mut Cursor,
        sealed: &mut Option<Record<'a>>,
    ) -> bool {
        let Some(row) = cursor.path.next(self.tree.view(self.bound)) else {
            cursor.at = false;
            return false;
        };
        cursor.at = true;
        cursor.seq = row.seq;
        cursor.address = row.data.address();
        *sealed = row.data.sealed(row.seq);
        cursor.copied = sealed.is_none();
        if cursor.copied {
            cursor.bytes.clear();
            cursor.bytes.extend_from_slice(row.data.key());
            cursor.key_len = cursor.bytes.len();
            cursor.deleted = row.data.value().is_none();
            if let Some(value) = row.data.value() {
                cursor.bytes.extend_from_slice(value)
            }
        }
        true
    }

    /// The update `cursor` is at: none before the first
    /// [`advance`](Self::advance) and after the last.
    #[inline]
    pub(crate) fn record<'a>(&'a self, cursor: &'a Cursor) -> Option<Record<'a>> {
        if !cursor.at {
            return None;
        }
        if !cursor.copied {
            return self
                .tree
                .arena
                .read(shared::arena::Address(cursor.address))
                .sealed(cursor.seq);
        }
        let (key, value) = cursor.bytes.split_at(cursor.key_len);
        Some(Record {
            key,
            seq: cursor.seq,
            value: if cursor.deleted {
                Value::Tombstone
            } else {
                Value::Bytes(value)
            },
        })
    }

    /// Calls `visit` with each update at or above `start`, in ascending key
    /// order, until it returns an answer.
    pub(crate) fn find_from<R>(
        &self,
        start: Key<'_>,
        mut visit: impl FnMut(Record<'_>) -> Option<R>,
    ) -> Option<R> {
        let mut cursor = Cursor::default();
        self.seek(start, &mut cursor);
        let mut sealed = None;
        while self.advance_cached(&mut cursor, &mut sealed) {
            if let Some(found) = visit(sealed.or_else(|| self.record(&cursor))?) {
                return Some(found);
            }
        }
        None
    }
}

impl fmt::Debug for TableView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableView")
            .field("bound", &self.bound)
            .finish_non_exhaustive()
    }
}

/// A position in the updates of a [`TableView`], in ascending key order.
/// The view lends one update at a time from it, because the table may still
/// be filling the memory behind it.
#[derive(Default)]
pub(crate) struct Cursor {
    path: Path,
    at: bool,
    copied: bool,
    address: u64,
    seq: u64,
    key_len: usize,
    deleted: bool,
    bytes: Vec<u8>,
}

impl Cursor {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.path.retained_bytes() + self.bytes.capacity()
    }
}

pub(crate) struct FrozenMemtable {
    tree: Arc<Table>,
    last: Option<u64>,
    memory: MemoryUsage,
}
impl fmt::Debug for FrozenMemtable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.memory.fmt(f)
    }
}
impl Drop for FrozenMemtable {
    fn drop(&mut self) {
        self.retire();
    }
}
impl FrozenMemtable {
    pub(crate) fn from_sorted<'a>(
        records: impl IntoIterator<Item = Record<'a>>,
        pool: &ChunkPool,
    ) -> Self {
        let clock = Arc::new(Clock::default());
        let table = Memtable::active(usize::MAX, pool, &clock);
        for r in records {
            let val = match r.value {
                Value::Bytes(v) => Some(v),
                Value::Tombstone => None,
            };
            let charge = r.key.len() + val.map_or(0, <[u8]>::len) + ENTRY_OVERHEAD;
            let id = table
                .tree
                .reserve(1, charge, usize::MAX)
                .expect("validated table fits");
            table.tree.restore(id, Key::plain(r.key), val, r.seq);
            clock
                .issued
                .fetch_max(r.seq, std::sync::atomic::Ordering::Relaxed);
        }
        table.freeze()
    }
    pub(crate) fn retire(&self) {
        self.tree.credit.retire();
    }
    pub(crate) fn retained_credit(&self) -> credit::RetainedCredit {
        self.tree.credit.retained()
    }
    pub(crate) fn view(&self) -> TableView {
        TableView {
            tree: self.tree.clone(),
            bound: u64::MAX,
        }
    }
    pub(crate) fn iter_from_in(&self, start: Key<'_>) -> Records<'_> {
        let view = self.tree.view(u64::MAX);
        let mut path = Path::default();
        path.seek(view, start);
        Records { view, path }
    }
    pub(crate) fn before(&self, end: &[u8]) -> Option<&[u8]> {
        self.tree.before(end)
    }
    pub(crate) fn split_keys(&self, want: usize) -> Vec<&[u8]> {
        // Keep a single page together. Dividing it would build many tiny files.
        if want < 2 || self.len() <= shared::PAGE {
            return Vec::new();
        }
        let step = self.len().div_ceil(want).max(1);
        self.iter_from_in(Key::plain(&[]))
            .skip(step)
            .step_by(step)
            .map(|r| r.key)
            .collect()
    }
    pub(crate) fn len(&self) -> usize {
        self.tree.len()
    }
    pub(crate) fn memory(&self) -> MemoryUsage {
        self.memory
    }
    pub(crate) fn last_seq(&self) -> Option<u64> {
        self.last
    }
}

pub(crate) struct Records<'a> {
    view: shared::View<'a>,
    path: Path,
}
impl<'a> Iterator for Records<'a> {
    type Item = Record<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let row = self.path.next(self.view)?;
        row.data.sealed(row.seq)
    }
}
