//! Bounded mutable storage and its conversion into immutable runs.
//!
//! A [`Memtable`] accepts updates. [`Memtable::freeze`] consumes it and returns
//! a [`FrozenMemtable`], which has no way to change, and
//! [`FrozenMemtable::flush_with`] builds compressed runs from it.
//!
//! # Versions
//!
//! A table keeps every update it accepted. An update of a key the table holds
//! replaces the older one in the tree and links to it, so a [`TableView`], which is
//! the table and a sequence number, reads the state of that moment however
//! many updates follow. Taking one copies nothing, and a write does not
//! depend on how many there are. Readers walk the tree beside its writer
//! without a lock, and meet it only at the page it is filling.
//!
//! A delete is stored as a tombstone, even when the table holds nothing for
//! that key, because older runs may.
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
//! The charge is arena bytes used (including replaced updates), plus
//! [`ENTRY_OVERHEAD`] per key. Overwrites and deletes append their key and
//! value, and their links to what they replace, and never free anything. A
//! full table must be rotated even when an overwrite would shrink its value.
//!
//! A view keeps the whole table, but a table's size is bounded, and so is what
//! a forgotten view holds.
//!
//! The charge estimates used bytes, not resident memory. Chunk padding and
//! the bounded free reserve are reported by the engine's pool counters.
//! Records larger than a chunk have exact allocations outside the pool.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, Record, Value, Version};
use crate::chunk::ChunkPool;

#[cfg(test)]
use crate::run::TARGET_BLOCK_COMPRESSED;
use crate::run::{Encoding, RECORD_INPUT_OVERHEAD, Run, RunBuilder};
mod arena;
mod slots;
mod tree;
#[cfg(feature = "diagnostics")]
mod work;
use tree::{NodeCounts, Position, Rows, Tree};
#[cfg(feature = "diagnostics")]
pub use work::{TreeWork, take_tree_work};
pub(crate) mod credit;

#[cfg(test)]
mod tests;

/// Bytes charged per key beyond the key and its value.
///
/// A half-full leaf and the record's head cost about 37 bytes per key. The
/// remaining allowance covers branches, nodes allocated ahead and typical
/// allocator rounding.
pub const ENTRY_OVERHEAD: usize = 80;

/// Input per output run suggested for [`FrozenMemtable::flush_with`].
pub const TARGET_RUN_LEN: usize = 64 << 20;

pub use crate::run::MAX_TARGET_RUN_LEN;

const FLUSHABLE: &str = "records are ordered, within the limits, and fit in one run";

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

/// The tree as its one owner holds it, to write or to flush. Its charge
/// counts as memory only readers hold once the owner is gone.
struct Owned(Arc<Tree>);

impl Drop for Owned {
    fn drop(&mut self) {
        self.0.credit().retire();
    }
}

/// What the writer of a tree knows about it.
struct Table {
    tree: Owned,
    counts: NodeCounts,
    /// Highest key written.
    highest: Vec<u8>,
    len: usize,
    /// Key and value bytes of the latest update of each key.
    payload: usize,
    /// Arena bytes charged: every accepted key and value, and the links of
    /// those that replaced another.
    used: usize,
    /// Charged bytes the ledger was told of.
    granted: usize,
    budget: usize,
    last_seq: Option<u64>,
}

impl Table {
    fn new(budget: usize, last_seq: Option<u64>, pool: &ChunkPool, slot: usize) -> Self {
        let (tree, counts) = Tree::new(pool, slot);
        Self {
            tree: Owned(Arc::new(tree)),
            counts,
            highest: Vec::new(),
            len: 0,
            payload: 0,
            used: 0,
            granted: 0,
            budget,
            last_seq,
        }
    }

    fn charged(&self) -> usize {
        self.used + self.len * ENTRY_OVERHEAD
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
        let charge = key.len() + value_len + ENTRY_OVERHEAD;
        if charge > self.budget {
            return Err(TableError::RecordExceedsBudget {
                charge,
                budget: self.budget,
            });
        }
        self.add(key, seq, bytes)?;
        self.last_seq = Some(seq);
        Ok(())
    }

    fn add(&mut self, key: Key<'_>, seq: u64, value: Option<&[u8]>) -> Result<(), TableError> {
        // One comparison bypasses every search on an ascending write,
        // including nodes with no upper bound to shorten their heads.
        let last = self.len == 0 || {
            #[cfg(feature = "diagnostics")]
            work::compare(false);
            key.order(&self.highest).is_lt()
        };
        let tree = &self.tree.0;
        let place = tree.locate(key, last);
        let payload = key.len() + value.map_or(0, <[u8]>::len);
        let new = place.row.is_none();
        let needed = payload
            + if new {
                ENTRY_OVERHEAD
            } else {
                arena::REPLACING
            };
        let available = self.budget.saturating_sub(self.charged());
        if needed > available {
            return Err(TableError::BudgetExceeded { needed, available });
        }
        let charged = self.charged() + needed;
        if charged > self.granted {
            self.granted = tree.credit().grow(charged);
        }
        if new {
            self.len += 1;
            self.used += payload;
        } else {
            self.used += needed;
            let records = tree.arena().reading();
            let old = records.record(place.row);
            self.payload -= match old.value {
                Value::Bytes(value) => old.key.len() + value.len(),
                Value::Tombstone => old.key.len(),
            };
        }
        self.payload += payload;
        if last {
            self.highest.clear();
            self.highest.extend_from_slice(key.prefix);
            self.highest.extend_from_slice(key.key);
        }
        tree.put(&place, key, seq, value, &mut self.counts);
        Ok(())
    }

    fn memory(&self) -> MemoryUsage {
        MemoryUsage {
            payload: self.payload,
            arena_bytes: self.used,
            charged: self.charged(),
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
    /// Arena bytes used, including replaced keys and values, what links them,
    /// and deletes. Unused chunk capacity is reported in the engine pool
    /// counters.
    pub arena_bytes: usize,
    /// Bytes charged against the budget.
    pub charged: usize,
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
    /// The update does not fit. A new table may admit it: this one never
    /// reclaims what was replaced.
    BudgetExceeded {
        /// Appended bytes and overhead the update needs.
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
    pub fn last_seq(&self) -> Option<u64> {
        self.0.last_seq
    }

    /// Returns the table's memory accounting.
    pub fn memory(&self) -> MemoryUsage {
        self.0.memory()
    }

    /// The table as it is now, whatever is written to it later.
    pub(crate) fn view(&self) -> TableView {
        TableView {
            bound: self.0.last_seq.unwrap_or(0),
            ..self.latest()
        }
    }

    /// The table with every update, also those still to come.
    pub(crate) fn latest(&self) -> TableView {
        TableView {
            tree: Arc::clone(&self.0.tree.0),
            bound: u64::MAX,
        }
    }

    /// Calls `read` with the latest update of `key`, which may be a
    /// tombstone, if the table holds one.
    #[inline]
    pub(crate) fn read<R>(&self, key: Key<'_>, read: impl FnOnce(Version<'_>) -> R) -> Option<R> {
        get(&self.0.tree.0, u64::MAX, key, read)
    }

    /// Ends the table's mutable life, without copying.
    pub fn freeze(self) -> FrozenMemtable {
        let tree = &self.0.tree.0;
        tree.arena().seal();
        tree.credit().settle(self.0.charged());
        FrozenMemtable { table: self.0 }
    }
}

#[inline]
fn get<R>(tree: &Tree, bound: u64, key: Key<'_>, read: impl FnOnce(Version<'_>) -> R) -> Option<R> {
    let records = tree.arena().reading();
    let row = records.version(tree.find(key, &records)?, bound)?;
    let Record { seq, value, .. } = records.record(row);
    Some(read(Version { seq, value }))
}

/// A table as of one sequence number: later updates are not in it. Shares
/// the table, which may still be written.
#[derive(Clone)]
pub(crate) struct TableView {
    tree: Arc<Tree>,
    bound: u64,
}

impl TableView {
    /// Calls `read` with the latest update of `key` in this view, which may be
    /// a tombstone, if there is one. The page the table is filling may be
    /// locked meanwhile, so `read` must not wait for anything.
    #[inline]
    pub(crate) fn read<R>(&self, key: Key<'_>, read: impl FnOnce(Version<'_>) -> R) -> Option<R> {
        get(&self.tree, self.bound, key, read)
    }

    #[cfg(test)]
    pub(crate) fn bound(&self) -> u64 {
        self.bound
    }

    /// How many handles there are to the table.
    #[cfg(test)]
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.tree)
    }

    /// Whether both views show the same state of the same table.
    #[cfg(test)]
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.tree, &other.tree) && self.bound == other.bound
    }

    /// Limits the view to the updates up to sequence number `bound`.
    #[inline]
    pub(crate) fn set_bound(&mut self, bound: u64) {
        self.bound = bound;
    }

    /// Puts `cursor` before the first key at or above `start`.
    #[inline]
    pub(crate) fn seek(&self, start: Key<'_>, cursor: &mut Cursor) {
        cursor.0.seek(&self.tree, start);
    }

    /// Moves `cursor` to its next update and returns whether there was one.
    #[inline]
    pub(crate) fn advance(&self, cursor: &mut Cursor) -> bool {
        cursor.0.advance(&self.tree, self.bound)
    }

    /// The update `cursor` is at: none before the first
    /// [`advance`](Self::advance) and after the last.
    #[inline]
    pub(crate) fn record<'a>(&'a self, cursor: &'a Cursor) -> Option<Record<'a>> {
        cursor.0.record(&self.tree)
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
        while self.advance(&mut cursor) {
            if let Some(found) = visit(self.record(&cursor)?) {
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
pub(crate) struct Cursor(Position);

impl Cursor {
    /// Heap bytes this keeps for its next use.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.0.retained_bytes()
    }
}

/// A memtable that cannot change. Its pages are all sealed, so its records
/// are borrowed from it.
#[derive(Debug)]
pub struct FrozenMemtable {
    table: Table,
}

impl FrozenMemtable {
    /// A frozen table of `records`, whose stored keys must ascend strictly,
    /// in any sequence order. Every node off the right edge is full, and its
    /// last sequence number is the highest of theirs. Charged like a table
    /// that admitted them by writes.
    pub(crate) fn from_sorted<'a>(
        records: impl IntoIterator<Item = Record<'a>>,
        pool: &ChunkPool,
        slot: usize,
    ) -> Self {
        let mut table = Table::new(usize::MAX, None, pool, slot);
        for record in records {
            let value = match record.value {
                Value::Bytes(bytes) => Some(bytes),
                Value::Tombstone => None,
            };
            let key = Key::plain(record.key);
            assert!(
                table.len == 0 || key.order(&table.highest).is_lt(),
                "keys ascend strictly"
            );
            table
                .add(key, record.seq, value)
                .expect("the budget is unlimited");
            table.last_seq = table.last_seq.max(Some(record.seq));
        }
        table.budget = table.charged();
        Memtable(table).freeze()
    }

    /// Moves this table's charge when it leaves the visible cohorts.
    pub(crate) fn retire(&self) {
        self.table.tree.0.credit().retire();
    }

    /// The whole table, shared.
    pub(crate) fn view(&self) -> TableView {
        TableView {
            tree: Arc::clone(&self.table.tree.0),
            bound: u64::MAX,
        }
    }

    /// Returns the latest update of `key`, which may be a tombstone, or `None`
    /// if the table holds nothing for it.
    #[cfg(test)]
    pub fn get(&self, key: &[u8]) -> Option<Version<'_>> {
        self.get_in(Key::plain(key))
    }

    /// The latest update of a prefixed key.
    pub(crate) fn get_in(&self, key: Key<'_>) -> Option<Version<'_>> {
        let tree = &self.table.tree.0;
        let record = self.borrow(tree.find(key, &tree.arena().reading())?);
        Some(Version {
            seq: record.seq,
            value: record.value,
        })
    }

    fn borrow(&self, row: arena::Row) -> Record<'_> {
        (self.table.tree.0.arena().borrow(row)).expect("a frozen table's pages are sealed")
    }

    /// Returns each key's latest update, in ascending key order.
    pub fn iter(&self) -> Records<'_> {
        self.iter_from_in(Key::plain(&[]))
    }

    /// Returns each update whose key is at or above `start`, in ascending key
    /// order.
    #[cfg(test)]
    pub fn iter_from(&self, start: &[u8]) -> Records<'_> {
        self.iter_from_in(Key::plain(start))
    }

    /// Each update at or above a prefixed key, in ascending key order.
    pub(crate) fn iter_from_in(&self, start: Key<'_>) -> Records<'_> {
        Records {
            table: self,
            rows: self.table.tree.0.rows_from(start),
        }
    }

    /// Greatest stored key strictly below the exclusive end of a prefix.
    pub(crate) fn before(&self, end: &[u8]) -> Option<&[u8]> {
        let row = self.table.tree.0.before(Key::plain(end))?;
        Some(self.borrow(row).key)
    }

    /// Stored keys, ascending, that cut it into parts of about equal record
    /// counts: the separators of the first branch level with `want` of them.
    pub(crate) fn split_keys(&self, want: usize) -> Vec<&[u8]> {
        let rows = self.table.tree.0.separators(want).into_iter();
        rows.map(|row| self.borrow(row).key).collect()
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

    /// Returns the table's memory accounting.
    pub fn memory(&self) -> MemoryUsage {
        self.table.memory()
    }

    /// Observes this table's charge after publication, until its last view drops.
    pub(crate) fn retained_credit(&self) -> credit::RetainedCredit {
        self.table.tree.0.credit().retained()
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

/// Iterates a frozen table's latest updates in ascending key order. Holds a
/// leaf at a time inline, so creating one allocates nothing.
pub struct Records<'a> {
    table: &'a FrozenMemtable,
    rows: Rows,
}

impl<'a> Iterator for Records<'a> {
    type Item = Record<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let row = self.rows.next(&self.table.table.tree.0)?;
        Some(self.table.borrow(row))
    }
}

impl Records<'_> {
    /// Touches the next key in the current leaf so its arena cache line is
    /// already in flight before this iterator advances again.
    #[inline]
    pub(crate) fn touch_next_key(&self) -> u8 {
        self.rows
            .peek()
            .and_then(|row| self.table.borrow(row).key.first().copied())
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
