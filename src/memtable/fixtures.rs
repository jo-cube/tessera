//! Shorthands for tests that fill and read tables.

use std::sync::Arc;

use super::{FrozenMemtable, Key, Memtable, Records, TableError, TableView};
use crate::block::Value;
use crate::chunk::ChunkPool;

impl Memtable {
    /// An empty table in a pool of its own.
    pub fn new(budget: usize, after: Option<u64>) -> Self {
        Self::in_pool(budget, after, &ChunkPool::new(0))
    }

    pub(crate) fn in_pool(budget: usize, after: Option<u64>, pool: &ChunkPool) -> Self {
        Self::in_pool_slot(budget, after, pool, 0)
    }

    pub fn put(&mut self, key: &[u8], seq: u64, value: &[u8]) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Bytes(value))
    }

    pub fn delete(&mut self, key: &[u8], seq: u64) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Tombstone)
    }

    /// The number of keys held, including tombstones.
    pub fn len(&self) -> usize {
        self.0.len
    }
}

impl TableView {
    pub(crate) fn bound(&self) -> u64 {
        self.bound
    }

    /// How many handles there are to the table.
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.tree)
    }

    /// Whether both views show the same state of the same table.
    pub(crate) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.tree, &other.tree) && self.bound == other.bound
    }
}

impl FrozenMemtable {
    /// Each key's latest update, in ascending key order.
    pub fn iter(&self) -> Records<'_> {
        self.iter_from_in(Key::plain(&[]))
    }

    pub fn iter_from(&self, start: &[u8]) -> Records<'_> {
        self.iter_from_in(Key::plain(start))
    }

    pub fn is_empty(&self) -> bool {
        self.table.len == 0
    }
}
