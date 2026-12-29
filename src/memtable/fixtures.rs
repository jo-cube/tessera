//! Shorthands for tests that fill and read tables.

use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN};
use std::sync::Arc;

use super::*;
use crate::block::Value;
use crate::chunk::ChunkPool;

impl Memtable {
    /// An empty table in a pool of its own.
    pub fn new(budget: usize, after: Option<u64>) -> Self {
        Self::in_pool(budget, after, &ChunkPool::new(0))
    }

    pub(crate) fn in_pool(budget: usize, after: Option<u64>, pool: &ChunkPool) -> Self {
        let clock = Arc::new(Clock::default());
        clock
            .issued
            .store(after.unwrap_or(0), std::sync::atomic::Ordering::Relaxed);
        let mut table = Self::active(budget, pool, &clock);
        table.after = after;
        table
    }

    pub fn put(&mut self, key: &[u8], seq: u64, value: &[u8]) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Bytes(value))
    }

    pub fn delete(&mut self, key: &[u8], seq: u64) -> Result<(), TableError> {
        self.write(Key::plain(key), seq, Value::Tombstone)
    }

    /// The number of keys held, including tombstones.
    pub fn len(&self) -> usize {
        self.tree.len()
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

impl Memtable {
    pub(crate) fn latest(&self) -> TableView {
        TableView {
            tree: self.tree.clone(),
            bound: u64::MAX,
        }
    }
    pub(crate) fn write(
        &mut self,
        key: Key<'_>,
        seq: u64,
        value: Value<'_>,
    ) -> Result<(), TableError> {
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
        if let Some(last) = self.last_seq().filter(|&last| seq <= last) {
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

        let id = self.tree.reserve(1, charge, self.budget).ok_or_else(|| {
            TableError::BudgetExceeded {
                needed: charge,
                available: self.budget - self.used(),
            }
        })?;
        self.tree.restore(id, key, bytes, seq);
        self.tree
            .clock
            .issued
            .store(seq, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}
