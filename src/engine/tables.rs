//! The memtables of a scan, merged.
use super::read::Limit;
use super::*;
use crate::memtable::Cursor;

/// Apply `read` to the newest match. A tombstone also ends the search.
#[inline]
pub(super) fn lookup<R>(
    tables: &[TableView],
    key: Key<'_>,
    mut read: impl FnMut(Version<'_>) -> R,
) -> Option<R> {
    tables.iter().find_map(|table| table.read(key, &mut read))
}

/// A table's next record within the scan's limit.
#[derive(Default)]
struct TableCursor {
    cursor: Cursor,
    /// Key bytes after those all keys of the scan share, padded with zeros.
    /// They decide most comparisons without the key.
    head: u64,
}

impl TableCursor {
    /// Moves to the next record within `limit` and returns whether there is
    /// one.
    #[inline]
    fn step<'a>(
        &mut self,
        table: &'a TableView,
        limit: &Limit<'_>,
        sealed: &mut Option<Record<'a>>,
    ) -> bool {
        if !table.advance_cached(&mut self.cursor, sealed) {
            return false;
        }
        let record = sealed
            .or_else(|| table.record(&self.cursor))
            .expect("moved to a record");
        let key = record.key.strip_prefix(limit.prefix.as_bytes());
        let Some(key) = key.filter(|key| limit.end.admits(key)) else {
            return false;
        };
        let rest = &key[limit.shared.min(key.len())..];
        self.head = match rest.first_chunk() {
            Some(head) => u64::from_be_bytes(*head),
            None => {
                let mut head = [0; 8];
                head[..rest.len()].copy_from_slice(rest);
                u64::from_be_bytes(head)
            }
        };
        true
    }
}

/// Cursors and their order, kept by a reader between scans.
#[derive(Default)]
pub(super) struct Scratch {
    cursors: Vec<TableCursor>,
    order: Vec<u32>,
}

impl Scratch {
    pub(super) fn retained_bytes(&self) -> usize {
        self.cursors.capacity() * size_of::<TableCursor>()
            + self
                .cursors
                .iter()
                .map(|c| c.cursor.retained_bytes())
                .sum::<usize>()
            + self.order.capacity() * size_of::<u32>()
    }

    /// Where the cursors are kept, and how many fit.
    #[cfg(test)]
    pub(super) fn allocation(&self) -> (usize, usize) {
        (self.cursors.as_ptr().addr(), self.cursors.capacity())
    }

    pub(super) fn trim(&mut self, limit: usize) {
        if self.retained_bytes() > limit {
            *self = Self::default();
        }
    }
}

/// Lends the records of several tables in key order. Where tables share a
/// key, the newest one's record is lent and the others' are passed over.
pub(super) struct Tables<'r> {
    /// Newest first among those that may share a key.
    tables: &'r [TableView],
    cursors: &'r mut [TableCursor],
    /// A heap of the tables with records left, by key and then by position.
    order: &'r mut Vec<u32>,
    limit: Limit<'r>,
    /// The most recently advanced table usually wins again. Borrow its
    /// decoded row for comparisons and delivery until the next step.
    recent: usize,
    sealed: Option<Record<'r>>,
}

impl<'r> Tables<'r> {
    pub(super) fn new(
        tables: &'r [TableView],
        limit: Limit<'r>,
        Scratch { cursors, order }: &'r mut Scratch,
    ) -> Self {
        if cursors.len() < tables.len() {
            cursors.resize_with(tables.len(), TableCursor::default);
        }
        order.clear();
        let mut sealed = None;
        for (i, (table, cursor)) in tables.iter().zip(&mut *cursors).enumerate() {
            table.seek(limit.prefix.key(limit.start), &mut cursor.cursor);
            let mut found = cursor.step(table, &limit, &mut sealed);
            if found && limit.after {
                let record = sealed
                    .or_else(|| table.record(&cursor.cursor))
                    .expect("moved to a record");
                if record.key[limit.prefix.as_bytes().len()..] == *limit.start {
                    found = cursor.step(table, &limit, &mut sealed);
                }
            }
            if found {
                order.push(i as u32);
            }
        }
        let mut merge = Self {
            tables,
            cursors,
            order,
            limit,
            sealed,
            recent: tables.len().saturating_sub(1),
        };
        for at in (0..merge.order.len() / 2).rev() {
            merge.sink(at);
        }
        merge
    }

    /// How many tables have records left.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.order.len()
    }

    #[inline]
    fn record_of(&self, table: u32) -> Record<'_> {
        let i = table as usize;
        let record = if self.recent == i { self.sealed } else { None }
            .or_else(|| self.tables[i].record(&self.cursors[i].cursor));
        let record = record.expect("a table in the heap has a record");
        Record {
            key: &record.key[self.limit.prefix.as_bytes().len()..],
            ..record
        }
    }

    #[inline]
    fn compare(&self, a: u32, b: u32) -> std::cmp::Ordering {
        let head = |table: u32| self.cursors[table as usize].head;
        (head(a).cmp(&head(b))).then_with(|| self.record_of(a).key.cmp(self.record_of(b).key))
    }

    /// Restores the heap below `at`.
    #[inline]
    fn sink(&mut self, mut at: usize) {
        while let Some(child) = self.smaller_child(at) {
            let (parent, below) = (self.order[at], self.order[child]);
            if self.compare(parent, below).then(parent.cmp(&below)).is_lt() {
                return;
            }
            self.order.swap(at, child);
            at = child;
        }
    }

    #[inline]
    fn smaller_child(&self, at: usize) -> Option<usize> {
        let left = 2 * at + 1;
        let &a = self.order.get(left)?;
        Some(match self.order.get(left + 1) {
            Some(&b) if self.compare(b, a).then(b.cmp(&a)).is_lt() => left + 1,
            _ => left,
        })
    }

    /// Moves the table at `at` of the heap, its top or just below it, to its
    /// next record.
    #[inline]
    fn step(&mut self, at: usize) {
        let i = self.order[at] as usize;
        self.recent = i;
        if !self.cursors[i].step(&self.tables[i], &self.limit, &mut self.sealed) {
            self.order.swap_remove(at);
        }
        if self.order.len() > 1 {
            self.sink(at);
        }
    }

    /// The smallest key left.
    #[inline]
    pub(super) fn key(&self) -> Option<&[u8]> {
        Some(self.record()?.key)
    }

    /// The newest record of the smallest key left.
    #[inline]
    pub(super) fn record(&self) -> Option<Record<'_>> {
        self.order.first().map(|&top| self.record_of(top))
    }

    /// Passes the smallest key left in every table.
    #[inline]
    pub(super) fn pass(&mut self) {
        while let Some(child) = self.smaller_child(0)
            && self.compare(self.order[0], self.order[child]).is_eq()
        {
            self.step(child);
        }
        self.step(0);
    }
}
