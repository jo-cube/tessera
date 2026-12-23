//! The records of one table, in chunks its one writer fills in turn. A row
//! names a record by page and offset and stays valid for the arena's life:
//! records are never moved, changed or freed before it.
//!
//! A full page is sealed: readers then borrow its bytes without a lock. Only
//! the open page, which the writer still fills, has one. The writer holds it
//! for the copy of one record, a reader for at most one lookup.
//! A row's release store in the tree publishes the append. Sealing sets
//! the page's OnceLock before releasing the write lock, so a reader that
//! misses the page can check again after acquiring the read lock.
//!
//! A record starts with its sequence number and lengths. One that replaces
//! an older record of its key also links to it, and to one further back, so
//! that a reader of an earlier state finds its version in a number of steps
//! logarithmic in the updates since.
use std::cell::OnceCell;
use std::sync::{OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::Key;
use super::slots::Slots;
use crate::block::Value;
#[cfg(test)]
use crate::chunk::CHUNK_BYTES;
use crate::chunk::{Chunk, ChunkPool};
use crate::memtable::Record;

/// A record's place: its page, counted from 1, and its offset.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Row(u64);

impl Row {
    /// No record.
    pub(super) const NONE: Self = Self(0);

    fn new(page: u32, offset: usize) -> Self {
        Self((u64::from(page) + 1) << 32 | offset as u64)
    }
    pub(super) fn from_bits(bits: u64) -> Self {
        Self(bits)
    }
    pub(super) fn bits(self) -> u64 {
        self.0
    }
    pub(super) fn is_none(self) -> bool {
        self.0 == 0
    }
    fn page(self) -> u32 {
        (self.0 >> 32) as u32 - 1
    }
    fn offset(self) -> usize {
        self.0 as u32 as usize
    }
}

/// Sequence number, key length with flags, value length.
const HEAD: usize = 16;
/// The replaced record, one further back, and how many came before.
const LINKS: usize = 20;
/// What a record that replaces another takes beyond its key and value.
pub(super) const REPLACING: usize = HEAD + LINKS;

const DELETES: u32 = 1 << 31;
const REPLACES: u32 = 1 << 30;

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(*bytes[at..].first_chunk().expect("a whole record"))
}
fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(*bytes[at..].first_chunk().expect("a whole record"))
}

/// Older versions of a record's key.
#[derive(Clone, Copy)]
struct Links {
    /// The version this one replaced.
    older: Row,
    /// A version further back, chosen so that following it whenever it is
    /// still too new reaches any version in logarithmic time.
    skip: Row,
    /// The versions before this one.
    depth: u32,
}

#[inline]
fn key(bytes: &[u8]) -> &[u8] {
    let len = u32_at(bytes, 8);
    let start = if len & REPLACES == 0 { HEAD } else { REPLACING };
    &bytes[start..start + (len & !(DELETES | REPLACES)) as usize]
}

#[inline]
fn record(bytes: &[u8]) -> Record<'_> {
    let key = key(bytes);
    let len = u32_at(bytes, 8);
    let start = if len & REPLACES == 0 { HEAD } else { REPLACING } + key.len();
    Record {
        key,
        seq: u64_at(bytes, 0),
        value: if len & DELETES == 0 {
            Value::Bytes(&bytes[start..start + u32_at(bytes, 12) as usize])
        } else {
            Value::Tombstone
        },
    }
}

struct Page {
    chunk: Chunk,
    used: usize,
}

#[derive(Default)]
struct Open {
    /// The number the open page has, if there is one.
    number: u32,
    page: Option<Page>,
    /// Pages begun.
    pages: u32,
}

pub(super) struct Arena {
    pool: ChunkPool,
    slot: usize,
    sealed: Slots<OnceLock<Page>>,
    open: RwLock<Open>,
}

impl Arena {
    pub(super) fn new(pool: &ChunkPool, slot: usize) -> Self {
        Self {
            pool: pool.clone(),
            slot,
            sealed: Slots::new(),
            open: RwLock::default(),
        }
    }

    /// Bytes from `row` to the end of its page, if that is sealed.
    #[inline]
    fn sealed(&self, row: Row) -> Option<&[u8]> {
        let page = self.sealed.get(row.page())?.get()?;
        Some(&page.chunk.bytes()[row.offset()..])
    }

    /// The record at `row`, borrowed if its page is sealed. Every page of a
    /// table that takes no more writes is.
    #[inline]
    pub(super) fn borrow(&self, row: Row) -> Option<Record<'_>> {
        self.sealed(row).map(record)
    }

    /// Reads records wherever they are.
    #[inline]
    pub(super) fn reading(&self) -> Reading<'_> {
        Reading {
            arena: self,
            open: OnceCell::new(),
        }
    }

    /// Links for a record that replaces `older`.
    fn link(&self, older: Row) -> Links {
        // The skips form a skew-binary list: two equal jumps in a row merge
        // into one over both.
        let records = self.reading();
        let at = |row| {
            records.links(row).unwrap_or(Links {
                older: row,
                skip: row,
                depth: 0,
            })
        };
        let first = at(older);
        let second = at(first.skip);
        let third = at(second.skip);
        let merge = first.depth > 0 && first.depth - second.depth == second.depth - third.depth;
        Links {
            older,
            skip: if merge { second.skip } else { older },
            depth: first.depth.saturating_add(1),
        }
    }

    /// Adds a record, which replaces the one at `older` unless that is none.
    /// Only the table's writer may call this.
    pub(super) fn append(&self, key: Key<'_>, seq: u64, value: Option<&[u8]>, older: Row) -> Row {
        let mut head = [0; REPLACING];
        let mut flags = if value.is_none() { DELETES } else { 0 };
        let value = value.unwrap_or_default();
        head[..8].copy_from_slice(&seq.to_le_bytes());
        head[12..16].copy_from_slice(&(value.len() as u32).to_le_bytes());
        let head_len = if older.is_none() {
            HEAD
        } else {
            let links = self.link(older);
            head[HEAD..HEAD + 8].copy_from_slice(&links.older.0.to_le_bytes());
            head[HEAD + 8..HEAD + 16].copy_from_slice(&links.skip.0.to_le_bytes());
            head[HEAD + 16..].copy_from_slice(&links.depth.to_le_bytes());
            flags |= REPLACES;
            REPLACING
        };
        head[8..12].copy_from_slice(&(key.len() as u32 | flags).to_le_bytes());
        self.push(&[&head[..head_len], key.prefix, key.key, value])
    }

    fn push(&self, parts: &[&[u8]]) -> Row {
        let len = parts.iter().map(|part| part.len()).sum();
        let mut open = self.open.write().unwrap_or_else(PoisonError::into_inner);
        let open = &mut *open;
        let capacity = self.pool.arena_bytes();
        if len > capacity {
            let number = open.pages;
            open.pages += 1;
            let chunk = Chunk::exact_parts(parts);
            self.keep(number, Page { chunk, used: len });
            return Row::new(number, 0);
        }
        if open.page.as_ref().is_none_or(|p| p.used + len > capacity) {
            self.close(open);
            open.number = open.pages;
            open.pages += 1;
            open.page = Some(Page {
                chunk: self.pool.take_in(self.slot),
                used: 0,
            });
        }
        let page = open.page.as_mut().expect("opened above");
        let row = Row::new(open.number, page.used);
        for part in parts {
            page.chunk.bytes_mut()[page.used..page.used + part.len()].copy_from_slice(part);
            page.used += part.len();
        }
        page.chunk.set_used_in(&self.pool, page.used);
        row
    }

    fn keep(&self, number: u32, page: Page) {
        let kept = self.sealed.add(number).set(page);
        assert!(kept.is_ok(), "a page is sealed once");
    }

    fn close(&self, open: &mut Open) {
        if let Some(page) = open.page.take() {
            self.keep(open.number, page);
        }
    }

    /// Seals the open page. Only the table's writer may call this.
    pub(super) fn seal(&self) {
        self.close(&mut self.open.write().unwrap_or_else(PoisonError::into_inner));
    }
}

/// One use of an arena's records. From the first record in the open page
/// on, it keeps the writer from adding to that page, so it should be short,
/// and the writer itself must end its own before it appends.
pub(super) struct Reading<'a> {
    arena: &'a Arena,
    open: OnceCell<RwLockReadGuard<'a, Open>>,
}

impl Reading<'_> {
    /// The bytes from `row` on.
    #[inline]
    fn bytes(&self, row: Row) -> &[u8] {
        match self.arena.sealed(row) {
            Some(bytes) => bytes,
            None => self.open_bytes(row),
        }
    }

    fn open_bytes(&self, row: Row) -> &[u8] {
        let open = self.open.get_or_init(|| {
            let open = self.arena.open.read();
            open.unwrap_or_else(PoisonError::into_inner)
        });
        match &open.page {
            Some(page) if open.number == row.page() => &page.chunk.bytes()[row.offset()..],
            // A page is sealed before the lock that closed it is released.
            _ => self.arena.sealed(row).expect("the page was sealed"),
        }
    }

    #[inline]
    pub(super) fn record(&self, row: Row) -> Record<'_> {
        record(self.bytes(row))
    }

    #[inline]
    pub(super) fn key(&self, row: Row) -> &[u8] {
        key(self.bytes(row))
    }

    /// Copies the record at `row` to `copy` if its page is still open, and
    /// empties `copy` if not.
    #[inline]
    pub(super) fn copy_open(&self, row: Row, copy: &mut Vec<u8>) {
        copy.clear();
        if self.arena.sealed(row).is_none() {
            let bytes = self.open_bytes(row);
            let record = record(bytes);
            let value = match record.value {
                Value::Bytes(value) => value.len(),
                Value::Tombstone => 0,
            };
            let links = u32_at(bytes, 8) & REPLACES != 0;
            let head = if links { REPLACING } else { HEAD };
            copy.extend_from_slice(&bytes[..head + record.key.len() + value]);
        }
    }

    #[inline]
    fn seq(&self, row: Row) -> u64 {
        u64_at(self.bytes(row), 0)
    }

    fn links(&self, row: Row) -> Option<Links> {
        let bytes = self.bytes(row);
        (u32_at(bytes, 8) & REPLACES != 0).then(|| Links {
            older: Row(u64_at(bytes, HEAD)),
            skip: Row(u64_at(bytes, HEAD + 8)),
            depth: u32_at(bytes, HEAD + 16),
        })
    }

    /// The newest version at or below `bound` of the key `row` is the latest
    /// version of, if it had one.
    #[inline]
    pub(super) fn version(&self, row: Row, bound: u64) -> Option<Row> {
        if self.seq(row) <= bound {
            return Some(row);
        }
        self.older_version(row, bound)
    }

    #[cold]
    fn older_version(&self, mut row: Row, bound: u64) -> Option<Row> {
        loop {
            let links = self.links(row)?;
            row = if self.seq(links.skip) > bound {
                links.skip
            } else if self.seq(links.older) > bound {
                links.older
            } else {
                return Some(links.older);
            };
        }
    }
}

/// The record [`copy_open`](Reading::copy_open) copied.
#[inline]
pub(super) fn copied(copy: &[u8]) -> Record<'_> {
    record(copy)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes(len: usize, byte: u8) -> Vec<u8> {
        vec![byte; len]
    }

    #[test]
    fn records_are_whole_and_readable_before_and_after_their_page_is_sealed() {
        let pool = ChunkPool::new(2 * CHUNK_BYTES);
        let arena = Arena::new(&pool, 0);
        let values = [
            bytes(CHUNK_BYTES - 100, 1),
            bytes(32, 2),
            bytes(CHUNK_BYTES + 1, 3),
            bytes(CHUNK_BYTES - 100, 4),
            bytes(0, 0),
        ];
        let rows: Vec<_> = (values.iter().enumerate())
            .map(|(i, value)| {
                arena.append(
                    Key {
                        prefix: b"p",
                        key: &[i as u8],
                    },
                    i as u64,
                    Some(value),
                    Row::NONE,
                )
            })
            .collect();
        // The first page is full, the large record has its own, and the last
        // two share the open one.
        let borrowed: Vec<_> = rows.iter().map(|&r| arena.borrow(r).is_some()).collect();
        assert_eq!(borrowed, [true, true, true, false, false]);
        for sealed in [false, true] {
            if sealed {
                arena.seal();
            }
            for (i, (&row, value)) in rows.iter().zip(&values).enumerate() {
                let expected = Record {
                    key: &[b'p', i as u8],
                    seq: i as u64,
                    value: Value::Bytes(value),
                };
                assert_eq!(arena.reading().record(row), expected);
                assert!(!sealed || arena.borrow(row) == Some(expected));
            }
        }
        assert_eq!(pool.stats().1, 2 * CHUNK_BYTES);
        drop(arena);
        assert_eq!(pool.stats(), (2 * CHUNK_BYTES, 0, 2 * CHUNK_BYTES));
    }

    /// Every bound finds exactly its version, in logarithmic time.
    #[test]
    fn each_version_of_a_key_is_found_in_few_steps() {
        let arena = Arena::new(&ChunkPool::new(0), 0);
        let mut rows: Vec<Row> = Vec::new();
        for i in 0..5_000u64 {
            let older = rows.last().copied().unwrap_or_default();
            rows.push(arena.append(Key::plain(b"key"), 10 * i + 5, None, older));
        }
        let newest = *rows.last().unwrap();
        let arena = arena.reading();
        for (i, &row) in rows.iter().enumerate() {
            for bound in [10 * i as u64 + 5, 10 * i as u64 + 14] {
                assert!(arena.version(newest, bound) == Some(row), "{bound}");
            }
            let (mut at, mut steps) = (newest, 0);
            while arena.seq(at) > 10 * i as u64 + 5 {
                let links = arena.links(at).unwrap();
                let skip = arena.seq(links.skip) > 10 * i as u64 + 5;
                at = if skip { links.skip } else { links.older };
                steps += 1;
            }
            assert!(steps <= 40, "{steps} steps to version {i}");
        }
        assert!(arena.version(newest, 4).is_none());
    }
}
