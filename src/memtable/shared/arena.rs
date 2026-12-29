//! Payload pages. An address names bytes for the life of the table.
//! Publish a full page before releasing its stripe. A reader that misses
//! the sealed page takes that stripe and checks again. No operation holds
//! two stripes or keeps a page locked across a tree edit.
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::Op;
use crate::chunk::{CHUNK_BYTES, Chunk, ChunkPool};
use crate::memtable::slots::Slots;

pub(super) const STRIPES: usize = 16;

static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static STRIPE: usize = NEXT.fetch_add(1, Relaxed) % STRIPES;
}

#[derive(Default)]
struct Page {
    stripe: AtomicUsize,
    sealed: OnceLock<Chunk>,
}

#[derive(Default)]
#[repr(align(128))]
struct Stripe(RwLock<Open>);

#[derive(Default)]
pub(super) struct Open {
    number: u32,
    used: usize,
    chunk: Option<Chunk>,
}

pub(super) struct Arena {
    pool: ChunkPool,
    pages: Slots<Page>,
    count: AtomicU32,
    exact: AtomicUsize,
    stripes: [Stripe; STRIPES],
}

/// A table admits fewer than 2^27 rows, hence fewer than 2^27 pages.
/// Pooled chunks have at most 2^20 bytes. An exact chunk starts at zero.
/// The remaining 17 bits fit even a maximum-length prefixed key.
#[derive(Clone, Copy)]
pub(super) struct Address(pub(super) u64);

impl Address {
    fn new(number: u32, offset: usize, key_len: usize) -> Self {
        debug_assert!(number < 1 << 27 && offset < CHUNK_BYTES && key_len < 1 << 17);
        Self((key_len as u64) << 47 | u64::from(number) << 20 | offset as u64)
    }
}

pub(super) enum Bytes<'a> {
    Sealed(&'a Chunk),
    Open(RwLockReadGuard<'a, Open>),
}
pub(super) struct Data<'a> {
    bytes: Bytes<'a>,
    address: Address,
}
impl Data<'_> {
    #[inline]
    fn record(&self) -> &[u8] {
        let chunk = match &self.bytes {
            Bytes::Sealed(chunk) => chunk,
            Bytes::Open(open) => open.chunk.as_ref().unwrap(),
        };
        &chunk.bytes()[self.address.0 as usize & (CHUNK_BYTES - 1)..]
    }
    pub(super) fn key(&self) -> &[u8] {
        &self.record()[4..4 + (self.address.0 >> 47) as usize]
    }
    pub(super) fn value(&self) -> Option<&[u8]> {
        let bytes = self.record();
        let len = u32::from_le_bytes(*bytes.first_chunk().unwrap());
        (len != u32::MAX).then(|| &bytes[4 + (self.address.0 >> 47) as usize..][..len as usize])
    }
}

impl Arena {
    pub(super) fn new(limit: usize) -> Self {
        let pool = ChunkPool::with_slots(0, STRIPES + 1);
        pool.limit_arena(limit, STRIPES);
        Self {
            pool,
            pages: Slots::new(),
            count: AtomicU32::new(0),
            exact: AtomicUsize::new(0),
            stripes: std::array::from_fn(|_| Stripe::default()),
        }
    }

    /// The segment holding the last page ends at this power of two
    /// minus the length of the first segment.
    pub(super) fn allocated(&self) -> usize {
        let count = self.count.load(Relaxed) as usize;
        self.pool.ledger().checked_out()
            + self.exact.load(Relaxed)
            + Slots::<Page>::allocated(count)
    }

    fn close(&self, open: &mut Open) {
        if let Some(chunk) = open.chunk.take() {
            self.pages
                .get(open.number)
                .unwrap()
                .sealed
                .set(chunk)
                .unwrap();
        }
    }

    pub(super) fn seal(&self) {
        for stripe in &self.stripes {
            self.close(&mut stripe.0.write().unwrap_or_else(PoisonError::into_inner));
        }
    }

    pub(super) fn append(&self, op: Op<'_>) -> Address {
        let stripe = STRIPE.with(|s| *s);
        let space = op.space.to_be_bytes();
        let value = op.value.unwrap_or_default();
        let head = op.value.map_or(u32::MAX, |v| v.len() as u32).to_le_bytes();
        let key_len = 4 + op.key.len();
        let len = 4 + key_len + value.len();
        let cap = self.pool.arena_bytes();
        if len > cap {
            let number = self.count.fetch_add(1, Relaxed);
            let chunk = Chunk::exact_parts(&[&head, &space, op.key, value]);
            self.exact.fetch_add(len, Relaxed);
            self.pages.add(number).sealed.set(chunk).unwrap();
            return Address::new(number, 0, key_len);
        }
        let mut g = self.stripes[stripe]
            .0
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let open = &mut *g;
        if open.chunk.is_none() || open.used + len > cap {
            self.close(open);
            open.number = self.count.fetch_add(1, Relaxed);
            self.pages.add(open.number).stripe.store(stripe, Relaxed);
            open.chunk = Some(self.pool.take_in(stripe));
            open.used = 0;
        }
        let address = Address::new(open.number, open.used, key_len);
        let chunk = open.chunk.as_mut().unwrap();
        let bytes = &mut chunk.bytes_mut()[open.used..open.used + len];
        bytes[..4].copy_from_slice(&head);
        bytes[4..8].copy_from_slice(&space);
        bytes[8..4 + key_len].copy_from_slice(op.key);
        bytes[4 + key_len..].copy_from_slice(value);
        open.used += len;
        chunk.set_used_in(&self.pool, open.used);
        address
    }

    #[inline]
    pub(super) fn read(&self, address: Address) -> Data<'_> {
        let number = ((address.0 >> 20) & ((1 << 27) - 1)) as u32;
        let page = self.pages.get(number).unwrap();
        let bytes = match page.sealed.get() {
            Some(chunk) => Bytes::Sealed(chunk),
            None => {
                let open = self.stripes[page.stripe.load(Relaxed)]
                    .0
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                if open.number == number && open.chunk.is_some() {
                    Bytes::Open(open)
                } else {
                    Bytes::Sealed(page.sealed.get().unwrap())
                }
            }
        };
        Data { bytes, address }
    }
}
