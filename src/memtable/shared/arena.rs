//! Payload pages. An address names bytes for the life of the table.
//! Publish a full page before releasing its stripe. A reader that misses
//! the sealed page takes that stripe and checks again. No operation holds
//! two stripes or keeps a page locked across a tree edit.
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering::Relaxed};
use std::sync::{OnceLock, PoisonError, RwLock, RwLockReadGuard};

use super::Credit;
use crate::block::Value;
use crate::chunk::{CHUNK_BYTES, Chunk, ChunkPool};
use crate::memtable::slots::Slots;
use crate::memtable::{Key, Record};

pub(crate) const STRIPES: usize = 16;

static NEXT: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    pub(crate) static STRIPE: usize = NEXT.fetch_add(1, Relaxed) % STRIPES;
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
pub(crate) struct Open {
    number: u32,
    used: usize,
    chunk: Option<Chunk>,
}

pub(crate) struct Arena {
    pool: ChunkPool,
    pages: Slots<Page>,
    count: AtomicU32,

    stripes: [Stripe; STRIPES],
}

/// A table admits fewer than 2^27 rows, hence fewer than 2^27 pages.
/// Pooled chunks have at most 2^20 bytes. An exact chunk starts at zero.
/// The remaining 17 bits fit even a maximum-length prefixed key.
#[derive(Clone, Copy)]
pub(crate) struct Address(pub(crate) u64);

impl Address {
    pub(super) fn key_len(self) -> usize {
        (self.0 >> 47) as usize
    }

    fn new(number: u32, offset: usize, key_len: usize) -> Self {
        debug_assert!(number < 1 << 27 && offset < CHUNK_BYTES && key_len < 1 << 17);
        Self((key_len as u64) << 47 | u64::from(number) << 20 | offset as u64)
    }
}

pub(crate) enum Bytes<'a> {
    Sealed(&'a Chunk),
    Open(RwLockReadGuard<'a, Open>),
}
pub(crate) struct Data<'a> {
    bytes: Bytes<'a>,
    address: Address,
}
impl<'a> Data<'a> {
    pub(crate) fn address(&self) -> u64 {
        self.address.0
    }
    #[inline]
    pub(crate) fn sealed(&self, seq: u64) -> Option<Record<'a>> {
        let Bytes::Sealed(chunk) = self.bytes else {
            return None;
        };
        let bytes = &chunk.bytes()[self.address.0 as usize & (CHUNK_BYTES - 1)..];
        let n = self.address.key_len();
        let len = u32::from_le_bytes(*bytes.first_chunk().unwrap());
        Some(Record {
            seq,
            key: &bytes[4..4 + n],
            value: if len == u32::MAX {
                Value::Tombstone
            } else {
                Value::Bytes(&bytes[4 + n..][..len as usize])
            },
        })
    }

    #[inline]
    fn record(&self) -> &[u8] {
        let chunk = match &self.bytes {
            Bytes::Sealed(chunk) => chunk,
            Bytes::Open(open) => open.chunk.as_ref().unwrap(),
        };
        &chunk.bytes()[self.address.0 as usize & (CHUNK_BYTES - 1)..]
    }
    pub(crate) fn key(&self) -> &[u8] {
        &self.record()[4..4 + self.address.key_len()]
    }
    pub(crate) fn value(&self) -> Option<&[u8]> {
        let bytes = self.record();
        let len = u32::from_le_bytes(*bytes.first_chunk().unwrap());
        (len != u32::MAX).then(|| &bytes[4 + self.address.key_len()..][..len as usize])
    }
}

impl Arena {
    pub(crate) fn new(pool: &ChunkPool) -> Self {
        Self {
            pool: pool.clone(),
            pages: Slots::new(),
            count: AtomicU32::new(0),
            stripes: std::array::from_fn(|_| Stripe::default()),
        }
    }
    pub(crate) fn directory_bytes(&self) -> usize {
        Slots::<Page>::allocated(self.count.load(Relaxed) as usize)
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

    pub(crate) fn seal(&self) {
        for stripe in &self.stripes {
            self.close(&mut stripe.0.write().unwrap_or_else(PoisonError::into_inner));
        }
    }

    fn new_page(&self, credit: &Credit) -> u32 {
        let number = self.count.fetch_add(1, Relaxed);
        let n = number as usize;
        let extra = Slots::<Page>::allocated(n + 1) - Slots::<Page>::allocated(n);
        if extra != 0 {
            credit.add(extra);
        }
        number
    }

    pub(super) fn append(&self, key: Key<'_>, value: Option<&[u8]>, credit: &Credit) -> Address {
        let stripe = STRIPE.with(|s| *s);
        let head = value.map_or(u32::MAX, |v| v.len() as u32).to_le_bytes();
        let value = value.unwrap_or_default();
        let key_len = key.len();
        let len = 4 + key_len + value.len();
        let cap = self.pool.arena_bytes();
        // Larger records would each leave an open page with no room for a peer.
        if len > cap / 2 {
            let number = self.new_page(credit);
            let chunk = Chunk::exact_parts(&[&head, key.prefix, key.key, value]);

            self.pages.add(number).sealed.set(chunk).unwrap();
            return Address::new(number, 0, key_len);
        }
        super::note(super::Scope::Striped, 1);
        let mut g = self.stripes[stripe]
            .0
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let open = &mut *g;
        if open.chunk.is_none() || open.used + len > cap {
            self.close(open);
            open.number = self.new_page(credit);
            self.pages.add(open.number).stripe.store(stripe, Relaxed);
            open.chunk = Some(self.pool.take_in(stripe));
            open.used = 0;
        }
        let address = Address::new(open.number, open.used, key_len);
        let chunk = open.chunk.as_mut().unwrap();
        let bytes = &mut chunk.bytes_mut()[open.used..open.used + len];
        bytes[..4].copy_from_slice(&head);
        bytes[4..4 + key.prefix.len()].copy_from_slice(key.prefix);
        bytes[4 + key.prefix.len()..4 + key_len].copy_from_slice(key.key);
        bytes[4 + key_len..].copy_from_slice(value);
        open.used += len;
        chunk.set_used_in(&self.pool, open.used);
        address
    }

    #[inline]
    pub(crate) fn read(&self, address: Address) -> Data<'_> {
        let number = ((address.0 >> 20) & ((1 << 27) - 1)) as u32;
        let page = self.pages.get(number).unwrap();
        let bytes = match page.sealed.get() {
            Some(chunk) => Bytes::Sealed(chunk),
            None => {
                super::note(super::Scope::Striped, 1);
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
