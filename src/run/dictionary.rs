//! Immutable trained dictionaries shared by a keyspace's runs and encoders.

use crate::ledger::{Account, Charge, Ledger};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use zstd_safe::{CDict, DDict};

pub(crate) const MIN_DICTIONARY: usize = 16 << 10;
pub(crate) const MAX_DICTIONARY: usize = 512 << 10;
/// The largest dictionary tried is the stored bytes over this. With its
/// tables a dictionary holds several times its length.
pub(crate) const DICTIONARY_MULTIPLE: usize = 16;
/// Less than this never pays for a dictionary: the prepared tables of the
/// smallest hold half a mebibyte.
pub(crate) const MIN_STORED: usize = 1 << 20;
/// Most bytes sampled from one block, so a sample spans many blocks whatever
/// their length; it also caps each block's sampling weight.
pub(crate) const SAMPLE_CHUNK: usize = 16 << 10;

/// What the last training of a keyspace saw.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Trained {
    /// Bytes the keyspace held, of which the sample was an even part.
    pub(crate) held: u64,
    /// Bytes that must have arrived for another training while writes go on.
    pub(crate) due: u64,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryState {
    pub(crate) active: Option<Arc<SharedDictionary>>,
    pub(crate) trained: Option<Trained>,
    /// Arrival threshold and best stored fraction since comparing forms.
    pub(crate) compare_at: u64,
    pub(crate) stored_fraction: f64,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryContext {
    pub(crate) state: Mutex<DictionaryState>,
    /// Record bytes published by flushes and ordered batches.
    arrived: AtomicU64,
    /// How many of them a training must have seen to be of use.
    wanted: AtomicU64,
}

impl PartialEq for DictionaryContext {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
impl Eq for DictionaryContext {}

impl DictionaryContext {
    pub(crate) fn active(&self) -> Option<Arc<SharedDictionary>> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
            .clone()
    }

    pub(crate) fn arrive(&self, bytes: u64) {
        self.arrived.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn arrived(&self) -> u64 {
        self.arrived.load(Ordering::Relaxed)
    }

    /// Asks trainings that have not seen all that has arrived to give up.
    pub(crate) fn supersede(&self) {
        self.wanted.fetch_max(self.arrived(), Ordering::Relaxed);
    }

    /// Whether a training that began after `seen` bytes should give up.
    pub(crate) fn superseded(&self, seen: u64) -> bool {
        seen < self.wanted.load(Ordering::Relaxed)
    }
}

pub(crate) struct SharedDictionary {
    pub(crate) id: u64,
    pub(crate) bytes: Box<[u8]>,
    pub(crate) words: Option<Box<super::words::Words>>,
    pub(super) cdict: CDict<'static>,
    pub(super) waiting: Option<CDict<'static>>,
    pub(super) ddict: DDict<'static>,
    /// Held until the last run, snapshot or build using it drops.
    charge: Charge,
}

impl SharedDictionary {
    pub(crate) fn new(id: u64, bytes: Vec<u8>, ledger: Arc<Ledger>) -> Option<Arc<Self>> {
        if id == 0
            || bytes.len() > MAX_DICTIONARY
            || zstd_safe::get_dict_id_from_dict(&bytes).is_none()
        {
            return None;
        }
        let ddict = DDict::try_create(&bytes)?;
        let cdict = CDict::try_create(&bytes, super::codec::ZSTD_LEVEL)?;
        // Both trained and recovered dictionaries can encode waiting pages.
        // If the fast tables cannot be allocated, the packed tables work too.
        let waiting = CDict::try_create(&bytes, super::codec::WAITING_LEVEL);
        let charged = size_of::<Self>()
            + bytes.len()
            + ddict.sizeof()
            + cdict.sizeof()
            + waiting.as_ref().map_or(0, CDict::sizeof);
        Some(Arc::new(Self {
            id,
            bytes: bytes.into_boxed_slice(),
            words: None,
            cdict,
            waiting,
            ddict,
            charge: ledger.charge(Account::Dictionaries, charged),
        }))
    }

    /// Only a newly trained or freshly recovered dictionary is mutable.
    pub(crate) fn with_words(mut self: Arc<Self>, words: super::words::Words) -> Arc<Self> {
        let d = Arc::get_mut(&mut self).expect("unpublished dictionary");
        d.charge
            .resize(d.memory() + size_of_val(&words) + words.memory());
        d.words = Some(Box::new(words));
        self
    }

    pub(crate) fn train(
        samples: &[u8],
        sizes: &[usize],
        target: usize,
        ledger: Arc<Ledger>,
    ) -> Option<Arc<Self>> {
        let mut bytes = Vec::with_capacity(target.clamp(MIN_DICTIONARY, MAX_DICTIONARY));
        zstd_safe::train_from_buffer(&mut bytes, samples, sizes).ok()?;
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = RandomState::new()
            .hash_one(NEXT.fetch_add(1, Ordering::Relaxed))
            .max(1);
        Self::new(id, bytes, ledger)
    }

    pub(crate) fn stored_len(&self) -> usize {
        self.bytes.len() + self.words.as_ref().map_or(0, |w| w.bytes.len())
    }

    /// Bytes held by the dictionary, its copies and its prepared tables.
    pub(crate) fn memory(&self) -> usize {
        self.charge.bytes()
    }
}

impl fmt::Debug for SharedDictionary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDictionary")
            .field("id", &self.id)
            .field("bytes", &self.bytes.len())
            .field("charged", &self.charge.bytes())
            .finish()
    }
}

pub(crate) fn dictionary_size(
    blocks: &[impl AsRef<[u8]>],
    dictionary: Option<&Arc<SharedDictionary>>,
    encoding: super::Encoding,
) -> usize {
    let mut encoder = super::codec::Compressor::new(encoding);
    encoder.dictionary = dictionary;
    let max_len = blocks.iter().map(|b| b.as_ref().len()).max().unwrap_or(0);
    encoder.begin_segment(max_len);
    let mut out = Vec::new();
    blocks
        .iter()
        .map(|block| {
            let block = block.as_ref();
            encoder.set_hint(block.len());
            let (_, start) = encoder.encode_zstd(block, block.len(), &mut out);
            out.len() - start
        })
        .sum()
}
