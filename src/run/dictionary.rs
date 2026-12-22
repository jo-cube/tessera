//! Immutable trained dictionaries shared by a keyspace's runs and encoders.

use crate::ledger::{Account, Charge, Ledger};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use zstd_safe::{CDict, DDict};

#[cfg(test)]
pub(crate) const SEGMENT_RAW_LEN: usize = 4 << 20;
pub(crate) const MIN_DICTIONARY: usize = 16 << 10;
pub(crate) const MAX_DICTIONARY: usize = 256 << 10;
/// Keep the target dictionary within one sixteenth of observed stored bytes.
pub(crate) const DICTIONARY_MULTIPLE: usize = 16;
pub(crate) const MIN_STORED: usize = DICTIONARY_MULTIPLE * MIN_DICTIONARY;
/// FastCover's sample-to-dictionary recommendation, with bounded scratch.
pub(crate) const SAMPLE_MULTIPLE: usize = 100;
pub(crate) const MAX_SAMPLE: usize = 24 << 20;
/// Most bytes sampled from one block, so a sample spans many blocks whatever
/// their length; it also caps each block's sampling weight.
pub(crate) const SAMPLE_CHUNK: usize = 16 << 10;
/// An independent probe adds about one sixty-fourth of normal encoding work.
pub(super) const PROBE_INTERVAL: u64 = 64;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DictionaryObservation {
    pub(crate) raw: u64,
    pub(crate) stored: u64,
    pub(crate) probe: u64,
    pub(crate) probe_current: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct DictionaryBaseline {
    pub(crate) ratio: f64,
    pub(crate) gain: f64,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryState {
    pub(crate) active: Option<Arc<SharedDictionary>>,
    pub(crate) last_attempt: Option<u64>,
    /// Encoded raw bytes after `last_attempt` that make the next attempt due.
    pub(crate) interval: u64,
    pub(crate) previous: DictionaryObservation,
    pub(crate) baseline: Option<DictionaryBaseline>,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryContext {
    pub(crate) state: Mutex<DictionaryState>,
    pub(crate) blocks: AtomicU64,
    raw: AtomicU64,
    stored: AtomicU64,
    probe: AtomicU64,
    probe_current: AtomicU64,
}

/// A build's immutable dictionary choice and its shared observation counters.
#[derive(Clone, Debug)]
pub(crate) struct CapturedDictionary {
    pub(super) context: Arc<DictionaryContext>,
    pub(crate) active: Option<Arc<SharedDictionary>>,
}

impl PartialEq for DictionaryContext {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
impl Eq for DictionaryContext {}

impl DictionaryContext {
    pub(crate) fn capture(self: &Arc<Self>) -> CapturedDictionary {
        CapturedDictionary {
            context: Arc::clone(self),
            active: self.active(),
        }
    }

    pub(crate) fn active(&self) -> Option<Arc<SharedDictionary>> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
            .clone()
    }
    pub(super) fn observe(&self, raw: usize, stored: usize, probe: usize) {
        self.raw.fetch_add(raw as u64, Ordering::Relaxed);
        self.stored.fetch_add(stored as u64, Ordering::Relaxed);
        if probe != 0 {
            self.probe.fetch_add(probe as u64, Ordering::Relaxed);
            self.probe_current
                .fetch_add(stored as u64, Ordering::Relaxed);
        }
    }
    pub(crate) fn observation(&self) -> DictionaryObservation {
        DictionaryObservation {
            raw: self.raw.load(Ordering::Relaxed),
            stored: self.stored.load(Ordering::Relaxed),
            probe: self.probe.load(Ordering::Relaxed),
            probe_current: self.probe_current.load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct SharedDictionary {
    pub(crate) id: u64,
    pub(crate) bytes: Box<[u8]>,
    pub(super) cdict: CDict<'static>,
    pub(super) waiting: Option<CDict<'static>>,
    pub(super) ddict: DDict<'static>,
    /// Held until the last run, snapshot or build using it drops.
    charge: Charge,
}

impl SharedDictionary {
    pub(crate) fn new(id: u64, bytes: Vec<u8>, ledger: Arc<Ledger>) -> Option<Arc<Self>> {
        if id == 0 || bytes.len() > MAX_DICTIONARY || zstd_safe::get_dict_id(&bytes).is_none() {
            return None;
        }
        let ddict = DDict::try_create(&bytes)?;
        let cdict = CDict::try_create(&bytes, super::codec::ZSTD_LEVEL)?;
        let charged = size_of::<Self>() + bytes.len() + ddict.sizeof() + cdict.sizeof();
        Some(Arc::new(Self {
            id,
            bytes: bytes.into_boxed_slice(),
            cdict,
            waiting: None,
            ddict,
            charge: ledger.charge(Account::Dictionaries, charged),
        }))
    }

    /// Prepare once before publication. A failed allocation leaves the
    /// ordinary tables available for both kinds of file.
    pub(crate) fn prepare_waiting(&mut self) {
        if self.waiting.is_none()
            && let Some(tables) = CDict::try_create(&self.bytes, super::codec::WAITING_LEVEL)
        {
            self.charge.resize(self.charge.bytes() + tables.sizeof());
            self.waiting = Some(tables);
        }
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

    #[cfg(any(test, feature = "diagnostics"))]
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

/// When large blocks supply only full chunks, try compressing adjacent
/// training chunks together. This gives repeated patterns across records
/// a chance to pay even if each record looks like noise on its own.
pub(crate) fn incompressible_sample(
    train: &[u8],
    sizes: &[usize],
    encoding: super::Encoding,
) -> bool {
    let window = super::codec::BLOCK_SIZE_MAX;
    if train.len() < window || sizes.iter().any(|&n| n != SAMPLE_CHUNK) {
        return false;
    }
    let mut encoder = super::codec::Compressor::new(encoding);
    encoder.begin_segment(window);
    let mut out = Vec::new();
    train.chunks(window).all(|bytes| {
        encoder.compress(bytes, &mut out);
        out.len() >= bytes.len()
    })
}

pub(crate) fn dictionary_size(
    blocks: &[Vec<u8>],
    dictionary: Option<Arc<SharedDictionary>>,
    encoding: super::Encoding,
) -> usize {
    let mut encoder = super::codec::Compressor::new(encoding);
    encoder.dictionary = dictionary.as_ref();
    let max_len = blocks.iter().map(Vec::len).max().unwrap_or(0);
    encoder.begin_segment(max_len);
    let mut out = Vec::new();
    blocks
        .iter()
        .map(|block| {
            encoder.set_hint(block.len());
            encoder.compress(block, &mut out);
            out.len()
        })
        .sum()
}
