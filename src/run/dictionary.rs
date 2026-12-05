//! Immutable trained dictionaries shared by a keyspace's runs and encoders.

use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use zstd_safe::{CDict, DDict};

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

/// Counts dictionaries including ones held only by snapshots or build jobs.
#[derive(Default, Debug)]
pub(crate) struct DictionaryMemory(pub(crate) AtomicUsize);

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DictionaryObservation {
    pub(crate) raw: u64,
    pub(crate) stored: u64,
    pub(crate) probe: u64,
    pub(crate) probe_current: u64,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryState {
    pub(crate) active: Option<Arc<SharedDictionary>>,
    pub(crate) target: usize,
    pub(crate) training: bool,
    pub(crate) attempted: bool,
    pub(crate) last_attempt: u64,
    pub(crate) last_stored: usize,
    pub(crate) previous: DictionaryObservation,
    pub(crate) base_ratio: f64,
    pub(crate) base_gain: f64,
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
    pub(super) active: Option<Arc<SharedDictionary>>,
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
    pub(super) ddict: DDict<'static>,
    memory: Arc<DictionaryMemory>,
    charged: usize,
}

impl SharedDictionary {
    pub(crate) fn new(id: u64, bytes: Vec<u8>, memory: Arc<DictionaryMemory>) -> Option<Arc<Self>> {
        if id == 0 || bytes.len() > MAX_DICTIONARY || zstd_safe::get_dict_id(&bytes).is_none() {
            return None;
        }
        let ddict = DDict::try_create(&bytes)?;
        let cdict = CDict::try_create(&bytes, super::codec::ZSTD_LEVEL)?;
        let charged = size_of::<Self>() + bytes.len() + ddict.sizeof() + cdict.sizeof();
        memory.0.fetch_add(charged, Ordering::Relaxed);
        Some(Arc::new(Self {
            id,
            bytes: bytes.into_boxed_slice(),
            cdict,
            ddict,
            memory,
            charged,
        }))
    }

    pub(crate) fn train(
        samples: &[u8],
        sizes: &[usize],
        target: usize,
        memory: Arc<DictionaryMemory>,
    ) -> Option<Arc<Self>> {
        let mut bytes = Vec::with_capacity(target.clamp(MIN_DICTIONARY, MAX_DICTIONARY));
        zstd_safe::train_from_buffer(&mut bytes, samples, sizes).ok()?;
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let id = RandomState::new()
            .hash_one(NEXT.fetch_add(1, Ordering::Relaxed))
            .max(1);
        Self::new(id, bytes, memory)
    }

    #[cfg(any(test, feature = "diagnostics"))]
    pub(crate) fn memory(&self) -> usize {
        self.charged
    }
}

impl Drop for SharedDictionary {
    fn drop(&mut self) {
        self.memory.0.fetch_sub(self.charged, Ordering::Relaxed);
    }
}

impl fmt::Debug for SharedDictionary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDictionary")
            .field("id", &self.id)
            .field("bytes", &self.bytes.len())
            .field("charged", &self.charged)
            .finish()
    }
}

pub(crate) fn dictionary_size(
    blocks: &[Vec<u8>],
    dictionary: Option<Arc<SharedDictionary>>,
    encoding: super::Encoding,
) -> usize {
    let mut encoder = super::codec::Compressor::new(encoding);
    encoder.dictionary = dictionary;
    let max_len = blocks.iter().map(Vec::len).max().unwrap_or(0);
    encoder.begin_segment(&[], max_len);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literal_mode_evaluation_loads_dictionary_once_for_all_blocks() {
        let mut samples = Vec::new();
        let mut sizes = Vec::new();
        for i in 0..300u32 {
            let s = format!(
                "{{\"kind\":\"event\",\"id\":{i},\"payload\":\"repeated-vocabulary-segment-{}\"}}",
                i % 16
            );
            samples.extend_from_slice(s.as_bytes());
            sizes.push(s.len());
        }
        let dict = SharedDictionary::train(
            &samples,
            &sizes,
            MIN_DICTIONARY,
            Arc::new(DictionaryMemory::default()),
        )
        .expect("trained dictionary");
        let blocks: Vec<Vec<u8>> = (0..16)
            .map(|i| format!("{{\"kind\":\"event\",\"id\":{i},\"payload\":\"repeated-vocabulary-segment-0\"}}").into_bytes())
            .collect();
        let fast = super::super::Encoding {
            codec: super::super::Codec::Zstd,
            raw_literals: true,
        };
        super::super::codec::DICT_LOADS.with(|n| n.set(0));
        let sized = dictionary_size(&blocks, Some(dict), fast);
        let loads = super::super::codec::DICT_LOADS.with(std::cell::Cell::get);
        assert!(sized > 0);
        assert_eq!(loads, 1, "dictionary must be prepared once per evaluation");
    }
}
