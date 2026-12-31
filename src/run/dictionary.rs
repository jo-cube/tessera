//! Immutable trained dictionaries shared by a keyspace's runs and encoders.

use crate::ledger::{Account, Charge, Ledger};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use zstd_safe::{CDict, DDict};

pub(crate) const MIN_DICTIONARY: usize = 16 << 10;
pub(crate) const MAX_DICTIONARY: usize = 512 << 10;
/// Stored bytes per byte of the compact trial. The same multiple sets
/// the goal for packed training text.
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
    /// The sample came from a single packed stripe.
    pub(crate) settled: bool,
}

#[derive(Default, Debug)]
pub(crate) struct DictionaryState {
    pub(crate) current: Dictionaries,
    pub(crate) trained: Option<Trained>,
    /// Compare both forms until a full packed sample sets this threshold.
    pub(crate) compare_at: u64,
}

/// One snapshot per build. The first range starts at the empty key.
/// Each cut switches forms, including when ordinary blocks have no dictionary.
#[derive(Clone, Default, Debug)]
pub(crate) struct Dictionaries {
    pub(crate) first: Option<Arc<SharedDictionary>>,
    pub(crate) ranges: Option<Arc<Ranges>>,
}

#[derive(Debug)]
pub(crate) struct Ranges {
    pub(crate) other: Option<Arc<SharedDictionary>>,
    pub(crate) cuts: Vec<Vec<u8>>,
    _charge: Charge,
}

impl Dictionaries {
    pub(crate) fn single(first: Option<Arc<SharedDictionary>>) -> Self {
        Self {
            first,
            ranges: None,
        }
    }

    pub(crate) fn alternating(
        first: Option<Arc<SharedDictionary>>,
        other: Option<Arc<SharedDictionary>>,
        cuts: Vec<Vec<u8>>,
    ) -> Option<Self> {
        let words =
            |d: &Option<Arc<SharedDictionary>>| d.as_ref().is_some_and(|d| d.words.is_some());
        if words(&first) == words(&other)
            || cuts.first().is_none_or(Vec::is_empty)
            || !cuts.is_sorted_by(|a, b| a < b)
        {
            return None;
        }
        let ledger = first.as_ref().or(other.as_ref())?.charge.ledger();
        let bytes = size_of::<Ranges>()
            + cuts.capacity() * size_of::<Vec<u8>>()
            + cuts.iter().map(Vec::capacity).sum::<usize>();
        let ranges = Arc::new(Ranges {
            _charge: ledger.charge(Account::Dictionaries, bytes),
            other,
            cuts,
        });
        Some(Self {
            first,
            ranges: Some(ranges),
        })
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Arc<SharedDictionary>> {
        self.first
            .iter()
            .chain(self.ranges.iter().filter_map(|r| r.other.as_ref()))
    }

    /// Dictionary for this key and the exclusive end of its range.
    pub(crate) fn at(&self, key: &[u8]) -> (Option<&Arc<SharedDictionary>>, Option<&[u8]>) {
        let Some(ranges) = &self.ranges else {
            return (self.first.as_ref(), None);
        };
        let i = ranges.cuts.partition_point(|k| k.as_slice() <= key);
        let dict = if i.is_multiple_of(2) {
            &self.first
        } else {
            &ranges.other
        };
        (dict.as_ref(), ranges.cuts.get(i).map(Vec::as_slice))
    }

    pub(crate) fn same(&self, other: &Self) -> bool {
        let id = |d: &Option<Arc<SharedDictionary>>| d.as_ref().map(|d| d.id);
        id(&self.first) == id(&other.first)
            && match (&self.ranges, &other.ranges) {
                (None, None) => true,
                (Some(a), Some(b)) => {
                    Arc::ptr_eq(a, b) || (id(&a.other) == id(&b.other) && a.cuts == b.cuts)
                }
                _ => false,
            }
    }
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
    #[cfg(test)]
    pub(crate) fn active(&self) -> Option<Arc<SharedDictionary>> {
        self.current().first
    }

    pub(crate) fn current(&self) -> Dictionaries {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .current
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
        Self::prepare(bytes, ledger)
    }

    pub(crate) fn train_packed(
        samples: &[u8],
        sizes: &[usize],
        target: usize,
        ledger: Arc<Ledger>,
    ) -> Option<Arc<Self>> {
        Self::prepare(dictionary(samples, sizes, target)?, ledger)
    }

    fn prepare(bytes: Vec<u8>, ledger: Arc<Ledger>) -> Option<Arc<Self>> {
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

// Keep Zstandard's entropy tables. Its dictionary builder reserves at most
// 256 bytes for the header (HBUFFSIZE in ZDICT_finalizeDictionary).
const HEADER: usize = 256;
// At maximum capacity this spreads the dictionary over 512 sections,
// with many adjacent matches contributing to each window.
const SEGMENT: usize = 1 << 10;

/// Train the tables on the same sample multiple used for a minimum-size
/// dictionary. Keep whole examples and always include the first one.
fn dictionary(data: &[u8], sizes: &[usize], target: usize) -> Option<Vec<u8>> {
    let mut prefix = 0;
    let mut count = 0;
    for &n in sizes {
        if prefix >= 64 * MIN_DICTIONARY {
            break;
        }
        prefix += n;
        count += 1;
    }
    let mut bytes = Vec::with_capacity(MIN_DICTIONARY);
    zstd_safe::train_from_buffer(&mut bytes, &data[..prefix], &sizes[..count]).ok()?;
    let size = target.min(data.len());
    if size <= bytes.len() {
        return Some(bytes);
    }
    let keep = HEADER.min(bytes.len());
    bytes.resize(size, 0);
    select_segments(data, &mut bytes[keep..]);
    Some(bytes)
}

/// One window per proportional share of the sample. Even a long stretch with
/// nothing new cannot stop selection before reaching later shares.
/// Put the highest priority matches at the shortest dictionary offsets.
fn select_segments(data: &[u8], out: &mut [u8]) {
    // Eight-byte matches, with two counters per bucket. The tables use
    // six MiB of the trainer workspace after the entropy trainer exits.
    const BITS: usize = 20;
    let hash = |p: &[u8]| {
        let word = u64::from_le_bytes(p.try_into().unwrap());
        (word.wrapping_mul(0xcf1b_bcdc_b7a5_6463) >> (64 - BITS)) as usize
    };
    let mut freq = vec![0u32; 1 << BITS];
    for p in data.windows(8) {
        freq[hash(p)] += 1;
    }
    let mut seen = vec![0u16; 1 << BITS];
    let size = out.len();
    let mut start = 0;
    let mut filled = 0;
    for dest in out.rchunks_mut(SEGMENT) {
        filled += dest.len();
        let end = (filled as u64 * data.len() as u64 / size as u64) as usize;
        let region = &data[start..end];
        if dest.len() < 8 {
            dest.copy_from_slice(&region[..dest.len()]);
            break;
        }
        let mut score = 0;
        let mut best = 0;
        let mut pick = 0;
        // Each eight-byte string scores once while in the window.
        // Even the sum across all buckets fits in the sample length.
        let width = dest.len() - 7;
        for (i, p) in region.windows(8).enumerate() {
            let h = hash(p);
            if seen[h] == 0 {
                score += freq[h];
            }
            seen[h] += 1;
            if i >= width {
                let b = hash(&region[i - width..i - width + 8]);
                seen[b] -= 1;
                if seen[b] == 0 {
                    score -= freq[b];
                }
            }
            if score > best {
                best = score;
                pick = (i + 1).saturating_sub(width);
            }
        }
        // Empty the window, then retire its winner from later scores.
        for p in region[region.len() - dest.len()..].windows(8) {
            seen[hash(p)] -= 1;
        }
        dest.copy_from_slice(&region[pick..pick + dest.len()]);
        for p in dest.windows(8) {
            freq[hash(p)] = 0;
        }
        start = end;
    }
}
