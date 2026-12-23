//! The block cache: decoded blocks shared by every reader of an engine, so
//! that a block one thread decompressed serves point lookups on the others.
//! See `ARCHITECTURE.md`, "Block cache".
//!
//! An entry is keyed by its run backing's never-reused identity and block
//! index, so it is a pure function of its key and never goes stale; entries
//! leave after their backing is finally dropped. A block enters
//! on its second request, and eviction is CLOCK: a hit marks an entry, and
//! the hand evicts the first unmarked entry it meets, unmarking those it
//! passes. Decompression and copying happen outside the shard locks.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use crate::engine::shared_writes::{self, Scope};
use crate::ledger::{Account, Charge, Ledger};

/// Shared bytes carry their cache membership independently of reader counts.
#[derive(Debug)]
pub(crate) struct CachedBlock {
    bytes: Box<[u8]>,
    resident: AtomicBool,
}

impl CachedBlock {
    pub(super) fn new(bytes: &[u8], resident: bool) -> Self {
        Self {
            bytes: bytes.into(),
            resident: AtomicBool::new(resident),
        }
    }

    pub(super) fn is_resident(&self) -> bool {
        self.resident.load(Ordering::Relaxed)
    }
}

impl std::ops::Deref for CachedBlock {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

/// A block's identity: its backing's cache identity and its index.
type Key = (u64, usize);

/// Bytes charged per entry beside its block: the slot, the map entry and the
/// `Arc` header.
const ENTRY_OVERHEAD: usize = 128;
/// Allocations are charged in whole quanta of this many bytes.
const ALLOCATION_QUANTUM: usize = 512;
/// Cache bytes per doorkeeper word; each word costs 8 bytes.
const BYTES_PER_DOORKEEPER_WORD: usize = 4096;
/// The fewest doorkeeper words a shard allocates.
const MIN_DOORKEEPER_WORDS: usize = 64;
/// Bound the first miss even when the configured capacity dwarfs resident data.
/// Preserve capacity-based sizing through 256 MiB per shard.
const MAX_DOORKEEPER_WORDS: usize = 1 << 16;
/// Shard count bounds before small caches merge shards.
const MIN_SHARDS: usize = 16;
const MAX_SHARDS: usize = 256;
/// A shard holds at least this many of the largest multi-record blocks.
const BLOCKS_PER_SHARD: usize = 16;
/// The largest entry is this fraction of a shard.
const ENTRY_SHARE: usize = 8;
/// The ledger charge moves in steps of this fraction of a shard (at most
/// 1 MiB), so it is written about once per step admitted or evicted.
const CHARGE_STEPS: usize = 16;
const MAX_CHARGE_STEP: usize = 1 << 20;

/// Lazily attached to a backing, so an uncached run allocates nothing.
#[derive(Debug, Default)]
pub(super) struct Residency(OnceLock<Box<Registration>>);

#[derive(Debug)]
struct Registration {
    cache_id: u64,
    bits: Arc<ResidencyBits>,
    retired: Weak<RetiredQueue>,
}

#[derive(Debug)]
struct ResidencyBits(Box<[AtomicU64]>);

#[derive(Debug, Default)]
struct RetiredQueue(Mutex<Vec<(u64, Arc<ResidencyBits>)>>);

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(queue) = self.retired.upgrade() {
            // The consumer only swaps this queue; it never removes blocks
            // while holding the producer's lock.
            queue
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((self.cache_id, Arc::clone(&self.bits)));
        }
    }
}

impl Residency {
    fn register(&self, cache: &BlockCache, cache_id: u64, blocks: usize) -> &Arc<ResidencyBits> {
        &self
            .0
            .get_or_init(|| {
                Box::new(Registration {
                    cache_id,
                    bits: Arc::new(ResidencyBits(
                        (0..blocks.div_ceil(64))
                            .map(|_| AtomicU64::new(0))
                            .collect(),
                    )),
                    retired: Arc::downgrade(&cache.retired),
                })
            })
            .bits
    }
}

impl ResidencyBits {
    fn set(&self, block: usize) {
        self.0[block / 64].fetch_or(1 << (block % 64), Ordering::Relaxed);
    }

    fn clear(&self, block: usize) {
        self.0[block / 64].fetch_and(!(1 << (block % 64)), Ordering::Relaxed);
    }
}

pub(crate) struct BlockCache {
    shards: Box<[Padded]>,
    retired: Arc<RetiredQueue>,
    #[cfg(test)]
    drain_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// `hash >> shift` picks the shard.
    shift: u32,
    /// The largest block admitted, in decoded bytes.
    max_entry: usize,
    ledger: Arc<Ledger>,
}

/// One shard per cache line pair, so that shard locks do not share lines.
#[repr(align(128))]
struct Padded(Mutex<Shard>);

struct Shard {
    map: HashMap<Key, u32, BuildHasherDefault<KeyHasher>>,
    /// The CLOCK ring: every entry once, in no particular order.
    entries: Vec<Entry>,
    hand: usize,
    /// Hashes of blocks requested once and not admitted, one per word.
    /// Allocated on the shard's first miss.
    doorkeeper: Box<[u64]>,
    doorkeeper_words: usize,
    capacity: usize,
    /// Every entry's charge plus the doorkeeper's.
    charged: usize,
    /// `charged` rounded up to a whole `step`, in the ledger.
    charge: Charge,
    step: usize,
    hits: u64,
    misses: u64,
}

struct Entry {
    key: Key,
    block: Arc<CachedBlock>,
    used: bool,
    residency: Option<Weak<ResidencyBits>>,
}

/// What a lookup found.
pub(crate) enum Probe {
    /// The block, shared without copying.
    Hit(Arc<CachedBlock>),
    /// Not cached, and requested before: offer it once decoded.
    Admit,
    /// Not cached, and not admitted.
    Miss,
}

/// Hit, miss and charge figures summed over the shards.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BlockCacheStats {
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    /// Bytes charged to the ledger.
    pub(crate) bytes: usize,
}

/// A multiplicative mix of a block's identity; identities are not chosen by
/// callers, so no keyed hash is needed.
#[derive(Default)]
struct KeyHasher(u64);

impl Hasher for KeyHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.write_u64(u64::from(byte));
        }
    }

    fn write_u64(&mut self, word: u64) {
        self.0 = (self.0.rotate_left(26) ^ word).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }

    fn write_usize(&mut self, word: usize) {
        self.write_u64(word as u64);
    }

    fn finish(&self) -> u64 {
        let product = u128::from(self.0) * 0xa076_1d64_78bd_642f;
        (product as u64) ^ ((product >> 64) as u64)
    }
}

fn hash(key: Key) -> u64 {
    let mut hasher = KeyHasher::default();
    key.hash(&mut hasher);
    // Zero marks an empty doorkeeper word.
    hasher.finish() | 1
}

/// The bytes an entry holding `len` decoded bytes is charged.
fn entry_charge(len: usize) -> usize {
    (len + 2 * size_of::<usize>()).next_multiple_of(ALLOCATION_QUANTUM) + ENTRY_OVERHEAD
}

impl BlockCache {
    /// A cache charged at most about `bytes`, to `ledger`, for blocks whose
    /// multi-record raw length is at most `max_block`.
    pub(crate) fn new(bytes: usize, max_block: usize, ledger: &Arc<Ledger>) -> Self {
        let parallelism = std::thread::available_parallelism().map_or(1, usize::from);
        let mut shards = parallelism
            .saturating_mul(4)
            .next_power_of_two()
            .clamp(MIN_SHARDS, MAX_SHARDS);
        while shards > 1 && bytes / shards < BLOCKS_PER_SHARD * max_block {
            shards /= 2;
        }
        Self::with_shards(bytes, shards, ledger)
    }

    /// A cache of `bytes` split over `shards`, a power of two.
    fn with_shards(bytes: usize, shards: usize, ledger: &Arc<Ledger>) -> Self {
        debug_assert!(shards.is_power_of_two());
        let capacity = bytes / shards;
        let step = (capacity / CHARGE_STEPS).clamp(1, MAX_CHARGE_STEP);
        let doorkeeper_words = (capacity / BYTES_PER_DOORKEEPER_WORD)
            .next_power_of_two()
            .clamp(MIN_DOORKEEPER_WORDS, MAX_DOORKEEPER_WORDS);
        let shards = (0..shards)
            .map(|_| {
                Padded(Mutex::new(Shard {
                    map: HashMap::default(),
                    entries: Vec::new(),
                    hand: 0,
                    doorkeeper: Box::default(),
                    doorkeeper_words,
                    capacity,
                    charged: 0,
                    charge: ledger.charge(Account::Cache, 0),
                    step,
                    hits: 0,
                    misses: 0,
                }))
            })
            .collect::<Box<[_]>>();
        Self {
            shift: 64 - shards.len().trailing_zeros(),
            shards,
            max_entry: capacity / ENTRY_SHARE,
            ledger: Arc::clone(ledger),
            retired: Arc::default(),
            #[cfg(test)]
            drain_hook: Mutex::default(),
        }
    }

    /// Whether a block of `len` decoded bytes may be cached.
    pub(crate) fn admits(&self, len: usize) -> bool {
        entry_charge(len) <= self.max_entry
    }

    fn shard(&self, hash: u64) -> &Mutex<Shard> {
        // A shift of 64 (one shard) would overflow.
        &self.shards[hash.checked_shr(self.shift).unwrap_or(0) as usize].0
    }

    /// Looks block `block` of backing `cache_id` up. A miss remembers the
    /// request, and asks for the block on its second.
    pub(crate) fn get(&self, cache_id: u64, block: usize) -> Probe {
        let key = (cache_id, block);
        let hash = hash(key);
        let mut shard = lock(self.shard(hash));
        let shard = &mut *shard;
        if let Some(&index) = shard.map.get(&key) {
            shard.hits += 1;
            let entry = &mut shard.entries[index as usize];
            // A hot block's mark is not rewritten.
            if !entry.used {
                entry.used = true;
            }
            // The block's reference count is shared by its readers.
            shared_writes::note(Scope::Striped, 1);
            return Probe::Hit(Arc::clone(&entry.block));
        }
        shard.misses += 1;
        if shard.doorkeeper.is_empty() {
            // A miss after shedding must have room for the whole ledger step.
            let bytes = shard.doorkeeper_words * size_of::<u64>();
            let target = (shard.charged + bytes).next_multiple_of(shard.step);
            if !self.ledger.has_cache_room(target - shard.charge.bytes()) {
                return Probe::Miss;
            }
            shard.doorkeeper = vec![0; shard.doorkeeper_words].into_boxed_slice();
            shard.charged += bytes;
            shard.charge_in_ledger();
        }
        // Bit zero is always set to distinguish a hash from an empty word.
        let word = ((hash >> 1) as usize) & (shard.doorkeeper.len() - 1);
        if std::mem::replace(&mut shard.doorkeeper[word], hash) == hash {
            shard.doorkeeper[word] = 0;
            Probe::Admit
        } else {
            Probe::Miss
        }
    }

    pub(super) fn admit_run(
        &self,
        cache_id: u64,
        block: usize,
        bytes: &[u8],
        residency: &Residency,
        blocks: usize,
    ) {
        self.insert(
            cache_id,
            block,
            bytes,
            Some(residency.register(self, cache_id, blocks)),
        );
    }

    fn insert(
        &self,
        cache_id: u64,
        block: usize,
        bytes: &[u8],
        residency: Option<&Arc<ResidencyBits>>,
    ) {
        self.drain_retired();
        let key = (cache_id, block);
        let charge = entry_charge(bytes.len());
        if charge > self.max_entry || !self.ledger.has_cache_room(charge) {
            return;
        }
        // Copied before locking; evicted blocks are freed after unlocking.
        let block = Arc::new(CachedBlock::new(bytes, true));
        let mut evicted = Vec::new();
        let mut shard = lock(self.shard(hash(key)));
        if shard.map.contains_key(&key) {
            return;
        }
        let target = shard.capacity.saturating_sub(charge);
        shard.evict_to(target, &mut evicted);
        // The ledger is charged in whole steps, so the block may start one.
        let growth = (shard.charged + charge)
            .next_multiple_of(shard.step)
            .saturating_sub(shard.charge.bytes());
        if growth > charge && !self.ledger.has_cache_room(growth) {
            shard.charge_in_ledger();
            return;
        }
        let index =
            u32::try_from(shard.entries.len()).expect("a shard holds fewer than 2^32 blocks");
        shard.entries.push(Entry {
            key,
            block,
            used: false,
            residency: residency.map(Arc::downgrade),
        });
        if let Some(residency) = residency {
            residency.set(key.1);
        }
        shard.map.insert(key, index);
        shard.charged += charge;
        shard.charge_in_ledger();
        drop(shard);
        drop(evicted);
    }

    /// Evicts about `bytes`, spread over the shards, or all a shard holds;
    /// returns the bytes the ledger was charged less.
    pub(crate) fn shed(&self, bytes: usize) -> usize {
        let retired = self.drain_retired().0;
        let share = bytes.saturating_sub(retired).div_ceil(self.shards.len());
        retired
            + self
                .shards
                .iter()
                .map(|shard| {
                    let mut evicted = Vec::new();
                    let mut shard = lock(&shard.0);
                    let before = shard.charge.bytes();
                    let target = shard.charged.saturating_sub(share);
                    shard.evict_to(target, &mut evicted);
                    if shard.entries.is_empty() {
                        shard.charged -= size_of_val::<[u64]>(&shard.doorkeeper);
                        shard.doorkeeper = Box::default();
                        shard.map = HashMap::default();
                        shard.entries = Vec::new();
                    }
                    shard.charge_in_ledger();
                    let freed = before - shard.charge.bytes();
                    drop(shard);
                    drop(evicted);
                    freed
                })
                .sum::<usize>()
    }

    /// Removal visits only the retired run's words and resident blocks.
    /// Return released ledger bytes and work units (words + set bits).
    pub(crate) fn drain_retired(&self) -> (usize, usize) {
        let retired = std::mem::take(
            &mut *self
                .retired
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        #[cfg(test)]
        if !retired.is_empty() {
            let hook = self.drain_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let (mut freed, mut work) = (0, 0);
        for (id, bits) in retired {
            for (word, bits) in bits.0.iter().enumerate() {
                work += 1;
                let mut bits = bits.load(Ordering::Relaxed);
                while bits != 0 {
                    work += 1;
                    let block = word * 64 + bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    let key = (id, block);
                    let mut shard = lock(self.shard(hash(key)));
                    let before = shard.charge.bytes();
                    let entry = shard
                        .map
                        .get(&key)
                        .copied()
                        .map(|index| shard.remove(index as usize));
                    shard.charge_in_ledger();
                    freed += before - shard.charge.bytes();
                    drop(shard);
                    drop(entry);
                }
            }
        }
        (freed, work)
    }

    /// Hits, misses and charged bytes, read under each shard's lock.
    pub(crate) fn stats(&self) -> BlockCacheStats {
        self.shards
            .iter()
            .fold(BlockCacheStats::default(), |sum, shard| {
                let shard = lock(&shard.0);
                BlockCacheStats {
                    hits: sum.hits + shard.hits,
                    misses: sum.misses + shard.misses,
                    bytes: sum.bytes + shard.charge.bytes(),
                }
            })
    }
}

fn lock(shard: &Mutex<Shard>) -> MutexGuard<'_, Shard> {
    shared_writes::note(Scope::Striped, 1);
    shard.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Drop for Shard {
    fn drop(&mut self) {
        for entry in &self.entries {
            entry.block.resident.store(false, Ordering::Relaxed);
        }
    }
}

impl Shard {
    /// Brings the ledger's charge to `charged` rounded up to a whole step.
    fn charge_in_ledger(&mut self) {
        let target = self.charged.next_multiple_of(self.step);
        if self.charge.bytes() != target {
            shared_writes::note(Scope::Global, 1);
            self.charge.resize(target);
        }
    }

    fn remove(&mut self, index: usize) -> Entry {
        let entry = self.entries.swap_remove(index);
        self.map.remove(&entry.key);
        if let Some(moved) = self.entries.get(index) {
            *self.map.get_mut(&moved.key).expect("entries are mapped") = index as u32;
        }
        if let Some(bits) = entry.residency.as_ref().and_then(Weak::upgrade) {
            bits.clear(entry.key.1);
        }
        entry.block.resident.store(false, Ordering::Relaxed);
        self.charged -= entry_charge(entry.block.len());
        entry
    }

    /// Evicts unmarked entries at the hand until at most `bytes` are
    /// charged or none is left, unmarking each marked entry passed over.
    fn evict_to(&mut self, bytes: usize, evicted: &mut Vec<Arc<CachedBlock>>) {
        while self.charged > bytes && !self.entries.is_empty() {
            if self.hand >= self.entries.len() {
                self.hand = 0;
            }
            let entry = &mut self.entries[self.hand];
            if std::mem::take(&mut entry.used) {
                self.hand += 1;
                continue;
            }
            let entry = self.remove(self.hand);
            evicted.push(entry.block);
        }
        if self.map.capacity() > self.map.len().saturating_mul(4).max(64) {
            self.map.shrink_to_fit();
            self.entries.shrink_to_fit();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl BlockCache {
        /// Admits `bytes`, the decoded block `block` of backing `cache_id`, after
        /// a [`Probe::Admit`], evicting as needed.
        pub(crate) fn admit(&self, cache_id: u64, block: usize, bytes: &[u8]) {
            self.insert(cache_id, block, bytes, None);
        }

        pub(crate) fn retirement_queue_available(&self) -> bool {
            self.retired.0.try_lock().is_ok()
        }

        pub(crate) fn retirement_queued(&self, cache_id: u64) -> bool {
            self.retired
                .0
                .lock()
                .unwrap()
                .iter()
                .any(|(id, _)| *id == cache_id)
        }

        pub(crate) fn on_drain(&self, hook: impl FnOnce() + Send + 'static) {
            *self.drain_hook.lock().unwrap() = Some(Box::new(hook));
        }

        /// Decoded bytes held, without overheads.
        pub(crate) fn held_blocks(&self) -> usize {
            self.held_blocks_for(|_| true)
        }

        pub(crate) fn held_blocks_for(&self, include: impl Fn(u64) -> bool) -> usize {
            self.shards
                .iter()
                .map(|shard| {
                    let shard = lock(&shard.0);
                    shard
                        .entries
                        .iter()
                        .filter(|e| include(e.key.0))
                        .map(|e| e.block.len())
                        .sum::<usize>()
                })
                .sum()
        }

        pub(crate) fn shard_count(&self) -> usize {
            self.shards.len()
        }
    }

    fn cache(bytes: usize, shards: usize) -> (Arc<Ledger>, BlockCache) {
        let ledger = Ledger::new();
        let cache = BlockCache::with_shards(bytes, shards, &ledger);
        (ledger, cache)
    }

    #[test]
    fn first_misses_can_fill_every_doorkeeper_word() {
        let (_, cache) = cache(64 << 10, 1);
        for block in 0..4096 {
            assert!(matches!(cache.get(1, block), Probe::Miss));
        }
        let shard = lock(&cache.shards[0].0);
        assert_eq!(shard.doorkeeper.len(), MIN_DOORKEEPER_WORDS);
        assert!(shard.doorkeeper.iter().all(|&hash| hash != 0));
    }

    #[test]
    fn largest_cache_has_a_bounded_doorkeeper() {
        let (_ledger, mut cache) = cache(usize::MAX / 2, MIN_SHARDS);
        let words = cache.shards[0].0.get_mut().unwrap().doorkeeper_words;
        assert!(words <= 1 << 16, "requested {words} words per shard");
        assert!(matches!(cache.get(1, 0), Probe::Miss));
        assert!(matches!(cache.get(1, 0), Probe::Admit));
    }

    #[test]
    fn retirement_removes_only_the_backings_resident_blocks() {
        for other_blocks in [0, 200] {
            let (_ledger, mut cache) = cache(1 << 20, 1);
            // Unit steps make the exact entry charge observable.
            cache.shards[0].0.get_mut().unwrap().step = 1;
            let residency = Residency::default();
            let block = [7; 1000];
            for b in [0, 63, 64, 129] {
                cache.admit_run(1, b, &block, &residency, 130);
            }
            // Eviction clears one bit before backing retirement.
            {
                let mut shard = lock(&cache.shards[0].0);
                let index = shard.map[&(1, 63)];
                shard.remove(index as usize);
                shard.charge_in_ledger();
            }
            for b in 0..other_blocks {
                cache.admit(2, b, &block);
            }
            let before = cache.stats().bytes;
            drop(residency);
            assert_eq!(cache.stats().bytes, before, "drop does no removal");
            assert_eq!(
                cache.drain_retired(),
                (3 * entry_charge(block.len()), 3 + 3)
            );
            assert_eq!(cache.held_blocks(), other_blocks * block.len());
            assert_eq!(cache.stats().bytes, before - 3 * entry_charge(block.len()));
            assert_eq!(cache.drain_retired(), (0, 0));
        }
    }

    #[test]
    fn small_caches_merge_shards_so_every_block_fits() {
        let ledger = Ledger::new();
        for (bytes, max_block) in [
            (1 << 20, 64 << 10),
            (64 << 20, 64 << 10),
            (4 << 30, 256 << 10),
        ] {
            let cache = BlockCache::new(bytes, max_block, &ledger);
            assert!(cache.admits(max_block), "{bytes} {max_block}");
            assert!(cache.shard_count() <= MAX_SHARDS);
        }
        assert_eq!(
            BlockCache::new(64 << 10, 64 << 10, &ledger).shard_count(),
            1
        );
    }

    #[test]
    fn a_block_enters_on_its_second_request_and_is_shared() {
        let (_ledger, cache) = cache(1 << 20, 4);
        assert!(matches!(cache.get(1, 0), Probe::Miss));
        assert!(matches!(cache.get(1, 0), Probe::Admit));
        cache.admit(1, 0, &[7; 1000]);
        let Probe::Hit(first) = cache.get(1, 0) else {
            panic!("an admitted block hits");
        };
        let Probe::Hit(second) = cache.get(1, 0) else {
            panic!("an admitted block hits");
        };
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(&first[..], &[7; 1000]);
        assert!(matches!(cache.get(2, 0), Probe::Miss));
        let stats = cache.stats();
        assert_eq!((stats.hits, stats.misses), (2, 3));
    }

    #[test]
    fn the_charge_follows_the_blocks_held_and_eviction_keeps_it_under_capacity() {
        let bytes = 1 << 20;
        let (ledger, cache) = cache(bytes, 16);
        let block = vec![1; 4000];
        for id in 0..1000 {
            cache.get(id, 0);
            cache.get(id, 0);
            cache.admit(id, 0, &block);
            let held = cache.held_blocks();
            let charged = ledger.held(Account::Cache);
            assert_eq!(charged, cache.stats().bytes);
            assert!(charged >= held, "{charged} < {held}");
            // Overheads, the doorkeeper and the rounding step stay small.
            assert!(
                charged <= held + held / 4 + bytes / 8,
                "{charged} vs {held}"
            );
            assert!(charged <= bytes + bytes / CHARGE_STEPS);
        }
        assert!(cache.held_blocks() >= bytes / 2);
        let held = ledger.held(Account::Cache);
        assert_eq!(cache.shed(usize::MAX), held);
        assert_eq!(ledger.held(Account::Cache), 0);
        assert_eq!(cache.held_blocks(), 0);
    }

    #[test]
    fn marked_blocks_survive_a_pass_of_the_hand() {
        let (_ledger, cache) = cache(64 << 10, 1);
        let block = vec![1; 3000];
        for id in 0..4 {
            cache.get(id, 0);
            cache.get(id, 0);
            cache.admit(id, 0, &block);
        }
        // Keep block 0 hot while many others pass through.
        for id in 4..200 {
            assert!(matches!(cache.get(0, 0), Probe::Hit(_)));
            cache.get(id, 0);
            cache.get(id, 0);
            cache.admit(id, 0, &block);
        }
        assert!(matches!(cache.get(0, 0), Probe::Hit(_)));
        assert!(matches!(cache.get(1, 0), Probe::Miss));
    }

    #[test]
    fn a_block_starts_a_charge_step_only_below_the_writer_ceiling() {
        let (ledger, cache) = cache(64 << 10, 1);
        let ceiling = 1 << 20;
        ledger.configure_limits(0, 0, Some(ceiling), 0, 0);
        let block = vec![1; 1000];
        let charge = entry_charge(block.len());
        let step = (64 << 10) / CHARGE_STEPS;
        // Fill the first step until the next block would start a second.
        let mut id = 0;
        loop {
            assert!(matches!(cache.get(id, 0), Probe::Miss));
            if lock(&cache.shards[0].0).charged + charge > step {
                break;
            }
            assert!(matches!(cache.get(id, 0), Probe::Admit));
            cache.admit(id, 0, &block);
            id += 1;
        }
        assert_eq!(ledger.held(Account::Cache), step);
        // Room for the block, but not for the step it starts.
        let _pin = ledger.charge(Account::Runs, ceiling - ledger.used() - charge);
        assert!(matches!(cache.get(id, 0), Probe::Admit));
        cache.admit(id, 0, &block);
        assert!(ledger.used() <= ceiling, "{} over", ledger.used() - ceiling);
        assert!(matches!(cache.get(id, 0), Probe::Miss));
    }

    #[test]
    fn oversized_blocks_are_never_admitted() {
        let (ledger, cache) = cache(64 << 10, 1);
        assert!(!cache.admits(64 << 10));
        cache.admit(1, 0, &vec![0; 64 << 10]);
        assert!(matches!(cache.get(1, 0), Probe::Miss));
        assert_eq!(cache.held_blocks(), 0);
        // Only the doorkeeper, in one step.
        assert_eq!(ledger.held(Account::Cache), (64 << 10) / CHARGE_STEPS);
    }
}
