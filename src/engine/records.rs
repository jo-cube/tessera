//! The record cache: what lookups that missed the memtables read from a
//! directory, tagged with that directory's generation and used only by
//! readers of the same directory. See `ARCHITECTURE.md`, "Record cache".

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

const SHARDS: usize = 16;
/// Bytes charged per entry beside its key and value: map and queue slots.
const ENTRY_OVERHEAD: usize = 128;
/// Cache bytes per remembered miss; each costs 8 bytes.
const BYTES_PER_MISS: usize = 256;

pub(super) struct RecordCache {
    hasher: RandomState,
    shards: Box<[Shard]>,
}

struct Shard {
    entries: Mutex<Entries>,
    /// `Entries::charged`, read without the lock.
    charged: AtomicUsize,
}

struct Entries {
    map: HashMap<Arc<[u8]>, Entry>,
    /// Every key in `map` once, oldest first.
    queue: VecDeque<Arc<[u8]>>,
    /// Hashes of keys that missed and were not admitted, one per slot.
    missed: Box<[u64]>,
    capacity: usize,
    /// Every entry's charge plus `missed`.
    charged: usize,
    hits: u64,
    misses: u64,
}

struct Entry {
    generation: u64,
    value: Option<Box<[u8]>>,
    marked: bool,
}

/// A conservative size-class envelope, including allocation metadata and
/// alignment. Power-of-two boundaries cover both Darwin's allocation quanta
/// and glibc's aligned chunks (or page rounding for large allocations).
fn allocation_charge(bytes: usize) -> usize {
    if bytes == 0 {
        return 0;
    }
    bytes
        .saturating_add(4 * size_of::<usize>())
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX)
}

fn charge(key: &[u8], value: Option<&[u8]>) -> usize {
    // The key's Arc allocation also owns two reference counts.
    allocation_charge(key.len().saturating_add(2 * size_of::<usize>()))
        .saturating_add(value.map_or(0, |v| allocation_charge(v.len())))
        .saturating_add(ENTRY_OVERHEAD)
}

impl RecordCache {
    /// A cache charged at most about `bytes`.
    pub(super) fn new(bytes: usize) -> Self {
        let capacity = bytes / SHARDS;
        let shards = (0..SHARDS)
            .map(|_| {
                let missed = vec![0; (capacity / BYTES_PER_MISS).max(1)].into_boxed_slice();
                let charged = size_of_val::<[u64]>(&missed);
                Shard {
                    entries: Mutex::new(Entries {
                        map: HashMap::new(),
                        queue: VecDeque::new(),
                        missed,
                        capacity,
                        charged,
                        hits: 0,
                        misses: 0,
                    }),
                    charged: AtomicUsize::new(charged),
                }
            })
            .collect();
        Self {
            hasher: RandomState::new(),
            shards,
        }
    }

    fn shard(&self, key: &[u8]) -> (u64, &Shard) {
        let hash = self.hasher.hash_one(key);
        (hash, &self.shards[hash as usize % SHARDS])
    }

    /// Looks up the stored key `buffer[start..]` as read from the directory
    /// with `generation`. On a hit, replaces the key with its value, if it
    /// has one, and returns whether it has; on a miss, leaves `buffer` alone.
    pub(super) fn get(&self, buffer: &mut Vec<u8>, start: usize, generation: u64) -> Option<bool> {
        let (_, shard) = self.shard(&buffer[start..]);
        let mut entries = shard.lock();
        let entries = &mut *entries;
        match entries.map.get_mut(&buffer[start..]) {
            Some(entry) if entry.generation == generation => {
                entries.hits += 1;
                entry.marked = true;
                buffer.truncate(start);
                buffer.extend_from_slice(entry.value.as_deref().unwrap_or_default());
                Some(entry.value.is_some())
            }
            _ => {
                entries.misses += 1;
                None
            }
        }
    }

    /// Records `value` as what stored key `key` reads in the directory with
    /// `generation`. An entry from a newer directory is kept, and a key not
    /// cached enters on its second miss.
    pub(super) fn insert(&self, key: &[u8], generation: u64, value: Option<&[u8]>) {
        let (hash, shard) = self.shard(key);
        let charge = charge(key, value);
        let mut entries = shard.lock();
        let entries = &mut *entries;
        if charge > entries.capacity / 2 {
            return;
        }
        if let Some(entry) = entries.map.get_mut(key) {
            if entry.generation >= generation {
                return;
            }
            entries.charged = entries.charged + charge - self::charge(key, entry.value.as_deref());
            entry.generation = generation;
            entry.marked = true;
            entry.value = value.map(Box::from);
        } else {
            let slot = (hash / SHARDS as u64) as usize % entries.missed.len();
            if std::mem::replace(&mut entries.missed[slot], hash) != hash {
                return;
            }
            entries.missed[slot] = 0;
            let key = Arc::<[u8]>::from(key);
            entries.queue.push_back(Arc::clone(&key));
            let value = value.map(Box::from);
            entries.map.insert(
                key,
                Entry {
                    generation,
                    value,
                    marked: false,
                },
            );
            entries.charged += charge;
        }
        entries.evict_to(entries.capacity);
        shard.charged.store(entries.charged, Ordering::Relaxed);
    }

    /// The bytes charged, read without locking.
    pub(super) fn charged(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.charged.load(Ordering::Relaxed))
            .sum()
    }

    /// Evicts about `bytes` spread over the shards, or all a shard holds;
    /// returns the bytes freed.
    pub(super) fn shed(&self, bytes: usize) -> usize {
        let share = bytes.div_ceil(SHARDS);
        self.shards
            .iter()
            .map(|shard| {
                let mut entries = shard.lock();
                let before = entries.charged;
                entries.evict_to(before.saturating_sub(share));
                shard.charged.store(entries.charged, Ordering::Relaxed);
                before - entries.charged
            })
            .sum()
    }

    /// Lookups that hit and missed so far.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn lookups(&self) -> (u64, u64) {
        self.shards.iter().fold((0, 0), |(hits, misses), shard| {
            let entries = shard.lock();
            (hits + entries.hits, misses + entries.misses)
        })
    }
}

impl Shard {
    fn lock(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Entries {
    /// Evicts unmarked entries, oldest first, until at most `bytes` are
    /// charged or none is left; unmarks each marked entry passed over.
    fn evict_to(&mut self, bytes: usize) {
        while self.charged > bytes {
            let Some(key) = self.queue.pop_front() else {
                return;
            };
            let entry = self.map.get_mut(&key).expect("queued keys are cached");
            if std::mem::take(&mut entry.marked) {
                self.queue.push_back(key);
                continue;
            }
            let entry = self.map.remove(&key).expect("queued keys are cached");
            self.charged -= charge(&key, entry.value.as_deref());
        }
    }
}

#[cfg(test)]
mod tests;
