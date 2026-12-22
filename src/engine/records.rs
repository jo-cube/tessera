//! The record cache: what lookups that missed the memtables read from a
//! directory, tagged with that directory's generation and used only by
//! readers of the same directory. See `ARCHITECTURE.md`, "Record cache".

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::ledger::{Account, Charge, Ledger};

const SHARDS: usize = 16;
/// Bytes charged per entry beside its key and value: map and queue slots.
const ENTRY_OVERHEAD: usize = 128;
/// Cache bytes per remembered miss; each costs 8 bytes.
const BYTES_PER_MISS: usize = 256;
/// Initial miss-table words allocated on a shard's first miss.
const INITIAL_MISSED_WORDS: usize = 64;
/// Upper bound on miss-table words per shard (8 MiB per shard, 128 MiB total).
const MAX_MISSED_WORDS: usize = 1 << 20;

pub(super) struct RecordCache {
    hasher: RandomState,
    shards: Box<[Shard]>,
    ledger: Arc<Ledger>,
}

struct Shard {
    entries: Mutex<Entries>,
}

struct Entries {
    map: HashMap<Arc<[u8]>, Entry>,
    /// Every key in `map` once, oldest first.
    queue: VecDeque<Arc<[u8]>>,
    /// Hashes of keys that missed and were not admitted, one per slot.
    /// Starts empty and grows on demand up to `missed_cap`.
    missed: Box<[u64]>,
    missed_cap: usize,
    missed_inserts: usize,
    capacity: usize,
    /// Every entry's charge plus `missed`.
    charged: usize,
    /// `charged` in the ledger, brought up to date before the lock is released.
    charge: Charge,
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
    /// A cache charged at most about `bytes`, to `ledger`.
    pub(super) fn new(bytes: usize, ledger: &Arc<Ledger>) -> Self {
        let capacity = bytes / SHARDS;
        let missed_cap = (capacity / BYTES_PER_MISS).clamp(1, MAX_MISSED_WORDS);
        let shards = (0..SHARDS)
            .map(|_| Shard {
                entries: Mutex::new(Entries {
                    map: HashMap::new(),
                    queue: VecDeque::new(),
                    missed: Box::default(),
                    missed_cap,
                    missed_inserts: 0,
                    capacity,
                    charged: 0,
                    charge: ledger.charge(Account::Cache, 0),
                    hits: 0,
                    misses: 0,
                }),
            })
            .collect();
        Self {
            hasher: RandomState::new(),
            shards,
            ledger: Arc::clone(ledger),
        }
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn hash(&self, key: &[u8]) -> u64 {
        self.hasher.hash_one(key)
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
                if crate::COUNT_WORK {
                    entries.hits += 1;
                }
                entry.marked = true;
                buffer.truncate(start);
                buffer.extend_from_slice(entry.value.as_deref().unwrap_or_default());
                Some(entry.value.is_some())
            }
            _ => {
                if crate::COUNT_WORK {
                    entries.misses += 1;
                }
                None
            }
        }
    }

    /// Records `value` as what stored key `key` reads in the directory with
    /// `generation`. An entry from a newer directory is kept, and a key not
    /// cached enters on its second miss. Nothing changes unless the ledger
    /// has room below the writer ceiling for the entry and any miss-table
    /// growth; a stale entry left then only misses.
    pub(super) fn insert(&self, key: &[u8], generation: u64, value: Option<&[u8]>) {
        let charge = charge(key, value);
        if !self.ledger.has_cache_room(charge) {
            return;
        }
        let (hash, shard) = self.shard(key);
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
            let room = |growth| self.ledger.has_cache_room(charge + growth);
            let Some(grew) = entries.ensure_missed(room) else {
                return;
            };
            let slot = (hash / SHARDS as u64) as usize % entries.missed.len();
            if std::mem::replace(&mut entries.missed[slot], hash) != hash {
                entries.missed_inserts += 1;
                if grew {
                    entries.evict_to(entries.capacity);
                    entries.charged_in_ledger();
                }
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
        entries.charged_in_ledger();
    }

    /// The bytes charged, read under each shard's lock.
    pub(super) fn charged(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().charge.bytes())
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
                let target = before.saturating_sub(share);
                entries.evict_to(target);
                entries.shrink_tables();
                if entries.map.is_empty() && entries.charged > target {
                    entries.charged -= size_of_val::<[u64]>(&entries.missed);
                    entries.missed = Box::default();
                    entries.missed_inserts = 0;
                }
                entries.charged_in_ledger();
                before - entries.charged
            })
            .sum()
    }

    /// Forgets every entry whose stored key starts with `prefix`: the
    /// records of a dropped keyspace, which no reader can ask for again.
    pub(super) fn forget_prefix(&self, prefix: &[u8]) {
        for shard in &self.shards {
            let mut entries = shard.lock();
            let entries = &mut *entries;
            let mut freed = 0;
            entries.map.retain(|key, entry| {
                let keep = !key.starts_with(prefix);
                if !keep {
                    freed += charge(key, entry.value.as_deref());
                }
                keep
            });
            if freed == 0 {
                continue;
            }
            entries.queue.retain(|key| !key.starts_with(prefix));
            entries.charged -= freed;
            entries.evict_to(entries.capacity);
            entries.charged_in_ledger();
        }
    }

    /// Records held, read under each shard's lock.
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().map.len()).sum()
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
        super::shared_writes::note(super::Scope::Striped, 1);
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Entries {
    /// Brings the ledger's charge up to `charged`.
    fn charged_in_ledger(&mut self) {
        if self.charge.bytes() != self.charged {
            super::shared_writes::note(super::Scope::Global, 1);
            self.charge.resize(self.charged);
        }
    }

    /// Allocates or grows `missed` on demand if `room` holds for the bytes
    /// that adds, returning whether its byte charge increased, or `None` if
    /// `room` refused them.
    fn ensure_missed(&mut self, room: impl FnOnce(usize) -> bool) -> Option<bool> {
        let target = if self.missed.is_empty() {
            INITIAL_MISSED_WORDS.min(self.missed_cap)
        } else if self.missed.len() < self.missed_cap && self.missed_inserts >= self.missed.len() {
            self.missed.len().saturating_mul(2).min(self.missed_cap)
        } else {
            return Some(false);
        };
        let old_bytes = size_of_val::<[u64]>(&self.missed);
        if !room(target * size_of::<u64>() - old_bytes) {
            return None;
        }
        let mut next = vec![0u64; target].into_boxed_slice();
        for &hash in &self.missed {
            if hash != 0 {
                next[(hash / SHARDS as u64) as usize % target] = hash;
            }
        }
        self.missed = next;
        self.missed_inserts = 0;
        let new_bytes = size_of_val::<[u64]>(&self.missed);
        self.charged = self.charged - old_bytes + new_bytes;
        Some(true)
    }

    /// Evicts unmarked entries, oldest first, until at most `bytes` are
    /// charged or none is left; unmarks each marked entry passed over.
    fn evict_to(&mut self, bytes: usize) {
        while self.charged > bytes {
            let Some(key) = self.queue.pop_front() else {
                break;
            };
            let entry = self.map.get_mut(&key).expect("queued keys are cached");
            if std::mem::take(&mut entry.marked) {
                self.queue.push_back(key);
                continue;
            }
            let entry = self.map.remove(&key).expect("queued keys are cached");
            self.charged -= charge(&key, entry.value.as_deref());
        }
        if self.map.is_empty() {
            self.shrink_tables();
        } else {
            if self.map.capacity() > self.map.len().saturating_mul(4).max(64) {
                self.map.shrink_to_fit();
            }
            if self.queue.capacity() > self.queue.len().saturating_mul(4).max(64) {
                self.queue.shrink_to_fit();
            }
        }
    }

    fn shrink_tables(&mut self) {
        self.map.shrink_to_fit();
        self.queue.shrink_to_fit();
    }
}

#[cfg(test)]
mod tests;
