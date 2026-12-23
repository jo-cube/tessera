//! Tests of the record cache alone.

use super::*;

impl RecordCache {
    /// Records held, read under each shard's lock.
    pub(in crate::engine) fn len(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().map.len()).sum()
    }
}

impl RecordCache {
    /// The generation and value cached for `key`, if any.
    pub(in crate::engine) fn entry(&self, key: &[u8]) -> Option<(u64, Option<Vec<u8>>)> {
        let (_, shard) = self.shard(key);
        let entries = shard.lock();
        let entry = entries.map.get(key)?;
        Some((entry.generation, entry.value.as_deref().map(<[u8]>::to_vec)))
    }

    /// The bytes every shard's queue and entries account for, recounted.
    fn recounted(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                let entries = shard.lock();
                assert_eq!(entries.queue.len(), entries.map.len());
                let held: usize = entries
                    .map
                    .iter()
                    .map(|(key, entry)| charge(key, entry.value.as_deref()))
                    .sum();
                assert_eq!(
                    entries.charged,
                    held + size_of_val::<[u64]>(&entries.missed)
                );
                assert_eq!(entries.charge.bytes(), entries.charged);
                entries.charged
            })
            .sum()
    }
}

/// Looks `key` up as read from `generation`.
fn get(cache: &RecordCache, key: &[u8], generation: u64) -> Option<Option<Vec<u8>>> {
    let mut buffer = b"prefix".to_vec();
    buffer.extend_from_slice(key);
    let present = cache.get(&mut buffer, 6, generation)?;
    assert!(present || buffer.len() == 6);
    Some(present.then(|| buffer[6..].to_vec()))
}

#[test]
fn a_key_enters_on_its_second_miss() {
    let cache = RecordCache::new(1 << 20, &Ledger::new());
    cache.insert(b"k", 1, Some(b"v"));
    assert_eq!(get(&cache, b"k", 1), None);
    cache.insert(b"k", 1, Some(b"v"));
    assert_eq!(cache.entry(b"k"), Some((1, Some(b"v".to_vec()))));
    assert_eq!(get(&cache, b"k", 1), Some(Some(b"v".to_vec())));
    assert_eq!(cache.lookups(), (1, 1));
}

#[test]
fn an_entry_serves_only_its_generation_and_newer_entries_stay() {
    let cache = RecordCache::new(1 << 20, &Ledger::new());
    // Each key misses twice in a row: another key's miss between them could
    // take the same slot of the randomly hashed miss table.
    for _ in 0..2 {
        cache.insert(b"gone", 4, None);
    }
    for _ in 0..2 {
        cache.insert(b"k", 4, Some(b"new"));
    }
    assert_eq!(get(&cache, b"gone", 4), Some(None));
    assert_eq!(get(&cache, b"k", 3), None);
    assert_eq!(get(&cache, b"k", 5), None);
    cache.insert(b"k", 3, Some(b"old"));
    assert_eq!(get(&cache, b"k", 4), Some(Some(b"new".to_vec())));
    cache.insert(b"k", 6, Some(b"newest, longer"));
    assert_eq!(get(&cache, b"k", 6), Some(Some(b"newest, longer".to_vec())));
    cache.insert(b"k", 7, None);
    assert_eq!(get(&cache, b"k", 7), Some(None));
    cache.recounted();
}

#[test]
fn charges_stay_within_the_capacity_and_shedding_frees_them() {
    let capacity = 64 << 10;
    let cache = RecordCache::new(capacity, &Ledger::new());
    let start = cache.charged();
    for round in 0..3u64 {
        for i in 0..2000u32 {
            let value = vec![round as u8; 100 + i as usize % 200];
            for _ in 0..2 {
                cache.insert(&i.to_be_bytes(), round, Some(&value));
            }
        }
        assert_eq!(cache.recounted(), cache.charged());
        assert!(cache.charged() <= capacity, "{}", cache.charged());
        assert!(cache.charged() > capacity * 3 / 4, "{}", cache.charged());
    }
    // A hot key read between inserts survives the cold ones passing through.
    for _ in 0..2 {
        cache.insert(b"hot", 3, Some(b"v"));
    }
    for i in 0..2000u32 {
        assert!(get(&cache, b"hot", 3).is_some(), "{i}");
        for _ in 0..2 {
            cache.insert(&(i + 10_000).to_be_bytes(), 3, Some(&[0; 150]));
        }
    }
    let before = cache.charged();
    let freed = cache.shed(before / 2);
    assert!(freed >= before / 2 - SHARDS * 500, "{freed} of {before}");
    assert_eq!(cache.charged(), before - freed);
    assert_eq!(cache.shed(usize::MAX), before - freed - start);
    assert_eq!(cache.charged(), start);
    assert_eq!(cache.recounted(), start);
}

#[test]
fn an_entry_too_large_for_its_shard_is_not_cached() {
    let cache = RecordCache::new(SHARDS * 1024, &Ledger::new());
    let value = vec![0; 1024];
    for _ in 0..2 {
        cache.insert(b"k", 1, Some(&value));
    }
    assert_eq!(cache.entry(b"k"), None);
    assert_eq!(cache.recounted(), cache.charged());
}

#[test]
fn allocation_charges_cover_size_class_boundaries_and_overflow() {
    assert_eq!(allocation_charge(0), 0);
    for power in 6..=24 {
        let boundary = 1usize << power;
        assert!(allocation_charge(boundary - 1) > boundary);
        assert!(allocation_charge(boundary) > boundary);
        assert!(allocation_charge(boundary + 1) > boundary);
    }
    assert_eq!(allocation_charge(usize::MAX), usize::MAX);
    // The key's reference counts and a present empty value are distinct from
    // a missing value, but the empty value itself needs no allocation.
    assert_eq!(charge(b"k", Some(b"")), charge(b"k", None));
    assert!(charge(b"k", None) >= 1 + 2 * size_of::<usize>() + ENTRY_OVERHEAD);
}

#[test]
fn shedding_releases_or_charges_retained_table_capacity() {
    let cache = RecordCache::new(256 << 10, &Ledger::new());
    for i in 0..1_000u32 {
        let key = i.to_be_bytes();
        cache.insert(&key, 1, None);
        cache.insert(&key, 1, None);
    }
    let before = cache.charged();
    assert!(before > 0);
    cache.shed(before / 2);
    let check_retained = || {
        for shard in &cache.shards {
            let entries = shard.lock();
            let retained = entries
                .map
                .capacity()
                .saturating_mul(size_of::<(Arc<[u8]>, Entry)>() + 1)
                .saturating_add(
                    entries
                        .queue
                        .capacity()
                        .saturating_mul(size_of::<Arc<[u8]>>()),
                );
            assert!(
                retained <= entries.charged,
                "retained table capacity {retained} exceeds charged {}",
                entries.charged
            );
        }
    };
    check_retained();
    cache.shed(usize::MAX);
    assert_eq!(cache.charged(), 0);
    check_retained();
}

#[test]
fn miss_table_starts_empty_and_grows_on_demand_within_bound() {
    let huge = RecordCache::new(usize::MAX / 2, &Ledger::new());
    assert_eq!(huge.charged(), 0);
    assert_eq!(huge.recounted(), 0);
    for shard in &huge.shards {
        let entries = shard.lock();
        assert!(entries.missed.is_empty());
        assert!(entries.missed_cap <= MAX_MISSED_WORDS);
    }
    for i in 0..2_000u32 {
        huge.insert(&i.to_be_bytes(), 1, Some(b"v"));
    }
    assert!(huge.charged() > 0);
    assert_eq!(huge.recounted(), huge.charged());
    assert!(
        huge.shards
            .iter()
            .any(|shard| shard.lock().missed.len() > INITIAL_MISSED_WORDS)
    );
}

#[test]
fn miss_table_growth_stays_below_the_writer_ceiling() {
    let ledger = Ledger::new();
    let ceiling = 1 << 20;
    ledger.configure_limits(0, 0, Some(ceiling), 0, 0);
    let cache = RecordCache::new(SHARDS * INITIAL_MISSED_WORDS * BYTES_PER_MISS, &ledger);
    let key = b"8 bytes!";
    let entry = charge(key, None);
    let first_table = INITIAL_MISSED_WORDS * size_of::<u64>();
    assert!(entry < first_table);
    // Room for the entry, but not for the miss table its first miss allocates.
    let _pin = ledger.charge(Account::Runs, ceiling - first_table + 1);
    cache.insert(key, 1, None);
    assert!(ledger.used() <= ceiling, "{} over", ledger.used() - ceiling);
    assert_eq!(cache.charged(), 0);
    assert_eq!(cache.recounted(), 0);
}
