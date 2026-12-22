//! Table files: the records of memtables that were not flushed at a
//! checkpoint's ceiling, held beside its runs and never published as runs.
//!
//! Each file holds one cohort's records with sequence numbers in
//! `(from, to]`: the records written or overwritten since the cohort's
//! previous file. Little-endian throughout:
//!
//! | Field | Bytes |
//! | --- | --- |
//! | magic `TSRTBL\0\x02` | 8 |
//! | file ID `u128`, cohort ID `u128`, from `u64`, to `u64` | 48 |
//! | records: header, stored key (keyspace prefix and key), value | 8 or 16 + lengths each |
//! | record count `u64`, then a CRC-32 of everything before it | 12 |

use super::super::keyspaces::{KeyPrefix, MAX_PREFIX_LEN};
use super::*;
use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, Record, Value};
use crate::memtable::FrozenMemtable;
use std::collections::BTreeMap;

const TABLE_MAGIC: [u8; 8] = *b"TSRTBL\0\x02";
const HEADER_LEN: usize = 56;
const TRAILER_LEN: usize = 12;
/// Bit 31 marks a deletion. With bit 30 set, the low 16 bits hold
/// the key length and the next 14 the value length. A u32 distance
/// back from the file ceiling follows. Otherwise the low 30 bits hold
/// the key length, followed by a u32 value length and u64 sequence.
const SHORT: u32 = 1 << 30;
const MIN_RECORD: usize = 8;
const TOMBSTONE: u32 = 1 << 31;

/// The shortest table file holding `records` records.
pub(super) fn min_table_len(records: u64) -> u64 {
    ((HEADER_LEN + TRAILER_LEN) as u64).saturating_add(records.saturating_mul(MIN_RECORD as u64))
}

/// A table file as a manifest lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct TableEntry {
    pub(super) id: u128,
    pub(super) cohort: u128,
    pub(super) from: u64,
    pub(super) to: u64,
    pub(super) records: u64,
    pub(super) len: u64,
    pub(super) sum: u32,
}

/// Counts and checksums the bytes it passes on.
struct Counted<W> {
    out: W,
    sum: Hasher,
    len: u64,
}

impl<W: Write> Counted<W> {
    fn put(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.sum.update(bytes);
        self.len += bytes.len() as u64;
        self.out.write_all(bytes)
    }
}

/// Writes table file `id` of `cohort` into `out` and returns its entry. It
/// holds every record `records` passes on, whose sequence numbers lie in
/// `(from, to]`.
pub(super) fn encode_table(
    out: impl Write,
    id: u128,
    cohort: u128,
    (from, to): (u64, u64),
    records: impl FnOnce(&mut dyn FnMut(Record<'_>) -> io::Result<()>) -> io::Result<()>,
) -> io::Result<TableEntry> {
    let mut out = Counted {
        out,
        sum: Hasher::new(),
        len: 0,
    };
    out.put(&TABLE_MAGIC)?;
    out.put(&id.to_le_bytes())?;
    out.put(&cohort.to_le_bytes())?;
    out.put(&from.to_le_bytes())?;
    out.put(&to.to_le_bytes())?;
    let mut count = 0u64;
    records(&mut |record| {
        debug_assert!(from < record.seq && record.seq <= to);
        let (value, flag) = match record.value {
            Value::Bytes(bytes) => (bytes, 0),
            Value::Tombstone => (&[][..], TOMBSTONE),
        };
        let key = record.key.len() as u32 | flag;
        if record.key.len() <= u16::MAX as usize
            && value.len() < 1 << 14
            && let Ok(distance) = u32::try_from(to - record.seq)
        {
            let word = key | SHORT | ((value.len() as u32) << 16);
            out.put(&word.to_le_bytes())?;
            out.put(&distance.to_le_bytes())?;
        } else {
            out.put(&key.to_le_bytes())?;
            out.put(&(value.len() as u32).to_le_bytes())?;
            out.put(&record.seq.to_le_bytes())?;
        }
        out.put(record.key)?;
        out.put(value)?;
        count += 1;
        Ok(())
    })?;
    out.put(&count.to_le_bytes())?;
    let sum = out.sum.clone().finalize();
    out.out.write_all(&sum.to_le_bytes())?;
    Ok(TableEntry {
        id,
        cohort,
        from,
        to,
        records: count,
        len: out.len + 4,
        sum,
    })
}

/// Checks table file `bytes` against `entry` and returns its records in
/// file order.
pub(super) fn decode_table<'a>(
    bytes: &'a [u8],
    entry: &TableEntry,
) -> Result<Vec<Record<'a>>, Damage> {
    if bytes.len() as u64 != entry.len || bytes.len() < HEADER_LEN + TRAILER_LEN {
        return Err(Damage::Length {
            expected: entry.len,
            found: bytes.len() as u64,
        });
    }
    if bytes[..8] != TABLE_MAGIC {
        return Err(Damage::BadMagic);
    }
    let body = bytes.len() - 4;
    let sum = crc(&[&bytes[..body]]);
    if sum.to_le_bytes() != bytes[body..] || sum != entry.sum {
        return Err(Damage::Checksum);
    }
    let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
    let u128_at = |at: usize| u128::from_le_bytes(bytes[at..at + 16].try_into().unwrap());
    if u128_at(8) != entry.id
        || u128_at(24) != entry.cohort
        || u64_at(40) != entry.from
        || u64_at(48) != entry.to
        || u64_at(body - 8) != entry.records
    {
        return Err(Damage::Table);
    }
    let end = body - 8;
    // Admission budgeted exactly this count. Neither a large claim nor
    // extra records beyond a small claim may grow the allocation.
    let count = usize::try_from(entry.records).map_err(|_| Damage::Table)?;
    if count > (end - HEADER_LEN) / MIN_RECORD {
        return Err(Damage::Table);
    }
    let mut records = Vec::with_capacity(count);
    let mut at = HEADER_LEN;
    for _ in 0..count {
        let fixed = bytes[..end].get(at..at + MIN_RECORD).ok_or(Damage::Table)?;
        let key_word = u32::from_le_bytes(fixed[..4].try_into().unwrap());
        let next = u32::from_le_bytes(fixed[4..].try_into().unwrap());
        at += MIN_RECORD;
        let (key_len, value_len, seq) = if key_word & SHORT != 0 {
            let seq = entry.to.checked_sub(u64::from(next)).ok_or(Damage::Table)?;
            (
                (key_word & 0xffff) as usize,
                ((key_word >> 16) & 0x3fff) as usize,
                seq,
            )
        } else {
            let seq = bytes[..end].get(at..at + 8).ok_or(Damage::Table)?;
            at += 8;
            (
                (key_word & !TOMBSTONE) as usize,
                next as usize,
                u64::from_le_bytes(seq.try_into().unwrap()),
            )
        };
        let tombstone = key_word & TOMBSTONE != 0;
        if key_len > MAX_KEY_LEN + MAX_PREFIX_LEN
            || value_len > MAX_VALUE_LEN
            || (tombstone && value_len != 0)
            || seq <= entry.from
            || seq > entry.to
            || key_len + value_len > end - at
        {
            return Err(Damage::Table);
        }
        let key = &bytes[at..at + key_len];
        at += key_len;
        let value = if tombstone {
            Value::Tombstone
        } else {
            Value::Bytes(&bytes[at..at + value_len])
        };
        at += value_len;
        records.push(Record { key, seq, value });
    }
    if at != end {
        return Err(Damage::Table);
    }
    let mut seqs: Vec<u64> = records.iter().map(|record| record.seq).collect();
    seqs.sort_unstable();
    if seqs.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(Damage::Table);
    }
    Ok(records)
}

/// A recovered cohort: its ID, its tables, frozen, by partition, and each
/// keyspace's accepted bytes.
pub(super) struct RecoveredCohort {
    pub(super) id: u128,
    pub(super) tables: Vec<Option<Arc<FrozenMemtable>>>,
    pub(super) accepted: BTreeMap<u32, usize>,
}

/// Rebuilds each cohort the table files `manifest` lists in `dir` under
/// its ID, oldest first, as one frozen table per partition routed by
/// `partition_key`; a cohort with no records of live keyspaces is left out.
/// Each file's records must all follow those of the files before it;
/// records of keyspaces `manifest` does not list but whose IDs it has handed
/// out belong to dropped keyspaces and are skipped.
pub(super) fn recover_tables(
    dir: &Path,
    manifest: &Manifest,
    options: &Options,
    pool: &ChunkPool,
) -> Result<Vec<RecoveredCohort>, OpenError> {
    let (partitions, partition_key) = (options.partition_count(), options.partition_key);
    let path = |entry: &TableEntry| dir.join(TABLES).join(run_name(entry.id));
    let mut cohorts = Vec::new();
    // The highest sequence number loaded so far.
    // Wave files discard individual sequences. Every table record
    // must still be newer than the last published cohort.
    let mut last = manifest
        .catalog
        .first_chunk::<8>()
        .map_or(0, |b| u64::from_le_bytes(*b));
    // A manifest lists each cohort's files together.
    for entries in manifest.tables.chunk_by(|a, b| a.cohort == b.cohort) {
        if options.memory_limit.is_some() {
            // File buffers coexist with partition vectors, sorting scratch
            // and the new frozen tables. Check before reading any of them.
            let per_record = 3 * size_of::<Record<'_>>() + crate::memtable::ENTRY_OVERHEAD;
            let peak = entries.iter().fold(0usize, |total, t| {
                total
                    .saturating_add((t.len as usize).saturating_mul(2))
                    .saturating_add((t.records as usize).saturating_mul(per_record))
            });
            room(pool, options, peak)?;
        }
        let files = (entries.iter())
            .map(|entry| read_bounded(&path(entry), entry.len))
            .collect::<Result<Vec<_>, _>>()?;
        let mut parts = vec![Vec::new(); partitions];
        let mut accepted = BTreeMap::new();
        for (entry, bytes) in entries.iter().zip(&files) {
            let damaged = |damage| corrupt(&path(entry), damage);
            let records = decode_table(bytes, entry).map_err(damaged)?;
            let (first, high) = (records.iter()).fold((u64::MAX, 0), |(low, high), record| {
                (low.min(record.seq), high.max(record.seq))
            });
            if first <= last {
                return Err(damaged(Damage::Order));
            }
            last = last.max(high);
            for record in records {
                let Some((keyspace, key)) = KeyPrefix::split(record.key) else {
                    return Err(damaged(Damage::Table));
                };
                if key.len() > MAX_KEY_LEN {
                    return Err(damaged(Damage::Table));
                }
                if keyspace >= manifest.next_keyspace {
                    return Err(damaged(Damage::UnknownKeyspace { id: keyspace }));
                }
                let Ok(_) = (manifest.keyspaces).binary_search_by_key(&keyspace, |space| space.id)
                else {
                    continue;
                };
                parts[partition_key.partition_of(key, partitions)].push(record);
                let value_len = match record.value {
                    Value::Bytes(bytes) => bytes.len(),
                    Value::Tombstone => 0,
                };
                *accepted.entry(keyspace).or_default() +=
                    record.key.len() + value_len + crate::memtable::ENTRY_OVERHEAD;
            }
        }
        if accepted.is_empty() {
            continue;
        }
        let tables = (parts.into_iter().enumerate())
            .map(|(slot, mut records)| {
                // Each file holds each partition's records in key order, so
                // the sort mostly merges; the newest version of a key comes
                // first.
                records.sort_by(|a, b| a.key.cmp(b.key).then(b.seq.cmp(&a.seq)));
                records.dedup_by(|later, kept| later.key == kept.key);
                (!records.is_empty())
                    .then(|| Arc::new(FrozenMemtable::from_sorted(records, pool, slot)))
            })
            .collect();
        cohorts.push(RecoveredCohort {
            id: entries[0].cohort,
            tables,
            accepted,
        });
    }
    Ok(cohorts)
}
