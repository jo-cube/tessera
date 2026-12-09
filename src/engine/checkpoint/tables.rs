//! Table files: the records of memtables that were not flushed at a
//! checkpoint's ceiling, held beside its runs and never published as runs.
//!
//! Each file holds one cohort's records with sequence numbers in
//! `(from, to]`: the records written or overwritten since the cohort's
//! previous file. Little-endian throughout:
//!
//! | Field | Bytes |
//! | --- | --- |
//! | magic `TSRTBL\0\x01` | 8 |
//! | file ID `u128`, cohort ID `u128`, from `u64`, to `u64` | 48 |
//! | records: stored-key length `u32` (bit 31: tombstone), value length `u32`, sequence `u64`, stored key (keyspace prefix and key), value | 16 + lengths each |
//! | record count `u64`, then a CRC-32 of everything before it | 12 |

use super::super::keyspaces::{KeyPrefix, MAX_PREFIX_LEN};
use super::*;
use crate::block::{MAX_KEY_LEN, MAX_VALUE_LEN, Record, Value};
use crate::memtable::{FrozenMemtable, Key, Memtable};
use std::collections::BTreeMap;

const TABLE_MAGIC: [u8; 8] = *b"TSRTBL\0\x01";
const HEADER_LEN: usize = 56;
const TRAILER_LEN: usize = 12;
/// A record's fixed part: two lengths and a sequence number.
const RECORD_LEN: usize = 16;
const TOMBSTONE: u32 = 1 << 31;

/// The shortest table file holding `records` records.
pub(super) fn min_table_len(records: u64) -> u64 {
    (HEADER_LEN + TRAILER_LEN) as u64 + records.saturating_mul(RECORD_LEN as u64)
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

/// Writes table file `id` of `cohort` into `out`, holding `records`, whose
/// sequence numbers lie in `(from, to]`. Returns its entry.
pub(super) fn encode_table<'a>(
    out: impl Write,
    id: u128,
    cohort: u128,
    (from, to): (u64, u64),
    records: impl Iterator<Item = Record<'a>>,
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
    for record in records {
        debug_assert!(from < record.seq && record.seq <= to);
        let (value, flag) = match record.value {
            Value::Bytes(bytes) => (bytes, 0),
            Value::Tombstone => (&[][..], TOMBSTONE),
        };
        out.put(&(record.key.len() as u32 | flag).to_le_bytes())?;
        out.put(&(value.len() as u32).to_le_bytes())?;
        out.put(&record.seq.to_le_bytes())?;
        out.put(record.key)?;
        out.put(value)?;
        count += 1;
    }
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
/// sequence order.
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
    let mut records = Vec::with_capacity(entry.records as usize);
    let mut at = HEADER_LEN;
    while at < end {
        let fixed = bytes.get(at..at + RECORD_LEN).ok_or(Damage::Table)?;
        let key_word = u32::from_le_bytes(fixed[..4].try_into().unwrap());
        let key_len = (key_word & !TOMBSTONE) as usize;
        let value_len = u32::from_le_bytes(fixed[4..8].try_into().unwrap()) as usize;
        let seq = u64::from_le_bytes(fixed[8..].try_into().unwrap());
        at += RECORD_LEN;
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
    if records.len() as u64 != entry.records {
        return Err(Damage::Table);
    }
    records.sort_unstable_by_key(|record| record.seq);
    if records.windows(2).any(|pair| pair[0].seq == pair[1].seq) {
        return Err(Damage::Table);
    }
    Ok(records)
}

/// The tables of a recovered cohort, frozen, by partition, and each
/// keyspace's accepted bytes.
pub(super) struct RecoveredCohort {
    pub(super) tables: Vec<Option<Arc<FrozenMemtable>>>,
    pub(super) accepted: BTreeMap<u32, usize>,
}

/// A checkpoint's unflushed records, rebuilt into one table per partition.
pub(super) struct RecoveredTables {
    tables: Vec<Memtable>,
    accepted: BTreeMap<u32, usize>,
    /// The highest sequence number loaded so far.
    last: u64,
}

impl RecoveredTables {
    /// Empty tables, one for each of `partitions`, for the files `entries`
    /// lists. They hold whatever was unflushed at the checkpoint, so each may
    /// hold every record: a file's bytes bound its records' keys and values.
    pub(super) fn new(partitions: usize, pool: &ChunkPool, entries: &[TableEntry]) -> Self {
        let budget = entries
            .iter()
            .map(|entry| {
                (entry.len as usize).saturating_add(
                    (entry.records as usize).saturating_mul(crate::memtable::ENTRY_OVERHEAD),
                )
            })
            .fold(0usize, usize::saturating_add)
            .max(1);
        Self {
            tables: (0..partitions)
                .map(|slot| Memtable::in_pool_slot(budget, None, pool, slot))
                .collect(),
            accepted: BTreeMap::new(),
            last: 0,
        }
    }

    /// Loads `entry`'s file from `dir`. Its records must all follow those
    /// loaded before; records of keyspaces `manifest` does not list but whose
    /// IDs it has handed out belong to dropped keyspaces and are skipped.
    pub(super) fn load(
        &mut self,
        dir: &Path,
        entry: &TableEntry,
        manifest: &Manifest,
        partition_key: crate::PartitionKey,
    ) -> Result<(), OpenError> {
        let path = dir.join(TABLES).join(run_name(entry.id));
        let damaged = |damage| corrupt(&path, damage);
        let bytes = read_bounded(&path, entry.len)?;
        let records = decode_table(&bytes, entry).map_err(damaged)?;
        if records
            .first()
            .is_some_and(|record| record.seq <= self.last)
        {
            return Err(damaged(Damage::Order));
        }
        let partitions = self.tables.len();
        for record in records {
            let Some((keyspace, key)) = KeyPrefix::split(record.key) else {
                return Err(damaged(Damage::Table));
            };
            if keyspace >= manifest.next_keyspace {
                return Err(damaged(Damage::UnknownKeyspace { id: keyspace }));
            }
            if manifest
                .keyspaces
                .binary_search_by_key(&keyspace, |space| space.id)
                .is_err()
            {
                continue;
            }
            let prefix = &record.key[..record.key.len() - key.len()];
            let slot = partition_key.partition_of(key, partitions);
            self.tables[slot]
                .write(Key { prefix, key }, record.seq, record.value)
                .map_err(|_| damaged(Damage::Table))?;
            let value_len = match record.value {
                Value::Bytes(bytes) => bytes.len(),
                Value::Tombstone => 0,
            };
            *self.accepted.entry(keyspace).or_default() +=
                record.key.len() + value_len + crate::memtable::ENTRY_OVERHEAD;
            self.last = record.seq;
        }
        Ok(())
    }

    /// The tables as one frozen cohort, or `None` if every table is empty.
    pub(super) fn freeze(self) -> Option<RecoveredCohort> {
        if self.accepted.is_empty() {
            return None;
        }
        let tables = self
            .tables
            .into_iter()
            .map(|table| (!table.is_empty()).then(|| Arc::new(table.freeze())))
            .collect();
        Some(RecoveredCohort {
            tables,
            accepted: self.accepted,
        })
    }
}
