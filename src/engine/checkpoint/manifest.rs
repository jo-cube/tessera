//! CURRENT and manifest encoding and decoding.

use super::*;

pub(super) fn encode_current(generation: u64) -> [u8; CURRENT_LEN] {
    let mut bytes = [0; CURRENT_LEN];
    bytes[..8].copy_from_slice(&CURRENT_MAGIC);
    bytes[8..16].copy_from_slice(&generation.to_le_bytes());
    let sum = crc(&[&bytes[..16]]);
    bytes[16..].copy_from_slice(&sum.to_le_bytes());
    bytes
}

pub(super) fn decode_current(bytes: &[u8]) -> Result<u64, Damage> {
    if bytes.len() != CURRENT_LEN {
        return Err(Damage::Length {
            expected: CURRENT_LEN as u64,
            found: bytes.len() as u64,
        });
    }
    if bytes[..8] != CURRENT_MAGIC {
        return Err(Damage::BadMagic);
    }
    if crc(&[&bytes[..16]]).to_le_bytes() != bytes[16..] {
        return Err(Damage::Checksum);
    }
    Ok(u64::from_le_bytes(bytes[8..16].try_into().unwrap()))
}

/// One keyspace of a checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DictionaryEntry {
    pub(super) id: u64,
    pub(super) len: u32,
    pub(super) sum: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct KeyspaceEntry {
    pub(super) active_dictionary: u64,
    pub(super) prefix_filter: crate::PrefixFilter,
    pub(super) dictionaries: Vec<DictionaryEntry>,
    pub(super) id: u32,
    pub(super) name: String,
    /// Its levels below level 0.
    pub(super) depth: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RunEntry {
    pub(super) dictionary: u64,
    pub(super) id: u128,
    pub(super) keyspace: u32,
    pub(super) level: usize,
    pub(super) flush: u64,
    pub(super) seq_override: Option<u64>,
    pub(super) len: u64,
    pub(super) run_len: u64,
    pub(super) sum: u32,
    pub(super) bounds: Option<(Vec<u8>, Vec<u8>)>,
}

/// A waiting key stream (positive record count) or value backing (zero).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WaitingEntry {
    pub id: u128,
    pub len: u64,
    pub records: u64,
    pub sum: u32,
}

/// A checkpoint's manifest, version 5. Little-endian throughout:
///
/// | Offset | Field |
/// | --- | --- |
/// | 0 | magic `TSRCKPT\x01` |
/// | 8 | version `u32`, 5 |
/// | 12 | flags `u32`: bit 0, application metadata present |
/// | 16 | generation, ceiling, run records, next run ID, previous generation, `u64` each |
/// | 56 | next keyspace ID `u32` |
/// | 60 | keyspaces `u32`, keyspace table bytes `u32`, runs `u32` |
/// | 72 | bounds bytes `u64`, metadata bytes `u64` |
/// | 88 | table files `u32` |
/// | 92 | catalog bytes `u32` |
/// | 96 | keyspace table: per keyspace, ID `u32`, depth `u32`, active dictionary `u64`, prefix filter tag `u64`, dictionary count `u32`, name length `u8`, name, dictionary entries (ID `u64`, length and CRC `u32`); ascending IDs |
/// | | run entries, 80 bytes each: run ID `u128`, keyspace ID `u32`, level `u32`, flags `u32` (bit 0 sequence override, bit 1 bounds), override `u64`, flush `u64`, file length `u64`, run length `u64`, CRC-32 `u32`, bound lengths `u32` twice, dictionary ID `u64`; grouped by keyspace in table order, then by level and flush |
/// | | table-file entries, 68 bytes each: file ID `u128`, cohort ID `u128`, from `u64`, to `u64`, records `u64`, file length `u64`, CRC-32 `u32`; in sequence order: cohorts oldest first, each cohort's files in one group of adjoining ranges |
/// | | bounds, then the catalog, then the metadata, then a CRC-32 of everything before it |
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Manifest {
    pub(super) generation: u64,
    pub(super) last_seq: u64,
    pub(super) records: u64,
    pub(super) next_run_id: u64,
    pub(super) previous: u64,
    pub(super) next_keyspace: u32,
    pub(super) keyspaces: Vec<KeyspaceEntry>,
    pub(super) metadata: Option<Vec<u8>>,
    pub(super) catalog: Vec<u8>,
    pub(super) waiting: Vec<WaitingEntry>,
    pub(super) runs: Vec<RunEntry>,
    pub(super) tables: Vec<TableEntry>,
}

/// The fixed part of a keyspace table entry.
pub(super) const KEYSPACE_ENTRY_LEN: usize = 29;

/// Where the header keeps the lengths the rest of the file needs.
pub(super) struct Lengths {
    pub(super) keyspaces: u64,
    pub(super) table: u64,
    pub(super) runs: u64,
    pub(super) tables: u64,
    pub(super) bounds: u64,
    pub(super) metadata: u64,
    pub(super) catalog: u64,
}

impl Lengths {
    /// Reads them from a header of [`MANIFEST_HEADER_LEN`] bytes.
    pub(super) fn of(header: &[u8]) -> Self {
        let u32_at =
            |at: usize| u64::from(u32::from_le_bytes(header[at..at + 4].try_into().unwrap()));
        let u64_at = |at: usize| u64::from_le_bytes(header[at..at + 8].try_into().unwrap());
        Self {
            keyspaces: u32_at(60),
            table: u32_at(64),
            runs: u32_at(68),
            tables: u32_at(88),
            catalog: u32_at(92),
            bounds: u64_at(72),
            metadata: u64_at(80),
        }
    }

    /// The file length these lengths make, or the damage of a length
    /// beyond what the formats allow, checked before anything is allocated.
    pub(super) fn file_len(&self) -> Result<u64, Damage> {
        let max_bounds = self.runs * 2 * crate::block::MAX_KEY_LEN as u64;
        let max_table = self.catalog
            + self.keyspaces * (KEYSPACE_ENTRY_LEN + MAX_KEYSPACE_NAME_LEN) as u64
            + (self.runs + self.keyspaces) * 16;
        if self.keyspaces > MAX_KEYSPACES as u64
            || self.table > max_table
            || self.table < self.keyspaces * (KEYSPACE_ENTRY_LEN as u64 + 1)
        {
            return Err(Damage::Keyspaces);
        }
        let expected = MANIFEST_HEADER_LEN as u64
            + self.table
            + self.runs * MANIFEST_ENTRY_LEN as u64
            + self.tables * TABLE_ENTRY_LEN as u64
            + self.catalog
            + self.bounds.min(max_bounds)
            + self.metadata.min(MAX_METADATA_LEN as u64)
            + 4;
        if self.bounds > max_bounds || self.metadata > MAX_METADATA_LEN as u64 {
            return Err(Damage::Length {
                expected,
                found: u64::MAX,
            });
        }
        Ok(expected)
    }
}

/// Refuses a manifest whose first bytes are not this format's: the magic
/// number, then version 5 with known flags. Needs at least 16 bytes.
pub(super) fn check_version(bytes: &[u8]) -> Result<(), Damage> {
    if bytes[..8] != MANIFEST_MAGIC {
        return Err(Damage::BadMagic);
    }
    let version = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    let flags = u32::from_le_bytes(bytes[12..16].try_into().unwrap());
    if version != MANIFEST_VERSION || flags & !MANIFEST_METADATA != 0 {
        return Err(Damage::Unsupported { version, flags });
    }
    Ok(())
}

impl Manifest {
    pub(super) fn encode(&self) -> io::Result<Vec<u8>> {
        let run_count = u32::try_from(self.runs.len())
            .map_err(|_| io::Error::other("manifest run count exceeds u32::MAX"))?;
        let table_count = u32::try_from(self.tables.len())
            .map_err(|_| io::Error::other("manifest table-file count exceeds u32::MAX"))?;
        let bounds_len: usize = self
            .runs
            .iter()
            .filter_map(|r| r.bounds.as_ref())
            .map(|(a, b)| a.len() + b.len())
            .sum();
        let table_len: usize = self
            .keyspaces
            .iter()
            .map(|keyspace| {
                KEYSPACE_ENTRY_LEN + keyspace.name.len() + 16 * keyspace.dictionaries.len()
            })
            .sum();
        let metadata = self.metadata.as_deref().unwrap_or_default();
        let catalog_bytes = if self.catalog.is_empty() {
            0
        } else {
            8 + self.waiting.len() * 36 + self.catalog.len()
        };
        let mut bytes = Vec::with_capacity(
            MANIFEST_HEADER_LEN
                + table_len
                + self.runs.len() * MANIFEST_ENTRY_LEN
                + self.tables.len() * TABLE_ENTRY_LEN
                + bounds_len
                + catalog_bytes
                + metadata.len()
                + 4,
        );
        bytes.extend_from_slice(&MANIFEST_MAGIC);
        bytes.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
        let flags = if self.metadata.is_some() {
            MANIFEST_METADATA
        } else {
            0
        };
        bytes.extend_from_slice(&flags.to_le_bytes());
        for n in [
            self.generation,
            self.last_seq,
            self.records,
            self.next_run_id,
            self.previous,
        ] {
            bytes.extend_from_slice(&n.to_le_bytes());
        }
        for n in [
            self.next_keyspace,
            self.keyspaces.len() as u32,
            table_len as u32,
            run_count,
        ] {
            bytes.extend_from_slice(&n.to_le_bytes());
        }
        bytes.extend_from_slice(&(bounds_len as u64).to_le_bytes());
        bytes.extend_from_slice(&(metadata.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&table_count.to_le_bytes());
        let catalog_len = u32::try_from(catalog_bytes)
            .map_err(|_| io::Error::other("catalog exceeds u32::MAX bytes"))?;
        bytes.extend_from_slice(&catalog_len.to_le_bytes());
        for keyspace in &self.keyspaces {
            bytes.extend_from_slice(&keyspace.id.to_le_bytes());
            bytes.extend_from_slice(&(keyspace.depth as u32).to_le_bytes());
            bytes.extend_from_slice(&keyspace.active_dictionary.to_le_bytes());
            bytes.extend_from_slice(&keyspace.prefix_filter.tag().to_le_bytes());
            bytes.extend_from_slice(&(keyspace.dictionaries.len() as u32).to_le_bytes());
            bytes.push(keyspace.name.len() as u8);
            bytes.extend_from_slice(keyspace.name.as_bytes());
            for dictionary in &keyspace.dictionaries {
                bytes.extend_from_slice(&dictionary.id.to_le_bytes());
                bytes.extend_from_slice(&dictionary.len.to_le_bytes());
                bytes.extend_from_slice(&dictionary.sum.to_le_bytes());
            }
        }
        for run in &self.runs {
            bytes.extend_from_slice(&run.id.to_le_bytes());
            bytes.extend_from_slice(&run.keyspace.to_le_bytes());
            bytes.extend_from_slice(&(run.level as u32).to_le_bytes());
            let flags =
                u32::from(run.seq_override.is_some()) | (u32::from(run.bounds.is_some()) << 1);
            bytes.extend_from_slice(&flags.to_le_bytes());
            bytes.extend_from_slice(&run.seq_override.unwrap_or(0).to_le_bytes());
            bytes.extend_from_slice(&run.flush.to_le_bytes());
            bytes.extend_from_slice(&run.len.to_le_bytes());
            bytes.extend_from_slice(&run.run_len.to_le_bytes());
            bytes.extend_from_slice(&run.sum.to_le_bytes());
            let (min, max) = run
                .bounds
                .as_ref()
                .map_or((0, 0), |(a, b)| (a.len(), b.len()));
            bytes.extend_from_slice(&(min as u32).to_le_bytes());
            bytes.extend_from_slice(&(max as u32).to_le_bytes());
            bytes.extend_from_slice(&run.dictionary.to_le_bytes());
        }
        for table in &self.tables {
            bytes.extend_from_slice(&table.id.to_le_bytes());
            bytes.extend_from_slice(&table.cohort.to_le_bytes());
            for n in [table.from, table.to, table.records, table.len] {
                bytes.extend_from_slice(&n.to_le_bytes());
            }
            bytes.extend_from_slice(&table.sum.to_le_bytes());
        }
        for (min, max) in self.runs.iter().filter_map(|r| r.bounds.as_ref()) {
            bytes.extend_from_slice(min);
            bytes.extend_from_slice(max);
        }
        if !self.catalog.is_empty() {
            bytes.extend_from_slice(&(self.waiting.len() as u64).to_le_bytes());
            for entry in &self.waiting {
                bytes.extend_from_slice(&entry.id.to_le_bytes());
                bytes.extend_from_slice(&entry.len.to_le_bytes());
                bytes.extend_from_slice(&entry.records.to_le_bytes());
                bytes.extend_from_slice(&entry.sum.to_le_bytes());
            }
            bytes.extend_from_slice(&self.catalog);
        }
        bytes.extend_from_slice(metadata);
        let sum = crc(&[&bytes]);
        bytes.extend_from_slice(&sum.to_le_bytes());
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Damage> {
        let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let length = |expected| Damage::Length {
            expected,
            found: bytes.len() as u64,
        };
        if bytes.len() < 16 {
            return Err(length((MANIFEST_HEADER_LEN + 4) as u64));
        }
        check_version(bytes)?;
        if bytes.len() < MANIFEST_HEADER_LEN + 4 {
            return Err(length((MANIFEST_HEADER_LEN + 4) as u64));
        }
        let lengths = Lengths::of(bytes);
        let expected = lengths.file_len()?;
        if bytes.len() as u64 != expected {
            return Err(length(expected));
        }
        let body = bytes.len() - 4;
        if crc(&[&bytes[..body]]).to_le_bytes() != bytes[body..] {
            return Err(Damage::Checksum);
        }
        let has_metadata = u32_at(12) & MANIFEST_METADATA != 0;
        let next_run_id = u64_at(40);
        let next_keyspace = u32_at(56);
        if next_run_id == 0 || u64_at(48) >= u64_at(16) {
            return Err(Damage::Order);
        }
        if !has_metadata && lengths.metadata != 0 {
            return Err(Damage::Order);
        }
        let count = lengths.runs as usize;
        let keyspaces = decode_keyspaces(
            &bytes[MANIFEST_HEADER_LEN..MANIFEST_HEADER_LEN + lengths.table as usize],
            lengths.keyspaces as usize,
            next_keyspace,
            count.saturating_add(lengths.catalog as usize / 16),
        )?;
        let entries_at = MANIFEST_HEADER_LEN + lengths.table as usize;
        let mut runs: Vec<RunEntry> = Vec::with_capacity(count);
        let mut ids: HashMap<u128, Vec<usize>> = HashMap::with_capacity(count);
        let mut previous = (0, 0, 0);
        let tables_at = entries_at + count * MANIFEST_ENTRY_LEN;
        let tables = decode_tables(
            &bytes[tables_at..tables_at + lengths.tables as usize * TABLE_ENTRY_LEN],
            next_run_id,
            u64_at(24),
        )?;
        let mut bounds_at = tables_at + tables.len() * TABLE_ENTRY_LEN;
        let bounds_end = bounds_at + lengths.bounds as usize;
        for index in 0..count {
            let at = entries_at + index * MANIFEST_ENTRY_LEN;
            let id = u128::from_le_bytes(bytes[at..at + 16].try_into().unwrap());
            let keyspace = u32_at(at + 16);
            let level = u32_at(at + 20) as usize;
            let flags = u32_at(at + 24);
            let seq = u64_at(at + 28);
            let flush = u64_at(at + 36);
            let len = u64_at(at + 44);
            let run_len = u64_at(at + 52);
            let sum = u32_at(at + 60);
            let dictionary = u64_at(at + 72);
            let (min_len, max_len) = (u32_at(at + 64) as usize, u32_at(at + 68) as usize);
            let Ok(position) = keyspaces.binary_search_by_key(&keyspace, |entry| entry.id) else {
                return Err(Damage::UnknownKeyspace { id: keyspace });
            };
            if dictionary != 0
                && !keyspaces[position]
                    .dictionaries
                    .iter()
                    .any(|d| d.id == dictionary)
            {
                return Err(Damage::Order);
            }
            if min_len > crate::block::MAX_KEY_LEN
                || max_len > crate::block::MAX_KEY_LEN
                || min_len + max_len > bounds_end - bounds_at
                || (flags & 2 == 0 && min_len + max_len != 0)
            {
                return Err(Damage::Order);
            }
            let bounds = if flags & 2 != 0 {
                let min = bytes[bounds_at..bounds_at + min_len].to_vec();
                bounds_at += min_len;
                let max = bytes[bounds_at..bounds_at + max_len].to_vec();
                bounds_at += max_len;
                if min > max {
                    return Err(Damage::Order);
                }
                Some((min, max))
            } else {
                None
            };
            if run_len > u32::MAX as u64 {
                return Err(Damage::Length {
                    expected: u32::MAX as u64,
                    found: run_len,
                });
            }
            let max_len = run_len
                + crate::run::MAX_FILTER_BYTES as u64
                + crate::run::MAX_PREFIX_FILTER_BYTES as u64
                + super::write::FILTER_TRAILER_LEN as u64;
            if len > max_len {
                return Err(Damage::Length {
                    expected: max_len,
                    found: len,
                });
            }
            if id as u64 == 0
                || id as u64 >= next_run_id
                || level > keyspaces[position].depth
                || flags > 3
                || (flags & 1 == 0 && seq != 0)
                || (level > 0 && flush != 0)
                || (position, level, flush) < previous
                || flush == u64::MAX
                || len < super::write::FILTER_TRAILER_LEN as u64
                || run_len > len - super::write::FILTER_TRAILER_LEN as u64
            {
                return Err(Damage::Order);
            }
            if let Some(previous_views) = ids.get(&id) {
                for &index in previous_views {
                    let previous = &runs[index];
                    if previous.dictionary != dictionary
                        || previous.keyspace != keyspace
                        || previous.len != len
                        || previous.run_len != run_len
                        || previous.sum != sum
                        || previous.seq_override != (flags & 1 != 0).then_some(seq)
                    {
                        return Err(Damage::Order);
                    }
                    match (&previous.bounds, &bounds) {
                        (Some((a, b)), Some((c, d))) if b < c || d < a => {}
                        _ => return Err(Damage::Order),
                    }
                }
            }
            ids.entry(id).or_default().push(runs.len());
            previous = (position, level, flush);
            runs.push(RunEntry {
                dictionary,
                id,
                keyspace,
                level,
                flush,
                seq_override: (flags & 1 != 0).then_some(seq),
                len,
                run_len,
                sum,
                bounds,
            });
        }
        if bounds_at != bounds_end {
            return Err(Damage::Order);
        }
        let mut waiting = Vec::new();
        let mut catalog = &bytes[bounds_end..body - lengths.metadata as usize];
        if !catalog.is_empty() {
            let mut seen = HashSet::new();
            let mut input = crate::persist::Decoder(catalog);
            let count = input.count().ok_or(Damage::Order)?;
            for _ in 0..count {
                let id = input.id().ok_or(Damage::Order)?;
                let len = input.word().ok_or(Damage::Order)?;
                let records = input.word().ok_or(Damage::Order)?;
                let sum = u32::from_le_bytes(*input.0.first_chunk().ok_or(Damage::Order)?);
                input.0 = &input.0[4..];
                if id as u64 == 0
                    || id as u64 >= next_run_id
                    || !seen.insert(id)
                    || ids.contains_key(&id)
                    || len < 8
                    || len > u32::MAX as u64 * 4
                    || records > len / 7
                {
                    return Err(Damage::Order);
                }
                waiting.push(WaitingEntry {
                    id,
                    len,
                    records,
                    sum,
                });
            }
            catalog = input.0;
            if catalog.len() < 8 {
                return Err(Damage::Order);
            }
        }
        Ok(Self {
            generation: u64_at(16),
            last_seq: u64_at(24),
            records: u64_at(32),
            next_run_id,
            previous: u64_at(48),
            next_keyspace,
            keyspaces,
            catalog: catalog.to_vec(),
            waiting,
            metadata: has_metadata.then(|| bytes[body - lengths.metadata as usize..body].to_vec()),
            runs,
            tables,
        })
    }
}

/// Decodes and checks the table-file entries: distinct file IDs below
/// `next_run_id`, nonempty ranges at or below `ceiling`, lengths that can
/// hold their records, and each cohort's files in one group whose ranges
/// adjoin.
fn decode_tables(
    entries: &[u8],
    next_run_id: u64,
    ceiling: u64,
) -> Result<Vec<TableEntry>, Damage> {
    let mut tables: Vec<TableEntry> = Vec::with_capacity(entries.len() / TABLE_ENTRY_LEN);
    let mut ids = HashSet::with_capacity(tables.capacity());
    let mut cohorts = HashSet::new();
    for entry in entries.as_chunks::<TABLE_ENTRY_LEN>().0 {
        let u64_at = |at: usize| u64::from_le_bytes(entry[at..at + 8].try_into().unwrap());
        let table = TableEntry {
            id: u128::from_le_bytes(entry[..16].try_into().unwrap()),
            cohort: u128::from_le_bytes(entry[16..32].try_into().unwrap()),
            from: u64_at(32),
            to: u64_at(40),
            records: u64_at(48),
            len: u64_at(56),
            sum: u32::from_le_bytes(entry[64..].try_into().unwrap()),
        };
        let continues = tables
            .last()
            .is_some_and(|previous| previous.cohort == table.cohort);
        if table.id as u64 == 0
            || table.id as u64 >= next_run_id
            || !ids.insert(table.id)
            || table.cohort == 0
            || table.from >= table.to
            || table.to > ceiling
            || table.records == 0
            || table.len < min_table_len(table.records)
            || (continues && tables.last().unwrap().to != table.from)
            || (!continues && !cohorts.insert(table.cohort))
        {
            return Err(Damage::Order);
        }
        tables.push(table);
    }
    Ok(tables)
}

/// Maximum level depth a keyspace can hold with `level_ratio >= 2`.
const MAX_DEPTH: usize = 64;

/// Decodes and checks the keyspace table: `count` entries filling `table`
/// exactly, with ascending IDs below `next`, valid and distinct names, and
/// depths in `1..=MAX_DEPTH`.
fn decode_keyspaces(
    table: &[u8],
    count: usize,
    next: u32,
    runs: usize,
) -> Result<Vec<KeyspaceEntry>, Damage> {
    if count > table.len() / KEYSPACE_ENTRY_LEN {
        return Err(Damage::Keyspaces);
    }
    let mut keyspaces: Vec<KeyspaceEntry> = Vec::with_capacity(count);
    let mut names = HashSet::with_capacity(count);
    let mut at = 0;
    for _ in 0..count {
        let fixed = table
            .get(at..at + KEYSPACE_ENTRY_LEN)
            .ok_or(Damage::Keyspaces)?;
        let id = u32::from_le_bytes(fixed[..4].try_into().unwrap());
        let depth = u32::from_le_bytes(fixed[4..8].try_into().unwrap()) as usize;
        let active_dictionary = u64::from_le_bytes(fixed[8..16].try_into().unwrap());
        let prefix_tag = u64::from_le_bytes(fixed[16..24].try_into().unwrap());
        let Some(prefix_filter) = crate::PrefixFilter::from_tag(prefix_tag) else {
            return Err(Damage::Keyspaces);
        };
        let dictionary_count = u32::from_le_bytes(fixed[24..28].try_into().unwrap()) as usize;
        let len = usize::from(fixed[28]);
        if dictionary_count > runs.saturating_add(1) {
            return Err(Damage::Order);
        }
        at += KEYSPACE_ENTRY_LEN;
        let name = table.get(at..at + len).ok_or(Damage::Keyspaces)?;
        at += len;
        let name = std::str::from_utf8(name).map_err(|_| Damage::Keyspaces)?;
        if dictionary_count > (table.len() - at) / 16 {
            return Err(Damage::Order);
        }
        let mut dictionaries = Vec::with_capacity(dictionary_count);
        for _ in 0..dictionary_count {
            let entry = table.get(at..at + 16).ok_or(Damage::Order)?;
            at += 16;
            let id = u64::from_le_bytes(entry[..8].try_into().unwrap());
            let len = u32::from_le_bytes(entry[8..12].try_into().unwrap());
            let sum = u32::from_le_bytes(entry[12..].try_into().unwrap());
            if id == 0
                || len < 24
                || len as usize > crate::run::MAX_DICTIONARY + 24
                || dictionaries
                    .last()
                    .is_some_and(|d: &DictionaryEntry| d.id >= id)
            {
                return Err(Damage::Order);
            }
            dictionaries.push(DictionaryEntry { id, len, sum });
        }
        if active_dictionary != 0 && !dictionaries.iter().any(|d| d.id == active_dictionary) {
            return Err(Damage::Order);
        }
        if !super::super::handle::valid_name(name) || depth == 0 || depth > MAX_DEPTH {
            return Err(Damage::Keyspaces);
        }
        if id >= next {
            return Err(Damage::KeyspaceId { id, next });
        }
        match keyspaces.last() {
            Some(last) if last.id == id => return Err(Damage::DuplicateKeyspace),
            Some(last) if last.id > id => return Err(Damage::Keyspaces),
            _ => {}
        }
        if !names.insert(name) {
            return Err(Damage::DuplicateKeyspace);
        }
        keyspaces.push(KeyspaceEntry {
            active_dictionary,
            prefix_filter,
            dictionaries,
            id,
            name: name.to_owned(),
            depth,
        });
    }
    if at != table.len() {
        return Err(Damage::Keyspaces);
    }
    Ok(keyspaces)
}
