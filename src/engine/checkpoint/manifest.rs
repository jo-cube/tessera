//! CURRENT and manifest encoding and decoding.

use super::*;

const CURRENT_MAGIC: [u8; 8] = *b"TSRCUR\0\x01";
pub(super) const CURRENT_LEN: usize = 20;
const MANIFEST_MAGIC: [u8; 8] = *b"TSRCKPT\x01";
pub(super) const MANIFEST_VERSION: u32 = 6;
/// The manifest flag for application metadata, which may be empty.
const MANIFEST_METADATA: u32 = 1;
pub(super) const MANIFEST_HEADER_LEN: usize = 96;
pub(super) const MANIFEST_ENTRY_LEN: usize = 80;
pub(super) const TABLE_ENTRY_LEN: usize = 68;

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
        return Err(Damage::MAGIC);
    }
    if crc(&[&bytes[..16]]).to_le_bytes() != bytes[16..] {
        return Err(Damage::Checksum);
    }
    Ok(u64::from_le_bytes(bytes[8..16].try_into().unwrap()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DictionaryEntry {
    pub(super) id: u64,
    pub(super) len: u32,
    pub(super) sum: u32,
}

/// One keyspace of a checkpoint, with the dictionaries its files use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct KeyspaceEntry {
    pub(super) active_dictionary: u64,
    pub(super) prefix_filter: crate::PrefixFilter,
    pub(super) dictionaries: Vec<DictionaryEntry>,
    pub(super) id: u32,
    pub(super) name: String,
}

/// A packed run, or a view of part of it, in a row of a keyspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RunEntry {
    pub(super) dictionary: u64,
    pub(super) id: u128,
    pub(super) keyspace: u32,
    /// One-based position of the row in the picture.
    pub(super) row: u64,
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

/// A checkpoint's manifest, version 6. Little-endian throughout:
///
/// | Offset | Field |
/// | --- | --- |
/// | 0 | magic `TSRCKPT\x01` |
/// | 8 | version `u32`, 6 |
/// | 12 | flags `u32`: bit 0, application metadata present |
/// | 16 | generation, ceiling, run records, next run ID, previous generation, `u64` each |
/// | 56 | next keyspace ID `u32` |
/// | 60 | keyspaces `u32`, keyspace table bytes `u32`, runs `u32` |
/// | 72 | bounds bytes `u64`, metadata bytes `u64` |
/// | 88 | table files `u32` |
/// | 92 | catalog bytes `u32` |
/// | 96 | keyspace table: per keyspace, ID `u32`, constant 1 `u32`, active dictionary `u64`, prefix filter tag `u64`, dictionary count `u32`, name length `u8`, name, dictionary entries (ID `u64`, length and CRC `u32`); ascending IDs |
/// | | run entries, 80 bytes each: run ID `u128`, keyspace ID `u32`, reserved zero `u32`, flags `u32` (bit 1 bounds), reserved zero `u64`, row `u64`, file length `u64`, run length `u64`, CRC-32 `u32`, bound lengths `u32` twice, dictionary ID `u64`; grouped by keyspace in table order, then by row |
/// | | table-file entries, 68 bytes each: file ID `u128`, cohort ID `u128`, from `u64`, to `u64`, records `u64`, file length `u64`, CRC-32 `u32`; in sequence order: cohorts oldest first, each cohort's files in one group of adjoining ranges |
/// | | packed run bounds, in entry order |
/// | | catalog, starting with a waiting file count `u64` and 36 bytes per file (ID `u128`, length and record count `u64`, CRC-32). Value backings precede the key files that use them and have zero records. Wave state and file references follow. |
/// | | metadata, then a CRC-32 of everything before it |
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

/// The run entry flag for bounds, which a view of part of a run has.
const RUN_BOUNDS: u32 = 2;

/// The header's fields, in their order.
pub(super) struct Header {
    flags: u32,
    generation: u64,
    last_seq: u64,
    records: u64,
    next_run_id: u64,
    previous: u64,
    next_keyspace: u32,
    pub(super) keyspaces: u32,
    /// The bytes of the keyspace table.
    pub(super) table: u32,
    pub(super) runs: u32,
    /// The bytes of the run bounds, the metadata and the catalog.
    pub(super) bounds: u64,
    pub(super) metadata: u64,
    pub(super) tables: u32,
    pub(super) catalog: u32,
}

impl Header {
    pub(super) fn of(file: &[u8]) -> Option<Self> {
        let mut input = Decoder(file.get(12..MANIFEST_HEADER_LEN)?);
        Some(Self {
            flags: input.int()?,
            generation: input.word()?,
            last_seq: input.word()?,
            records: input.word()?,
            next_run_id: input.word()?,
            previous: input.word()?,
            next_keyspace: input.int()?,
            keyspaces: input.int()?,
            table: input.int()?,
            runs: input.int()?,
            bounds: input.word()?,
            metadata: input.word()?,
            tables: input.int()?,
            catalog: input.int()?,
        })
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = Encoder(Vec::with_capacity(MANIFEST_HEADER_LEN));
        out.0.extend_from_slice(&MANIFEST_MAGIC);
        out.int(MANIFEST_VERSION);
        out.int(self.flags);
        out.word(self.generation);
        out.word(self.last_seq);
        out.word(self.records);
        out.word(self.next_run_id);
        out.word(self.previous);
        out.int(self.next_keyspace);
        out.int(self.keyspaces);
        out.int(self.table);
        out.int(self.runs);
        out.word(self.bounds);
        out.word(self.metadata);
        out.int(self.tables);
        out.int(self.catalog);
        out.0
    }

    /// The header of a manifest file of `found` bytes that starts with
    /// `head`. Checks that this is a manifest this build reads and that its
    /// lengths are within the limits and make this file, so that the rest can
    /// be read into memory.
    pub(super) fn check(head: &[u8], found: u64) -> Result<Self, Damage> {
        // The version comes first: another one's lengths mean nothing here.
        if let Some(start) = head.first_chunk::<16>() {
            let version = u32::from_le_bytes(start[8..12].try_into().unwrap());
            let flags = u32::from_le_bytes(start[12..].try_into().unwrap());
            if start[..8] != MANIFEST_MAGIC {
                return Err(Damage::MAGIC);
            }
            if version != MANIFEST_VERSION || flags & !MANIFEST_METADATA != 0 {
                return Err(Damage::Unsupported { version, flags });
            }
        }
        let shortest = MANIFEST_HEADER_LEN as u64 + 4;
        let header = Self::of(head).ok_or(Damage::Length {
            expected: shortest,
            found,
        })?;
        let max_metadata = if header.flags & MANIFEST_METADATA != 0 {
            MAX_METADATA_LEN as u64
        } else {
            0
        };
        let runs = u64::from(header.runs);
        if header.keyspaces as usize > MAX_KEYSPACES {
            return Err(Damage::KEYSPACES);
        }
        if header.bounds > runs * 2 * crate::block::MAX_KEY_LEN as u64
            || header.metadata > max_metadata
            || header.previous >= header.generation
        {
            return Err(Damage::ORDER);
        }
        let expected = shortest
            + u64::from(header.table)
            + runs * MANIFEST_ENTRY_LEN as u64
            + u64::from(header.tables) * TABLE_ENTRY_LEN as u64
            + u64::from(header.catalog)
            + header.bounds
            + header.metadata;
        if found != expected {
            return Err(Damage::Length { expected, found });
        }
        Ok(header)
    }
}

impl Manifest {
    /// Every data file the generation needs. A run comes once per view of it.
    pub(super) fn files(&self) -> impl Iterator<Item = (Folder, u128)> + '_ {
        let dictionaries = self.keyspaces.iter().flat_map(|space| &space.dictionaries);
        let runs = self.runs.iter().map(|run| run.id);
        let waiting = self.waiting.iter().map(|file| file.id);
        let tables = self.tables.iter().map(|table| table.id);
        (dictionaries.map(|file| (Folder::Dictionaries, file.id.into())))
            .chain(runs.chain(waiting).map(|id| (Folder::Runs, id)))
            .chain(tables.map(|id| (Folder::Tables, id)))
    }

    pub(super) fn encode(&self) -> io::Result<Vec<u8>> {
        // The header needs the lengths of the sections after it.
        let mut out = Encoder(vec![0; MANIFEST_HEADER_LEN]);
        for space in &self.keyspaces {
            out.int(space.id);
            out.int(1);
            out.word(space.active_dictionary);
            out.word(space.prefix_filter.tag());
            out.int(space.dictionaries.len() as u32);
            out.0.push(space.name.len() as u8);
            out.0.extend_from_slice(space.name.as_bytes());
            for file in &space.dictionaries {
                out.word(file.id);
                out.int(file.len);
                out.int(file.sum);
            }
        }
        let table = out.0.len() - MANIFEST_HEADER_LEN;
        let bounds = || self.runs.iter().filter_map(|run| run.bounds.as_ref());
        for run in &self.runs {
            let lengths = |(min, max): &(Vec<u8>, Vec<u8>)| (min.len() as u32, max.len() as u32);
            let (min, max) = run.bounds.as_ref().map_or((0, 0), lengths);
            out.id(run.id);
            out.int(run.keyspace);
            out.int(0);
            out.int(run.bounds.as_ref().map_or(0, |_| RUN_BOUNDS));
            out.word(0);
            out.word(run.row);
            out.word(run.len);
            out.word(run.run_len);
            out.int(run.sum);
            out.int(min);
            out.int(max);
            out.word(run.dictionary);
        }
        for table in &self.tables {
            out.id(table.id);
            out.id(table.cohort);
            out.word(table.from);
            out.word(table.to);
            out.word(table.records);
            out.word(table.len);
            out.int(table.sum);
        }
        let bounds_at = out.0.len();
        for (min, max) in bounds() {
            out.0.extend_from_slice(min);
            out.0.extend_from_slice(max);
        }
        let catalog_at = out.0.len();
        let metadata = self.metadata.as_deref().unwrap_or_default();
        (out.0).reserve_exact(12 + 36 * self.waiting.len() + self.catalog.len() + metadata.len());
        out.count(self.waiting.len());
        for file in &self.waiting {
            out.id(file.id);
            out.word(file.len);
            out.word(file.records);
            out.int(file.sum);
        }
        out.0.extend_from_slice(&self.catalog);
        let metadata_at = out.0.len();
        out.0.extend_from_slice(metadata);
        let int = |n: usize| u32::try_from(n).map_err(|_| io::Error::other("manifest too long"));
        let header = Header {
            flags: (self.metadata.as_ref()).map_or(0, |_| MANIFEST_METADATA),
            generation: self.generation,
            last_seq: self.last_seq,
            records: self.records,
            next_run_id: self.next_run_id,
            previous: self.previous,
            next_keyspace: self.next_keyspace,
            keyspaces: int(self.keyspaces.len())?,
            table: int(table)?,
            runs: int(self.runs.len())?,
            bounds: (catalog_at - bounds_at) as u64,
            metadata: metadata.len() as u64,
            tables: int(self.tables.len())?,
            catalog: int(metadata_at - catalog_at)?,
        };
        out.0[..MANIFEST_HEADER_LEN].copy_from_slice(&header.encode());
        out.int(crc(&[&out.0]));
        Ok(out.0)
    }

    /// Decodes a manifest file and checks every rule that needs no other
    /// file. A commit makes the same checks before it counts.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Damage> {
        let header = Header::check(bytes, bytes.len() as u64)?;
        let (body, sum) = bytes.split_last_chunk::<4>().unwrap();
        if crc(&[body]).to_le_bytes() != *sum {
            return Err(Damage::Checksum);
        }
        let mut rest = &body[MANIFEST_HEADER_LEN..];
        let mut section = |len: usize| Decoder(rest.split_off(..len).expect("a checked length"));
        let mut table = section(header.table as usize);
        let mut runs = section(header.runs as usize * MANIFEST_ENTRY_LEN);
        let mut tables = section(header.tables as usize * TABLE_ENTRY_LEN);
        let mut bounds = section(header.bounds as usize);
        let mut catalog = section(header.catalog as usize);
        let keyspaces = decode_keyspaces(&mut table, &header)?;
        let runs = (0..header.runs)
            .map(|_| decode_run(&mut runs, &mut bounds))
            .collect::<Option<_>>();
        let tables = (0..header.tables)
            .map(|_| decode_table_entry(&mut tables))
            .collect::<Option<_>>();
        let waiting = (0..catalog.count().ok_or(Damage::ORDER)?)
            .map(|_| decode_waiting(&mut catalog))
            .collect::<Option<_>>();
        let manifest = Self {
            generation: header.generation,
            last_seq: header.last_seq,
            records: header.records,
            next_run_id: header.next_run_id,
            previous: header.previous,
            next_keyspace: header.next_keyspace,
            keyspaces,
            metadata: (header.flags & MANIFEST_METADATA != 0).then(|| rest.to_vec()),
            catalog: catalog.0.to_vec(),
            waiting: waiting.ok_or(Damage::ORDER)?,
            runs: runs.ok_or(Damage::ORDER)?,
            tables: tables.ok_or(Damage::ORDER)?,
        };
        if !bounds.0.is_empty() || !manifest.files_agree() || !manifest.tables_adjoin() {
            return Err(Damage::ORDER);
        }
        manifest.runs_belong()?;
        Ok(manifest)
    }

    /// Every file is listed once and has an ID that the counter has given.
    /// Only a run can come more than once, as views of its parts, which agree
    /// on its file.
    fn files_agree(&self) -> bool {
        let mut runs = HashMap::new();
        let views_agree = (self.runs.iter())
            .all(|run| *runs.entry(run.id).or_insert_with(|| run.file()) == run.file());
        let files: HashSet<_> = self.files().collect();
        views_agree
            && files.len() - runs.len() == self.files().count() - self.runs.len()
            && files.iter().all(|&(folder, id)| {
                folder == Folder::Dictionaries || (1..self.next_run_id).contains(&(id as u64))
            })
    }

    /// Each run is of a listed keyspace and dictionary, in the order of the
    /// keyspaces and their rows.
    fn runs_belong(&self) -> Result<(), Damage> {
        for run in &self.runs {
            let found = (self.keyspaces).binary_search_by_key(&run.keyspace, |space| space.id);
            let space = found.map(|at| &self.keyspaces[at]).map_err(|_| {
                Damage::Inconsistent("a run belongs to a keyspace that is not listed")
            })?;
            if run.dictionary != 0 && !space.lists(run.dictionary) {
                return Err(Damage::ORDER);
            }
        }
        (self.runs.is_sorted_by_key(|run| (run.keyspace, run.row)))
            .then_some(())
            .ok_or(Damage::ORDER)
    }

    /// The files of a cohort are in one group, and their ranges of sequence
    /// numbers adjoin and end at the ceiling at most.
    fn tables_adjoin(&self) -> bool {
        let cohorts = || self.tables.chunk_by(|a, b| a.cohort == b.cohort);
        let distinct: HashSet<_> = cohorts().map(|files| files[0].cohort).collect();
        distinct.len() == cohorts().count()
            && cohorts().all(|files| files.windows(2).all(|pair| pair[0].to == pair[1].from))
            && self.tables.iter().all(|table| table.to <= self.last_seq)
    }
}

impl KeyspaceEntry {
    fn lists(&self, dictionary: u64) -> bool {
        self.dictionaries.iter().any(|file| file.id == dictionary)
    }
}

impl RunEntry {
    /// What the views of one run share.
    fn file(&self) -> impl PartialEq + use<> {
        (
            self.dictionary,
            self.keyspace,
            self.len,
            self.run_len,
            self.sum,
        )
    }
}

fn decode_keyspaces(
    input: &mut Decoder<'_>,
    header: &Header,
) -> Result<Vec<KeyspaceEntry>, Damage> {
    let keyspaces: Vec<_> = (0..header.keyspaces)
        .map(|_| decode_keyspace(input))
        .collect::<Option<_>>()
        .ok_or(Damage::KEYSPACES)?;
    if !input.0.is_empty() || !keyspaces.is_sorted_by(|a, b| a.id < b.id) {
        return Err(Damage::KEYSPACES);
    }
    if keyspaces
        .last()
        .is_some_and(|last| last.id >= header.next_keyspace)
    {
        return Err(Damage::Inconsistent(
            "a keyspace ID is not below the next keyspace ID",
        ));
    }
    let names: HashSet<_> = keyspaces.iter().map(|space| &space.name).collect();
    if names.len() != keyspaces.len() {
        return Err(Damage::Inconsistent("two keyspaces share a name"));
    }
    Ok(keyspaces)
}

fn decode_keyspace(input: &mut Decoder<'_>) -> Option<KeyspaceEntry> {
    let id = input.int()?;
    let marker = input.int()?;
    let active_dictionary = input.word()?;
    let prefix_filter = crate::PrefixFilter::from_tag(input.word()?)?;
    let dictionaries = input.int()?;
    let len = usize::from(*input.0.split_off_first()?);
    let name = std::str::from_utf8(input.0.split_off(..len)?).ok()?;
    let entry = KeyspaceEntry {
        active_dictionary,
        prefix_filter,
        dictionaries: (0..dictionaries)
            .map(|_| {
                Some(DictionaryEntry {
                    id: input.word()?,
                    len: input.int()?,
                    sum: input.int()?,
                })
            })
            .collect::<Option<_>>()?,
        id,
        name: name.to_owned(),
    };
    // Dictionary 0 stands for none.
    let known = !entry.lists(0) && (active_dictionary == 0 || entry.lists(active_dictionary));
    (marker == 1 && known && crate::engine::handle::valid_name(name)).then_some(entry)
}

fn decode_run(input: &mut Decoder<'_>, bounds: &mut Decoder<'_>) -> Option<RunEntry> {
    let id = input.id()?;
    let keyspace = input.int()?;
    let zero = input.int()?;
    let flags = input.int()?;
    if zero != 0 || flags & !RUN_BOUNDS != 0 || input.word()? != 0 {
        return None;
    }
    let row = input.word()?;
    let len = input.word()?;
    let run_len = input.word()?;
    let sum = input.int()?;
    let mut bound = || Some(input.int()? as usize);
    let (min, max) = (bound()?, bound()?);
    let dictionary = input.word()?;
    let bounds = if flags & RUN_BOUNDS != 0 {
        let min = bounds.0.split_off(..min)?.to_vec();
        let max = bounds.0.split_off(..max)?.to_vec();
        Some((min, max))
    } else if min + max == 0 {
        None
    } else {
        return None;
    };
    // The largest file: a run's offsets are 32 bits wide.
    let filters = crate::run::MAX_FILTER_BYTES + crate::run::MAX_PREFIX_FILTER_BYTES;
    let rest = len
        .checked_sub(run_len)?
        .checked_sub(RUN_TRAILER_LEN as u64)?;
    if run_len > u64::from(u32::MAX) || rest > filters as u64 {
        return None;
    }
    if bounds.as_ref().is_some_and(|(min, max)| min > max) {
        return None;
    }
    Some(RunEntry {
        dictionary,
        id,
        keyspace,
        row,
        len,
        run_len,
        sum,
        bounds,
    })
}

fn decode_table_entry(input: &mut Decoder<'_>) -> Option<TableEntry> {
    let table = TableEntry {
        id: input.id()?,
        cohort: input.id()?,
        from: input.word()?,
        to: input.word()?,
        records: input.word()?,
        len: input.word()?,
        sum: input.int()?,
    };
    // Each record has a sequence number of its own in `(from, to]`.
    let fits = table.records <= table.to.checked_sub(table.from)?
        && table.len >= min_table_len(table.records);
    (table.cohort != 0 && table.records != 0 && fits).then_some(table)
}

fn decode_waiting(input: &mut Decoder<'_>) -> Option<WaitingEntry> {
    Some(WaitingEntry {
        id: input.id()?,
        len: input.word()?,
        records: input.word()?,
        sum: input.int()?,
    })
}
