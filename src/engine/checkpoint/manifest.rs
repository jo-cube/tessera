//! CURRENT and manifest encoding and decoding.

use super::*;

const CURRENT_MAGIC: [u8; 8] = *b"TSRCUR\0\x02";
pub(super) const CURRENT_LEN: usize = 32;
const MANIFEST_MAGIC: [u8; 8] = *b"TSRCKPT\x01";
pub(super) const MANIFEST_VERSION: u32 = 10;
/// The manifest flag for application metadata, which may be empty.
const MANIFEST_METADATA: u32 = 1;
/// Only checkpoints with more than one active form need range fields.
const MANIFEST_RANGES: u32 = 2;
pub(super) const MANIFEST_HEADER_LEN: usize = 88;

pub(super) fn encode_current(generation: u64, manifest_sum: u64) -> [u8; CURRENT_LEN] {
    let mut bytes = [0; CURRENT_LEN];
    bytes[..8].copy_from_slice(&CURRENT_MAGIC);
    bytes[8..16].copy_from_slice(&generation.to_le_bytes());
    bytes[16..24].copy_from_slice(&manifest_sum.to_le_bytes());
    let sum = checksum(&[&bytes[..24]]);
    bytes[24..].copy_from_slice(&sum.to_le_bytes());
    bytes
}

pub(super) fn decode_current(bytes: &[u8]) -> Result<(u64, u64), Damage> {
    if bytes.len() != CURRENT_LEN {
        return Err(Damage::Length {
            expected: CURRENT_LEN as u64,
            found: bytes.len() as u64,
        });
    }
    if bytes[..8] != CURRENT_MAGIC {
        return Err(Damage::MAGIC);
    }
    if checksum(&[&bytes[..24]]).to_le_bytes() != bytes[24..] {
        return Err(Damage::Checksum);
    }
    Ok((
        u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
    ))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DictionaryEntry {
    pub(super) id: u64,
    pub(super) len: u32,
    pub(super) sum: u64,
}

/// One keyspace of a checkpoint, with the dictionaries its files use.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct KeyspaceEntry {
    pub(super) active_dictionary: u64,
    pub(super) ranges: Option<(u64, Vec<Vec<u8>>)>,
    pub(super) prefix_filter: crate::PrefixFilter,
    pub(super) dictionaries: Vec<DictionaryEntry>,
    pub(super) id: u32,
    pub(super) name: String,
}

/// A physical run. Its views share all these fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct RunEntry {
    pub id: u128,
    pub len: u64,
    pub sum: u64,
    pub keyspace: u32,
    pub dictionary: u64,
    pub run_len: u32,
}

/// A whole packed run or an inclusive slice in a row of its keyspace.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct View {
    pub run: usize,
    pub row: u64,
    pub bounds: Option<(Vec<u8>, Vec<u8>)>,
}

/// A waiting key stream (positive record count) or value backing (zero).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct WaitingEntry {
    pub id: u128,
    pub len: u64,
    pub records: u64,
    pub sum: u64,
}

/// Manifest version 10. Integers are little-endian.
///
/// | Offset | Field |
/// | --- | --- |
/// | 0 | magic `TSRCKPT\x01`, version and flags (bit 0 for metadata, bit 1 for ranges), `u32` each |
/// | 16 | generation, ceiling, packed and waiting records, next file counter, previous generation, `u64` each |
/// | 56 | next keyspace ID, keyspace count, keyspace bytes, file count, `u32` each |
/// | 72 | bytes of files and views `u64`, catalog and metadata bytes `u32` each |
/// | 88 | keyspaces by ID `u32`, active dictionary and prefix tag `u64`, name length `u8` and name |
/// | | with bit 1, each name is followed by a cut count (u32). If nonzero, the other dictionary (u64) and increasing keys (length u64 and bytes) follow |
/// | | one entry per file with kind `u8`, ID `u128`, length `u64`, XXH64 and the fields below |
/// | | packed views in row order until the catalog. Run ordinal `u32`, row `u64`, bounds present `u8`, then optional min and max (length `u64` and bytes) |
/// | | catalog, metadata and XXH64 of everything before it |
///
/// File kinds carry only what their readers need. Packed runs (1) have
/// keyspace `u32`, dictionary `u64` and payload length `u32`. Dictionaries (2)
/// have their keyspace `u32`. Waiting files (3) have a record count `u64`,
/// zero for value pages. Pages precede keys. Tables (4) have cohort `u128`,
/// from, to and record count `u64` each, in adjoining ranges per cohort.
/// A table's sum is the one at its end. Other sums cover the entire file.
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
    pub(super) views: Vec<View>,
    pub(super) tables: Vec<TableEntry>,
}

const PACKED: u8 = 1;
const DICTIONARY: u8 = 2;
const WAITING: u8 = 3;
const TABLE: u8 = 4;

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
    files: u32,
    directory: u64,
    pub(super) catalog: u32,
    pub(super) metadata: u32,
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
            files: input.int()?,
            directory: input.word()?,
            catalog: input.int()?,
            metadata: input.int()?,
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
        out.int(self.files);
        out.word(self.directory);
        out.int(self.catalog);
        out.int(self.metadata);
        out.0
    }

    /// The header of a manifest file of `found` bytes that starts with
    /// `head`. Checks that this is a manifest this build reads and that its
    /// lengths are within the limits and make this file, so that the rest can
    /// be read into memory.
    pub(super) fn check(head: &[u8], found: u64) -> Result<Self, Damage> {
        // The version comes first: another one's lengths mean nothing here.
        if let Some(start) = head.first_chunk::<12>() {
            let version = u32::from_le_bytes(start[8..12].try_into().unwrap());
            if start[..8] != MANIFEST_MAGIC {
                return Err(Damage::MAGIC);
            }
            if version != MANIFEST_VERSION {
                return Err(Damage::Unsupported(version));
            }
        }
        let shortest = MANIFEST_HEADER_LEN as u64 + 8;
        let header = Self::of(head).ok_or(Damage::Length {
            expected: shortest,
            found,
        })?;
        if header.flags & !(MANIFEST_METADATA | MANIFEST_RANGES) != 0 {
            return Err(Damage::Flags(header.flags));
        }
        let max_metadata = if header.flags & MANIFEST_METADATA != 0 {
            MAX_METADATA_LEN as u64
        } else {
            0
        };
        if header.keyspaces as usize > MAX_KEYSPACES {
            return Err(Damage::KEYSPACES);
        }
        if u64::from(header.metadata) > max_metadata
            || header.previous >= header.generation
            || header.last_seq > Clock::MAX
        {
            return Err(Damage::ORDER);
        }
        let expected = (shortest
            + u64::from(header.table)
            + u64::from(header.catalog)
            + u64::from(header.metadata))
        .checked_add(header.directory)
        .ok_or(Damage::ORDER)?;
        if found != expected {
            return Err(Damage::Length { expected, found });
        }
        Ok(header)
    }
}

/// The trailing XXH64 of an encoded or checked manifest.
pub(super) fn manifest_sum(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(*bytes.last_chunk().expect("manifest checksum"))
}

impl Manifest {
    /// File IDs in the shared directory. Dictionary names have 16 digits,
    /// all other files share the 32-digit namespace.
    pub(super) fn files(&self) -> impl Iterator<Item = FileId> + '_ {
        let dictionaries = self.keyspaces.iter().flat_map(|s| &s.dictionaries);
        let runs = self.runs.iter().map(|e| e.id);
        let waiting = self.waiting.iter().map(|e| e.id);
        let tables = self.tables.iter().map(|e| e.id);
        dictionaries
            .map(|d| FileId::Dictionary(d.id))
            .chain(runs.chain(waiting).chain(tables).map(FileId::Data))
    }

    pub(super) fn encode(&self) -> io::Result<Vec<u8>> {
        let int = |n: usize| u32::try_from(n).map_err(|_| io::Error::other("manifest too long"));
        let mut out = Encoder(vec![0; MANIFEST_HEADER_LEN]);
        let ranges = self.keyspaces.iter().any(|s| s.ranges.is_some());
        for space in &self.keyspaces {
            out.int(space.id);
            out.word(space.active_dictionary);
            out.word(space.prefix_filter.tag());
            out.0.push(space.name.len() as u8);
            out.0.extend_from_slice(space.name.as_bytes());
            if let Some((other, cuts)) = &space.ranges {
                out.int(int(cuts.len())?);
                out.word(*other);
                for cut in cuts {
                    out.bytes(cut);
                }
            } else if ranges {
                out.int(0);
            }
        }
        let start = out.0.len();
        let mut count = 0;
        let mut file = |out: &mut Encoder, kind, id, len, sum| {
            count += 1;
            out.0.push(kind);
            out.id(id);
            out.word(len);
            out.word(sum);
        };
        for r in &self.runs {
            file(&mut out, PACKED, r.id, r.len, r.sum);
            out.int(r.keyspace);
            out.word(r.dictionary);
            out.int(r.run_len);
        }
        for space in &self.keyspaces {
            for d in &space.dictionaries {
                file(&mut out, DICTIONARY, d.id.into(), d.len.into(), d.sum);
                out.int(space.id);
            }
        }
        for w in &self.waiting {
            file(&mut out, WAITING, w.id, w.len, w.sum);
            out.word(w.records);
        }
        for t in &self.tables {
            file(&mut out, TABLE, t.id, t.len, t.sum);
            out.id(t.cohort);
            out.word(t.from);
            out.word(t.to);
            out.word(t.records);
        }
        for view in &self.views {
            out.int(int(view.run)?);
            out.word(view.row);
            out.0.push(u8::from(view.bounds.is_some()));
            if let Some((min, max)) = &view.bounds {
                out.bytes(min);
                out.bytes(max);
            }
        }
        let metadata = self.metadata.as_deref().unwrap_or_default();
        let header = Header {
            flags: self.metadata.as_ref().map_or(0, |_| MANIFEST_METADATA)
                | (u32::from(ranges) * MANIFEST_RANGES),
            generation: self.generation,
            last_seq: self.last_seq,
            records: self.records,
            next_run_id: self.next_run_id,
            previous: self.previous,
            next_keyspace: self.next_keyspace,
            keyspaces: int(self.keyspaces.len())?,
            table: int(start - MANIFEST_HEADER_LEN)?,
            files: int(count)?,
            directory: (out.0.len() - start) as u64,
            metadata: int(metadata.len())?,
            catalog: int(self.catalog.len())?,
        };
        out.0[..MANIFEST_HEADER_LEN].copy_from_slice(&header.encode());
        out.0.extend_from_slice(&self.catalog);
        out.0.extend_from_slice(metadata);
        out.word(checksum(&[&out.0]));
        Ok(out.0)
    }

    /// Partition the file list by reader. Each packed file is read once,
    /// in order of first use, however many views refer to it.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Damage> {
        let header = Header::check(bytes, bytes.len() as u64)?;
        let (body, sum) = bytes.split_last_chunk::<8>().unwrap();
        if checksum(&[body]).to_le_bytes() != *sum {
            return Err(Damage::Checksum);
        }
        let mut rest = &body[MANIFEST_HEADER_LEN..];
        let mut section = |len: usize| Decoder(rest.split_off(..len).expect("a checked length"));
        let keyspaces = decode_keyspaces(&mut section(header.table as usize), &header)?;
        let mut directory = section(header.directory as usize);
        let catalog = section(header.catalog as usize).0.to_vec();
        let mut manifest = Self {
            generation: header.generation,
            last_seq: header.last_seq,
            records: header.records,
            next_run_id: header.next_run_id,
            previous: header.previous,
            next_keyspace: header.next_keyspace,
            keyspaces,
            metadata: (header.flags & MANIFEST_METADATA != 0).then(|| rest.to_vec()),
            catalog,
            waiting: vec![],
            runs: vec![],
            views: vec![],
            tables: vec![],
        };
        for _ in 0..header.files {
            manifest.read_file(&mut directory).ok_or(Damage::ORDER)?;
        }
        manifest.check_files()?;
        manifest.read_views(directory)?;
        Ok(manifest)
    }

    fn check_files(&self) -> Result<(), Damage> {
        let mut ids = HashSet::new();
        if self.next_run_id == 0
            || !self.files().all(|file| {
                ids.insert(file)
                    && match file {
                        FileId::Data(id) => (1..self.next_run_id).contains(&(id as u64)),
                        FileId::Dictionary(_) => true,
                    }
            })
            || !self.tables_adjoin()
        {
            return Err(Damage::ORDER);
        }
        for space in &self.keyspaces {
            if space.lists(0)
                || (space.active_dictionary != 0 && !space.lists(space.active_dictionary))
                || space.ranges.as_ref().is_some_and(|(id, _)| {
                    *id == space.active_dictionary || (*id != 0 && !space.lists(*id))
                })
            {
                return Err(Damage::KEYSPACES);
            }
        }
        for run in &self.runs {
            let at = self
                .keyspaces
                .binary_search_by_key(&run.keyspace, |s| s.id)
                .map_err(|_| {
                    Damage::Inconsistent("a run belongs to a keyspace that is not listed")
                })?;
            if run.dictionary != 0 && !self.keyspaces[at].lists(run.dictionary) {
                return Err(Damage::ORDER);
            }
        }
        Ok(())
    }

    fn read_views(&mut self, mut directory: Decoder<'_>) -> Result<(), Damage> {
        // The first use of each file consumes the next parallel read result.
        let mut next = 0;
        let mut previous = None;
        while !directory.0.is_empty() {
            let view = View::read(&mut directory).ok_or(Damage::ORDER)?;
            let run = self.runs.get(view.run).ok_or(Damage::ORDER)?;
            let position = (run.keyspace, view.row);
            if view.run > next || previous.is_some_and(|p| p > position) {
                return Err(Damage::ORDER);
            }
            next += usize::from(view.run == next);
            previous = Some(position);
            self.views.push(view);
        }
        if next != self.runs.len() {
            return Err(Damage::ORDER);
        }
        Ok(())
    }

    fn read_file(&mut self, input: &mut Decoder<'_>) -> Option<()> {
        let kind = *input.0.split_off_first()?;
        let id = input.id()?;
        let len = input.word()?;
        let sum = input.word()?;
        match kind {
            PACKED => {
                let keyspace = input.int()?;
                let dictionary = input.word()?;
                let run_len = input.int()?;
                let filters = len.checked_sub(u64::from(run_len) + RUN_TRAILER_LEN as u64)?;
                if filters
                    > (crate::run::MAX_FILTER_BYTES + crate::run::MAX_PREFIX_FILTER_BYTES) as u64
                {
                    return None;
                }
                self.runs.push(RunEntry {
                    id,
                    len,
                    sum,
                    keyspace,
                    dictionary,
                    run_len,
                });
            }
            DICTIONARY => {
                if len > (2 * crate::run::MAX_DICTIONARY + DICTIONARY_OVERHEAD) as u64 {
                    return None;
                }
                let space = input.int()?;
                let at = self.keyspaces.binary_search_by_key(&space, |s| s.id).ok()?;
                self.keyspaces[at].dictionaries.push(DictionaryEntry {
                    id: id.try_into().ok()?,
                    len: len.try_into().ok()?,
                    sum,
                });
            }
            WAITING => self.waiting.push(WaitingEntry {
                id,
                len,
                sum,
                records: input.word()?,
            }),
            TABLE => {
                let table = TableEntry {
                    id,
                    len,
                    sum,
                    cohort: input.id()?,
                    from: input.word()?,
                    to: input.word()?,
                    records: input.word()?,
                };
                if table.cohort == 0
                    || table.records == 0
                    || table.records > table.to.checked_sub(table.from)?
                    || len < min_table_len(table.records)
                {
                    return None;
                }
                self.tables.push(table);
            }
            _ => return None,
        }
        Some(())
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

impl View {
    fn read(input: &mut Decoder<'_>) -> Option<Self> {
        let run = input.int()? as usize;
        let row = input.word()?;
        let bounds = match input.0.split_off_first()? {
            0 => None,
            1 => {
                let min = input.key()?;
                let max = input.key()?;
                if min > max {
                    return None;
                }
                Some((min, max))
            }
            _ => return None,
        };
        Some(Self { run, row, bounds })
    }
}

fn decode_keyspaces(
    input: &mut Decoder<'_>,
    header: &Header,
) -> Result<Vec<KeyspaceEntry>, Damage> {
    let keyspaces: Vec<_> = (0..header.keyspaces)
        .map(|_| decode_keyspace(input, header.flags))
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

fn decode_keyspace(input: &mut Decoder<'_>, flags: u32) -> Option<KeyspaceEntry> {
    let id = input.int()?;
    let active_dictionary = input.word()?;
    let prefix_filter = crate::PrefixFilter::from_tag(input.word()?)?;
    let len = usize::from(*input.0.split_off_first()?);
    let name = std::str::from_utf8(input.0.split_off(..len)?).ok()?;
    let ranges = if flags & MANIFEST_RANGES != 0
        && let n @ 1.. = input.int()?
    {
        let other = input.word()?;
        let mut cuts = Vec::new();
        for _ in 0..n {
            let key = input.key()?;
            if key.is_empty() || cuts.last().is_some_and(|prev| prev >= &key) {
                return None;
            }
            cuts.push(key);
        }
        Some((other, cuts))
    } else {
        None
    };
    crate::engine::handle::valid_name(name).then(|| KeyspaceEntry {
        ranges,
        active_dictionary,
        prefix_filter,
        dictionaries: Vec::new(),
        id,
        name: name.to_owned(),
    })
}
