//! Mutate real checkpoint files, then exercise both validation and recovery.
use super::tests::{committed, manifest, select, write_manifest};
use super::*;
use crate::block::Value;
use crate::engine::{Compression, Engine, ErrorKind};
use crate::run::ReadWorkspace;
use crate::test_support::{Rng, Scratch, campaign_seed, mutate};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

/// Every record of the engine's keyspace, whatever its recovered name,
/// checked against point reads.
fn contents(engine: &Engine) -> Model {
    let Some(name) = engine.keyspaces().pop() else {
        return Model::new();
    };
    let ks = engine.keyspace(&name).unwrap();
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.range(&ks, ..);
    let mut records = Model::new();
    while let Some((key, value)) = scan.next().unwrap() {
        assert!(records.len() < 128, "unbounded scan");
        assert!(records.insert(key.to_vec(), value.to_vec()).is_none());
    }
    drop(scan);
    for key in records
        .keys()
        .cloned()
        .chain((0..40u32).map(|key| key.to_be_bytes().to_vec()))
    {
        let expected = records.get(&key).map(Vec::as_slice);
        assert_eq!(reader.get(&ks, &key).unwrap(), expected);
    }
    records
}

fn run_fields(bytes: &[u8]) -> Vec<(usize, usize)> {
    let footer = bytes.len() - 40;
    let mut fields = vec![
        (footer, 4),
        (footer + 4, 8),
        (footer + 12, 4),
        (footer + 16, 4),
        (footer + 20, 8),
        (footer + 28, 4),
    ];
    let table = u32::from_le_bytes(bytes[footer..footer + 4].try_into().unwrap()) as usize;
    let count = u32::from_le_bytes(bytes[footer + 12..footer + 16].try_into().unwrap()) as usize;
    for index in 0..count {
        let at = table + index * 8;
        fields.extend([(at, 4), (at + 4, 4)]);
        let frame = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        fields.push((frame + 4, 4));
    }
    fields
}

/// Accepted bytes must give identical cursor and point-lookup results, with
/// ordered records and matching counts. No declared count
/// controls a test allocation or an unbounded traversal.
fn validate_run(bytes: &[u8]) {
    let run = match Run::recover(bytes) {
        Ok(run) => run,
        Err(error) => {
            let _: CorruptRun = error;
            return;
        }
    };
    let mut workspace = ReadWorkspace::new();
    let mut lookups = crate::run::LookupWorkspace::default();
    let mut cursor = run.cursor(&mut workspace);
    let mut records = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        assert!(records.len() < 128, "unbounded run traversal");
        let value = match record.value {
            Value::Bytes(v) => Some(v.to_vec()),
            Value::Tombstone => None,
        };
        records.push((record.key.to_vec(), value));
    }
    assert_eq!(records.len(), run.len());
    for pair in records.windows(2) {
        assert!(pair[0].0 < pair[1].0);
    }
    for (key, value) in &records {
        let found = run.get(key, &mut lookups).unwrap().unwrap();
        assert_eq!(
            found,
            value.as_deref().map_or(Value::Tombstone, Value::Bytes)
        );
    }
}

/// A table file's header IDs and range, its first record's lengths and
/// sequence, and its record count.
fn table_fields(bytes: &[u8]) -> Vec<(usize, usize)> {
    let mut fields = vec![(8, 8), (24, 8), (40, 8), (48, 8), (bytes.len() - 16, 8)];
    if bytes[59] & 0x40 != 0 {
        fields.extend([(56, 2), (58, 2), (60, 4)]);
    } else {
        fields.extend([(56, 4), (60, 4), (64, 8)]);
    }
    fields
}

fn reseal(bytes: &mut [u8]) {
    let body = bytes.len() - 8;
    let sum = checksum(&[&bytes[..body]]);
    bytes[body..].copy_from_slice(&sum.to_le_bytes());
}

// Use the valid seed's boundaries so broken offsets cannot guide this helper.
fn reseal_run(bytes: &mut [u8], original: &[u8]) {
    let crc = |parts: &[&[u8]]| {
        let mut hasher = crc32fast::Hasher::new();
        for part in parts {
            hasher.update(part);
        }
        hasher.finalize()
    };
    let footer = original.len() - 40;
    let u32_at = |at| u32::from_le_bytes(original[at..at + 4].try_into().unwrap()) as usize;
    let table = u32_at(footer);
    let count = u32_at(footer + 12);
    for i in 0..count {
        let start = u32_at(table + i * 8);
        let end = if i + 1 == count {
            table
        } else {
            u32_at(table + (i + 1) * 8)
        };
        let sum = crc(&[&bytes[start..start + 4], &bytes[start + 8..end]]);
        bytes[start + 4..start + 8].copy_from_slice(&sum.to_le_bytes());
    }
    let sum = crc(&[&bytes[footer + 20..footer + 28], &bytes[table..footer]]);
    bytes[footer + 28..footer + 32].copy_from_slice(&sum.to_le_bytes());
}

/// The mutation stream's fixed seed. In the long campaign it derives from
/// `TESSERA_TEST_SEED` when that is set.
const MUTATION_SEED: u64 = 0x6861_7264_656e_696e;

/// Truncates and reseals checkpoint files at lengths around their header,
/// record and trailer boundaries, asserting that recovery never panics and
/// rejects every damaged shape as corruption.
fn boundary_lengths(
    scratch: &Scratch,
    options: Options,
    manifest_path: &Path,
    original_manifest: &[u8],
    manifest: &Manifest,
) {
    let run = &manifest.runs[0];
    let run_path = FileId::Data(run.id).path(&scratch.0);
    let run_original = fs::read(&run_path).unwrap();
    let table = &manifest.tables[0];
    let table_path = FileId::Data(table.id).path(&scratch.0);
    let table_original = fs::read(&table_path).unwrap();

    let check = |path: &Path, original: &[u8], bytes: &[u8], manifest_bytes: &[u8]| {
        fs::write(path, bytes).unwrap();
        write_manifest(&scratch.0, manifest.generation, manifest_bytes);
        let result = catch_unwind(AssertUnwindSafe(|| Engine::open(&scratch.0, options)));
        fs::write(path, original).unwrap();
        write_manifest(&scratch.0, manifest.generation, original_manifest);
        let error = match result.expect("boundary-length recovery panicked") {
            Ok(engine) => {
                let _ = engine.close();
                panic!("boundary-length recovery accepted {} bytes", bytes.len());
            }
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::Corruption, "{error:?}");
    };

    // Manifest lengths across the header and checksum boundary.
    for len in 0..=MANIFEST_HEADER_LEN + 8 {
        if len == original_manifest.len() {
            continue;
        }
        let mut bytes = original_manifest[..len.min(original_manifest.len())].to_vec();
        if bytes.len() >= 8 {
            reseal(&mut bytes);
        }
        check(manifest_path, original_manifest, &bytes, &bytes);
    }

    // Run file lengths across the 12-byte filter trailer boundary.
    for len in 0..=20 {
        let bytes = vec![0; len];
        let mut updated = Manifest::decode(original_manifest).unwrap();
        updated.runs[0].len = len as u64;
        updated.runs[0].run_len = 0;
        updated.runs[0].sum = checksum(&[&bytes]);
        let manifest_bytes = updated.encode().unwrap();
        check(&run_path, &run_original, &bytes, &manifest_bytes);
    }

    // Table file lengths across header (56), trailer (16) and record-header (8 and 16) boundaries.
    for len in 0..=96 {
        if len == table_original.len() {
            continue;
        }
        let mut bytes = table_original[..len.min(table_original.len())].to_vec();
        bytes.resize(len, 0);
        if bytes.len() >= 16 {
            let count_at = bytes.len() - 16;
            bytes[count_at..count_at + 8].copy_from_slice(&0u64.to_le_bytes());
            reseal(&mut bytes);
        }
        let mut updated = Manifest::decode(original_manifest).unwrap();
        updated.tables[0].len = len as u64;
        updated.tables[0].records = 0;
        updated.tables[0].sum = if bytes.len() >= 8 {
            checksum(&[&bytes[..bytes.len() - 8]])
        } else {
            checksum(&[&bytes])
        };
        let manifest_bytes = updated.encode().unwrap();
        check(&table_path, &table_original, &bytes, &manifest_bytes);
    }
}

fn mutations(iterations: usize, seed: u64) {
    let mut rng = Rng(seed);
    // Repaired changes that got past every checksum, for each kind of file.
    let mut judged = [0; 4];
    // Changed frames of a run that were accepted, so their checksum was right.
    let mut accepted_frames = 0;
    for compression in [
        Compression::Uncompressed,
        Compression::Zstd,
        Compression::ZstdFastDecode,
    ] {
        for filters in [true, false] {
            let scratch = Scratch::new("mutation");
            let options = Options {
                compression,
                // Each seeded round fits one table, so worker scheduling
                // cannot change how tables are grouped into checkpoint runs.
                memtable_size: 64 << 10,
                target_run_len: 2048,
                ..Options::default()
            };
            let engine = Engine::in_memory(options).unwrap();
            for round in 0..3u8 {
                for key in 0..32u32 {
                    if round == 2 && key % 5 == 0 {
                        engine.ks().delete(&key.to_be_bytes()).unwrap();
                    } else {
                        engine.ks().put(&key.to_be_bytes(), &[round; 96]).unwrap();
                    }
                }
                engine.flush().unwrap();
            }
            // Unflushed records, which the checkpoint keeps in a table file.
            for key in 30..40u32 {
                engine.ks().put(&key.to_be_bytes(), &[3; 24]).unwrap();
            }
            engine.ks().delete(&4u32.to_be_bytes()).unwrap();
            engine.wait_for_compaction().unwrap();
            if filters {
                // An upper stripe retains whole-key filters.
                let mut batch = crate::WriteBatch::new();
                for key in 16..30u32 {
                    batch.put(&engine.ks(), &key.to_be_bytes(), &[4; 96]);
                }
                engine.ingest_sorted(&batch).unwrap();
            }
            let expected = contents(&engine);
            engine.checkpoint_to(&scratch.0).unwrap();
            engine.close().unwrap();
            let (manifest_path, mut manifest) = committed(&scratch.0);
            // Namespace randomness must not change mutated bytes or checksums.
            // Keep the engine's run bytes and all other manifest fields, only
            // renaming IDs to stable fixture-local values.
            for (index, entry) in manifest.runs.iter_mut().enumerate() {
                let id = index as u128 + 1;
                fs::rename(
                    FileId::Data(entry.id).path(&scratch.0),
                    FileId::Data(id).path(&scratch.0),
                )
                .unwrap();
                entry.id = id;
            }
            // Table files carry their ID, so a renamed one is resealed.
            for (index, entry) in manifest.tables.iter_mut().enumerate() {
                let id = (manifest.runs.len() + index) as u128 + 1;
                let old = FileId::Data(entry.id).path(&scratch.0);
                let mut bytes = fs::read(&old).unwrap();
                bytes[8..24].copy_from_slice(&id.to_le_bytes());
                reseal(&mut bytes);
                fs::remove_file(old).unwrap();
                fs::write(FileId::Data(id).path(&scratch.0), &bytes).unwrap();
                entry.id = id;
                // A table's entry holds the XXH64 its file ends with.
                entry.sum = checksum(&[&bytes[..bytes.len() - 8]]);
            }
            if manifest.waiting.is_empty() {
                manifest.next_run_id = (manifest.runs.len() + manifest.tables.len()) as u64 + 1;
            }
            select(&scratch.0, &manifest);
            assert!(!manifest.runs.is_empty() && !manifest.tables.is_empty());
            assert_eq!(
                manifest
                    .runs
                    .iter()
                    .any(|r| r.len > u64::from(r.run_len) + 12),
                filters
            );
            let current_path = scratch.0.join(CURRENT);
            let current = fs::read(&current_path).unwrap();
            let original_manifest = fs::read(&manifest_path).unwrap();
            let mut manifest_fields = vec![
                (8, 4),
                (12, 4),
                (16, 8),
                (24, 8),
                (32, 8),
                (40, 8),
                (48, 8),
                (56, 4),
                (60, 4),
                (64, 4),
                (68, 4),
                (72, 8),
                (80, 4),
                (84, 4),
                (MANIFEST_HEADER_LEN, 4),
                (MANIFEST_HEADER_LEN + 4, 8),
                (MANIFEST_HEADER_LEN + 12, 8),
                (MANIFEST_HEADER_LEN + 20, 1),
            ];
            // Walk the file kinds in this fixture, then its whole-run views.
            let mut at = MANIFEST_HEADER_LEN + KEYSPACE_ENTRY_LEN + "test".len();
            for _ in 0..manifest.runs.len() + manifest.waiting.len() + manifest.tables.len() {
                let widths: &[usize] = match original_manifest[at] {
                    1 => &[4, 8, 4],
                    3 => &[8],
                    4 => &[8, 8, 8, 8, 8],
                    _ => unreachable!(),
                };
                for &n in [1, 8, 8, 8, 8].iter().chain(widths) {
                    manifest_fields.push((at, n));
                    at += n;
                }
            }
            for view in &manifest.views {
                assert!(view.bounds.is_none());
                manifest_fields.extend([(at, 4), (at + 4, 8), (at + 12, 1)]);
                at += 13;
            }
            for iteration in 0..iterations {
                let entry = &manifest.runs[rng.below(manifest.runs.len())];
                let run_path = FileId::Data(entry.id).path(&scratch.0);
                let run_file = fs::read(&run_path).unwrap();
                let run_len = entry.run_len as usize;
                // Raw validators are exercised even when outer file checksums
                // would prevent recovery from reaching the run decoder.
                let filters = crate::run::PersistedFilters {
                    keys: &[],
                    prefix: &[],
                    tag: 0,
                };
                let run = Run::open_checkpoint(
                    run_file[..run_len].to_vec(),
                    filters,
                    &ChunkPool::new(0),
                    None,
                )
                .unwrap();
                let original_run = run.as_bytes();
                let frames = &run_file[..run.frame_bytes()];
                let mut raw = mutate(
                    &original_run,
                    &run_fields(&original_run),
                    iteration,
                    &mut rng,
                );
                if iteration % 2 == 0 && raw.len() == original_run.len() {
                    reseal_run(&mut raw, &original_run);
                }
                validate_run(&raw);
                let table = &manifest.tables[rng.below(manifest.tables.len())];
                let table_path = FileId::Data(table.id).path(&scratch.0);
                let table_file = fs::read(&table_path).unwrap();
                let (path, original, fields) = match iteration % 4 {
                    0 => (&current_path, &current, vec![(8, 8)]),
                    1 => (&manifest_path, &original_manifest, manifest_fields.clone()),
                    2 => (
                        &run_path,
                        &run_file,
                        vec![(4, 4), (frames.len(), 1), (run_len - 4, 4)],
                    ),
                    _ => (&table_path, &table_file, table_fields(&table_file)),
                };
                let mut mutated = mutate(original, &fields, iteration, &mut rng);
                if mutated == *original {
                    continue;
                }
                // Repair half of each file's same-sized mutations, reaching
                // semantic checks as well as the outer file integrity checks.
                // The file follows `iteration % 4`, so the repair follows
                // the next bit.
                let resealed = iteration / 4 % 2 == 0 && mutated.len() == original.len();
                if resealed && path != &run_path {
                    reseal(&mut mutated);
                }
                if resealed && path == &table_path {
                    let mut updated = Manifest::decode(&original_manifest).unwrap();
                    let entry = updated
                        .tables
                        .iter_mut()
                        .find(|t| t.id == table.id)
                        .unwrap();
                    entry.sum = checksum(&[&mutated[..mutated.len() - 8]]);
                    select(&scratch.0, &updated);
                }
                if resealed && path == &run_path {
                    let mut repaired = original_run.clone();
                    repaired[..frames.len()].copy_from_slice(&mutated[..frames.len()]);
                    reseal_run(&mut repaired, &original_run);
                    mutated[..frames.len()].copy_from_slice(&repaired[..frames.len()]);
                    let mut updated = Manifest::decode(&original_manifest).unwrap();
                    updated
                        .runs
                        .iter_mut()
                        .find(|r| r.id == entry.id)
                        .unwrap()
                        .sum = checksum(&[&mutated]);
                    select(&scratch.0, &updated);
                }
                if path == &manifest_path && resealed {
                    write_manifest(&scratch.0, manifest.generation, &mutated);
                } else {
                    fs::write(path, &mutated).unwrap();
                }
                let in_frames = path == &run_path && !mutated.starts_with(frames);
                let result = catch_unwind(AssertUnwindSafe(|| Engine::open(&scratch.0, options)));
                fs::write(path, original).unwrap();
                write_manifest(&scratch.0, manifest.generation, &original_manifest);
                match result.expect("mutated recovery panicked") {
                    Ok(recovered) => {
                        let actual = contents(&recovered);
                        // Checksum-preserving metadata changes may change the ceiling
                        // or ordering, but all read paths must still agree.
                        if !resealed {
                            assert_eq!(actual, expected);
                            panic!("changed checkpoint accepted without checksum repair");
                        }
                        recovered.close().unwrap();
                        judged[iteration % 4] += 1;
                        accepted_frames += usize::from(in_frames);
                    }
                    Err(error) => {
                        assert_eq!(error.kind(), ErrorKind::Corruption, "{error:?}");
                        let judges = resealed && !error.to_string().contains("checksum");
                        judged[iteration % 4] += usize::from(judges);
                    }
                }
            }
            let recovered = Engine::open(&scratch.0, options).unwrap();
            assert_eq!(contents(&recovered), expected);
            recovered.close().unwrap();
            if compression == Compression::Uncompressed && filters {
                boundary_lengths(
                    &scratch,
                    options,
                    &manifest_path,
                    &original_manifest,
                    &manifest,
                );
            }
        }
    }
    assert!(judged.iter().all(|&n| n > 0), "seed {seed}: {judged:?}");
    assert!(accepted_frames > 0, "seed {seed}");
}

#[test]
fn bounded_checkpoint_mutations() {
    mutations(300, MUTATION_SEED);
}

#[test]
#[ignore = "long deterministic checkpoint mutation campaign"]
fn long_checkpoint_mutations() {
    mutations(10_000, campaign_seed(MUTATION_SEED));
}

/// The fixed part of a keyspace table entry.
const KEYSPACE_ENTRY_LEN: usize = 21;

/// The message of [`Damage::ORDER`].
const ORDER: &str = "inconsistent file IDs, row order or catalog contents";

/// The message of [`Damage::KEYSPACES`].
const KEYSPACES: &str = "malformed keyspace table";

const TABLE: &str = "invalid table file";

/// A checkpoint that opens. Damage to it comes with sums that match.
struct Saved {
    scratch: Scratch,
    manifest: Manifest,
}

impl Saved {
    fn new(name: &str, engine: Engine) -> Self {
        let scratch = Scratch::new(name);
        engine.checkpoint_to(&scratch.0).unwrap();
        engine.close().unwrap();
        let engine = Engine::open(&scratch.0, Options::default()).unwrap();
        engine.close().unwrap();
        let manifest = manifest(&scratch.0);
        Self { scratch, manifest }
    }

    /// Of keyspaces "a", "b" and "c", where "b" was dropped and created again
    /// so that its ID is 3 and the next ID is 4, with one run each and a table
    /// file of four records of "a".
    fn keyspaces(name: &str) -> Self {
        let options = Options {
            partitions: Some(1),
            ..Options::default()
        };
        let engine = Engine::in_memory(options).unwrap();
        let put = |space: &str, key: &[u8], value: &[u8]| {
            let ks = engine.keyspace(space).unwrap();
            ks.put(key, value).unwrap();
        };
        for space in ["a", "b", "c"] {
            put(space, b"k", space.as_bytes());
        }
        engine.drop_keyspace("b").unwrap();
        put("b", b"k", b"b2");
        engine.flush().unwrap();
        for key in 0..4u32 {
            put("a", &key.to_be_bytes(), b"table");
        }
        let saved = Self::new(name, engine);
        let manifest = &saved.manifest;
        let spaces = manifest.keyspaces.iter();
        let ids: Vec<_> = spaces.map(|space| (space.id, &*space.name)).collect();
        assert_eq!(ids, [(0, "a"), (2, "c"), (3, "b")]);
        assert_eq!(manifest.next_keyspace, 4);
        assert_eq!(manifest.runs.len(), 3);
        assert_eq!(manifest.tables.len(), 1);
        assert_eq!(manifest.tables[0].records, 4);
        saved
    }

    /// The manifest with some fields changed.
    fn with(&self, change: impl FnOnce(&mut Manifest)) -> Vec<u8> {
        let mut copy = Manifest::decode(&self.manifest.encode().unwrap()).unwrap();
        change(&mut copy);
        copy.encode().unwrap()
    }

    /// The manifest with some bytes changed.
    fn with_bytes(&self, change: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut bytes = self.manifest.encode().unwrap();
        change(&mut bytes);
        reseal(&mut bytes);
        bytes
    }

    /// Opening with `files` in place of the saved ones fails as corruption
    /// for the reason `message` and changes no file.
    fn refuses(&self, files: &[(PathBuf, Vec<u8>)], message: &str) {
        let dir = &self.scratch.0;
        let originals: Vec<_> = (files.iter())
            .map(|(path, _)| fs::read(path).unwrap())
            .collect();
        let replace = |path: &Path, bytes: &[u8]| {
            if path.ends_with(MANIFEST) {
                write_manifest(dir, self.manifest.generation, bytes);
            } else {
                fs::write(path, bytes).unwrap();
            }
        };
        for (path, bytes) in files {
            replace(path, bytes);
        }
        let before = super::tests::files(dir);
        let result = catch_unwind(AssertUnwindSafe(|| Engine::open(dir, Options::default())));
        assert_eq!(before, super::tests::files(dir), "recovery changed files");
        for ((path, _), original) in files.iter().zip(originals) {
            replace(path, &original);
        }
        let error = match result.expect("recovery panicked") {
            Ok(_) => panic!("recovery accepted {message}"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
        assert!(error.to_string().contains(message), "{error}");
    }

    fn refuses_manifest(&self, bytes: Vec<u8>, message: &str) {
        let (path, _) = committed(&self.scratch.0);
        self.refuses(&[(path, bytes)], message);
    }

    fn run(&self) -> (PathBuf, Vec<u8>) {
        let path = FileId::Data(self.manifest.runs[0].id).path(&self.scratch.0);
        let bytes = fs::read(&path).unwrap();
        (path, bytes)
    }

    /// Refuses `bytes`, of which `run_len` are the run, as the first run file.
    fn refuses_run(&self, bytes: Vec<u8>, run_len: u32, message: &str) {
        let manifest = self.with(|m| {
            m.runs[0].len = bytes.len() as u64;
            m.runs[0].run_len = run_len;
            m.runs[0].sum = checksum(&[&bytes]);
        });
        let (path, _) = committed(&self.scratch.0);
        self.refuses(&[(self.run().0, bytes), (path, manifest)], message);
    }

    /// Refuses the filters of the first run file after `change`.
    fn refuses_filters(&self, change: impl FnOnce(&mut Vec<u8>)) {
        let run_len = self.manifest.runs[0].run_len;
        let mut bytes = self.run().1;
        change(&mut bytes);
        self.refuses_run(bytes, run_len, "filter");
    }

    /// Refuses `bytes` as the table file, listed as `change` says.
    fn refuses_table(&self, bytes: Vec<u8>, change: impl FnOnce(&mut Manifest), message: &str) {
        let manifest = self.with(|m| {
            change(m);
            m.tables[0].len = bytes.len() as u64;
            m.tables[0].sum = checksum(&[&bytes[..bytes.len() - 8]]);
        });
        let table = FileId::Data(self.manifest.tables[0].id).path(&self.scratch.0);
        let (path, _) = committed(&self.scratch.0);
        self.refuses(&[(table, bytes), (path, manifest)], message);
    }
}

#[test]
fn a_manifest_whose_fields_disagree_is_refused_with_the_reason() {
    let saved = Saved::keyspaces("manifest-fields");
    let fields = |message: &str, change: &dyn Fn(&mut Manifest)| {
        saved.refuses_manifest(saved.with(change), message);
    };
    let invalid = |change: &dyn Fn(&mut Manifest)| {
        let bytes = saved.with(change);
        assert_eq!(Manifest::decode(&bytes).unwrap_err(), Damage::ORDER);
        saved.refuses_manifest(bytes, ORDER);
    };
    let bytes = |message: &str, change: &dyn Fn(&mut Vec<u8>)| {
        saved.refuses_manifest(saved.with_bytes(change), message);
    };
    let lengths = Header::of(&saved.manifest.encode().unwrap()).unwrap();
    let table = lengths.table as usize;
    let set = |bytes: &mut Vec<u8>, at: usize, value: u32| {
        bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
    };

    // The keyspaces: their names, IDs and table.
    fields("a run belongs to a keyspace that is not listed", &|m| {
        m.keyspaces.retain(|k| k.name != "c");
    });
    fields("two keyspaces share a name", &|m| {
        m.keyspaces[1].name = "a".into();
    });
    fields(KEYSPACES, &|m| {
        m.keyspaces[1].id = 0;
        m.runs.retain(|run| run.keyspace == 0 || run.keyspace == 3);
    });
    fields("a keyspace ID is not below the next keyspace ID", &|m| {
        m.next_keyspace = 3;
    });
    fields(KEYSPACES, &|m| m.keyspaces[0].name = "a b".into());
    fields(KEYSPACES, &|m| m.keyspaces.swap(0, 1));
    for name_len in [0, 2, 65] {
        bytes(KEYSPACES, &|b| b[MANIFEST_HEADER_LEN + 20] = name_len);
    }
    bytes(KEYSPACES, &|b| set(b, 60, MAX_KEYSPACES as u32 + 1));
    // A table shorter and longer than its entries.
    bytes(KEYSPACES, &|b| {
        set(b, 64, table as u32 - 1);
        b.remove(MANIFEST_HEADER_LEN + table - 1);
    });
    bytes(KEYSPACES, &|b| {
        set(b, 64, table as u32 + 1);
        b.insert(MANIFEST_HEADER_LEN + table, 0);
    });
    // Prefix rules: an unknown kind, reserved bits, no segments.
    let slash = 2u64 | (u64::from(b'/') << 8);
    for tag in [3, 1 << 40, slash, slash | (1 << 16) | (1 << 48)] {
        bytes(KEYSPACES, &|b| {
            let at = MANIFEST_HEADER_LEN + 12;
            b[at..at + 8].copy_from_slice(&u64::to_le_bytes(tag));
        });
    }

    // A zero, missing or shared dictionary ID.
    let entry = |id| DictionaryEntry {
        id,
        len: 24,
        sum: 0,
    };
    fields(KEYSPACES, &|m| m.keyspaces[0].dictionaries = vec![entry(0)]);
    fields(KEYSPACES, &|m| m.keyspaces[0].active_dictionary = 7);
    let twice = saved.with(|m| {
        for space in &mut m.keyspaces[..2] {
            space.dictionaries = vec![entry(7)];
        }
    });
    // The writer checks its manifest too, before it commits.
    assert_eq!(Manifest::decode(&twice).unwrap_err(), Damage::ORDER);
    saved.refuses_manifest(twice, ORDER);

    // Dictionary IDs and lengths must fit the dictionary reader. The
    // owner of each dictionary must exist.
    for (offset, width) in [(9, 8), (21, 4), (33, 4)] {
        let mut bytes = saved.with(|m| m.keyspaces[0].dictionaries.push(entry(7)));
        let at = MANIFEST_HEADER_LEN + table + 49 * saved.manifest.runs.len() + offset;
        bytes[at..at + width].fill(255);
        reseal(&mut bytes);
        assert_eq!(Manifest::decode(&bytes).unwrap_err(), Damage::ORDER);
        saved.refuses_manifest(bytes, ORDER);
    }
    // Unknown kind, oversized payload, repeated ID and missing dictionary.
    let runs = MANIFEST_HEADER_LEN + table;
    bytes(ORDER, &|b| b[runs] = 255);
    invalid(&|m| m.runs.reverse());
    invalid(&|m| m.runs[0].dictionary = 7);
    invalid(&|m| m.runs[0].run_len = u32::MAX);
    invalid(&|m| m.runs[0].len = u64::MAX);
    invalid(&|m| m.runs[1].id = m.runs[0].id);
    // A view must name a file. First uses follow file order. Only the
    // catalog knows which keys the views together must cover.
    let views = runs + 49 * saved.manifest.runs.len() + 73 * saved.manifest.tables.len();
    bytes(ORDER, &|b| b[views + 12] = 2);
    invalid(&|m| m.views[0].run = m.runs.len());
    invalid(&|m| m.views[0].bounds = Some((b"z".to_vec(), b"a".to_vec())));
    invalid(&|m| {
        m.views.pop();
    });
    invalid(&|m| {
        m.runs[1].keyspace = m.runs[0].keyspace;
        m.views.insert(
            0,
            View {
                run: 1,
                row: m.views[0].row,
                bounds: None,
            },
        );
    });
    invalid(&|m| {
        m.runs[1].keyspace = m.runs[0].keyspace;
        m.views[1].row = 0;
    });
    let views = saved.with(|m| {
        m.views[0].bounds = Some((b"a".to_vec(), b"c".to_vec()));
        m.runs[1].keyspace = m.runs[0].keyspace;
        m.views[1].row = m.views[0].row + 1;
        m.views[2].run = 0;
        m.views[2].row = m.views[0].row + 2;
        m.views[2].bounds = Some((b"x".to_vec(), b"z".to_vec()));
        m.runs.pop();
    });
    let decoded = Manifest::decode(&views).unwrap();
    assert_eq!(decoded.runs.len(), 2);
    assert_eq!(decoded.views[2].run, decoded.views[0].run);

    // The rest: no catalog, no next ID, a table with an empty range, another
    // generation or number of records.
    bytes(ORDER, &|b| {
        let end = b.len() - 8 - lengths.metadata as usize;
        b.drain(end - lengths.catalog as usize..end);
        set(b, 80, 0);
    });
    invalid(&|m| m.next_run_id = 1);
    invalid(&|m| {
        m.runs.clear();
        m.views.clear();
        m.tables.clear();
        m.waiting.clear();
        m.next_run_id = 0;
    });
    invalid(&|m| m.previous = m.generation);
    invalid(&|m| m.tables[0].to = m.tables[0].from);
    fields("CURRENT names another generation", &|m| m.generation += 1);
    fields("the runs hold another number of records", &|m| {
        m.records += 1;
    });
    let current = saved.scratch.0.join(CURRENT);
    let mut bytes = fs::read(&current).unwrap();
    bytes[8] ^= 1;
    saved.refuses(&[(current, bytes)], "checksum mismatch");
}

#[test]
fn a_table_file_with_records_that_cannot_be_is_refused() {
    let saved = Saved::keyspaces("table-records");
    let last_seq = saved.manifest.last_seq;
    let entry = &saved.manifest.tables[0];
    let path = FileId::Data(entry.id).path(&saved.scratch.0);
    let original = fs::read(&path).unwrap();
    assert_ne!(original[59] & 0x40, 0, "a short record header");
    let short = |at| usize::from(u16::from_le_bytes([original[at], original[at + 1]]));
    let second = 56 + 8 + short(56) + (short(58) & 0x3fff);

    // Another cohort, a sequence number at the lower bound of the range or
    // before all, and the same one twice.
    let lower = u32::try_from(entry.to - entry.from).unwrap();
    for (at, value) in [
        (24, vec![original[24] ^ 1]),
        (60, lower.to_le_bytes().to_vec()),
        (60, u32::MAX.to_le_bytes().to_vec()),
        (second + 4, original[60..64].to_vec()),
    ] {
        let mut bytes = original.clone();
        bytes[at..at + value.len()].copy_from_slice(&value);
        reseal(&mut bytes);
        saved.refuses_table(bytes, |_| (), TABLE);
    }
    // A record header that reaches into the trailer.
    for remaining in 1..16 {
        let mut bytes = original[..second].to_vec();
        bytes[48..56].copy_from_slice(&u64::MAX.to_le_bytes());
        bytes.extend(vec![0; remaining]);
        bytes.extend_from_slice(&1u64.to_le_bytes());
        bytes.extend_from_slice(&0u64.to_le_bytes());
        reseal(&mut bytes);
        let listed = |m: &mut Manifest| {
            m.last_seq = u64::MAX;
            m.tables[0].to = u64::MAX;
            m.tables[0].records = 1;
        };
        saved.refuses_table(bytes, listed, TABLE);
    }

    let refuses = |records: &[crate::memtable::Record<'_>], message: &str| {
        let mut bytes = Vec::new();
        let range = (0, last_seq);
        let entry = encode_table(&mut bytes, entry.id, entry.cohort, range, |write| {
            records.iter().copied().try_for_each(write)
        });
        saved.refuses_table(bytes, |m| m.tables[0] = entry.unwrap(), message);
    };
    fn record<'a>(key: &'a [u8], seq: u64, value: Value<'a>) -> crate::memtable::Record<'a> {
        crate::memtable::Record { key, seq, value }
    }
    // A key over the limit, also of a dropped keyspace.
    for keyspace in [0, 1] {
        let mut key = vec![keyspace];
        key.extend(vec![b'k'; crate::block::MAX_KEY_LEN + 1]);
        refuses(&[record(&key, last_seq, Value::Bytes(b"large"))], TABLE);
    }
    // A record no newer than what the runs hold of its key, also if a newer
    // one hides it.
    for value in [
        Value::Bytes(b"different"),
        Value::Bytes(b"a"),
        Value::Tombstone,
    ] {
        let old = record(b"\0k", 1, value);
        refuses(&[old], ORDER);
        refuses(
            &[old, record(b"\0k", last_seq, Value::Bytes(b"new"))],
            ORDER,
        );
    }
}

#[test]
fn a_run_file_without_its_whole_filter_trailer_is_refused() {
    let saved = Saved::keyspaces("run-trailer");
    for len in 0..12 {
        saved.refuses_run(vec![0; len], 0, ORDER);
    }
    let run_len = saved.manifest.runs[0].run_len;
    let (path, mut bytes) = saved.run();
    bytes.truncate(run_len as usize + 8);
    saved.refuses(&[(path, bytes.clone())], "length");
    saved.refuses_run(bytes, run_len, ORDER);
}

/// A keyspace `items` with this rule and these keys, in files.
fn filtered(name: &str, rule: crate::PrefixFilter, keys: impl Iterator<Item = String>) -> Saved {
    let engine = Engine::in_memory(Options::default()).unwrap();
    let options = crate::KeyspaceOptions::default().prefix_filter(rule);
    let ks = engine.keyspace_with("items", options).unwrap();
    for key in keys {
        ks.put(key.as_bytes(), b"v").unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    Saved::new(name, engine)
}

/// The full walk in tests compares filters with keys even when sums match.
#[test]
fn filters_that_disagree_with_their_run_or_rule_are_refused() {
    let set = |bytes: &mut Vec<u8>, at: usize, value: u64| {
        bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
    };
    // Where the prefix filter lies in a file, between the filter of whole
    // keys and the trailer.
    let prefix = |saved: &Saved, bytes: &[u8]| {
        let len = &bytes[bytes.len() - 4..];
        let key_filter = u32::from_le_bytes(len.try_into().unwrap());
        let start = saved.manifest.runs[0].run_len as usize + key_filter as usize;
        start..bytes.len() - 12
    };

    // A rule without a filter.
    let saved = Saved::keyspaces("filter-none");
    saved.refuses_filters(|bytes| {
        let tag = bytes.len() - 12;
        set(bytes, tag, 1);
    });

    // A filter without a rule, or with one that cannot be.
    let (delim, count) = (b'/', 2);
    let rule = crate::PrefixFilter::Segments { delim, count };
    let keys = (0..256).map(|i| format!("item/{:04}/loc{i:04}", i / 32));
    let saved = filtered("filter-segments", rule, keys);
    let slash = u64::from(b'/') << 8;
    for tag in [0, 4, 2 | slash, 3 | slash] {
        saved.refuses_filters(|bytes| {
            let at = bytes.len() - 12;
            set(bytes, at, tag);
        });
    }
    // One that lacks its keys, or its end.
    saved.refuses_filters(|bytes| {
        let words = prefix(&saved, bytes);
        assert!(!words.is_empty());
        bytes[words].fill(0);
    });
    let (path, mut bytes) = saved.run();
    bytes.truncate(bytes.len() - 20);
    saved.refuses(&[(path, bytes)], "length");

    // With several levels, the filter says which it holds. Here the second,
    // of few keys for each prefix, was left out.
    let rule = crate::PrefixFilter::SegmentsUpTo { delim, count };
    let keys = (0..128).map(|i| format!("i{}/l{}/d{}", i / 32, i / 4 % 8, i % 4));
    let saved = filtered("filter-levels", rule, keys);
    for levels in [0, 0b101, 0b11] {
        saved.refuses_filters(|bytes| {
            let start = prefix(&saved, bytes).start;
            set(bytes, start, levels);
        });
    }
    saved.refuses_filters(|bytes| {
        let words = prefix(&saved, bytes);
        assert!(words.len() > 8);
        bytes[words.start + 8..words.end].fill(0);
    });
}

#[test]
fn recovery_names_an_unsupported_manifest_version() {
    let saved = Saved::keyspaces("manifest-version");
    for version in (0..MANIFEST_VERSION).chain([MANIFEST_VERSION + 1, u32::MAX]) {
        let bytes = saved.with_bytes(|b| b[8..12].copy_from_slice(&version.to_le_bytes()));
        let message = format!("unsupported manifest version {version}");
        // Whatever its length.
        saved.refuses_manifest(bytes[..12].to_vec(), &message);
        saved.refuses_manifest(bytes, &message);
    }
    let bytes = saved.with_bytes(|b| b[12..16].copy_from_slice(&2u32.to_le_bytes()));
    saved.refuses_manifest(bytes, "unsupported manifest flags 0x2");
}

/// A copied file can have a good checksum of its own. CURRENT and
/// MANIFEST must agree even at the same generation in two stores.
#[test]
fn opening_names_each_changed_or_misplaced_checkpoint_file() {
    fn files(dir: &Path, byte: u8) -> Vec<PathBuf> {
        let engine = Engine::in_memory(Options {
            compression: Compression::Uncompressed,
            ..Options::default()
        })
        .unwrap();
        let space = engine.ks();
        let mut batch = crate::WriteBatch::new();
        for i in 0..128u32 {
            batch.put(&space, &i.to_be_bytes(), &[byte; 512]);
        }
        engine.ingest_sorted(&batch).unwrap();
        space.put(b"table", &[byte; 64]).unwrap();
        let samples: Vec<_> = (0..2000)
            .map(|i| format!("item {i} costs {} units", i % 97))
            .collect();
        let sizes: Vec<_> = samples.iter().map(String::len).collect();
        let mut bytes = Vec::with_capacity(4096);
        zstd_safe::train_from_buffer(&mut bytes, samples.concat().as_bytes(), &sizes).unwrap();
        let dictionary =
            SharedDictionary::new(byte.into(), bytes, engine.core.chunks.ledger().clone()).unwrap();
        let dictionaries = engine.core.read_shared().keyspaces[&space.id()]
            .dictionaries
            .clone();
        dictionaries.state.lock().unwrap().active = Some(dictionary);
        engine.checkpoint_to(dir).unwrap();
        drop(space);
        engine.close().unwrap();
        let (path, manifest) = committed(dir);
        // Exchange two whole frames, including their individual CRCs.
        let entry = &manifest.runs[0];
        let path_run = FileId::Data(entry.id).path(dir);
        let bytes = fs::read(&path_run).unwrap();
        let mut index = &bytes[..entry.run_len as usize];
        let offset = u32::from_le_bytes(*index.last_chunk().unwrap());
        index = &index[offset as usize..];
        let mut next = || crate::block::varint::read(&mut index).unwrap() as usize;
        for _ in 0..8 {
            next();
        }
        let first = next();
        for _ in 0..3 {
            next();
        }
        let second = next();
        let mut swapped = bytes.clone();
        swapped[..first + second].rotate_left(first);
        fs::write(&path_run, swapped).unwrap();
        refused(dir, &path_run);
        fs::write(path_run, bytes).unwrap();
        vec![
            dir.join(CURRENT),
            path,
            FileId::Dictionary(byte.into()).path(dir),
            FileId::Data(manifest.runs[0].id).path(dir),
            FileId::Data(manifest.tables[0].id).path(dir),
        ]
    }
    fn waiting(dir: &Path, byte: u8) -> Vec<PathBuf> {
        let engine = super::waiting_tests::waiting_with_value(dir, byte);
        let old = fs::read(dir.join(CURRENT)).unwrap();
        engine.checkpoint_to(dir).unwrap();
        // The gather was stopped deliberately.
        drop(engine);
        let files = manifest(dir).waiting;
        assert_eq!(files.len(), 2);
        let path = dir.join(CURRENT);
        let current = fs::read(&path).unwrap();
        fs::write(&path, old).unwrap();
        // The matching earlier manifest and all its files are still here.
        let restored = Engine::open_existing(dir, Options::default()).unwrap();
        assert_eq!(restored.metadata().as_deref(), Some(b"empty".as_slice()));
        restored.close().unwrap();
        fs::write(path, current).unwrap();
        files
            .into_iter()
            .map(|w| FileId::Data(w.id).path(dir))
            .collect()
    }
    fn refused(dir: &Path, path: &Path) {
        let error = Engine::open_existing(dir, Options::default()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
        assert_eq!(error.path(), Some(path), "{error}");
    }
    for make in [files, waiting] {
        let left = Scratch::new("damaged");
        let right = Scratch::new("other");
        for (path, other) in make(&left.0, 1).into_iter().zip(make(&right.0, 2)) {
            let bytes = fs::read(&path).unwrap();
            let n = bytes.len();
            let mut changed = bytes.clone();
            changed[n / 2] ^= 1;
            let mut span = bytes.clone();
            for b in &mut span[n / 4..n / 2] {
                *b ^= 0xff;
            }
            let mut swapped = bytes.clone();
            let width = n / 4;
            swapped[..2 * width].rotate_left(width);
            let mut longer = bytes.clone();
            longer.push(0);
            for damage in [changed, span, swapped, bytes[..n - 1].to_vec(), longer] {
                assert_ne!(bytes, damage, "{}", path.display());
                fs::write(&path, damage).unwrap();
                refused(&left.0, &path);
            }
            // With two valid but mismatched files, the manifest is the
            // one that fails the check against CURRENT.
            let copied = fs::read(other).unwrap();
            assert_ne!(bytes, copied);
            fs::write(&path, copied).unwrap();
            let expected = if path.ends_with(CURRENT) {
                checkpoint_dir(&left.0, 1).join(MANIFEST)
            } else {
                path.clone()
            };
            refused(&left.0, &expected);
            fs::write(path, bytes).unwrap();
        }
        Engine::open_existing(&left.0, Options::default())
            .unwrap()
            .close()
            .unwrap();
    }
}
