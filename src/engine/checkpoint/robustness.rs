//! Mutate real checkpoint files, then exercise both validation and recovery.
use super::*;
use crate::block::Value;
use crate::engine::{Compression, Engine, ErrorKind};
use crate::run::ReadWorkspace;
use crate::test_support::{Rng, Scratch, campaign_seed, mutate};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Instant;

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
    let footer = bytes.len() - 48;
    let mut fields = vec![
        (footer, 8),
        (footer + 8, 8),
        (footer + 16, 4),
        (footer + 20, 4),
        (footer + 24, 8),
        (footer + 32, 4),
    ];
    let table = u64::from_le_bytes(bytes[footer..footer + 8].try_into().unwrap()) as usize;
    let count = u32::from_le_bytes(bytes[footer + 16..footer + 20].try_into().unwrap()) as usize;
    for index in 0..count {
        let at = table + index * 8;
        fields.extend([(at, 4), (at + 4, 4)]);
        let frame = u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
        fields.push((frame + 4, 4));
    }
    fields
}

/// Accepted bytes must give identical cursor and point-lookup results, with
/// ordered records, matching counts and sequence bounds. No declared count
/// controls a test allocation or an unbounded traversal.
fn validate_run(bytes: &[u8]) -> bool {
    let run = match Run::new(bytes) {
        Ok(run) => run,
        Err(error) => {
            let _: CorruptRun = error;
            return false;
        }
    };
    let mut workspace = ReadWorkspace::new();
    let mut cursor = run.cursor(&mut workspace);
    let mut records = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        assert!(records.len() < 128, "unbounded run traversal");
        let value = match record.value {
            Value::Bytes(v) => Some(v.to_vec()),
            Value::Tombstone => None,
        };
        records.push((record.key.to_vec(), record.seq, value));
    }
    assert_eq!(records.len(), run.len());
    for pair in records.windows(2) {
        assert!(pair[0].0 < pair[1].0 || (pair[0].0 == pair[1].0 && pair[0].1 > pair[1].1));
    }
    for (i, (key, seq, value)) in records.iter().enumerate() {
        if i > 0 && records[i - 1].0 == *key {
            continue;
        }
        let found = run.get(key, &mut workspace).unwrap().unwrap();
        assert_eq!(found.seq, *seq);
        assert_eq!(
            found.value,
            value.as_deref().map_or(Value::Tombstone, Value::Bytes)
        );
    }
    true
}

/// A table file's header IDs and range, its first record's lengths and
/// sequence, and its record count.
fn table_fields(bytes: &[u8]) -> Vec<(usize, usize)> {
    let mut fields = vec![(8, 8), (24, 8), (40, 8), (48, 8), (bytes.len() - 12, 8)];
    if bytes[59] & 0x40 != 0 {
        fields.extend([(56, 2), (58, 2), (60, 4)]);
    } else {
        fields.extend([(56, 4), (60, 4), (64, 8)]);
    }
    fields
}

fn reseal(bytes: &mut [u8]) {
    let body = bytes.len() - 4;
    let sum = crc(&[&bytes[..body]]);
    bytes[body..].copy_from_slice(&sum.to_le_bytes());
}

// Use the valid seed's boundaries so broken offsets cannot guide this helper.
fn reseal_run(bytes: &mut [u8], original: &[u8]) {
    let footer = original.len() - 48;
    let u32_at = |at| u32::from_le_bytes(original[at..at + 4].try_into().unwrap()) as usize;
    let u64_at = |at| u64::from_le_bytes(original[at..at + 8].try_into().unwrap()) as usize;
    let (table, frames_end, segments) = (u64_at(footer), u64_at(footer), 0);
    let count = u32_at(footer + 16);
    for i in 0..count {
        let start = u32_at(table + i * 8);
        let end = if i + 1 == count {
            frames_end
        } else {
            u32_at(table + (i + 1) * 8)
        };
        let sum = crc(&[&bytes[start..start + 4], &bytes[start + 8..end]]);
        bytes[start + 4..start + 8].copy_from_slice(&sum.to_le_bytes());
    }
    for i in 0..segments {
        let at = table - segments * 16 + i * 16;
        let (start, len) = (u64_at(at), u32_at(at + 8));
        let sum = crc(&[&bytes[start..start + len]]);
        bytes[at + 12..at + 16].copy_from_slice(&sum.to_le_bytes());
    }
    let sum = crc(&[&bytes[footer + 24..footer + 32], &bytes[table..footer]]);
    bytes[footer + 36..footer + 40].copy_from_slice(&sum.to_le_bytes());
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
    let run_path = scratch.0.join(RUNS).join(run_name(run.id));
    let run_original = fs::read(&run_path).unwrap();
    let table = &manifest.tables[0];
    let table_path = scratch.0.join(TABLES).join(run_name(table.id));
    let table_original = fs::read(&table_path).unwrap();

    let check = |path: &Path, original: &[u8], bytes: &[u8], manifest_bytes: &[u8]| {
        fs::write(path, bytes).unwrap();
        fs::write(manifest_path, manifest_bytes).unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| Engine::open(&scratch.0, options)));
        fs::write(path, original).unwrap();
        fs::write(manifest_path, original_manifest).unwrap();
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
        if bytes.len() >= 4 {
            reseal(&mut bytes);
        }
        check(manifest_path, original_manifest, &bytes, &bytes);
    }

    // Run file lengths across the 16-byte filter trailer boundary.
    for len in 0..=20 {
        let mut bytes = vec![0; len];
        if bytes.len() >= 4 {
            reseal(&mut bytes);
        }
        let mut updated = Manifest::decode(original_manifest).unwrap();
        updated.runs[0].len = len as u64;
        updated.runs[0].run_len = 0;
        updated.runs[0].sum = crc(&[&bytes]);
        let manifest_bytes = updated.encode().unwrap();
        check(&run_path, &run_original, &bytes, &manifest_bytes);
    }

    // Table file lengths across header (56), trailer (12) and record-header (8 and 16) boundaries.
    for len in 0..=96 {
        if len == table_original.len() {
            continue;
        }
        let mut bytes = table_original[..len.min(table_original.len())].to_vec();
        bytes.resize(len, 0);
        if bytes.len() >= 12 {
            let count_at = bytes.len() - 12;
            bytes[count_at..count_at + 8].copy_from_slice(&0u64.to_le_bytes());
            reseal(&mut bytes);
        }
        let mut updated = Manifest::decode(original_manifest).unwrap();
        updated.tables[0].len = len as u64;
        updated.tables[0].records = 0;
        updated.tables[0].sum = if bytes.len() >= 4 {
            crc(&[&bytes[..bytes.len() - 4]])
        } else {
            crc(&[&bytes])
        };
        let manifest_bytes = updated.encode().unwrap();
        check(&table_path, &table_original, &bytes, &manifest_bytes);
    }
}

fn mutations(iterations: usize, seed: u64) {
    let started = Instant::now();
    let mut rng = Rng(seed);
    let (mut changed, mut accepted, mut accepted_runs, mut unrepaired_runs) = (0, 0, 0, 0);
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
            let (_, manifest_path, mut manifest) = committed_manifest(&scratch.0).unwrap();
            // Namespace randomness must not change mutated bytes or checksums.
            // Keep the engine's run bytes and all other manifest fields, only
            // renaming IDs to stable fixture-local values.
            for (index, entry) in manifest.runs.iter_mut().enumerate() {
                let id = index as u128 + 1;
                fs::rename(
                    scratch.0.join(RUNS).join(run_name(entry.id)),
                    scratch.0.join(RUNS).join(run_name(id)),
                )
                .unwrap();
                entry.id = id;
            }
            // Table files carry their ID, so a renamed one is resealed.
            for (index, entry) in manifest.tables.iter_mut().enumerate() {
                let id = (manifest.runs.len() + index) as u128 + 1;
                let old = scratch.0.join(TABLES).join(run_name(entry.id));
                let mut bytes = fs::read(&old).unwrap();
                bytes[8..24].copy_from_slice(&id.to_le_bytes());
                reseal(&mut bytes);
                fs::remove_file(old).unwrap();
                fs::write(scratch.0.join(TABLES).join(run_name(id)), &bytes).unwrap();
                entry.id = id;
                // A table's entry holds the CRC-32 its file ends with.
                entry.sum = crc(&[&bytes[..bytes.len() - 4]]);
            }
            if manifest.waiting.is_empty() {
                manifest.next_run_id = (manifest.runs.len() + manifest.tables.len()) as u64 + 1;
            }
            fs::write(&manifest_path, manifest.encode().unwrap()).unwrap();
            assert!(!manifest.runs.is_empty() && !manifest.tables.is_empty());
            assert_eq!(
                manifest.runs.iter().any(|r| r.len > r.run_len + 16),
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
                (80, 8),
                (88, 4),
                (92, 4),
                // The keyspace: ID, marker, active dictionary, dictionaries,
                // name length.
                (MANIFEST_HEADER_LEN, 4),
                (MANIFEST_HEADER_LEN + 4, 4),
                (MANIFEST_HEADER_LEN + 8, 8),
                (MANIFEST_HEADER_LEN + 16, 4),
                (MANIFEST_HEADER_LEN + 20, 1),
            ];
            // One keyspace, "test", with no dictionaries.
            let entries = MANIFEST_HEADER_LEN + KEYSPACE_ENTRY_LEN + "test".len();
            for index in 0..manifest.runs.len() {
                let at = entries + index * MANIFEST_ENTRY_LEN;
                manifest_fields.extend([
                    (at, 8),
                    (at + 16, 4),
                    (at + 20, 4),
                    (at + 24, 4),
                    (at + 28, 8),
                    (at + 36, 8),
                    (at + 44, 8),
                    (at + 52, 8),
                    (at + 60, 4),
                    (at + 64, 4),
                    (at + 68, 4),
                    (at + 72, 8),
                ]);
            }
            let tables = entries + manifest.runs.len() * MANIFEST_ENTRY_LEN;
            for index in 0..manifest.tables.len() {
                let at = tables + index * TABLE_ENTRY_LEN;
                manifest_fields.extend([
                    (at, 8),
                    (at + 16, 8),
                    (at + 32, 8),
                    (at + 40, 8),
                    (at + 48, 8),
                    (at + 56, 8),
                    (at + 64, 4),
                ]);
            }
            for iteration in 0..iterations {
                let entry = &manifest.runs[rng.below(manifest.runs.len())];
                let run_path = scratch.0.join(RUNS).join(run_name(entry.id));
                let run_file = fs::read(&run_path).unwrap();
                let run_len = entry.run_len as usize;
                // Raw validators are exercised even when outer file checksums
                // would prevent recovery from reaching the run decoder.
                let mut raw = mutate(
                    &run_file[..run_len],
                    &run_fields(&run_file[..run_len]),
                    iteration,
                    &mut rng,
                );
                if iteration % 2 == 0 && raw.len() == run_len {
                    reseal_run(&mut raw, &run_file[..run_len]);
                }
                if validate_run(&raw) && raw != run_file[..run_len] {
                    accepted_runs += 1;
                    if iteration % 2 != 0 || raw.len() != run_len {
                        unrepaired_runs += 1;
                    }
                }
                let table = &manifest.tables[rng.below(manifest.tables.len())];
                let table_path = scratch.0.join(TABLES).join(run_name(table.id));
                let table_file = fs::read(&table_path).unwrap();
                let (path, original, fields) = match iteration % 4 {
                    0 => (&current_path, &current, vec![(8, 8)]),
                    1 => (&manifest_path, &original_manifest, manifest_fields.clone()),
                    2 => (&run_path, &run_file, run_fields(&run_file[..run_len])),
                    _ => (&table_path, &table_file, table_fields(&table_file)),
                };
                let mut mutated = mutate(original, &fields, iteration, &mut rng);
                if mutated == *original {
                    continue;
                }
                changed += 1;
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
                    entry.sum = crc(&[&mutated[..mutated.len() - 4]]);
                    fs::write(&manifest_path, updated.encode().unwrap()).unwrap();
                }
                if resealed && path == &run_path {
                    reseal_run(&mut mutated[..run_len], &run_file[..run_len]);
                    let end = mutated.len() - 4;
                    let sum = crc(&[&mutated[run_len..end]]);
                    mutated[end..].copy_from_slice(&sum.to_le_bytes());
                    let mut updated = Manifest::decode(&original_manifest).unwrap();
                    updated
                        .runs
                        .iter_mut()
                        .find(|r| r.id == entry.id)
                        .unwrap()
                        .sum = crc(&[&mutated]);
                    fs::write(&manifest_path, updated.encode().unwrap()).unwrap();
                }
                fs::write(path, &mutated).unwrap();
                let result = catch_unwind(AssertUnwindSafe(|| Engine::open(&scratch.0, options)));
                fs::write(path, original).unwrap();
                fs::write(&manifest_path, &original_manifest).unwrap();
                match result.expect("mutated recovery panicked") {
                    Ok(recovered) => {
                        let actual = contents(&recovered);
                        // CRC-preserving metadata changes may change the ceiling
                        // or ordering, but all read paths must still agree.
                        if !resealed {
                            assert_eq!(actual, expected);
                            panic!("changed checkpoint accepted without checksum repair");
                        }
                        recovered.close().unwrap();
                        accepted += 1;
                    }
                    Err(error) => {
                        assert_eq!(error.kind(), ErrorKind::Corruption, "{error:?}");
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
    eprintln!(
        "mutations (seed {seed}): {changed} changed files, {accepted} accepted after checksum repair; {accepted_runs} changed raw runs accepted ({unrepaired_runs} without repair); {:?}",
        started.elapsed()
    );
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

/// A checkpoint of keyspaces "a", "b" and "c", where "b" was dropped and
/// created again so that its ID is 3 and the next ID is 4, with one flushed
/// run each and a table file of "a"'s unflushed records.
fn keyspace_checkpoint(scratch: &Scratch) -> Manifest {
    let options = Options {
        partitions: Some(1),
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    for name in ["a", "b", "c"] {
        engine
            .keyspace(name)
            .unwrap()
            .put(b"k", name.as_bytes())
            .unwrap();
    }
    engine.drop_keyspace("b").unwrap();
    engine.keyspace("b").unwrap().put(b"k", b"b2").unwrap();
    // Flushed, so that runs name the keyspaces.
    engine.flush().unwrap();
    for key in 0..4u32 {
        engine
            .keyspace("a")
            .unwrap()
            .put(&key.to_be_bytes(), b"table")
            .unwrap();
    }
    engine.checkpoint_to(&scratch.0).unwrap();
    engine.close().unwrap();
    let (_, _, manifest) = committed_manifest(&scratch.0).unwrap();
    let ids: Vec<_> = manifest
        .keyspaces
        .iter()
        .map(|keyspace| (keyspace.id, keyspace.name.as_str()))
        .collect();
    assert_eq!(ids, [(0, "a"), (2, "c"), (3, "b")]);
    assert_eq!(manifest.next_keyspace, 4);
    assert_eq!(manifest.runs.len(), 3);
    assert_eq!(manifest.tables.len(), 1);
    assert_eq!(manifest.tables[0].records, 4);
    manifest
}

/// Writes each file's bytes over it and opens the directory, expecting
/// corruption with a message containing `message`, then puts the files back.
fn rejected_files(scratch: &Scratch, files: &[(PathBuf, Vec<u8>)], message: &str) {
    let originals: Vec<_> = (files.iter())
        .map(|(path, _)| fs::read(path).unwrap())
        .collect();
    for (path, bytes) in files {
        fs::write(path, bytes).unwrap();
    }
    // Include unlisted files, and restore the fixture even if recovery panics.
    fs::write(scratch.0.join(LOCK), []).unwrap();
    let before = super::tests::files(&scratch.0);
    let result = catch_unwind(AssertUnwindSafe(|| {
        Engine::open(&scratch.0, Options::default())
    }));
    let after = super::tests::files(&scratch.0);
    for ((path, _), original) in files.iter().zip(originals) {
        fs::write(path, original).unwrap();
    }
    assert_eq!(before, after, "recovery changed checkpoint files");
    let error = match result.expect("recovery panicked") {
        Ok(engine) => {
            let _ = engine.close();
            panic!("recovery accepted {message}");
        }
        Err(error) => error,
    };
    assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
    assert!(error.to_string().contains(message), "{error}");
}

/// Writes `bytes` over the committed manifest, as [`rejected_files`] does.
fn rejected(scratch: &Scratch, bytes: &[u8], message: &str) {
    let (_, path, _) = committed_manifest(&scratch.0).unwrap();
    rejected_files(scratch, &[(path, bytes.to_vec())], message);
}

/// The message of [`Damage::Order`].
const ORDER: &str = "inconsistent file IDs, row order or catalog contents";

/// Checkpoint files whose checksums match but whose fields disagree, one
/// chosen field per case, each fail recovery as corruption naming why.
#[test]
fn recovery_names_each_resealed_inconsistency() {
    let scratch = Scratch::new("resealed-inconsistency");
    let manifest = keyspace_checkpoint(&scratch);
    let damaged = |change: &dyn Fn(&mut Manifest)| {
        let mut copy = Manifest {
            keyspaces: manifest.keyspaces.clone(),
            runs: manifest.runs.clone(),
            tables: manifest.tables.clone(),
            metadata: manifest.metadata.clone(),
            catalog: manifest.catalog.clone(),
            waiting: manifest.waiting.clone(),
            ..manifest
        };
        change(&mut copy);
        copy.encode().unwrap()
    };
    let mut bytes = manifest.encode().unwrap();
    bytes[8..12].copy_from_slice(&4u32.to_le_bytes());
    reseal(&mut bytes);
    rejected(&scratch, &bytes, "unsupported manifest version 4");
    let mut bytes = manifest.encode().unwrap();
    let lengths = manifest::Lengths::of(&bytes);
    let end = bytes.len() - 4 - lengths.metadata as usize;
    bytes.drain(end - lengths.catalog as usize..end);
    bytes[92..96].fill(0);
    reseal(&mut bytes);
    rejected(
        &scratch,
        &bytes,
        "unsupported checkpoint layout: missing catalog",
    );
    // A run whose keyspace is not listed.
    rejected(
        &scratch,
        &damaged(&|m| m.keyspaces.retain(|k| k.name != "c")),
        "a run belongs to keyspace ID 2, which is not listed",
    );
    // Two keyspaces with one name, and two with one ID.
    rejected(
        &scratch,
        &damaged(&|m| m.keyspaces[1].name = "a".into()),
        "two keyspaces share a name or an ID",
    );
    rejected(
        &scratch,
        &damaged(&|m| {
            m.keyspaces[1].id = 0;
            m.runs.retain(|run| run.keyspace == 0 || run.keyspace == 3);
        }),
        "two keyspaces share a name or an ID",
    );
    // An ID at or above the next ID.
    rejected(
        &scratch,
        &damaged(&|m| m.next_keyspace = 3),
        "keyspace ID 3 is not below the next keyspace ID 3",
    );
    // A malformed table: an invalid name, a bad marker, IDs out of order.
    rejected(
        &scratch,
        &damaged(&|m| m.keyspaces[0].name = "a b".into()),
        "malformed keyspace table",
    );
    for marker in [0u32, 2, 65] {
        let mut bytes = manifest.encode().unwrap();
        bytes[100..104].copy_from_slice(&marker.to_le_bytes());
        reseal(&mut bytes);
        rejected(&scratch, &bytes, "malformed keyspace table");
    }
    for field in [20, 24, 28] {
        let mut bytes = manifest.encode().unwrap();
        let entries = MANIFEST_HEADER_LEN + manifest::Lengths::of(&bytes).table as usize;
        bytes[entries + field] |= 1;
        reseal(&mut bytes);
        rejected(&scratch, &bytes, ORDER);
    }
    rejected(
        &scratch,
        &damaged(&|m| m.keyspaces.swap(0, 1)),
        "malformed keyspace table",
    );
    // A table length that disagrees with its entries, resealed.
    let mut bytes = manifest.encode().unwrap();
    let table = u32::from_le_bytes(bytes[64..68].try_into().unwrap());
    bytes[64..68].copy_from_slice(&(table - 1).to_le_bytes());
    let mut shorter = bytes[..MANIFEST_HEADER_LEN + table as usize - 1].to_vec();
    shorter.extend_from_slice(&bytes[MANIFEST_HEADER_LEN + table as usize..]);
    reseal(&mut shorter);
    rejected(&scratch, &shorter, "malformed keyspace table");
    // More keyspaces than the limit.
    let mut bytes = manifest.encode().unwrap();
    bytes[60..64].copy_from_slice(&(MAX_KEYSPACES as u32 + 1).to_le_bytes());
    reseal(&mut bytes);
    rejected(&scratch, &bytes, "malformed keyspace table");
    // Runs of one keyspace out of table order.
    rejected(&scratch, &damaged(&|m| m.runs.reverse()), ORDER);
    // A keyspace table longer than its entries, resealed.
    let mut bytes = manifest.encode().unwrap();
    let table = u32::from_le_bytes(bytes[64..68].try_into().unwrap());
    bytes[64..68].copy_from_slice(&(table + 1).to_le_bytes());
    bytes.insert(MANIFEST_HEADER_LEN + table as usize, 0);
    reseal(&mut bytes);
    rejected(&scratch, &bytes, "malformed keyspace table");
    // The last keyspace counting a dictionary entry past the table, resealed.
    let mut bytes = manifest.encode().unwrap();
    let last = MANIFEST_HEADER_LEN + 2 * (KEYSPACE_ENTRY_LEN + 1);
    bytes[last + 24..last + 28].copy_from_slice(&1u32.to_le_bytes());
    reseal(&mut bytes);
    rejected(&scratch, &bytes, ORDER);
    // An invalid keyspace prefix-filter tag (unknown kind, reserved bits, zero
    // segment count), resealed.
    for bad_tag in [
        3u64,
        1u64 << 40,
        2u64 | (u64::from(b'/') << 8),
        2u64 | (u64::from(b'/') << 8) | (1 << 16) | (1u64 << 48),
    ] {
        let mut bytes = manifest.encode().unwrap();
        let first = MANIFEST_HEADER_LEN;
        bytes[first + 16..first + 24].copy_from_slice(&bad_tag.to_le_bytes());
        reseal(&mut bytes);
        rejected(&scratch, &bytes, "malformed keyspace table");
    }
    // A dictionary entry of ID 0, and an active dictionary not listed.
    rejected(
        &scratch,
        &damaged(&|m| {
            m.keyspaces[0].dictionaries = vec![DictionaryEntry {
                id: 0,
                len: 24,
                sum: 0,
            }]
        }),
        ORDER,
    );
    rejected(
        &scratch,
        &damaged(&|m| m.keyspaces[0].active_dictionary = 7),
        ORDER,
    );
    // One dictionary in two keyspaces: the writer's own check of a manifest
    // refuses it, not only recovery.
    let shared = DictionaryEntry {
        id: 7,
        len: 24,
        sum: 0,
    };
    let twice = damaged(&|m| {
        for keyspace in &mut m.keyspaces[..2] {
            keyspace.dictionaries = vec![shared.clone()];
        }
    });
    assert_eq!(Manifest::decode(&twice).unwrap_err(), Damage::Order);
    rejected(&scratch, &twice, ORDER);
    // A run naming a dictionary its keyspace does not list.
    rejected(&scratch, &damaged(&|m| m.runs[0].dictionary = 7), ORDER);
    // Bound lengths past the bounds the file holds, resealed.
    let mut bytes = manifest.encode().unwrap();
    let run = MANIFEST_HEADER_LEN + table as usize;
    bytes[run + 64..run + 68].copy_from_slice(&1u32.to_le_bytes());
    reseal(&mut bytes);
    rejected(&scratch, &bytes, ORDER);
    // A run length past the run format's, and a file length past what the
    // run and its filters can fill.
    rejected(
        &scratch,
        &damaged(&|m| m.runs[0].run_len = u64::from(u32::MAX) + 1),
        "length 4294967296 bytes where 4294967295 are expected",
    );
    rejected(
        &scratch,
        &damaged(&|m| m.runs[0].len = u64::MAX),
        "length 18446744073709551615 bytes",
    );
    // One run listed twice alike.
    rejected(
        &scratch,
        &damaged(&|m| m.runs.insert(1, m.runs[0].clone())),
        ORDER,
    );
    // A next run ID of zero; a table entry with an empty range.
    rejected(&scratch, &damaged(&|m| m.next_run_id = 0), ORDER);
    rejected(
        &scratch,
        &damaged(&|m| m.tables[0].to = m.tables[0].from),
        ORDER,
    );
    // A generation other than CURRENT's; a record count the runs do not hold.
    rejected(
        &scratch,
        &damaged(&|m| m.generation += 1),
        &format!(
            "the manifest is of generation {}, CURRENT names {}",
            manifest.generation + 1,
            manifest.generation
        ),
    );
    rejected(
        &scratch,
        &damaged(&|m| m.records += 1),
        &format!(
            "the runs hold {} records where the manifest says {}",
            manifest.records,
            manifest.records + 1
        ),
    );
    // CURRENT with a changed generation and its old checksum.
    let current = scratch.0.join(CURRENT);
    let mut bytes = fs::read(&current).unwrap();
    bytes[8] ^= 1;
    rejected_files(&scratch, &[(current, bytes)], "checksum mismatch");
    // A table file resealed, with its entry's checksum to match: a header
    // naming another cohort, a first record at the range's exclusive lower
    // bound, and a second record repeating the first's sequence number.
    let entry = &manifest.tables[0];
    let path = scratch.0.join(TABLES).join(run_name(entry.id));
    let table_file = fs::read(&path).unwrap();
    assert_ne!(table_file[59] & 0x40, 0);
    let key_len = u16::from_le_bytes(table_file[56..58].try_into().unwrap()) as usize;
    let value_len = (u16::from_le_bytes(table_file[58..60].try_into().unwrap()) & 0x3fff) as usize;
    let second = 56 + 8 + key_len + value_len;
    let lower = u32::try_from(entry.to - entry.from).unwrap();
    let changes = [
        (24, vec![table_file[24] ^ 1]),
        (60, lower.to_le_bytes().to_vec()),
        (60, u32::MAX.to_le_bytes().to_vec()),
        (second + 4, table_file[60..64].to_vec()),
    ];
    for (at, value) in changes {
        let mut bytes = table_file.clone();
        bytes[at..at + value.len()].copy_from_slice(&value);
        reseal(&mut bytes);
        let sum = crc(&[&bytes[..bytes.len() - 4]]);
        let (_, manifest_path, _) = committed_manifest(&scratch.0).unwrap();
        let resealed = damaged(&|m| m.tables[0].sum = sum);
        rejected_files(
            &scratch,
            &[(path.clone(), bytes), (manifest_path, resealed)],
            "invalid table file",
        );
    }
    // A run file shorter than its filter trailer is corruption, even when run_len is zero.
    let (_, manifest_path, _) = committed_manifest(&scratch.0).unwrap();
    let run = &manifest.runs[0];
    let run_path = scratch.0.join(RUNS).join(run_name(run.id));
    for len in 4..16 {
        let mut bytes = vec![0; len];
        reseal(&mut bytes);
        let resealed = damaged(&|m| {
            m.runs[0].len = len as u64;
            m.runs[0].run_len = 0;
            m.runs[0].sum = crc(&[&bytes]);
        });
        rejected_files(
            &scratch,
            &[(run_path.clone(), bytes), (manifest_path.clone(), resealed)],
            ORDER,
        );
    }
    // A table record header overlapping the trailer is corruption.
    for remaining in 1..16 {
        let mut bytes = table_file[..second].to_vec();
        bytes[48..56].copy_from_slice(&u64::MAX.to_le_bytes());
        bytes.extend(vec![0; remaining]);
        bytes.extend_from_slice(&1u64.to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        reseal(&mut bytes);
        let resealed = damaged(&|m| {
            m.last_seq = u64::MAX;
            m.tables[0].to = u64::MAX;
            m.tables[0].records = 1;
            m.tables[0].len = bytes.len() as u64;
            m.tables[0].sum = crc(&[&bytes[..bytes.len() - 4]]);
        });
        rejected_files(
            &scratch,
            &[(path.clone(), bytes), (manifest_path.clone(), resealed)],
            "invalid table file",
        );
    }
    // A table record whose user key exceeds MAX_KEY_LEN is corruption, even in a dropped keyspace.
    for keyspace in [0, 1] {
        let mut key = vec![keyspace];
        key.extend(vec![b'k'; crate::block::MAX_KEY_LEN + 1]);
        let mut bytes = Vec::new();
        let entry = encode_table(
            &mut bytes,
            entry.id,
            entry.cohort,
            (0, manifest.last_seq),
            |write| {
                write(crate::block::Record {
                    key: &key,
                    seq: manifest.last_seq,
                    value: Value::Bytes(b"large"),
                })
            },
        )
        .unwrap();
        let resealed = damaged(&|m| m.tables[0] = entry.clone());
        rejected_files(
            &scratch,
            &[(path.clone(), bytes), (manifest_path.clone(), resealed)],
            "invalid table file",
        );
    }
    // A table record at or below a run version of the same key is corruption,
    // whether values match or a tombstone conflicts, even when hidden by a newer record.
    for value in [
        Value::Bytes(&b"different"[..]),
        Value::Bytes(&b"a"[..]),
        Value::Tombstone,
    ] {
        for hidden in [false, true] {
            let records = [
                crate::block::Record {
                    key: b"\0k",
                    seq: 1,
                    value,
                },
                crate::block::Record {
                    key: b"\0k",
                    seq: manifest.last_seq,
                    value: Value::Bytes(b"new"),
                },
            ];
            let mut bytes = Vec::new();
            let entry = encode_table(
                &mut bytes,
                entry.id,
                entry.cohort,
                (0, manifest.last_seq),
                |write| {
                    let records = &records[..if hidden { 2 } else { 1 }];
                    records.iter().copied().try_for_each(write)
                },
            )
            .unwrap();
            let resealed = damaged(&|m| m.tables[0] = entry.clone());
            rejected_files(
                &scratch,
                &[(path.clone(), bytes), (manifest_path.clone(), resealed)],
                ORDER,
            );
        }
    }
    // A non-zero prefix filter tag without a prefix filter is corruption.
    {
        let mut bytes = fs::read(&run_path).unwrap();
        let tag = bytes.len() - 16;
        bytes[tag..tag + 8].copy_from_slice(&1u64.to_le_bytes());
        let end = bytes.len() - 4;
        let sum = crc(&[&bytes[run.run_len as usize..end]]);
        bytes[end..].copy_from_slice(&sum.to_le_bytes());
        let resealed = damaged(&|m| m.runs[0].sum = crc(&[&bytes]));
        rejected_files(
            &scratch,
            &[(run_path.clone(), bytes), (manifest_path.clone(), resealed)],
            "filter",
        );
    }
    // Truncating the filter trailer below FILTER_TRAILER_LEN is corruption,
    // both with the original manifest length and resealed to the shorter file.
    {
        let mut bytes = fs::read(&run_path).unwrap();
        bytes.truncate(run.run_len as usize + 8);
        rejected_files(&scratch, &[(run_path.clone(), bytes.clone())], "length");
        let resealed = damaged(&|m| {
            m.runs[0].len = bytes.len() as u64;
            m.runs[0].sum = crc(&[&bytes]);
        });
        rejected_files(
            &scratch,
            &[(run_path.clone(), bytes), (manifest_path.clone(), resealed)],
            ORDER,
        );
    }
    // A keyspace with a prefix filter: a damaged tag (0 or unknown kind),
    // truncated trailer or cleared prefix-filter bit is detected at recovery.
    {
        let pf_scratch = Scratch::new("prefix-filter-damage");
        let engine = Engine::in_memory(Options::default()).unwrap();
        let ks = engine
            .keyspace_with(
                "items",
                crate::KeyspaceOptions::default().prefix_filter(crate::PrefixFilter::Segments {
                    delim: b'/',
                    count: 2,
                }),
            )
            .unwrap();
        for i in 0..256u32 {
            ks.put(format!("item/{:04}/loc{i:04}", i / 32).as_bytes(), b"v")
                .unwrap();
        }
        engine.flush().unwrap();
        engine.checkpoint_to(&pf_scratch.0).unwrap();
        drop(ks);
        engine.close().unwrap();

        let (_, pf_manifest_path, pf_manifest) = committed_manifest(&pf_scratch.0).unwrap();
        let pf_run = &pf_manifest.runs[0];
        let pf_run_path = pf_scratch.0.join(RUNS).join(run_name(pf_run.id));
        let original = fs::read(&pf_run_path).unwrap();
        let reseal_run = |bytes: &[u8]| {
            let mut copy = Manifest {
                keyspaces: pf_manifest.keyspaces.clone(),
                runs: pf_manifest.runs.clone(),
                tables: pf_manifest.tables.clone(),
                metadata: pf_manifest.metadata.clone(),
                catalog: pf_manifest.catalog.clone(),
                waiting: pf_manifest.waiting.clone(),
                ..pf_manifest
            };
            copy.runs[0].len = bytes.len() as u64;
            copy.runs[0].sum = crc(&[bytes]);
            copy.encode().unwrap()
        };
        // Tag 0 or invalid tag beside a non-empty prefix filter.
        for bad_tag in [
            0u64,
            4u64,
            2u64 | (u64::from(b'/') << 8),
            3u64 | (u64::from(b'/') << 8),
        ] {
            let mut bytes = original.clone();
            let tag_at = bytes.len() - 16;
            bytes[tag_at..tag_at + 8].copy_from_slice(&bad_tag.to_le_bytes());
            let end = bytes.len() - 4;
            let sum = crc(&[&bytes[pf_run.run_len as usize..end]]);
            bytes[end..].copy_from_slice(&sum.to_le_bytes());
            let resealed = reseal_run(&bytes);
            rejected_files(
                &pf_scratch,
                &[
                    (pf_run_path.clone(), bytes),
                    (pf_manifest_path.clone(), resealed),
                ],
                "filter",
            );
        }
        // Cleared prefix-filter bits (with valid filter CRC and file CRC):
        // membership validation against the tag's rule catches it.
        {
            let mut bytes = original.clone();
            let key_len =
                u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
                    as usize;
            let pf_start = pf_run.run_len as usize + key_len;
            let pf_end = bytes.len() - 16;
            assert!(pf_end > pf_start, "run carries a prefix filter");
            bytes[pf_start..pf_end].fill(0);
            let end = bytes.len() - 4;
            let sum = crc(&[&bytes[pf_run.run_len as usize..end]]);
            bytes[end..].copy_from_slice(&sum.to_le_bytes());
            let resealed = reseal_run(&bytes);
            rejected_files(
                &pf_scratch,
                &[
                    (pf_run_path.clone(), bytes),
                    (pf_manifest_path.clone(), resealed),
                ],
                "filter",
            );
        }
        // Truncated inside the prefix filter words.
        {
            let mut bytes = original.clone();
            bytes.truncate(bytes.len() - 20);
            rejected_files(&pf_scratch, &[(pf_run_path.clone(), bytes)], "length");
        }
    }
    // SegmentsUpTo: zero kept-levels mask, out-of-range level bit, unindexed
    // level bit claimed, and cleared filter bits are all caught at recovery.
    {
        let pf_scratch = Scratch::new("segments-up-to-damage");
        let engine = Engine::in_memory(Options::default()).unwrap();
        let ks = engine
            .keyspace_with(
                "items",
                crate::KeyspaceOptions::default().prefix_filter(
                    crate::PrefixFilter::SegmentsUpTo {
                        delim: b'/',
                        count: 2,
                    },
                ),
            )
            .unwrap();
        // 4 items x 8 locations x 4 dates = 128 records: bottom run keeps L1 (32 rec/item)
        // and drops L2 (4 rec/loc), leaving levels == 0b01.
        for item in 0..4u32 {
            for loc in 0..8u32 {
                for date in 0..4u32 {
                    ks.put(format!("i{item}/l{loc}/d{date}").as_bytes(), b"v")
                        .unwrap();
                }
            }
        }
        engine.flush().unwrap();
        engine.wait_for_compaction().unwrap();
        engine.checkpoint_to(&pf_scratch.0).unwrap();
        drop(ks);
        engine.close().unwrap();

        let (_, pf_manifest_path, pf_manifest) = committed_manifest(&pf_scratch.0).unwrap();
        let pf_run = &pf_manifest.runs[0];
        let pf_run_path = pf_scratch.0.join(RUNS).join(run_name(pf_run.id));
        let original = fs::read(&pf_run_path).unwrap();
        let key_len = u32::from_le_bytes(
            original[original.len() - 8..original.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let pf_start = pf_run.run_len as usize + key_len;
        let reseal = |mut bytes: Vec<u8>| {
            let end = bytes.len() - 4;
            let sum = crc(&[&bytes[pf_run.run_len as usize..end]]);
            bytes[end..].copy_from_slice(&sum.to_le_bytes());
            let mut copy = Manifest {
                keyspaces: pf_manifest.keyspaces.clone(),
                runs: pf_manifest.runs.clone(),
                tables: pf_manifest.tables.clone(),
                metadata: pf_manifest.metadata.clone(),
                catalog: pf_manifest.catalog.clone(),
                waiting: pf_manifest.waiting.clone(),
                ..pf_manifest
            };
            copy.runs[0].len = bytes.len() as u64;
            copy.runs[0].sum = crc(&[&bytes]);
            (bytes, copy.encode().unwrap())
        };
        // Zero mask, out-of-range bit (level 3 > count 2), and claiming dropped level 2.
        for bad_levels in [0u64, 0b101u64, 0b11u64] {
            let mut bytes = original.clone();
            bytes[pf_start..pf_start + 8].copy_from_slice(&bad_levels.to_le_bytes());
            let (bytes, resealed) = reseal(bytes);
            rejected_files(
                &pf_scratch,
                &[
                    (pf_run_path.clone(), bytes),
                    (pf_manifest_path.clone(), resealed),
                ],
                "filter",
            );
        }
        // Cleared Bloom bits after the 8-byte levels header.
        {
            let mut bytes = original.clone();
            let pf_end = bytes.len() - 16;
            assert!(pf_end > pf_start + 8);
            bytes[pf_start + 8..pf_end].fill(0);
            let (bytes, resealed) = reseal(bytes);
            rejected_files(
                &pf_scratch,
                &[
                    (pf_run_path.clone(), bytes),
                    (pf_manifest_path.clone(), resealed),
                ],
                "filter",
            );
        }
    }
    // The undamaged checkpoint still opens, with every keyspace.
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(engine.keyspaces(), ["a", "b", "c"]);
    assert_eq!(
        engine.keyspace("b").unwrap().get(b"k").unwrap().unwrap(),
        b"b2"
    );
    assert_eq!(
        (engine.keyspace("a").unwrap())
            .get(&3u32.to_be_bytes())
            .unwrap()
            .unwrap(),
        b"table"
    );
    engine.close().unwrap();
}

#[test]
fn recovery_names_an_unsupported_manifest_version() {
    let scratch = Scratch::new("manifest-version");
    let manifest = keyspace_checkpoint(&scratch);
    for version in [0, 1, 2, 3, 4, 5, 7, u32::MAX] {
        let mut bytes = manifest.encode().unwrap();
        bytes[8..12].copy_from_slice(&version.to_le_bytes());
        reseal(&mut bytes);
        rejected(
            &scratch,
            &bytes,
            &format!("unsupported manifest version {version}"),
        );
        // A manifest of another version is reported by its version, whatever
        // its length.
        rejected(
            &scratch,
            &bytes[..MANIFEST_HEADER_LEN / 2],
            &format!("unsupported manifest version {version}"),
        );
    }
    let mut bytes = manifest.encode().unwrap();
    bytes[12..16].copy_from_slice(&2u32.to_le_bytes());
    reseal(&mut bytes);
    rejected(&scratch, &bytes, "unsupported manifest flags 0x2");
}
