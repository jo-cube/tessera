//! Checkpoints and recovery through the public API: what a checkpoint holds,
//! what recovery accepts and rejects, and what a failed checkpoint leaves.
//! Interrupted publication is tested beside the code, where crashes can be
//! injected. Files go to a fresh directory under the system temporary
//! directory, which the bounded runner makes a small tmpfs.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use crate::engine::{Compression, Engine, ErrorKind, Options};
use crate::test_support::Scratch;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn contents(engine: &Engine) -> Model {
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let ks = engine.ks();
    let mut scan = reader.range(&ks, ..);
    let mut out = Model::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.insert(key.to_vec(), value.to_vec());
    }
    out
}

fn get(engine: &Engine, key: &[u8]) -> Option<Vec<u8>> {
    engine.ks().get(key).unwrap()
}

/// What [`Engine::open`] says is wrong with the file at `path`, for which it
/// refuses `dir` as corrupt.
fn damage_at(dir: &Path, path: &Path) -> String {
    let error = Engine::open(dir, Options::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
    assert_eq!(error.path(), Some(path), "{error}");
    let message = error.to_string();
    let (file, damage) = message.split_once(" is damaged: ").unwrap();
    assert!(file.ends_with(path.to_str().unwrap()), "{message}");
    damage.to_owned()
}

fn checkpoint_dirs(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "LOCK")
        .collect();
    names.sort();
    names
}

/// State in runs and the active memtable, including deletes in the
/// active table, with binary and empty keys, a large value, and deletes that
/// hide older values in runs.
fn varied_engine() -> (Engine, Model) {
    let engine = Engine::in_memory(Options {
        target_run_len: 4096,
        ..Options::default()
    })
    .unwrap();
    let mut model = Model::new();
    let mut put = |key: Vec<u8>, value: Vec<u8>| {
        engine.ks().put(&key, &value).unwrap();
        model.insert(key, value);
    };
    for i in 0..2_000u32 {
        put(i.to_be_bytes().to_vec(), format!("v{i}").into_bytes());
    }
    put(Vec::new(), b"empty key".to_vec());
    put(vec![0xFF; 40], vec![0xAB; 100_000]);
    put(vec![0], Vec::new());
    engine.flush().unwrap();
    for i in (0..2_000u32).step_by(3) {
        engine.ks().delete(&i.to_be_bytes()).unwrap();
        model.remove(&i.to_be_bytes()[..]);
    }
    engine.flush().unwrap();
    for i in (1..2_000u32).step_by(7) {
        let (key, value) = (i.to_be_bytes().to_vec(), b"newer".to_vec());
        engine.ks().put(&key, &value).unwrap();
        model.insert(key, value);
    }
    engine.ks().delete(&[0xFF; 40]).unwrap();
    model.remove(&[0xFF; 40][..]);
    (engine, model)
}

/// The manifest's exact run payload boundaries, excluding persisted
/// filters: the run entries follow the 96-byte header and the keyspace table.
fn run_payloads(dir: &Path) -> Vec<(PathBuf, usize)> {
    let current = fs::read(dir.join("CURRENT")).unwrap();
    let generation = u64::from_le_bytes(current[8..16].try_into().unwrap());
    let manifest = fs::read(dir.join(format!("ckpt-{generation:020}/MANIFEST"))).unwrap();
    let u32_at = |at: usize| u32::from_le_bytes(manifest[at..at + 4].try_into().unwrap()) as usize;
    let (table, count) = (u32_at(64), u32_at(68));
    (0..count)
        .map(|i| {
            let at = 96 + table + i * 80;
            let id = u128::from_le_bytes(manifest[at..at + 16].try_into().unwrap());
            let len = u64::from_le_bytes(manifest[at + 52..at + 60].try_into().unwrap()) as usize;
            (dir.join("runs").join(format!("{id:032x}")), len)
        })
        .collect()
}

#[test]
fn a_recovered_engine_goes_on_where_its_checkpoint_was_taken() {
    let scratch = Scratch::new("round-trip");
    let (engine, model) = varied_engine();
    let report = engine.checkpoint_to(&scratch.0).unwrap();
    assert_eq!(report.last_seq, engine.engine_stats().last_seq);
    assert!(report.records as usize >= model.len());
    assert!(report.runs > 1, "split at the target run length");
    let first = "ckpt-00000000000000000001";
    let shared = ["dicts", "runs", "tables"];
    let expected = [&["CURRENT", first][..], &shared].concat();
    assert_eq!(checkpoint_dirs(&scratch.0), expected);

    let recovered = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(contents(&recovered), model);
    let stats = recovered.engine_stats();
    assert_eq!(stats.last_seq, report.last_seq);
    assert!(stats.held_bytes > 0, "filters are restored");
    let next = recovered.ks().put_seq(b"next", b"1").unwrap();
    assert_eq!(next, report.last_seq + 1);
    let second = recovered.checkpoint_to(&scratch.0).unwrap();
    assert_eq!((second.generation, second.reclaimed), (2, 0));
    let expected = [
        &["CURRENT", first, "ckpt-00000000000000000002"][..],
        &shared,
    ]
    .concat();
    assert_eq!(checkpoint_dirs(&scratch.0), expected);
}

/// The block size decides only what new runs use. Recovered runs keep their
/// blocks until a merge writes them again.
#[test]
fn recovered_runs_keep_their_block_size_until_they_are_rewritten() {
    let with = |block_size| Options {
        block_size,
        ..Options::default()
    };
    // The decoded block one lookup leaves in a fresh reader.
    let block = |engine: &Engine| {
        let mut reader = engine.reader().unpooled();
        reader.get(&engine.ks(), &4u32.to_be_bytes()).unwrap();
        assert_eq!(reader.counters().blocks_loaded, 1);
        reader.counters().capacity
    };
    let fill = |engine: &Engine, step| {
        for i in (0..3_000u32).step_by(step) {
            let value = format!("value {} of {i}", i % 10);
            engine.ks().put(&i.to_be_bytes(), value.as_bytes()).unwrap();
        }
        engine.flush().unwrap();
    };
    let scratch = Scratch::new("block-size");
    let engine = Engine::in_memory(with(4 << 10)).unwrap();
    fill(&engine, 1);
    engine.wait_for_compaction().unwrap();
    let large = block(&engine);
    engine.checkpoint_to(&scratch.0).unwrap();

    let engine = Engine::open(&scratch.0, with(256)).unwrap();
    assert_eq!(block(&engine), large);
    fill(&engine, 7);
    assert_eq!(block(&engine), large);
    engine.wait_for_compaction().unwrap();
    assert!(block(&engine) < large);

    let refused = Engine::in_memory(with((4 << 10) + 1)).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Config);
    let message = "Options::block_size is 4097 but must be from 1 to 4096";
    assert!(refused.to_string().starts_with(message), "{refused}");
}

/// The oldest files of a key range need no filter: a get that comes to them
/// has nowhere else to look. They have none after a recovery either.
#[test]
fn bottom_runs_have_no_filters_before_and_after_a_recovery() {
    let dir = Scratch::new("bottom-no-filter");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.core.waves.freeze_time();
    for version in [b"old", b"new"] {
        for key in [b"a", b"c", b"e"] {
            engine.ks().put(key, version).unwrap();
        }
        engine.flush().unwrap();
    }
    let before = engine.engine_stats();
    assert_eq!(before.max_overlap, 2);
    assert!(before.filter_bytes > 0);
    engine.wait_for_compaction().unwrap();
    assert_eq!(engine.engine_stats().filter_bytes, 0);
    engine.checkpoint_to(&dir.0).unwrap();
    let recovered = Engine::open(&dir.0, Options::default()).unwrap();
    let after = recovered.engine_stats();
    assert_eq!(after.max_overlap, 1);
    assert_eq!(after.filter_bytes, 0);
    assert_eq!(get(&recovered, b"c").unwrap(), b"new");
    assert_eq!(get(&recovered, b"b"), None);
    // A file above them has one.
    recovered.ks().put(b"c", b"latest").unwrap();
    recovered.flush().unwrap();
    assert!(recovered.engine_stats().filter_bytes > 0);
}

/// A run of many pooled chunks is one file.
#[test]
fn a_run_spanning_many_chunks_recovers_whole() {
    let options = Options {
        compression: Compression::Uncompressed,
        partitions: Some(1),
        ..Options::default()
    };
    let scratch = Scratch::new("many-chunks");
    let engine = Engine::in_memory(options).unwrap();
    for i in 0..4_000u32 {
        let value = vec![(i % 19) as u8; 1024];
        engine.ks().put(&i.to_be_bytes(), &value).unwrap();
    }
    engine.flush().unwrap();
    engine.wait_for_compaction().unwrap();
    let report = engine.checkpoint_to(&scratch.0).unwrap();
    assert!(report.largest_run_bytes > 2 << 20, "{report:?}");
    let recovered = Engine::open(&scratch.0, options).unwrap();
    assert_eq!(contents(&recovered), contents(&engine));
}

#[test]
fn opening_a_directory_without_a_checkpoint_starts_empty_and_an_empty_engine_recovers() {
    let scratch = Scratch::new("empty");
    // A missing directory is created; nothing is written until a checkpoint.
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert!(engine.keyspaces().is_empty());
    assert_eq!(engine.metadata(), None);
    engine.ks().put(b"a", b"1").unwrap();
    engine.close().unwrap();
    assert_eq!(checkpoint_dirs(&scratch.0), Vec::<String>::new());
    let engine = Engine::open(&scratch.0, Options::default()).unwrap();
    assert!(engine.keyspaces().is_empty());
    engine.close().unwrap();
    let engine = Engine::in_memory(Options {
        last_seq: 41,
        ..Options::default()
    })
    .unwrap();
    let report = engine.checkpoint_to(&scratch.0).unwrap();
    assert_eq!((report.records, report.runs, report.last_seq), (0, 0, 41));
    let recovered = Engine::open(&scratch.0, Options::default()).unwrap();
    assert!(recovered.keyspaces().is_empty());
    assert_eq!(recovered.ks().put_seq(b"a", b"1").unwrap(), 42);
}

fn damage_fixture() -> Engine {
    let (engine, _) = varied_engine();
    // Ensure two packed files even if the first flush is still waiting.
    for key in [b"first", b"other"] {
        let mut batch = crate::WriteBatch::new();
        batch.put(&engine.ks(), key, &[7; 1024]);
        engine.ingest_sorted(&batch).unwrap();
    }
    engine
}

#[test]
fn damaged_or_missing_files_are_rejected_and_never_replaced_by_an_empty_engine() {
    let scratch = Scratch::new("damage");
    let engine = damage_fixture();
    engine.checkpoint_to(&scratch.0).unwrap();
    let ckpt = scratch.0.join("ckpt-00000000000000000001");
    let pristine: Vec<(PathBuf, Vec<u8>)> = fs::read_dir(&ckpt)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        })
        .chain(run_payloads(&scratch.0).into_iter().map(|(path, _)| {
            let bytes = fs::read(&path).unwrap();
            (path, bytes)
        }))
        .chain([(
            scratch.0.join("CURRENT"),
            fs::read(scratch.0.join("CURRENT")).unwrap(),
        )])
        .collect();
    let restore = || {
        for (path, bytes) in &pristine {
            fs::write(path, bytes).unwrap();
        }
    };
    let damage = |path: &Path| damage_at(&scratch.0, path);
    let run = run_payloads(&scratch.0)[1].0.clone();
    let manifest = ckpt.join("MANIFEST");
    let current = scratch.0.join("CURRENT");

    let mut bytes = fs::read(&run).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x10;
    fs::write(&run, &bytes).unwrap();
    assert_eq!(damage(&run), "checksum mismatch");
    restore();

    // The filters after the run are part of the file.
    let filter_at = run_payloads(&scratch.0)[1].1;
    let mut filter_damage = fs::read(&run).unwrap();
    filter_damage[filter_at] ^= 1;
    fs::write(&run, &filter_damage).unwrap();
    assert_eq!(damage(&run), "checksum mismatch");
    restore();

    fs::write(&run, &bytes[..middle]).unwrap();
    assert!(damage(&run).starts_with("length "));
    restore();

    fs::remove_file(&run).unwrap();
    assert_eq!(damage(&run), "the file is missing");
    restore();

    let bytes = fs::read(&manifest).unwrap();
    fs::write(&manifest, &bytes[..bytes.len() - 3]).unwrap();
    assert!(damage(&manifest).starts_with("length "));
    let mut flipped = bytes.clone();
    flipped[30] ^= 1;
    fs::write(&manifest, &flipped).unwrap();
    assert_eq!(damage(&manifest), "checksum mismatch");
    fs::remove_file(&manifest).unwrap();
    assert_eq!(damage(&manifest), "the file is missing");
    restore();

    fs::write(&current, b"not a checkpoint").unwrap();
    assert!(damage(&current).starts_with("length "));
    let mut bytes = pristine.last().unwrap().1.clone();
    bytes[0] ^= 1;
    fs::write(&current, &bytes).unwrap();
    // The committed generation is whole, so the error names it.
    assert_eq!(
        damage(&current),
        "the file does not start with its magic number. \
         The manifest of generation 1 beside it is whole"
    );
    restore();

    // Recovery changed nothing, and the restored checkpoint recovers.
    Engine::open(&scratch.0, Options::default()).unwrap();
}

#[test]
fn a_failed_checkpoint_leaves_the_engine_and_the_previous_checkpoint() {
    let scratch = Scratch::new("failed");
    let (engine, model) = varied_engine();
    let first = engine.checkpoint_to(&scratch.0).unwrap();
    engine.ks().put(b"later", b"x").unwrap();
    let before = engine.engine_stats();

    // A file where the run directory belongs fails the next checkpoint.
    let runs = scratch.0.join("runs");
    let aside = scratch.0.join("runs-aside");
    fs::rename(&runs, &aside).unwrap();
    fs::write(&runs, b"not a directory").unwrap();
    let error = engine.checkpoint_to(&scratch.0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Io, "{error}");
    assert!(!error.checkpoint_committed());
    fs::remove_file(&runs).unwrap();
    fs::rename(&aside, &runs).unwrap();
    assert_eq!(engine.engine_stats().last_seq, before.last_seq);
    assert_eq!(get(&engine, b"later"), Some(b"x".to_vec()));
    let recovered = Engine::open(&scratch.0, Options::default()).unwrap();
    assert_eq!(contents(&recovered), model);
    assert_eq!(recovered.engine_stats().last_seq, first.last_seq);
    drop(recovered);

    // The next checkpoint takes a new generation and succeeds.
    let next = engine.checkpoint_to(&scratch.0).unwrap();
    assert!(next.generation > first.generation);
    assert_eq!(
        get(
            &Engine::open(&scratch.0, Options::default()).unwrap(),
            b"later"
        ),
        Some(b"x".to_vec())
    );
}

/// A file longer than its manifest entry or format allows is refused before
/// it is read into memory: here sparse files far larger than the memory the
/// tests run in.
#[test]
fn oversized_files_are_refused_before_they_are_read() {
    let scratch = Scratch::new("oversized");
    let engine = damage_fixture();
    engine.checkpoint_to(&scratch.0).unwrap();
    let generation = scratch.0.join(format!("ckpt-{:020}", 1));
    for path in [
        scratch.0.join("CURRENT"),
        generation.join("MANIFEST"),
        run_payloads(&scratch.0)[0].0.clone(),
    ] {
        let original = fs::read(&path).unwrap();
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(64 << 30)
            .unwrap();
        let damage = damage_at(&scratch.0, &path);
        assert!(
            damage.starts_with("length 68719476736 bytes"),
            "{}: {damage}",
            path.display()
        );
        fs::write(&path, original).unwrap();
    }
    Engine::open(&scratch.0, Options::default()).unwrap();
}

/// Nothing but a checkpoint writes: closing or dropping an engine, also one
/// recovered from a checkpoint, writes no new one, so what was written
/// after recovery is gone at the next recovery, and the lock is free.
#[test]
fn close_and_drop_write_nothing() {
    let scratch = Scratch::new("close-recovered");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"kept", b"1").unwrap();
    engine.checkpoint_to(&scratch.0).unwrap();
    engine.close().unwrap();

    for close in [true, false] {
        let engine = Engine::open(&scratch.0, Options::default()).unwrap();
        engine.ks().put(b"lost", b"2").unwrap();
        if close {
            engine.close().unwrap();
        } else {
            drop(engine);
        }
        let engine = Engine::open(&scratch.0, Options::default()).unwrap();
        assert!(engine.ks().get(b"kept").unwrap().is_some());
        assert!(engine.ks().get(b"lost").unwrap().is_none());
        engine.close().unwrap();
    }
}
