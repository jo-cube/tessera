//! Commit, recovery and concurrency of checkpoints, with faults injected at
//! each step.
use super::*;
use crate::engine::{Engine, ErrorKind};
use crate::test_support::{HANG_GUARD, Rng, Scratch};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::JoinHandle;

#[test]
fn recovery_gives_the_same_engine_at_any_thread_count() {
    let dir = scratch("recovery-threads");
    let engine = Engine::in_memory(Options::default()).unwrap();
    let named = engine.keyspace("named").unwrap();
    for i in 0..8u8 {
        engine.ks().put(&[i], &[i; 256]).unwrap();
        named.put(&[i % 3], &[i; 128]).unwrap();
        engine.flush().unwrap();
    }
    engine.ks().delete(&[0]).unwrap();
    engine.checkpoint_to_with(&dir, Some(b"offsets")).unwrap();
    let expected = state(&engine);
    let expected_named = snapshot_state(&engine.snapshot(), &named);
    drop(named);
    engine.close().unwrap();
    assert!(manifest(&dir).runs.len() > 4);
    for memory_limit in [None, Some(2 << 20)] {
        for background_threads in [1, 2, 4] {
            let recovered = Engine::open(
                &dir,
                Options {
                    background_threads,
                    memory_limit,
                    ..Options::default()
                },
            )
            .unwrap();
            assert_eq!(state(&recovered), expected);
            let named = recovered.existing_keyspace("named").unwrap().unwrap();
            assert_eq!(
                snapshot_state(&recovered.snapshot(), &named),
                expected_named
            );
            assert_eq!(recovered.metadata().as_deref(), Some(b"offsets".as_slice()));
            drop(named);
            recovered.close().unwrap();
        }
    }
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn recovery_reports_damage_in_manifest_order_at_each_thread_count() {
    let dir = scratch("recovery-error-order");
    let engine = Engine::in_memory(Options::default()).unwrap();
    for i in 0..5u8 {
        let mut batch = crate::engine::WriteBatch::new();
        batch.put(&engine.ks(), &[i], &[i; 1024]);
        engine.ingest_sorted(&batch).unwrap();
    }
    engine.checkpoint_to(&dir).unwrap();
    engine.close().unwrap();
    let (path, mut manifest) = committed(&dir);
    assert_eq!(manifest.runs.len(), 5);
    let damaged = Folder::Runs.path(&dir, manifest.runs[1].id);
    let mut data = fs::read(&damaged).unwrap();
    data[0] ^= 1;
    manifest.runs[1].sum = crc(&[&data]);
    fs::write(&damaged, data).unwrap();
    fs::remove_file(Folder::Runs.path(&dir, manifest.runs[3].id)).unwrap();
    fs::write(dir.join(LOCK), []).unwrap();
    for assembly_error in [false, true] {
        if assembly_error {
            manifest.runs[0].bounds = Some((vec![255], vec![255]));
        }
        fs::write(&path, manifest.encode().unwrap()).unwrap();
        let before = files(&dir);
        let expected_path = if assembly_error {
            Folder::Runs.path(&dir, manifest.runs[0].id)
        } else {
            damaged.clone()
        };
        let mut first = None;
        for background_threads in [1, 2, 4] {
            let error = Engine::open(
                &dir,
                Options {
                    background_threads,
                    ..Options::default()
                },
            )
            .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Corruption);
            assert_eq!(error.path(), Some(expected_path.as_path()));
            let message = error.to_string();
            assert_eq!(first.get_or_insert_with(|| message.clone()), &message);
            assert_eq!(files(&dir), before);
        }
    }
    fs::remove_dir_all(dir).unwrap();
}

/// A refused generation is never replaced by the one before it, but the error
/// says that this one is there, whichever file is damaged.
#[test]
fn an_error_about_damage_names_the_generation_before() {
    let dir = Scratch::new("earlier-generation");
    let dir = &dir.0;
    let engine = Engine::in_memory(Options::default()).unwrap();
    let named = |error: Error| {
        assert_eq!(error.kind(), ErrorKind::Corruption);
        (error
            .to_string()
            .split_once(". The manifest of generation "))
        .map(|(_, rest)| rest.split(' ').next().unwrap().to_owned())
    };
    for generation in 1..=3u64 {
        engine.ks().put(b"key", &generation.to_le_bytes()).unwrap();
        engine.checkpoint_to(dir).unwrap();
        let (path, manifest) = committed(dir);
        assert_eq!(manifest.generation, generation);
        let earlier = (generation > 1).then(|| (generation - 1).to_string());
        let table = Folder::Tables.path(dir, manifest.tables.last().unwrap().id);
        for path in [table, path, dir.join(CURRENT)] {
            let bytes = fs::read(&path).unwrap();
            fs::write(&path, &bytes[1..]).unwrap();
            let error = refused(dir, &Options::default());
            assert_eq!(error.path(), Some(path.as_path()));
            // Without CURRENT, the newest generation left is named.
            let expected = if path.ends_with(CURRENT) {
                Some(generation.to_string())
            } else {
                earlier.clone()
            };
            assert_eq!(named(error), expected, "{}", path.display());
            fs::write(&path, bytes).unwrap();
        }
    }
}

#[test]
fn recovery_with_an_exhausted_run_counter_can_flush_and_checkpoint() {
    let dir = scratch("exhausted-run-counter");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"old").unwrap();
    engine.checkpoint_to(&dir).unwrap();
    engine.close().unwrap();
    let (path, mut manifest) = committed(&dir);
    manifest.next_run_id = u64::MAX;
    fs::write(path, manifest.encode().unwrap()).unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    for key in [b"b", b"c"] {
        recovered.ks().put(key, b"new").unwrap();
        recovered.flush().unwrap();
    }
    let expected = state(&recovered);
    recovered.checkpoint().unwrap();
    recovered.close().unwrap();
    let again = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&again), expected);
    again.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Every file under `dir` with its length and contents, to show that a
/// failed open changed nothing.
pub(super) fn files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    let mut pending = vec![dir.to_owned()];
    while let Some(at) = pending.pop() {
        for entry in fs::read_dir(&at).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                out.push((path.clone(), fs::read(&path).unwrap()));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn a_worker_that_cannot_start_leaves_the_directory_as_it_was() {
    let fail_next = || crate::engine::worker::tests::FAIL_SPAWN.with(|f| f.set(true));
    let options = Options::default();
    let checkpoint = scratch("spawn-failure-checkpoint");
    let engine = Engine::in_memory(options).unwrap();
    engine.ks().put(b"k", b"checkpointed").unwrap();
    engine.checkpoint_to(&checkpoint).unwrap();
    engine.close().unwrap();
    let before = files(&checkpoint);
    fail_next();
    let refused = Engine::open(&checkpoint, options).map(drop);
    assert_eq!(refused.unwrap_err().kind(), ErrorKind::Io);
    // Apart from the empty lock file `open` creates.
    let lock = (checkpoint.join(LOCK), Vec::new());
    let after: Vec<_> = files(&checkpoint)
        .into_iter()
        .filter(|file| *file != lock)
        .collect();
    assert_eq!(after, before);
    let engine = Engine::open(&checkpoint, options).unwrap();
    assert_eq!(engine.ks().get(b"k").unwrap().unwrap(), b"checkpointed");
    engine.close().unwrap();
    fs::remove_dir_all(&checkpoint).unwrap();
}

/// Calls `hook` at each [`Step`] of this thread's commits while `run` runs.
pub(super) fn on_step<T>(
    hook: impl FnMut(Step) -> io::Result<()> + 'static,
    run: impl FnOnce() -> T,
) -> T {
    ON_STEP.with(|at| *at.borrow_mut() = Some(Box::new(hook)));
    let out = run();
    ON_STEP.with(|at| *at.borrow_mut() = None);
    out
}

/// Runs `commit` in a thread of its own, where it waits once the state is
/// pinned. The receiver tells when it does, the sender lets it go on.
fn paused_when_pinned<T: Send + 'static>(
    commit: impl FnOnce() -> T + Send + 'static,
) -> (JoinHandle<T>, Receiver<()>, Sender<()>) {
    let (ready_tx, ready_rx) = channel();
    let (resume_tx, resume_rx) = channel::<()>();
    let hook = move |step| {
        if step == Step::Pinned {
            ready_tx.send(()).unwrap();
            resume_rx.recv().unwrap();
        }
        Ok(())
    };
    let thread = std::thread::spawn(move || on_step(hook, commit));
    (thread, ready_rx, resume_tx)
}

/// Every step at which a crash can stop a commit, and whether the new
/// generation is then committed.
pub(super) const CRASHES: [(Step, bool); 6] = [
    (Step::FileWritten, false),
    (Step::FileNamed, false),
    (Step::Manifest, false),
    (Step::Rename, false),
    (Step::Renamed, true),
    (Step::Reclaim, true),
];

/// Runs `commit` in `dir` as a process that dies at `step`: neither that
/// step nor any later one succeeds, and a file it was writing is cut short.
pub(super) fn crash_at<T>(dir: &Path, step: Step, commit: impl FnOnce() -> T) -> T {
    let runs = dir.join(RUNS);
    let hook = move |at| {
        if at < step {
            return Ok(());
        }
        if at == Step::FileWritten {
            for entry in fs::read_dir(&runs)? {
                let path = entry?.path();
                if path.extension().is_some_and(|name| name == "tmp") {
                    OpenOptions::new().write(true).open(path)?.set_len(1)?;
                }
            }
        }
        Err(io::Error::other("the process died"))
    };
    on_step(hook, commit)
}

/// How the rename of CURRENT fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RenameFault {
    /// Nothing changes.
    Fails,
    /// It takes effect, then reports an error.
    FailsAfterEffect,
    /// Nothing changes, and CURRENT cannot be read back.
    FailsUnread,
    /// It takes effect, then reports an error, and CURRENT cannot be read
    /// back.
    FailsAfterEffectUnread,
}

/// Runs `commit` in `dir` with files moved right before the rename, so that
/// the real one fails as `fault` says. An unreadable CURRENT is back after it.
fn failing_rename<T>(dir: &Path, fault: RenameFault, commit: impl FnOnce() -> T) -> T {
    let (tmp, current) = (dir.join(CURRENT_TMP), dir.join(CURRENT));
    let aside = dir.join("CURRENT.aside");
    let hook = {
        let (current, aside) = (current.clone(), aside.clone());
        move |step| {
            if step == Step::Rename {
                match fault {
                    RenameFault::Fails => fs::remove_file(&tmp)?,
                    RenameFault::FailsAfterEffect => fs::rename(&tmp, &current)?,
                    RenameFault::FailsUnread => {
                        fs::remove_file(&tmp)?;
                        fs::rename(&current, &aside)?;
                    }
                    RenameFault::FailsAfterEffectUnread => {
                        fs::rename(&tmp, &aside)?;
                        fs::remove_file(&current)?;
                    }
                }
            }
            Ok(())
        }
    };
    let out = on_step(hook, commit);
    if aside.exists() {
        fs::rename(aside, current).unwrap();
    }
    out
}

pub(super) fn scratch(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("tessera-crash-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&path);
    path
}

pub(super) fn state(engine: &Engine) -> Vec<(Vec<u8>, Vec<u8>)> {
    snapshot_state(&engine.snapshot(), &engine.ks())
}

pub(super) fn snapshot_state(
    snapshot: &crate::Snapshot,
    ks: &crate::Keyspace,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut reader = snapshot.reader();
    let mut scan = reader.range(ks, ..);
    let mut out = Vec::new();
    while let Some((key, value)) = scan.next().unwrap() {
        out.push((key.to_vec(), value.to_vec()));
    }
    out
}

fn entries(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != LOCK)
        .collect();
    names.sort();
    names
}

/// A rename of CURRENT that reports an error is judged by what CURRENT
/// names afterwards. One that took effect is a commit, and its generation
/// is kept; one that did not leaves the previous commit and removes the
/// new generation. Either way the next checkpoint commits normally.
#[test]
fn a_rename_error_after_its_effect_keeps_the_new_generation() {
    // The fault, whether the commit took effect, and whether the new
    // generation is kept: always when committed, and when CURRENT cannot
    // be read back to tell.
    for (fault, committed, kept) in [
        (RenameFault::Fails, false, false),
        (RenameFault::FailsAfterEffect, true, true),
        (RenameFault::FailsUnread, false, true),
    ] {
        let dir = scratch(&format!("{fault:?}"));
        let engine = Engine::in_memory(Options::default()).unwrap();
        engine.ks().put(b"a", b"old").unwrap();
        engine.checkpoint_to(&dir).unwrap();
        let old = state(&engine);
        engine.ks().put(b"a", b"new").unwrap();
        engine.ks().put(b"b", b"new").unwrap();
        let new = state(&engine);

        let error = failing_rename(&dir, fault, || engine.checkpoint_to(&dir)).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Io, "{fault:?}: {error}");
        assert_eq!(error.checkpoint_committed(), committed, "{fault:?}");
        assert_eq!(manifest(&dir).generation, if committed { 2 } else { 1 });
        assert!(checkpoint_dir(&dir, 1).exists(), "{fault:?}");
        assert_eq!(checkpoint_dir(&dir, 2).exists(), kept, "{fault:?}");
        assert!(!dir.join(CURRENT_TMP).exists(), "{fault:?}");
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        let expected = if committed { &new } else { &old };
        assert_eq!(&state(&recovered), expected, "{fault:?}");
        drop(recovered);

        let report = engine.checkpoint_to(&dir).unwrap();
        assert_eq!(report.generation, if kept { 3 } else { 2 });
        assert_eq!(report.reclaimed, usize::from(kept), "{fault:?}");
        if kept {
            // The next commit reclaims the generation that neither it
            // nor its predecessor names.
            let stale = if committed { 1 } else { 2 };
            assert!(!checkpoint_dir(&dir, stale).exists(), "{fault:?}");
        }
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(state(&recovered), new, "{fault:?}");
        drop(recovered);
        fs::remove_dir_all(&dir).unwrap();
    }
}

/// Opening or checkpointing into a missing directory creates it and every
/// missing folder above it, and syncs the folder that holds each new entry;
/// an existing directory syncs none. What a power loss would do is not tested.
#[test]
fn creating_the_directory_syncs_the_parent_of_every_new_folder() {
    let root = scratch("create-dir");
    fs::create_dir(&root).unwrap();
    let opened = root.join("open").join("deep").join("store");
    let copied = root.join("copy");
    let synced = || SYNCED_PARENTS.with(|synced| std::mem::take(&mut *synced.borrow_mut()));
    synced();

    let engine = Engine::open(&opened, Options::default()).unwrap();
    let mut parents = synced();
    parents.sort();
    assert_eq!(
        parents,
        [
            root.clone(),
            root.join("open"),
            root.join("open").join("deep")
        ]
    );
    engine.ks().put(b"key", b"value").unwrap();
    engine.checkpoint().unwrap();
    engine.checkpoint_to(&copied).unwrap();
    assert_eq!(synced(), [root.as_path()]);
    engine.checkpoint_to(&copied).unwrap();
    drop(engine);
    for dir in [&opened, &copied] {
        let recovered = Engine::open(dir, Options::default()).unwrap();
        assert_eq!(state(&recovered), [(b"key".to_vec(), b"value".to_vec())]);
    }
    assert_eq!(synced(), Vec::<PathBuf>::new());
    fs::remove_dir_all(&root).unwrap();
}

/// A reused run file of the wrong length is rewritten from memory at the
/// next checkpoint, which then recovers.
#[test]
fn a_run_file_of_the_wrong_length_is_rewritten_at_the_next_checkpoint() {
    let dir = scratch("wrong-length");
    let engine = Engine::in_memory(Options::default()).unwrap();
    for key in [b"a", b"b"] {
        engine.ks().put(key, b"value").unwrap();
        engine.flush().unwrap();
    }
    let first = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(first.runs_written, 2);
    let runs = manifest(&dir).runs;
    let damaged = Folder::Runs.path(&dir, runs[0].id);
    let file = OpenOptions::new().write(true).open(&damaged).unwrap();
    file.set_len(runs[0].len - 1).unwrap();
    drop(file);
    assert!(Engine::open(&dir, Options::default()).is_err());

    engine.ks().put(b"c", b"later").unwrap();
    let report = engine.checkpoint_to(&dir).unwrap();
    // The damaged run is rewritten, the other reused; `c` is in a table file.
    assert_eq!((report.runs_written, report.runs_reused), (1, 1));
    assert_eq!(fs::metadata(&damaged).unwrap().len(), runs[0].len);
    assert!(
        !Folder::Runs
            .path(&dir, runs[0].id)
            .with_extension("tmp")
            .exists()
    );
    let expected = state(&engine);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    drop(recovered);
    fs::remove_dir_all(&dir).unwrap();
}

/// A keyspace's name and records.
pub(super) type NamedRecords = (String, Vec<(Vec<u8>, Vec<u8>)>);

/// Every live keyspace's records, by name.
pub(super) fn every_keyspace(engine: &Engine) -> Vec<NamedRecords> {
    let snapshot = engine.snapshot();
    engine
        .keyspaces()
        .into_iter()
        .map(|name| {
            let records = snapshot_state(&snapshot, &engine.keyspace(&name).unwrap());
            (name, records)
        })
        .collect()
}

/// Compare the saved IDs and names, including recreated keyspaces.
fn shape(engine: &Engine) -> Vec<(u32, String)> {
    engine
        .core
        .read_state()
        .keyspaces
        .iter()
        .map(|(&id, s)| (id, s.name.to_string()))
        .collect()
}
fn rich_engine() -> Engine {
    let engine = Engine::in_memory(Options {
        memtable_size: 1 << 20,
        target_run_len: 64 << 10,
        background_threads: 1,
        ..Options::default()
    })
    .unwrap();
    for key in (0..256u16).rev() {
        engine.ks().put(&key.to_be_bytes(), &[1; 128]).unwrap();
    }
    engine.flush().unwrap();
    let other = engine.keyspace("other").unwrap();
    other.put(b"o", b"plain").unwrap();
    let mut batch = crate::engine::WriteBatch::new();
    batch.put(&other, b"i1", b"ingested");
    batch.put(&other, b"i2", b"ingested");
    engine.ingest_sorted(&batch).unwrap();
    engine
        .keyspace("gone")
        .unwrap()
        .put(b"g", b"dropped")
        .unwrap();
    engine.flush().unwrap();
    assert!(engine.drop_keyspace("gone").unwrap());
    engine
        .keyspace("gone")
        .unwrap()
        .put(b"g", b"recreated")
        .unwrap();
    engine
}

/// A crash at each boundary of a checkpoint leaves `CURRENT` naming one
/// complete generation. Recovery must return its exact records, keyspace
/// names and IDs, including a dropped and recreated keyspace. The next
/// checkpoint removes what the crash left and commits normally.
#[test]
fn a_crash_at_each_boundary_leaves_one_recoverable_checkpoint() {
    for (crash, committed) in CRASHES {
        let dir = scratch(&format!("rich-{crash:?}"));
        let engine = rich_engine();
        // Include the recreated keyspace in the first set of files.
        engine.flush().unwrap();
        engine.checkpoint_to(&dir).unwrap();
        let (old, old_shape) = (every_keyspace(&engine), shape(&engine));
        for key in 0..16u16 {
            engine.ks().put(&key.to_be_bytes(), &[2; 128]).unwrap();
        }
        let mut batch = crate::engine::WriteBatch::new();
        batch.put(&engine.keyspace("other").unwrap(), b"i3", b"ingested later");
        engine.ingest_sorted(&batch).unwrap();
        assert!(engine.drop_keyspace("gone").unwrap());
        engine.keyspace("again").unwrap().put(b"a", b"new").unwrap();
        // Flushed, so that the checkpoint writes runs to crash between.
        engine.flush().unwrap();
        let new = every_keyspace(&engine);

        let error = crash_at(&dir, crash, || engine.checkpoint_to(&dir)).unwrap_err();
        assert_eq!(error.checkpoint_committed(), committed, "{crash:?}");
        let attempted = shape(&engine);
        let (expected, expected_shape) = if committed {
            (&new, &attempted)
        } else {
            (&old, &old_shape)
        };
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(&every_keyspace(&recovered), expected, "{crash:?}");
        assert_eq!(&shape(&recovered), expected_shape, "{crash:?}");
        drop(recovered);

        let report = engine.checkpoint_to(&dir).unwrap();
        assert_eq!((report.generation, report.reclaimed), (3, 1), "{crash:?}");
        assert_eq!(
            entries(&dir),
            [
                CURRENT.to_owned(),
                format!("{PREFIX}{:020}", if committed { 2 } else { 1 }),
                format!("{PREFIX}{:020}", 3),
                DICTS.to_owned(),
                RUNS.to_owned(),
                TABLES.to_owned()
            ],
            "{crash:?}"
        );
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(every_keyspace(&recovered), new, "{crash:?}");
        assert_eq!(shape(&recovered), shape(&engine), "{crash:?}");
        drop(recovered);
        fs::remove_dir_all(&dir).unwrap();
    }
}

/// An open engine holds the directory's lock for its life: a second
/// open, or another process's lock, is refused until it is released.
#[test]
fn the_lock_keeps_a_second_user_out() {
    let dir = scratch("lock");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"1").unwrap();
    engine.checkpoint_to(&dir).unwrap();
    // A lock taken through another open file description conflicts like
    // another process's.
    let held = lock(&dir).unwrap().unwrap();
    let error = Engine::open(&dir, Options::default()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Locked);
    assert_eq!(error.path(), Some(dir.as_path()));
    drop(held);
    let first = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(
        Engine::open(&dir, Options::default()).unwrap_err().kind(),
        ErrorKind::Locked
    );
    assert_eq!(lock(&dir).unwrap().map(drop), Err(()));
    first.close().unwrap();
    let second = Engine::open(&dir, Options::default()).unwrap();
    drop(second);
    Engine::open(&dir, Options::default()).unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

/// An I/O error while writing a run file, after an earlier run of the
/// same checkpoint was renamed into place, leaves CURRENT and the engine
/// as they were; the next checkpoint reuses the file already written.
#[test]
fn an_error_between_run_files_cleans_up_and_the_next_checkpoint_reuses_them() {
    let dir = scratch("error-between-runs");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"committed").unwrap();
    engine.flush().unwrap();
    engine.checkpoint_to(&dir).unwrap();
    let old = state(&engine);
    for key in [b"b", b"c"] {
        engine.ks().put(key, b"later").unwrap();
        engine.flush().unwrap();
    }
    let ids: Vec<u128> = {
        let pool = &engine.core.waves;
        pool.picture(engine.ks().id())
            .unwrap()
            .packed_runs()
            .iter()
            .map(|r| r.checkpoint(new_run_id).0)
            .collect()
    };
    assert_eq!(ids.len(), 3);
    // A directory where the last run's temporary file goes cannot be
    // removed as a file, so writing that run fails.
    let obstacle = Folder::Runs.path(&dir, ids[2]).with_extension("tmp");
    fs::create_dir(&obstacle).unwrap();
    fs::write(obstacle.join("inside"), b"x").unwrap();
    let error = engine.checkpoint_to(&dir).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Io, "{error}");
    assert!(!error.checkpoint_committed());
    assert_eq!(manifest(&dir).generation, 1);
    assert!(!checkpoint_dir(&dir, 2).exists());
    assert!(Folder::Runs.path(&dir, ids[1]).exists());
    assert!(!Folder::Runs.path(&dir, ids[2]).exists());
    let expected = state(&engine);
    assert_ne!(expected, old);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), old);
    drop(recovered);

    fs::remove_dir_all(&obstacle).unwrap();
    let report = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(report.generation, 2);
    assert_eq!((report.runs_written, report.runs_reused), (1, 2));
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    drop(recovered);
    fs::remove_dir_all(&dir).unwrap();
}

/// Why the checkpoint in `dir` does not open with `options`.
pub(super) fn refused(dir: &Path, options: &Options) -> Error {
    recover(dir, options).err().expect("the checkpoint opens")
}

/// The committed manifest and its path.
pub(super) fn committed(dir: &Path) -> (PathBuf, Manifest) {
    committed_manifest(dir, None).unwrap().unwrap()
}

pub(super) fn manifest(dir: &Path) -> Manifest {
    committed(dir).1
}

fn compact_all(engine: &Engine) {
    engine.wait_for_compaction().unwrap();
}

#[test]
fn incremental_checkpoints_write_only_new_runs_and_gc_keeps_two_commits() {
    let dir = scratch("incremental");
    let options = Options {
        compression: super::super::Compression::Uncompressed,
        target_run_len: 1 << 20,
        ..Options::default()
    };
    let engine = Engine::in_memory(options).unwrap();
    for i in 0..1_000u32 {
        engine.ks().put(&i.to_be_bytes(), b"original").unwrap();
    }
    engine.flush().unwrap();
    let pool = &engine.core.waves;
    let runs: Vec<_> = pool
        .picture(engine.ks().id())
        .unwrap()
        .packed_runs()
        .into_iter()
        .map(|run| (run.checkpoint(new_run_id).0, run))
        .collect();
    let expected: Vec<_> = runs
        .iter()
        .map(|(id, run)| {
            let mut bytes = Vec::new();
            encode_run(run, &mut bytes).unwrap();
            (*id, bytes)
        })
        .collect();
    assert_eq!(expected.len(), 1);
    drop(runs);
    let first = engine.checkpoint_to(&dir).unwrap();
    assert_eq!((first.runs_written, first.runs_reused), (1, 0));
    assert_eq!(first.bytes_reused, 0);
    for (id, bytes) in &expected {
        assert_eq!(&fs::read(Folder::Runs.path(&dir, *id)).unwrap(), bytes);
    }
    let original = manifest(&dir);
    // Keep the overwrite as a waiting key stream and value file
    // until the second checkpoint has captured both.
    *pool.before.lock().unwrap() = Some(Arc::new(|piece| {
        if piece.kind == crate::engine::planner::Kind::Gather {
            return Err(crate::engine::CompactionError::Stale);
        }
        Ok(())
    }));
    for i in 0..10u32 {
        engine.ks().put(&i.to_be_bytes(), b"changed").unwrap();
    }
    engine.flush().unwrap();
    assert!(engine.wait_for_compaction().is_err());
    let second = engine.checkpoint_to(&dir).unwrap();
    let second_manifest = manifest(&dir);
    assert_eq!(
        (
            second.runs_written,
            second.runs_reused,
            second.files_deleted
        ),
        (2, 1, 0)
    );
    assert_eq!(second.bytes_reused, original.runs[0].len);
    assert_eq!(
        second.bytes_written,
        second_manifest
            .runs
            .iter()
            .skip(1)
            .map(|r| r.len)
            .sum::<u64>()
            + second_manifest.waiting.iter().map(|w| w.len).sum::<u64>()
            + second_manifest.encode().unwrap().len() as u64
    );
    assert!(second.bytes_written < first.bytes_written / 10);
    for (id, bytes) in &expected {
        assert_eq!(&fs::read(Folder::Runs.path(&dir, *id)).unwrap(), bytes);
    }

    assert_eq!(second_manifest.waiting.len(), 2);
    *pool.before.lock().unwrap() = None;
    pool.tidy(&engine.core);
    let third = engine.checkpoint_to(&dir).unwrap();
    let third_manifest = manifest(&dir);
    assert_eq!(
        (third.runs_written, third.runs_reused, third.files_deleted),
        (1, 0, 0)
    );
    assert_eq!(
        third.bytes_written,
        third_manifest.runs[0].len + third_manifest.encode().unwrap().len() as u64
    );
    // The preceding committed generation still recovers after GC.
    fs::write(dir.join(CURRENT), encode_current(second.generation)).unwrap();
    let previous = Engine::open(&dir, options).unwrap();
    assert_eq!(state(&previous), state(&engine));
    previous.close().unwrap();
    fs::write(dir.join(CURRENT), encode_current(third.generation)).unwrap();

    let fourth = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(
        (
            fourth.runs_written,
            fourth.runs_reused,
            fourth.files_deleted
        ),
        (0, 1, 3)
    );
    assert_eq!(
        fourth.bytes_written,
        manifest(&dir).encode().unwrap().len() as u64
    );
    assert_eq!(fourth.bytes_reused, third_manifest.runs[0].len);
    for entry in &second_manifest.runs {
        assert!(!Folder::Runs.path(&dir, entry.id).exists());
    }
    for entry in &second_manifest.waiting {
        assert!(!Folder::Runs.path(&dir, entry.id).exists());
    }
    // Recovery preserves IDs and the persisted filter exactly, allowing a
    // metadata-only checkpoint without rehashing any keys or rewriting files.
    let recovered = Engine::open(&dir, options).unwrap();
    let pool = &recovered.core.waves;
    let runs = pool.picture(recovered.ks().id()).unwrap().packed_runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].filter_build_bytes(), 0);
    let fifth = recovered.checkpoint_to(&dir).unwrap();
    assert_eq!(
        (fifth.runs_written, fifth.runs_reused, fifth.files_deleted),
        (0, 1, 0)
    );
    assert_eq!(fifth.bytes_reused, fourth.bytes_reused);
    assert_eq!(manifest(&dir).runs, third_manifest.runs);
    assert_eq!(state(&recovered), state(&engine));
    for (name, report) in [
        ("first", first),
        ("second", second),
        ("third", third),
        ("fourth", fourth),
        ("recovered", fifth),
    ] {
        eprintln!(
            "{name}: written={} reused={} runs_written={} runs_reused={} deleted={}",
            report.bytes_written,
            report.bytes_reused,
            report.runs_written,
            report.runs_reused,
            report.files_deleted
        );
    }
    recovered.close().unwrap();
    engine.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// A run-named entry that GC cannot remove counts as unreclaimed at each
/// commit, and the first commit after it becomes removable removes it.
#[test]
fn a_failed_reclaim_is_retried_after_the_next_commit() {
    let dir = scratch("reclaim-retry");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"1").unwrap();
    engine.checkpoint_to(&dir).unwrap();
    let stale = dir.join(RUNS).join("f".repeat(32));
    fs::create_dir(&stale).unwrap();
    fs::write(stale.join("inside"), b"x").unwrap();
    for value in [b"2", b"3"] {
        engine.ks().put(b"a", value).unwrap();
        let report = engine.checkpoint_to(&dir).unwrap();
        assert_eq!(report.unreclaimed, 1);
        assert!(stale.exists());
    }
    fs::remove_dir_all(&stale).unwrap();
    fs::write(&stale, b"now a removable file").unwrap();
    engine.ks().put(b"a", b"4").unwrap();
    let report = engine.checkpoint_to(&dir).unwrap();
    assert_eq!(report.unreclaimed, 0);
    assert!(!stale.exists());
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), state(&engine));
    drop(recovered);
    fs::remove_dir_all(&dir).unwrap();
}

/// A damaged `CURRENT` found by the next checkpoint is reported as
/// corruption, not as a failed filesystem operation, and nothing is written.
#[test]
fn a_damaged_current_fails_the_next_checkpoint_as_corruption() {
    let dir = scratch("damaged-current");
    let engine = Engine::in_memory(Options::default()).unwrap();
    engine.ks().put(b"a", b"1").unwrap();
    engine.checkpoint_to(&dir).unwrap();
    fs::write(dir.join(CURRENT), b"not a CURRENT file").unwrap();
    let error = engine.checkpoint_to(&dir).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Corruption, "{error}");
    assert_eq!(error.path(), Some(dir.join(CURRENT).as_path()));
    assert!(!checkpoint_dir(&dir, 2).exists());
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn metadata_commits_with_its_checkpoint_and_carries_forward() {
    let dir = scratch("metadata");
    let engine = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(engine.metadata(), None);
    engine.ks().put(b"offset", b"value").unwrap();
    let metadata = b"kafka/partition-7=12345\0\xff";
    engine.checkpoint_with(metadata).unwrap();
    assert_eq!(engine.metadata().as_deref(), Some(&metadata[..]));
    let expected = state(&engine);
    let ceiling = engine.engine_stats().last_seq;
    engine.close().unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(recovered.metadata().as_deref(), Some(&metadata[..]));
    assert_eq!(recovered.engine_stats().last_seq, ceiling);
    assert_eq!(state(&recovered), expected);
    // A plain checkpoint keeps the metadata; empty metadata is kept too.
    recovered.ks().put(b"more", b"value").unwrap();
    recovered.checkpoint().unwrap();
    recovered.close().unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(recovered.metadata().as_deref(), Some(&metadata[..]));
    recovered.checkpoint_with(b"").unwrap();
    let generation = manifest(&dir).generation;
    let error = recovered
        .checkpoint_with(&vec![0; MAX_METADATA_LEN + 1])
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(!error.checkpoint_committed());
    assert_eq!(manifest(&dir).generation, generation);
    assert_eq!(recovered.metadata().as_deref(), Some(&b""[..]));
    recovered.close().unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(recovered.metadata().as_deref(), Some(&b""[..]));
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Through `Engine::checkpoint_with`, which `checkpoint_to` bypasses: the
/// engine reports the metadata of whichever generation a crash or a
/// rename error at each point leaves committed. A plain checkpoint carries
/// the committed blob, even after a commit whose outcome was unknown left
/// the engine reporting the older one.
#[test]
fn metadata_follows_the_commit_point_at_each_fault() {
    #[derive(Clone, Copy, Debug)]
    enum Fault {
        Crash(Step),
        Rename(RenameFault),
    }
    // The fault, whether the error reports a commit, and whether CURRENT
    // names the new generation.
    let crashes = CRASHES.map(|(step, committed)| (Fault::Crash(step), committed, committed));
    let renames = [
        (RenameFault::Fails, false, false),
        (RenameFault::FailsAfterEffect, true, true),
        (RenameFault::FailsAfterEffectUnread, false, true),
    ]
    .map(|(fault, reported, committed)| (Fault::Rename(fault), reported, committed));
    for (fault, reported, committed) in crashes.into_iter().chain(renames) {
        let dir = scratch(&format!("metadata-{fault:?}"));
        let engine = Engine::open(&dir, Options::default()).unwrap();
        engine.ks().put(b"a", b"one").unwrap();
        engine.checkpoint_with(b"one").unwrap();
        engine.ks().put(b"b", b"two").unwrap();
        // Flushed, so that the checkpoint writes a run to crash in.
        engine.flush().unwrap();
        let commit = || engine.checkpoint_with(b"two");
        let error = match fault {
            Fault::Crash(step) => crash_at(&dir, step, commit),
            Fault::Rename(fault) => failing_rename(&dir, fault, commit),
        }
        .unwrap_err();
        assert_eq!(error.checkpoint_committed(), reported, "{fault:?}");
        let shown: &[u8] = if reported { b"two" } else { b"one" };
        assert_eq!(engine.metadata().as_deref(), Some(shown), "{fault:?}");
        let expected: &[u8] = if committed { b"two" } else { b"one" };
        engine.ks().put(b"c", b"three").unwrap();
        engine.checkpoint().unwrap();
        assert_eq!(engine.metadata().as_deref(), Some(expected), "{fault:?}");
        let contents = state(&engine);
        engine.close().unwrap();
        let recovered = Engine::open(&dir, Options::default()).unwrap();
        assert_eq!(recovered.metadata().as_deref(), Some(expected), "{fault:?}");
        assert_eq!(state(&recovered), contents, "{fault:?}");
        recovered.close().unwrap();
        fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn a_paused_checkpoint_retains_its_ceiling_while_writes_ingestion_and_compaction_continue() {
    let dir = scratch("paused-image");
    let engine = Arc::new(Engine::in_memory(Options::default()).unwrap());
    for i in 0..1_000u32 {
        engine.ks().put(&i.to_be_bytes(), b"original").unwrap();
    }
    engine.flush().unwrap();
    for i in 0..10u32 {
        engine.ks().delete(&i.to_be_bytes()).unwrap();
    }
    let pin = engine.snapshot();
    let expected = state(&engine);
    let ceiling = engine.engine_stats().last_seq;
    let (checkpoint, ready_rx, resume_tx) = {
        let (engine, dir) = (Arc::clone(&engine), dir.clone());
        paused_when_pinned(move || engine.checkpoint_to_with(&dir, Some(b"offset=1010")))
    };
    ready_rx.recv_timeout(HANG_GUARD).unwrap();
    engine.ks().put(b"after-ceiling", b"excluded").unwrap();
    engine.flush().unwrap();
    let mut batch = super::super::WriteBatch::new();
    batch.put(&engine.ks(), b"ingested-later", b"excluded");
    engine.ingest_sorted(&batch).unwrap();
    let pool = &engine.core.waves;
    let before = pool.picture(engine.ks().id()).unwrap();
    compact_all(&engine);
    let after = pool.picture(engine.ks().id()).unwrap();
    assert_eq!(after.waiting_rows(), 0);
    assert!(!Arc::ptr_eq(&before, &after) || before.waiting_rows() == 0);
    resume_tx.send(()).unwrap();
    let report = checkpoint.join().unwrap().unwrap();
    assert_eq!(report.last_seq, ceiling);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    assert_eq!(recovered.metadata().as_deref(), Some(&b"offset=1010"[..]));
    assert_eq!(snapshot_state(&pin, &engine.ks()), expected);
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Pauses `engine`'s next checkpoint on a new thread after its image,
/// returning the thread, a receiver that fires at the pause and a sender
/// that resumes it.
#[allow(clippy::type_complexity)]
fn paused_checkpoint(
    engine: &Engine,
    metadata: Option<&'static [u8]>,
) -> (
    JoinHandle<crate::engine::Result<()>>,
    Receiver<()>,
    Sender<()>,
) {
    let engine = engine.clone();
    paused_when_pinned(move || match metadata {
        Some(metadata) => engine.checkpoint_with(metadata),
        None => engine.checkpoint(),
    })
}

/// Checkpoints serialize: while the first is paused after its image it
/// holds the serializer, and a second started then commits the next
/// generation with its own state and metadata. The first keeps its cut.
#[test]
fn concurrent_checkpoints_commit_one_after_the_other() {
    let dir = scratch("concurrent-checkpoints");
    let engine = Engine::open(&dir, Options::default()).unwrap();
    engine.ks().put(b"a", b"first").unwrap();
    let (first, ready, resume) = paused_checkpoint(&engine, Some(&b"first"[..]));
    ready.recv().unwrap();
    assert!(engine.core.checkpointing.try_lock().is_err());
    engine.ks().put(b"b", b"after the first image").unwrap();
    let second = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.checkpoint_with(b"second"))
    };
    resume.send(()).unwrap();
    first.join().unwrap().unwrap();
    second.join().unwrap().unwrap();
    let committed = manifest(&dir);
    assert_eq!((committed.generation, committed.previous), (2, 1));
    assert_eq!(engine.metadata().as_deref(), Some(&b"second"[..]));
    let expected = state(&engine);
    engine.close().unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), expected);
    assert_eq!(recovered.metadata().as_deref(), Some(&b"second"[..]));
    recovered.close().unwrap();
    // The first generation, still kept, holds only what preceded its image.
    fs::write(dir.join(CURRENT), encode_current(1)).unwrap();
    let first = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&first), vec![(b"a".to_vec(), b"first".to_vec())]);
    assert_eq!(first.metadata().as_deref(), Some(&b"first"[..]));
    first.close().unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

/// `close` begun while a checkpoint is paused waits for it: the
/// checkpoint commits, and later checkpoints are refused as stopped.
#[test]
fn close_waits_for_a_checkpoint_in_flight() {
    let dir = scratch("close-during-checkpoint");
    let engine = Engine::open(&dir, Options::default()).unwrap();
    engine.ks().put(b"a", b"kept").unwrap();
    let (checkpoint, ready, resume) = paused_checkpoint(&engine, None);
    ready.recv().unwrap();
    let (stripe_tx, stripe_rx) = std::sync::mpsc::channel();
    let closer = {
        let engine = engine.clone();
        std::thread::spawn(move || engine.close_with(|stripe| stripe_tx.send(stripe).unwrap()))
    };
    // Close has begun before the checkpoint resumes.
    assert_eq!(stripe_rx.recv().unwrap(), 0);
    resume.send(()).unwrap();
    checkpoint.join().unwrap().unwrap();
    closer.join().unwrap().unwrap();
    assert_eq!(engine.checkpoint().unwrap_err().kind(), ErrorKind::Stopped);
    drop(engine);
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), vec![(b"a".to_vec(), b"kept".to_vec())]);
    assert_eq!(manifest(&dir).generation, 1);
    recovered.close().unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

/// Recovers `dir` without its lock, as another process holding a
/// copy of the directory would.
fn branch(dir: &Path) -> Engine {
    let (core, _) = recover(dir, &Options::default()).unwrap().unwrap();
    Engine::start(core, &Options::default(), None, None).unwrap()
}

#[test]
fn independently_recovered_branches_never_reuse_ids_for_different_outputs() {
    let dir = scratch("recovery-branches");
    let seed = Engine::in_memory(Options::default()).unwrap();
    seed.ks().put(b"shared", b"base").unwrap();
    seed.flush().unwrap();
    seed.checkpoint_to(&dir).unwrap();
    let left = branch(&dir);
    let right = branch(&dir);
    left.ks().put(b"branch", b"left").unwrap();
    right.ks().put(b"branch", b"right").unwrap();
    left.flush().unwrap();
    right.flush().unwrap();
    left.checkpoint_to(&dir).unwrap();
    let left_manifest = manifest(&dir);
    right.checkpoint_to(&dir).unwrap();
    let right_manifest = manifest(&dir);
    assert_eq!(left_manifest.runs[0].id, right_manifest.runs[0].id);
    let second_id = |m: &Manifest| m.runs.get(1).map_or_else(|| m.waiting[0].id, |r| r.id);
    assert_ne!(second_id(&left_manifest), second_id(&right_manifest));
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(state(&recovered), state(&right));
    fs::remove_dir_all(dir).unwrap();
}

/// A keyspace dropped and created again, with a write and an ingestion,
/// while a checkpoint writes after its image: that checkpoint holds the
/// old keyspace under its old ID, the next holds the new one, and a
/// keyspace created after recovery takes an ID after the image's.
#[test]
fn a_drop_and_recreate_during_a_paused_checkpoint_stays_after_its_cut() {
    let dir = scratch("drop-during-checkpoint");
    let engine = Engine::in_memory(Options::default()).unwrap();
    let named = engine.keyspace("named").unwrap();
    named.put(b"k", b"old").unwrap();
    engine.flush().unwrap();
    named.put(b"m", b"old, in the active table").unwrap();
    let id_of = |engine: &Engine, name: &str| *engine.core.read_state().names.get(name).unwrap();
    let old_id = id_of(&engine, "named");
    let old = snapshot_state(&engine.snapshot(), &named);
    let (checkpoint, ready_rx, resume_tx) = {
        let (engine, dir) = (engine.clone(), dir.clone());
        paused_when_pinned(move || engine.checkpoint_to(&dir))
    };
    ready_rx.recv().unwrap();
    assert!(engine.drop_keyspace("named").unwrap());
    let again = engine.keyspace("named").unwrap();
    again.put(b"k", b"new").unwrap();
    let mut batch = crate::engine::WriteBatch::new();
    batch.put(&again, b"z", b"ingested");
    engine.ingest_sorted(&batch).unwrap();
    engine.keyspace("later").unwrap().put(b"x", b"y").unwrap();
    let new_id = id_of(&engine, "named");
    assert_ne!(new_id, old_id);
    let new = snapshot_state(&engine.snapshot(), &again);
    resume_tx.send(()).unwrap();
    checkpoint.join().unwrap().unwrap();

    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(recovered.keyspaces(), ["named"]);
    assert_eq!(id_of(&recovered, "named"), old_id);
    let ks = recovered.keyspace("named").unwrap();
    assert_eq!(snapshot_state(&recovered.snapshot(), &ks), old);
    recovered.keyspace("fresh").unwrap();
    assert!(id_of(&recovered, "fresh") > old_id);
    // A keyspace handle keeps its engine, and the directory lock, alive.
    drop(ks);
    drop(recovered);

    engine.checkpoint_to(&dir).unwrap();
    let recovered = Engine::open(&dir, Options::default()).unwrap();
    assert_eq!(recovered.keyspaces(), ["later", "named"]);
    assert_eq!(id_of(&recovered, "named"), new_id);
    let ks = recovered.keyspace("named").unwrap();
    assert_eq!(snapshot_state(&recovered.snapshot(), &ks), new);
    drop(recovered);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_drop_during_the_checkpoint_writes_keeps_the_keyspace_at_the_cut() {
    let dir = scratch("drop-during-checkpoint-writes");
    let engine = Arc::new(Engine::in_memory(Options::default()).unwrap());
    let kept = engine.keyspace("kept").unwrap();
    kept.put(b"k", b"kept").unwrap();
    kept.put(b"k2", b"kept2").unwrap();
    engine.flush().unwrap();
    let accounting = || {
        let stats = engine.engine_stats();
        (
            stats.memtable_bytes,
            stats.run_bytes,
            stats.held_bytes,
            stats.retained_bytes,
            stats.snapshot_bytes,
            stats.build_output_bytes,
            stats.build_workspace_bytes,
        )
    };
    crate::test_support::wait_until(|| {
        let stats = engine.engine_stats();
        stats.retained_bytes == 0
            && stats.build_output_bytes == 0
            && stats.build_workspace_bytes == 0
    });
    let baseline = accounting();
    let doomed = engine.keyspace("doomed").unwrap();
    doomed.put(b"a", b"flushed").unwrap();
    doomed.put(b"b", b"old").unwrap();
    doomed.put(b"c", b"deleted").unwrap();
    engine.flush().unwrap();
    let pause = engine.core.cohorts.pause_worker();
    doomed.put(b"d", b"second run").unwrap();
    engine.core.rotate_all(None, 0, true);
    doomed.put(b"b", b"in memory").unwrap();
    doomed.delete(b"c").unwrap();
    doomed.put(b"e", b"active only").unwrap();
    let expected = every_keyspace(&engine);
    let ceiling = engine.engine_stats().last_seq;
    let (checkpoint, ready_rx, resume_tx) = {
        let (engine, dir) = (Arc::clone(&engine), dir.clone());
        paused_when_pinned(move || engine.checkpoint_to(&dir))
    };
    ready_rx.recv().unwrap();
    assert!(engine.drop_keyspace("doomed").unwrap());
    assert!(
        !checkpoint.is_finished(),
        "the drop returned before the files were written"
    );
    assert_eq!(engine.keyspaces(), ["kept"]);
    assert_eq!(
        doomed.get(b"a").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    resume_tx.send(()).unwrap();
    let report = checkpoint.join().unwrap().unwrap();
    assert_eq!(report.last_seq, ceiling);
    assert_eq!(engine.keyspaces(), ["kept"]);
    // The dropped keyspace's unflushed records leave with their flush.
    drop(pause);
    engine.flush().unwrap();
    crate::test_support::wait_until(|| accounting() == baseline);
    let (core, _) = recover(&dir, &Options::default()).unwrap().unwrap();
    // Held until the end, so the recovered cohorts stay unflushed.
    std::mem::forget(core.cohorts.pause_worker());
    let recovered = Engine::start(core, &Options::default(), None, None).unwrap();
    assert_eq!(recovered.keyspaces(), ["doomed", "kept"]);
    assert_eq!(every_keyspace(&recovered), expected);
    let r_doomed = recovered.keyspace("doomed").unwrap();
    let pool = &recovered.core.waves;
    assert!(pool.picture(r_doomed.id()).unwrap().storage().1 > 0);
    assert_eq!(recovered.core.cohorts.visible().len(), 2);
    drop(r_doomed);
    drop(recovered.core.cohorts.pause_worker());
    recovered.close().unwrap();
    fs::remove_dir_all(dir).unwrap();
}

/// Recovery reads each file beside what it has already loaded. An engine
/// that writers filled to its memory limit still opens under that limit.
#[test]
fn an_engine_full_to_its_memory_limit_reopens_under_the_same_limit() {
    for len in [8, 1000] {
        let dir = Scratch::new(&format!("full-{len}"));
        let options = Options {
            memory_limit: Some(4 << 20),
            ..Options::default()
        };
        let engine = Engine::open(&dir.0, options).unwrap();
        let mut rng = Rng(5);
        let mut value = vec![0; len];
        let mut written = 0u64;
        let error = loop {
            value.fill_with(|| rng.below(256) as u8);
            let key = written.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes();
            match engine.ks().put(&key, &value) {
                Ok(()) => written += 1,
                Err(error) => break error,
            }
        };
        assert_eq!(error.kind(), ErrorKind::MemoryLimit);
        engine.checkpoint().unwrap();
        engine.close().unwrap();
        let engine = Engine::open(&dir.0, options).unwrap();
        assert_eq!(state(&engine).len() as u64, written);
        engine.close().unwrap();
    }
}

#[cfg(all(test, feature = "diagnostics"))]
mod diagnostics_tests {
    use super::*;
    use crate::Engine;
    use crate::diagnostics::EngineDiagnostics;

    #[test]
    fn diagnostic_report_tracks_committed_rename_error() {
        let dir = std::env::temp_dir().join(format!(
            "tessera-committed-rename-report-{:032x}",
            new_run_id()
        ));
        let engine = Engine::open(&dir, Options::default()).unwrap();
        let ks = engine.keyspace("data").unwrap();
        ks.put(b"k", b"old").unwrap();
        engine.checkpoint_with(b"one").unwrap();
        let first = engine.last_checkpoint().unwrap().generation;

        ks.put(b"k", b"new").unwrap();
        let result = failing_rename(&dir, RenameFault::FailsAfterEffect, || {
            engine.checkpoint_with(b"two")
        });
        let error = result.unwrap_err();
        let reported = engine.last_checkpoint().unwrap().generation;
        let manifest = manifest(&dir);
        let metadata = engine.metadata();

        drop(ks);
        engine.close().unwrap();
        fs::remove_dir_all(&dir).unwrap();
        assert!(error.checkpoint_committed());
        assert_eq!(metadata.as_deref(), Some(b"two".as_slice()));
        assert_eq!(manifest.generation, first + 1);
        assert_eq!(reported, manifest.generation);
    }
}
