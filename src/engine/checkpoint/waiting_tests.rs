use super::tests::{manifest, state};
use super::*;
use crate::engine::{CompactionError, Engine, planner::Kind};
use crate::test_support::Scratch;

/// Stop immediately before the gather so the checkpoint can only write
/// waiting files, even when the quiet timer has elapsed.
fn waiting_store(dir: &Path) -> Engine {
    let options = Options::default();
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    e.checkpoint_to_with(dir, Some(b"empty")).unwrap();
    let pool = e.core.waves.as_ref();
    *pool.before.lock().unwrap() = Some(Arc::new(|piece| {
        if piece.kind == Kind::Gather {
            return Err(CompactionError::Stale);
        }
        Ok(())
    }));
    let ks = e.ks();
    for i in (0..256u32).rev() {
        ks.put(&i.to_be_bytes(), &[i as u8; 512]).unwrap();
    }
    e.flush().unwrap();
    assert!(e.wait_for_compaction().is_err());
    assert_eq!(pool.picture(ks.id()).unwrap().waiting_rows(), 1);
    e
}

#[test]
fn a_crash_while_saving_a_waiting_wave_never_mixes_generations() {
    for (crash, committed) in [
        (Crash::PartialRun, false),
        (Crash::AfterFirstRun, false),
        (Crash::BeforeManifestSync, false),
        (Crash::BeforeRename, false),
        (Crash::AfterRename, true),
        (Crash::BeforeReclaim, true),
    ] {
        let dir = Scratch::new(&format!("waiting-{crash:?}"));
        let e = waiting_store(&dir.0);
        CRASH_AT.with(|at| at.set(Some(crash)));
        let failure = e.checkpoint_to_with(&dir.0, Some(b"full")).unwrap_err();
        CRASH_AT.with(|at| at.set(None));
        assert_eq!(failure.checkpoint_committed(), committed);
        let (core, offset) = recover(&dir.0, &Options::default()).unwrap().unwrap();
        let expected = if committed {
            b"full".as_slice()
        } else {
            b"empty".as_slice()
        };
        assert_eq!(offset.as_deref(), Some(expected));
        let opened = Engine::start(core, &Options::default(), None, None).unwrap();
        if committed {
            assert_eq!(state(&opened), state(&e));
        } else {
            assert!(opened.keyspaces().is_empty());
        }
        opened.close().unwrap();
        e.checkpoint_to(&dir.0).unwrap();
        let (core, _) = recover(&dir.0, &Options::default()).unwrap().unwrap();
        let reopened = Engine::start(core, &Options::default(), None, None).unwrap();
        assert_eq!(state(&reopened), state(&e));
    }
}

#[test]
fn waiting_keys_and_values_are_checked_reused_and_reclaimed() {
    let dir = Scratch::new("waiting-files");
    let e = waiting_store(&dir.0);
    let saved = e.checkpoint_to(&dir.0).unwrap();
    let current = manifest(&dir.0);
    assert_eq!(current.previous, 1);
    assert!(current.runs.is_empty());
    assert!(current.waiting.iter().any(|w| w.records == 0));
    assert!(current.waiting.iter().any(|w| w.records != 0));
    let mut files = vec![];
    for w in &current.waiting {
        let file = dir.0.join(RUNS).join(run_name(w.id));
        let bytes = fs::read(&file).unwrap();
        let mut changed = bytes.clone();
        let end = changed.len() - 1;
        changed[end] ^= 1;
        for damaged in [Some(changed.as_slice()), Some(&bytes[..end]), None] {
            match damaged {
                Some(data) => fs::write(&file, data).unwrap(),
                None => fs::remove_file(&file).unwrap(),
            }
            assert!(matches!(
                recover(&dir.0, &Options::default()),
                Err(OpenError::Corrupt { path, .. }) if path == file
            ));
        }
        fs::write(&file, bytes).unwrap();
        files.push(file);
    }
    let (core, _) = recover(&dir.0, &Options::default()).unwrap().unwrap();
    let again = core
        .checkpoint_into(&dir.0, Metadata::New(b"unchanged"))
        .unwrap();
    assert_eq!(again.runs_written, 0);
    assert_eq!(again.runs_reused, saved.runs_written);
    assert_eq!(
        again.bytes_reused,
        current.waiting.iter().map(|w| w.len).sum::<u64>()
    );
    let opened = Engine::start(core, &Options::default(), None, None).unwrap();
    opened.wait_for_compaction().unwrap();
    assert_eq!(state(&opened), state(&e));
    opened.checkpoint_to(&dir.0).unwrap();
    assert!(manifest(&dir.0).waiting.is_empty());
    assert!(files.iter().all(|p| p.exists()));
    opened.checkpoint_to(&dir.0).unwrap();
    assert!(files.iter().all(|p| !p.exists()));
}

#[test]
fn a_resealed_catalog_cannot_claim_a_future_publication() {
    let dir = Scratch::new("catalog-future");
    let e = waiting_store(&dir.0);
    e.checkpoint_to(&dir.0).unwrap();
    let (_, path, mut image) = committed_manifest(&dir.0).unwrap();
    image.catalog[..8].copy_from_slice(&(image.last_seq + 1).to_le_bytes());
    fs::write(&path, image.encode().unwrap()).unwrap();
    assert!(matches!(
        recover(&dir.0, &Options::default()),
        Err(OpenError::Corrupt { .. })
    ));
}

#[test]
fn reopening_with_too_little_room_for_a_table_or_stripe_leaves_the_commit_intact() {
    let dir = Scratch::new("restore-limit");
    let options = Options {
        compression: crate::Compression::Uncompressed,
        memtable_size: 8 << 20,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    let ks = e.ks();
    for i in 0..96u32 {
        ks.put(&i.to_be_bytes(), &[42; 32 << 10]).unwrap();
    }
    for flush in [false, true] {
        if flush {
            e.flush().unwrap();
            e.wait_for_compaction().unwrap();
        }
        e.checkpoint_to(&dir.0).unwrap();
        let tight = Options {
            memory_limit: Some(2 << 20),
            ..options
        };
        assert!(matches!(
            recover(&dir.0, &tight),
            Err(OpenError::MemoryLimit(_))
        ));
        let (core, _) = recover(&dir.0, &options).unwrap().unwrap();
        let loaded = Engine::start(core, &options, None, None).unwrap();
        assert_eq!(state(&loaded), state(&e));
    }
}

#[test]
fn a_small_file_cannot_exceed_the_recovery_budget_when_decoded() {
    let dir = Scratch::new("large-frame");
    let options = Options {
        memtable_size: 8 << 20,
        ..Options::default()
    };
    let core = Core::new(&options);
    let e = Engine::start(core, &options, None, None).unwrap();
    e.ks().put(b"large", &vec![1; 3 << 20]).unwrap();
    e.flush().unwrap();
    let report = e.checkpoint_to(&dir.0).unwrap();
    assert!(report.largest_run_bytes < 1 << 20);
    let tight = Options {
        memory_limit: Some(2 << 20),
        ..options
    };
    assert!(matches!(
        recover(&dir.0, &tight),
        Err(OpenError::MemoryLimit(_))
    ));
}

#[test]
fn a_catalog_must_reference_every_waiting_key_file() {
    let dir = Scratch::new("waiting-orphan");
    let e = waiting_store(&dir.0);
    e.checkpoint_to(&dir.0).unwrap();
    let (_, path, mut image) = committed_manifest(&dir.0).unwrap();
    assert_eq!(image.keyspaces.len(), 1);
    assert!(image.waiting.iter().any(|w| w.records > 0));
    // Keep the publication and watermark, but describe an empty wave and
    // a keyspace with no catalog. All files and their checksums are intact.
    image.catalog.truncate(16);
    image.catalog.extend_from_slice(&[0; 24]);
    fs::write(&path, image.encode().unwrap()).unwrap();
    assert!(matches!(
        recover(&dir.0, &Options::default()),
        Err(OpenError::Corrupt { path: found, damage: Damage::Order }) if found == path
    ));
}
