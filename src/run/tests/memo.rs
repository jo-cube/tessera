use super::*;
use crate::run::RunBuilder;

fn run(value: &[u8], records: u32) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 1024);
    for i in 0..records {
        builder
            .add(&i.to_be_bytes(), 0, Value::Bytes(value))
            .unwrap();
    }
    builder.finish()
}

#[test]
fn memo_keys_distinguish_backings_blocks_and_clones() {
    let first = run(&[1; 1024], 256);
    let second = run(&[2; 1024], 256);
    let mut workspace = LookupWorkspace::default();
    let key = 0u32.to_be_bytes();
    let (_, found) = workspace.get(first.view(), &key, 0, None).unwrap().unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[1; 1024]));
    let loaded = workspace.blocks_loaded();
    let copy = first.clone();
    assert_eq!(
        workspace
            .get(copy.view(), &key, 0, None)
            .unwrap()
            .unwrap()
            .0,
        0
    );
    assert_eq!(workspace.blocks_loaded(), loaded);
    workspace
        .get(first.view(), &255u32.to_be_bytes(), 0, None)
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), loaded + 1);
    let (_, found) = workspace
        .get(second.view(), &key, 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
    assert_eq!(workspace.blocks_loaded(), loaded + 2);
    assert!(first.backing.cache_id < second.backing.cache_id);
}

#[test]
fn failed_decode_clears_the_previous_memo_identity() {
    let good = run(&[1; 1024], 32);
    let broken = good.damaged_at(9);
    let key = 0u32.to_be_bytes();
    let mut workspace = LookupWorkspace::default();
    workspace.get(good.view(), &key, 0, None).unwrap();
    assert!(workspace.memo[0].is_some());
    assert!(workspace.get(broken.view(), &key, 0, None).is_err());
    assert!(workspace.memo[0].is_none());
    workspace.get(good.view(), &key, 0, None).unwrap();
    assert_eq!(workspace.blocks_loaded(), 3);
}

#[test]
fn memo_admits_blocks_from_larger_configured_block_sizes() {
    // Highly compressible records at MAX_BLOCK_SIZE (4 KiB) produce raw blocks
    // above the default 64 KiB cap (up to 256 KiB), which must still memoize.
    let mut builder =
        RunBuilder::with_target_block_compressed(Codec::Zstd, crate::run::MAX_BLOCK_SIZE);
    let value = [9u8; 2048];
    for i in 0..256u32 {
        builder
            .add(&i.to_be_bytes(), 0, Value::Bytes(&value))
            .unwrap();
    }
    let large_blocks = builder.finish();
    assert!(large_blocks.largest_block() > crate::run::RAW_BLOCK_CAP);
    let mut workspace = LookupWorkspace::default();
    let first_key = 0u32.to_be_bytes();
    let (_, found) = workspace
        .get(large_blocks.view(), &first_key, 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&value));
    assert!(workspace.decoded_bytes() > crate::run::RAW_BLOCK_CAP as u64);
    assert!(workspace.memo[0].is_some());
    let loaded = workspace.blocks_loaded();
    let (_, found) = workspace
        .get(large_blocks.view(), &1u32.to_be_bytes(), 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&value));
    assert_eq!(workspace.blocks_loaded(), loaded);
}

#[test]
fn memo_uses_two_existing_bounded_buffers_and_trims_oversized_records() {
    let limit = crate::run::RETAINED_BUFFER_BYTES;
    let ordinary = run(&[3; 1024], 256);
    let mut workspace = LookupWorkspace::default();
    for (buffer, key) in [0u32, 255].into_iter().enumerate() {
        workspace
            .get(ordinary.view(), &key.to_be_bytes(), buffer, None)
            .unwrap();
    }
    assert!(workspace.memo.iter().all(Option::is_some));
    assert!(workspace.capacity() <= 2 * crate::run::RAW_BLOCK_CAP);
    // Blocks within the retained scratch bound memoize and survive trim.
    let retained = run(&vec![4; 2 * crate::run::RAW_BLOCK_CAP], 1);
    workspace
        .get(retained.view(), &0u32.to_be_bytes(), 0, None)
        .unwrap();
    assert!(workspace.memo[0].is_some());
    let capacity = workspace.buffers[0].capacity();
    assert!(capacity <= limit);
    workspace.trim(limit);
    assert_eq!(workspace.buffers[0].capacity(), capacity);
    assert!(workspace.memo[0].is_some());
    let loaded = workspace.blocks_loaded();
    workspace
        .get(retained.view(), &0u32.to_be_bytes(), 0, None)
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), loaded);
    // Blocks above the retained scratch bound do not memoize and trim away.
    let oversized = run(&vec![4; limit + 1], 1);
    workspace
        .get(oversized.view(), &0u32.to_be_bytes(), 0, None)
        .unwrap();
    assert!(workspace.memo[0].is_none());
    workspace.trim(limit);
    assert_eq!(workspace.buffers[0].capacity(), 0);
    assert!(workspace.memo[0].is_none());
    assert!(workspace.capacity() <= 2 * limit);
}

fn share(workspace: &mut LookupWorkspace, buffer: usize) -> Arc<CachedBlock> {
    let slot = &mut workspace.buffers[buffer];
    assert!(
        slot.shared.is_none(),
        "the block was decoded into owned scratch"
    );
    let shared = Arc::new(CachedBlock::new(&std::mem::take(&mut slot.owned), false));
    slot.share(Arc::clone(&shared));
    shared
}

#[test]
fn shared_slot_values_borrow_the_block_without_copying_or_decoding() {
    let run = run(&[7; 1024], 32);
    let mut workspace = LookupWorkspace::default();
    let (_, found) = workspace
        .get(run.view(), &0u32.to_be_bytes(), 0, None)
        .unwrap()
        .unwrap();
    let shared = share(&mut workspace, 0);
    let Located::Decoded(start, end) = found.value else {
        panic!("a compressed value is located in its decoded block");
    };
    let value = workspace.value(found);
    assert_eq!(value, Value::Bytes(&[7; 1024]));
    assert!(matches!(value, Value::Bytes(bytes) if std::ptr::eq(bytes, &shared[start..end])));
    assert_eq!(workspace.capacity(), 0);
    assert_eq!(workspace.retained_bytes(), 0);
    let work = (workspace.blocks_loaded(), workspace.decoded_bytes());
    let (_, found) = workspace
        .get(run.view(), &1u32.to_be_bytes(), 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[7; 1024]));
    assert_eq!((workspace.blocks_loaded(), workspace.decoded_bytes()), work);
    assert_eq!(Arc::strong_count(&shared), 2);
}

#[test]
fn shared_slot_decodes_use_owned_scratch_and_preserve_the_other_slot() {
    let first = run(&[1; 1024], 32);
    let second = run(&[2; 1024], 32);
    let broken = second.damaged_at(9);
    let key = 0u32.to_be_bytes();
    let mut workspace = LookupWorkspace::default();
    let (_, winner) = workspace.get(first.view(), &key, 1, None).unwrap().unwrap();
    workspace.get(first.view(), &key, 0, None).unwrap();
    let shared = share(&mut workspace, 0);
    let original = shared.to_vec();
    let (_, found) = workspace
        .get(second.view(), &key, 0, None)
        .unwrap()
        .unwrap();
    assert!(workspace.buffers[0].shared.is_none());
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
    assert_eq!(workspace.value(winner), Value::Bytes(&[1; 1024]));
    assert_eq!(&shared[..], &original[..]);
    assert_eq!(Arc::strong_count(&shared), 1);
    assert!(workspace.memo[0].is_some());
    assert!(workspace.capacity() >= shared.len());
    let work = (workspace.blocks_loaded(), workspace.decoded_bytes());
    workspace.get(second.view(), &key, 0, None).unwrap();
    assert_eq!((workspace.blocks_loaded(), workspace.decoded_bytes()), work);

    let shared = share(&mut workspace, 0);
    assert!(workspace.get(broken.view(), &key, 0, None).is_err());
    assert!(workspace.memo[0].is_none());
    assert!(workspace.buffers[0].shared.is_none());
    assert_eq!(Arc::strong_count(&shared), 1);
    let (_, found) = workspace
        .get(second.view(), &key, 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
}

#[test]
fn shared_slot_trimming_releases_blocks_and_clears_only_their_memos() {
    let run = run(&[3; 1024], 32);
    let key = 0u32.to_be_bytes();
    for buffer in 0..2 {
        let mut workspace = LookupWorkspace::default();
        for slot in 0..2 {
            workspace.get(run.view(), &key, slot, None).unwrap();
        }
        let owned_capacity = workspace.buffers[1 - buffer].capacity();
        let shared = share(&mut workspace, buffer);
        let weak = Arc::downgrade(&shared);
        drop(shared);
        assert_eq!(workspace.retained_bytes(), owned_capacity);
        // Even a block below the trim threshold must not stay pinned idle.
        workspace.trim(usize::MAX);
        assert!(weak.upgrade().is_none());
        assert_eq!(workspace.buffers[buffer].capacity(), 0);
        assert!(workspace.memo[buffer].is_none());
        assert!(workspace.memo[1 - buffer].is_some());
        assert_eq!(workspace.retained_bytes(), owned_capacity);
        let loaded = workspace.blocks_loaded();
        workspace.get(run.view(), &key, 1 - buffer, None).unwrap();
        assert_eq!(workspace.blocks_loaded(), loaded);
        workspace.get(run.view(), &key, buffer, None).unwrap();
        assert_eq!(workspace.blocks_loaded(), loaded + 1);
    }
}

#[test]
fn a_block_admitted_by_one_workspace_is_shared_with_another_without_decoding() {
    let ledger = crate::ledger::Ledger::new();
    let cache = BlockCache::new(1 << 20, 64 << 10, &ledger);
    let run = run(&[5; 1024], 32);
    let key = |i: u32| i.to_be_bytes();
    // The first request is remembered; the second admits the block.
    for _ in 0..2 {
        let mut workspace = LookupWorkspace::default();
        workspace.get(run.view(), &key(0), 0, Some(&cache)).unwrap();
        assert_eq!(workspace.blocks_loaded(), 1);
    }
    let mut workspace = LookupWorkspace::default();
    let (_, found) = workspace
        .get(run.view(), &key(1), 0, Some(&cache))
        .unwrap()
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), 0);
    let Value::Bytes(value) = workspace.value(found) else {
        panic!("a value");
    };
    assert_eq!(value, &[5; 1024]);
    let shared = workspace.buffers[0].shared.clone().expect("a shared block");
    assert!(shared.as_ptr_range().contains(&value.as_ptr()));
    // The memo names the shared block, so the next get asks no cache.
    let hits = cache.stats().hits;
    workspace.get(run.view(), &key(2), 0, Some(&cache)).unwrap();
    assert_eq!((workspace.blocks_loaded(), cache.stats().hits), (0, hits));
    // Idle retains a resident block and the memo answers without probing.
    workspace.trim(usize::MAX);
    assert!(workspace.buffers[0].shared.is_some() && workspace.memo[0].is_some());
    workspace.get(run.view(), &key(3), 0, Some(&cache)).unwrap();
    assert_eq!(cache.stats().hits, hits);
    // Another reader reference must not be mistaken for cache membership.
    cache.shed(usize::MAX);
    assert!(Arc::strong_count(&shared) > 1);
    workspace.trim(usize::MAX);
    assert!(workspace.buffers[0].shared.is_none() && workspace.memo[0].is_none());
}

#[cfg(feature = "diagnostics")]
#[test]
fn lookup_observer_distinguishes_shared_hits_from_local_memo_hits() {
    use std::cell::RefCell;
    use std::rc::Rc;

    let run = run(&[5; 1024], 32);
    let cache = BlockCache::new(1 << 20, 64 << 10, &crate::ledger::Ledger::new());
    let hits = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&hits);
    crate::run::with_lookup_observer(
        Box::new(move |block| sink.borrow_mut().push(block.memo_hit)),
        || {
            for _ in 0..3 {
                let mut reader = LookupWorkspace::default();
                for i in 0..2u32 {
                    reader
                        .get(run.view(), &i.to_be_bytes(), 0, Some(&cache))
                        .unwrap()
                        .unwrap();
                }
            }
        },
    );
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(*hits.borrow(), [false, true, false, true, false, true]);
}

fn distinct_fixed_run(seed: u8, records: u32) -> Run<Vec<u8>> {
    let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 1024);
    for i in 0..records {
        let val: [u8; 16] = std::array::from_fn(|b| {
            seed.wrapping_add((i as u8).wrapping_mul(19))
                .wrapping_add((b as u8).wrapping_mul(11))
        });
        builder
            .add(&i.to_be_bytes(), 0, Value::Bytes(&val))
            .unwrap();
    }
    builder.finish()
}

#[test]
fn byte_planed_blocks_memoize_and_share_without_redecoding() {
    let first = distinct_fixed_run(1, 64);
    let second = distinct_fixed_run(100, 64);
    let expected = |seed: u8, i: u32| -> [u8; 16] {
        std::array::from_fn(|b| {
            seed.wrapping_add((i as u8).wrapping_mul(19))
                .wrapping_add((b as u8).wrapping_mul(11))
        })
    };

    // Both lookup slots hold independent gathered plane values concurrently.
    let mut workspace = LookupWorkspace::default();
    let (_, found0) = workspace
        .get(first.view(), &3u32.to_be_bytes(), 0, None)
        .unwrap()
        .unwrap();
    let (_, found1) = workspace
        .get(second.view(), &7u32.to_be_bytes(), 1, None)
        .unwrap()
        .unwrap();
    assert!(matches!(found0.value, Located::Gathered(16)));
    assert!(matches!(found1.value, Located::Gathered(16)));
    assert_eq!(workspace.value(found0), Value::Bytes(&expected(1, 3)));
    assert_eq!(workspace.value(found1), Value::Bytes(&expected(100, 7)));

    // Memo hit on slot 0 returns another record from the same block without decoding.
    let loaded = workspace.blocks_loaded();
    let (_, found0_next) = workspace
        .get(first.view(), &19u32.to_be_bytes(), 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), loaded);
    assert_eq!(workspace.value(found0_next), Value::Bytes(&expected(1, 19)));
    assert_eq!(workspace.value(found1), Value::Bytes(&expected(100, 7)));

    // BlockCache shares the byte-planed decoded block across workspaces without redecoding.
    let ledger = crate::ledger::Ledger::new();
    let cache = BlockCache::new(1 << 20, 64 << 10, &ledger);
    for _ in 0..2 {
        let mut ws = LookupWorkspace::default();
        ws.get(first.view(), &0u32.to_be_bytes(), 0, Some(&cache))
            .unwrap();
        assert_eq!(ws.blocks_loaded(), 1);
    }
    let mut ws = LookupWorkspace::default();
    let (_, hit) = ws
        .get(first.view(), &42u32.to_be_bytes(), 0, Some(&cache))
        .unwrap()
        .unwrap();
    assert_eq!(ws.blocks_loaded(), 0);
    assert_eq!(ws.capacity(), 0);
    assert_eq!(ws.retained_bytes(), 0);
    assert_eq!(ws.value(hit), Value::Bytes(&expected(1, 42)));
}

#[cfg(feature = "diagnostics")]
#[test]
fn diagnostics_count_only_bytes_covered_by_the_frame_checksum() {
    let run = run(&[7; 128], 32);
    let frame = run.view().frame(0).unwrap();
    let covered = 4 + frame.stored.len() as u64;
    let mut point = LookupWorkspace::default();
    point.get(run.view(), &0u32.to_be_bytes(), 0, None).unwrap();
    let mut scan = ReadWorkspace::new();
    run.cursor(&mut scan).next_record().unwrap();
    assert_eq!((point.crc_bytes(), scan.crc_bytes()), (covered, covered));
}
