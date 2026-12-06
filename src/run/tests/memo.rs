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
fn memo_keys_distinguish_backings_blocks_and_effective_sequences() {
    let first = run(&[1; 1024], 256);
    let second = run(&[2; 1024], 256);
    let mut workspace = LookupWorkspace::default();
    let key = 0u32.to_be_bytes();
    let (_, found) = workspace.get(first.view(), &key, 0).unwrap().unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[1; 1024]));
    let loaded = workspace.blocks_loaded;
    let mut copy = first.clone();
    copy.set_seq_override(42);
    assert_eq!(workspace.get(copy.view(), &key, 0).unwrap().unwrap().0, 42);
    assert_eq!(workspace.blocks_loaded, loaded);
    workspace
        .get(first.view(), &255u32.to_be_bytes(), 0)
        .unwrap();
    assert_eq!(workspace.blocks_loaded, loaded + 1);
    let (_, found) = workspace.get(second.view(), &key, 0).unwrap().unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
    assert_eq!(workspace.blocks_loaded, loaded + 2);
    assert!(first.backing.cache_id < second.backing.cache_id);
}

#[test]
fn failed_decode_clears_the_previous_memo_identity() {
    let good = run(&[1; 1024], 32);
    let broken = good.damaged_at(9);
    let key = 0u32.to_be_bytes();
    let mut workspace = LookupWorkspace::default();
    workspace.get(good.view(), &key, 0).unwrap();
    assert!(workspace.memo[0].is_some());
    assert!(workspace.get(broken.view(), &key, 0).is_err());
    assert!(workspace.memo[0].is_none());
    workspace.get(good.view(), &key, 0).unwrap();
    assert_eq!(workspace.blocks_loaded, 3);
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
        .get(large_blocks.view(), &first_key, 0)
        .unwrap()
        .unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&value));
    assert!(workspace.decoded_bytes() > crate::run::RAW_BLOCK_CAP as u64);
    assert!(workspace.memo[0].is_some());
    let loaded = workspace.blocks_loaded();
    let (_, found) = workspace
        .get(large_blocks.view(), &1u32.to_be_bytes(), 0)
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
            .get(ordinary.view(), &key.to_be_bytes(), buffer)
            .unwrap();
    }
    assert!(workspace.memo.iter().all(Option::is_some));
    assert!(workspace.capacity() <= 2 * crate::run::RAW_BLOCK_CAP);
    // Blocks within the retained scratch bound memoize and survive trim.
    let retained = run(&vec![4; 2 * crate::run::RAW_BLOCK_CAP], 1);
    workspace
        .get(retained.view(), &0u32.to_be_bytes(), 0)
        .unwrap();
    assert!(workspace.memo[0].is_some());
    let capacity = workspace.buffers[0].capacity();
    assert!(capacity <= limit);
    workspace.trim(limit);
    assert_eq!(workspace.buffers[0].capacity(), capacity);
    assert!(workspace.memo[0].is_some());
    let loaded = workspace.blocks_loaded();
    workspace
        .get(retained.view(), &0u32.to_be_bytes(), 0)
        .unwrap();
    assert_eq!(workspace.blocks_loaded(), loaded);
    // Blocks above the retained scratch bound do not memoize and trim away.
    let oversized = run(&vec![4; limit + 1], 1);
    workspace
        .get(oversized.view(), &0u32.to_be_bytes(), 0)
        .unwrap();
    assert!(workspace.memo[0].is_none());
    workspace.trim(limit);
    assert_eq!(workspace.buffers[0].capacity(), 0);
    assert!(workspace.memo[0].is_none());
    assert!(workspace.capacity() <= 2 * limit);
}

fn share(workspace: &mut LookupWorkspace, buffer: usize) -> Arc<Vec<u8>> {
    let DecodeSlot::Owned(bytes) = std::mem::take(&mut workspace.buffers[buffer]) else {
        panic!("the block was decoded into owned scratch");
    };
    let shared = Arc::new(bytes);
    workspace.buffers[buffer] = DecodeSlot::Shared(Arc::clone(&shared));
    shared
}

#[test]
fn shared_slot_values_borrow_the_block_without_copying_or_decoding() {
    let run = run(&[7; 1024], 32);
    let mut workspace = LookupWorkspace::default();
    let (_, found) = workspace
        .get(run.view(), &0u32.to_be_bytes(), 0)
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
        .get(run.view(), &1u32.to_be_bytes(), 0)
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
    let (_, winner) = workspace.get(first.view(), &key, 1).unwrap().unwrap();
    workspace.get(first.view(), &key, 0).unwrap();
    let shared = share(&mut workspace, 0);
    let original = shared.as_ref().clone();
    let (_, found) = workspace.get(second.view(), &key, 0).unwrap().unwrap();
    assert!(matches!(workspace.buffers[0], DecodeSlot::Owned(_)));
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
    assert_eq!(workspace.value(winner), Value::Bytes(&[1; 1024]));
    assert_eq!(shared.as_ref(), &original);
    assert_eq!(Arc::strong_count(&shared), 1);
    assert!(workspace.memo[0].is_some());
    assert!(workspace.capacity() >= shared.len());
    let work = (workspace.blocks_loaded(), workspace.decoded_bytes());
    workspace.get(second.view(), &key, 0).unwrap();
    assert_eq!((workspace.blocks_loaded(), workspace.decoded_bytes()), work);

    let shared = share(&mut workspace, 0);
    assert!(workspace.get(broken.view(), &key, 0).is_err());
    assert!(workspace.memo[0].is_none());
    assert!(matches!(workspace.buffers[0], DecodeSlot::Owned(_)));
    assert_eq!(Arc::strong_count(&shared), 1);
    let (_, found) = workspace.get(second.view(), &key, 0).unwrap().unwrap();
    assert_eq!(workspace.value(found), Value::Bytes(&[2; 1024]));
}

#[test]
fn shared_slot_trimming_releases_blocks_and_clears_only_their_memos() {
    let run = run(&[3; 1024], 32);
    let key = 0u32.to_be_bytes();
    for buffer in 0..2 {
        let mut workspace = LookupWorkspace::default();
        for slot in 0..2 {
            workspace.get(run.view(), &key, slot).unwrap();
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
        workspace.get(run.view(), &key, 1 - buffer).unwrap();
        assert_eq!(workspace.blocks_loaded(), loaded);
        workspace.get(run.view(), &key, buffer).unwrap();
        assert_eq!(workspace.blocks_loaded(), loaded + 1);
    }
}
