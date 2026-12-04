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
fn memo_uses_two_existing_bounded_buffers_and_trims_oversized_records() {
    let ordinary = run(&[3; 1024], 256);
    let mut workspace = LookupWorkspace::default();
    for (buffer, key) in [0u32, 255].into_iter().enumerate() {
        workspace
            .get(ordinary.view(), &key.to_be_bytes(), buffer)
            .unwrap();
    }
    assert!(workspace.memo.iter().all(Option::is_some));
    assert!(workspace.capacity() <= 2 * crate::run::RAW_BLOCK_CAP);
    let oversized = run(&vec![4; 2 * crate::run::RAW_BLOCK_CAP], 1);
    workspace
        .get(oversized.view(), &0u32.to_be_bytes(), 0)
        .unwrap();
    assert!(workspace.memo[0].is_none());
    let capacity = workspace.buffers[0].capacity();
    workspace.trim(1 << 20);
    assert_eq!(workspace.buffers[0].capacity(), capacity);
    assert!(workspace.memo[0].is_none());
    let oversized = run(&vec![4; (1 << 20) + 1], 1);
    workspace
        .get(oversized.view(), &0u32.to_be_bytes(), 0)
        .unwrap();
    workspace.trim(1 << 20);
    assert_eq!(workspace.buffers[0].capacity(), 0);
    assert!(workspace.memo[0].is_none());
    assert!(workspace.capacity() <= 2 * crate::run::RAW_BLOCK_CAP);
}
