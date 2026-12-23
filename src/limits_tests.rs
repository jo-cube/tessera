//! Boundary tests that must touch maximum-sized values and blocks.
//!
//! Each test writes about 130 MiB and reserves more, so they are ignored by a
//! plain `cargo test`. Run them one at a time under explicit limits with
//! `scripts/validate.sh limits`.

use crate::block::tests::checked;
use crate::block::{
    BlockBuilder, BlockPosition, BuildError, MAX_BLOCK_LEN, MAX_KEY_LEN, MAX_VALUE_LEN,
    RESTART_INTERVAL, RecordWalk, Value,
};
use crate::run::{Codec, LookupWorkspace, MAX_RAW_BLOCK_CAP, Run, RunBuilder};

fn records(block: &[u8]) -> usize {
    let mut walk = RecordWalk::default();
    walk.validate_block_with(block, |_| {}).unwrap();
    walk.record_count
}

#[test]
#[ignore = "large allocations; run with scripts/validate.sh limits"]
fn largest_allowed_record_round_trips() {
    let key = vec![b'k'; MAX_KEY_LEN];
    let value = vec![7; MAX_VALUE_LEN];
    let mut builder = BlockBuilder::new();
    builder
        .append(&key, u64::MAX, Value::Bytes(&value))
        .unwrap();

    builder.seal();
    let block = checked(builder.sealed()).unwrap();
    assert!(block.locate(&key).unwrap().is_some());
    let mut position = BlockPosition::new();
    let record = position.next_record(block).unwrap().unwrap();
    assert!(record.key == key && record.value == Value::Bytes(&value));
}

#[test]
#[ignore = "large allocations; run with scripts/validate.sh limits"]
fn full_builder_rejects_the_record_and_can_still_finish() {
    let value = vec![0; MAX_VALUE_LEN];
    let mut builder = BlockBuilder::new();
    builder.append(b"a", 1, Value::Bytes(&value)).unwrap();
    // A second full value needs slightly more than the remaining half.
    let before = builder.encoded_len();
    assert_eq!(
        builder.append(b"b", 1, Value::Bytes(&value)),
        Err(BuildError::BlockFull)
    );
    assert_eq!(builder.encoded_len(), before);

    builder.append(b"b", 1, Value::Bytes(b"small")).unwrap();
    builder.seal();
    assert!(builder.sealed().len() <= MAX_BLOCK_LEN);
    assert_eq!(records(builder.sealed()), 2);
}

/// The final record lands exactly on the limit, both when it extends the
/// current restart interval and when it needs a new directory entry.
#[test]
#[ignore = "large allocations; run with scripts/validate.sh limits"]
fn block_may_fill_exactly_to_the_length_limit() {
    for (small_records, directory_growth) in [(0, 0), (RESTART_INTERVAL - 1, 12)] {
        let mut builder = BlockBuilder::new();
        let value = vec![0; MAX_VALUE_LEN];
        builder.append(b"a", 1, Value::Bytes(&value)).unwrap();
        for i in 0..small_records {
            let key = format!("a{i:02}");
            builder.append(key.as_bytes(), 1, Value::Tombstone).unwrap();
        }

        // Two key-length bytes, a four-byte tag, sequence and one-byte suffix.
        // Converting the singleton's common tag to per-record tags costs four
        // additional metadata bytes; its header and directory changes cancel.
        let remaining = MAX_BLOCK_LEN - builder.encoded_len();
        let tag_expansion = if small_records == 0 { 4 } else { 0 };
        let filler_len = remaining - 8 - directory_growth - tag_expansion;
        let filler = vec![0; filler_len + 1];
        assert_eq!(
            builder.append(b"b", 1, Value::Bytes(&filler)),
            Err(BuildError::BlockFull)
        );
        builder
            .append(b"b", 1, Value::Bytes(&filler[..filler_len]))
            .unwrap();
        assert_eq!(builder.encoded_len(), MAX_BLOCK_LEN);

        builder.seal();
        assert_eq!(builder.sealed().len(), MAX_BLOCK_LEN);
        assert_eq!(records(builder.sealed()), small_records + 2);
    }
}

/// Even at the largest target, a block is always cut before it can fill, and
/// maximum-sized blocks round trip through every codec.
#[test]
#[ignore = "large allocations; run with scripts/validate.sh limits"]
fn run_never_reports_a_full_block() {
    let largest = vec![1; MAX_VALUE_LEN];
    // Just below the target, so these are not treated as oversized.
    let near_target = vec![2; MAX_RAW_BLOCK_CAP - 2];

    for codec in [Codec::None, Codec::Zstd] {
        let mut builder = RunBuilder::with_raw_block_target(codec, usize::MAX);
        builder.add(b"a", 2, Value::Bytes(&largest)).unwrap();
        builder.add(b"a", 1, Value::Bytes(&largest)).unwrap();
        for seq in (0..3).rev() {
            builder.add(b"b", seq, Value::Bytes(&near_target)).unwrap();
        }

        let run = builder.finish();
        assert_eq!(run.len(), 5);
        let validated = Run::recover(run.as_bytes()).unwrap();
        let mut workspace = LookupWorkspace::default();
        let found = validated.get(b"a", &mut workspace).unwrap().unwrap();
        assert_eq!((found.seq, found.value), (2, Value::Bytes(&largest)));
        assert_eq!(validated.get(b"b", &mut workspace).unwrap().unwrap().seq, 2);
    }
}
