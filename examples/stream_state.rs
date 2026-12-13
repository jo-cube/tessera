//! Stream-processing state with exact resume and tumbling windows.
//!
//! Each input partition's state updates, current window counter and next stream
//! offset go into one partition-local `WriteBatch`. Checkpoints therefore hold
//! offsets that match their state and windows exactly. Closed tumbling windows
//! are scanned and dropped with `Engine::drop_keyspace`. After a simulated crash
//! (closing without a checkpoint), the consumer reopens and replays exactly
//! from its recovered offsets.

use std::collections::BTreeMap;

use tessera::{Engine, Keyspace, Options, PartitionKey, WriteBatch};

const PARTITIONS: u32 = 4;
const LOG_LEN: u64 = 2_000;
const POLL_SIZE: u64 = 100;
const WINDOW_SIZE: u64 = 500;

/// Synthetic stream record for `(partition, offset)`.
fn log_record(partition: u32, offset: u64) -> (Vec<u8>, Vec<u8>) {
    let user = (offset * 7 + u64::from(partition)) % 251;
    let key = format!("p{partition}/user/{user:04}").into_bytes();
    let value = format!("p{partition}@{offset}").into_bytes();
    (key, value)
}

fn offset_key(partition: u32) -> Vec<u8> {
    format!("p{partition}/offset").into_bytes()
}

fn window_name(window: u64) -> String {
    format!("win-{window}")
}

fn next_offset(offsets: &Keyspace, partition: u32) -> tessera::Result<u64> {
    Ok(match offsets.get(&offset_key(partition))? {
        Some(bytes) => u64::from_be_bytes(bytes.try_into().expect("8-byte offset")),
        None => 0,
    })
}

/// Scans a closed tumbling window and drops its keyspace to free its runs.
fn close_window(engine: &Engine, window: u64) -> tessera::Result<u64> {
    let name = window_name(window);
    let Some(ks) = engine.existing_keyspace(&name)? else {
        return Ok(0);
    };
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(&ks, b"");
    let mut events = 0u64;
    while let Some((_, value)) = scan.next()? {
        events += u64::from_be_bytes(value.try_into().expect("8-byte count"));
    }
    drop(scan);
    drop(reader);
    drop(snapshot);
    assert!(engine.drop_keyspace(&name)?);
    Ok(events)
}

/// Consumes up to `polls` polls across all partitions, checkpointing every
/// `checkpoint_every` polls and closing finished tumbling windows.
fn consume(
    engine: &Engine,
    state: &Keyspace,
    offsets: &Keyspace,
    polls: usize,
    checkpoint_every: usize,
) -> tessera::Result<usize> {
    let mut next: Vec<u64> = (0..PARTITIONS)
        .map(|p| next_offset(offsets, p))
        .collect::<tessera::Result<_>>()?;
    let mut reader = engine.reader();
    let mut batch = WriteBatch::new();

    for poll in 1..=polls {
        if next.iter().all(|&n| n == LOG_LEN) {
            return Ok(poll - 1);
        }
        // Process each stream partition in its own single-partition batch so
        // writers could also run one thread per partition without cross-locking.
        for (partition, offset) in (0..PARTITIONS).zip(next.iter_mut()) {
            let end = (*offset + POLL_SIZE).min(LOG_LEN);
            if *offset == end {
                continue;
            }
            let window = *offset / WINDOW_SIZE;
            let win_ks = engine.keyspace(&window_name(window))?;
            let mut win_counts: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            batch.clear();
            for o in *offset..end {
                let (key, value) = log_record(partition, o);
                batch.put(state, &key, &value);
                let count = match win_counts.get(&key) {
                    Some(&c) => c,
                    None => match reader.get(&win_ks, &key)? {
                        Some(b) => u64::from_be_bytes(b.try_into().expect("8-byte count")),
                        None => 0,
                    },
                };
                win_counts.insert(key, count + 1);
            }
            for (key, count) in &win_counts {
                batch.put(&win_ks, key, &count.to_be_bytes());
            }
            *offset = end;
            batch.put(offsets, &offset_key(partition), &end.to_be_bytes());
            engine.write(&batch)?;
        }

        // Once every partition finishes a window, scan and drop it.
        let min_offset = *next.iter().min().unwrap();
        if min_offset > 0 && min_offset.is_multiple_of(WINDOW_SIZE) && min_offset < LOG_LEN {
            let finished = min_offset / WINDOW_SIZE - 1;
            let events = close_window(engine, finished)?;
            assert_eq!(events, WINDOW_SIZE * u64::from(PARTITIONS));
        }
        if poll.is_multiple_of(checkpoint_every) {
            engine.checkpoint()?;
        }
    }
    Ok(polls)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("tessera-stream-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    // Keys start with their stream partition (`p0/...`): route by it, so each
    // poll's batch and its window reads lock one memtable partition.
    let mut options = Options::default();
    options.partition_key = PartitionKey::Segments {
        delim: b'/',
        count: 1,
    };

    // 1. Run 7 polls with a checkpoint at poll 5: window 0 closes and is
    // checkpointed; polls 6–7 are uncommitted when the process exits.
    let engine = Engine::open(&dir, options)?;
    let state = engine.keyspace("state")?;
    let offsets = engine.keyspace("offsets")?;
    assert_eq!(consume(&engine, &state, &offsets, 7, 5)?, 7);
    engine.close()?;

    // 2. Reopen after the crash: verify keyspaces,
    // confirm offsets rolled back to 500 and win-0 stays dropped, then resume.
    let engine = Engine::open(&dir, options)?;
    let names = engine.keyspaces();
    assert!(names.contains(&"state".to_string()));
    assert!(names.contains(&"offsets".to_string()));
    assert!(!names.contains(&window_name(0)));
    let state = engine.keyspace("state")?;
    let offsets = engine.keyspace("offsets")?;
    for p in 0..PARTITIONS {
        assert_eq!(next_offset(&offsets, p)?, 500);
    }
    let remaining = consume(&engine, &state, &offsets, usize::MAX, 5)?;
    assert_eq!(remaining, 15);
    engine.checkpoint()?;
    engine.close()?;

    // 3. Reopen and verify final state and the final open window against a
    // clean reference pass over the whole log.
    let engine = Engine::open(&dir, options)?;
    let state = engine.keyspace("state")?;
    let last_win = engine
        .existing_keyspace(&window_name(LOG_LEN / WINDOW_SIZE - 1))?
        .expect("final window exists");
    assert!(engine.existing_keyspace(&window_name(0))?.is_none());
    assert!(engine.existing_keyspace(&window_name(1))?.is_none());
    assert!(engine.existing_keyspace(&window_name(2))?.is_none());

    let mut expected_state = BTreeMap::new();
    let mut expected_last = BTreeMap::new();
    for p in 0..PARTITIONS {
        for o in 0..LOG_LEN {
            let (k, v) = log_record(p, o);
            expected_state.insert(k.clone(), v);
            if o >= LOG_LEN - WINDOW_SIZE {
                *expected_last.entry(k).or_insert(0u64) += 1;
            }
        }
    }

    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(&state, b"");
    let mut exp = expected_state.into_iter();
    while let Some((k, v)) = scan.next()? {
        let (ek, ev) = exp.next().expect("no extra state keys");
        assert_eq!((k, v), (&ek[..], &ev[..]));
    }
    assert!(exp.next().is_none());
    drop(scan);

    let mut scan = reader.prefix(&last_win, b"");
    let mut exp_win = expected_last.into_iter();
    while let Some((k, v)) = scan.next()? {
        let (ek, ec) = exp_win.next().expect("no extra window keys");
        assert_eq!(k, &ek[..]);
        assert_eq!(u64::from_be_bytes(v.try_into().unwrap()), ec);
    }
    assert!(exp_win.next().is_none());
    drop(scan);
    drop(reader);
    drop(snapshot);
    engine.close()?;
    std::fs::remove_dir_all(&dir)?;
    println!("stream_state: resumed exactly and dropped closed windows");
    Ok(())
}
