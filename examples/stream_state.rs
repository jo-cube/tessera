//! A single consumer owns offsets, window counters and results. A checkpoint
//! captures them together. External sinks would need their own deduplication.
//! Event time would require watermarks and policies for late events and idle inputs.

use std::collections::BTreeMap;

use tessera::{Engine, Keyspace, Options, PartitionKey, WriteBatch};

const PARTITIONS: u32 = 4;
const LOG_LEN: u64 = 2_173;
const POLL_SIZE: u64 = 128;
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

fn number(space: &Keyspace, key: &[u8]) -> tessera::Result<u64> {
    Ok(space
        .get(key)?
        .map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap())))
}

const FIRST_OPEN: &[u8] = b"first-open";

/// Commit each slice with its exclusive end offset, even within a single poll.
fn poll(engine: &Engine, size: u64) -> tessera::Result<()> {
    let state = engine.keyspace("state")?;
    let offsets = engine.keyspace("offsets")?;
    let first_open = number(&engine.keyspace("results")?, FIRST_OPEN)?;
    let mut reader = engine.reader();
    let mut batch = WriteBatch::new();
    for p in 0..PARTITIONS {
        let key = offset_key(p);
        let mut start = number(&offsets, &key)?;
        let end = start.saturating_add(size).min(LOG_LEN);
        while start < end {
            let window = start / WINDOW_SIZE;
            assert!(window >= first_open, "cannot reopen a closed window");
            let counters = engine.keyspace(&window_name(window))?;
            let stop = end.min((window + 1) * WINDOW_SIZE);
            let mut increments = BTreeMap::new();
            batch.clear();
            for offset in start..stop {
                let (user, value) = log_record(p, offset);
                batch.put(&state, &user, &value);
                *increments.entry(user).or_insert(0u64) += 1;
            }
            for (user, delta) in increments {
                let base = reader
                    .get(&counters, &user)?
                    .map_or(0, |v| u64::from_be_bytes(v.try_into().unwrap()));
                batch.put(&counters, &user, &(base + delta).to_be_bytes());
            }
            batch.put(&offsets, &key, &stop.to_be_bytes());
            engine.write(&batch)?;
            start = stop;
        }
    }
    Ok(())
}

fn total(engine: &Engine, counters: &Keyspace) -> tessera::Result<u64> {
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(counters, b"");
    let mut events = 0;
    while let Some((_, value)) = scan.next()? {
        events += u64::from_be_bytes(value.try_into().unwrap());
    }
    Ok(events)
}

fn minimum_offset(offsets: &Keyspace) -> tessera::Result<u64> {
    let mut minimum = LOG_LEN;
    for p in 0..PARTITIONS {
        minimum = minimum.min(number(offsets, &offset_key(p))?);
    }
    Ok(minimum)
}

/// The slowest partition decides which windows are complete.
fn close_due(engine: &Engine, crash_before_drop: bool) -> tessera::Result<()> {
    let offsets = engine.keyspace("offsets")?;
    let results = engine.keyspace("results")?;
    let minimum = minimum_offset(&offsets)?;
    for window in number(&results, FIRST_OPEN)?..minimum / WINDOW_SIZE {
        let name = window_name(window);
        let counters = engine.existing_keyspace(&name)?.expect("complete window");
        let events = total(engine, &counters)?;
        let mut batch = WriteBatch::new();
        batch.put(&results, name.as_bytes(), &events.to_be_bytes());
        batch.put(&results, FIRST_OPEN, &(window + 1).to_be_bytes());
        engine.write(&batch)?;
        if crash_before_drop {
            engine.checkpoint()?;
            return Ok(());
        }
        engine.drop_keyspace(&name)?;
    }
    Ok(())
}

fn resume(engine: &Engine) -> tessera::Result<()> {
    let first_open = number(&engine.keyspace("results")?, FIRST_OPEN)?;
    for name in engine.keyspaces() {
        if let Some(id) = name.strip_prefix("win-")
            && id.parse::<u64>().unwrap() < first_open
        {
            engine.drop_keyspace(&name)?;
        }
    }
    // A checkpoint may also have caught a poll before any windows closed.
    close_due(engine, false)
}

fn check_entries(
    engine: &Engine,
    name: &str,
    mut expected: BTreeMap<Vec<u8>, Vec<u8>>,
) -> tessera::Result<()> {
    let space = engine.existing_keyspace(name)?.expect("missing keyspace");
    let snapshot = engine.snapshot();
    let mut reader = snapshot.reader();
    let mut scan = reader.prefix(&space, b"");
    while let Some((key, value)) = scan.next()? {
        assert_eq!(expected.remove(key).as_deref(), Some(value));
    }
    assert!(expected.is_empty());
    Ok(())
}

/// Replay one record at a time, independently of the poll boundaries.
fn verify(engine: &Engine, end: u64) -> tessera::Result<()> {
    let mut state = BTreeMap::new();
    let mut results = BTreeMap::new();
    let mut open = BTreeMap::new();
    let mut totals = BTreeMap::new();
    let first_open = end / WINDOW_SIZE;
    let offsets = engine.existing_keyspace("offsets")?.unwrap();
    for p in 0..PARTITIONS {
        assert_eq!(number(&offsets, &offset_key(p))?, end);
        for offset in 0..end {
            let (key, value) = log_record(p, offset);
            let window = offset / WINDOW_SIZE;
            if window < first_open {
                *totals.entry(window).or_insert(0u64) += 1;
            } else {
                *open.entry(key.clone()).or_insert(0u64) += 1;
            }
            state.insert(key, value);
        }
    }
    for (window, count) in totals {
        let name = window_name(window);
        assert!(engine.existing_keyspace(&name)?.is_none());
        results.insert(name.into_bytes(), count.to_be_bytes().to_vec());
    }
    results.insert(FIRST_OPEN.to_vec(), first_open.to_be_bytes().to_vec());
    check_entries(engine, "results", results)?;
    check_entries(engine, "state", state)?;
    if !open.is_empty() {
        let counts = open
            .into_iter()
            .map(|(k, n)| (k, n.to_be_bytes().to_vec()))
            .collect();
        check_entries(engine, &window_name(first_open), counts)?;
    }
    Ok(())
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

    // Poll up to a checkpoint barrier, then lose a large poll and two uncheckpointed closes.
    let engine = Engine::open(&dir, options)?;
    let barrier = 640u64;
    let large_poll = 1_128;
    for start in (0..barrier).step_by(POLL_SIZE as usize) {
        poll(&engine, POLL_SIZE.min(barrier - start))?;
        close_due(&engine, false)?;
    }
    engine.checkpoint()?;
    poll(&engine, large_poll)?;
    close_due(&engine, false)?;
    verify(&engine, barrier + large_poll)?;
    engine.close()?;

    // Replay the large poll. This time a checkpoint catches the first result
    // and its marker before the corresponding keyspace has been dropped.
    let engine = Engine::open(&dir, options)?;
    resume(&engine)?;
    verify(&engine, barrier)?;
    poll(&engine, large_poll)?;
    close_due(&engine, true)?;
    engine.close()?;

    let engine = Engine::open(&dir, options)?;
    assert_eq!(number(&engine.keyspace("results")?, FIRST_OPEN)?, 2);
    assert!(engine.existing_keyspace("win-1")?.is_some());
    resume(&engine)?;
    verify(&engine, barrier + large_poll)?;
    while minimum_offset(&engine.keyspace("offsets")?)? < LOG_LEN {
        poll(&engine, POLL_SIZE)?;
        close_due(&engine, false)?;
    }
    engine.checkpoint()?;
    engine.close()?;

    let engine = Engine::open(&dir, options)?;
    verify(&engine, LOG_LEN)?;
    engine.close()?;
    std::fs::remove_dir_all(&dir)?;
    println!("stream_state: resumed exactly and dropped closed windows");
    Ok(())
}
