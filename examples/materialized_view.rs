//! Maintain rows, an order status index and customer totals in atomic
//! batches. Each customer has one writer, so a read-modify-write cannot
//! race another writer for that customer. Readers share a view by taking
//! a snapshot for each query. Save the log offset after the writers join.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use tessera::{Engine, Keyspace, Options, PartitionKey, Snapshot, WriteBatch};

const CUSTOMERS: [&str; 4] = ["ada", "grace", "katherine", "margaret"];
const INITIAL_PER_CUSTOMER: u32 = 50;
const EXTRA_PER_CUSTOMER: u32 = 25;
const POLL_STEPS: usize = 8;

fn row_key(customer: &str, id: u32) -> Vec<u8> {
    format!("{customer}/order/{id:06}").into_bytes()
}

fn status_key(customer: &str, status: &str, id: u32) -> Vec<u8> {
    format!("{customer}/{status}/{id:06}").into_bytes()
}

fn agg_key(customer: &str) -> Vec<u8> {
    format!("{customer}/summary").into_bytes()
}

fn parse_pair(bytes: &[u8]) -> (u64, u64) {
    let text = std::str::from_utf8(bytes).expect("UTF-8 summary");
    let (a, b) = text.split_once(',').expect("comma-separated pair");
    (a.parse().unwrap(), b.parse().unwrap())
}

/// Checks through one consistent snapshot that `by_status`, `rows` and `agg`
/// agree for `customer`.
fn check_customer(
    snapshot: &Snapshot,
    rows: &Keyspace,
    by_status: &Keyspace,
    agg: &Keyspace,
    customer: &str,
) -> tessera::Result<(u64, u64)> {
    let mut idx = snapshot.reader();
    let mut val = snapshot.reader();
    let prefix = format!("{customer}/open/");
    let mut scan = idx.prefix(by_status, prefix.as_bytes());
    let (mut count, mut amount) = (0u64, 0u64);
    while let Some((key, _)) = scan.next()? {
        let id: u32 = std::str::from_utf8(&key[prefix.len()..])
            .expect("UTF-8 order id")
            .parse()
            .expect("numeric order id");
        let row = val
            .get(rows, &row_key(customer, id))?
            .expect("indexed order exists");
        let text = std::str::from_utf8(row).expect("UTF-8 row");
        let (status, total) = text.split_once(',').expect("status,amount");
        assert_eq!(status, "open");
        count += 1;
        amount += total.parse::<u64>().unwrap();
    }
    drop(scan);
    let summary = val
        .get(agg, &agg_key(customer))?
        .expect("customer summary exists");
    assert_eq!(parse_pair(summary), (count, amount));
    Ok((count, amount))
}

fn open_view(engine: &Engine) -> tessera::Result<(Keyspace, Keyspace, Keyspace)> {
    let rows = engine.keyspace("rows")?;
    let by_status = engine.keyspace("by_status")?;
    let agg = engine.keyspace("agg")?;
    Ok((rows, by_status, agg))
}

fn update_customers(
    engine: &Engine,
    rows: &Keyspace,
    by_status: &Keyspace,
    agg: &Keyspace,
    group: &[&str],
) -> tessera::Result<()> {
    let mut reader = engine.reader();
    let mut batch = WriteBatch::new();
    for start in (0..EXTRA_PER_CUSTOMER).step_by(POLL_STEPS) {
        batch.clear();
        let mut deltas = BTreeMap::new();
        let end = (start + POLL_STEPS as u32).min(EXTRA_PER_CUSTOMER);
        for step in start..end {
            for &customer in group {
                let (count, amount) = deltas.entry(agg_key(customer)).or_insert((0i64, 0i64));
                // Close an older order on even steps and always open a new one.
                if step.is_multiple_of(2) {
                    let closed = i64::from(step % 40 + 1);
                    batch.put(
                        rows,
                        &row_key(customer, step),
                        format!("closed,{closed}").as_bytes(),
                    );
                    batch.delete(by_status, &status_key(customer, "open", step));
                    batch.put(by_status, &status_key(customer, "closed", step), b"");
                    *count -= 1;
                    *amount -= closed;
                }
                let id = INITIAL_PER_CUSTOMER + step;
                let opened = i64::from(id % 40 + 1);
                batch.put(
                    rows,
                    &row_key(customer, id),
                    format!("open,{opened}").as_bytes(),
                );
                batch.put(by_status, &status_key(customer, "open", id), b"");
                *count += 1;
                *amount += opened;
            }
        }
        // One sorted read per poll. Only this writer updates these customers.
        let keys: Vec<_> = deltas.keys().collect();
        let bases = reader.multi_get(agg, &keys)?;
        for ((key, (dc, da)), base) in deltas.iter().zip(&bases) {
            let (count, amount) = parse_pair(base.expect("summary"));
            let count = count.checked_add_signed(*dc).unwrap();
            let amount = amount.checked_add_signed(*da).unwrap();
            batch.put(agg, key, format!("{count},{amount}").as_bytes());
        }
        engine.write(&batch)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("tessera-view-{}", std::process::id()));
    std::fs::create_dir(&dir)?;

    let mut options = Options::default();
    options.record_cache_size = 4 << 20;
    // Every key starts with its customer (`ada/...`): each customer scan
    // stays on one partition. A poll can update several partitions.
    options.partition_key = PartitionKey::Segments {
        delim: b'/',
        count: 1,
    };
    let engine = Engine::open(&dir, options)?;
    let (rows, by_status, agg) = open_view(&engine)?;

    // 1. Rebuild rows, index entries and aggregates from a log, then checkpoint.
    let mut batch = WriteBatch::new();
    for customer in CUSTOMERS {
        let (mut open_count, mut open_amount) = (0u64, 0u64);
        for id in 0..INITIAL_PER_CUSTOMER {
            let amount = u64::from(id % 40 + 1);
            batch.put(
                &rows,
                &row_key(customer, id),
                format!("open,{amount}").as_bytes(),
            );
            open_count += 1;
            open_amount += amount;
        }
        batch.put(
            &agg,
            &agg_key(customer),
            format!("{open_count},{open_amount}").as_bytes(),
        );
    }
    for customer in CUSTOMERS {
        for id in 0..INITIAL_PER_CUSTOMER {
            batch.put(&by_status, &status_key(customer, "open", id), b"");
        }
    }
    engine.write(&batch)?;
    drop(batch);
    let rebuilt_offset = u64::from(INITIAL_PER_CUSTOMER) * CUSTOMERS.len() as u64;
    engine.checkpoint_with(&rebuilt_offset.to_be_bytes())?;

    // 2. Steady state: partitioned writers update disjoint customers while
    // readers query consistent snapshots and warm point lookups.
    let done = AtomicBool::new(false);
    thread::scope(|scope| -> tessera::Result<()> {
        let writers: Vec<_> = CUSTOMERS
            .chunks(2)
            .map(|group| {
                let (engine, rows, by_status, agg) = (&engine, &rows, &by_status, &agg);
                scope.spawn(move || update_customers(engine, rows, by_status, agg, group))
            })
            .collect();

        let readers: Vec<_> = (0..2)
            .map(|_| {
                let (engine, rows, by_status, agg, done) =
                    (&engine, &rows, &by_status, &agg, &done);
                scope.spawn(move || -> tessera::Result<usize> {
                    let mut point = engine.reader();
                    let mut checks = 0;
                    while !done.load(Ordering::Relaxed) || checks < 20 {
                        let snap = engine.snapshot();
                        for customer in CUSTOMERS {
                            check_customer(&snap, rows, by_status, agg, customer)?;
                            let _ = point.get(rows, &row_key(customer, 1))?;
                        }
                        checks += 1;
                    }
                    Ok(checks)
                })
            })
            .collect();

        // Signal the readers before propagating any writer error or panic.
        // Otherwise the scope would wait for readers that can never finish.
        let results: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        done.store(true, Ordering::Relaxed);
        for result in results {
            result.expect("writer panicked")?;
        }
        for reader in readers {
            let checks = reader.join().expect("reader panicked")?;
            assert!(checks >= 20);
        }
        Ok(())
    })?;

    // All writers have joined: no writes can race with this metadata checkpoint.
    let next_offset = rebuilt_offset + u64::from(EXTRA_PER_CUSTOMER) * CUSTOMERS.len() as u64;
    engine.checkpoint_with(&next_offset.to_be_bytes())?;
    drop((rows, by_status, agg));
    engine.close()?;

    // 3. Reopen: verify expected keyspaces, the recovered view and log offset.
    let engine = Engine::open(&dir, options)?;
    let names = engine.keyspaces();
    assert_eq!(names, ["agg", "by_status", "rows"]);
    let (rows, by_status, agg) = open_view(&engine)?;
    let snap = engine.snapshot();
    let recovered_offset = u64::from_be_bytes(
        engine
            .metadata()
            .expect("checkpoint offset")
            .try_into()
            .expect("8-byte offset"),
    );
    // Each event adds one row. Closing an older order keeps its row.
    let mut reader = snap.reader();
    let mut scan = reader.prefix(&rows, b"");
    let mut recovered_rows = 0u64;
    while scan.next()?.is_some() {
        recovered_rows += 1;
    }
    assert_eq!(recovered_offset, recovered_rows);
    assert_eq!(recovered_offset, next_offset);
    drop(scan);
    drop(reader);
    // Compute the open orders directly from the log, independent of polling.
    let mut expected = (0u64, 0u64);
    for id in 0..INITIAL_PER_CUSTOMER + EXTRA_PER_CUSTOMER {
        if id < EXTRA_PER_CUSTOMER && id.is_multiple_of(2) {
            continue;
        }
        expected.0 += 1;
        expected.1 += u64::from(id % 40 + 1);
    }
    for customer in CUSTOMERS {
        assert_eq!(
            check_customer(&snap, &rows, &by_status, &agg, customer)?,
            expected
        );
    }
    drop(snap);
    engine.close()?;
    std::fs::remove_dir_all(&dir)?;
    println!("materialized_view: rebuilt, updated concurrently and recovered");
    Ok(())
}
