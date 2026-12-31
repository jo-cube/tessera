# Guide

Each keyspace is a named, sorted map from bytes to bytes. A successful
write is visible in RAM. Workers *flush* the write buffer (memtable)
into sorted files in RAM. Records can wait with their values on separate
pages or go straight into packed files, where groups of records form
blocks. You can read data at any stage. Only a checkpoint saves it
across a restart.

- [Lay out data](#laying-out-data), [size the store](#memory-and-admission)
  and choose [options](options.md) and [caches](#caches).
- [Build a view or stream processor](#recipes), [scan a keyspace](#keyspaces-and-scans)
  or [share handles](#threads-and-handles).
- [Save and recover state](#durability-checkpoints-and-recovery),
  [upgrade](releases.md#moving-to-a-new-format) or [handle errors](#errors).

## Laying out data

**Start with the scan.** Keys sort by byte. Put the fields you match
exactly first, then the field you range over, then a unique tie-breaker.
For a customer's orders by time, use `customer/time/order`. A scan of
`ada/` then visits Ada's orders in time order. Use fixed-width, big-endian
unsigned integers or zero-padded decimal digits so 10 follows 9. Escape
delimiters in variable-length fields. A random ID at the front scatters
one customer's orders across the store.

**Keep similar values together.** Adjacent records can share text and
fields. Compression can also adapt to [different key ranges](../ARCHITECTURE.md#dictionary-training).
Put unlike records such as orders, index entries and offsets in separate
keyspaces. Use one [atomic batch](#materialized-view-rebuilt-from-a-log)
for changes that belong together. For a second scan order, store an index
key in that order and the primary key as its value.

**Choose how to read.** Use `get` for a single key and a scan for a
contiguous range. When you know several keys, `multi_get` can share a
block decode and look up duplicates once. Sorted input saves a sort.
Scattered keys share less work, and `multi_get` bypasses the
[shared block cache](#block-cache). Compare repeated `get` calls on a
snapshot if you need the same view. Keep batches small enough for the
reader to hold all the results.

### Bulk loading and write-heavy tuning

Larger batches spread the cost of a call across more records. They also
hold more data, can wait longer to publish and may exceed the memory
budget. Use `Engine::write` when the whole batch must appear together.
For independent updates, [`write_each`](#retrying-independent-operations)
can admit a large batch in smaller groups. It always uses the write
buffer, so use `write` to take advantage of sorted input.

For a sorted load, fill a `WriteBatch` with unique keys in increasing
byte order in one keyspace. At a total [record charge](#limits) of
`memtable_size / 2` or more, `write` builds packed files directly.
Across keyspaces the order depends on internal ID prefixes, so sorting
by name is insufficient. Above `min(memtable_size, u32::MAX)` bytes,
even unsorted batches go directly to files and need sorting. Each record
must still fit. Call `batch.clear()` after success to reuse buffers.
Write the final partial batch too.

### Memory and admission

Choose `memory_limit` for the **busy** store. [Measure a trial load](performance.md#sizing-a-store)
with the intended readers, writers and checkpoints. Allow for the packed
data, uncompressed writes, caches, old versions held by readers, and
both inputs and outputs while workers merge files. Leave room for
worker scratch space, [reserves](../ARCHITECTURE.md#wave-admission) and
the largest request. Test writes and recovery with that limit. It covers
all keyspaces and can be exceeded temporarily. Budget separately for
[process memory](performance.md#process-memory).

Near the limit Tessera can flush earlier, evict cache entries and make
writers wait for workers to free space. A pause gives workers time to
merge files, learn compression dictionaries and pack more data. They
cannot free versions still held by a snapshot.

Under a tight `memory_limit`, loading a second, unlike kind of record
into the same keyspace can fail with `MemoryLimit` even if the packed
data would fit, so [use separate keyspaces](#laying-out-data).

- `InvalidInput` for a [record](#limits) means the key, value or full
  charge exceeds a limit, even on replacement. Splitting the batch
  cannot fix that record.
- On `MemoryLimit`, release old snapshots, scans and idle readers. Try
  smaller independent batches or checkpoint before reopening with a
  larger limit. Only table writes consisting entirely of deletes in
  populated keyspaces can use the delete reserve.
- Recovery needs room for the manifest, file buffers, the largest packed
  block and rebuilding tables. If opening returns `MemoryLimit`, the
  checkpoint remains in place. Try a larger budget.

### Reads during and after a load

Reads continue while files are built. During a large load a lookup may
check several overlapping files, and a short scan may merge results
from several sources. Readers also share CPU with background workers.
Measure latency both during writes and after a pause. Once older copies
have been removed, reads can visit fewer files. Tighter packing may
still cost CPU to reconstruct values, especially on long scans. A small
tail of writes can stay in the buffer. You need no flush to read or
[checkpoint](#durability-checkpoints-and-recovery) it.

## Recipes

### Materialized view rebuilt from a log

Give each customer one writer. A read followed by a write is two operations,
so another writer could otherwise change the same aggregate between them.
Put the row, secondary index and aggregate changes in one atomic batch.
Use a single snapshot for queries that follow the index to the rows.

The [full example](../examples/materialized_view.rs) groups a poll's
changes by customer, reads the old summaries with `multi_get` and
checkpoints after all writers finish. To checkpoint during updates, see
[stream offsets](#stream-processing-state-with-exact-resume).

```rust
use tessera::{Engine, KeyspaceOptions, Options, PrefixFilter, WriteBatch};

fn main() -> tessera::Result<()> {
    let engine = Engine::in_memory(Options::default())?;
    let rows = engine.keyspace("rows")?;
    let index = engine.keyspace_with(
        "by_customer",
        KeyspaceOptions::default()
            .prefix_filter(PrefixFilter::Segments { delim: b'/', count: 2 }),
    )?;

    let mut batch = WriteBatch::new();
    batch.put(&rows, b"ada/order/0001", b"total=42");
    batch.put(&index, b"ada/open/0001", b"ada/order/0001");
    engine.write(&batch)?;

    let snapshot = engine.snapshot();
    let (mut keys, mut values) = (snapshot.reader(), snapshot.reader());
    let mut scan = keys.prefix(&index, b"ada/open/");
    let (_, id) = scan.next()?.expect("indexed order");
    assert_eq!(values.get(&rows, id)?, Some(&b"total=42"[..]));
    assert!(scan.next()?.is_none());
    Ok(())
}
```

### Stream-processing state with exact resume

For each input partition, store the **next offset to consume** in the
same `WriteBatch` as the state changes. A checkpoint racing a batch then
captures both or neither. Serialize updates to the same input partition.
If you keep offsets in `checkpoint_with` metadata instead, finish pending
writes and pause the relevant writers from before choosing the offsets
until the call returns.

```rust
use tessera::{Engine, Options, WriteBatch};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::temp_dir().join(format!("tessera-offset-{}", std::process::id()));
    std::fs::create_dir(&dir)?;
    let engine = Engine::open(&dir, Options::default())?;
    let state = engine.keyspace("state")?;
    let offsets = engine.keyspace("offsets")?;
    let mut batch = WriteBatch::new();
    batch.put(&state, b"p0/user-7", b"count=3");
    batch.put(&offsets, b"p0", &42_u64.to_be_bytes());
    engine.write(&batch)?;
    engine.checkpoint()?;
    state.put(b"p0/user-7", b"uncheckpointed")?;
    drop((state, offsets));
    engine.close()?;

    let recovered = Engine::open_existing(&dir, Options::default())?;
    let offsets = recovered.existing_keyspace("offsets")?.expect("offsets");
    let state = recovered.existing_keyspace("state")?.expect("state");
    assert_eq!(offsets.get(b"p0")?, Some(42_u64.to_be_bytes().to_vec()));
    assert_eq!(state.get(b"p0/user-7")?.as_deref(), Some(&b"count=3"[..]));
    recovered.close()?;
    std::fs::remove_dir_all(dir)?;
    Ok(())
}
```

The [windowed consumer](../examples/stream_state.rs) closes a window once
the slowest input has passed it. It writes the result and next open window
together before dropping the window keyspace. On restart it finishes
pending drops and closes, then resumes each input at its stored offset.
An external sink still needs a way to deduplicate deliveries.

### Retrying independent operations

`Engine::write_each` checks the batch before writing, then applies
atomic groups in input order up to the smaller of the
[rotation target](options.md#memtable_size) and `u32::MAX` bytes.
A larger individual record gets its own group. Other writes can run
between groups. Reads, snapshots and checkpoints can see a prefix of
the batch. On the first failure, `Error::unapplied_indices()` lists the
remaining zero-based positions.
Retry only if doing so cannot overwrite intervening changes.

```rust
use tessera::{Engine, ErrorKind, Options, WriteBatch, MAX_KEY_LEN};

fn main() -> tessera::Result<()> {
    let engine = Engine::in_memory(Options::default())?;
    let events = engine.keyspace("events")?;
    let keys = [b"valid".to_vec(), vec![0; MAX_KEY_LEN + 1]];
    let mut batch = WriteBatch::new();
    for key in &keys {
        batch.put(&events, key, b"seen");
    }
    let error = engine.write_each(&batch).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    // Validation failed before any write. Fix the bad key before retrying.
    assert_eq!(error.unapplied_indices(), &[0, 1]);
    assert_eq!(events.get(&keys[0])?, None);
    Ok(())
}
```

## Behaviour reference

### Operations and consistency

Keys and values are arbitrary byte strings. Empty keys and values are valid.
Two keyspaces can hold different values for the same key.

- **Writes.** `Keyspace::put` and `Keyspace::delete` change one key.
  `Engine::write` applies the whole batch atomically across keyspaces.
  The last operation on a key wins. An error means none of the batch was
  applied. [`write_each`](#retrying-independent-operations) can apply part.
- **Latest reads.** `Keyspace::get` returns an owned copy. Each `Reader::get`
  or `Reader::multi_get` sees one consistent state. Separate calls may see
  different states. `multi_get` returns results in input order.
- **Snapshots.** `Engine::snapshot` captures all keyspaces at one moment and
  keeps no lock. Reads through it keep seeing that state, even after
  `Engine::close`. A keyspace created after the snapshot reads as empty.
  Values from point and batch lookups borrow the reader's buffers.
- **Scans.** `Reader::prefix` matches raw key bytes. `Reader::range` accepts
  the ranges described by `KeyRange`. Both lend each live key once in
  ascending order. A latest scan pins its sources when constructed and
  can finish after close or a keyspace drop. Check `scan.next()?` even on
  the first step, since that is where setup errors appear. The reader can
  retain the pins until its next call or drop. Reuse it for short scans.

### Keyspaces and scans

Use `keyspace(name)` to create or open, `existing_keyspace(name)` to
look up without creating and `keyspaces()` to list live names in byte
order. See [name and count limits](#limits). `drop_keyspace` retires the
data. Latest operations using old handles or batches then fail with
`KeyspaceDropped`. A snapshot from before the drop still reads the old
keyspace with its original handle. Recreating the name gives a new ID and
an empty keyspace. A snapshot from before its creation sees it as empty.

To copy a keyspace's settings, use
`to.keyspace_with(source.name(), source.options())?`. This replaces the
options if the target already exists. `Keyspace::options()` reads the
current [keyspace options](options.md#keyspace-options) through any handle.
If you need the settings and records to match, pause changes to the
keyspace while taking the snapshot and reading its options.

For flushed keys, a [prefix filter](options.md#keyspaceoptionsprefix_filter)
can rule out files. For queries on `42/7/` use
`Segments { delim: b'/', count: 2 }`. For both `42/` and `42/7/` try
`SegmentsUpTo` with the same settings. The trailing slash matters.
`42/7` completes only one segment. A bounded range uses the common
prefix of its two bounds.

**Why can an empty scan decode a block?** A file can span the requested
prefix without containing it. A filter may be absent, use another rule,
cover only a coarser prefix or give a false positive. Seeking then needs
the keys in a candidate block. Even a matching key may be deleted or
hidden by a newer file or table. If the [upper bound](../ARCHITECTURE.md#runs)
of a block still shares the prefix, a scan may need the next block to
discover that the matches have ended.

### Waits

Writers can wait for another writer, room for a frozen table, an
overlapping bulk load or [memory](#memory-and-admission). A bulk load
may need earlier writes to reach files before it can publish.
See [write visibility](../ARCHITECTURE.md#from-a-call-to-a-visible-write).

#### Checking a wave catalog

The [catalog](../ARCHITECTURE.md#catalog) tracks published files. Even
when workers are idle, some merges can be pending. For diagnostic builds,
see [how to check the catalog after a flush](../tools/README.md#checking-a-wave-catalog).

### Caches

Both shared caches default to off. Each has its own capacity setting,
limited independently to `memory_limit / 16` when a limit is set.
Entries and miss tracking contribute to `Stats::memory_used`. Small
budgets can leave no room for entries. A second request can admit an
entry if the first miss is still remembered and there is space. **Scans
bypass both caches.**

#### Record cache

For repeat lookups of the same keys, try `record_cache_size`. Latest
gets and multi-gets check memtables first, then can reuse a value or an
absence. Publishing data in that keyspace invalidates older answers,
even for unrelated keys. Rewriting the same data preserves them.
Snapshots skip this cache.

#### Block cache

For single-key gets near one another, including through snapshots, try
`block_cache_size`. A reader can reuse two local decoded blocks even
without sharing. The shared cache can serve other readers on a local miss.
It holds decoded packed blocks. Multi-gets, waiting pages and raw blocks
bypass it. Reopening with compression off still leaves old compressed
blocks readable.

Compare `Stats::block_cache_hits` and `block_cache_misses` over the same
workload. These count shared probes, excluding local reuse. Check
`block_cache_bytes` and leave room for writes.

### Threads and handles

- `Engine`, `Keyspace` and `Snapshot` are cheap `Clone + Send + Sync` handles.
  `WriteBatch`, `Stats` and `Error` are `Send + Sync`.
- Keep one `Reader` per thread. You can move it to another thread, but
  cannot share it by reference. A point result borrows the reader.
  Drop `MultiGet` or `Scan` before using that reader again. Each scan
  result borrows the scan until its next step. To look up rows during a
  scan, use a second reader on the same snapshot.
- `Engine::close` affects all clones. It cancels waiting writers, waits for
  operations already applying, joins workers and releases `LOCK`. Dropping
  the last engine **and** keyspace handle also shuts down the store. Neither
  path takes a checkpoint. Only the first close reports worker errors.
- After `close`, latest reads, writes, keyspace lookups and changes,
  `Keyspace::stats` and checkpoints fail with `Stopped`. See
  [scans and snapshots](#operations-and-consistency) for ongoing reads.
  `Engine::snapshot`, `stats`, `keyspaces` and `metadata` remain available.
  Memory charges can still change, for example when a snapshot drops.

### Durability, checkpoints and recovery

Use a dedicated directory on a local POSIX filesystem
with advisory locks, atomic rename and working file and directory sync.
Keep the path stable while open. Exclude external writers. `in_memory` has
no checkpoint destination.

A checkpoint captures all keyspaces, their options, their data and optional
metadata at one point **during** the call. It takes no forced flush. Writes
can continue during file I/O, so even a write that finished before the call
returned can be outside the saved state. Resume from the saved [input
offsets](#stream-processing-state-with-exact-resume).

- `checkpoint_with(bytes)` replaces the metadata. An empty slice saves
  `Some(empty)`. `checkpoint()` carries forward what `CURRENT` names on disk.
  `metadata()` returns a copy of the last blob recovered or confirmed here.
- On success, the engine has replaced `CURRENT` and synced the containing
  directory. Cleanup is best effort. The previous generation shares files
  with the new one and is no substitute for a separate backup.
- On `Io`, `error.checkpoint_committed()` is true if the replacement was
  confirmed. A failed final directory sync still leaves crash durability
  uncertain. False can also mean the rename reported an error and reading
  back `CURRENT` failed. In that case `metadata()` may lag disk. Keep the
  input log, stop advancing offsets and resolve the state by reopening or
  completing a new coordinated checkpoint.

#### Opening and backups

Use `Engine::open_existing` when you expect a saved store. If the path
is missing, points to a file or has no `CURRENT`, it returns
`ErrorKind::NotFound` without creating anything. This includes a store
opened and closed without ever completing a checkpoint. A checkpoint of
an empty store counts.

Use `Engine::open` when starting empty is acceptable. It creates missing
directories and **starts empty without `CURRENT`**, even if data files
remain. A later checkpoint can reclaim those files.

Both methods hold `LOCK` exclusively until close. If the path might name
a different store, check the expected keyspaces or metadata before writing.

```text
dir/
  CURRENT                      names the committed generation
  LOCK                         advisory exclusive lock while open
  data/<32 hex digits>         packed runs, waiting keys, value pages, tables
  data/<16 hex digits>         immutable trained dictionaries
  ckpt-<20 digits>/MANIFEST    keyspaces, files, views, catalog, metadata
```

Copy the whole directory while closed, including `CURRENT` and `data/`.
Opening follows `CURRENT` only. It checks the manifest against the checksum
in `CURRENT`, checks the referenced files and restores unflushed tables
as frozen groups for workers to flush. A matching older copy of `CURRENT`
and its manifest opens if all its files are present and intact.
A missing referenced file or a failed integrity check gives `Corruption`.
XXH64 checks files for accidental damage. Opening trusts the counts,
filters and index written by Tessera. Packed blocks and waiting value pages
keep a separate CRC-32 checked on access.
A message naming another readable manifest says nothing about its
data files or, if `CURRENT` could not be read, whether it ever committed.
There is no automatic fallback. Preserve the directory and restore a
verified backup or rebuild separately. For unsupported versions see
[migration](releases.md#moving-to-a-new-format).

### Errors

Match on `Error::kind()`. `Display` gives details, `Error::path()` returns the
failing path (if any), `Error::unapplied_indices()` lists the batch positions
a failed `write_each` did not apply, `source()` can expose an underlying
`io::Error`, and `From<Error> for io::Error` maps kinds for `?` ergonomics.

| Kind | Cause | Typical response |
| --- | --- | --- |
| `Config` | option out of range, or checkpoint on an in-memory engine | fix options or open with a directory |
| `InvalidInput` | key, value, record, metadata or keyspace name outside limits, invalid keyspace options or exhausted keyspace IDs | reject or fix the input |
| `MemoryLimit` | a write or recovery needs more [room](#memory-and-admission) | release pins, shrink the request or raise `memory_limit` |
| `KeyspaceDropped` | keyspace was dropped | discard stale handles and batches, check `existing_keyspace` before recreating |
| `UnknownKeyspace` | handle or batch from another engine | programming error |
| `NotFound` | `open_existing` found no [committed checkpoint](#opening-and-backups) | check the path, mount and backup before creating a store |
| `Locked` | another engine or process holds `dir/LOCK` | wait or use another directory |
| `Io` | filesystem or thread startup failure | inspect the cause and [commit outcome](#durability-checkpoints-and-recovery) before retrying |
| `Corruption` | unsupported format or failed integrity check | check the reason, then migrate or restore a backup |
| `Stopped` | engine was closed | stop using the handle |
| `Background` | a worker failed or an earlier panic stopped background work | report a bug |

After a failed build its inputs stay readable. The next writer can
resume the pool. A repeated panic can reach that writer as `Background`.
A damaged input gives `Corruption`. Discard a failed scan. The first
`Engine::close` reports a worker panic as `Background` or an outstanding
compaction failure as `Corruption`.

A panic in the middle of a scheduling step stops background work for good.
New data writes and checkpoints that reach this check fail with
`Background`. Reads continue. A panic while holding another state lock
can poison it. If a writer panics during publication, taking a fresh
snapshot can also panic. Discard the affected engine and recover from a
checkpoint.

### Limits

| Limit | Value |
| --- | --- |
| key length (`MAX_KEY_LEN`) | 64 KiB |
| value length (`MAX_VALUE_LEN`) | 64 MiB |
| single record charge | `key + value + 80 B + 1..=5 B` prefix, `<= memtable_size` |
| checkpoint metadata (`MAX_METADATA_LEN`) | 16 MiB |
| keyspace name (`MAX_KEYSPACE_NAME_LEN`) | 1–64 bytes of `[A-Za-z0-9_.-]` |
| live keyspaces | 4096 |
| keyspace IDs available over store lifetime | 2³² − 1 (IDs never reused) |

For option bounds see [the reference](options.md). For design limits see
[docs/releases.md](releases.md#limitations).
