# Guide

- [Make consistent reads and writes](#operations-and-consistency), including
  [scans](#keyspaces-and-scans) and [sharing handles](#threads-and-handles).
- [Size the store](performance.md#sizing-a-store), choose [options](options.md)
  and [caches](#caches), or diagnose [a refused write](#memory-and-admission).
- [Save and recover state](#durability-checkpoints-and-recovery), [upgrade an
  existing directory](releases.md#moving-to-a-new-format) or [handle an error](#errors).

A successful write is visible in RAM. It can be in a write buffer (a
*memtable*), a waiting file with separate value pages or a packed run of
sorted records. You can read or checkpoint it at any of these stages.
Only a checkpoint saves it across a restart.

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

### Bulk loading and write-heavy tuning

Use `Engine::write`. For the sorted path, fill a `WriteBatch` with unique
keys in increasing byte order in one keyspace. Encode unsigned integers
in big-endian order. After each successful write, call `batch.clear()` to
reuse its buffers. Write the final partial batch too.

Sum the [record charges](#limits) for the batch. At or above
`memtable_size / 2`, a strictly ascending batch goes straight to packed
runs. Ordering across keyspaces uses internal ID prefixes, so sorting by
name is insufficient. Above `memtable_size` even an unsorted batch goes
directly to runs. Each record still has to fit. The engine builds outside
writer stripes, but publication can [wait for earlier work](#waits).
Allow space for the new files alongside their inputs.

### Retrying independent operations

Use `write_each` only when a checkpoint may include a subset of the
operations. The engine groups them in order up to the
[rotation target](options.md#memtable_size), with a larger individual
record in its own group. If admission fails, the zero-based retry
positions start with the first failed group. Retry only if intervening updates cannot be overwritten incorrectly.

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
Keys compare bytewise. The same key in two keyspaces is two distinct records.

- **Writes.** `Keyspace::put` and `Keyspace::delete` change one key.
  `Engine::write` applies the whole batch atomically across keyspaces.
  The last operation on a key wins. If `write` returns an error, it
  applied none of the batch.
- **Independent writes.** `Engine::write_each` checks all keys, values,
  records and keyspaces before writing. It can apply the batch in atomic
  parts, preserving order on each key. Other writes can run between parts.
  Reads, snapshots and checkpoints can see a prefix of the batch. Success covers every operation. On the first
  failure it stops and `Error::unapplied_indices` lists all unapplied positions.
- **Latest reads.** `Keyspace::get` returns an owned copy. Each `Reader::get`
  or `Reader::multi_get` sees one consistent state. Separate calls may see
  different states. `multi_get` looks up duplicate keys once and returns the
  results in input order. Sorted input saves a sort.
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

Put unlike kinds of records in separate keyspaces. One [atomic batch](#operations-and-consistency)
can update them together. Within a keyspace, Tessera can adapt compression
to distinct key ranges. It cannot separate kinds that alternate row by row.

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

Recent keys share one ordered table. For flushed keys, a
[prefix filter](options.md#keyspaceoptionsprefix_filter) can rule out
files. For queries on `42/7/` use `Segments { delim: b'/', count: 2 }`.
   For queries on both `42/` and `42/7/` try `SegmentsUpTo` with the same
   settings. The trailing slash matters. `42/7` completes only one segment.
   A bounded range uses the common prefix of its two bounds.

**Why can an empty scan decode a block?** A file can span the requested
prefix without containing it. A filter may be absent, use another rule,
cover only a coarser prefix or give a false positive. Seeking then needs
the keys in a candidate block. Even a matching key may be deleted or
hidden by a newer file or table. At a block boundary, if the separator
still shares the prefix, a scan may have to inspect the next block to
discover that the matches have ended.

### Memory and admission

`memory_limit` is shared by all keyspaces. Two checks can reject even a
single put into an empty engine.

1. **`InvalidInput`** means a key, value or [record charge](#limits)
   exceeded a fixed limit or `memtable_size`. The engine checks the full
   charge even for a replacement. Splitting a batch cannot fix that record.
2. **`MemoryLimit`** means the request could not get enough headroom.
   The [writer ceiling](../ARCHITECTURE.md#wave-admission) reserves room
   for background work, free chunks and deletes. A large request needs
   extra space below that ceiling. A delete-only table write can use the
   delete reserve if every named keyspace has data. Bulk ingestion cannot.

For frequent rewrites, [measure peak usage](performance.md#sizing-a-store)
over several passes through the same keys and the last merge, when
[input and output files can overlap](../ARCHITECTURE.md#wave-admission).

The engine can evict cached entries, wait for builds, flush active tables,
return unused credit, shed idle buffers and try to reclaim old versions.
It does not wait for you to drop a snapshot. Release old snapshots, scans
and idle readers, reduce the size of independent batches, or reopen with a
larger limit **after saving state**. Check [unapplied positions](#retrying-independent-operations)
for `write_each`. Bulk ingestion checks room during the build and before
publication. A refused atomic write publishes no part of its batch.

Use [the sizing procedure](performance.md#sizing-a-store) to interpret
`Engine::stats()`. Recovery also checks memory for the manifest, file
buffers, the largest packed block and table reconstruction. If `open` returns
`MemoryLimit`, the checkpoint remains in place. Try a larger budget.

### Planning process memory

`engine.stats().memory_used` counts [engine charges](../ARCHITECTURE.md#memory-accounting)
for tables, files, pinned versions, caches and builds. Free pool chunks,
thread stacks, application buffers and pages the allocator keeps for reuse
are extra. `memory_limit` cannot cap the process's resident memory (RSS).

The [settled size](performance.md#sizing-a-store) alone can underestimate
both the load peak and the RSS that remains afterwards. Waiting files can
take more space than the same records in packed blocks. Overwrites can
leave several versions in memory at once. Even after a merge releases
those versions, the allocator can keep their pages.

With the default compression, a keyspace can learn
[repeated text and number spellings](../ARCHITECTURE.md#dictionary-training)
from its own records. Allow time for training and rewriting older files
when measuring the saving. A new dictionary can reuse values packed
with an earlier list. Include a mix of document types and sizes.
A point read can benefit from smaller blocks while a long scan pays to
reconstruct every value. Measure both alongside short scans.

1. **During loading**, replay a representative history at the intended
   scale, with the same writer and worker counts, batches, readers and
   snapshot lifetimes. Include deletes and bursts of replacements. Sample
   RSS alongside `memory_used` from startup through compaction, including
   [deferred folds](../tools/README.md#checking-a-wave-catalog).
2. **For a process budget**, add the highest sampled `memory_used` to
   the largest positive gap between RSS and `memory_used` in any paired
   sample. Use zero if there was no positive gap. These peaks can occur
   at different times. Use at least the process high-water mark if it
   was higher. This covers the measured run. Repeat at the target load
   and allow room for variation and any service buffers the replay omitted.
3. **After loading**, keep the peak budget until you have measured RSS
   at rest in the same process. Check recovery in a fresh process too.
   Closing and reopening in the loader can leave its freed pages resident.

If your service uses glibc's allocator, try `MALLOC_MMAP_THRESHOLD_=131072`
at process startup. Fixing the [mapping threshold](https://sourceware.org/glibc/manual/2.39/html_node/Memory-Allocation-Tunables.html)
can help glibc return pages when large allocations are freed. This affects
the whole process and does not apply to other allocators, musl or macOS.
In single-writer loads of new keys, it reduced settled RSS more than
peak RSS and increased system CPU time and minor page faults. Compare
[process measurements](../tools/README.md#settings) with and without it
on your workload.

### Waits

Writers can wait for a writer stripe, room in the queue of
frozen tables, an overlapping bulk write or memory relief. Under a
memory limit a flush can [use the trainer's slot](../ARCHITECTURE.md#wave-admission).
A bulk write may have to drain earlier frozen tables, overlapping active
keys and pending extensions of packed files. Readers can use the published inputs
while new files are built. See [write visibility](../ARCHITECTURE.md#from-a-call-to-a-visible-write).

#### Checking a wave catalog

A quiet worker pool can still have deferred work. For diagnostic builds,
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
absence from the same keyspace generation. Publishing new data in that
keyspace invalidates older answers, even for unrelated keys. Rewriting
the same data preserves them. Snapshots skip this cache.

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
- After `close`, new latest reads, writes, keyspace lookups and changes,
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
XXH64 checks files for accidental damage. Opening trusts the builder's counts, filters and index. Packed
blocks and waiting value pages keep a separate CRC-32 checked on access.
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
| `Background` | a worker failed, the writer applying a group panicked, or an earlier panic stopped background work | report a bug |

After a failed build its inputs stay readable. The next writer can
resume the pool. A repeated panic can reach that writer as `Background`.
A damaged input gives `Corruption`. Discard a failed scan. The first
`Engine::close` reports a worker panic as `Background` or an outstanding
compaction failure as `Corruption`.

A panic in the middle of a scheduling step stops background work for good.
New data writes and checkpoints that reach this check fail with
`Background`. Reads continue. A panic while holding another state lock
can poison it. Later calls needing the lock may panic. Discard the
affected engine and recover from a checkpoint.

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
