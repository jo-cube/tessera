# Guide

Start with the [recipes](#recipes) for your workload, then use the
[behaviour reference](#behaviour-reference) for exact rules on consistency,
memory, threading, checkpoints, errors and limits. Every option's default,
range and trade-off lives in [docs/options.md](options.md); API method
contracts live in rustdoc (`cargo doc --open`).

Writes normally enter shared memtables. The engine freezes them in groups
called cohorts. Overlapping keys can wait in sorted files while workers
combine updates, then gather the winning values into packed files.
A stripe is a set of packed files with disjoint key ranges. A fold merges
stripes. Ordered appends and [bulk loads](#bulk-loading-and-write-heavy-tuning)
can go straight to packed files. Reads and checkpoints see committed writes
throughout this process. See [data flow](../ARCHITECTURE.md#data-flow).

## Recipes

### Materialized view rebuilt from a log

Use this pattern when your process rebuilds queryable state (rows, secondary
indexes and aggregates) from an upstream log, serves concurrent readers, and
checkpoints periodically so restarts replay only recent log events. Full
program: [`examples/materialized_view.rs`](../examples/materialized_view.rs).
For exact resume, follow [step 1 of the stream recipe](#stream-processing-state-with-exact-resume).

1. **Split partitions at the entity.** Start every key with its entity
   (`ada/...`) and set
   [`Options::partition_key`](#keyspaces-and-partitioning) to
   `PartitionKey::Segments { delim: b'/', count: 1 }`, so all of one entity's
   keys share a memtable partition across keyspaces. A `WriteBatch` for one
   entity then locks only that partition. On keyspaces served by prefix scans
   that often miss, enable a matching
   [`KeyspaceOptions::prefix_filter`](options.md#keyspaceoptionsprefix_filter)
   through `Engine::keyspace_with`.
2. **Rebuild with sorted batches, then checkpoint.** During initial replay,
   use [sorted bulk ingestion](#bulk-loading-and-write-heavy-tuning),
   then call `engine.checkpoint()`.
3. **Fold changes by aggregate key.** Give each customer one writer so another
   writer cannot change a summary between reading and writing it. Accumulate
   each poll's count and amount changes in a `BTreeMap`. Read the sorted keys
   with one `Reader::multi_get`, then write each updated summary once in the
   same batch as the rows and index changes.
4. **Serve concurrent readers safely.** Keep one `Reader` per reader thread so
   decompression buffers are reused. Use `engine.snapshot()` whenever a query
   must see consistent data across keyspaces (for example, scanning an index
   and looking up each row).
5. **Tune for read-heavy views.** Enable `record_cache_size` (start at
   4–16 MiB) when readers hit hot keys that writers rarely update, or
   `block_cache_size` when many threads read neighbouring rows (see
   [Caches](#caches)); consider
   `Compression::ZstdFastDecode` if point-read CPU matters more than stored
   bytes. See [docs/options.md](options.md).

```rust,ignore
let mut opts = Options::default();
opts.memory_limit = Some(256 << 20);
opts.record_cache_size = 8 << 20;
opts.partition_key = PartitionKey::Segments { delim: b'/', count: 1 };
let engine = Engine::open(&dir, opts)?;
let rows = engine.keyspace("rows")?;
let by_customer = engine.keyspace_with(
    "by_customer",
    KeyspaceOptions::default()
        .prefix_filter(PrefixFilter::Segments { delim: b'/', count: 2 }),
)?;

// Single-partition, cross-keyspace atomic upsert for customer "ada":
let mut batch = WriteBatch::new();
batch.put(&rows, b"ada/order/0001", b"{\"total\":42}");
batch.put(&by_customer, b"ada/open/0001", b"");
engine.write(&batch)?;

// Consistent cross-keyspace read with two readers on one snapshot:
let snap = engine.snapshot();
let (mut idx, mut val) = (snap.reader(), snap.reader());
let mut scan = idx.prefix(&by_customer, b"ada/open/");
while let Some((k, _)) = scan.next()? {
    let order = &k[b"ada/open/".len()..];
    let _row = val.get(&rows, &[b"ada/order/", order].concat())?;
}
```

### Stream-processing state with exact resume

Use this pattern for a partitioned stream consumer (for example, Kafka) that
maintains keyed state and tumbling windows and must resume without gaps or
re-applying already-checkpointed offsets. Full program:
[`examples/stream_state.rs`](../examples/stream_state.rs).

1. **Store offsets in a keyspace in the same `WriteBatch`.** Write each
   partition's updated state, window entry and next input offset in one
   `WriteBatch`. Any checkpoint then commits offsets that match the data
   exactly, even while other writers continue. To use `checkpoint_with`
   for offsets, finish pending writes and pause the relevant writers from
   before choosing the offsets until the call returns. A write that races
   the start of the call can make it into the checkpoint.
2. **Split polls at offset boundaries.** Keep one keyspace per window. After
   each poll, divide the smallest next offset by the window size. Every window
   below that index is complete, even if the poll crossed several boundaries.
   Have one consumer coordinate writes and closes.
3. **Record results before cleanup.** In order, scan each complete window
   starting at `first-open` (initially zero). Write its result and the next
   `first-open` index in one batch, then drop the window keyspace. Only
   checkpointed results survive a crash. Use the window ID to deduplicate
   deliveries to external sinks.
4. **Reopen and resume.** Retry drops below the recovered marker and finish
   any pending closes before replaying from each partition's stored offset.
   Reject writes below the marker before opening a window keyspace.

```rust,ignore
// Keys start with their stream partition: each batch below locks one memtable partition.
let mut opts = Options::default();
opts.partition_key = PartitionKey::Segments { delim: b'/', count: 1 };
let engine = Engine::open(&dir, opts)?;
let state = engine.keyspace("state")?;
let offsets = engine.keyspace("offsets")?;
let win = engine.keyspace("win-0")?;

let mut batch = WriteBatch::new();
batch.put(&state, b"p0/user-7", b"count=3");
batch.put(&win, b"p0/user-7", b"1");
batch.put(&offsets, b"p0/offset", &next_offset.to_be_bytes());
engine.write(&batch)?;
engine.checkpoint()?;
```

### Bulk loading and write-heavy tuning

Use `Engine::write`. For the sorted path, fill a `WriteBatch` with unique
keys in increasing byte order in one keyspace. Encode unsigned integers
in big-endian order. After each successful write, call `batch.clear()` to
reuse its buffers. Write the final partial batch too.

- **When the engine builds runs directly.** Add up the [record charges](#limits).
  At `memtable_size / 2` or above, strictly ascending batches qualify.
  Across keyspaces, order depends on private keyspace prefixes, so sorting
  by name is insufficient. Above `memtable_size` even unsorted batches
  qualify. Each record still has to fit. Builders work outside partition
  locks. Publication waits for earlier frozen cohorts, overlapping active
  keys and outstanding extensions of packed stripes. It can hold back new
  rotations during that drain. See [data flow](../ARCHITECTURE.md#data-flow).
- **After ingestion** you can read or checkpoint as soon as the write
  returns. If runs arrive before the keyspace has a trained dictionary,
  a later fold can rewrite them with one. Allow space for both the inputs
  and their replacements during this work. For measurement, see
  [checking a wave catalog](#checking-a-wave-catalog).
- **Option levers:** see [docs/options.md](options.md) and
  [docs/performance.md](performance.md#tuning-trade-offs) for `block_size`,
  `memtable_size`, `background_threads` and `compression`
  trade-offs.
- **Independent updates from several writers.** Batch updates to amortize
  coordination. When a batch spans partitions, `write_each` can let other
  writers make progress between parts. Single-partition batches apply
  together. At half the configured table size, even an unsorted batch
  takes the atomic `write` path. Use `write` directly if you need atomicity.
- **Related writes.** Keep rows and indexes, or state and source offsets,
  together with `write`. A checkpoint during `write_each` can capture
  only some operations. Advance a durable offset after all operations
  succeed, and allow for replay if the process stops before that advance.

  Retry the unapplied positions only when that is safe against writes in
  between, as in an idempotent replay where each key has one writer:

  ```rust,ignore
  if let Err(e) = engine.write_each(&batch) {
      for i in e.unapplied_indices() {
          retry.push(events[i].clone());
      }
      return Err(e);
  }
  ```

## Behaviour reference

### Operations and consistency

Keys and values are arbitrary byte strings; empty keys and values are valid.
Keys compare bytewise. The same key in two keyspaces is two distinct records.

- **Writes.** `Keyspace::put` and `Keyspace::delete` change one key.
  `Engine::write` applies the whole batch atomically across keyspaces.
  The last operation on a key wins. A failed batch changes nothing.
- **Independent writes.** `Engine::write_each` checks all keys, values,
  records and keyspaces before writing. It can apply the batch in atomic
  parts, preserving order on each key. Other writes can run between parts.
  Reads, snapshots and checkpoints can see a later operation without an
  earlier one on another key. Success covers every operation. On the first
  failure it stops and `Error::unapplied_indices` lists all unapplied positions.
- **Latest reads.** `Keyspace::get` returns an owned copy. Each `Reader::get`
  or `Reader::multi_get` sees one consistent state. Separate calls may see
  different states. A batch looks up duplicate keys once and returns the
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

### Keyspaces and partitioning

- `Engine::keyspace(name)` opens or creates a keyspace. Memtables are split
  into partitions shared by all keyspaces, and
  [`Options::partition_key`](options.md#partition_key) routes every key to
  one; by default the whole key is hashed, so writes spread evenly.
- **Group scans and prefix filters:** memtable routing and run prefix filters
  are configured independently. Start with `PartitionKey::WholeKey` so writes
  spread evenly (essential for time-ordered or monotonic keys). For short
  entity-scoped batches and memtable scans, try `PartitionKey::Prefix(n)` for a
  fixed-width ID or `PartitionKey::Segments { delim, count }` for delimited
  prefixes. On keyspaces where prefix or narrow range scans often hit
  absent prefixes, declare a
  [`PrefixFilter`](options.md#keyspaceoptionsprefix_filter) through
  `Engine::keyspace_with`. For `<item>/<location>/<date>` keys, use
  `PrefixFilter::Segments { delim: b'/', count: 2 }` when scans only query
  `<item>/<location>/`, or `PrefixFilter::SegmentsUpTo { delim: b'/', count: 2 }`
  when they query both `<item>/` and `<item>/<location>/`. The trailing delimiter
  completes a segment. With `SegmentsUpTo`, `b"42/7/"` can use the first
  two segments and `b"42/7"` only the first. The two-segment rule alone
  cannot filter the latter scan.
- **Batches.** Keeping related keys on one partition lets an atomic batch
  use one write queue. A batch spanning partitions locks them in
  ascending order.
  See [how a write becomes visible](../ARCHITECTURE.md#from-a-call-to-a-visible-write).
- `Engine::existing_keyspace(name)` opens a keyspace only if it exists
  (`Ok(None)` otherwise). `Engine::keyspaces()` lists live names in bytewise
  order.
- Check [limits](#limits) for valid names and keyspace counts.
- `Engine::drop_keyspace(name)` removes a keyspace and retires its runs at once
  (snapshots taken before keep reading it); its handles and batches fail with
  `KeyspaceDropped`. Recreating the name starts an empty keyspace with a new
  internal ID. Creations and drops become durable at the next checkpoint that
  starts after they return (a checkpoint already past its cut keeps the
  catalog at that cut).
- **Overhead.** Each keyspace has its own files, indexes and filters.
  With [Zstandard](options.md#compression), each keyspace can
  [train a dictionary](../ARCHITECTURE.md#dictionary-training) if that
  saves more memory than it takes. Prefer key prefixes over thousands of
  tiny keyspaces.

### Memory and admission

`Options::memory_limit` sets one budget across all keyspaces. The engine
sets aside [room for workers, free chunks and deletes](../ARCHITECTURE.md#wave-admission).
What remains is the writer ceiling. Before a table write, current usage
must be below that ceiling with room for the part of the request beyond
one step of table credit and extra workspace for a request larger than
a rotation.
A delete-only request can also use the delete reserve if the engine holds
data in every keyspace it names.

`Stats::memory_used` includes the following charges.

- active and frozen memtables (each write's key, 1–5 byte keyspace prefix
  and value, plus 80 bytes for a new key or 36 bytes for a replacement,
  including a delete), plus unused active credit bounded as described in
  [Memory accounting](../ARCHITECTURE.md#memory-accounting);
- published runs with their filters, indexes and metadata, plus live keyspace
  dictionaries (`Stats::stored_bytes` covers compressed runs and live keyspace
  dictionary bytes; prepared dictionary tables and retired dictionaries are
  charged separately below);
- immutable catalog pages, counted once across shared versions until final drop;
- retired runs and memtables (`Stats::snapshot_bytes`), including those held by
  snapshots, scans, dropped keyspaces and transient publication cleanup
  (excluding retired dictionaries, which are charged in their own account);
- the chunk pool's unused checked-out capacity;
- real output bytes of in-flight flush, ingest and compaction builds, plus
  their admitted workspace upper bounds and, while a builder holds a block of
  one record longer than the [raw cap](options.md#block_size), three times
  that block;
- record- and block-cache entries, if enabled;
- retained Rust buffer capacity in idle reader slots, including point, scan and
  multi-get buffers;
- prepared tables for live dictionaries, retired dictionaries held by
  snapshots, and in-flight training workspace.

Leave room above the settled files for new writes, concurrent builds and
versions pinned by snapshots. Memory pressure can shorten rotations and
limit worker concurrency. See [wave admission](../ARCHITECTURE.md#wave-admission)
for the reservations. Very large records, unevenly distributed keys and
concurrent writes can cause temporary overshoot. Process memory also
includes allocator overhead, free chunks, stacks, caller buffers and active
readers. Measure peak resident memory separately.

Each thread can keep one idle set of buffers per engine. Latest and
snapshot lookups share its point result buffer. On return to the pool a
reader releases a point result buffer larger than 1 MiB.
With a memory limit, idle reader slots together can keep up to one
sixteenth of the writer ceiling. A returning buffer set that would
exceed that budget is freed. Its next lookup may allocate again.

Concurrent writes can share a turn. If the group cannot fit, the engine
tries requests separately. When no ordinary room remains, consecutive
puts already waiting together can receive the same refusal. The engine
checks a delete separately. A request too large to fit even in an empty
engine fails without forcing a flush.

At the ceiling the engine sheds caches, lets workers finish outstanding
work and seals waiting files. It can flush active tables to make room.
For a put with less than one sixteenth of a rotation in active tables,
it returns unused table credit instead of forcing a tiny flush. It can
discard remaining caches and idle reader buffers, reclaim older versions
and fold live stripes if writes have already paid for the pass.

Admission does not wait for snapshots or busy readers to release memory,
for a future maintenance timer or for a rewrite that lacks room to start.
If the request still cannot fit, an atomic write returns
`ErrorKind::MemoryLimit` without changing any key. For `write_each`, check
the unapplied positions. Reads continue. Release old snapshots, drop
unneeded keyspaces or allow more memory. Split independent batches if
one request is too large. For a single record that cannot fit, raise
the limit or reduce the record. Increasing `memtable_size` alone cannot
supply missing memory.

Recovery checks room for files, decoded blocks and unflushed tables.
`Engine::open` can return `ErrorKind::MemoryLimit` even if the stored
files alone fit. The checkpoint stays intact. A bulk write checks for room as it builds
private files and again before publication. It can wait for memory at
each check. If relief fails, it discards the private files.

### Waits

Writers can wait for a partition or a batch leader, for room in the frozen queue, for an overlapping ingestion or for memory
relief. Workers publish complete cohorts in order. A slow early job can
therefore hold back later ones. Writers release partition locks before
waiting for background progress. Readers can keep using the published
inputs while workers build replacements. Snapshots and scans that outlive
a rewrite keep their original sources charged.

### Caches

Two opt-in caches serve point reads that miss the memtables. **Scans use
neither cache, even when repeated.** Both are off by
default, each is capped at `memory_limit / 16` on its own, both are counted in
`Stats::memory_used`, and writers waiting for memory evict from both, in
proportion to what each holds, before anything else.

| Read pattern | Cache |
| --- | --- |
| The same exact keys, read again and again | Record cache |
| Multiple threads looking up individual keys in the same blocks | Block cache |
| Hot keys scattered over the key space | Record cache |
| Point lookups through snapshots | Block cache (the record cache skips snapshots) |

For a latest-state get, the record cache can answer first. A miss may
lead to a packed block lookup. Each reader has two decode buffers.
The shared block cache helps when other threads request those blocks too.

#### Record cache

`Options::record_cache_size` (default `0`, off) caches point-read results
(`Reader::get`, `Reader::multi_get`, `Keyspace::get`) that missed the memtables
and read the runs—both found values and absent keys. A key enters on its second
miss.

- **Invalidation.** An entry is valid only for the generation from which it
  was read. Publishing new values or deletions in a keyspace invalidates its
  older entries. Rewriting the same logical data preserves the generation.
  Snapshots skip this cache.
- **When to use it:** enable when readers repeatedly query keys that writers
  rarely update (for example, a materialized view). Recently written keys are
  already answered by memtables, so read-modify-write traffic seldom benefits.
  Start at 4–16 MiB and measure. Frequent publications can keep a keyspace's
  entries cold. Even a hit takes a cache shard lock, but it skips file
  searches and filter probes.
- **Accounting:** each entry charges power-of-two allocator-rounded sizes for
  the key (with `Arc` header + 4 words) and value (if present, + 4 words), plus
  128 bytes for map/queue slots. Each shard's filter of first misses (one 8-byte word
  per slot) grows on demand and is charged too.

#### Block cache

`Options::block_cache_size` (default `0`, off) shares decompressed blocks
between every reader thread of an engine, for `Reader::get`, `Keyspace::get`
and snapshot gets. It covers packed blocks. Multi-gets and waiting value
pages bypass this cache.

- **Lookup.** Even with this cache disabled, a reader can reuse two
  decoded blocks across gets. One slot serves the bottom row and the
  other serves newer rows. On a local miss the reader checks the shared
  cache if enabled. A shared hit lends the block without copying it.
  Decompression runs outside the cache lock. A second shared request
  can admit the block if its first request is still remembered. CLOCK
  eviction gives recently used blocks another turn.
- **Freshness:** a block never changes, so nothing is invalidated: flushes and
  compactions leave cached blocks of unchanged runs in place. Blocks of runs
  whose backing is finally dropped are removed on the next cache admission
  or shedding pass; snapshots and bounded aliases keep the backing live.
- **When to use it:** many threads reading keys near each other, such as the
  children of one parent in a keyspace partitioned by a key prefix, or reads
  during frequent flushes and compactions. It holds whole raw blocks (up to
  64 × `block_size`, plus one oversized record), so for hot keys scattered
  with no locality it spends far more memory per hit than the record cache,
  and can cost more than it saves. On cold uniform workloads over working sets
  much larger than the cache, it shows no consistent benefit and can regress
  latency; leave it off for that pattern unless your own measurements show a
  gain.
  It does nothing for `Compression::Uncompressed`, whose values are read in
  place.
- **Accounting:** each block charges its length plus `Arc` header rounded up
  to 512 bytes, plus 128 bytes for its slot, membership flag and map entry.
  On a miss, a shard allocates a filter
  to remember first requests only if the writer ceiling allows the charge.
  It uses one 8-byte word per full 4 KiB of shard capacity, rounding the word
  count up to a power of two and clamping it to 64–65,536. A shard’s charge
  moves in steps of a sixteenth of the shard (at most 1 MiB), so the charge
  exceeds the bytes held by less than `block_cache_size / 16`. A block a
  reader still holds after eviction is not charged: each reader holds at most
  two. Idle readers retain shared blocks only while the cache owns them; an
  eviction after a reader went idle can pin up to two blocks per thread and
  engine until its next read or thread exit.
- **Stats:** `Stats::block_cache_hits`, `block_cache_misses` and
  `block_cache_bytes`.

### Checking a wave catalog

For measurements with the hidden `diagnostics` feature, stop writing and
check both calls below. The first publishes active tables. The second seals
open waves and waits for runnable work, including dictionary training.
It leaves future folds on their deadlines.

```rust,ignore
use tessera::diagnostics::{self, EngineDiagnostics};

engine.flush()?;
engine.wait_for_compaction()?;
let status = engine.background_status();
let stats = engine.engine_stats();
let drained = status.running && !status.busy
    && stats.frozen_tables == 0 && stats.waiting_files == 0;
let tidy = drained && stats.max_stripes <= 1
    && diagnostics::pending_folds(&engine) == 0;
```

A job parked for memory still counts as busy. After draining, even a
single stripe can be due for a dictionary rewrite. To advance those
deadlines, use `while diagnostics::advance_folds(&engine)? {}` and sample
again. The loop can finish with work still parked.

Without a memory limit, workers may still be releasing replaced files
and workspace when `wait_for_compaction` returns. A memory sample taken
then can include [temporary charges](#memory-and-admission) and
[cached blocks](#block-cache) from the replaced files.

`stats.max_waiting_rows` and `stats.max_stripes` are maxima across keyspaces.
`stats.waiting_files` is a total. Use `engine.keyspace_stats()` for each
keyspace's `waiting_rows`, `waiting_files` and `stripes`. The
[counters example](../tools/README.md) reports `drained` and `tidy` in
`wave_state`.

### Threads and handles

- `Engine`, `Keyspace` and `Snapshot` are cheap `Clone + Send + Sync` handles.
  `WriteBatch`, `Stats` and `Error` are `Send + Sync`.
- `Reader` is `Send`, not `Sync`: keep one per thread. Returned values borrow
  the reader until its next call; `MultiGet` holds that borrow until dropped
  (returning its result buffer to the reader), and `Scan` holds it for its
  lifetime (use a second reader on the same snapshot to look up keys while
  scanning).
- No public call holds an internal lock after returning.
- The [worker pool](options.md#background_threads) handles all background jobs.
  `Engine::close` or dropping the last `Engine` and `Keyspace` handle
  joins the workers and releases `LOCK` without writing to
  disk. Closing wakes waiting writers with `Stopped` without waiting for
  background progress; a refused write takes no sequence number and leaves no
  partial batch, except that a `write_each` call keeps the parts it applied
  before the refusal. Writes already applying finish.
- After `close`, new latest reads, writes, keyspace lookups and changes,
  `Keyspace::stats` and checkpoints fail with `Stopped`. See
  [scans and snapshots](#operations-and-consistency) for ongoing reads.
  `Engine::snapshot`, `stats`, `keyspaces` and `metadata` remain available.
  Memory charges can still change, for example when a snapshot drops.
  Only the first close reports worker errors.

### Durability, checkpoints and recovery

Only `Engine::checkpoint` and `Engine::checkpoint_with` persist data.
Closing, dropping or crashing loses all writes since the last committed
checkpoint.

- **Commit protocol:** a checkpoint takes the runs and the unflushed
  memtables at one sequence ceiling, flushing nothing, and writes files
  outside partition locks while writes continue. Unchanged run files are
  reused by stable ID; memtable records go to table files, each holding one
  memtable cohort's records written since that cohort's previous table file.
  Every new file and directory is
  synced before atomically renaming `CURRENT.tmp` over `CURRENT`; the previous
  generation's files remain until the next commit. A failure before commit
  leaves the previous checkpoint intact; on `ErrorKind::Io`, check
  `Error::checkpoint_committed()` to see whether the engine confirmed the
  replacement of `CURRENT`. A false result can also mean the rename reported
  an error and the engine could not read back `CURRENT` to check the outcome.
- **Metadata:** `checkpoint_with(blob)` stores up to 16 MiB atomically with the
  checkpoint; `Engine::metadata()` returns the last blob recovered or
  confirmed by this engine. Plain `checkpoint()` carries forward the metadata of the checkpoint
  `CURRENT` names, so after an error whose commit could not be confirmed it
  keeps the newer blob, and `Engine::metadata()` catches up at that commit.
- **Recovery:** `Engine::open(dir, options)` creates `dir` if needed, acquires
  exclusive advisory `dir/LOCK`, and recovers the generation named by `CURRENT`
  (or starts empty if no `CURRENT` exists). It never falls back to an older
  generation. Recovery verifies lengths, checksums, frames, dictionaries,
  records, Bloom filter membership, sequence bounds and cross-run consistency
  before starting workers. Invalid data gives `ErrorKind::Corruption`. The
  message can identify a candidate generation with a readable manifest.
  This checks only the manifest. If `CURRENT` is unreadable, the candidate
  might never have been committed. Keep a separate backup.
  File access and thread startup failures give `ErrorKind::Io`.
  Table records return as frozen cohorts for background flushing.
  The manifest must include a catalog. A missing catalog or unsupported
  manifest version gives `ErrorKind::Corruption` with the reason. Waiting keys
  and values occupy separate files under `runs/`.

```text
dir/
  CURRENT                      names the committed generation
  LOCK                         advisory exclusive lock while open
  runs/<32 hex digits>         packed files, waiting keys and value pages
  tables/<32 hex digits>       unflushed memtable records + CRC-32
  dicts/<16 hex digits>        immutable trained dictionary + CRC-32
  ckpt-<20 digits>/MANIFEST    keyspaces, dictionaries, file catalog, metadata
```

The accepted [format versions](../ARCHITECTURE.md#checkpoints) are explicit;
an incompatible manifest fails with
`"unsupported manifest version N"`. See
[Moving to a new format](releases.md#moving-to-a-new-format).
Durability requires a local POSIX filesystem with working file/directory
`fsync` and atomic rename; network filesystems and external writers are
unsupported, and CRC-32 detects accidental corruption rather than tampering.

### Errors

Match on `Error::kind()`. `Display` gives details, `Error::path()` returns the
failing path (if any), `Error::unapplied_indices()` lists the batch positions
a failed `write_each` did not apply, `source()` returns the underlying
`io::Error`, and `From<Error> for io::Error` maps kinds for `?` ergonomics.

| Kind | Cause | Typical response |
| --- | --- | --- |
| `Config` | option out of range, or checkpoint on an in-memory engine | fix options or open with a directory |
| `InvalidInput` | key, value, record, metadata or keyspace name over limit; invalid keyspace options; keyspace limit exceeded | reject or fix the input |
| `MemoryLimit` | a write or recovery needs more [room](#memory-and-admission) | release pins, shrink the request or raise `memory_limit` |
| `KeyspaceDropped` | keyspace was dropped | discard stale handles and batches, check `existing_keyspace` before recreating |
| `UnknownKeyspace` | handle or batch from another engine | programming error |
| `Locked` | another engine or process holds `dir/LOCK` | wait or use another directory |
| `Io` | filesystem or thread startup failure, or checkpoint after a scheduling panic | inspect the cause and [commit outcome](#durability-checkpoints-and-recovery) before retrying |
| `Corruption` | unsupported format or failed integrity check | check the reason, then migrate or restore a backup |
| `Stopped` | engine was closed | stop using the handle |
| `Background` | a worker failed or the writer applying a group panicked | report a bug |

The first `Engine::close` reports a worker panic as `Background` or an
outstanding compaction failure as `Corruption`. The inputs of a failed
build stay readable.
The next writer can resume the pool. A repeated panic can reach that
writer as `Background`. A damaged input gives `Corruption`. A refused
atomic write uses no sequence number.

A panic in the middle of a scheduling step stops background work for good.
Waiting and later writes fail with `Background`, and checkpoints fail with
`Io`, leaving the previous one in place. Reads continue. A panic while
holding another state lock can poison it. Later calls needing the lock
may panic. Discard the affected engine and recover from a checkpoint.

### Limits

| Limit | Value |
| --- | --- |
| key length (`MAX_KEY_LEN`) | 64 KiB |
| value length (`MAX_VALUE_LEN`) | 64 MiB |
| single record charge | `key + value + 80 B + 1..=5 B` prefix, `<= memtable_size` |
| checkpoint metadata (`MAX_METADATA_LEN`) | 16 MiB |
| keyspace name (`MAX_KEYSPACE_NAME_LEN`) | 1–64 bytes of `[A-Za-z0-9_.-]` |
| live keyspaces | 4096 |
| keyspaces created over engine lifetime | 2³² − 1 (IDs never reused) |

For option bounds see [docs/options.md](options.md); for design limits see
[docs/releases.md](releases.md#limitations).
