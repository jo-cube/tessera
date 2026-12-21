# Guide

Start with the [recipes](#recipes) for your workload, then use the
[behaviour reference](#behaviour-reference) for exact rules on consistency,
memory, threading, checkpoints, errors and limits. Every option's default,
range and trade-off lives in [docs/options.md](options.md); API method
contracts live in rustdoc (`cargo doc --open`).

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
   exactly, even while other writer threads continue. (Use `checkpoint_with`
   for offsets only when a single writer or an application barrier guarantees
   no write happens between choosing the metadata and calling
   `checkpoint_with`.)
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

- **Sorted bulk ingestion:** a `WriteBatch` whose keys strictly ascend (by
  keyspace prefix, then key) and whose charge is at least `memtable_size / 2`
  (or any batch charged over `memtable_size`) is built into runs outside
  partition locks, skipping the memtable and first flush while remaining atomic;
  before publishing it waits on earlier frozen cohorts, any overlapping active
  cohort and room in level 0. A wave catalog drains outstanding stripe
  extensions, including disjoint ones, and can hold off new rotations
  during that drain. If writers rewrite its keys meanwhile, later
  writes of those keys wait until it publishes, while other writes proceed (see
  [ARCHITECTURE.md](../ARCHITECTURE.md#data-flow)).
- **After ingestion** you can read or checkpoint as soon as the write
  returns. If runs arrive before the keyspace has a trained dictionary,
  background compaction rewrites them using the dictionary once available.
  This rewrite accounts for most of the space saving. Until it finishes,
  allow extra memory and expect reads to do more work. Loaders need no
  `wait_for_compaction` call. On the leveled path this diagnostics method
  can return while training is still in progress. See also
  [checking a wave catalog](#checking-a-wave-catalog).
- **Option levers:** see [docs/options.md](options.md) and
  [docs/performance.md](performance.md#tuning-trade-offs) for `block_size`,
  `memtable_size`, `level_ratio`, `background_threads` and `compression`
  trade-offs.
- **Many writers of independent updates:** first group updates into larger
  batches if you can. Batches of hundreds of operations are
  faster than small ones, and with `Engine::write` stay atomic. If batches
  must stay small and their records are independent, `Engine::write_each` lets them
  proceed in parallel on different partitions, where `write` makes
  overlapping batches spanning partitions take turns; see
  [its guarantees](#operations-and-consistency).
  - **When it pays:** three or more threads writing at full speed. Point
    reads beside them also wait much less than beside small `write` batches.
  - **When it does not:** two writers can be somewhat slower than with
    `write`, for example on separate, interleaved keys: they no longer move
    in step, so each memtable covers more scattered keys and flushing costs
    more. A lone writer, or a batch of 32 operations or more, may take
    `write`'s path and then performs the same. Measure with your own workload.
  - **What must stay on `write`:** anything that must apply whole, such as
    rows with their indexes or state with its source offsets. A checkpoint
    taken during a `write_each` call may hold only part of it, so write a
    durable source offset with `write`, after the call returns.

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
- **Level-0 peak:** heavy updates consume compaction credits before the
  [level-0 backstop](#waits). Budget peak RAM for the backstop plus at most 2
  pending frozen cohorts finishing their flush.

## Behaviour reference

### Operations and consistency

Keys and values are arbitrary byte strings; empty keys and values are valid.
Keys compare bytewise. The same key in two keyspaces is two distinct records.

- **Writes:** `Keyspace::put` and `Keyspace::delete` mutate one key.
  `Engine::write` applies a `WriteBatch` atomically across any number of
  keyspaces of the same engine; later operations on a key win, and a failed
  batch applies nothing. A batch referencing a dropped keyspace fails whole
  with `ErrorKind::KeyspaceDropped`. `Engine::write_each` applies a batch in
  parts, each the operations that share a partition.
  Each part is atomic and admitted like a write of its own; operations on one
  key apply in batch order; other writes may apply between parts; reads,
  snapshots and checkpoints taken during the call may hold any parts applied
  so far, a later operation without an earlier one. After success every
  operation is applied. The call first checks every key, value, record and
  keyspace and applies nothing if a check fails; after that it stops at the
  first part that fails, for example because a keyspace was dropped
  meanwhile, and `Error::unapplied_indices` lists the positions it did not
  apply.
- **Latest-state reads:** `Keyspace::get` copies the latest value. `Engine::reader`
  returns a `Reader` whose `get` and `multi_get` each see the state of their
  moment (`multi_get` is consistent across its keys; separate calls may see
  different states). A scan pins the state at start until the reader's next
  call or drop; a scan that fails to start pins nothing.
- **Snapshots:** `Engine::snapshot` captures every keyspace atomically without
  holding a lock. All calls through `Snapshot::reader` see that moment and
  borrow values in place.
- **Scans:** `Reader::prefix` matches raw key bytes; `Reader::range` accepts
  any `RangeBounds` over byte slices or `Vec<u8>`. Scans yield live keys once
  in ascending order and omit tombstones.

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
  when they query both `<item>/` and `<item>/<location>/`. A scan prefix uses a
  level only if it includes that level's trailing delimiter: `b"42/7/"` uses
  level 2, while `b"42/7"` uses level 1 under `SegmentsUpTo` and nothing under
  `Segments`.
- **Batches:** a `WriteBatch` whose keys share a partition key locks one
  partition through its write queue; one spanning partitions locks each in
  ascending order.
- `Engine::existing_keyspace(name)` opens a keyspace only if it exists
  (`Ok(None)` otherwise). `Engine::keyspaces()` lists live names in bytewise
  order.
- Names are 1–64 bytes of ASCII `[A-Za-z0-9_.-]`.
- `Engine::drop_keyspace(name)` removes a keyspace and retires its runs at once
  (snapshots taken before keep reading it); its handles and batches fail with
  `KeyspaceDropped`. Recreating the name starts an empty keyspace with a new
  internal ID. Creations and drops become durable at the next checkpoint that
  starts after they return (a checkpoint already past its cut keeps the
  catalog at that cut).
- **Overhead:** each keyspace owns its own levels and runs, so a flush touching
  *k* keyspaces publishes at least *k* runs (each with index and filter).
  Useful trained dictionaries are shared across each keyspace's runs; see
  [dictionary lifetime](../ARCHITECTURE.md#runs). Prefer key prefixes over thousands of tiny keyspaces.

### Memory and admission

`Options::memory_limit` sets the writer admission budget across all
keyspaces. Charged memory can exceed it as described below.
`Stats::memory_used` sums:

- active and frozen memtables (arena bytes including overwritten payloads, plus
  80 bytes per key, 36 bytes per overwrite and 1–5 keyspace-prefix bytes per
  write), plus unused active credit bounded as described in
  [Memory accounting](../ARCHITECTURE.md#memory-accounting);
- published runs with their filters, indexes and metadata, plus live keyspace
  dictionaries (`Stats::stored_bytes` covers compressed runs and live keyspace
  dictionary bytes; prepared dictionary tables and retired dictionaries are
  charged separately below);
- immutable directory pages, counted once across shared versions until final drop;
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

**Wave admission**

With `TESSERA_KEYS_FIRST=1`, both `Engine::in_memory` and `Engine::open` use
[wave admission](../ARCHITECTURE.md#wave-admission). Leave space above
the settled runs for the active table, in-flight rewrites, dictionaries
and any versions still visible to snapshots. More room lets workers run
in parallel. Small limits can mean more rotations and slower reads during
a load. A single large request also needs space for its own flush.

At the ceiling the engine sheds caches, finishes work that fits, seals
waiting files and tries to reclaim older versions. If that fails, a write
returns `ErrorKind::MemoryLimit` without changing any key. Reads continue
and deletes in populated keyspaces can use a small shared reserve.
Releasing snapshots or dropping a keyspace can make room for another write.
As with other builds, estimates can be low for very large records or very
small limits.

Open a checkpoint with the same engine setting that wrote it. A layout
mismatch returns `ErrorKind::Config`. Recovery checks the space for
files, decoded blocks and unflushed tables as it loads them. If a
checkpoint or its temporary buffers cannot fit, open can return
`ErrorKind::MemoryLimit`. The checkpoint stays intact. A bulk write
can also be refused while building its runs, before any keys change.

**Default admission shares and states**

When `memory_limit` (`L`) is set, it is split into four shares:

- **Background share (`B`):** `min(64 MiB × background_threads, L / 8)` for
  the workspace of parallel builds.
- **Delete reserve (`D`):** `min(memtable_size / 8, L / 16)`, shared engine-wide
  and used only above the writer ceiling.
- **Free chunk reserve (`R`):** `min(32 MiB, L / 32)` in whole 1 MiB chunks:
  free pool chunks kept for reuse. They are not charged, so they never hold
  writers back; writers stop up to `R` below `L − B − D` instead (8 MiB at a
  256 MiB limit, 32 MiB from 1 GiB). Without a limit the pool keeps up to
  32 MiB.
- **Writer ceiling (`W`):** `L − B − D − R`.

Admission evaluates three states from ledger totals at grant time:

- **Open (`used < W`):** writers proceed without waiting on memory.
- **Full (`used >= W`):** a put or mixed batch evicts cache entries above its
  ceiling, then waits once, on the ledger, until usage falls below the ceiling
  or relief answers. Relief runs on the compaction worker before its next
  step (or in the writer when no worker runs), and one relief answers every
  writer waiting when it starts. It frees memory one step at a time until
  `used < W`: a compaction that lowers level 0 at its stop, waiting for a
  pending flush or for in-flight flush, compaction, dictionary training or
  ingestion builds, rotating active memtables, or a reclaiming compaction. A
  delete (or a batch whose entries are all deletes) targeting keyspaces that
  hold data may spend the delete reserve while `used < W + D`; a delete in an
  empty keyspace at the ceiling is not eligible for the reserve.
- **Refused:** relief finds no frozen cohort, no in-flight build, no active
  memtable worth rotating and nothing reclaimable in any keyspace; each
  writer it answers that is still over its ceiling fails with
  `ErrorKind::MemoryLimit` without consuming a sequence number. Active
  memtables whose entries hold less than `min(W / 32, memtable_size / 8)`
  are not worth rotating: a rotation also returns their credit and unused
  chunk capacity, but the next writes take that straight back, so it nets no
  more than the entries. Puts therefore stop once runs and other charges
  come within that margin of `W`. For a waiting delete eligible for the
  delete reserve, relief rotates any non-empty active memtable.

Caches admit a new entry only while the total charge stays at or below `W`
with the entry and any growth of the cache's own charge added; otherwise the
read returns its result without caching it. Cached entries therefore never take memory
writers need and are not among the overshoots below.

Flushes and compactions share `B`. Dictionary training sizes its sample
to fit the compaction share where possible, but keeps a minimum sample.
Its workspace counts toward `L` without consuming `B`. See
[build admission](../ARCHITECTURE.md#data-flow) for priority and concurrency.

Charged memory can exceed `L` by:

- one 64 KiB credit step per active partition (or one larger record, up to
  `memtable_size`), plus one 1 MiB chunk per partition and per running build
  when the free chunk reserve is empty;
- build output, which is charged as it is written and stays beside the build's
  inputs until publication retires them. `B` covers workspace, not output, so
  a build can add up to its inputs' stored size: a flush up to its cohort, a
  bottom-level piece about one run, another compaction its source runs
  (at most `L / 8`) and what they overlap;
- a record longer than the raw cap, whose block a builder charges as it
  reaches it, without waiting, until the block is written;
- workspace for a flush, compaction or training attempt admitted when
  no flush or compaction workspace is charged. This can happen even with
  ingestion or training in flight. A wide merge needs about 1 MiB plus the
  largest block per input run, and even the minimum training sample can
  require more workspace than the limit allows;
- bulk ingestion, whose build workspace and output are charged after initial
  admission without waiting on `B`;
- checkpoint recovery with the default engine, which loads persisted runs,
  dictionaries and unflushed memtables regardless of `L`;
- newly adopted trained dictionaries (their content and prepared tables),
  immutable directory pages and idle reader buffers.

### Waits

Reads, snapshots, checkpoints and background maintenance never wait on the
writer budget. Regardless of `memory_limit`, writers wait while 2 frozen
cohorts await flush.

Wave writers wait for room when the pool falls behind. The following
level-0 pacing rules apply only to the leveled engine.

Writer grants cost a quarter of their logical input at 13–15 level-0 flushes
and twice their input from 16, using a shared bucket capped at one memtable
budget and a hard stop at 20 flushes.

Input is paid in grants of up to 64 KiB per partition; an operation, batch
or write group can finish before its successor pays its input. Direct
ingestion pays before building. The
grant is also bounded to half the bucket so its double cost fits.
Each published compaction piece returns the logical level-0 input it
consumed, including versions it discarded. Logical input counts key and
value bytes plus 16 bytes per record. A notification alone grants no work;
falling back to 12 flushes clears pending pacing input. Pacing uses no clock.

A write that waits at the level-0 stop, for credit or for memory is admitted
again for all three before it lands, so no wait lets it past the writer
ceiling.

If compaction stalls, the finite credits run out and writers wait for drain.
At the hard backstop (`LEVEL0_STOP`), at most 2 already frozen cohorts may
still publish. If the worker fails or stops, waiting writers try synchronous
compaction and report its error if that fails.

`Stats::keyspaces` reports each keyspace's `stored_bytes` (summing to
`Stats::stored_bytes`) and `logical_bytes` (summing to
`Stats::logical_bytes`: uncompressed key and value bytes of the records held
in its runs, including retained versions and tombstones, excluding
memtables); memtable bytes are shared and not split per keyspace.
A write group admitted together can land up to one group (at most 1 MiB of
payload) past the writer ceiling `W`. Checked-out reader buffers, copies of
batches being queued or combined (up to 1 MiB of payload per writer), one
small batch buffer kept per writing thread, allocator overhead and native
Zstandard contexts sit outside the budget.
See [reader buffers](../ARCHITECTURE.md#reads-and-caches) for retained
capacity and ownership. Readers only charge retained capacity; they never wait
on the budget. On Linux with glibc,
freed buffers may remain resident; see
[Linux resident memory](performance.md#linux-resident-memory).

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
| Hot keys scattered over the key space | Record cache, not the block cache |
| Point lookups through snapshots | Block cache (the record cache skips snapshots) |

With both on, the record cache answers first; a read that misses it then
looks in the block cache, so a miss pays both lookups. Each reader thread
keeps its last two decoded blocks.
The shared block cache helps when other threads request those blocks too.

#### Record cache

`Options::record_cache_size` (default `0`, off) caches point-read results
(`Reader::get`, `Reader::multi_get`, `Keyspace::get`) that missed the memtables
and read the runs—both found values and absent keys. A key enters on its second
miss.

- **Invalidation.** An entry is valid only for the generation from which it
  was read. Publishing new values or deletions in a keyspace invalidates its
  older entries. A run-directory compaction changes the generation when it
  replaces runs. [Catalog compactions](../ARCHITECTURE.md#catalog) preserve
  it. Snapshots skip the record cache.
- **When to use it:** enable when readers repeatedly query keys that writers
  rarely update (for example, a materialized view). Recently written keys are
  already answered by memtables, so read-modify-write traffic seldom benefits.
  Start at 4–16 MiB and measure: a keyspace publishing many times per second
  refills the cache constantly, and closed-loop readers can increase partition
  lock contention. At a fixed read demand, hits reduce reader CPU.
- **Accounting:** each entry charges power-of-two allocator-rounded sizes for
  the key (with `Arc` header + 4 words) and value (if present, + 4 words), plus
  128 bytes for map/queue slots. Each shard's filter of first misses (one 8-byte word
  per slot) grows on demand and is charged too.

#### Block cache

`Options::block_cache_size` (default `0`, off) shares decompressed blocks
between every reader thread of an engine, for `Reader::get`, `Keyspace::get`
and snapshot gets. Multi-gets bypass it. On wave catalogs it covers
packed blocks. Waiting value pages bypass this cache.

- **Lookup:** a get whose block is not one of its thread's last two decoded
  blocks looks it up here before decompressing. A hit borrows the cached block
  without copying it; decompression never runs under a cache lock. A block
  enters on its second request, so one-off reads and cold sweeps do not
  displace hot blocks, and CLOCK eviction keeps blocks that were hit since the
  hand last passed.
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

With `TESSERA_KEYS_FIRST=1` and the `diagnostics` feature, stop writes and
use `EngineDiagnostics::flush` followed by `wait_for_compaction`. The first
publishes active tables. The second seals open waves and waits for runnable
work, including dictionary training. Check both results before sampling.

- **Drained** means `background_status()` reports a running pool with
  `busy == false`, and `engine_stats()` shows zero `frozen_tables` and
  `level0_runs`. A job parked for memory still counts as busy.
- **Fully tidied** also requires `levels <= 1` and
  `diagnostics::cascades(&engine) == 0`. This last count includes a single
  stripe due for a dictionary rewrite. A quiet store can still owe this
  work after draining. `diagnostics::compact_step` can request it early.

The counters example prints both observations in `wave_state`. Its
`--settle` control requests eager compaction. Its `--worst` probe samples
a bounded update burst because this pool has no level-0 stop. The leveled
copy, sequence-erasure and bottom-job observers do not measure wave work.

### Threads and handles

- `Engine`, `Keyspace` and `Snapshot` are cheap `Clone + Send + Sync` handles.
  `WriteBatch`, `Stats` and `Error` are `Send + Sync`.
- `Reader` is `Send`, not `Sync`: keep one per thread. Returned values borrow
  the reader until its next call; `MultiGet` holds that borrow until dropped
  (returning its result buffer to the reader), and `Scan` holds it for its
  lifetime (use a second reader on the same snapshot to look up keys while
  scanning).
- No public call holds an internal lock after returning.
- A leveled engine runs a flush worker and a compaction worker, which build
  slices and pieces on a pool of `background_threads` builder threads. With
  `TESSERA_KEYS_FIRST=1` the pool handles all jobs directly.
  `Engine::close` or dropping the last `Engine` and `Keyspace` handle
  joins the workers and releases `LOCK` without writing to
  disk. Closing wakes waiting writers with `Stopped` without waiting for
  background progress; a refused write takes no sequence number and leaves no
  partial batch, except that a `write_each` call keeps the parts it applied
  before the refusal. Writes already applying finish. After `close`, writes,
  latest-state reads (including every step of a scan), keyspace changes and
  checkpoints fail with `Stopped`.
  `Snapshot` handles keep working, and `Engine::snapshot`, `stats`,
  `keyspaces` and `metadata` keep answering with the state at close.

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
  before starting workers. Invalid data gives `ErrorKind::Corruption`.
  File access and thread startup failures give `ErrorKind::Io`.
  Table records return to memtables that flush in the background after opening.
  Reopen a checkpoint with the layout that wrote it. A layout mismatch
  returns `ErrorKind::Config`. Wave checkpoints keep waiting keys and
  values in separate files under `runs/` and record the catalog in the
  manifest.

```text
dir/
  CURRENT                      names the committed generation
  LOCK                         advisory exclusive lock while open
  runs/<32 hex digits>         immutable run image + filters + CRC-32
  tables/<32 hex digits>       unflushed memtable records + CRC-32
  dicts/<16 hex digits>        immutable trained dictionary + CRC-32
  ckpt-<20 digits>/MANIFEST    keyspaces, dictionaries, runs by level, metadata
```

The accepted [format versions](../ARCHITECTURE.md#checkpoints) are explicit;
an incompatible manifest fails with
`"unsupported manifest version N"`. See
[Versioning and compatibility](releases.md#versioning-and-compatibility).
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
| `MemoryLimit` | admission found nothing reclaimable | drop snapshots, delete keys or raise `memory_limit` |
| `KeyspaceDropped` | keyspace was dropped | open the name again for a fresh empty keyspace |
| `UnknownKeyspace` | handle or batch from another engine | programming error |
| `Locked` | another engine or process holds `dir/LOCK` | wait or use another directory |
| `Io` | filesystem call or thread spawn failed | check `checkpoint_committed()`; retry |
| `Corruption` | stored data failed integrity checks or conflicting copies exist | restore from backup |
| `Stopped` | engine was closed | stop using the handle |
| `Background` | a background worker panicked (reported by `close`), or a write-queue applier panicked (reported to the other writers in its group) | report a bug |

A panic while holding an internal state lock poisons that lock (later calls
panic). A panic during a background build is reported by `Engine::close`
as `ErrorKind::Background`. With `TESSERA_KEYS_FIRST=1` a failed piece stays
queued and readable from its inputs. The next writer restarts the pool.
It reports `MemoryLimit` for an output refusal, `Corruption` for a damaged
input and `Background` for a repeated panic. A full frozen queue waits for
room. The leveled engine falls back to synchronous work where needed.
If a writer waiting at the level-0 stop or at `memory_limit` then compacts
itself and that fails, the write returns the compaction's error: `Corruption` for damaged or
conflicting inputs, `MemoryLimit` for a range over the compaction's output
allowance. The refused write, or the refused part of a `write_each` call,
used no sequence number.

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
