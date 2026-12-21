# Options reference

Start from `Options::default()` and set only the fields you want to change.
Options are fixed when `Engine::open` or `Engine::in_memory` runs and validated
before any worker starts or file is touched; out-of-range values fail with
`ErrorKind::Config`.

| Option | Default | Valid range | Primary trade-off |
| --- | --- | --- | --- |
| `memory_limit` | `None` (unlimited) | `>= 2 MiB` | Earlier writer backpressure vs higher peak admitted memory |
| `memtable_size` | `64 MiB` | `85 B..=usize::MAX / 2` | Fewer bytes written per logical byte vs peak memory and slower loads |
| `level_ratio` | `10` | `>= 2` | Fewer levels, less memory and faster reads vs more write amplification |
| `background_threads` | half of CPUs, at least 1 | `>= 1` | Faster flushes, compaction and recovery vs CPU and transient memory |
| `compression` | `Compression::Zstd` | `Zstd`, `ZstdFastDecode`, `Uncompressed` | Stored memory vs read/write CPU |
| `block_size` | `1 KiB` (stored) | `1 B..=4 KiB` | Faster bulk loads and smaller runs vs point-read and update work |
| `record_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Lower point-read CPU on cold-write hot keys vs memory and copy cost |
| `block_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Fewer decompressions when threads read neighbouring keys vs memory for whole raw blocks |
| `partition_key` | `PartitionKey::WholeKey` | `WholeKey`, `Prefix(n)`, `Segments { delim, count }`, `Custom(fn)` | Writes spread evenly vs scans and batches of one key group locking one partition |

## Field details

With `TESSERA_KEYS_FIRST=1` the engine uses [wave catalogs](../ARCHITECTURE.md#catalog).
The following sections call out where a setting differs on that path.

### `memory_limit`

Writer admission budget in bytes across all keyspaces. Charged memory can
exceed it, and process RSS includes other allocations. The 2 MiB minimum lets
the active memtable fill at least one 1 MiB pool chunk.

- Governs writer admission across memtables, runs, dictionaries, caches,
  builds, directory pages and reader buffers. Below the writer ceiling, writers
  proceed without waiting; at or above it, admission sheds caches, flushes and
  reclaims, failing with `ErrorKind::MemoryLimit` only when nothing can be
  reclaimed. See [Memory and admission](guide.md#memory-and-admission) for the
  charged accounts, shares, states, dictionary training and how far charged
  memory can exceed `memory_limit`.
- Also caps `record_cache_size` and `block_cache_size` each at
  `memory_limit / 16`, caps the [partition count](#partition-count) at one
  per 8 MiB, caps the default build workspace
  bound at `memory_limit / 8` (see also [wave admission](../ARCHITECTURE.md#wave-admission)), and controls checkpoint recovery concurrency
  (see [`background_threads`](#background_threads)).

### `memtable_size`

Combined memtable charge across all partitions before the active cohort rotates
for flushing (up to three cohorts in memory: one active, two frozen). It also
caps a [single record's charge](guide.md#limits),
sets the sorted bulk-ingest threshold (`memtable_size / 2`), scales each
level-0 flush size and caps the [partition count](#partition-count) at one per
2 MiB.

On the wave path this size also sets the planner's table unit. Under a
memory limit the rotation budget is capped at `memory_limit / 24`. The
single-record bound and bulk threshold still use the configured size.
The bulk threshold is internal.

- **Raising it** writes fewer bytes per logical byte, at the cost of higher
  peak memory (more buffered cohorts and larger level-0 flushes), slower bulk
  loads and more stored space while undrained.
- **Lowering it** holds less unflushed data and caps peaks sooner, at the cost
  of more frequent flushes and compaction work.

### `level_ratio`

Target size multiplier between adjacent levels below level 0.
With `TESSERA_KEYS_FIRST=1`, this option is still validated but has no
effect. The catalog groups files into stripes without a level ratio.

- **Raising it** reduces the number of levels, lowering memory and runs probed
  per read, at the cost of rewriting more data during compaction.
- **Lowering it** reduces write amplification, at the cost of more levels to
  search on reads.

### `background_threads`

Number of pool threads, started with the engine, that build flush slices,
compaction pieces and dictionary training attempts, flush slices first. At most this many flush
slices build at once; see [cohort rotation and flush](../ARCHITECTURE.md#data-flow)
for how slices are sized. During `Engine::open`, checkpoint validation uses the
greater of this value and `min(4, available CPUs)`; with `memory_limit` set, it
uses one thread.

On the wave path the [pool](guide.md#threads-and-handles) also handles
the scheduling and publication of these jobs. Memory reservations can
reduce the number of pieces it builds concurrently.

- **Raising it** allows more concurrent builds at the cost of CPU and
  transient memory. Each builder can hold the unpublished output of one
  piece, about one target bottom run. See [build admission](../ARCHITECTURE.md#data-flow)
  for workspace bounds and how `memory_limit` affects parallelism.
- **Lowering it** leaves more CPU for application threads.

### `compression`

How newly encoded run blocks are stored. Every block records its own encoding,
so changing this option on reopen works without migrating existing runs;
compaction re-encodes only rewritten blocks (copied-forward blocks keep their
existing encoding).

On the wave path these block settings apply to packed stripes. Waiting
keys use their own prefix encoding. Waiting value pages use the selected
codec and literal policy, with Zstandard level 1 for either compressed
mode. The pool can train from waiting or packed data and refresh stale
stripes when the distribution changes.

- `Compression::Zstd` (default): Zstandard level 3 with shared per-keyspace
  trained dictionaries when useful, and adaptive blocks targeting `block_size`.
  See [dictionary training and lifetime](../ARCHITECTURE.md#runs).
- `Compression::ZstdFastDecode`: Zstandard level 3 with uncompressed literals.
  Trades more stored literal bytes for less decode work. On weakly compressible data, blocks end up larger than
  `Uncompressed`—use `Uncompressed` there instead.
- `Compression::Uncompressed`: fixed 16 KiB raw blocks, read in place
  (`block_size` is ignored). Minimal CPU, memory close to raw data size.

### `block_size`

Target **stored** (compressed) bytes per block, not raw bytes. Raw block length
adapts from blocks compressed by the real encoder with the captured keyspace dictionary,
up to a raw cap of 64 × `block_size`: 64 KiB at the default, 32 KiB at 512 B,
256 KiB at the 4 KiB maximum. The cap binds only on data compressing better
than 64×, where it bounds each decoded block to the cap plus one record
(see [Point lookups and multi-get](../ARCHITECTURE.md#reads-and-caches));
the maximum keeps that cap at 256 KiB. A single oversized record occupies
its own block.
The buffered prefix is re-cut using its first encoded block; later blocks
update the length estimate as they are compressed. Uncompressed block
encoding ignores the target. Waiting value pages use a separate 32 KiB
raw target, with larger values stored singly. The wave pool also uses
the configured block size to estimate scratch space under a memory limit.

- **Raising it** (for example, 2–4 KiB) gives faster bulk loads and smaller
  stored size, at the cost of point reads and read-modify-write workloads
  (each lookup decodes more raw bytes).
- **Lowering it** decodes less per point read, at the cost of larger indexes
  and worse compression.

### `record_cache_size`

Capacity in bytes of the point-read record cache (default `0`, off). Capped at
`memory_limit / 16` when `memory_limit` is set, and charged to
`Stats::memory_used`; entries are admitted only below the
[writer ceiling](guide.md#memory-and-admission). See [Caches](guide.md#caches) for when to
enable it, how entries invalidate and how charges are estimated.

### `block_cache_size`

Capacity in bytes of the shared decompressed-block cache (default `0`, off).
Capped at `memory_limit / 16` when `memory_limit` is set, separately from
`record_cache_size`, charged to `Stats::memory_used`, and admits blocks only
below the [writer ceiling](guide.md#memory-and-admission). See
[Caches](guide.md#caches) for admission rules, memory overhead and when to
enable it.

### `partition_key`

Which bytes of a key pick its memtable partition, in every keyspace. The
engine hashes those bytes, never the keyspace, so keys sharing them land in one
partition across keyspaces. Only memtables use the rule; run prefix filters
are set per keyspace (see [Keyspace options](#keyspace-options)).

- `PartitionKey::WholeKey` (default): hash the whole key. Point writes and
  reads spread evenly; every prefix and range scan reads all partitions.
- `PartitionKey::Prefix(n)`: hash the first `n` bytes.
- `PartitionKey::Segments { delim, count }`: hash the bytes before the
  `count`-th occurrence of `delim` (`count >= 1`; `count == 0` fails with
  `ErrorKind::Config`).
- `PartitionKey::Custom(fn(&[u8]) -> Option<usize>)`: hash the first `n` bytes
  when the function returns `Some(n)`. It must be a pure function of the key,
  and if it returns `n` for a scan prefix it must return `n` for every key
  starting with that prefix.

A key the rule does not fit (shorter than `n`, with fewer than `count`
occurrences of `delim`, or `None` or a length past the key from `Custom`) is
hashed whole, so it spreads like any other key. Such a key never starts with a
prefix the rule fits, so routed scans still see every key.

With a rule other than `WholeKey`, a `Reader::prefix` whose prefix contains a
complete partition key reads one partition, and so does a `Reader::range`
whose two bounds share one; a `WriteBatch` whose keys share one locks one
partition. For workload guidance see
[Keyspaces and partitioning](guide.md#keyspaces-and-partitioning).

Reopening a directory with another rule changes only where memtable writes
land: runs hold no partitions, so nothing stored moves and every read sees the
same data.

### Keyspace options

`Engine::keyspace_with(name, KeyspaceOptions)` configures options saved per
keyspace in checkpoints. Plain `Engine::keyspace(name)` creates a new keyspace
with defaults and keeps an existing keyspace's options unchanged.

#### `KeyspaceOptions::prefix_filter`

Which prefix of a key the keyspace indexes in its runs' prefix Bloom filters
(default `PrefixFilter::None`, off). Separate from `Options::partition_key`.

- `PrefixFilter::None` (default): build no prefix filters; zero memory or CPU
  overhead.
- `PrefixFilter::Prefix(n)`: index the first `n` bytes of each key.
- `PrefixFilter::Segments { delim, count }`: index the bytes before the
  `count`-th occurrence of `delim` (`count >= 1`; `count == 0` fails with
  `ErrorKind::InvalidInput`).
- `PrefixFilter::SegmentsUpTo { delim, count }`: index every leading segment
  prefix from 1 through `count` occurrences of `delim` (up to 64 levels;
  `count >= 1`; `count == 0` fails with `ErrorKind::InvalidInput`) together in
  one Bloom filter per run.

Pick `Segments` when a keyspace is scanned at a single depth, so other levels
pay nothing. Pick `SegmentsUpTo` when scans query multiple leading depths on the
same keyspace (for example both `<item>/` and `<item>/<location>/` over
`<item>/<location>/<date>` keys); a constant leading segment (such as
`item/<id>/<location>/…`) shifts each level by one and costs about one distinct
prefix per run without filtering anything.

With a rule enabled, waiting files and upper runs build a prefix Bloom filter
for matching keys. The filter uses 10 bits per distinct prefix, rounded up to
a whole 64-byte block per filter. Bottom runs keep a level when at least 16
records share each distinct prefix on average (at most 0.625 bits per record
per kept level before rounding).
Under `SegmentsUpTo`, each level faces the 16-record bottom-run gate on its own;
a run keeps whichever levels are dense enough, and a scan probes the deepest
kept level contained in its shared prefix (falling back to a coarser kept level
if a bottom run dropped a finer one). A `Reader::prefix` whose prefix contains a
complete filter prefix, or a `Reader::range` whose two bounds share one, skips
any run whose filter rules it out without decoding a block. Keys the rule does
not fit add nothing to the filter.

The rule is persisted in the checkpoint manifest: reopening with plain
`Engine::keyspace` or `Engine::existing_keyspace` keeps it, and background
compaction builds with it before any handle is taken. Passing a different rule
to `Engine::keyspace_with` replaces it for later builds and scans; existing
runs keep their filters (ignored under the new rule) until compaction rewrites
them.

### Partition count

The engine picks the number of memtable partitions at open: one per CPU, at
most 32, at most one per 2 MiB of `memtable_size` and one per 8 MiB of
`memory_limit`, and at least one. `background_threads` plays no part. Each
active partition may hold a partly filled 1 MiB arena chunk, so these caps
keep that slack within half of `memtable_size` and an eighth of
`memory_limit`.
