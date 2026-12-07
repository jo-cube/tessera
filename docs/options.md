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

## Field details

### `memory_limit`

The most memory Tessera charges, in bytes, across all keyspaces; not a cap on
process RSS. Minimum is 2 MiB so the active memtable can fill at least one
1 MiB pool chunk.

- Covers memtables, live and retained runs, directory pages, dictionaries,
  record- and block-cache entries, pool reserve and slack, build output and
  workspace, and [idle reader buffers](../ARCHITECTURE.md#reads-and-caches).
  See [Memory and admission](guide.md#memory-and-admission) for accounting details.
- Is split into shares for background build workspace, a delete reserve and
  writers. Below the writer ceiling, writers proceed without waiting on
  memory; at or above it, they shed cache, trim the reserve, flush and request
  reclaim, failing with `ErrorKind::MemoryLimit` only when nothing can be
  reclaimed. See [Memory and admission](guide.md#memory-and-admission) for the
  shares, states, training headroom and how far charged memory can exceed
  `memory_limit`.
- Also caps `record_cache_size` and `block_cache_size` each at
  `memory_limit / 16`, caps automatic memtable
  partitions at `(memory_limit / 4 MiB).max(1)`, caps the build workspace
  bound at `memory_limit / 8`, and controls checkpoint recovery concurrency
  (see [`background_threads`](#background_threads)).

### `memtable_size`

Combined memtable charge across all partitions before the active cohort rotates
for flushing (up to three cohorts in memory: one active, two frozen). It also
caps a single record's charge (`key + value + 80 B + 1..=5 B` keyspace prefix),
sets the sorted bulk-ingest threshold (`memtable_size / 2`), and scales each
level-0 flush size.

- **Raising it** writes fewer bytes per logical byte, at the cost of higher
  peak memory (more buffered cohorts and larger level-0 flushes), slower bulk
  loads and more stored space while undrained.
- **Lowering it** holds less unflushed data and caps peaks sooner, at the cost
  of more frequent flushes and compaction work.

### `level_ratio`

Target size multiplier between adjacent levels below level 0.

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

- **Raising it** flushes, drains compaction and recovers checkpoints sooner,
  using more CPU and transient build memory at once. Each builder raises the
  engine-wide build workspace bound by 64 MiB (capped under `memory_limit`)
  and can hold the unpublished output of one piece, about one target bottom
  run. Compaction pieces build at once only while all charged build workspace
  stays within the bound; flushes size their builders by it. See
  [pressure and pieces](../ARCHITECTURE.md#data-flow) for the bound and
  minimum single-builder requirement. All count against `memory_limit`.
- **Lowering it** leaves more CPU for application threads.

### `compression`

How newly encoded run blocks are stored. Every block records its own encoding,
so changing this option on reopen works without migrating existing runs;
compaction re-encodes only rewritten blocks (copied-forward blocks keep their
existing encoding).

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
update the length estimate as they are compressed. Ignored when
`compression` is `Compression::Uncompressed`.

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

Capacity in bytes of a cache of decompressed blocks shared by every reader
thread (default `0`, off). A point get that misses its thread's last two
decoded blocks looks here before decompressing; a block enters on its second
request. Entries are raw blocks, up to 64 × `block_size` each. Capped at
`memory_limit / 16` when `memory_limit` is set, separately from
`record_cache_size`, charged to `Stats::memory_used`, and admits blocks only
below the [writer ceiling](guide.md#memory-and-admission). Pays when many
threads read keys stored near each other; for scattered hot keys the record
cache is denser. See [Caches](guide.md#caches).

## Keyspace partitioning (`PartitionKey`)

Memtable partitioning is configured per keyspace at open time with
`Engine::keyspace_with(name, key)`, not in `Options`. The engine chooses its
partition count automatically at open (`available_parallelism().clamp(1, 32)`,
capped by `(memory_limit / 4 MiB).max(1)`).

- `PartitionKey::Prefix(n)`: hash the first `n` key bytes.
- `PartitionKey::Until(delim)`: hash bytes before the first `delim` byte.
- `PartitionKey::WholeKey`: hash the whole key (all scans merge every
  partition).
- `PartitionKey::Custom(fn(&[u8]) -> Option<usize>)`: hash the key's first `n`
  bytes when the function returns `Some(n)`. The function must be a pure
  function of the key. Rules match by function identity (`fn_addr_eq`); pass
  the same non-generic function each time in a session, or `keyspace_with`
  refuses it with `ErrorKind::InvalidInput`.

See [Keyspaces and partitioning](guide.md#keyspaces-and-partitioning) for
session rules, batch locking and scan routing.
