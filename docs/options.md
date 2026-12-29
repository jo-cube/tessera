# Options reference

Start from `Options::default()` and set only the fields you want to change.
Engine options are fixed when `Engine::open` or `Engine::in_memory` runs and validated
before any worker starts or file is touched. Out-of-range values fail with
`ErrorKind::Config`. On reopen you can change any engine option. Allow
enough memory for [recovery](guide.md#memory-and-admission). The separate
[keyspace options](#keyspace-options) persist in the checkpoint.

| Option | Default | Valid range | Primary trade-off |
| --- | --- | --- | --- |
| `memory_limit` | `None` (unlimited) | `>= 2 MiB` | Earlier writer backpressure vs higher peak admitted memory |
| `memtable_size` | `64 MiB` | `85 B..=usize::MAX / 2` | More updates combined per flush vs more uncompressed memory |
| `background_threads` | half the available CPUs, rounded down, minimum 1 | `>= 1` | Parallel file builds and recovery vs CPU and scratch space |
| `compression` | `Compression::Zstd` | `Zstd`, `ZstdFastDecode`, `Uncompressed` | Stored memory vs read/write CPU |
| `block_size` | `1 KiB` (stored) | `1 B..=4 KiB` | Compression and index size vs point-read decoding |
| `record_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Reuse of exact results vs memory for keys and values |
| `block_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Fewer decompressions when threads read neighbouring keys vs memory for whole raw blocks |
| `partition_key` | `PartitionKey::WholeKey` | `WholeKey`, `Prefix(n)`, `Segments { delim, count }`, `Custom(fn)` | Distributing writes vs grouping related keys |

## Field details

### `memory_limit`

A shared budget for admitting writes across all keyspaces. Set it high
enough for the live files, active writes, worker scratch and any versions
your readers pin. A smaller budget reduces the size of rotations and can
make writers wait more often. The engine can temporarily exceed the budget.
See [memory and admission](guide.md#memory-and-admission) for the writer
ceiling, which deletes can still fit and what to do if a request fails.

For example, a 2 MiB limit accepts the default 64 MiB `memtable_size`.
The engine rotates earlier. A 2 MiB value passes the record size check
but still fails admission with `MemoryLimit`. Each [cache](guide.md#caches)
has an effective capacity setting of at most 128 KiB here. An entry may
still exceed the per-entry budget of its cache shard.

### `memtable_size`

The engine rotates active tables together based on their combined charge.
With a limit, the target is `min(memtable_size, memory_limit / 24)`.
This is a trigger. An individual write can exceed it. Validation still
compares each [record charge](guide.md#limits) with `memtable_size`, even
for a replacement or a bulk load. A value of exactly `MAX_VALUE_LEN`
therefore needs a larger table than the default, even with an empty key.

This setting also influences [partition count](#partition-count) and
[bulk ingestion](guide.md#bulk-loading-and-write-heavy-tuning).

### `background_threads`

One pool flushes frozen tables, merges waiting keys, gathers values, folds
packed stripes and trains dictionaries. Independent jobs can run
concurrently when there is room for their outputs and scratch space. Recovery validates
files on one thread with a memory limit. Otherwise its thread budget is
`max(background_threads, min(available_cpus, 4))`. The worker count has
no configured upper bound. A checkpoint can use up to `background_threads`
threads, including the caller, for independent packed and waiting files.
With a memory limit the caller writes all files. If a pool worker cannot start,
opening fails with `ErrorKind::Io`. Failure to start an extra recovery
thread leaves the work to the remaining threads.

### `compression`

This setting applies to newly encoded packed blocks and waiting value
pages. Waiting keys have their own encoding. Existing files and frames
copied intact during compaction keep their encoding.

- `Zstd` normally uses level 3 for packed blocks and level 1 for waiting
  pages. With a [trained dictionary](../ARCHITECTURE.md#dictionary-training),
  waiting pages can use its level 3 tables if preparing level 1 fails.
- `ZstdFastDecode` requests uncompressed literals in Zstandard frames.
  Compare stored bytes and decode work with your own data.
- `Uncompressed` uses raw blocks and pages and skips training. Old
  compressed files can still need dictionaries and decompression.

### `block_size`

A stored-size target for compressed packed blocks. Measure decoded bytes
per read and space for the index together. The normal raw cap is 64 times
the target. A [word dictionary](../ARCHITECTURE.md#dictionary-training)
uses three quarters of the stored target, rounded up, before applying
the raw cap.
For values that share text the cap counts the decoded block
before a reader reconstructs individual values.
With a dictionary, [the builder](../ARCHITECTURE.md#runs) may cut blocks
earlier to reduce the bytes decoded for a single value.
[Workers building prefix-filtered files](../ARCHITECTURE.md#packed-files-and-filters)
use a raw cap of 24 times the target for compressed blocks. A single oversized record can occupy a block alone.
Uncompressed blocks target 16 KiB raw. Waiting value pages have their own
size policy. The target also affects workspace estimates.

### `record_cache_size`

Sets the budget for [repeated exact-key reads](guide.md#record-cache),
including latest-state multi-gets and absent keys.

### `block_cache_size`

Sets the budget for [sharing decoded blocks](guide.md#block-cache) across
single-key gets, including snapshot gets.

### `partition_key`

The engine hashes the selected key bytes across all keyspaces. The keyspace
ID plays no part. A key that lacks the required bytes or delimiters routes
by its whole key.

- `WholeKey` hashes the whole key. Scans consider all partitions.
- `Prefix(n)` hashes the first `n` bytes. Zero sends all keys to one partition.
- `Segments { delim, count }` hashes the bytes before the `count`-th
  delimiter. Zero count gives `Config`.
- `Custom(fn(&[u8]) -> Option<usize>)` hashes the first `n` bytes for
  `Some(n)`. `None` or a length beyond the input falls back to the whole
  key. Use a pure function. If it selects a length for a scan prefix,
  it must select the same length for every extension, or scans can miss keys.

When the rule finds routing bytes in a scan prefix or in the common prefix
of two range bounds, the scan needs only one memtable partition. A batch
whose keys share routing bytes can use one write queue. Rotation and
ingestion may still coordinate across partitions. See [scan
examples](guide.md#keyspaces-and-partitioning).

Recovery repartitions unflushed records by the new rule and partition
count. Published runs have no memtable partitions.

### Keyspace options

`Engine::keyspace_with(name, KeyspaceOptions)` configures options saved per
keyspace in checkpoints. Plain `Engine::keyspace(name)` creates a new keyspace
with defaults and keeps an existing keyspace's options unchanged.

#### `KeyspaceOptions::prefix_filter`

Which prefix of a key the keyspace indexes in its runs' prefix Bloom filters
(default `PrefixFilter::None`, off). Separate from `Options::partition_key`.

- `PrefixFilter::None` (default) disables prefix filters.
- `PrefixFilter::Prefix(n)` indexes the first `n` bytes of each key.
  Zero yields the same prefix for every key. Lengths above the key limit
  match nothing.
- `PrefixFilter::Segments { delim, count }`: index the bytes before the
  `count`-th occurrence of `delim` (`count >= 1`; `count == 0` fails with
  `ErrorKind::InvalidInput`).
- `PrefixFilter::SegmentsUpTo { delim, count }`: index every leading segment
  prefix from 1 through `count` occurrences of `delim` (up to 64 depths,
  `count >= 1`, zero fails with `ErrorKind::InvalidInput`). Larger counts
  are accepted. Only the first 64 depths can contribute to the filter.

Use the [scan examples](guide.md#keyspaces-and-partitioning) to pick a
depth. A constant leading segment such as `item/` adds one to each depth
without distinguishing any items.

Waiting files and newer packed files can build a filter for the prefixes
that occur. Each filter uses 10 bits per distinct prefix, rounded up to a
64-byte block. Files built over the oldest data apply a density test at
each depth. They keep it only when the file has at least 16 records per
distinct prefix on average. A build can also omit hashes that exceed its
budget. With `SegmentsUpTo`, the scan probes the deepest retained prefix
shared by the bounds. A negative result skips the file before decoding a
block. Keys that lack the requested prefix add nothing to its filter.

A different rule passed to `keyspace_with` applies to
future builds and scans. Existing files keep their filters for verification.
Scans ignore filters built with a different rule.

### Partition count

At open the engine starts with one partition per available CPU, capped at
32, one per 2 MiB of `memtable_size` and one per 8 MiB of `memory_limit`
if set. The minimum is one. `background_threads` plays no part.
This limits slack from partially filled chunks.
