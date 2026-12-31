# Options reference

Start from `Options::default()` and set only the fields you want to change.
An engine keeps the options passed to `Engine::open`, `Engine::open_existing`
or `Engine::in_memory`. It validates them before touching files or starting
workers. Out-of-range values give `ErrorKind::Config`. You can change any
engine option when reopening. [Keyspace options](#keyspace-options) persist
in the checkpoint.

| Option | Default | Valid range | Primary trade-off |
| --- | --- | --- | --- |
| `memory_limit` | `None` (unlimited) | `>= 2 MiB` | Earlier writer backpressure vs higher peak admitted memory |
| `memtable_size` | `64 MiB` | `85 B..=usize::MAX / 2` | More updates combined per flush vs more uncompressed memory |
| `background_threads` | half the available CPUs, rounded down, minimum 1 | `>= 1` | Parallel file builds and recovery vs CPU and scratch space |
| `compression` | `Compression::Zstd` | `Zstd`, `ZstdFastDecode`, `Uncompressed` | Stored memory vs read/write CPU |
| `block_size` | `1 KiB` (stored) | `1 B..=4 KiB` | Compression and index size vs point-read decoding |
| `record_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Reuse of exact results vs memory for keys and values |
| `block_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Fewer decompressions when threads read neighbouring keys vs memory for whole raw blocks |

## Field details

### `memory_limit`

A shared budget for [writer admission and recovery](guide.md#memory-and-admission).
See [sizing a store](performance.md#sizing-a-store) to choose a limit.

For example, a 2 MiB limit accepts the default 64 MiB `memtable_size`
and rotates the buffer earlier. A 2 MiB value passes the record size
check but still fails admission with `MemoryLimit`. Each [cache](guide.md#caches)
has an effective capacity of at most 128 KiB here.

### `memtable_size`

The active write buffer (memtable) fills by [record charge](guide.md#limits),
including replacements. When a write would take a nonempty buffer past
the target, the engine freezes it and starts another. A memory limit
lowers the target to `min(memtable_size, memory_limit / 24)`. A single
write can exceed the target. The buffer holds at most `u32::MAX` charged
bytes.

Each record must fit `memtable_size`, even on replacement or during a
[bulk load](guide.md#bulk-loading-and-write-heavy-tuning). A value of exactly
`MAX_VALUE_LEN` needs a larger table than the default even with an empty key.

### `background_threads`

A [worker pool](../ARCHITECTURE.md#workers) flushes frozen tables, merges
files and trains compression dictionaries. More workers help when jobs
can run independently and their scratch space and outputs fit together.
There is no configured upper bound. If a pool worker cannot start, opening
fails with `ErrorKind::Io`.

Checkpoints can write independent files on up to `background_threads`
threads, including the caller. Recovery can use up to
`max(background_threads, min(available_cpus, 4))` threads. If an extra
thread cannot start, the others finish the work. With a memory limit,
the caller alone writes or recovers the files.

### `compression`

This setting applies when Tessera encodes [packed blocks](../ARCHITECTURE.md#runs)
and [waiting value pages](../ARCHITECTURE.md#waiting-runs). Waiting keys
have their own encoding. Existing files and blocks copied intact during
merges keep their encoding.

- `Zstd` normally uses level 3 for packed blocks and level 1 for waiting
  pages. With a [trained dictionary](../ARCHITECTURE.md#dictionary-training),
  waiting pages can use its level 3 tables if preparing level 1 fails.
  Training compares encodings on sample records and can choose different
  dictionaries for different key ranges.
- `ZstdFastDecode` requests uncompressed literals in Zstandard frames.
  Compare stored bytes and decode work with your own data.
- `Uncompressed` uses raw blocks and pages and skips training. Old
  compressed files can still need dictionaries and decompression.

### `block_size`

A stored-size target for compressed packed blocks. Measure read latency,
compressed bytes read and index size together. The normal limit before
compression is 64 times the target. A [word dictionary](../ARCHITECTURE.md#dictionary-training)
uses half the stored target, rounded up, before applying that limit.
For values that share text the cap counts the decoded block
before a reader reconstructs individual values.
With a dictionary, [the builder](../ARCHITECTURE.md#runs) may cut blocks
earlier to reduce the bytes decoded for a single value.
[Workers building prefix-filtered files](../ARCHITECTURE.md#packed-files-and-filters)
use a raw cap of 24 times the target for compressed blocks. A single
oversized record can occupy a block alone.
Uncompressed blocks target 16 KiB raw. Waiting value pages have their own
size policy. The target also affects workspace estimates.

### `record_cache_size`

Sets the budget for [repeated exact-key reads](guide.md#record-cache),
including latest-state multi-gets and absent keys.

### `block_cache_size`

Sets the budget for [sharing decoded blocks](guide.md#block-cache) across
single-key gets, including snapshot gets.

### Keyspace options

`Engine::keyspace_with(name, KeyspaceOptions)` configures options saved per
keyspace in checkpoints. Plain `Engine::keyspace(name)` creates a new keyspace
with defaults and keeps an existing keyspace's options unchanged.
[Read the settings](guide.md#keyspaces-and-scans) with `Keyspace::options()`.
Prefix lengths and segment counts above `u32::MAX` are stored at that limit.

#### `KeyspaceOptions::prefix_filter`

Select the leading bytes a file can index in a Bloom filter. A filter can
rule out a file, but a positive result still requires a search.

- `PrefixFilter::None` (default) disables prefix filters.
- `PrefixFilter::Prefix(n)` indexes the first `n` bytes of each key.
  Zero yields the same prefix for every key. Lengths above the key limit
  match nothing.
- `PrefixFilter::Segments { delim, count }` indexes the bytes before the
  `count`-th occurrence of `delim`.
- `PrefixFilter::SegmentsUpTo { delim, count }` indexes every leading
  segment prefix through `count` occurrences of `delim`. Counts above
  64 are accepted, but only the first 64 depths can contribute.

Both segment rules reject a zero count with `ErrorKind::InvalidInput`.
Use the [scan examples](guide.md#keyspaces-and-scans) to pick a
depth. A constant leading segment such as `item/` adds one to each depth
without distinguishing any items.

Waiting and packed files can build a filter for the prefixes that occur.
Each filter uses 10 bits per distinct prefix, rounded up to a 64-byte
block. Files built over the oldest data apply a density test at
each depth. They keep it only when the file has at least 16 records per
distinct prefix on average. A build can also omit hashes that exceed its
budget. With `SegmentsUpTo`, the scan probes the deepest retained prefix
shared by the bounds. A negative result skips the file before decoding a
block. Keys that lack the requested prefix add nothing to its filter.

A different rule passed to `keyspace_with` applies to future builds and
scans. Scans ignore filters built with a different rule.
