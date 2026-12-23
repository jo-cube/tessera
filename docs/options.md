# Options reference

Start from `Options::default()` and set only the fields you want to change.
Options are fixed when `Engine::open` or `Engine::in_memory` runs and validated
before any worker starts or file is touched. Out-of-range values fail with
`ErrorKind::Config`.

| Option | Default | Valid range | Primary trade-off |
| --- | --- | --- | --- |
| `memory_limit` | `None` (unlimited) | `>= 2 MiB` | Earlier writer backpressure vs higher peak admitted memory |
| `memtable_size` | `64 MiB` | `85 B..=usize::MAX / 2` | More updates combined per flush vs more uncompressed memory |
| `background_threads` | half the available CPUs, rounded down, minimum 1 | `>= 1` | Parallel file builds and recovery vs CPU and scratch space |
| `compression` | `Compression::Zstd` | `Zstd`, `ZstdFastDecode`, `Uncompressed` | Stored memory vs read/write CPU |
| `block_size` | `1 KiB` (stored) | `1 B..=4 KiB` | Compression and index size vs point-read decoding |
| `record_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Less CPU for repeated reads of rarely updated keys vs memory and copy cost |
| `block_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Fewer decompressions when threads read neighbouring keys vs memory for whole raw blocks |
| `partition_key` | `PartitionKey::WholeKey` | `WholeKey`, `Prefix(n)`, `Segments { delim, count }`, `Custom(fn)` | Writes spread evenly vs scans and batches of one key group locking one partition |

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
can use at most 128 KiB here, even if configured much larger. Tiny caches
can admit no entries if a shard cannot fit a record or the block exceeds
one eighth of a shard's capacity.

### `memtable_size`

The combined charge of active partitions triggers rotation. A single record
must fit this setting, including its key, value, keyspace prefix of 1–5 bytes
and the [charge for a new key](guide.md#memory-and-admission), even if
the key already exists. With a memory limit the rotation target falls to
the smaller of this setting and one twenty-fourth of the limit. A single
request can exceed that target. Larger tables combine more updates before
flushing but keep more data uncompressed. This setting also influences the
[partition count](#partition-count) and the
[bulk ingestion threshold](guide.md#bulk-loading-and-write-heavy-tuning).

### `background_threads`

One pool flushes frozen tables, merges waiting keys, gathers values, folds
packed stripes and trains dictionaries. More workers can clear a backlog
sooner when independent key ranges and memory are available. They also
compete with foreground work for CPU and scratch space. Recovery validates
files on one thread with a memory limit. Otherwise its thread budget is
`max(background_threads, min(available_cpus, 4))`. The worker count has
no configured upper bound. If the system refuses to start a thread,
opening fails with `ErrorKind::Io`.

### `compression`

Selects how builders encode new packed blocks and waiting value pages.
Waiting keys use their own encoding. Changing the option on reopen leaves
existing files readable and affects future builds.

- `Zstd` compresses packed blocks and temporary pages. The engine tests
  [candidate dictionaries](../ARCHITECTURE.md#dictionary-training)
  against a held-out sample before adopting one for the keyspace.
- `ZstdFastDecode` favours faster literal decoding at a potential cost in
  stored bytes. It also supports dictionaries.
- `Uncompressed` avoids codec work on new data and generally needs more
  RAM. The engine skips training and dictionary refreshes. Reopening a
  compressed store this way still requires the dictionaries of existing
  files until those files are replaced or dropped.

### `block_size`

A target for compressed packed blocks. Smaller targets reduce the data a
random read has to decode. Larger ones can improve compression and amortize
the index over more records. The normal raw cap is 64 times the target.
With a dictionary, [the builder](../ARCHITECTURE.md#runs) may cut blocks
earlier to reduce the bytes decoded for a single value.
[Workers building prefix-filtered files](../ARCHITECTURE.md#packed-files-and-filters)
use a tighter bound. A single oversized record can occupy a block alone.
Uncompressed blocks target 16 KiB raw. Waiting value pages have their own
size policy. The target also affects workspace estimates.

### `record_cache_size`

Keeps the latest values and misses for repeated exact-key reads, including
multi-get. See [record cache](guide.md#record-cache) for invalidation, snapshot
behaviour and charges.

### `block_cache_size`

Shares decoded packed blocks across point readers, including snapshot
readers. It helps when threads request nearby keys, at the cost of keeping
whole blocks. See [caches](guide.md#caches) for admission and the independent caps.

### `partition_key`

Which bytes of a key pick its memtable partition, in every keyspace. The
engine hashes those bytes, never the keyspace, so keys sharing them land in one
partition across keyspaces. Only memtables use the rule; run prefix filters
are set per keyspace (see [Keyspace options](#keyspace-options)).

- `PartitionKey::WholeKey` (default): hash the whole key. Point writes and
  reads spread evenly; every prefix and range scan reads all partitions.
- `PartitionKey::Prefix(n)` hashes the first `n` bytes. Zero sends all
  keys to one partition. A length exceeding the [key limit](guide.md#limits)
  falls back to hashing whole keys.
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

The checkpoint saves the rule. Recovery can use it before the application
opens the keyspace. A different rule passed to `keyspace_with` applies to
future builds and scans. Existing files keep their filters for verification.
Scans ignore filters built with a different rule.

### Partition count

The engine picks the number of memtable partitions at open: one per CPU, at
most 32, at most one per 2 MiB of `memtable_size` and one per 8 MiB of
`memory_limit`, and at least one. `background_threads` plays no part. This limits slack from
partially filled chunks when many partitions are active.
