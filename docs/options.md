# Options reference

Start from `Options::default()` and set only the fields you want to change.
Options are fixed when `Engine::open` or `Engine::in_memory` runs and validated
before any worker starts or file is touched; out-of-range values fail with
`ErrorKind::Config`.

| Option | Default | Valid range | Primary trade-off |
| --- | --- | --- | --- |
| `memory_limit` | `None` (unlimited) | `>= 2 MiB` | Earlier writer backpressure vs higher peak admitted memory |
| `memtable_size` | `64 MiB` | `85 B..=usize::MAX / 2` | More updates combined per flush vs more uncompressed memory |
| `background_threads` | half of CPUs, at least 1 | `>= 1` | Faster flushes, compaction and recovery vs CPU and transient memory |
| `compression` | `Compression::Zstd` | `Zstd`, `ZstdFastDecode`, `Uncompressed` | Stored memory vs read/write CPU |
| `block_size` | `1 KiB` (stored) | `1 B..=4 KiB` | Compression and index size vs point-read decoding |
| `record_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Lower point-read CPU on cold-write hot keys vs memory and copy cost |
| `block_cache_size` | `0` (off) | `0..=usize::MAX / 2` | Fewer decompressions when threads read neighbouring keys vs memory for whole raw blocks |
| `partition_key` | `PartitionKey::WholeKey` | `WholeKey`, `Prefix(n)`, `Segments { delim, count }`, `Custom(fn)` | Writes spread evenly vs scans and batches of one key group locking one partition |

## Field details

### `memory_limit`

A shared budget for admitting writes across all keyspaces. Set it high
enough for the live files, active writes, worker scratch and any versions
your readers pin. A smaller budget reduces the size of rotations and can
make writers wait more often. The engine can temporarily exceed the budget.
See [memory and admission](guide.md#memory-and-admission) for the charges,
recovery checks and what to do if a request fails.

### `memtable_size`

The combined charge of active partitions triggers rotation. A single record
must fit this setting, including its key, value, keyspace prefix of 1–5 bytes
and 80 bytes of overhead. With a memory limit the rotation target falls to
the smaller of this setting and one twenty-fourth of the limit. A single
request can exceed that target. Larger tables combine more updates before
flushing but keep more data uncompressed. This setting also influences the
[partition count](#partition-count) and the
[bulk ingestion threshold](guide.md#bulk-loading-and-write-heavy-tuning).

### `background_threads`

One pool flushes frozen tables, merges waiting keys, gathers values, folds
packed stripes and trains dictionaries. More workers can clear a backlog
sooner when enough independent pieces and memory are available. They also
compete with foreground work for CPU and scratch space. Recovery validates
files on one thread with a memory limit. Otherwise it uses the greater of
this setting and the available CPU count capped at four.

### `compression`

Selects how builders encode new packed blocks and waiting value pages.
Waiting keys use their own encoding. Changing the option on reopen leaves
existing files readable and affects future builds.

- `Zstd` compresses blocks and trains per-keyspace dictionaries when a
  sample shows enough savings.
- `ZstdFastDecode` favours faster literal decoding at a potential cost in
  stored bytes. It also supports dictionaries.
- `Uncompressed` avoids codec work and generally needs more RAM.

### `block_size`

A target for compressed packed blocks. Smaller targets reduce the data a
random read has to decode. Larger ones can improve compression and amortize
the index over more records. The raw cap is 64 times the target. An
oversized record can occupy a block alone. Uncompressed blocks use a fixed
16 KiB raw target. Waiting value pages have their own size policy.
The target also affects workspace estimates.

### `record_cache_size`

Keeps the latest values and misses for repeated exact-key reads, including
multi-get. Frequent publication of writes can make entries short-lived.
Snapshots bypass this cache. See [record cache](guide.md#record-cache).

### `block_cache_size`

Shares decoded packed blocks across point readers, including snapshot
readers. It helps when threads request nearby keys, at the cost of keeping
whole blocks. See [block cache](guide.md#block-cache) for admission and
the independent caps on both caches.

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

With a rule enabled, waiting files and packed files above the oldest stripe build a prefix Bloom filter
for matching keys. The filter uses 10 bits per distinct prefix, rounded up to
a whole 64-byte block per filter. Files built over the oldest data keep a level when at least 16
records share each distinct prefix on average (at most 0.625 bits per record
per kept level before rounding).
Under `SegmentsUpTo`, each level faces the 16-record density test on its own;
a run keeps whichever levels are dense enough, and a scan probes the deepest
kept level contained in its shared prefix (falling back to a coarser kept level
if a file dropped a finer one). A `Reader::prefix` whose prefix contains a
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
