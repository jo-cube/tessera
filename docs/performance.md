# Performance characteristics

Tessera spends CPU to save RAM and keep reads fast. This page explains where
memory and CPU go, how tuning options shift the trade-offs and how to measure
your workload. For option defaults and ranges see [docs/options.md](options.md);
for internals and rejected alternatives see [ARCHITECTURE.md](../ARCHITECTURE.md).

## Where memory goes

- **Compressed runs:** almost all settled memory is Zstandard blocks targeting
  `block_size` stored bytes (default 1 KiB), with raw length adapting up to
  64 × `block_size`. Memory tracks compressed size rather than raw size.
  Blocks whose values all share one width of 2–64 bytes store them as byte
  planes, which compress better, so such a block holds more records and a
  point read in it decompresses more raw bytes.
- **Dictionaries:** each compressible keyspace trains and shares one immutable
  Zstandard dictionary and its prepared tables across runs, retiring old
  generations once their runs and snapshots drop; see
  [Runs](../ARCHITECTURE.md#runs).
- **Indexes and filters:** a sparse prefix-compressed index holds each block's
  last key. Key Bloom filters (10 bits per key, 512-bit blocks) exist
  only above the bottom level. A keyspace that declares a
  [prefix filter](options.md#keyspaceoptionsprefix_filter) adds one to its
  runs: on every upper run, and on bottom runs where prefixes are dense.
- **Memtable cohorts:** active and frozen memtables hold up to three cohorts
  (1 active + 2 frozen) of `memtable_size` each across partitions; quiet tails
  flush and settle automatically (see [Data flow](../ARCHITECTURE.md#data-flow)).
- **Level-0 stop peak:** under heavy updates, writers stall at the
  [level-0 backstop](guide.md#waits) while pending frozen cohorts finish
  flushing, bounding peak level-0 accumulation to a fixed multiple of the
  compressed flush size rather than the total dataset size (see
  [Data flow](../ARCHITECTURE.md#data-flow)).
- **Transient builds and snapshots:** compaction holds inputs until each piece
  publishes (bounded by key-range pieces and a shared output allowance);
  long-lived snapshots keep replaced runs and memtables alive until dropped.
- **Per-keyspace overhead:** each keyspace owns its own runs, indexes, filters
  and dictionaries, so many tiny keyspaces cost more stored bytes than one
  keyspace with key prefixes.

For what `Stats::memory_used` counts and what sits outside it, see
[Memory and admission](guide.md#memory-and-admission).

## Where CPU goes

- **Partitioned writes and grouping:** uncontended writes acquire their
  partition's exclusive lock directly without copying. Under contention, each
  partition's FIFO write queue lets one applier apply up to 64 requests (or
  1 MiB of payload) per lock acquisition. Keeping each `WriteBatch` inside one
  partition lets writers scale across partitions; multi-partition batches lock
  every partition they touch.
- **Compaction and write amplification:** flushes build level-0 runs outside
  locks; compaction merges generations down the leveled tree
  (`level_ratio`, default 10). Write CPU grows with level depth and with how
  broadly updates scatter across keys.
- **Bottom-level erasure and copy-forward:** once no older run can hold a key,
  its sequence is erased. During bottom merges, compaction can reuse the
  compressed frames of untouched, settled blocks with a matching dictionary. It decodes them
  (only their keys, where blocks are [split](../ARCHITECTURE.md#reads-and-caches)) to recover index keys
  and filter prefixes but skips recompression.
  Clustered updates leave untouched bottom ranges alone; uniform random updates
  recompress most blocks.
- **Large sorted writes:** large batches build runs directly outside partition
  locks, skipping the memtable and first flush; see
  [Bulk loading and write-heavy tuning](guide.md#bulk-loading-and-write-heavy-tuning).
- **Point reads and scans:** point lookups probe the key's partition
  [memtable trees](../ARCHITECTURE.md#data-flow). Keys that differ early
  in their inline heads need fewer arena reads, including on scan seeks.
  A lookup then probes at most one run per disjoint directory group
  (pruned by key range, Bloom filter and sequence bound before decoding
  one block per admitted candidate into reused thread-local buffers).
  `multi_get` sorts keys and decodes each block once per call. Scans merge
  memtables with one cursor per disjoint group, skipping runs whose
  prefix filter rules out the scan's prefix. As flushes accumulate, scans can
  merge multiple generations before the [writer stop](guide.md#waits).
  With [split blocks](../ARCHITECTURE.md#reads-and-caches), each further generation costs a
  scan one decode of a block's keys, not of its values, and so does each of a
  series of absent keys in the bottom level. Long values and short keys gain most;
  records shorter than a few times their key gain nothing.

## Tuning trade-offs

Every direction below is relative; measure with your own data before changing
defaults. Full option ranges live in [docs/options.md](options.md).

- **Bulk loads and smaller footprint:** raise [`block_size`](options.md#block_size)
  or [`memtable_size`](options.md#memtable_size) when point-read latency or peak
  memory can absorb the trade-off.
- **Read-heavy workloads:** use [`Compression::ZstdFastDecode`](options.md#compression)
  (or `Uncompressed` on weakly compressible data), raise
  [`level_ratio`](options.md#level_ratio) to probe fewer levels, and consider
  [`record_cache_size`](options.md#record_cache_size) or
  [`block_cache_size`](options.md#block_cache_size) (see [Caches](guide.md#caches)).
- **Write-heavy workloads:** lower [`level_ratio`](options.md#level_ratio) or
  raise [`background_threads`](options.md#background_threads) to absorb updates
  and drain compaction faster.
- **Checkpoint cadence:** checkpoints flush nothing and add no compaction;
  incremental table files scale with writes since the previous checkpoint (see
  [Durability, checkpoints and recovery](guide.md#durability-checkpoints-and-recovery)).
  After a bottom-level compaction, the directory briefly holds both generations'
  runs (~2× stored bytes) until the next commit.

## Linux resident memory

Under glibc, freed buffers can stay resident after compaction, leaving process
RSS well above `Stats::memory_used`. Setting
`GLIBC_TUNABLES=glibc.malloc.mmap_threshold=524288` at process start lets large
freed allocations return to the OS and removes most of that gap (it applies
process-wide and may affect throughput, so measure it). Allocators that return
freed pages by default, such as mimalloc or jemalloc, avoid this retention too.

## Measuring a workload

- **`Engine::stats()`:** divide `logical_bytes` by `stored_bytes` (total or
  per keyspace) to observe your dataset's compression ratio on the records
  currently held in runs, and watch `memory_used` and `snapshot_bytes`.
- **Diagnostics counters:** run `cargo run --release --features diagnostics
  --example counters` (via `scripts/validate.sh exec` for large scenarios) to
  inspect per-level raw/stored bytes, write amplification, sequence erasure and
  decoded bytes per read; see [tools/README.md](../tools/README.md).
- **Benchmarks and A/B checks:** see
  [Checking for regressions](development.md#checking-for-regressions) and
  [tools/bench/README.md](../tools/bench/README.md).
