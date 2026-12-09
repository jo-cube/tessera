# Performance characteristics

Tessera spends CPU to save RAM and keep reads fast. This page explains where
memory and CPU go, how tuning options shift the trade-offs and how to measure
your workload. For option defaults and ranges see [docs/options.md](options.md);
for internals and rejected alternatives see [ARCHITECTURE.md](../ARCHITECTURE.md).

## Where memory goes

- **Compressed runs:** almost all settled memory is Zstandard blocks targeting
  `block_size` stored bytes (default 1 KiB), with raw length adapting up to
  64 × `block_size`. Memory tracks compressed size rather than raw size.
- **Dictionaries:** each keyspace trains a shared Zstandard dictionary
  (16–256 KiB, kept within one sixteenth of stored bytes) in the background
  once stored runs reach 256 KiB and held-out blocks confirm a net saving.
  Runs capture the active immutable dictionary and share its prepared tables;
  new data as large as the keyspace, or compression drift, retrains a new
  generation without rewriting existing runs, and retired dictionaries free once their last run and snapshot
  drop. Incompressible keyspaces keep no dictionary.
- **Indexes and filters:** a sparse prefix-compressed index holds each block's
  last key. Blocked Bloom filters (10 bits per key, 512-bit blocks) exist only
  above the bottom level, which holds most keys.
- **Memtable cohorts:** active and frozen memtables hold up to three cohorts
  (1 active + 2 frozen) of `memtable_size` each across partitions. After 5
  quiet seconds without writes or pending flushes, an active cohort charged at
  least `memtable_size / 8` flushes and settles with level 0; smaller tails
  stay active.
- **Level-0 stop peak:** under heavy updates, writers stall when any keyspace's
  level 0 reaches `LEVEL0_STOP` (20 flushes; room for one 8-flush generation
  compacting—4 flushes for the first generation while deeper levels are
  empty—the next accumulating, and deeper cascade steps). Up to 2
  already-frozen cohorts can still publish while writers wait, bounding peak
  level-0 accumulation at 20 flushes before stall (at most 22 with pending
  flushes)—a bounded multiple of the compressed flush size, not the total
  dataset size.
- **Transient builds and snapshots:** compaction holds inputs until each piece
  publishes (bounded by key-range pieces and a shared output allowance);
  long-lived snapshots keep replaced runs and memtables alive until dropped.
- **Per-keyspace overhead:** each keyspace owns its own runs, indexes, filters
  and dictionaries, so many tiny keyspaces cost more stored bytes than one
  keyspace with key prefixes.

For what `Stats::memory_used` counts and what sits outside it, see
[Memory and admission](guide.md#memory-and-admission).

## Where CPU goes

- **Partitioned writes and combining:** uncontended writes acquire their
  partition's exclusive lock directly without copying. Under contention, each
  partition's sharded write combiner (16 shards) lets one leader apply up to
  64 requests (or 1 MiB of payload) per lock acquisition. Keeping each
  `WriteBatch` inside one partition lets writers scale across partitions;
  multi-partition batches lock every partition they touch.
- **Compaction and write amplification:** flushes build level-0 runs outside
  locks; compaction merges generations down the leveled tree
  (`level_ratio`, default 10). Write CPU grows with level depth and with how
  broadly updates scatter across keys.
- **Bottom-level erasure and copy-forward:** once no older run can hold a key,
  its sequence is erased. Settled blocks (all sequences 0, no tombstones)
  untouched by newer keys whose dictionary matches the output run are copied
  verbatim after a CRC check without decompression or recompression. Clustered
  updates leave untouched bottom ranges alone; uniform random updates
  recompress most blocks.
- **Large sorted writes:** batches charged at least `memtable_size / 2` with
  ascending keys (or any batch over `memtable_size`) build runs directly
  outside partition locks, skipping the memtable and first flush.
- **Point reads and scans:** point lookups probe the key's partition memtables,
  then at most one run per disjoint directory group (pruned by key range,
  Bloom filter and sequence bound before decoding one block per admitted
  candidate into reused thread-local buffers). `multi_get` sorts keys and
  decodes each block once per call. Scans
  merge memtables with one cursor per disjoint group. Frequent writes with range
  scans keep up to 8 flushes in level 0, so scans merge more runs until
  compaction catches up.

## Tuning trade-offs

Every direction below is relative; measure with your own data before changing
defaults. Full option ranges live in [docs/options.md](options.md).

- **`block_size`:** raising it (for example, 2–4 KiB) speeds up bulk loads and
  shrinks stored size, at the cost of slower point reads and read-modify-write.
- **`memtable_size`:** raising it writes fewer bytes per logical byte, at the
  cost of higher peak memory (memtable cohorts and level-0 flush size), slower
  loads and more stored space while undrained.
- **`compression`:** `ZstdFastDecode` speeds up point reads without slowing
  writes on compressible data, for more stored bytes (larger indexes because
  each stored-target block holds fewer raw records). On weakly compressible
  data it comes out larger than `Uncompressed`; use `Uncompressed` there.
- **`level_ratio`:** raising it reduces levels, memory and runs checked per
  read; lowering it reduces write amplification.
- **`background_threads`:** raising it drains compaction faster at the cost of
  more concurrent CPU and transient build memory.
- **`partition_key`:** split at the key group that batches and scans use, so
  concurrent writers and scans lock one partition each; see
  [Keyspaces and partitioning](guide.md#keyspaces-and-partitioning).
- **`record_cache_size`:** reduces point-read CPU when hot read keys are cold
  for writes; see [Caches](guide.md#caches).
- **`block_cache_size`:** reduces decompression when many threads read keys
  stored near each other; see [Caches](guide.md#caches).
- **Checkpoint cadence:** checkpoint after at least about one `memtable_size`
  of writes (`key + value + 80` bytes per entry). Checkpointing much more often
  flushes partial memtables into level 0 and multiplies compaction and disk
  writes; after a bottom-level compaction, the directory briefly holds both
  generations' runs (~2× stored bytes) until the next commit.

## Linux resident memory

Under glibc, freed buffers can stay resident after compaction, leaving process
RSS well above `Stats::memory_used`. Setting
`GLIBC_TUNABLES=glibc.malloc.mmap_threshold=524288` at process start lets large
freed allocations return to the OS and removes most of that gap (it applies
process-wide and may affect throughput, so measure it). Allocators that return
freed pages by default, such as mimalloc or jemalloc, avoid this retention too.

## Compared with RocksDB

On synthetic benchmarks against RocksDB on a RAM disk with WAL disabled,
Tessera uses much less memory on redundant grouped JSON (and roughly similar
memory on weakly redundant data), serves faster point reads, and spends more
CPU per write due to bottom-level recompression. RocksDB handles datasets
larger than RAM and per-write durability, which Tessera does not.

## Measuring a workload

- **`Engine::stats()`:** compare `stored_bytes` (total and per keyspace) with
  raw bytes written to observe your dataset's compression ratio, and watch
  `memory_used` and `snapshot_bytes`.
- **Diagnostics counters:** run `cargo run --release --features diagnostics
  --example counters` (via `scripts/validate.sh exec` for large scenarios) to
  inspect per-level raw/stored bytes, write amplification, sequence erasure and
  decoded bytes per read; see [tools/README.md](../tools/README.md).
- **Benchmarks and A/B checks:** see
  [Checking for regressions](development.md#checking-for-regressions) and
  [tools/bench/README.md](../tools/bench/README.md).
