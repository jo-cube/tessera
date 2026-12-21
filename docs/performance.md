# Performance characteristics

Tessera spends CPU to save RAM and keep reads fast. This page explains where
memory and CPU go, how tuning options shift the trade-offs and how to measure
your workload. For option defaults and ranges see [docs/options.md](options.md);
for internals see [ARCHITECTURE.md](../ARCHITECTURE.md).

## Where memory goes

Active tables retain overwritten payloads until their arena is released.
Frozen tables can coexist with their newly built files. Waiting files
share value pages, so a small surviving reference can keep a larger page
alive. A scan or snapshot can retain files and tables across many
publications. Check [memory and admission](guide.md#memory-and-admission)
before sizing a store from its settled file size.

## Where CPU goes

An ordered load can extend the packed data directly. Overlapping writes
usually visit the [waiting runs](../ARCHITECTURE.md#waiting-runs) first.
Merging just keys lets a later gather skip values that have already been
superseded. If most values survive, the gather still has to read them and
encode the packed output. Folds can share untouched files and copy eligible
frames. Compare input bytes, encoder input and stored output separately.

Point reads check active and frozen tables before searching files from
newest to oldest. An exact miss in a waiting row can be answered from keys.
A packed lookup can need a block decode for each overlapping stripe.
Scans merge ordered streams and fetch values for winning keys. A short
scan can spend much of its time seeking to the first result.

## Tuning trade-offs

- For random gets, compare smaller [blocks](options.md#block_size) and
  the [caches](guide.md#caches). Count decoded bytes per hit and miss.
- For repeated short scans, try a [prefix filter](options.md#keyspaceoptionsprefix_filter)
  that matches the query boundary. It can skip files before seeking.
- For update-heavy loads, try larger [tables](options.md#memtable_size)
  when memory allows. Check writer waits and how much work remains after
  writes stop. Additional [workers](options.md#background_threads) help
  only if the planner can admit concurrent work.
- For checkpoints, budget disk space for changed files and the preceding
  generation. A fold may replace many files between saves.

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
  inspect raw and stored bytes, write amplification and
  decoded bytes per read; see [tools/README.md](../tools/README.md).
- **Benchmarks and A/B checks:** see
  [Checking for regressions](development.md#checking-for-regressions) and
  [tools/bench/README.md](../tools/bench/README.md).
