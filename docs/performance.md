# Performance characteristics

Compare the same keys, values, write order, batch sizes and writer count.
Keep the read mix and the time at which you sample the store fixed. A
benchmark that stops as soon as writers finish can miss most of the cost
of maintaining the store.

## Where the work goes

An ordered load can extend packed data directly. Overlapping writes usually
enter [waiting runs](../ARCHITECTURE.md#waiting-runs). Merging keys first
lets a later gather skip values already superseded. When most values
survive, the gather still has to fetch and encode them. Folds can share
untouched files or copy eligible frames. Track incoming bytes, bytes sent
to the encoder and bytes stored separately.

Active tables retain overwritten payloads until their arena is released.
Frozen tables can coexist with their newly built files. A single reference
can keep an entire shared value page alive. Scans and snapshots can pin
tables and files across many publications. Allow headroom beyond the
settled store size. See [memory and admission](guide.md#memory-and-admission).

A point read checks tables first, then files from newest to oldest. A miss
in a waiting row can be resolved from keys alone. A packed lookup can
need a block decode in each overlapping stripe. Scans merge ordered streams
and fetch values for winning keys. Seeking to the first result can dominate
a short scan.

## Tuning trade-offs

| Symptom | What to try | What to measure |
| --- | --- | --- |
| Random gets decode too much | Reduce the [block target](options.md#block_size) | Decoded bytes per hit and miss, index size and compression |
| Frequent reads revisit the same data | Try the [record or block cache](guide.md#caches) with a fixed memory budget | Hit rate, decoded bytes and remaining headroom for writes |
| Short prefix scans visit many files | Match the [prefix filter](options.md#keyspaceoptionsprefix_filter) to the query boundary | Blocks visited for present and absent prefixes, filter bytes |
| Update bursts stall writers | Allow larger [active tables](options.md#memtable_size) if memory permits | Writer waits, peak memory and work left after writes stop |
| Runnable work builds up | Try more [workers](options.md#background_threads) where independent jobs fit | Worker utilization, waits for memory and drain time |
| Checkpoints write more than expected | Check which files a fold replaced between saves | Bytes written, bytes reused and space held by the previous generation |

## When to measure

Sample at writer completion, after draining and after outstanding folds.
The [catalog checks](guide.md#checking-a-wave-catalog) distinguish these
states. An overwrite burst can retain old versions until a fold. Dictionary
training can also change which files are rewritten and how well they
compress. Compare the same state across runs and check for variation.

Use `Engine::stats()` to follow `memory_used` and `snapshot_bytes`. For
records in runs, compare `logical_bytes` with `stored_bytes` across the
store or by keyspace. Use the [diagnostic tools](../tools/README.md) to
attribute work and the [regression procedure](development.md#checking-for-regressions)
to compare changes.

On Linux, glibc can keep freed buffers resident long after a fold. Compare
process RSS with engine accounting and live allocations before raising
the memory limit. If allocator retention dominates, measure the effect of
changing `glibc.malloc.mmap_threshold` at process startup. The setting
affects the whole process and can change throughput.
