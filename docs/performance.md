# Sizing and measurement

## Sizing a store

A record count alone cannot predict memory use. Keys, shared prefixes,
value sizes, compression, overwrites and the time readers keep old views
all matter. Use a sample large enough to flush several times.

1. Load representative data with the intended options, batch sizes and
   write order. Count **live keys** in the application or with a snapshot
   scan. Drop the scan, reader and snapshot before sampling.
2. Stop writing and sample `Engine::stats()` after background work settles.
   Measure at two sizes with the same key distribution and cache settings.
   Divide the change in `memory_used` by the change in live keys. For a
   billion keys, a first estimate in bytes is
   `larger_sample_bytes + (1_000_000_000 - larger_sample_keys) × bytes_per_added_key`.
   Keep the fixed cost in the first term. Repeat at a larger scale if the
   slope changes as dictionaries or file counts change.
3. Exercise updates with the intended readers, snapshot lifetime and
   checkpoint cadence. Measure the extra memory above the settled sample
   during a burst, a checkpoint and a reopen. Inputs can outlive their
   replacements while a reader or checkpoint holds them. Test recovery
   with a typical amount of unflushed data too.
4. Budget for the [writer reserves](../ARCHITECTURE.md#wave-admission)
   and the largest request. Verify that writes and recovery succeed under
   the chosen `memory_limit`. Measure process peak resident memory separately
   before setting a host or container limit.

| Figure | What it tells you |
| --- | --- |
| `memory_used` | Current [accounting charges](../ARCHITECTURE.md#memory-accounting), including caches and builds. Charges can exceed the configured budget. |
| `snapshot_bytes` | Retired tables and files still held, including during cleanup. A new snapshot can share all its data with the live store and initially add nothing here. |
| `stored_bytes` | Packed and waiting storage plus live dictionary bytes. Excludes memtables and separate filter allocations. |
| `logical_bytes` | Key and value bytes represented in published files. Includes superseded records and tombstone keys. Excludes memtables. |

Storage statistics count a shared file once even when several ranges use
it. They can include records outside the visible ranges. Neither the ratio
of logical to stored bytes nor a checkpoint's disk size predicts process
memory. Stats are samples and can change during the call.

For a new memtable key, allow the [full record charge](guide.md#limits).
A replacement in the same active table adds its prefixed key, value and
36 bytes. A delete adds no value bytes. Old payloads stay until the arena
is released. Do not multiply the memtable charge by the entire dataset
to estimate the compressed store.

## Where the work goes

An ordered load can extend packed data directly. Overlapping writes usually
enter [waiting runs](../ARCHITECTURE.md#waiting-runs). Merging keys first
lets a later gather skip values already superseded. When most values
survive, the gather still has to fetch and encode them. Folds can share
untouched files or copy eligible frames. Track incoming bytes, bytes sent
to the encoder and bytes stored separately.

A point read checks tables first, then can probe one file per overlapping
row, newest first. A miss in a waiting row can be resolved from keys alone.
A packed lookup can need a block decode in each overlapping stripe. See
[why even an empty scan can decode a block](guide.md#keyspaces-and-partitioning).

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

Compare the same data, operations, read mix and concurrency. Sample at
writer completion, after draining and after outstanding folds. A fold
combines packed rows. A burst can leave old versions until the next fold.
Dictionary training can change which files get rewritten. See the
[counters guide](../tools/README.md) for the measurement phases.

Compare [work counters and repeated measurements](development.md#checking-for-regressions).
On Linux, compare RSS with live allocations after the workload settles.
An allocator can retain freed buffers. Check for that gap before raising
the admission budget.
