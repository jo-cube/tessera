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
   the chosen `memory_limit`. Measure [peak resident memory](#process-memory)
   before setting a host or container limit.

| Figure | What it tells you |
| --- | --- |
| `memory_used` | Current [accounting charges](../ARCHITECTURE.md#memory-accounting), including caches and builds. Charges can exceed the configured budget. |
| `snapshot_bytes` | Retired tables and files still held, including during cleanup. A new snapshot can share all its data with the live store and initially add nothing here. |
| `stored_bytes` | Packed and waiting storage plus live dictionary bytes. Excludes [memtables](guide.md) and separate filter allocations. |
| `logical_bytes` | Key and value bytes represented in published files. Includes superseded records and keys marked deleted. Excludes memtables. |

Storage statistics count a shared file once even when several ranges use
it. They can include records outside the visible ranges. Neither the ratio
of logical to stored bytes nor a checkpoint's disk size predicts process
memory. Stats are samples and can change during the call.

Use the full [record charge](guide.md#limits) for every write into the
active table, including a replacement. A delete adds no value bytes.
Earlier versions can occupy memory until the table is released. The
charge determines when the table fills. It cannot predict the size of
the packed store.

## Process memory

`memory_limit` governs [admission](guide.md#memory-and-admission).
Process resident memory (RSS) also reflects free chunks kept for reuse,
thread stacks, active readers, application buffers and pages the allocator
keeps after a merge. Waiting files can take more space than the same
records packed together, so the load peak can far exceed settled size.

1. Sample RSS and `memory_used` together from startup through the last
   merge. Include bursts of replacements and deletes.
2. Add the largest positive gap between RSS and `memory_used` to the
   highest `memory_used`, even if the peaks occur at different times.
   Use zero for the gap if RSS was always lower. Budget at least the
   measured process high-water mark and allow for variation and service
   buffers absent from the trial.
3. Measure RSS at rest before reducing the budget. Test reopening in a
   fresh process too. The loader can retain freed pages.

With glibc, compare [process measurements](../tools/README.md#settings)
with and without `MALLOC_MMAP_THRESHOLD_=131072` at startup. Fixing the
[mapping threshold](https://sourceware.org/glibc/manual/2.39/html_node/Memory-Allocation-Tunables.html)
can help return large allocations to the system. It affects the whole
process and can increase system CPU time and minor page faults.

## Where the work goes

An ordered load can extend packed data directly. Overlapping writes can
enter [waiting runs](../ARCHITECTURE.md#waiting-runs). Workers merge the
keys first, then gather the surviving values into packed files. A
[fold](../ARCHITECTURE.md#runs) combines layers of packed files. It can
share untouched files or copy some encoded blocks. Track incoming bytes,
bytes sent to the encoder and bytes stored separately.

A point read checks tables first. Each overlapping [catalog row](../ARCHITECTURE.md#catalog)
can add one file to check, newest first. A miss in a waiting row can be
resolved from keys alone. In packed data even a miss can require decoding
a block. Measure the stored bytes decompressed as well as the decoded
bytes. Neither count measures the time to rebuild values from
[shared text](../ARCHITECTURE.md#dictionary-training).

## Tuning trade-offs

| Symptom | What to try | What to measure |
| --- | --- | --- |
| Random gets are slow | Reduce the [block target](options.md#block_size) | Read latency, stored and decoded bytes per lookup, index size |
| Frequent reads revisit the same data | Try the [record or block cache](guide.md#caches) with a fixed memory budget | Hit rate, decoded bytes and remaining headroom for writes |
| Short prefix scans visit many files | Match the [prefix filter](options.md#keyspaceoptionsprefix_filter) to the query boundary | Blocks visited for present and absent prefixes, filter bytes |
| Update bursts stall writers | Increase [the rotation target](options.md#memtable_size) if memory permits | Writer waits, peak memory and work left after writes stop |
| Runnable work builds up | Try more [workers](options.md#background_threads) where independent jobs fit | Worker utilization, waits for memory and drain time |
| Checkpoints write more than expected | Check which files a fold replaced between saves | Bytes written, bytes reused and space held by the previous generation |

## When to measure

Compare the same data, operations, read mix and concurrency. Sample at
writer completion, after runnable work drains and after outstanding folds.
Dictionary training and rewrites can continue after writers pause. Compare
single reads, short scans and long scans at each stage. See the
[counters guide](../tools/README.md#checking-a-wave-catalog) for how to
recognize deferred work.

Compare [work counters and repeated measurements](development.md#checking-for-regressions).
