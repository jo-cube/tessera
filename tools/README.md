# Choosing a tool

Start with the row that matches the decision. Use the [container
runner](../docs/development.md#container-validation) for Rust examples,
tests and counters. Run [benchmarks](bench/README.md) on an idle host.

| Question | Tool | What to check |
| --- | --- | --- |
| How do I use the public API? | [Examples](../examples) | `basic` for recovery, `keyspaces` for atomic indexes, `hot_reads` for reader reuse, `materialized_view` for rebuilding a view, `stream_state` for offsets |
| What work or memory changed? | [Counters](#diagnostics) | Stored bytes, encoded blocks and bytes per key, scan work and writer waits |
| Which path is slow? | [Synthetic cases](bench/README.md#workloads-and-accounting) | `layers` for serving layers, `items` for group sizes, scaling for contention |
| Does a recorded workload still give the right result? | [Replay](bench/README.md#real-operation-log-replay) with `--oracle` | Input identity, refusals, live keys and final values |
| Is a difference repeatable? | [ab.py](bench/README.md#ab-comparisons) | Work first, then rates, ranges and a control |
| Does a race recur? | [repeat](../docs/development.md#container-validation) | Same filters with and without CPU load |
| What library lines did tests miss? | [coverage](../docs/development.md#container-validation) | Compare `uncovered.txt` across revisions |
| What did a scheduling decision cost? | [Work counts](../docs/development.md#work-counts) | Catalog visits and simulated planner work |
| Is the revision ready to ship? | [Validation](../docs/development.md#container-validation) and [release checks](../docs/releases.md#releasing) | Toolchains, tests, platforms, archive and release metadata |

## Diagnostics

Use the [container runner](../docs/development.md#container-validation).
For a small run with a second sample after advancing fold deadlines, use

```sh
scripts/validate.sh exec 300 cargo run --locked --release --features diagnostics \
  --example counters -- --scale 9 --settle A
```

Without arguments the counters example runs grouped JSON (`A`) and
weak locality (`B`), each 2,097,152 keys with 600-byte values; `A-large`,
4,194,304 keys with 48-byte values; and `small`, 16,777,216 keys (20-byte
structured keys, ~52-byte compact JSON values). Each loads keys in random order
with automatic flushes, updates half of them at random, flushes the active
tail, waits for runnable work and checks sampled gets, multi-get and a full
scan against an independent value oracle.

CSV rows report work by destination, stored bytes by component, blocks
and records by stripe, decoded bytes per get, blocks per scan, write
amplification and writer waits. Divide the `build` row’s encoded blocks and raw
bytes compressed by its live keys for work per key before settling. Reused
blocks are separate. [wave_state](../docs/guide.md#checking-a-wave-catalog)
reports drain and tidy flags, frozen tables, waiting files, maximum packed
depth, pending folds and cumulative cache hits and misses. The `stripe`
rows label waiting data `waiting`. Packed positions start at 1 with the
oldest stripe aligned to the last slot (`-bottom`) across keyspaces.
`packed_slots` includes at least one slot even with no packed files.
See [catalog accounting](../ARCHITECTURE.md#catalog).
`--settle` advances folds and measures again. Check `tidy` for work still parked.
`--variant LABEL` labels the rows and `--scale SHIFT` runs smaller scenarios;
name scenarios to run only those. `clustered` (time-ordered load of grouped
JSON, then updates to the newest 10% of entities) and `grouped-random`
(1,048,576 keys with the comparison harness's dataset A values, ~1 KiB JSON
whose 360-, 260- and 60-byte random strings are shared by each group of 64
members) run only when named, as does `B-limit`: `B` under a tight
`memory_limit` of 1 KiB per record, which makes writers wait for memory while
live data still fits; its `limit` row reports the limit, `memory_used` at the
end and the writers' memory wait.

`--tree` runs alone and counts node visits, comparisons and arena reads
during loads, lookups, overwrites and item prefix scans.
`--read-shapes` measures point gets with 0%, 50% and 100% misses (filter
probes, false positives, decoded bytes per miss and per-stripe block decodes),
absent-prefix scans, and short scans of 1, 5 and 10 records with per-stripe
block and decoded-byte breakdowns.
`--shared-writes` runs alone: on one thread of an idle engine it prints, per
put, 8-key batch, memtable get, run get and 10-record scan, the mean writes to
memory other threads share (engine-wide atomics, lock words and reference
counts; per-partition ones; striped ones), as `diagnostics::shared_writes`
counts them. Each lock acquisition counts once. Fewer engine-wide writes per
operation is what lets an operation scale across cores.

`--write-only` stops after the drain, for profiling. `--worst` also measures reads and
memory during a bounded burst of random updates. `--memtable VALUE_LEN` (with `tools-memory`,
optional `--memtable-key KEY_LEN`, default 16) fills one memtable to its
budget with random keys and prints its live heap per entry beyond key and
value. `--keyspaces N` spreads the same records over N keyspaces, record `i` in
keyspace `i % N`, and checks every read in its keyspace; the probe rows,
`--read-shapes`, and `--worst` need one keyspace.

The hidden `diagnostics` feature provides the counters. It is not part of the
stable API.

On Linux, add `--features diagnostics,tools-memory` to count current and peak
Rust allocation bytes and sample `/proc/self/status` plus engine memory
components every second and at phase ends. Run one named scenario per process.
Native Zstandard allocations are outside the Rust counter. `--threads COUNT`
sets worker count; `--threads default` uses the engine default (otherwise one).
`TESSERA_COUNTERS_MEMTABLE_MIB` sets `Options::memtable_size` in MiB for
every scenario and variant. `TESSERA_COUNTERS_BLOCK_BYTES`,
`TESSERA_COUNTERS_RECORD_CACHE_BYTES` and `TESSERA_COUNTERS_BLOCK_CACHE_BYTES`
set the block target and each cache capacity in bytes for these scenarios.
Use the same settings on both sides of a comparison.
`--compression zstd|fast-decode|uncompressed` sets `Options::compression`
(`Zstd`, the default; `ZstdFastDecode`; `Uncompressed`); the `config` line
records it.
