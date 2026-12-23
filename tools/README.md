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

Start with a named scenario and a small input. `--scale SHIFT` shifts the
record count right by `SHIFT` bits. Leave at least 100 records in the first
keyspace for the scan checks. `--keyspaces N` assigns record `i` to
keyspace `i % N`. `--variant LABEL` labels the rows.

| Scenario | Input |
| --- | --- |
| `A`, `B` | Grouped JSON or weak locality, 600-byte values |
| `A-large`, `small` | More keys with short grouped values or compact JSON |
| `clustered` | Ordered load and updates to the newest groups |
| `grouped-random` | JSON with random strings shared within a group |
| `B-limit` | `B` with a memory limit proportional to record count |

With no names the tool runs the first two rows. See
[the scenario definitions](counters.rs) for sizes. Except for `clustered`,
the tool shuffles the load and updates half the keys. It flushes the active
tail, waits for runnable work and checks sampled gets, multi-gets and full
scans against generated values. `--write-only` stops after the drain.

### Checking a wave catalog

Stop writers before comparing the `wave_state` rows. The tool takes several
samples, so a concurrent change can affect part of a row.

- `drained` requires a running, idle pool, no frozen tables and no waiting
  files. An active table alone would not prevent this flag.
- `tidy` also requires at most one packed stripe per keyspace and no
  pending final folds, including dictionary rewrites.
- `--settle` requests early folds and measures again. Check both flags.
  A memory limit can leave work parked even after the wait returns.

For a diagnostic harness follow [the example](counters.rs). Call `flush`,
then `wait_for_compaction`. To advance future fold deadlines, call
`diagnostics::advance_folds` until it returns `false` and wait again.
The hidden `diagnostics` feature is outside the stable API.

### Comparing work

Compare the same scenario, options and drain state. Divide `blocks_encoded`
and `raw_bytes_compressed` in `build` by `live_keys` before settling. Reused
blocks are separate. `work` breaks down the cost by destination. `stripe`
labels waiting data `waiting` and aligns the oldest packed stripe to the
last slot (`-bottom`). `reads` includes decode and scan work. For `B-limit`
check `limit` for final charges and writer wait time.

### Other probes

`--tree` runs alone and counts node visits, comparisons and arena reads
during loads, lookups, overwrites and item prefix scans.
`--read-shapes` measures point gets with 0%, 50% and 100% misses (filter
probes, false positives, decoded bytes per miss and per-stripe block decodes),
absent-prefix scans, and short scans of 1, 5 and 10 records with per-stripe
block and decoded-byte breakdowns.
`--shared-writes` runs alone and counts selected shared writes on the
calling thread for puts, batches, gets and scans. See
[what the counters include](../src/engine/shared_writes.rs).
`--worst` samples reads and memory during a burst of updates. The probe
rows, `--read-shapes` and `--worst` require one keyspace.

With `tools-memory` on Linux, `--memtable VALUE_LEN` fills one table and
reports live Rust heap per entry beyond the key and value. Set key length
with `--memtable-key KEY_LEN` (default 16).

### Settings

On Linux, add `--features diagnostics,tools-memory` to count current and peak
Rust allocation bytes and sample `/proc/self/status` plus engine memory
components every second and at phase ends. Run one named scenario per process.
Native Zstandard allocations are outside the Rust counter. `--threads COUNT`
sets the worker count. The tool starts one worker unless you give a count
or select the engine setting with `--threads default`.
`TESSERA_COUNTERS_MEMTABLE_MIB` sets `Options::memtable_size` in MiB for
every scenario and variant. `TESSERA_COUNTERS_BLOCK_BYTES`,
`TESSERA_COUNTERS_RECORD_CACHE_BYTES` and `TESSERA_COUNTERS_BLOCK_CACHE_BYTES`
set the block target and each cache capacity in bytes for these scenarios.
Use the same settings on both sides of a comparison.
`--compression zstd|fast-decode|uncompressed` sets `Options::compression`. The `config` line records it.
