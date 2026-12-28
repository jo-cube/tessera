# Benchmarks

Run from the repository root. Use one benchmark at a time, with no
validation container running. The [synthetic suite](#workloads-and-accounting)
and [A/B driver](#ab-comparisons) use macOS tools. Tessera
[replay](#real-operation-log-replay) also runs on Linux.

```sh
tools/bench/run.sh --help
caffeinate -i env TESSERA_BENCH_SCALE=128 tools/bench/run.sh --dataset C --case load,reads,scan
```

[run.sh](run.sh) builds the requested drivers. Both suites default to
Tessera in memory. Results go to a new directory under `target/bench/`
or the unused path in `TESSERA_BENCH_OUT`. Keep logs, environment files
and input information local.

## Real operation-log replay

Set `OPLOG` to a compressed operation log. Install Python 3 and the
`zstd` command in addition to the Rust toolchain. For a correctness
check, start with one writer and the oracle.

```sh
tools/bench/run.sh --case replay --oplog "$OPLOG" --oracle
tools/bench/run.sh --case replay --oplog "$OPLOG" --threads 1,4 \
  --partition plain,partitioned --memory off,tight --reps 3
```

On macOS prefix each long command with `caffeinate -i`. Repeat `--oplog`
for more inputs or use `TESSERA_BENCH_OPLOG` for a single input.
[replay.py](replay.py) records the header, decompressed size and SHA-256
in `identity.json`. For each cell a fresh process reads another
decompression stream into RAM. Budget for the **entire decompressed log**,
queues and optional oracle as well as the engine. Scaling reduces the
operations selected after reading the log. Queues hold one 64-bit offset
per selected operation. Replay reads its header from RAM before starting
the operation timer, so the overall rate includes that work.

### Input and order

The [reader](replay/replay.rs) expects `TSOPLOG1`, a little-endian `u32`
header length and a JSON header of at most 1 MiB. Supply `format`
(`tessera-oplog`), `version` (1), `workload`, `variant` and `keyspaces`
(1 to 256 distinct [valid names](../../docs/guide.md#limits)).
Records use little-endian integers.

```text
op:u8 keyspace:u8 flags:u8 key_len:u32 value_len:u32
[timestamp:u64 if flags = 1] key bytes, value bytes
```

Use a zero-based keyspace index and flags 0 or 1. Operations are put
(1), delete (2), read then put the supplied value (3) and get (4).
Deletes and gets have no value bytes. Finish with op 0, zero keyspace,
flags and key length, and an eight-byte value containing the preceding
record count as a `u64`. Trailing bytes fail validation.

A hash of keyspace and key selects complete histories for
`TESSERA_BENCH_SCALE` and assigns each to one writer in file order.
Writers can advance independently. Timestamps do not pace them.
`TESSERA_BENCH_REPLAY_CYCLES` repeats each Tessera writer's queue
(default 1). Label repeated runs separately. `--oracle` builds a sequential
map before timing and checks the final values of all written and deleted
keys and the total live count. It does not check intermediate gets.

Set `TESSERA_BENCH_REPLAY_PACE_MB_S` to a positive integer to pace Tessera
replay in decimal MB/s. Leave it unset to run flat out. All writers share
one rate across cycles, counting each selected operation's key and value
once, including keys for gets and deletes. Writers wait before timing the
operation, using cumulative deadlines rounded down to milliseconds. A slow
writer can catch up. Overall throughput includes these waits. Write latency
and stall measurements exclude them.

### Matrix and outcomes

| Setting | Meaning for Tessera |
| --- | --- |
| `--threads` | Writer counts, default 1 |
| `--partition plain` (default) | `Prefix(0)` routes everything to one partition |
| `--partition partitioned` | Whole keys unless `--rules FILE` maps a workload to `whole`, `prefix:N` or `until:BYTE` (first delimiter, decimal byte) |
| `--memory off` (default) | No engine memory limit |
| `--memory tight` | One unlimited writer calibrates each partition rule. Use `max(2 MiB, ceil(1.5 × drained_stored))` or set `TESSERA_BENCH_REPLAY_LIMIT` in bytes to skip calibration |
| `--reps` | Passes through the matrix, default 1, reversing order each pass |
| `--timeout` | Seconds per child, default 1800 |

A limit can also change the [partition count](../../docs/options.md#partition-count).
Use the same explicit limit for comparisons at a fixed budget. Inspect
`limits.json`, the child CSV's actual options and each cell's JSON status.
Empty, refused, failed and timed-out cells can leave partial metrics.
Require a successful exit and `oracle_pass=1` when requesting the oracle.
Calibration stays out of `results.csv`.

### Reading a result

1. `accepted_` samples state after the writers join. `ops_s` covers replay.
   Write latency includes the get in op 3. `write_wall_ns` and
   `longest_writer_stall_ns` cover the write call alone. Wait counters
   sum across writers and can overlap. The `small_` metrics count write
   calls with at most 4 MiB of user key and value combined, measure their
   longest duration and count calls over 10 and 100 ms. These timers
   exclude the read in op 3.
2. `drain_` follows a flush and wait for runnable work. `drained_ops_s`
   includes that work. `drained_stored` measures run bytes at this point.
3. `settled_` state normally follows up to 60 one-second samples. `settle_stable`
   requires seven consecutive idle comparisons by default with unchanged run count,
   run bytes, memtable and build charges. Check [drained and tidy](../README.md#checking-a-wave-catalog)
   separately. A quiet interval can precede another fold.
4. `TESSERA_BENCH_REPLAY_TIDY=1` requests early folds if needed.
   Check `tidied_tidy` if present. Memory pressure can still park work.
   Final `stored`, heap, scans and optional probes then reflect this
   later state. Even `settled_cpu_s` includes the requested extra work.

Compare `phase_stripe` rows for file layout and `space` rows for live
data. The series samples progress and memory about once a second.
Writers update progress roughly every 1,024 operations and at exit.
`rust_heap` measures live requested Rust allocations above the prepared
input baseline. It excludes native Zstandard allocations and allocator
metadata. `peak_rust_heap` comes from the allocator counter and
`sampled_peak_rust_heap` from polling. The latter becomes `peak_heap_bytes`
in `results.csv`. See also [sizing a store](../../docs/performance.md#sizing-a-store).

Optional Tessera probes use the prefix `TESSERA_BENCH_REPLAY_`. Unset a
flag to disable it.

| Suffix | Probe |
| --- | --- |
| `BLOCK_BYTES=N` | Set the engine's block size in bytes. The `block_size` metric records the requested target |
| `QUIET_SECONDS=N` | Require 1 to 60 consecutive idle comparisons. Allow an initial sample before counting them |
| `SAMPLE_MS=N` | Poll reported memory every 1 to 1000 ms for `sampled_peak_used` (default 1000). The series remains about once a second |
| `LIVE=PATH` | Stream the final scan in keyspace and key order. Each row is a keyspace byte, little-endian `u32` key and value lengths, then their bytes |
| `COUNTS=1` | Blocks and decoded bytes for sampled hits and short scans by keyspace |
| `READS=1` | Timed gets and, with a matching scan rule, prefix scans. See `SCAN_SPECS` in [replay.py](replay.py) |
| `SHORT_SCANS=1` with `READS` | Single-thread gets and ten-record range scans |
| `STEADY=1` with `READS` | Read probes alongside updates to sampled keys |
| `SPLIT=1` | [Attribute sampled frame bits](replay/frames.rs) to headers, lengths, keys and values. Segment rows include dictionary length, fingerprint and block count |
| `BLOCKS=PATH` with `SPLIT` | Stream one CSV row per decoded block in the sampled segments, in order. Columns are segment number, layout flags, records, encoded value bytes before compression and total decoded bytes |
| `DUMP=DIR` | Write uncompressed live data to a dedicated RAM disk. Allow room for several representations |

Use a fresh path on a RAM disk or a named pipe with a reader for each
`LIVE` and `BLOCKS` stream. Each process truncates its output files.

## A/B comparisons

[ab.py](ab.py) accepts two or three revisions or checkout paths. Each
must support `TESSERA_BENCH_OUT`. Use `--control` in place of the third
revision to repeat the base in each round. A judgement then needs the
same direction against both bases and no signal between them.

```sh
TESSERA_BENCH_SCALE=128 tools/bench/ab.py dev . --control -- --case load,reads --dataset C
tools/bench/ab.py dev dev --variant-env TESSERA_BENCH_COMPRESSION=fast-decode -- --dataset C
tools/bench/ab.py --report "$RESULTS"
```

Arguments after `--` go to every run. Set `--base-env`, `--variant-env`
or `--third-env` before it. For replay leave the inner `--reps` at 1.
The outer `--reps` defaults to six rounds. Pairs alternate and triples
cycle through six orders. Revisions get temporary detached worktrees.
Each run uses `caffeinate -i`. A failed run stops the series. Incomplete
rounds and rounds with sleep or wake events are excluded. A detected
power source or low-power mode change invalidates the session.

Read `target/ab/<timestamp>/ab.md` alongside `meta.json` and `ab.csv`.
`--report DIR` regenerates both tables. Each complete round contributes
one median per side for each shared metric. Both medians across rounds
must lie outside the other side's range. The [classifier](ab.py) applies
these additional thresholds.

| Class | Minimum rounds | Minimum median difference |
| --- | --- | --- |
| Timing, CPU, rates | 6 | 3% and more than three times the larger coefficient of variation |
| Stored bytes | 2 | 1% |
| Settled heap | 2 | 2% |
| Work or peak heap | 2 | 10% |

Higher rates and lower costs count as improvements. Inspect the ranges,
input generation time and rows marked noisy (coefficient above 5%).
Maxima and longest stalls get no verdict.

## Workloads and accounting

The [synthetic driver](src/main.rs) defaults to datasets `A,B` and
`load,update,reads,scan,bulk`. Select subsets with `--dataset` and
`--case`. [Dataset A](src/data.rs) groups JSON by shared content, B has
weak locality and C uses small records. Each child has a 300-second
deadline and periodically checks RSS plus used RAM-disk bytes against
8 GiB. Leave headroom between samples.

- `load` shuffles records into batches of 256. `update` replaces half
  and deletes a further set. Both include the drain and check sampled
  keys and group scans. `reads` and `scan` use the updated store.
  `bulk` loads sorted batches separately.
- [reader_scale and zipf](src/scaling.rs) exercise concurrent reads and
  mixed traffic. `writer_scale` compares puts, atomic batches and
  `write_each` with one, two and four writers.
- `layers` pins views at different stages of publication and uses its own
  options. [items](src/items.rs) compares gets and scans by group size.
  Each runs separately under the first dataset label. `layers` and
  `writer_scale` require Tessera.

The regular [Tessera drain](src/store.rs) flushes active tables and waits
for runnable work. `TESSERA_BENCH_QUIET_MS` leaves the active tail to the
workers on load and update, then adds a delayed sample outside the timed
window. Compare the same `stored_bytes_state`. `TESSERA_BENCH_STRIPE_DIAG=1`
adds table charges and stripe details. `write_amp` divides combined flush
and compaction output by flush output. Heap and footprint use a baseline
from before opening. Asking the allocator for free pages before sampling
`engine_footprint_relieved_mib` can affect subsequent cases.

## Configuration

The following settings use the prefix `TESSERA_BENCH_`. They apply to
Tessera stores using the suite options.

| Suffix | Applies to |
| --- | --- |
| `SCALE` | Divides synthetic size targets or samples whole key histories in replay |
| `BACKGROUND_THREADS`, `BLOCK_CACHE_MIB` | Both suites |
| `MEMTABLE_MIB`, `MEMORY_MIB`, `RECORD_CACHE_MIB` | Synthetic suite |
| `COMPRESSION=zstd\|fast-decode\|uncompressed` | Synthetic suite |
| `ITEMS`, `ITEM_RULE=hashed\|until\|filter` | Item count and choice of routing and prefix filter for `items` |
| `REPLAY_MEMTABLE_MIB` | Replay |

For the optional macOS adapter see [build.rs](build.rs) and
[native.cc](native.cc). The wrapper expects the RocksDB 11.13.2 static
library and headers under `~/.cache/tessera-bench/rocksdb-11.13.2/` and
Homebrew LZ4 and Zstandard. Select `--engine tessera,r-small,r-large` for
synthetic runs or `--engine tessera,rocksdb` for replay. The wrapper
mounts a temporary APFS RAM disk at `/Volumes/tessbench` (4 GiB unless
`TESSERA_BENCH_DISK_GIB` is set) and detaches it on exit. The adapter adds
one single-writer, unlimited replay cell per pass without an oracle.
