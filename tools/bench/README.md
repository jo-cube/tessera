# Benchmarks

Use `tools/bench/run.sh` to build just the selected binaries. The synthetic
suite uses macOS process counters. Operation-log replay also runs on Linux.
Both default to Tessera. Run one benchmark at a time. For a short run on macOS use

```sh
TESSERA_BENCH_SCALE=128 tools/bench/run.sh --dataset C --case load,reads,scan
```

Results go in a fresh folder under `target/bench/` or the directory named
by `TESSERA_BENCH_OUT`. Keep environment files local.

Only comparisons require Homebrew LZ4 and Zstandard, plus RocksDB 11.13.2
built with `make static_lib DEBUG_LEVEL=0 PORTABLE=1 USE_RTTI=1` under
`~/.cache/tessera-bench/rocksdb-11.13.2/`. On macOS select
`--engine tessera,r-small,r-large` or, for replay, `--engine tessera,rocksdb`.
The wrapper mounts a temporary APFS RAM disk at `/Volumes/tessbench` for
RocksDB and detaches it on exit.

Cases are `load,update,reads,scan,bulk` (default) and `reader_scale,writer_scale,zipf,items,layers`
by request. Read cases load and update first. Datasets are `A,B` by default,
plus `C` for small records. Tessera runs in memory. Each child process has a
300-second deadline and a memory guard of 8 GiB RSS plus used RAM-disk bytes
for the regular suite.

## Real operation-log replay

The `replay` case runs Tessera using Rust, Python 3 and the `zstd`
CLI. The portable runner needs neither RocksDB nor a RAM disk. For example

```sh
TESSERA_BENCH_OPLOG="$OPLOG" tools/bench/run.sh --case replay --oracle
tools/bench/run.sh --case replay --oplog "$OPLOG" --threads 1,4 \
  --partition plain,partitioned --memory off,tight --reps 3 --rules "$RULES"
TESSERA_BENCH_SCALE=32 tools/bench/run.sh --case replay --oplog "$OPLOG" \
  --memory off --reps 1 --oracle
```

The input is a zstd-compressed version-1 `TSOPLOG1` operation log: an 8-byte
magic, a little-endian u32 JSON-header length, that header, then records
`op:u8, keyspace:u8, flags:u8, key_len:u32, value_len:u32`, optional u64
timestamp when flags bit 0 is set, and key/value bytes. Operations are end,
put, delete, read-then-put of the supplied result, and get (0 through 4).
The end record carries an 8-byte preceding-record count; truncation, unknown
flags and trailing bytes are rejected. The header supplies format/version,
workload, variant and keyspace names. Timestamps are metadata: replay is
closed-loop and does not reproduce original pacing or cross-key transactions.

Repeat `--oplog` to run several workloads. Each is decompressed and hashed
once to identify the input. Each child then reads a fresh decompression
stream directly into one buffer before timing. No raw file is staged. A fixed FNV-1a hash of keyspace and key assigns every
operation for a key to one writer; its complete history stays in file order.
Different keys may run ahead independently, including across time windows.
The decompressed log and operation queues stay in RAM; the oracle adds a
final-state map. Provision memory for this input baseline as well as the store.
Scale selects whole key histories by hash.
`TESSERA_BENCH_REPLAY_CYCLES` (default 1) repeats each writer's complete
history without duplicating input in memory. This is a storage stress horizon:
timestamps wrap, and keys can advance across cycles independently. Since
read-then-put uses the supplied value, the final oracle stays the same.
Use single-cycle results for source-log replay and label repeated horizons
separately when investigating whether run growth and memory flatten.
For Tessera, `--oracle` builds a sequential reference before timing, then checks every
written/deleted key and the total live-key count after draining. RocksDB
has no oracle. For each cell check `identity.json`, the options, then
`settled_tidy` and compaction work before attributing a size difference
to compression. Background publication can change file boundaries even
with one writer.

Plain sets `Options::partition_key` to `prefix:0`, which routes every key to
one partition; partitioned uses `whole` unless `--rules` supplies a JSON object
mapping workload names to a rule: `whole`, `prefix:N` or `until:BYTE` (decimal
byte; `Segments` routing on that byte with `count: 1`). Choose prefixes for the application's access pattern; a low-cardinality
prefix can concentrate work. See [configuration](#configuration) for replay overrides.
For each partition configuration, tight first calibrates with one unlimited
writer, then fixes `memory_limit` to ceil(1.5 × drained stored bytes), with
the public minimum of 2 MiB. Refusals remain failed cells; limits never rise
in response. The default is one plain, unlimited writer for one pass.
Additional replicates alternate forward and reverse order. Calibration
is excluded from replicate statistics. `--timeout` bounds each child (seconds).
`TESSERA_BENCH_REPLAY_LIMIT` fixes the tight limit in bytes without calibration;
use the same value on both sides when comparing builds at a fixed budget.
The limit also affects the engine's automatic partition count; see the
[engine options](../../docs/options.md). Compare both the rules and the limit.

Each cell runs in a fresh process. `TESSERA_BENCH_OUT` selects a fresh output
directory. JSON records input SHA-256, full header, commit, core count,
threads, rules, limit, run windows and completion status; CSV records actual
options, write-window and drain-inclusive throughput (excluding the subsequent
stability wait), write p50/p99/p99.9/max, longest write-call stall,
summed write-call wall time, diagnostic wait causes and state-lock counts
and acquisition times. Write latency includes the read in read-then-put;
write-call wall and stall exclude that read. One-second samples include
completed operations, interval throughput, run count, maximum waiting rows, charged
memory, stored bytes and Rust heap through replay and drain. Progress updates
once per 1,024 operations per writer; final totals are exact. Drain flushes
and waits for runnable work. The replay then samples until run and memtable
and build accounting hold still with idle workers for seven seconds or
sixty seconds elapse. `stored`
records the size at that point. A stable interval can precede a final fold.

Metrics prefixed with `accepted_`, `drain_` and `settled_` describe the end of
writes, explicit drain and end of sampling. They include the worker state,
file counts, `max_waiting_rows`, `waiting_files`, `max_stripes`, stored run
bytes and cumulative input, encoding and frame reuse counters. A worker
can publish between observations. Check `drained`, `pending_folds` and
`tidy` at each phase as described in
[Checking a wave catalog](../../docs/guide.md#checking-a-wave-catalog).
`dictionary_trainings` and `dictionary_adoptions` count the
training attempts that compared a candidate, and those that adopted it, up to
that point.

With
`TESSERA_BENCH_REPLAY_READS=1`, `TESSERA_BENCH_REPLAY_SHORT_SCANS=1` probes
points and ten-record range scans. `TESSERA_BENCH_REPLAY_STEADY=1` repeats
these probes beside replacements of sampled live values at a fixed offered
rate, bounded in records and bytes. `TESSERA_BENCH_REPLAY_MEMTABLE_MIB` scales
the active table budget. CPU is reported through the explicit drain and
again after stability; `prepare_cpu_s` measures the input indexing work.

Heap uses the existing counters tool's counting allocator: requested live
Rust allocations relative to input/oracle/queues/histograms prepared before
opening the engine. It excludes native Zstd allocations, allocator metadata
and retained free pages, and adds allocator counter traffic. `peak_rust_heap` records the allocator high-water mark from opening the
engine through settlement; the one-second samples are also retained. Diagnostics add clocks and counter
traffic; state sampling takes engine locks. Wait counters measure summed
writer waits, not total admission time or time spent in each admission state.
Do not add overlapping waits or interpret lock acquisition time as hold time.
`results.csv` also exports non-calibration metrics in the regular A/B format,
with the input hash in the dataset identity. With `ab.py`, pass replay
`--reps 1` after `--` and let the outer harness interleave the replicates.

Settled rows also split the footprint: `rss` (resident set growth since
before the engine opened), the engine's accounting (`held`, `memtable`,
`pool_reserve`, `chunk_bytes_held`, `index_bytes`, `filter_bytes`,
`directory` and others), one `stripe` line per [slot](../README.md) (runs, records, raw,
frames, dictionaries, index, filters, footer, physical metadata, blocks)
and the live logical data from a full scan (`live_keys`, `live_key_bytes`,
`live_value_bytes`). The one-second series adds memtable, held and RSS
columns.

`phase_stripe` lines give the same split at each of the points above, and
`space` lines the live keys, key bytes and value bytes of each keyspace.
These variables add measurements that need no clock:

- `TESSERA_BENCH_REPLAY_TIDY=1` advances the folds until none is left if the
  settled store is not `tidy`, and reports that state with a `tidied_` prefix.
  The footprint, the reads and everything below then describe the tidy store.
- `TESSERA_BENCH_REPLAY_COUNTS=1` makes one pass over 20,000 sampled live
  keys: `counted` lines give the blocks and decoded bytes of a hit and of a
  scan of ten records, by keyspace.
- `TESSERA_BENCH_REPLAY_SPLIT=1` decodes sampled frames of the oldest stripe
  and charges every stored bit to the part of the block it produces: header
  and restarts, record lengths, key bytes or values. A sequence belongs to the
  part its copy starts in; copies from the block (`near`) and from the
  dictionary (`far`) are kept apart. Table descriptions are shared out by the
  bits coded with them. The decoder checks every frame against its block.
  `class` lines give frames, records, decoded and stored bytes of blocks whose
  keys are coded apart, of whole blocks, and of whole blocks under 4 records,
  then how many of the frames come right after a block of at least 4 records.
- `TESSERA_BENCH_REPLAY_DUMP=DIR` writes the live records of each keyspace in
  key order as separate files: values, keys, front-coded keys, their lengths
  and, for fixed widths, values by byte position. Compress them whole for a
  floor. They are uncompressed, so point it at a RAM disk.

`--engine rocksdb` (or `tessera,rocksdb`) replays the same oplog into
RocksDB through the regular harness's adapter, so it needs the RocksDB build
above and runs on a RAM disk, which `run.sh` attaches (4 GiB, or
`TESSERA_BENCH_DISK_GIB`). RocksDB runs one writer
without a limit and with one column family per keyspace, using
Zstandard at strength 3 throughout with a trained
dictionary (`TESSERA_BENCH_ROCKS_DICT`, default 64 KiB), 10-bit Bloom
filters except at the bottom, index and filters held in table readers,
no block cache, 64 MiB write buffers. `TESSERA_BENCH_ROCKS_BLOCK` sets its
raw block size (default 16 KiB).
After draining it waits the same 7 seconds and reports SST, data, index,
filter, raw and uncompressed bytes, table-reader memory, RSS, native heap
and physical footprint growth; `TESSERA_BENCH_ROCKS_FULL=1` then compacts
the entire range and reports the same with a `full_` prefix.
`rocksdb_files_at_level_0` comes from RocksDB's own file count.

## A/B comparisons

Run six interleaved rounds on macOS. Pass two or three checkouts or
revisions. Use `--control` in place of a third version to repeat the base
in every round. A difference must then clear both base samples, and the
two base samples must agree. Comparing a checkout to itself with identical
settings reports the noise floor. For example

```sh
TESSERA_BENCH_SCALE=128 tools/bench/ab.py dev . --control -- --case load,reads --dataset C
tools/bench/ab.py dev dev --variant-env TESSERA_BENCH_COMPRESSION=fast-decode -- --dataset C
tools/bench/ab.py --report "$RESULTS"
```

Revisions get temporary detached worktrees. Each side must support
`TESSERA_BENCH_OUT`. All sides inherit the environment and arguments
after `--`. Use `--base-env`, `--variant-env` or `--third-env` to vary settings.
Set `--reps N` before `--` for N rounds. Pairs alternate order. Triples
use all six orders in turn. Each run uses `caffeinate -i`. Failures, sleep
or wake events exclude a whole round, and a change of power source or
low-power mode invalidates the session. Check the exit status and exclusions.

Each metric contributes one median per side per complete round. For a
timing verdict insist on six such rounds. Work and size need at least two.
Always inspect the ranges, generation time and any noisy rows.

| class | difference that counts |
|---|---|
| timings, CPU, rates | medians outside each other's ranges, ≥ 3% apart and > 3× the larger CoV |
| work: write amplification, bytes per logical byte, compaction, flush, checkpoint and decoded bytes, probes, locks per op | medians outside each other's ranges, ≥ 10% apart |
| settled heap / stored bytes / peak heap | the same, ≥ 2% / ≥ 1% / ≥ 10% |

Rates are higher-is-better; everything else is lower-is-better. A verdict is
`better`, `worse`, `no signal` or `too few runs`. A CoV above 5% is
marked noisy. Maxima, longest stalls and setup times are shown without
a verdict. Investigate suspected tail changes in a separate longer run.

Results go to `target/ab/<timestamp>/`: each run's directory and log,
`meta.json` (command, commits, env sets, run windows and exclusions),
`ab.csv` (one row per metric and pair with medians, ranges, CoVs, delta, class, verdict)
and `ab.md`, the table with differences first. `--report DIR` rebuilds
`ab.csv` and `ab.md` from a copied directory.

## Workloads and accounting

Dataset A is 1 GiB of grouped JSON; B is 512 MiB of weak-locality JSON; C is
512 MiB of small records (20-byte structured keys, ~52-byte compact JSON
values, 64 keys per 8-byte group prefix). All are generated before timing.
Regular workloads use shuffled 256-record write batches, 50% updates and 2%
deletes, a 220k-key point-read set with 20k misses, multi-get batches of
100 random or adjacent keys, 20k prefix scans per case, and 64 MiB sorted bulk
batches: Tessera writes each as one `WriteBatch`, which it builds into runs
outside its lock, and RocksDB ingests each as an SST file. Four-thread point
reads and random multi-get cycle through the query set in 600 ms windows,
starting after all readers warm up. Write amplification includes drains. Load and update report batch latency separately from
the maintenance drain.

The regular Tessera drain flushes active tables and waits for runnable
work. Set `TESSERA_BENCH_QUIET_MS` to leave the active tail in place at
drain and sample again after a delay. The extra sample waits for idle
workers and no frozen tables. Future folds can still be pending. Use the
same delay on both sides. The `load_quiet` and `update_quiet` rows report
stored bytes, heap, peak heap during the wait, and CPU and compaction
bytes since drain. The timed load and update rows exclude this wait.

`TESSERA_BENCH_STRIPE_DIAG=1` adds active and frozen byte charges and
`stripe_{i}_*` metrics. Slot 0 holds waiting data. Packed stripes end at
`bottom_stripe_index`, aligned as in the [counters tool](../README.md).
Stored bytes exclude filters, reported separately. `max_waiting_rows`
describes a sample and `peak_waiting_rows` records a high-water mark.

Additional selectable cases:

- `reader_scale`: one and four threads, measuring latest-state `Reader` and (on Tessera)
  `Snapshot` readers over uniform and scrambled Zipfian (θ = 0.99) lookups,
  both read-only and with one background writer offering 20k records/s in
  256-record batches. Every read is checked against the oracle.
- `writer_scale` visits every key once on a fresh Tessera store at one,
  two and four writers. Compare direct puts, atomic batches of 1, 16 or
  256 records and `write_each` batches of 16. Each thread takes every
  Nth key. `write_cpu_s` and `write_wall_s` end before the explicit
  drain. The total includes it. Use `TESSERA_BENCH_MEMORY_MIB` to cap
  memory for synthetic Tessera stores opened with the suite options.
- `layers` pins snapshots of the same keys in the active table, waiting
  files and packed files. Compare a point read, 100-key batch, first row,
  full prefix and bounded range at one and four threads. This fixed probe
  uses its own partitioning and table size, independent of suite settings. It runs once for
  Tessera under the first dataset label, with a 175 ms window per row.
- `items` runs in its own child, once per engine under the first dataset
  label, even when selected with other cases. It runs
  point gets, all-item scans and each populated size bin at one and four threads for 650 ms,
  reporting decoded blocks per operation and shared cache probes on Tessera.
  `TESSERA_BENCH_ITEMS` items (default 8,192, divided by
  `TESSERA_BENCH_SCALE`) of 100 to 2,000 records, uniform by item, keyed
  `<item:8 hex>/<location:8 hex>` with 19-byte values. Every record is
  generated from its item and index. Use `generate_queries_us` for the
  cost of preparing the fixed point query sample. The load
  writes items in shuffled order, each item's records together, in 256-record
  batches, then drains. Choose `TESSERA_BENCH_ITEM_RULE=hashed` (default),
  `until` (route and filter by the first slash) or `filter` (filter only).

- `zipf`: scrambled Zipfian (θ = 0.99) point gets (1 and 4 threads, 10%
  misses) and 4-thread read/update mixes at 95/5 and 50/50 read/write ratios
  with live and post-drain oracle checks. Each mix runs 16 operations per
  live key, shared by the threads, rather than a fixed time, so faster code
  leaves no more writes for the next mix.
Tessera uses one keyspace per store and reads through one `Reader` per thread. RocksDB disables WAL and syncs, uses four
background jobs, dynamic compaction targets, two 64 MiB write buffers,
LZ4 above the bottom, Zstandard at the bottom, 16 KiB blocks and Bloom filters.
`r-small` has a 128 MiB block cache; `r-large` uses 1.25 times the raw dataset.

Memory is live allocated heap relative to the measurement taken after input
generation and before opening the engine. RSS and physical footprint are also
recorded; RocksDB includes used RAM-disk bytes. Write amplification is flush
plus compaction output divided by flush output. Correctness gates check 20k
sampled keys and 200 group scans after each load and update.

The result CSV samples `engine_footprint_mib` before asking the allocator to
return free pages and `engine_footprint_relieved_mib` immediately afterward.
Both use the same pre-engine footprint reference and RAM-disk adjustment.
The native adapter requests relief with `malloc_zone_pressure_relief` on macOS.
Relief can affect later samples in the
same process.

## Configuration

`TESSERA_BENCH_SCALE` divides dataset sizes; `TESSERA_BENCH_DISK_GIB` sets
RAM-disk capacity.
`TESSERA_BENCH_BACKGROUND_THREADS` sets the worker count for both
Tessera runners. Set `Options::memtable_size` in MiB with
`TESSERA_BENCH_MEMTABLE_MIB` for regular cases and
`TESSERA_BENCH_REPLAY_MEMTABLE_MIB` for replay. Use the same
value on both sides of a comparison.
`TESSERA_BENCH_COMPRESSION=zstd|fast-decode|uncompressed` sets
`Options::compression` (`Zstd`, the default; `ZstdFastDecode`;
`Uncompressed`) for regular cases. `environment.txt` records it.
`TESSERA_BENCH_BLOCK_CACHE_MIB` sets `Options::block_cache_size` in MiB
(default zero) for Tessera stores and Tessera replay.
`TESSERA_BENCH_RECORD_CACHE_MIB` sets `Options::record_cache_size` in MiB for regular cases
(default off).
