# macOS comparison harness

This macOS-specific tool compares Tessera with RocksDB using APFS RAM disks,
Mach memory counters, Homebrew libraries and a C++ adapter. It measures load,
updates, point reads, multi-get, scans, mixed reader/writer work and sorted
bulk loading. It also checks sampled reads and scans against an input oracle.

## Build and run

Install Homebrew LZ4 and Zstandard. Build RocksDB 11.13.2 from tag `v11.13.2`
with `make static_lib DEBUG_LEVEL=0 PORTABLE=1 USE_RTTI=1` and place its source
and static library in `~/.cache/tessera-bench/rocksdb-11.13.2/`.

Build without running measurements:

```sh
ROCKSDB_DIR="$HOME/.cache/tessera-bench/rocksdb-11.13.2" \
  cargo build --locked --release --manifest-path tools/bench/Cargo.toml
```

`tools/bench/run.sh` builds and runs the regular suite. It creates a 4 GiB
APFS RAM disk at `/Volumes/tessbench` and detaches it on exit. Results go to
`target/bench/<date>-<sha>/`, which git ignores: `results.csv`, `summary.md`,
`environment.txt` and RocksDB OPTIONS files. Filtered runs include a time
suffix. `environment.txt` records the host's hardware and toolchain; keep it
local and out of commits.

```sh
tools/bench/run.sh --dataset B --engine tessera,r-small --case update
TESSERA_BENCH_SCALE=32 tools/bench/run.sh --engine tessera
```

Cases are `load,update,reads,scan,mixed,bulk` (default selection), plus
`update_heavy`, `reader_scale`, `writer_scale`, `zipf`, `scan_write`,
`stream_state`, `view`, `items` and `items_levels` when named via `--case`. Datasets
are `A`, `B` (default) and `C` (small records, via `--dataset A,B,C`). Read
cases (`reads`, `scan`, `mixed`, `reader_scale`, `zipf`) prepare the load and
updated state first; `writer_scale` opens a fresh store per configuration.
Tessera-only selections skip RAM-disk setup unless they include
`stream_state` or `view`. Each child process has a
300-second deadline and a memory guard of 8 GiB RSS plus used RAM-disk bytes
for the regular suite.

## Real operation-log replay

The default `replay` case runs Tessera using Rust, Python 3 and the `zstd`
CLI. The portable runner needs neither RocksDB nor a RAM disk. For example

```sh
TESSERA_BENCH_OPLOG="$OPLOG" tools/bench/run.sh --case replay --oracle
tools/bench/run.sh --case replay --oplog "$OPLOG" --threads 1,4 \
  --partition plain,partitioned --memory off,tight --reps 3 --rules "$RULES"
TESSERA_BENCH_SCALE=32 tools/bench/run.sh --case replay --oplog "$OPLOG" \
  --memory off --reps 1 --oracle --delete-probe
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
before measurement. A fixed FNV-1a hash of keyspace and key assigns every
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
`--oracle` builds a sequential reference before timing, then checks every
written/deleted key and the total live-key count after draining.

Plain sets `Options::partition_key` to `prefix:0`, which routes every key to
one partition; partitioned uses `whole` unless `--rules` supplies a JSON object
mapping workload names to a rule: `whole`, `prefix:N` or `until:BYTE` (decimal
byte; `Segments` routing on that byte with `count: 1`). Choose prefixes for the application's access pattern; a low-cardinality
prefix can concentrate work. See [configuration](#configuration) for replay overrides.
For each partition configuration, tight first calibrates with one unlimited
writer, then fixes `memory_limit` to ceil(1.5 × drained stored bytes), with
the public minimum of 2 MiB. Refusals remain failed cells; limits never rise
in response. Default cells use 1/4 writers, both partition and memory modes,
and three replicates in alternating forward/reverse cell order. Calibration
is excluded from replicate statistics. `--timeout` bounds each child (seconds).
`TESSERA_BENCH_REPLAY_LIMIT` fixes the tight limit in bytes after calibration;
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

Use `--reference-binary` to interleave a second Tessera replay executable. With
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
`--delete-probe` separately fills a minimal admission budget with live data
and records whether deleting an existing key succeeds at refusal.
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
columns. On macOS, `TESSERA_BENCH_REPLAY_VMMAP=1` also prints the
process's `vmmap --summary` before the engine opens and at the settled point
(`vmmap,base,...` and `vmmap,settled,...` lines): each malloc zone's
resident, dirty, allocated and fragmented bytes, rounded by `vmmap`; and
`footprint -f bytes` (`footprint,...` lines): the physical footprint by
category in exact bytes.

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
- `TESSERA_BENCH_REPLAY_UNLINK=1` deletes the staged oplog once it is in
  memory. Use it with one cell per workload.

`--engine rocksdb` (or `tessera,rocksdb`) replays the same oplog into
RocksDB through the regular harness's adapter, so it needs the RocksDB build
above and runs on a RAM disk, which `run.sh` attaches (4 GiB, or
`TESSERA_BENCH_DISK_GIB`); the decompressed oplog is staged there too, as it
is for any replay given `TESSERA_BENCH_DISK_GIB`. RocksDB runs one writer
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

`tools/bench/ab.py` runs two sides of a comparison as interleaved replicates
and judges each metric by fixed rules. It never tunes or reruns on its own.

```sh
TESSERA_BENCH_SCALE=32 tools/bench/ab.py dev my-branch -- --case load,reads --dataset C --engine tessera
tools/bench/ab.py dev dev --variant-env TESSERA_BENCH_COMPRESSION=fast-decode -- --dataset C --engine tessera
tools/bench/ab.py --report target/ab/<timestamp>
```

A side is a commit-ish, checked out as a detached worktree under `target/ab/`
and removed at the end, or the path of an existing checkout. Equal commits
share one worktree, so `BASE` may equal `VARIANT`: that gives a noise floor,
or with `--base-env` and `--variant-env` a comparison of settings on one
commit. A worktree whose `run.sh` lacks `TESSERA_BENCH_OUT` gets this
checkout's `run.sh`. Arguments after `--` go to every `run.sh` call, and
variables already set, such as `TESSERA_BENCH_SCALE`, reach both sides.

`--reps N` (default 3) runs N pairs, alternating which side goes first
(ABBA...), each under `caffeinate -i` in its own `TESSERA_BENCH_OUT`. A run
that fails, or that overlaps a sleep or wake entry in `pmset -g log`, is
excluded. Each numeric `(dataset, engine, case, metric)` row gets a class
from its name (the `CLASSES` table at the top of the script) and a verdict:

| class | difference that counts |
|---|---|
| timings, CPU, rates | medians outside each other's ranges, ≥ 3% apart and > 3× the larger CoV |
| work: write amplification, bytes per logical byte, compaction, flush, checkpoint and decoded bytes, probes, locks per op | medians outside each other's ranges, ≥ 10% apart |
| settled heap / stored bytes / peak heap | the same, ≥ 2% / ≥ 1% / ≥ 10% |

Rates are higher-is-better; everything else is lower-is-better. A verdict is
`better`, `worse` or `same`, marked `noisy` when either side's CoV exceeds
5%. Metrics outside every class, such as counts, RSS and footprint, are
listed with their medians and no verdict. A side left with fewer than two
runs gets `too few runs`.

Results go to `target/ab/<timestamp>/`: each run's directory and log,
`meta.json` (command, commits, env sets, run windows and exclusions),
`ab.csv` (one row per metric: medians, ranges, CoVs, delta, class, verdict)
and `ab.md`, the table with differences first. `--report DIR` rebuilds
`ab.csv` and `ab.md` from a copied directory.

## Workloads and accounting

Dataset A is 1 GiB of grouped JSON; B is 512 MiB of weak-locality JSON; C is
512 MiB of small records (20-byte structured keys, ~52-byte compact JSON
values, 64 keys per 8-byte group prefix). All are generated before timing.
Regular workloads use shuffled 256-record write batches, 50% updates and 2%
deletes, a 220k-key point-read set with 10% misses, multi-get batches of
100 random or adjacent keys, 20k prefix scans per case, and 64 MiB sorted bulk
batches: Tessera writes each as one `WriteBatch`, which it builds into runs
outside its lock, and RocksDB ingests each as an SST file. Four-thread point
reads and random multi-get cycle through the query set in 1.5 s windows,
starting after all readers warm up. Mixed work reports p99 and maximum
writer batch latency and offers
writes at 70% of Tessera's update rate (or the selected engine's rate when
Tessera is absent). Set `TESSERA_BENCH_MIXED_RATE` to a common rate in
records per second when comparing builds at the same writer load. Write
amplification includes maintenance drains. `r-large`
skips bulk and mixed. Load and update report batch latency separately from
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

- `update_heavy`: three shuffled passes over every loaded key in 256-record
  batches, without drains between passes. Prepared updates are used where
  available on the first and third pass, original values on the second.
  Reports write-window and drain-inclusive timing, CPU per record, stored
  write amplification and exact compaction bytes, writer memory and flush
  waits, and live heap sampled every 10 ms through the drain and quiet wait.
  Quiet rows include final heap, stored bytes and physical footprint;
  `update_heavy_settled` includes quiet maintenance in write amplification.
- `reader_scale`: 1, 2, 4, 8 reader threads (plus `maxt` at available
  parallelism when larger), measuring latest-state `Reader` and (on Tessera)
  `Snapshot` readers over uniform and scrambled Zipfian (θ = 0.99) lookups,
  both read-only and with one background writer offering 20k records/s in
  256-record batches. Every read is checked against the oracle.
- `writer_scale`: 1, 2, 4, 8 writer threads across batch sizes 1, 16 and 256
  records, on both disjoint per-thread key ranges and an overlapping 4,096-key
  pool, with post-drain oracle checks. On Tessera it also reports the flush
  and compaction workers' busy time (`flush_busy_s`, `merge_busy_s`).
  `TESSERA_BENCH_WRITE_EACH` writes through `Engine::write_each` instead of
  `Engine::write`; `TESSERA_BENCH_WRITER_THREADS` (such as `1,2,3,4`) sets the
  writer counts; `TESSERA_BENCH_WRITER_RECORDS` (one count, or `case=count`
  entries) stops each case at a fixed record count instead of after 1.5 s.
- `scan_write` (`--engine tessera` only): 1 and 4 writer threads with as
  many prefix-scan threads, for 1.5 s on a fresh store holding the scan
  groups, whose keyspace is hashed by whole key so every scan covers every
  partition. Writers overwrite single records; every scan must return its
  whole group. Reports `write_ops_s`, `scan_ops_s` and both latencies.
  `TESSERA_BENCH_SCAN_RATE` paces each scanner to that many scans per second.
- `items` (alone, with one `--dataset` that only labels the rows): item to
  location scans. Set both `TESSERA_BENCH_ITEMS_MT` and
  `TESSERA_BENCH_ITEMS_SETTINGS` to stop after settled reads. This runs
  point gets, all-item scans and each size bin at one and four threads,
  reporting decoded blocks per operation and shared cache probes on Tessera.
  `TESSERA_BENCH_ITEMS` items (default 8,192, divided by
  `TESSERA_BENCH_SCALE`) of 100 to 2,000 records, uniform by item, keyed
  `<item:8 hex>/<location:8 hex>` with 19-byte values. Every record is
  generated from its item and index, so no input is held in memory. The load
  writes items in shuffled order, each item's records together, in 256-record
  batches, then drains; on Tessera it reports stored MiB and the held bytes
  beside them (filters, index heads, segment metadata). Scans of `<item>/` for
  items of 100–110, 495–505 and 1,990–2,000 records report latency and, on
  Tessera, blocks and decoded
  bytes per scan, decoded per returned byte, and runs decoded and blocks per
  stripe (block observer, outside the timed scans). Stored item ids are even;
  `miss_in` scans an absent odd id inside the key range and `miss_out` one
  above every key. Then one writer rewrites random whole items in phases:
  alone, beside a closed-loop scanner that keeps its `Reader` (`scan_hold`),
  beside one that drops it after every scan (`scan_release`, Tessera only),
  and alone again. Each phase writes a fixed amount, half the loaded records
  (`phase_records`), in a sequence of items fixed per phase, and the scanner
  runs until the writer is done: a faster writer finishes sooner but leaves
  no more behind for the next phase, and scans compare at equal write
  progress. The scanner cycles through the bins and `miss_out`. Rows
  report writer records/s, scan rate and latency per bin, and on Tessera
  blocks per scan per bin, and the frozen
  tables and waiting files sampled before every eighth scan, plus each
  phase's lock acquisitions and waits, writer waits and flushes.
  `TESSERA_BENCH_ITEM_RULE=hashed|until|filter` selects `WholeKey` with no
  prefix filter (default), `Segments { delim: b'/', count: 1 }` routing with
  the matching prefix filter (`until`), or `WholeKey` routing with the prefix
  filter only (`filter`). `TESSERA_BENCH_ITEM_MODES` lists
  the writer phases instead, in order; besides the above, on Tessera only:
  `snap_hold` and `snap_release`, scanners of the `miss_out` prefix only (a
  snapshot without block decodes), and `pin<ms>` (`pin` is `pin20`), which
  holds an engine snapshot replaced every `<ms>` milliseconds and reports
  the bytes writes copied while each was held (`pin0` replaces it
  continuously and reports nothing). Every phase counts writer
  batches and those that ran while the scanner or pinner held a view
  (`viewed_batches`, a lower bound; `viewed_batches_hi`, an upper one).
  `TESSERA_BENCH_ITEM_SAMPLE` sets the scanner's sampling interval (default
  8). Set it to 0 to skip the engine locks taken by sampling.
- `items_levels` runs alone with `--engine tessera` and one dataset label.
  It measures scans of item and item/location prefixes. Select the prefix
  filter with `TESSERA_BENCH_ITEM_RULE=none|segments1|segments2|upto2`
  (default `segments2`).
- `zipf`: scrambled Zipfian (θ = 0.99) point gets (1 and 4 threads, 10%
  misses) and 4-thread read/update mixes at 95/5 and 50/50 read/write ratios
  with live and post-drain oracle checks. Each mix runs 16 operations per
  live key, shared by the threads, rather than a fixed time, so faster code
  leaves no more writes for the next mix.
- `stream_state` (`--dataset C --engine tessera` only): stream-processing
  state with checkpoints, a simulated crash, reopen and replay. Each
  configuration runs in its own child on a fresh `Engine::open` directory on
  the RAM disk, removed afterwards. The load writes every record into the
  `state` keyspace (shuffled, 256 per batch), drains and commits a checkpoint
  at offset 0. The steady phase runs one event per record: a scrambled
  Zipfian (θ = 0.99) key, partitioned by key hash over T threads that each
  process their events in offset order. An event gets `state[k]`, adds one to
  `c` and a delta to `s` in its JSON, gets `win-<w>[k]` (16 bytes: count,
  sum) and writes both in one batch. Eight tumbling windows span the events;
  at each boundary all threads stop, one scans window `w - 2` in full,
  checks its summed counts and drops it. Checkpoints are aligned at the same
  kind of barrier and carry the global offset and each partition's position
  as metadata. Their cadence is counted in memtable charge (one plus key,
  value and `ENTRY_OVERHEAD` per put): `never`, `1x` or `8th` of
  `memtable_size`. The crash drops the engine half an interval after the last
  checkpoint that leaves room for one (`never`, or no interval fitting: one
  checkpoint after the last event, crash at once), after an in-memory drain.
  The reopen reads the offsets from `metadata()`, replays to the crash point
  and checks 20k sampled `state` values exactly, every window's summed counts
  and sums, and that dropped windows are gone. Event keys, deltas, partitions,
  the checkpoint schedule and the oracle are generated before the engine
  opens and before timing. Rows are `stream_state_t<T>_<cadence>`;
  `TESSERA_BENCH_SS_THREADS` and `TESSERA_BENCH_SS_CADENCE` (comma lists)
  select the matrix, by default T = 4 at all three cadences. Rows report
  event rate, CPU and latency, shared and exclusive state-lock
  acquisitions and the time from entry until each held the lock (two clock
  reads per acquisition), write groups, writer waits by cause, write amplification and flush and compaction bytes per
  logical byte (at the crash point and after the drain), stored bytes,
  memtable charge, peak live heap during events and during checkpoints,
  checkpoint bytes, runs, CPU and stall, per closed window scan time, drop
  latency, stall, stored bytes and heap, and reopen wall, CPU, peak heap,
  time to first get, replay time, oracle result and point gets per second
  on the reopened state for 1.5 s. `checkpoints-<row>.csv` lists every
  checkpoint.
- `view` (`--dataset A` or `B`, `--engine tessera` only): a materialized
  view with readers beside the writers, on the same checkpoint, crash and
  replay harness as `stream_state`. Keyspaces are `rows` (key to latest
  record), `index` (a one-byte bucket, the hash of the value mod 64, then
  the key, to an empty value) and `agg` (8-byte group to 24 bytes: live
  count, sum of value lengths, last offset). An event upserts or deletes
  one key: it gets the old row and the group's aggregate, then writes the
  row, the index delta (only when the bucket changes) and the aggregate in
  one batch. Writers own the groups that hash to their partition. The
  rebuild writes every record once in a shuffled order, 64 per batch with
  an in-batch aggregate overlay, so its old-row gets miss; it checkpoints
  at the selected cadence (except in the last half interval), drains and
  commits a checkpoint at offset 0. The steady phase runs one event per
  record in its own batch: scrambled Zipfian (θ = 0.99) keys, 2% deletes,
  otherwise the key's other prepared value where it has one. Readers run
  through the whole steady phase, checkpoints included, each with its own
  `Reader`: 80% `rows` gets (scrambled Zipfian with its own seed, 10%
  misses), 15% `agg` gets (uniform groups) and 5% `index` prefix scans of
  a bucket and group, capped at 100 entries. Reader latency is reported
  separately for operations that overlap a checkpoint. The oracle checks
  20k sampled `rows` keys, 200 sampled index scans against the expected
  rows and up to 2,000 group aggregates exactly, and the offsets in
  `metadata()`. Events, queries, partitions, the schedules and the oracle
  are generated before the engine opens. Rows are
  `view_w<W>r<R>_<cadence>`; `TESSERA_BENCH_VIEW_THREADS` (writers x
  readers, for example `1x4,4x4`) and `TESSERA_BENCH_VIEW_CADENCE` select
  the matrix, by default `1x4` at all three cadences. Set
  `TESSERA_BENCH_VIEW_READ_RATE` to a positive total reads/s across the
  readers to pace them on a fixed schedule with one millisecond of
  lookahead; older slots are discarded after stalls. Unset means
  closed-loop. Pacing sleeps for at least one millisecond; get CPU
  excludes CPU spent in those waits, and total reader CPU includes it. Beyond the
  `stream_state` event, checkpoint and recovery rows, it reports rebuild
  wall time, CPU, write amplification and checkpoints, reader operations
  per second and thread CPU per read, state-lock acquisitions and waits
  per read (counted over writers and readers together), get and scan p99
  inside and outside checkpoints, decoded bytes per reader get and scan, and reads per second
  on the reopened view for 1.5 s. Event CPU excludes the readers' thread
  CPU.

Tessera uses default options and, outside `stream_state` and `view`, one keyspace,
and reads through one `Reader` per thread. RocksDB disables WAL and syncs, uses four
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
The native adapter requests relief with `malloc_zone_pressure_relief` on macOS
and `malloc_trim` on glibc Linux. The relieved row is omitted where the
allocator relief call is unavailable. Relief can affect later samples in the
same process.

## Configuration

`TESSERA_BENCH_SCALE` divides dataset sizes; `TESSERA_BENCH_DISK_GIB` sets
RAM-disk capacity, including for `stream_state` and `view`.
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
(unset: 0, no cache); `stream_state` and `view` rows then report the
cache's hit rate over the steady phase (`record_cache_hit_pct`) and its
charged MiB at the end of it (`record_cache_mib`).
