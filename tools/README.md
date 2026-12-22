# Diagnostics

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
amplification and writer waits. [wave_state](../docs/guide.md#checking-a-wave-catalog)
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

Workload-shape flags: `--zipf` runs scrambled Zipfian gets at θ = 0.99 and
θ = 0.80, reporting decoded bytes, CRC bytes, filter probes and a block-reuse
curve (exact LRU stack distance and S3-FIFO hit rates for N ∈ {16, 64, 256,
1024, 4096} blocks alongside the decoded bytes those N blocks occupy), followed
by a scrambled Zipfian update phase (θ = 0.99) and re-measured reads.
`--read-shapes` measures point gets with 0%, 50% and 100% misses (filter
probes, false positives, decoded bytes per miss and per-stripe block decodes),
absent-prefix scans, and short scans of 1, 5 and 10 records with per-stripe
block and decoded-byte breakdowns. `--reuse` advances folds, then
prints work per get (blocks, decoded, CRC bytes, filter probes, per-stripe mean
raw block length) for uniform hits, uniform in-range misses, Zipfian hits
(θ = 0.99, 0.80) and Zipfian misses (absent keys drawn over a miss space as
large as the live set), and byte-capacity cache curves at 0.25, 1, 4, 16 and
64 MiB: LRU by byte-weighted stack distance and byte-weighted S3-FIFO, for a
whole-block cache charged decoded bytes, a record cache charged key + value +
64 B (also under 95/5 and 50/50 read/update mixes, where an update removes the
record) and a negative cache charged key + 64 B. Reuse streams are ten times
the 64 MiB record count long; the first half warms the caches.

`--shared-writes` runs alone: on one thread of an idle engine it prints, per
put, 8-key batch, memtable get, run get and 10-record scan, the mean writes to
memory other threads share (engine-wide atomics, lock words and reference
counts; per-partition ones; striped ones), as `diagnostics::shared_writes`
counts them. Each lock acquisition counts once. Fewer engine-wide writes per
operation is what lets an operation scale across cores.

`--segment-levels` also runs alone: on keys with two and five prefix levels it
compares no prefix filter, `Segments` and `SegmentsUpTo` by filter bits and
prefix hashes per record and, with two levels, by blocks decoded per absent
and present prefix scan.

`--write-only` stops after the drain, for profiling. `--worst` also measures reads and
memory during a bounded burst of random updates. `--memtable VALUE_LEN` (with `tools-memory`,
optional `--memtable-key KEY_LEN`, default 16) fills one memtable to its
budget with random keys and prints its live heap per entry beyond key and
value. `--keyspaces N` spreads the same records over N keyspaces, record `i` in
keyspace `i % N`, and checks every read in its keyspace; the probe rows,
`--read-shapes`, `--zipf`, `--reuse` and `--worst` need one keyspace.

The hidden `diagnostics` feature provides the counters. It is not part of the
stable API. The programs in [`examples/`](../examples) demonstrate the public
API: `basic`, `keyspaces`, `hot_reads`, `materialized_view` and `stream_state`.

The macOS [comparison harness](bench/README.md) measures Tessera and RocksDB.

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

## Zstandard entropy measurements

Run the isolated harness under validation limits, with scenario names from
the counters tool. The optional scale shift reduces each input for smoke runs.

```sh
scripts/validate.sh exec 1200 cargo run --locked --release \
  --manifest-path tools/entropy/Cargo.toml -- A B A-large small
```

The harness advances folds, then samples evenly spaced physical Zstandard
runs from the oldest packed stripes. It reconstructs the implied frame
headers and verifies decoded blocks. `V0` and `V1` decode the original
frames with dictionary bytes or prepared tables. `V2a` and `V2b` do the
same after finalizing new tables over the sampled dictionary content.
`V3` recompresses with raw literals. The experiment charges a dictionary per
sample, even when several runs share one in the engine.

Single-thread replays rotate variant order. Build and dictionary-load rows
use thread CPU time. Builds start with encoded raw blocks. `parity` counts
frames that differ on recompression. Differences are expected because the
builder can separate keys and values and use a prepared dictionary.

- `sample` gives sampled run, frame, raw-byte and record counts.
- `layout` gives frame and Zstandard block counts, then total, header,
  raw-block, RLE-block, literal-section and sequence-section bytes.
- `mode` gives each literal or sequence mode's section count and explicit
  table-description bytes. `reuse` counts frames with fresh Huffman or FSE
  descriptions and frames that reuse each type of table from the dictionary.
- `storage` gives frame bytes, dictionary bytes, resident DDict bytes,
  total and peak local CDict bytes including the content copy, and frames
  with fresh non-RLE descriptions.
- `timing` gives the repeat number, wall nanoseconds to decode the sample,
  thread CPU nanoseconds to build it, and the portions spent finalizing
  dictionaries and digesting DDicts.
- `proof` gives run counts sampled, spliced and accepted by zstd, followed
  by verified frames and the counts that reused dictionary Huffman or FSE
  tables.

## Cache policy traces

The counters example can export lookup inputs for an offline cache model. Run
`counters --cache-trace PATH.oplog.zst` through the validation runner. The input
uses the `TSOPLOG1` format from the replay harness. It replays mutations in file
order, explicitly flushes, settles the store, then walks every live key. Original
keyspace numbers are retained; names are local to the exporter.

The CSV stream contains:

- `phase,load|settled|mixed`: separates initial loading, the settled map, and
  the optional second mutation replay.
- `write,keyspace,key_hex,value_hash`: original mutation order, including deletes
  (value hash `0`).
- `publication,keyspace,generation,removed`: a publication and the
  semicolon-separated packed backing identities absent from the new
  catalog. A publication can preserve the generation. Readers or snapshots
  may still hold removed backings.
- `map,keyspace,key_hex,generation,value_len,probes`: one row per settled live
  key. Each semicolon separated probe is
  `cache_id:block:decoded_len:compressed:buffer:memo_hit`. Compression and memo
  hits are `0` or `1`. Backing identities never repeat within the process and
  are shared by bounded aliases. They are not persistent IDs across exports.
- `realget,keyspace,key_hex,value_len,probes,loads,raw`:
  a get or the read half of an update in the original oplog, before its write
  (emitted with `--cache-mixed`). `probes` lists the blocks actually visited;
  a missing value has length `-1`. The last two fields are actual reader
  counter deltas.
- `raw,bytes`: settled live key and value bytes, without record overhead.

`--cache-mixed` additionally replays the mutations over the settled store,
reading ten keys after each mutation (`TESSERA_CACHE_MIXED_MAX` bounds the get
count; `0` emits only `load` source reads). Reads cycle through the original
mutation order restricted to settled live keys. These rows use `get` with the
`realget` schema. Original source reads appear only in the initial `load`
phase. This mode observes actual catalog publications. Scans are not exported.

For a real-engine policy check, add `--cache-requests PATH.csv`, optionally
`--cache-bytes BYTES` (default off) and `--cache-readers COUNT` (1–128). Each
request is `keyspace,key_hex,reader_index`. Requests run serially in file order
against distinct, persistent reader workspaces. This isolates policy counts
from scheduling; the reader count is not a throughput or contention experiment.
The output includes a reference `map` row for each distinct requested key,
read through a separate snapshot reader on the same settled store, and the
actual randomized record-cache `hash,keyspace,key_hex,hash`
and `check,requests,blocks_loaded,decoded_bytes,record_hits,record_misses`.
The initial load skips source reads in this mode, leaving the record cache cold.

For block-cache counts, add `--cache-kids PATH.csv` and optionally
`--block-cache-bytes BYTES` (default off). The file holds `case,LABEL,READERS`
lines, each followed by `kid,reader_index` rows, where a kid is a live key's
position in keyspace and key order after settling. Each case starts from an
empty block cache and fresh readers, runs serially like `--cache-requests`, and
prints `kids,LABEL,READERS,gets,blocks_loaded,decoded_bytes,block_hits,block_misses`
after a `kids_keys,COUNT` row.
`--threads` sets worker count and `--compression` sets compression in both modes.
Standalone block-map export requires the record cache to be off so it cannot hide probes.
