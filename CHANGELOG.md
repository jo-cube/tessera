# Changelog

## Unreleased

## 0.9.0 - 2026-12-31

### Compatibility with 0.8.0

**Rebuild in a fresh directory.** Keep the old binary and checkpoint.
[Export with 0.8.0 and import with this release](docs/releases.md#moving-to-a-new-format),
or replay the source log. The [checkpoint format](ARCHITECTURE.md#checkpoints)
uses `CURRENT` 2, manifest 10, packed runs 9, tables 3 and dictionaries 3.
Both directions fail with `ErrorKind::Corruption` before reading the
manifest. For a directory named `store`, the errors are

- This release opening 0.8.0 — `checkpoint file store/CURRENT is damaged: length 20 bytes where 32 are expected`
- 0.8.0 opening this release — `checkpoint file store/CURRENT is damaged: length 32 bytes where 20 are expected`

#### Application changes

- Remove `PartitionKey` imports and `Options::partition_key` settings
  (`WholeKey`, `Prefix`, `Segments` or `Custom`). All writers share one
  ordered table. No routing rule or callback is needed. Keep using
  [`PrefixFilter`](docs/options.md#keyspaceoptionsprefix_filter) to skip
  files on scans.
- `Engine::write_each` applies consecutive groups in input order. Even
  operations that used to share a partition can become visible separately.
  On failure, `Error::unapplied_indices()` gives the remaining suffix.
  Use `Engine::write` for all-or-nothing updates. A batch charged above
  `u32::MAX` bytes goes directly to sorted files with `write`, even with
  a larger `memtable_size`.
- Use `Engine::open_existing(dir, options)` when a checkpoint is required.
  A missing directory, a file in its place or a missing `CURRENT` gives
  `ErrorKind::NotFound` without creating anything. This converts to
  `io::ErrorKind::NotFound`. Keep `Engine::open` to allow an empty start.
- `Keyspace::options()` returns the current settings, including changes
  through other handles. Copy them with
  `target.keyspace_with(source.name(), source.options())?`.
- Recheck tight memory budgets. `Stats::memory_used` includes more of the
  cost of keyspaces and shared file headers. A limit that used to admit a
  write can now refuse it.

For tools using the unstable `diagnostics` feature, remove
`EngineStats::partitions`, `SharedWrites::partition`, `wide_leader_wakes()`
and the `Maintenance` fields `gate_waits`, `write_locks`, `write_lock_wait_ns`,
`read_locks`, `read_lock_wait_ns`, `write_groups`, `grouped_writes` and
`write_group_sizes`. The partition locks and write queues they measured
have no equivalents.

### Storage, reads and recovery

- Compression can share repeated fields across neighbouring values and
  encode repeated text, numbers and dates within a value. Tessera can
  choose different encodings for different key ranges in one keyspace.
  [Key order and batching](docs/guide.md#laying-out-data) affect the result.
- Scans search a single active table. Readers can skip groups of newer
  versions when reading an older snapshot.
- Checkpoints can write independent files concurrently without a memory
  limit. `CURRENT` identifies the exact manifest by checksum. Recovery
  verifies file checksums and restores packed files without decoding
  every record. Blocks and value pages still have checksums on access.
- Fixed cases where reopening with a smaller write buffer could leave
  flushes blocked, or a bulk load could keep using an outdated dictionary.
  Training leaves room for writers and can retry when they pause.

### Gains and costs

We compared in-memory stores on public data with default options. After
packing finished, 0.8.0 needed 2.6× as much space for timetable departures,
1.6× for adverse event reports and about 1.2× for both scholarly works
and vulnerability records. Company facts took the same space. Random
masks took 5% more with this release. With four writers, Tessera usually
accepted 1.4–2.5× as many rows per second as 0.8.0. For large text
documents, throughput was unchanged or up to 10% lower. With one writer,
gains were smaller, reaching about 1.5× at most. At rest, reads were
about as fast or faster for many small structured records. They took
1.1–1.6× as long for departures, works, event reports and random masks.
Alongside steady writes, reads were usually faster, but single reads of
departures and random masks took 1.2–1.4× as long. Loads usually used
1.2–1.7× as much CPU time as 0.8.0 and up to 4× for the largest
documents. Peak memory during loading reached 1.5× that of 0.8.0.
Packing finishes later because some work waits for a lull in writes.

## 0.8.0 - 2026-12-23

**Rebuild existing stores in a fresh directory before switching to 0.8.0.**
Keep the old executable, a backup and the input needed for replay. Follow
the [migration steps](docs/releases.md#moving-to-a-new-format) to carry
over the data, keyspace settings and resume position.

### Compatibility

- Opening a 0.7.0 checkpoint returns `ErrorKind::Corruption` with the
  reason `unsupported manifest version 6`. The checkpoint files stay in
  place. The new format uses manifest 7, packed runs 8 and table files 2.
  Copy the whole store when backing up, including the shared `data/` folder.
- `Error::unapplied_indices()` now returns a borrowed slice (`&[usize]`).
  Replace iterator calls with `error.unapplied_indices().iter().copied()`.
  Use `.to_vec()` to keep the positions after dropping the error.
  Exports and option defaults are unchanged. Rust 1.89 remains the minimum.
- A panic while changing the schedule can permanently stop background
  work. Reads can continue. Writes and checkpoints refused for this reason
  return `ErrorKind::Background`. Recover from the last checkpoint and
  replay later input. Retrying a filesystem operation cannot restart the pool.

### Highlights

- Settled stores can take less space than with 0.7.0. Of 15 test data
  sets, four shrank by about 10–30%: two of large JSON documents, one of
  company facts and one of synthetic 1 KB records. The others ended
  between about 5% smaller and 0.3% larger. We loaded each set once with
  one writer and no memory limit, when this change was made.
  Dictionaries can now reach 512 KiB. Training samples both packed and
  waiting data and can run again after a pause in writes. Block sizes
  follow the compression ratio of several recent blocks. Reopening with
  `Compression::Uncompressed` skips training.
- Fixed: loads with pauses could rewrite more than needed, because the
  next records were packed too early. A writer on a very large store
  could wait for a whole rewrite that had started too late. We saw these
  two costs only in simulated loads. A quiet keyspace could stay untidied
  until another keyspace's long job ended.
- Fixed: after a panic in a background worker, waiting writers could wait
  for ever and `close` could panic. In these cases writers now carry on
  or get an error, and `close` reports the panic. A snapshot taken during
  a keyspace drop could keep files in memory that it cannot read.
- Recovery handles checkpoints taken partway through a merge of a few
  frequently replaced keys. Creating a nested store directory now syncs
  each new directory's parent. An error opening damaged data can name an
  earlier manifest for investigation. Recovery still follows `CURRENT` only.
- A reader racing a split in a deep memtable could panic. Child slots
  now lead to the correct tree level throughout a split. Short scans
  can skip the next packed block when the current block's upper
  separator rules it out.
- Small writes can share a queue turn under a memory limit. An oversized
  request that cannot fit even in an empty store can be refused without
  flushing unrelated data. The table threshold for gathering waiting
  values now counts contributions per keyspace.
- Packed files have a shorter footer and trailer. The manifest lists
  each file once even when several ranges remain visible.

### Known costs

These measurements compare individual changes during development.
The effect on a full upgrade depends on the workload.

- Dictionary training can extend background work after writes stop.
  Letting a gather proceed without waiting for training roughly doubled
  rewriting in two of three runs with randomly ordered records.
  In paired loads with one writer, the packing change used about 9% more
  CPU per write for synthetic 1 KB records and wiki page records, and
  5–6% more for page views. It used about half as much for company facts
  and for one set of large JSON documents.
- A writer leading a group can serve up to 64 requests before returning.
  In a four-writer test with room under the limit, the 99th percentile
  put took about 40% longer. In a separate small load the longest batch
  call also took longer despite unchanged total write time. Its cause
  remains unclear.
- A single-thread test scanning entire packed prefixes showed a roughly
  4% lower median rate. The ranges overlapped. Regular prefix and item
  scans showed little change.
- Queued input copies have a separate allowance of `memory_limit / 64`
  outside `memory_used`. Allow headroom for them. The conservative
  new-key charge can trigger early rotation for small records.
- Manifests with many dictionaries, waiting files or unflushed tables
  can grow even as individual packed files shrink.

## 0.7.0 - 2026-12-22

Tessera 0.7.0 replaces leveled compaction with an engine that merges keys
first and packs surviving values together. **Rebuild existing stores in a
fresh directory before upgrading.**

### Highlights

- Overlapping writes can share value pages while workers merge keys.
  Ordered loads can go straight to packed files. In paired runs with
  three writers adding new receipts (9-byte keys and 1,000-byte JSON
  values), the encoder processed about half as many bytes through the
  final fold as with the previous engine.
- Point reads can often resolve a key without decoding all the values in
  its block. After one writer loaded new ordered 8-byte keys with 8-byte
  counters, hits decoded a small fraction of the previous bytes. During
  a burst of overwrites by one writer on 9-byte keys with 256-byte values,
  a concurrent reader decoded less than half as many bytes per hit.
- Checkpoints preserve pending merges and gathers. Recovery checks the
  files, value references and completed ranges before resuming work.
  A writer can restart the pool after a worker panic.

### Compatibility

- Remove assignments to `Options::level_ratio`. The engine schedules folds
  automatically. There is no replacement setting. Rust 1.89 remains the
  minimum supported version.
- Checkpoints use manifest 6, packed run format 7 and table file version 2.
  A 0.6.0 checkpoint returns `ErrorKind::Corruption` with the reason
  `unsupported manifest version 4`. There is no converter. Follow the
  [migration procedure](docs/releases.md#moving-to-a-new-format).
- In the hidden `diagnostics` feature, `EngineStats` replaces
  `level0_flushes`, `level0_runs` and `levels` with `max_waiting_rows`,
  `waiting_files` and `max_stripes`. Use `pending_folds` for `cascades`,
  `advance_folds` without a workspace for `compact_step`, and the
  `rotation_counts` pair for `flush_ticket_counts`. `background_status()`
  returns the status directly. See [catalog checks](docs/guide.md#checking-a-wave-catalog).

### Known costs

- Overwrites can leave more stored bytes until workers discard older
  versions. With one writer repeatedly replacing 8-byte counters under
  9-byte keys and a memory limit, files held several times more bytes
  when writes stopped than after draining.
- Some settled hits decoded slightly more bytes than before. With one
  writer per load, this affected mostly new secondary index entries
  (about 24 bytes per operation), frequently overwritten page views
  (38 bytes) and a mix of new and updated reports (about 22 kB).
  Sizes include keys and values.
- The timing of a second dictionary training can change store size.
  With one writer inserting shuffled new 9-byte keys and 1,000-byte
  values under a memory limit, one run with a second dictionary used
  about a fifth more space. The difference disappeared on repeat.

[Full change list](https://github.com/jo-cube/tessera/compare/v0.6.0...v0.7.0)

## 0.6.0 - 2026-12-15

Tessera 0.6.0 makes writing from several threads faster and adds a batch mode
for independent operations. Prefix filters can index several key levels, and
compaction does less work and spreads it over more threads.

### Highlights

- Atomic `Engine::write` batches that span partitions are combined when
  several threads write at once, and waiting callers help insert them.
  Batches stay all-or-nothing and become visible at once.
- `Engine::write_each` applies a `WriteBatch` of independent operations part
  by part, so small batches from several threads proceed in parallel.
  Operations on one key keep their order. If a call fails,
  `Error::unapplied_indices` lists the positions it did not apply.
- `PrefixFilter::SegmentsUpTo { delim, count }` indexes every leading segment
  level up to `count` in one filter per run, for keyspaces scanned at more
  than one depth.
- The memtable tree reads fewer cold cache lines for each insert and lookup.
- Level-0 merges into the bottom level split into balanced pieces and leave
  out bottom runs they do not touch. Other large merges also build in
  parallel.
- Point reads wait less beside multi-partition batches.
- A queued write whose application panics now returns an error. Before, its
  caller could wait forever.
- Memory accounting no longer counts part of a memtable twice when a snapshot
  outlives it.

### Compatibility

- No public API was removed or changed, and the manifest and run formats are
  the same as in 0.5.0. Tessera 0.5.0 rejects a checkpoint with a keyspace
  that uses `SegmentsUpTo`.
- The minimum Rust version stays 1.89.

### Known costs

- A fast writer reaches the flusher's limit sooner. In a short burst, a few
  writes can wait longer for a memtable to flush, while typical writes are
  faster.
- Merges use more threads at once, so the process can hold more working memory
  after a burst of updates.
- With two writing threads, `write_each` can be a little slower than `write`.
  See [when it pays](docs/guide.md#bulk-loading-and-write-heavy-tuning).
- `SegmentsUpTo` hashes each indexed level of a key while building runs and
  stores the extra prefixes.
- Write throughput still falls as a store grows, because deeper levels rewrite
  records more often.

### Features

- bench: support fixed-record writer_scale runs (b355e1a)
- bench: add shards, stagger and backfill disjoint layouts (e32a7b5)
- bench: filter writer cases and emit bottom merge work (03d6002)
- bench: write writer_scale batches through write_each on request (5a35d00)

### Fixes

- memtable: charge surviving snapshots for their history (77138a3)
- memtable: release snapshot pins before returning credit (073f529)
- memory: follow family credit in retired memtable totals (91f7fa4)
- engine: commit a wide group once its writes are applied (712c984)
- bench: stop disjoint writers before wrap and emit drift metrics (eb01e81)
- compaction: share piece cuts between serial and concurrent merges (2a11d59)
- compaction: build one sub-budget piece without a cut in parallel (3ce859b)
- compaction: keep admitting pieces while earlier pieces build (6932cc4)
- compaction: rewrite bottom runs lacking the current prefix filter (b514a6c)
- engine: fail a queued write whose application panics (c934759)
- tools: run counters reads at scales below 20,000 records (aa50a3f)
- tools: bump the replay and entropy lockfiles on release (f70120f)

### Performance

- memtable: compare inline key heads and follow appends directly (c112413)
- engine: combine atomic batches and share partition inserts (b39b809)
- engine: publish the leader's own wide batch as a helpable group (ea7a137)
- engine: drain queued wide batches into the leader's first group (882f0b2)
- engine: bound-spin before parking wide-batch waiters and helpers (fb1f8b4)
- engine: finish wide helpers on the group commit state (d990ff5)
- engine: lower wide helper threshold to 32 operations (b873956)
- engine: drain a warm follow-up after a small wide singleton (fbffc9e)
- engine: reuse wait slots and queued wide batch buffers (4fc0617)
- compaction: weight concurrent pieces by bottom and level-0 input (ac5f06d)
- compaction: parallelize large single-publication builds (f5d6160)
- engine: park queued wide writers when readers fall behind (2ebad6c)
- read: probe lent partitions for pre-group point hits (c7ed46f)
- engine: count read locks without a shared cache line (3f01bac)
- compaction: skip untouched bottom runs in level-0 merges (c8b4d62)

### API

- api: add PrefixFilter::SegmentsUpTo for multi-level filters (4ee08df)
- api: add Engine::write_each for batches without atomicity (6cb2696)
- api: clarify prefix filter levels and link write_each (bff6777)

### Other

- memtable: validate sequences before reserving credit (0bf706e)
- engine: clear the wide helper group only in run (54e2f90)
- compaction: iterate serial piece cuts without indexing (28e6843)
- engine: share batch charge and apply over operation subsets (035871d)

## 0.5.0 - 2026-12-13

Tessera 0.5.0 lets each keyspace declare a prefix filter, so prefix and range
scans skip runs that cannot hold the prefix. Partitioned memtables route by
`PartitionKey::Segments`, and blocks of fixed-width values store them as byte
planes.

### Highlights

- Set `KeyspaceOptions::prefix_filter` through `Engine::keyspace_with` to
  `PrefixFilter::Prefix(n)` or `PrefixFilter::Segments { delim, count }`.
  Checkpoints save the rule with the keyspace, and reopening keeps it.
- `PartitionKey::Segments { delim, count }` routes by the first `count`
  delimited segments of a key.
- Blocks whose values all share one width of 2–64 bytes store them as byte
  planes, which compress better.
- Both caches admit an entry only when the writer ceiling has room for all
  the charge it adds, and memory relief retries when a memtable rotation
  races its checks.
- The `materialized_view` example folds each poll's summary changes into one
  write per customer; `stream_state` closes every window a poll completes and
  finishes pending closes after a restart.

### Breaking changes

- `PartitionKey::Until(byte)` is removed; use
  `PartitionKey::Segments { delim: byte, count: 1 }`.
- `Options::partition_key` routes memtables only and builds no run filters.
  Declare a `PrefixFilter` on each keyspace whose scans should skip runs.
- Checkpoints use manifest format 4 and run format 5. Recovery rejects 0.4.0
  directories; load the data into a fresh directory with 0.5.0 (see
  [Checkpoint format](docs/releases.md#checkpoint-format)).
- `PartitionKey` and `PrefixFilter` are `#[non_exhaustive]`: a `match` on
  either needs a `_` arm.

### Known costs

- Byte-plane blocks hold more records, so a point read in one decompresses
  more raw bytes.
- A keyspace with a prefix filter stores one in its runs and hashes each
  key's prefix while building them.
- Bulk loads before dictionary training still need a background rewrite.
  Budget for extra memory and read work while compaction catches up.

### Features

- block: store fixed-width values as byte planes (f68085a)

### Fixes

- memory: check room for miss-table growth in the record cache (97b1528)
- memory: check room for a whole charge step in the block cache (ffd11b5)
- engine: retry relief when a rotation raced its checks (201b17f)

### Performance

- read: drop empty and exhausted memtable cursors in scans (df2dad9)
- run: parse a block header once per scanned block (0faf3e2)

### API

- api: add per-keyspace prefix filters and Segments routing **(breaking)** (1699497)
- api: mark PartitionKey and PrefixFilter non-exhaustive **(breaking)** (82cc81c)

## 0.4.0 - 2026-12-12

Tessera 0.4.0 is an in-memory state store for materialized views and stream
processing. Load sorted batches into compressed runs, serve point reads from
RAM and checkpoint state together with the input position needed for replay.

### Highlights

- Checkpoints save unflushed records in incremental table files. Recovery
  checks those records against the runs before making them visible.
- Runs in a keyspace share trained Zstandard dictionaries. Bottom-level
  compaction can reuse compressed frames for untouched key ranges.
- Set `block_cache_size` to share decoded blocks across threads and snapshots
  for point lookups. The cache is off by default.
- Use `Stats::logical_bytes` and `KeyspaceStats::logical_bytes` alongside
  `stored_bytes` to measure compression across runs.
- Each memtable partition queues contending writes and applies them in groups.
  Delete-only batches can use the memory reserve to free space under pressure.

### Breaking changes

Since 0.4.0-rc.1:

- Replace `Engine::keyspace_with` with `Engine::keyspace`. Set
  `Options::partition_key` before opening the engine. One rule applies to all
  keyspaces and defaults to `WholeKey`.
- `block_size` accepts 1 byte through 4 KiB. The raw block cap scales with
  this target. The default `background_threads` is half the available CPUs,
  at least one, without the four-thread ceiling.
- Checkpoints use manifest format 3 and run format 4. Rebuild from your log
  or export with rc.1 and load into a fresh directory before switching.
- The minimum Rust version remains 1.89.

### Known costs

- Bulk loads before dictionary training can require a background rewrite.
  Budget for extra memory and read work while compaction catches up.
- Large group scans decode many blocks and bypass both caches.
- Writes after the last checkpoint need replay after a restart.

### Features

- bench: add a stream_state case with checkpoints and replay (f66b61b)
- tools: attach the ram disk when stream_state is selected (49592a6)
- bench: add a view case with readers, checkpoints and replay (c1d2d78)
- tools: attach the ram disk when view is selected (2cf90b5)
- bench: let TESSERA_BENCH_OUT name the run's output directory (b650f4d)
- bench: add an interleaved a/b driver with fixed verdict rules (66ec205)
- engine: time state-lock waits in diagnostics builds (031609c)
- bench: report state-lock waits per event and per read (e122823)
- bench: mark the stream steady phase for profilers (b9f4bf9)
- engine: rotate all partitions together into one flush (0fb8dc5)
- engine: preserve flush cohorts and accepted mass (5331c1b)
- bench: sample peak heap during load (84b5b1a)
- compaction: plan merges by exact flush generations (f865c85)
- bench: report level-0 waits and forced compaction bytes (dae5aca)
- compaction: merge level 0's tail on a complete pass (4f17620)
- bench: report tail bytes, cascades and neighbour merges (dd8629c)
- compaction: keep level 0's tail in level 0 on a complete pass (dd5e46b)
- compaction: add piece-overlap and worker-busy diagnostics (e91a113)
- bench: report piece overlap, busy times and writer split (2820cff)
- bench: split view reader cpu between gets and scans (18ed4af)
- bench: pace view readers at a fixed total read rate (a766a58)
- read: add an opt-in record cache for latest-state reads (60a6379)
- engine: report record cache lookups and charge in diagnostics (826ceab)
- bench: add a record cache size switch and report its hit rate (a2a42ba)
- tools: support release candidates in release tooling (4650cbf)
- tools: count each operation's writes to shared memory (7e6685e)
- engine: default background threads to half the cpus, uncapped (8a34ec3)
- bench: add portable operation-log replay measurements (84b1b66)
- bench: repeat replay histories without copying input (e588bde)
- engine: move cohort lifecycle and frozen tables onto CohortQueue (6c8f6f5)
- run: share trained dictionaries across keyspace runs **(breaking)** (51aa949)
- bench: let replay set background_threads from the environment (e38c254)
- bench: report flush and merge busy time in writer_scale (fd093a3)
- memory: charge build estimates to an engine-wide ledger (ae299f5)
- tools: add a counters scenario under a tight memory limit (ee6aca7)
- tools: export block probes and publication traces (cba7fcf)
- memory: unify background admission for flush, pieces and training (333ed46)
- memory: compute writer states with delete reserve and headroom (1f7d430)
- memory: stop writers below memory_limit less shares for B and D (b9ce034)
- read: share decoded blocks between readers in a block cache (27c53b2)
- tools: replay kid streams with the block cache in cache traces (ea00fea)
- memory: size partitions by memtable and memory limit (2ac7550)
- read: route a range to one partition when its bounds share a key (66cf93d)
- read: skip runs whose partition-key filter rules out a scan (bcfe8e9)
- bench: split replay footprint and add a rocksdb replay (de80ba7)
- bench: print an optional vmmap summary in the replay (a7809cb)
- bench: add exact footprint bytes to the replay vmmap option (b7083ac)
- bench: split the replay series charge by account (9579e94)
- memory: record the peak charged build workspace (dcbfcef)
- bench: count dictionary trainings and adoptions in the replay (246a3ad)
- checkpoint: keep unflushed memtables in table files (0928b34)
- checkpoint: keep each recovered cohort's ID and table files (e31acdd)
- bench: add settled read/scan phase and RAM accounting to replay (bf04c76)
- bench: measure settled prefix scans by size and cache budget (3c45b74)

### Fixes

- bench: record inherited bench variables in the a/b command (e1a35d4)
- engine: drop flush job before notifying waiters (5ae8d6c)
- engine: wait for the flushed tables to be freed in flush() (54b143d)
- read: avoid allocating partition guards in multi_get (2d28e31)
- checkpoint: retain keyspaces dropped during checkpoint flush (f055ba1)
- engine: satisfy lint checks for ticket diagnostics (4f3895e)
- engine: order ingestion after earlier flush cohorts (c0bb4f7)
- engine: avoid ingestion admission lock cycles (d73f13a)
- engine: bound ingestion by its accepted rotation epoch (174ece2)
- compaction: size runs from their own level's merges (55eccef)
- compaction: cut merge pieces independent of thread count (b57ae9f)
- memory: charge record buffers for allocator rounding (d9b8454)
- read: simplify reader cache version check for msrv (7367a7b)
- engine: wait for published flush cleanup before refusing writes (65fb299)
- compaction: size parallel workspace for configured builders (f5ec1f1)
- checkpoint: validate recovery independently of compaction threads (3d3d3e8)
- compaction: filter level-0 contest runs by sequence (7734f1a)
- memory: grow record cache miss table on demand (8fae577)
- memory: release record cache table capacity on eviction (1441693)
- compaction: cap concurrent piece workers by workspace (94b2cad)
- compaction: keep newer level-0 tail request after tail merge (517a863)
- checkpoint: charge kept runs of dropped keyspace during flush (d802b2a)
- checkpoint: return io error on recovery thread spawn failure (ec7ecef)
- checkpoint: verify encoded manifest decodes before commit (8dc8fda)
- memory: wait instead of restarting admission on returned chunks (d030029)
- engine: return level-0 fallback compaction errors to writers (c49ab0e)
- checkpoint: hold the freed frozen slot until the checkpoint rotates (38c8ee7)
- engine: gate rewrites of ingested keys after one failed drain (3a6d052)
- engine: hold back only writes of an ingest's own keys (ba2247a)
- engine: report a failed reclaim fallback as its compaction error (50b497c)
- checkpoint: report a damaged previous checkpoint as corruption (5aae54b)
- read: pin no view for a scan of a dropped keyspace (8de46bd)
- read: return a scan's start failure from every step (1291250)
- compaction: drop bottom key filters before refusing a write (7e1650a)
- engine: free a dropped keyspace's record cache entries (8f5e188)
- read: release a reader's directory cache while it decodes (fd516e8)
- bench: export replay metrics for the a/b harness (0c03c9e)
- compaction: forbid unnormalised moves into the bottom level (2a8b1b1)
- compaction: clean uncontested unnormalised bottom runs (bce0108)
- compaction: coalesce adjacent runs fitting target run length (ebdb9c0)
- compaction: scale full-run estimate below one target run (9be44d4)
- compaction: absorb adjacent bottom runs on level-0 merge (bdb4a71)
- compaction: copy forward segment-sized absorbed bottom runs (c4c4b88)
- engine: coalesce admission rotations and wait on in-flight flushes (08e334e)
- engine: claim quiet tail cohorts on freeze and stop both workers (0d1dc1a)
- block: report physical metadata corruption offsets (afafe09)
- run: honor literal mode in dictionary evaluation (bfa84d8)
- checkpoint: bound manifest dictionary allocation by table length (037e202)
- run: count buffered segment records and keys in run size bounds (2ac73d9)
- block: return corrupt error from seek_restart instead of panicking (1cbf33b)
- checkpoint: restore active dictionary target length on recovery (7286734)
- memory: account dictionary memory consistently in engine stats (68a6eff)
- engine: defer mid-pass dictionary training while level 0 is busy (8c3f664)
- engine: sample multiple chunks per block when blocks are sparse (7e8f07c)
- run: reject compressed zstd blocks shorter than two bytes (32de7ef)
- block: reject nonzero flags on empty blocks (ad9644e)
- checkpoint: check dictionary write errors and manifest test offset (ceffd7e)
- memory: account for run memo identities (63adb9d)
- read: preserve oversized lookup scratch reuse (2845361)
- read: release idle buffers when engine ownership ends (7c96a16)
- read: bound point-lookup memo by retained scratch size (d3588ad)
- engine: claim dictionary training after every compaction step (73a8f52)
- engine: keep flush slices independent of builder count (e3cdc8e)
- compaction: keep running pieces charged during unwinding (4e97a54)
- engine: unlock the directory before releasing its file (554e19d)
- engine: capture one dictionary choice for every flush (7e915f4)
- engine: bound flush slices independently of builder count (c2896e4)
- engine: free uncollected results when a build batch drops (ebd7938)
- compaction: bound piece requests by what builders reserve (8550101)
- read: name the rule when a point lookup re-enters read buffers (ecd436f)
- engine: run a coordinator's task when idle threads are spoken for (ac56a1d)
- read: name the rule when clearing buffers under a point lookup (0d73413)
- engine: check level-0 catalog order against publication order (db65687)
- engine: require a level-0 tail to replace whole flushes (a79d3b5)
- engine: keep the newest flush ticket on a level-0 tail (dc60588)
- tools: report key overlap as the streaming shape's max overlap (5c0c266)
- memory: charge real run output through final backing drop (32849c2)
- memory: charge shared directory pages through final drop (e93b8ef)
- memory: charge retained buffers in idle reader slots (75c53ec)
- memory: keep writer ceiling at memory_limit with reserve above (f30c6cb)
- memory: wait for a busy reclaim pass before rotating a table (43e9442)
- read: retire cached blocks with their backing (abc57b7)
- engine: honor disabled maintenance in writer pacing (542070d)
- engine: preserve the claim-time dictionary baseline (fe19751)
- engine: admit writes in one loop over stop, pacing and memory (e12f779)
- memory: wait only for builds that free writer memory (3768af3)
- memory: admit cache entries only below the writer ceiling (65bdbe2)
- memory: wake ledger waiters when a charge shrinks (e6ed750)
- memory: let a full writer wait for an ingestion in flight (65a2f3f)
- read: probe the partition filter of a group holding one run (82a4569)
- compaction: leave key hashes all the room without a partition rule (c64912b)
- compaction: keep partition hash room in bottom-level merges (fc8576c)
- memory: never refuse a writer for the free chunk reserve (818f523)
- memory: refuse a full writer rather than flush a tiny table (062e790)
- memory: let a reserve delete rotate any non-empty table (69cf37c)
- memory: charge dictionary training by its measured workspace (77ca2cd)
- memory: train dictionaries in the build share above writers (d82de37)
- bench: sample replay stored bytes after the quiet settle (8459ff1)
- run: charge an oversized block only while its builder holds it (1673c08)
- engine: retrain a dictionary once its keyspace's data turns over (f339602)
- engine: wait many samples' worth of encoding between attempts (2fce561)
- engine: wait for training only before a step that builds runs (ce83c30)
- checkpoint: keep the next run ID above listed table files (e89508d)
- run: end a run slice at a key, not an index separator (8542b1e)
- checkpoint: saturate the shortest table length for huge counts (1cfc0f8)
- checkpoint: carry the metadata CURRENT names in a plain checkpoint (f0962cc)
- engine: stop waiting writers before draining open stripes (871da5c)
- compaction: keep block target and absorb short copy-forward tails (0f3613c)
- compaction: size level-one floor from bottom compression ratio (c027b3b)
- compaction: reset partition tracking per copied block (49e9869)
- run: count payload bytes in copied run logical length (4545c23)
- checkpoint: reject run files shorter than the filter trailer (fd2dff8)
- checkpoint: bound table record headers to the record region (c83033c)
- checkpoint: reject oversized user keys in table files (ffab541)
- checkpoint: reject table records not newer than run versions (f9baf5e)
- run: reject a partition filter tag without a partition filter (8de59ef)
- checkpoint: cap recovered keyspace level depth at 64 (7253e47)
- engine: retry refused delete groups per request (327f608)
- memory: resume relief when the flusher fails with a full queue (ecd295c)
- memory: recheck ledger usage after shedding cache charges (bb919be)
- memory: order ledger waiter registration and notification (3b0e365)
- memory: keep compaction visible until retired inputs drop (28fddcd)
- memory: check room for a block cache doorkeeper on a miss (5359dc2)
- memory: bound block cache doorkeeper allocation per shard (90d512c)
- read: route custom keys before taking the open stripe (9fa61ee)

### Performance

- read: cache the run directory on readers by version (983dcda)
- memory: count pool usage per partition (e2290c0)
- engine: drop keyspaces without waiting for flush or compaction (f98afab)
- checkpoint: validate run backings in parallel (0dc4f0d)
- checkpoint: validate overlapping copies in parallel (5859700)
- engine: let level 0 hold two generations before writers wait (e2e6354)
- compaction: admit concurrent pieces by thread count (711f6bb)
- compaction: merge four flushes when deeper levels are empty (0342442)
- engine: group shared core state by writer on aligned lines (dfa3a0e)
- block: encode adaptive split blocks with bounded decoding **(breaking)** (7b2e5c6)
- run: bound dictionary sampling work by sample size (4b1a05a)
- run: derive the raw block cap from block_size **(breaking)** (c941806)
- run: omit zstd headers implied by the frame header **(breaking)** (45ac5ea)
- run: stream blocks after calibrating the first block (8eef6c6)
- compaction: check copy compatibility before reading block max (bfb34b6)
- run: prepare dictionary once per evaluation in literal mode (b130765)
- memory: size build workspace from configured block_size (58c1bec)
- read: reuse reader buffers on their calling thread (b78e50f)
- read: memoize decoded point lookup blocks (cd8ca6f)
- read: borrow thread-local buffers in place for convenience gets (f4ff2f8)
- engine: build a cohort flush in key-range slices on the pool (02073ee)
- engine: run dictionary training on the builder pool (58c208d)
- engine: wait for training while level 0 is below the trigger (92aea5e)
- engine: end training waits only when writers would wait (8100a4a)
- compaction: admit pieces by their own workspace need (9ca5d36)
- engine: account live run changes by identity (c2a527b)
- memory: bound retirement cleanup per publication (bd7b447)
- engine: publish immutable run indexes incrementally (8a03d74)
- read: bypass lookup queues for a single disjoint group (fe68cd5)
- read: retain resident blocks in idle reader slots (638081d)
- engine: pace writer grants with published compaction work (746de85)
- engine: release pacing credit for each published piece (982eff4)
- engine: bound pacing bursts and drain before the stop (82487b9)
- read: take snapshots of active tables under shared locks (88f45a1)
- run: hash a partition key only where it changes (87b70d2)
- memtable: write under a snapshot in one tree descent (b12524a)
- engine: admit a batch under a snapshot on a bound (7d29f04)
- checkpoint: read each run file once in parallel on recovery (729c835)
- checkpoint: build recovered tables from key-sorted records (4aab692)
- engine: poll ticket reply briefly and drain under lock (5235ffa)
- engine: atomic phase fast path and off-lock ticket build (93598ac)
- compaction: copy settled bottom blocks in upper-level merges (9cccbc0)
- read: calibrate rewritten blocks before copying frames (ced4ae5)

### API

- api: add partition keys and route writes and reads by them (53d0139)
- api: document partition keys (9c16b70)
- api: name large batches among record cache invalidations (f85ed67)
- api: correct the record cache charge description (310e3dd)
- api: trim crate root docs into a short tour (2e92391)
- api: route every keyspace by one engine-wide partition key **(breaking)** (516a32b)
- api: describe the engine-wide partition key and partition count (f3f8cbc)
- api: name the key maker type in the unfit-key test (d8dd776)
- api: align public and diagnostics rustdoc with engine (e85bbe7)
- api: report logical_bytes in Stats and KeyspaceStats (8ac2762)

### Other

- bench: share stream reporting and crash replay in stream.rs (e3c94e5)
- engine: split State into shared state and one partition (a3c76bf)
- bench: remove streaming comparison mode (21080d2)
- bench: remove burst update case (488ea54)
- bench: remove optional idle sampling window (b14d993)
- bench: use the fixed scan workload size (1ffc689)
- compaction: use checked_div in segment ratio estimate (ef23d34)
- engine: separate ingest gate signal from flusher (c5ab878)
- engine: simplify CohortQueue and deduplicate cohort waits (c1f71ea)
- engine: write explicit flush epoch branch with if-else (4aa073c)
- compaction: build compaction pieces on a long-lived pool (c6ab801)
- engine: let the builder pool own and join its threads (e93c30d)
- engine: share run pages and update level totals by delta (ae801bf)
- engine: give level-0 state one owner (6e3c6aa)
- memory: charge dictionaries to the ledger (62e9a5a)
- memory: charge record-cache shards to the ledger (9fd7b7c)
- memory: charge the pool's free reserve to the ledger (82ac0bf)
- tools: drop unused directory observer and bound mixed traces (c851514)
- engine: use ? for training admission claim (61714ef)
- read: support shared decoded blocks in memo slots (4a7c322)
- memory: include pool slack in ledger totals (e002aa3)
- memory: charge memtable families through writer credit (907f70a)
- tools: name the kid replay case type (91db2de)
- run: name the key visitor of copied-block walks (21a68c4)
- memory: charge ingestion workspace as a plain charge (6d999e9)
- memory: set a fixed share aside for free pool chunks (401fadf)
- memory: let the worker relieve writers at the memory limit (8a7489b)
- tools: add a line coverage mode to the validation container (2585d70)
- tools: list uncovered lines beside the coverage summary (d3e1e43)
- compaction: hold the level-0 cascade in one private enum (89df3af)
- compaction: make dictionary training attempt state explicit (24bbcfa)
- compaction: model worker lifecycle as an explicit Phase enum (9a57e2c)
- engine: centralise quiet-tail crossing check (09b20d7)
- engine: replace combiner with per-partition write queue (dae175f)

## 0.4.0-rc.1 - 2026-12-01

This is a release candidate for evaluation. Performance is being re-measured
before 0.4.0, so this release makes no performance claims. Tessera is pre-1.0
and promises no compatibility with 0.3 checkpoints or API.

### Highlights

- **Partitioned memtables and keyspace routing:** `Engine::keyspace_with` and
  `PartitionKey` (`Prefix`, `Until`, `WholeKey`, `Custom`) route memtable
  writes and qualifying prefix scans across per-engine partitions while
  rotating all partitions together as one cohort (`53d0139`, `0fb8dc5`,
  `5331c1b`). `Engine::drop_keyspace` detaches keyspaces without waiting for
  in-flight flushes or compactions (`f98afab`, `f055ba1`).
- **Opt-in record cache:** `Options::record_cache_size` (default `0`) caches
  latest-state point-read results and absences on their second miss, tagged
  with the keyspace's run-directory generation and evicted first under
  `memory_limit` (`60a6379`, `d9b8454`, `8fae577`, `1441693`).
- **Parallel checkpoint recovery:** `Engine::open` validates run backings and
  overlapping cross-run copies across `max(background_threads, min(4, CPUs))`
  threads when `memory_limit` is unset (`0dc4f0d`, `5859700`, `3d3d3e8`,
  `ec7ecef`).
- **Generation compaction:** level-0 compaction plans merges by exact flush
  generations (4 flushes while deeper levels are empty, 8 otherwise), allows
  up to 20 flushes before writers wait, cuts merge pieces independent of
  thread count, and retains level-0 tails in level 0 on complete passes
  (`f865c85`, `e2e6354`, `b57ae9f`, `dd5e46b`, `711f6bb`, `0342442`).
- **Bulk-ingest ordering and gating:** large sorted batches order against
  earlier flush cohorts and rotation epochs, avoid admission lock cycles, and
  hold back only conflicting writes to the batch's own keys after a retry
  (`c0bb4f7`, `d73f13a`, `174ece2`, `3a6d052`, `ba2247a`).

### Breaking changes

No public Rust types, methods, fields or constants from `0.3.0` were removed
or had their signatures changed (public additions are `PartitionKey`,
`Engine::keyspace_with`, and `Options::record_cache_size`; `Options` remains
`#[non_exhaustive]`). Behaviour changes to note:

- Write calls (`Keyspace::put`, `Keyspace::delete`, `Engine::write`) can now
  return `ErrorKind::Corruption` or `ErrorKind::MemoryLimit` if a writer
  waiting at the level-0 stop runs fallback compaction and that compaction
  fails (`c49ab0e`).
- `Engine::open` can now return `ErrorKind::Io` if spawning a recovery
  validation thread fails (`ec7ecef`).
- Calling `Engine::keyspace_with` with a rule that differs from the session's
  existing rule for that keyspace returns `ErrorKind::InvalidInput`
  (`53d0139`).
- Pre-1.0 releases carry no backward-compatibility guarantee for checkpoints
  or API across minor versions; `0.4.0` may change further before release.

### Features

- bench: add a stream_state case with checkpoints and replay (f66b61b)
- tools: attach the ram disk when stream_state is selected (49592a6)
- bench: add a view case with readers, checkpoints and replay (c1d2d78)
- tools: attach the ram disk when view is selected (2cf90b5)
- bench: let TESSERA_BENCH_OUT name the run's output directory (b650f4d)
- bench: add an interleaved a/b driver with fixed verdict rules (66ec205)
- engine: time state-lock waits in diagnostics builds (031609c)
- bench: report state-lock waits per event and per read (e122823)
- bench: mark the stream steady phase for profilers (b9f4bf9)
- engine: rotate all partitions together into one flush (0fb8dc5)
- engine: preserve flush cohorts and their accepted charge across rotations (5331c1b)
- bench: sample peak heap during load (84b5b1a)
- compaction: plan merges by exact flush generations (f865c85)
- bench: report level-0 waits and forced compaction bytes (dae5aca)
- compaction: merge level 0's tail on a complete pass (4f17620)
- bench: report tail bytes, cascades and neighbour merges (dd8629c)
- compaction: keep level 0's tail in level 0 on a complete pass (dd5e46b)
- compaction: add piece-overlap and worker-busy diagnostics (e91a113)
- bench: report piece overlap, busy times and writer split (2820cff)
- bench: split view reader cpu between gets and scans (18ed4af)
- bench: pace view readers at a fixed total read rate (a766a58)
- read: add an opt-in record cache for latest-state reads (60a6379)
- engine: report record cache lookups and charge in diagnostics (826ceab)
- bench: add a record cache size switch and report its hit rate (a2a42ba)
- tools: support release candidates in release tooling (4650cbf)

### Fixes

- bench: record inherited bench variables in the a/b command (e1a35d4)
- engine: drop flush job before notifying waiters (5ae8d6c)
- engine: wait for the flushed tables to be freed in flush() (54b143d)
- read: avoid allocating partition guards in multi_get (2d28e31)
- checkpoint: retain keyspaces dropped during checkpoint flush (f055ba1)
- engine: satisfy lint checks for flush-ticket diagnostics (4f3895e)
- engine: order ingestion after earlier flush cohorts (c0bb4f7)
- engine: avoid ingestion admission lock cycles (d73f13a)
- engine: bound ingestion by its accepted rotation epoch (174ece2)
- compaction: size runs from their own level's merges (55eccef)
- compaction: cut merge pieces independent of thread count (b57ae9f)
- memory: charge record buffers for allocator rounding (d9b8454)
- read: simplify reader cache version check for msrv (7367a7b)
- engine: wait for published flush cleanup before refusing writes (65fb299)
- compaction: size parallel workspace for configured builders (f5ec1f1)
- checkpoint: validate recovery independently of compaction threads (3d3d3e8)
- compaction: filter overlapping level-0 runs by sequence during selection (7734f1a)
- memory: grow record cache miss table on demand (8fae577)
- memory: release record cache table capacity on eviction (1441693)
- compaction: cap concurrent piece workers by workspace (94b2cad)
- compaction: keep newer level-0 tail request after tail merge (517a863)
- checkpoint: charge kept runs of dropped keyspace during flush (d802b2a)
- checkpoint: return io error on recovery thread spawn failure (ec7ecef)
- checkpoint: verify encoded manifest decodes before commit (8dc8fda)
- memory: wait instead of restarting admission on returned chunks (d030029)
- engine: return level-0 fallback compaction errors to writers (c49ab0e)
- checkpoint: hold the freed frozen slot until the checkpoint rotates (38c8ee7)
- engine: gate rewrites of ingested keys after one failed drain (3a6d052)
- engine: hold back only writes of an ingest's own keys (ba2247a)

### Performance

- read: cache the run directory on readers by version (983dcda)
- memory: count pool usage per partition (e2290c0)
- engine: drop keyspaces without waiting for flush or compaction (f98afab)
- checkpoint: validate run backings in parallel (0dc4f0d)
- checkpoint: validate overlapping copies in parallel (5859700)
- engine: let level 0 hold two generations before writers wait (e2e6354)
- compaction: admit concurrent pieces by thread count (711f6bb)
- compaction: merge four flushes when deeper levels are empty (0342442)

### API

- api: add partition keys and route writes and reads by them (53d0139)
- api: document partition keys (9c16b70)
- api: name large batches among record cache invalidations (f85ed67)
- api: correct the record cache charge description (310e3dd)
- api: trim crate root docs into a short tour (2e92391)

### Other

- bench: share stream reporting and crash replay in stream.rs (e3c94e5)
- engine: split State into shared state and one partition (a3c76bf)
- bench: remove streaming comparison mode (21080d2)
- bench: remove burst update case (488ea54)
- bench: remove optional idle sampling window (b14d993)
- bench: use the fixed scan workload size (1ffc689)

## 0.3.0 - 2026-11-25

### Features

- tools: add byte-capacity record and block cache curves (0bf9c8c)
- tools: add grouped-random counters scenario (ec54a56)
- engine: add zstd compression with uncompressed literals (eac4d2d)
- tools: select engine compression in bench and counters (a18b6da)
- tools: report blocks per level in counters (f4d69d2)

### Fixes

- engine: drain combiner shards before releasing on leader abort (c792368)
- memory: re-check level-0 stop after waits during admission (5840bb2)
- memory: count a flushed table until its job frees it (190fe28)
- memory: release a merge workspace with the build that charged it (2705da1)
- memory: charge the read workspaces that split piece sources (17c91a2)
- checkpoint: keep the generation a failed rename committed (61baa6a)
- checkpoint: sync the parent of a newly created directory (1238ccc)
- checkpoint: rewrite a reused run file of the wrong length (1ca5f81)
- memory: saturate build estimates instead of overflowing (a61ba42)
- checkpoint: keep a generation whose commit cannot be read back (7ec8b07)
- engine: name a foreign keyspace in mixed-engine batch errors (154dff8)
- memory: saturate BuildCharge::finished estimates (e83936a)
- compaction: count physical input bytes once across split views (1f25cd1)
- checkpoint: record last_checkpoint on committed rename errors (12f89fd)
- engine: wait for workers and lock release on concurrent close (efaeabe)
- memtable: charge shared arena copy once per write batch (8fdaa1b)
- checkpoint: reject manifest run counts above u32::MAX (66302a0)

### Performance

- read: reuse cached active snapshot view under read lock (483e942)
- read: skip decoding on empty or inverted range seeks (c3d8eb3)

### API

- api: document the zstd fast-decode compression choice (4339e2c)
- api: reject a memory limit below 2 MiB **(breaking)** (a062dc1)

### Other

- engine: format updated concurrency and snapshot tests (8dbb02e)
- tools: format grouped-random scenario fields (739dcc9)
- engine: format the accounting and coverage tests (cfa3fc7)
- engine: use batch.payload_bytes() during ingestion (9e77646)
- engine: drop unreachable refusal paths and extra batch check (4d8505d)
- read: gate View::last_seq on tests and drop dead_code attr (0dfeb14)
- compaction: drop unread CompactionReport fields in release (0203393)
- run: pass chunk pool directly to RunBuilder and Output (a43067f)
- run: drop inherited dictionary buffer after packing (a0f4deb)
- engine: compute compaction policy once in Core::with_pool (e0fb09c)
- memory: replace WaitCharge with AtomicWaitCharge (deb5cd6)
- engine: share worker::message with flusher::start (064ce9f)
- memory: avoid recomputing pinned bytes in Core::usage (1f444b6)
- compaction: remove dead level bytes, _fit arg, and L0 cursor (7363d5b)
- checkpoint: return Image directly from checkpoint_image (bc59481)
- compaction: box CompactionJob in Begun and clean range test (5b75d59)

## 0.2.0 - 2026-11-23

### Features

- engine: add diagnostics block-decode observer and lock counters (8b3ffc1)
- tools: add small scenario, Zipfian reuse curve and read-shape counters (d6ea4d4)
- bench: add dataset C, reader/writer scaling and Zipfian workloads (8ef689d)
- bench: sample footprint after allocator relief (dd80791)
- bench: measure sustained shuffled updates (2a0e141)
- tools: add memtable size overrides (2d2950c)

### Fixes

- compaction: settle level zero after writes go quiet (d6f44d0)
- compaction: wait through short read intervals (6e0e705)
- bench: drop bulk-ingest batch before measuring bursts (3c455b5)

### Performance

- bench: stabilize read timing windows (2465982)
- tools: measure shared zstd entropy tables (2df3366)
- tools: add offline dictionary scope measurement (efafb23)
- run: amortize segment dictionaries over stored frame bytes (fae6775)
- bench: measure quiet and sustained states (526e740)
- engine: combine concurrent writes across sharded queues (d69dd95)
- bench: emit write-combiner counters in scaling cases (88c738c)
- bench: add 32-writer batch-1 cases to writer scaling (1c7c7a4)
- engine: bound follower spinning by elapsed time (535667c)
- bench: add bursts case and quiet-phase peak heap tracking (b8ac976)
- engine: flush large active memtables on quiet (b4eba27)
- compaction: count source bytes for level-0 fan-in (c9f1294)

## 0.1.0 - 2026-11-21

### Features

- block: add immutable block encoding (2aadc16)
- run: add immutable runs (912ee26)
- run: add block compression (4fc3235)
- run: add seekable prefix scans (ca15ace)
- run: add multi-run merging (c5381eb)
- read: add logical run reads (483bf86)
- memtable: add bounded memtables (ff93fd4)
- engine: integrate mutable storage (6a655b3)
- compaction: add bounded compaction (da798d7)
- compaction: add background compaction (8925553)
- engine: add copy-on-write snapshots (63043e6)
- checkpoint: add checkpoint recovery (1c9dde8)
- checkpoint: add write-ahead logging (a3755ed)
- checkpoint: add group commit (e389ebf)
- engine: flush automatically when writes fill the memtable (f51c0ea)
- run: support dictionary-compressed runs (8bfba2f)
- engine: support explicit shutdown and worker failure reporting (eb409ef)
- compaction: implement bounded leveled compaction (076f15e)
- compaction: stabilize flush splitting and leveled maintenance (da324fb)
- run: use segment dictionaries and adaptive compressed blocks (8775cd4)
- read: add grouped multi-get with reusable workspaces (0fd812e)
- memory: reuse engine chunks for packed run storage (a513091)
- memory: store memtable payloads in bounded chunk arenas (cfd68c9)
- memory: select a 4 KiB raw block floor (2d5ccaf)
- checkpoint: persist runs once and reuse them across generations (b16828d)
- memory: replace overlapping resource limits with writer admission (29c9010)
- engine: hold up to 4096 keyspaces in one engine (197549e)

### Fixes

- memtable: charge padded entry allocations as pinned (3d34512)
- engine: preserve writer progress during reads and flushes (07c3db5)
- checkpoint: harden wal recovery (c66e20d)
- compaction: restore msrv compatibility and update documentation (78e8f03)
- engine: assign ingestion sequences at atomic publication (b854414)
- bench: give each dataset and engine its own runtime budget (d9c9e98)
- memory: bound idle reserve and trim finished run tails (a23bc4a)
- checkpoint: respect frozen admission and validate manifest bounds (db954e7)
- checkpoint: avoid overflow on an unlimited declared file length (0f28361)
- checkpoint: reject persisted bloom filters that hide stored keys (add04bc)
- checkpoint: validate cross-run consistency during recovery (f78c079)
- checkpoint: roll exhausted run counters into a fresh namespace (9bc00d3)
- checkpoint: reject conflicting obsolete versions on recovery (05df269)
- checkpoint: bound checkpoint file lengths by their formats (86b2d47)
- compaction: preserve serial piece sizing under one builder (67a7642)
- compaction: stabilize flush cuts during concurrent pieces (954f5df)
- tools: count only decoded level-0 blocks in the work counter (97b83d3)
- compaction: size concurrent piece allowances to fit every piece (378a5fc)
- engine: request compaction before a flushed run is visible (3a1d01c)
- run: stop builder immediately when output reservation is refused (be0b97c)
- engine: fix diagnostics accounting, ingestion checks and Engine Debug (66292fa)
- engine: synchronize batch preflight with snapshot teardown (28b8a6d)
- engine: account for ingestion key workspace through publication (01a6f2b)
- engine: acquire every open stripe before marking engine closed (b7bc5df)
- run: bound parallel compaction scratch and drop before serial fallback (1b85ed7)
- engine: resolve multi-get keys before open admission and tighten close test (3f45b8c)
- engine: validate multi-get before key conversion and make close tests deterministic (6c0eacd)
- run: account for starts buffer in parallel compaction planning peak (cd36a90)

### Performance

- read: prune runs by key range (92c9d60)
- compaction: reduce compaction rewriting (b1aff7e)
- read: add run-local bloom filters (8516de7)
- read: prune obsolete versions during point lookups (a161f55)
- read: share read metadata and bound lookup workspace (43c0c04)
- read: index published runs and group scans (30be85a)
- compaction: erase settled bottom-level sequences (5d2a022)
- engine: move memtable flushing to a dedicated worker (ad9c5eb)
- run: prepare one compression dictionary per run segment (1d8a3a1)
- engine: publish ingested runs with one effective sequence (e5bff80)
- run: size cached zstd dictionaries for level-one blocks (38d0768)
- memory: store runs in exact per-segment allocations (fef64bd)
- compaction: build selected compactions in parallel (18139b0)
- run: choose segment compression level from block probes (77bf1cf)
- compaction: split compactions at estimated full-run boundaries (c7bfa94)
- compaction: default to level ratio 10 (893243f)
- memory: omit bloom filters from bottom-level compaction outputs (55577f0)
- run: prefix-compress the run index and bound offsets to 32 bits (ecdcf60)
- run: store magicless zstd frames without redundant headers (f8d0ca1)
- read: use cache-line-blocked bloom filters (d9c4a8f)
- read: search contiguous restart heads in run indexes (90bdbab)
- run: default compressed blocks to 2 KiB (50e0c24)
- read: reuse workspace capacity for memtable scan cursors (19d1d18)
- run: cap ordinary raw blocks at 64 KiB (1c1141f)
- read: restore the 1 KiB compressed-block default (ddbefa1)
- run: sample 4 KiB segment dictionaries (0702770)
- compaction: erase bottom-level sequences per record (dcb610d)
- compaction: publish bottom compaction in bounded pieces (7641202)
- compaction: build bounded bottom pieces concurrently (562f821)
- run: trust segment dictionaries after validation (049d0f7)
- memory: charge 80 bytes per memtable entry (ac0e9b6)
- run: cut raw blocks as records are added (4607bba)
- run: build blocks in a single pass (45b623d)
- run: compute encoded lengths once and seal blocks in place (c4af0a8)
- compaction: copy settled bottom blocks forward in level-0 merges (30e3353)
- memory: track chunk usage atomically and trim reserve unlocked (4991329)
- read: prune runs in multi-get and trim large pooled read buffers (04e082f)
- engine: skip redundant memtable batch preflight (5f709d6)
- engine: ingest unsorted batches without a staging memtable (0f31d91)
- engine: refresh the shared directory once per publication (c77502d)
- checkpoint: skip the conflict merge for disjoint runs (e27da1b)
- engine: stripe open admission and bypass gate when uncontended (ebdd52d)
- memtable: pack slots, fast-path unique writes and batch accounting (2bfdb24)
- block: speed up prefix matching, varints and block iteration (bcc4c60)
- run: cache layout, compress directly and cut compaction and validation work (491d4d2)
- run: drop boundary table before starting parallel compaction workers (b4344ae)
- engine: use batch.bytes.len() for ingested byte accounting (3e54721)

### API

- api: take inspect options by value (12daea1)
- api: simplify public api and benchmarks (141925f)
- api: clarify write errors and admission contracts (ec903f7)
- api: support configurable run compression (055d429)
- api: support configurable block size (5362f03)
- api: validate configuration and enable automatic compaction (d95b2d2)
- api: add atomic write batches (4477779)
- api: add atomic sorted bulk ingestion (60e2cde)
- api: make level sizing and overlap ratio configurable (328fe22)
- api: add option equality and zero memory accounting defaults (d572479)
- api: settle the pre-release api (c1f9a4f)
- api: add keyspaces, readers and a crate-root error type (61f4bb8)
- api: cover ranges, multi-get, pooling, errors and lifecycle (83ec99a)
- api: add keyspaces, offsets and hot-reads examples (2190cf9)
- api: add existing_keyspace to open only existing keyspaces (cb84874)

### Other

- Initial commit (9ede20b)
- engine: remove durable mode and write-ahead logging (f80eace)
- compaction: remove the flat selector and experiments (5135d12)
- engine: validate publication and drop unused budget paths (e13c004)
- run: remove adaptive segment compression probes (7388323)
- memory: remove the 4 KiB raw block floor (6ec3d97)
- run: remove unused code and consolidate builder helpers (fd69ec2)
- run: restore 16 KiB segment dictionaries (c0cab5b)
- run: remove dictionary and level experiment hooks (0702e3b)
- compaction: drop flush-cut pinning during concurrent pieces (393ee09)
- run: return to two-pass block building (36fcd04)
- engine: split engine.rs into focused modules (07d0a0b)
- checkpoint: split checkpoint.rs into focused modules (0e30621)
- pin the development toolchain (d30684a)
- limit the package to the files a consumer needs (bec2b76)
- tools: add a release script for preparation and publishing (7e30b2c)
- make a justfile the single list of checks (9c2a547)
- bench: use keyspaces and pooled readers (582faf2)
- run every example in just all (e6cab61)
- engine: remove stale run directory annotations (21f3e2c)
