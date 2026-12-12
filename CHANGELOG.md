# Changelog

## Unreleased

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
