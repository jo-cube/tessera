# Architecture

Tessera is an embedded, RAM-first LSM key–value engine with a synchronous API.
The whole dataset lives in memory, compressed; disk is touched only by explicit
checkpoints and recovery. Its priorities, in order, are memory efficiency, read
performance (point and scan) and write performance. Module docs (`src/lib.rs`,
`src/engine.rs`, `src/engine/directory.rs`, `src/engine/levels.rs`,
`src/engine/checkpoint.rs`, `src/run/mod.rs`, `src/block/mod.rs`,
`src/memtable.rs`) state exact contracts, [docs/guide.md](docs/guide.md) covers
application behaviour and [docs/options.md](docs/options.md) lists all options;
this file explains how the parts fit and why they are shaped this way.

## Data flow

```text
put / delete / write ─▶ Partition[0..K] active memtable ─cohort rotate─▶ frozen cohorts (≤ 2)
  (routed by partition_key, (keys prefixed by LEB128 keyspace ID,            │ flush worker,
   default whole-key hash)   shared memtable_size cohort budget)             │ split by keyspace
                                                                             ▼
large write ─▶ private runs ────────────────────────────────────▶ level 0 per keyspace (overlapping)
                                                                             │ compaction worker
                                                                             ▼
                                                                  levels 1..n per keyspace (disjoint)
```

- **Partitioned memtables.** At open, the engine creates `K` partitions (see
  [partition count](docs/options.md#partition-count)).
  Each partition owns an active B+ tree backed by the shared 1 MiB
  chunk pool. A node holds up to 32 entries or children.
  Branch separators refer to full keys in the append-only arena. Between
  two separators, every search key shares their common prefix. Nodes skip
  those bytes and compare inline heads (two bytes in leaves, four in
  branches), fetching full keys on ties. An open boundary gives no common
  prefix. A write above the table maximum follows the right edge directly.
  A tree entry leads to the newest update of its key, and every update links
  to the one it replaced, with skips that find the newest one below a sequence
  number in a logarithmic number of steps. So a table and a sequence number are
  a view of it: taking one copies nothing, and later writes neither see it nor
  pay for it. Tree nodes are atomics under per-node versions, which a reader
  checks after copying what it needs, and a table's nodes and pages stay where
  they are until its last view is dropped. Readers therefore never lock the
  tree. Only a record in the page being filled is read under a lock, held by
  the writer for one record's copy and by a reader for at most one lookup. Each key charges 80 B of overhead, each
  overwrite 36 B for its links, and every update its arena bytes and its
  1–5 B keyspace prefix. A write descends its tree once. All partitions share one
  `memtable_size` (default 64 MiB) rotation budget, tracked via atomic rollups
  with step `min(64 KiB, max(1, memtable_size / (16 * K)))`.
- **Cohort rotation and flush.** When combined active charge reaches
  `memtable_size` (or one partition fills), `rotate_all` freezes every non-empty
  partition together into one immutable `Cohort` owned by `CohortQueue`
  (`src/engine/cohorts.rs`). Each cohort progresses through
  `Frozen → Building → Published → Released`, with dedicated condition variables
  for flush work, frozen-slot room (at most 2 cohorts awaiting flush) and
  post-publication table release. Each cohort keeps the `u128` ID its tables
  had while active, which checkpoints use to name its table files; a cohort
  recovered from table files keeps theirs.
  Freezing always enqueues the cohort for the flush worker, and dropping an
  unpublished `FlushClaim` returns it to `Frozen` and wakes the worker. A
  dedicated flush worker merges the oldest cohort outside partition locks,
  splits output by keyspace and `TARGET_RUN_LEN` (64 MiB), strips keyspace
  prefixes and publishes into each keyspace's level 0 under `shared.write()`
  without taking partition locks. It builds the cohort in key-range slices on
  the builder pool, cut at keys sampled from the frozen trees' branch levels:
  each of at least 128 raw-cap blocks
  (8 MiB at the default block size), with at most 32 slices per cohort, so
  large memtables bound short runs and sampling metadata independently of
  builder count. A slice's fixed costs (a calibration
  block, a short last block, a short run per keyspace) stay under about 1%.
  Slice boundaries depend on cohort input, independently of builder count;
  each flush captures its keyspaces' active dictionaries before building, so
  adoption during a build cannot change its later slices or runs. Identical
  logical flushes produce identical blocks and dictionary samples with the
  same captured dictionaries. Slices build at once only within
  the builder count and workspace allowance, and their runs
  publish together as one level-0 flush, the same records a single build
  writes; quiet-tail flushes cut at level 1 build as one slice. Runs are installed and `dir_version` bumped
  before removing the cohort from visible frozen cohorts; a `ReleaseGuard` marks
  the cohort `Released` only after its tables drop, independent of worker
  health. Ordinary flushes do not cut at level-1 boundaries so flush output
  stays independent of compaction timing.
- **Large writes.** A `WriteBatch` charged at least `memtable_size / 2` with
  strictly ascending keys, or any batch charged over `memtable_size` (sorted by
  operation positions, keeping the last operation per key), builds runs directly
  outside partition locks with placeholder sequences. Before publishing at one
  overridden effective sequence, it drains earlier frozen cohorts, freezes and
  flushes the accepted active cohort whenever any active key falls inside the
  batch's `[lo, hi]` key range (and drains any later table sharing a batch
  key), and waits for room below `LEVEL0_STOP`, preserving atomicity. If batch
  keys are rewritten after a drain, the batch closes a gate on its own keys
  until it publishes or fails, so one more drain is the last. Every write path
  checks the gate under its partition lock before taking sequence numbers: a
  write or batch touching a batch key waits and lands after the batch, while
  writes of other keys proceed. In a write-queue group, a gated request steps
  out with the observed gate generation, waits outside the queue until the gate
  opens and resubmits, so other keys in the same group are not held back.
- **Levels and generation cascades.** Level 0 holds flushes in publication order
  and may overlap; deeper levels are sorted and strictly disjoint with dynamic
  targets scaled by `level_ratio` (default 10). The minimum level-1 target
  is four full runs sized at the bottom level’s compression ratio. Until a
  full run’s worth of merge history is available, the estimate uses flush
  or existing run sizes. Level 0 has one owner
  (`src/engine/level0.rs`): the run directory's per-flush catalog is its only
  list of runs, so publication, checkpoint and catalog order are one sequence,
  and its physical bytes and flush tickets change only through its named
  operations (add a flush, replace a run, merge a tail). Bottom runs obey a
  normalisation invariant: every bottom run that no older overlapping run
  contests holds zero sequence numbers, no key filter, no tombstones and no
  dead versions, however its records arrived. Level 0 opens a generation
  cascade at 4 flush tickets when every deeper level is empty, otherwise at
  `COMPACTION_TRIGGER = 8`; writers stall at
  `LEVEL0_STOP = 2 * 8 + 4 = 20` (room for one generation compacting, the next
  accumulating, and deeper cascade steps; up to 22 with 2 pending frozen
  cohorts). A cascade first processes its generation's level-0 runs — moving
  disjoint runs by relabelling into intermediate levels, or into the bottom
  level only when already normalised; unnormalised disjoint level-0 runs
  entering the bottom level rewrite directly and absorb adjacent under-full
  bottom runs whose combined logical length fits one target run (re-packing
  sub-segment runs rather than copying them forward), while overlapping generations
  merge with overlapping level-1 runs. It then compacts overfull deeper levels
  (`1..last`, highest `bytes / target` score first), cleans uncontested
  unnormalised bottom runs, and coalesces contiguous adjacent runs whose
  combined logical length fits one target run (bounded by `level_ratio` full
  runs overlapped below when above the bottom), until idle. Uncontested
  unnormalised bottom runs and fitting neighbours are also scheduled outside
  cascades as ordinary compaction work, so normalisation does not depend on
  idle periods. Cascade steps and their output depend only on the flushes
  published, not on builder count or when the worker runs.
- **Pressure, quiet settle and pieces.** Under `memory_limit` pressure,
  `plan_reclaim` runs eagerly (`trigger = 1`), rewrites isolated runs that hold
  tombstones or old versions (or any unnormalised bottom run), and lets
  overlapping level-0 runs
  join a merge oldest-first up to optional fan-in bounds (32 inputs, 256 MiB
  source bytes and the shared parallel workspace allowance), counting only
  source bytes against the byte bound. The
  build workspace bound (`B`) is 64 MiB per configured builder, capped at one
  eighth of `memory_limit` when set. Every flush, compaction, ingest and
  training build charges `Account::BuildWorkspace` in the engine's one build
  ledger. Only flush slices and compaction pieces count toward `B`.
  When neither has workspace charged, the highest-priority eligible flush,
  piece or training attempt can start even if its workspace exceeds `B` or
  `memory_limit`. Otherwise, the new
  workspace plus total charged memory must fit the limit, if set. Flush
  slices and pieces then share `B`, with pieces leaving room for one flush
  slice. A flush waits for admission when it has no running
  slice and tries without waiting for each additional slice.
  When ordinary work is idle and either level 0 is non-empty or active
  charge reaches `memtable_size / 8`, the compaction worker waits 5 quiet
  seconds (a write starts them again; a pending flush defers them), then flushes the active cohort (aligned to the oldest level-0 group's
  level-1 cuts so tail slices coalesce in one settle) and promotes level 0 under
  the same bottom-level normalisation rules.
  Level-0 → bottom merges split into key-range pieces (~1 target bottom run)
  built concurrently on the builder pool by up to `background_threads` within a
  shared output allowance. Before piece planning, a level-0 → bottom merge
  omits any bottom run strictly inside the sources' key span that holds no
  level-0 key, is already normalised, uses the keyspace's active dictionary
  and carries a prefix filter of its current rule (or none if the rule is
  `PrefixFilter::None`); mandatory piece boundaries around the
  omitted runs keep every published window ordered and non-overlapping. Piece planning, the same for any thread count,
  weights each indivisible bottom run by its stored bytes plus overlapping
  level-0 block bytes and cuts level-0 ranges outside bottom runs into balanced
  ~1-run pieces at index fence keys, so both bottom-heavy and level-0-heavy
  merges keep builders busy without creating short trailing runs. A merge
  without a publication cut keeps one output reservation if its bottom
  input exceeds the piece budget. All builders of that range draw from the
  same reservation and retry together on exhaustion. A smaller bottom input
  without a cut takes the ordinary build path.
  Admission gives priority to flushes, then
  reclaiming pieces, ordinary pieces and training, oldest first within
  each class. A piece's output request is what its builder reserves, estimated from its
  inputs: their stored bytes plus an eighth for recompression, 64 bytes of
  held metadata per input block, and per output run its footer, fixed fields
  and two keys sized by the longest input key-range endpoint, capped at
  `MAX_KEY_LEN`. Builders reserve each
  index entry as appended, so only compressed frame sizes are estimated; a
  piece that outgrows its request retries alone with a doubled request.

## Keyspaces

Each keyspace has a name, an internal `u32` ID (never reused; up to `2³² - 1`
lifetime, 4096 live), and its own runs, levels, `RunDirectory` and byte counts.
Memtables, sequence counter, memory budget, chunk pool, workers, builder
allowance and reader buffer registrations are shared.

- **Memtable prefixing and partitioning.** Memtable keys are
  `LEB128(id) ++ key`, compared as composite `(prefix, key)` without allocation.
  Because LEB128 is prefix-free, keyspaces occupy disjoint ordered ranges and a
  cross-keyspace `WriteBatch` commits atomically in one sequence range.
  One engine-wide [`Options::partition_key`](docs/options.md#partition_key)
  routes every keyspace's keys by hashing only the extracted slice, so matching
  entities co-locate across keyspaces. Runs hold no partitions and do not
  depend on `partition_key`. Each keyspace instead stores its own optional
  declarative [`PrefixFilter`](docs/options.md#keyspaceoptionsprefix_filter)
  (persisted in the manifest and shared atomically with handles).
- **Flushes and scheduling.** Flushes split at keyspace boundaries and skip
  records of dropped keyspaces; no run holds two keyspaces. Each keyspace sizes
  its own levels from its bottom. The compaction worker scores every keyspace
  (priority classes: `LEVEL0_STOP`, then cascades and overfull levels, then
  uncontested bottom normalisation weighted by bytes, then neighbour
  coalescing; ties go round-robin; under memory pressure, highest reclaimable
  bytes wins).
- **Drop and recreate.** Dropping takes every partition write lock and the
  shared lock (it does not wait for flushes or compactions; each checks the
  keyspace when publishing), removes the keyspace from the catalog and retires
  its runs (live snapshots keep reading them). Handles and batches carry the ID
  and atomic live flag, so recreating the name gets a fresh ID unreachable by
  old handles.

## Runs

A run is an immutable sorted file image held in pooled 1 MiB chunks and built
from sorted records with bounded raw buffering.

- **Blocks.** Blocks separate record metadata, prefix-compressed
  key suffixes and values, with restart keys every 16 records.
  Per-block flags omit all-zero sequences and repeated value tags, and select
  one-byte key lengths when possible. When every record in a block holds a
  value of the same width in 2–64 bytes across at least 4 records, a per-block
  flag stores the values section as byte planes (byte 0 of every value, then
  byte 1, and so on) below the codec, so dictionary training and compression
  see homogeneous byte lanes while point lookups and scans gather only the
  touched record's bytes into a 64-byte inline buffer. The raw block length
  targets `block_size` using actual encoder observations with the captured
  keyspace dictionary; see [block sizing](docs/options.md#block_size) for the
  cap and oversized records.
- **Dictionaries.** Each keyspace can have one active immutable trained
  dictionary. Flush, ingestion and compaction builders capture
  its `Arc` before encoding a run; each run retains that dictionary by ID.
  Runs and snapshots keep older dictionaries alive until their last reference
  disappears. Dropping a keyspace prevents an in-flight trainer publishing.
  No rewrite is scheduled to retire a dictionary.
  **Training opportunities follow compaction progress.** After every published
  compaction step and whenever nothing is due, the worker tries to claim an
  eligible keyspace in ascending ID order, subject to build admission. Writers stop at the level-0 stop until a step publishes, bounding
  further flushes before another selection opportunity once any attempt in
  flight ends. This is not a per-keyspace service bound: earlier eligible
  keyspaces can win again. The worker tracks one training attempt per engine
  (`worker::Attempt`), a builder-pool task
  queued with compaction tasks: flush tasks go
  first, compaction tasks submitted later wait behind it, and a coordinator
  builds its own tasks when no thread is free. Its own length is bounded work
  (the sample below), not bytes ingested. Before a step that builds runs, the
  worker waits for the attempt, so that the step encodes with what it adopts,
  until it ends or waiting would hold up writers: level 0 reaches the
  compaction trigger, well before the stop, or a writer asks for memory
  relief. Flush coordination can continue while training occupies a builder.
  With nothing due, a pass ends without waiting for the attempt, which then
  changes only later builds; waiting for compaction does not wait for it.
  Sampling and training run outside catalog locks;
  explicit flushes and compactions continue using the captured dictionary.
  The target is `clamp(stored / 16, 16 KiB, 256 KiB)`, with no training below
  256 KiB stored. A bounded, evenly distributed sample contains at most
  `min(100 * target, 24 MiB)` raw bytes, including chunks across oversized
  records, and less where the build bound is smaller (see
  [Memory and admission](docs/guide.md#memory-and-admission)). A cached bounded-byte weight per run selects evenly spaced block
  ordinals without walking every block header; sampling visits the run list
  and only the selected blocks. Recovery rebuilds two `u64` totals per run:
  bounded sampling weight and raw block bytes. Both are charged as held
  metadata. A tenth of sampled blocks is held out.
  A drift-triggered job samples the newest runs covering one observation
  window, so old schemas do not dominate retraining. A candidate must improve
  both the current dictionary and no dictionary by 3%, including amortized
  dictionary bytes over the same raw block representation; otherwise the
  current choice remains, or becomes no dictionary if that improves it by 3%.
  Encoders probe without a dictionary every 64th block. Attempts are at least
  `max(32 MiB, 128 * target)` newly encoded bytes apart. After an attempt that
  changed the choice, the next is due once as many bytes are encoded as the
  keyspace's runs held raw at that attempt, so a growing or rewritten keyspace
  is reconsidered each time its data doubles or turns over; after one that
  kept it, once twice as many bytes are encoded as that attempt waited for,
  so unchanged data is reconsidered ever more rarely. Either wait is at least
  16 times the bytes the attempt sampled: training costs more per byte than
  encoding, so this bounds repeated training by a share of the encoding
  between attempts. A 20% stored/raw ratio
  rise together with a 40% loss of dictionary gain, or with no active
  dictionary a 20% ratio change, also makes one due. Each reopened keyspace
  may attempt once. The byte baseline is captured when training is claimed, so encodes completed during training
  count toward the next window. Recovery establishes a fresh observation baseline.
  Bytes and owned prepared compression/decompression tables are charged once
  through a shared ledger, including retired dictionaries held by snapshots.
  Safe owned Zstd constructors retain internal content copies. All
  encoding and decoding share the immutable prepared tables, which encoders
  attach instead of copying them for each block. Training reserves
  `2 * sample + largest_block + 13 MiB` workspace under the
  [build admission rules](#data-flow). If admission fails, the worker skips
  the attempt and keeps the observation window open.
- **Frames, index and filters.** A frame carries an 8-byte header: the layout
  and decoded length, then CRC-32. Zstd payloads store no header byte the
  frame header or index determines: the frame header and the header of a last
  compressed block are omitted; decoding rebuilds them in a reused buffer (see
  `src/run/mod.rs`). The run
  footer records its dictionary ID, bound by the index checksum. CRC-32 is
  verified on every compressed decode. A
  sparse prefix-compressed index stores upper separators between blocks, with
  whole-key restarts every 16 entries and rebuilt `u64` search heads. The
  final key remains the exact maximum. Recovery checks both sides of each
  separator; copying a compressed block recovers its exact maximum with the
  existing merge workspace before indexing it in a new run. Non-bottom runs
  carry a blocked Bloom filter (10 bits/key, 512-bit blocks). When a keyspace
  configures a [`PrefixFilter`](docs/options.md#keyspaceoptionsprefix_filter),
  runs built for that keyspace also carry a prefix filter: the same blocked
  Bloom over the distinct prefixes found in its records (10 bits per distinct
  prefix), built unconditionally on non-bottom runs (so scattered-update level-0
  flushes still prune beside writers) and kept on bottom runs when at least 16
  records share each distinct prefix (at most 0.625 bits per record per kept
  level). Under `PrefixFilter::SegmentsUpTo { delim, count }`, levels
  `1..=min(count, 64)` share one Bloom filter per run (distinct levels carry
  different delimiter counts, so slices never collide across levels); each level
  is gated independently on bottom runs, tight build budgets drop the largest
  level first so coarser levels survive, and each run records a 64-bit mask of
  kept levels so a scan makes a single Bloom probe at the deepest kept level
  present in its shared prefix. Building
  it holds 8 bytes per distinct prefix; a compaction builder reserves the
  remaining hash workspace on bottom runs (or a quarter on non-bottom runs),
  with a 64 KiB floor beyond admitted workspace. A copied settled block is
  walked for its prefixes under the output run's rule while its exact maximum
  is recovered, so a rule change never leaks an older rule's hashes. The filter
  is tagged with the canonical `u64` encoding of its declarative rule (0 for
  none); because rules are declarative, every build path builds them without
  calling user code, recovery validates every persisted prefix filter against
  the rule decoded from its own tag (for `SegmentsUpTo` it also rejects an
  empty kept-levels mask or one with bits beyond `min(count, 64)`, and checks
  each key's prefixes at the kept levels only), and probes match only when the
  run's tag equals the keyspace's current rule tag.
  Every run records
  sequence bounds and per-block settled record counts (all sequence 0, no
  tombstones).

### Waiting runs

The internal keys-first engine uses a single worker pool for flushes, key
merges, gathers and folds. The planner allows two frozen cohorts. The first
worker chooses cuts outside the scheduler lock and records the highest key
per keyspace in cohort order, including deletions. A range wholly above that
watermark extends packed data directly, omitting deletions that cannot
shadow any older key. With no watermark the worker
checks whether the first few keys in each partition have ascending write
sequences. If they do, it predicts an append and writes packed data.
Otherwise the first table joins the waiting runs, avoiding a separate
stripe for the start of a random load.

Bulk ingestion builds packed files directly and drains earlier frozen
cohorts and overlapping active keys before publishing all affected
pictures together. A sorted batch borrows the caller's keys unless
a table needs checking. Once the key gate excludes active overlap, the
last drain holds back new freezes so unrelated writes cannot prolong it.
Disjoint appends extend the newest free stripe.
An overlapping batch seals earlier waiting rows and takes its place
above them as an already completed gather.

One worker at a time can train a dictionary in the background. It samples
packed blocks when enough are available. Before that, it can try once with
sampled waiting rows encoded into the packed block layout. For a target
below the maximum dictionary size, that first sample is limited to the
stored waiting bytes or the minimum training window, whichever is larger.
Training reserves a tenth of the sample for comparison. With no active
dictionary and a training set of full chunks spanning at least 128 KiB,
workers first try compressing adjacent chunks together. If no 128 KiB
window or final partial window shrinks, they skip training and keep the
usual retry and drift checks. Later attempts use the packed data and track
changes in compression and dictionary benefit.

A waiting flush produces a prefix-compressed key stream with a filter and
checksummed restart groups. Neither the stream nor its value pages store
sequences.
Merges and gathers take adjacent rows oldest first. Within a row files
are disjoint, so the last input containing a key always wins.
Four-byte values and eight-byte values with either four-byte half all
zero fit directly in the key stream's four-byte address field. A length
tag selects the reconstruction. Other nonempty values have a local source,
frame and slot. A page fills up to
32 KiB or 64 values, with only the occupied slots in its offset directory.
For fixed-width values of 32 to 512 bytes a Zstandard flush starts with
1 KiB of payload per page, keeping at least four values together when
available. It returns to the full window for the rest of the slice when
the width varies within a page, a value outside that range arrives, or a page
compresses to an eighth of its input or less.
A singleton can exceed the byte limit and needs no directory. Empty values
and deletions need no page. Each source retains its dictionary.
Temporary Zstandard pages use level 1. The trainer prepares a separate set
of encoding tables for them, falling back to the ordinary level 3 tables
if preparation fails. Both encodings share the same decoding tables.
Merges and gathers read a span of keys out of whole files.

A wave seals when its waiting reservation reaches an eighth of the raw
bytes in stripes and waiting rows together, with a floor of one table
budget. Cheap waiting pages therefore need fewer gathers. The ceilings
are 1,024 cohorts, their raw-byte allowance, or a reservation equal to
one sixteenth of that allowance. A fresh file reserves its charged
key stream, restart index, filters, source descriptors, page indexes
and encoded value backings. Empty values and deletions need only the
key stream and its indexes. Each entry takes at least seven encoded
bytes. An independent ceiling of one record per byte of the table
budget limits the number of winners a gather may need to process.
The reservation remains with a part until its gather completes or its
keyspace is dropped. At twice either the byte or record allowance, workers finish
sealed work before claiming new flushes. An open wave alone cannot block
flushes if dropping a keyspace shrinks the allowance. Already started cohorts can finish;
merges, decoded-page workspace and snapshots have their own allocations.

A key run is written in about 16 files or more, unless they would be very small.
A file is the unit in which keys and values are freed, so a later job that
works in key order holds back about a file's width of each run. A merge
renumbers surviving sources. Flush slices keep allocations of their own until
a merged file refers to enough of them to fill a pool chunk. It then copies
the compressed pages it refers to, so a chunk spans no more keys than its file
and neighbours share no slice afterwards. The charge follows the backing
through its last reference, including snapshots.

Waiting-value scans retain up to 64 decoded ordinary pages (at most 2 MiB),
one current page per source. A new source at capacity takes the oldest
slot in rotation. Oversized values use a separate scratch buffer. Point reads
retain only their current decoded page.

A gather streams winners directly into the ordinary run builder. It keeps
up to 40 MiB of ordinary pages in the same rotating cache, reused across
consecutive gather pieces and released when leaving gathers or going idle,
enough for a page per table in a full wave plus some overlap between slices.
Packed stripes store zero sequences. Their groups enter scans and folds
newest first. A fold into the bottom can copy a winning singleton larger
than the raw block cap after checking its checksum, if the dictionary
matches and no prefix hashes are needed. The key can still require a
decode to establish the winner.
New bottom files omit the whole-key Bloom filter, saving
about ten bits per key. A miss inside their bounds can therefore require
a block read. Waiting files keep whole-key filters.
Upper stripes built by workers keep them when the hashes fit. Under a
memory limit, each worker reserves and charges up to a 512th of the limit
(at most 1 MiB) for building the whole-key filter. A larger set of hashes
is discarded. The completed filter is charged with its file.
In these capped upper files, workers allow independently decodable keys
up to the frame header's length limit. A scan can then compare overlapping
files without first decoding their values.
Prefix filters are independent of that choice. In keyspaces configured for
prefix filtering, workers cap Zstandard blocks at 24 times the stored
target before compression, except for a single large record. This bounds
the work of starting a short scan in a densely compressed group.
Point reads reserve one
of their two decode buffers for the oldest row. A hit in a newer stripe
can then leave the current bottom block available for the next key.

A waiting row wins a tie with a packed file exactly when that file precedes
the row in the picture, even during out-of-order gather completion.
An ordered extension can cross waiting rows only above their highest keys,
including deletions. A checkpoint names packed files by physical backing and
records stripe order and the high key separately. The manifest also
lists waiting key files and their shared value backings. Key files carry
the original restart groups, filters and source offsets. A partial job
records its cuts, completed intervals, remaining input ranges and output
row. Recovery restores the open and sealed waves, rebuilds scheduler
counts and queues only unfinished intervals. Worker claims, memory
reservations and quiet deadlines start fresh. No checkpoint requests
a flush, gather or fold. With a memory limit, recovery reads one file
at a time and can refuse if temporary buffers will not fit. A directory uses the
storage layout of the engine that wrote its checkpoint.

### Wave admission

Given a limit `L`, leave `min(L / 12, 320 MiB)` for background work,
`min(L / 128, 32 MiB)` in whole free chunks and `L / 64` for deletes
(clamped to 512 KiB through 8 MiB and at most `L / 16`). Writers share
the remainder with all live and pinned data. Active cohorts rotate at
most every `L / 24` charged bytes, except for a larger single request.
Shorter arena pages reduce the unused space at the end of each partition.
Waiting files can reserve at most half the usable memory per wave.

Before each piece, subtract live charges and the reservations of other
workers. Allow two mean intervals of raw output, an open chunk, codec
scratch and a gather cache. The mean interval is at most `min(L / 48,
64 MiB)`. The cache holds at most `min(L / 32, 40 MiB)` and is released
between pieces. Each cohort in a wave needs one ordinary page slot.
For inputs averaging more than half a page per 64 waiting records, the
planner limits wave width to the slots in `L / 64` (at least one).
Smaller records may use the entire cache to combine short rotations. The last worker can shrink its cache and count the
open chunk towards one mean interval of output. The ledger tracks
allocations as work progresses. No decision assumes inputs will disappear
when a piece publishes.

If space runs out, finish frozen tables one slice at a time. With no
tables left, park rewrites until another request. Writers wait outside
partition locks and never wait for a parked worker. Work can overshoot
by a skewed interval, a large record or the last increments of concurrent
writers. The [guide](docs/guide.md#memory-and-admission) describes refusal
and recovery.

### Catalog

The scheduler owns the planner and catalogs. It follows the partition and
shared metadata locks and precedes the cohort queue. The last slice assembles
the files and sums their raw sizes outside the scheduler lock. Complete
cohorts publish in freeze order. Publication installs all the pictures under
these locks before removing the cohort. Readers take the current pictures from
a map with a lock of its own, held for a few pointers, so they never wait for
the scheduler.
Writers waiting for a slot sleep on the queue. Workers sleep on planner
changes, with one worker tracking the next keyspace silence deadline.
Writers press when the previous work is still outstanding at handover.
Otherwise workers are free to work ahead. After a second without a new
cohort the keyspace becomes still. If the active-tail watch is armed and
writes continued since the last check, workers check again a second later,
up to five seconds from handover. The watch covers the store, so writes in
another keyspace can also cause this bounded delay. An explicit settle
marks the keyspace still immediately.
It drains eligible work without advancing quiet time.

A keyspace folds the widest suffix in which the newer stripes together
weigh at least as much as the oldest. It waits for 64 newer stripes
while writers press or the last gathers drain after a load, and sixteen
during light writing. Writers pay for this work as they flush. New flushes
wait if one keyspace has more than that many stripes above a running
fold, more than sixteen sealed parts awaiting publication or more than
twice the current width threshold in a fold.
A slow first gather can release many younger stripes at once. A queued
fold can grow until its first claim. Jobs in flight may finish. Once still
and gathered, four stripes suffice for the same rule. With that work
drained, each stripe beyond the newest three outweighs all newer ones
together. For packed size P and smallest stripe m this leaves at most
3 + floor(log2(P/m)) stripes while the final pass waits. During writes
the corresponding allowance is sixteen or 64, plus work
in flight.

Size alone permits these folds. The next such fold taking a result
must at least double its weight, since the preceding stripe was heavier
than the entire suffix. Deletions can shrink an output. A separate
budget lets a still keyspace fold even earlier, when newer stripes
amount to half the oldest, or pay for a final pass over everything,
including a dictionary refresh. Each ordered extension earns one pass.
Waiting input earns three, except with an empty bottom where it earns
at most its reservation or one pass, whichever is smaller. Every fold
spends this balance first, charging the whole input even if files pass
through. A timer pays any shortfall for the final pass at one table
budget per quiet-tail period, rounded up to whole periods. Another
cohort cancels the timer. Reclamation can proceed independently.

When active tables reach an eighth of the table budget, a worker watches
for five seconds of silence or growth below a quarter of that threshold in
five seconds. It rechecks size and activity under the partition locks before
freezing this tail, provided no frozen cohort remains and the planner allows
progress.

A snapshot pins all catalogs and tables the same way a scan does.
For latest reads, each cohort carries the sequence reached under all partition
locks at freeze. After publication, equality with the write counter means
there are no newer tables to consult. Otherwise a point checks the tables
first.

Pinning the latest state takes no partition lock and writes nothing shared
(`src/engine/pins.rs`). A reader keeps the list of all tables, active and
frozen, and pictures of the keyspaces it touched, for as long as the
directory version stays the same. A read then only finds out how far each
table is committed, which is its cut. Each partition has a small log of its
last commits (`src/engine/commits.rs`), each a commit number and the sequence
number reached. A write group closes the logs of its partitions, draws one
number from the engine's commit counter, enters it in each log and opens
them, before it answers its callers. A point read takes the newest entry of
its partition's log. A scan reads the counter and takes from each log the
newest entry up to that number, waiting for a log only while it is closed, so
that its cut holds whole groups. It tries again with a newer number if a log
no longer remembers one so old.

Freezing shows the new tables and advances the directory version before
anything is written to them. Publishing changed files advances the version
between installing their pictures and removing the cohort they came from. A
reader looks at the version again after its cut, so it never misses a table
it needs. Reserving job inputs leaves cached pictures valid. A reader moves
its pins out during use and returns them only if the version still matches;
publications evict idle ones outside the scheduler lock. A scan keeps its
pins until the next reader call or drop. Multi-gets take one cut spanning
the routed partitions. They look up each distinct key once, walking files
newest row first in key order and decoding each admitted packed block once
per file. Catalog lookups and scans over published data take a private
admission lock and check the closed flag. Close sets that flag before
draining registered readers, so it also excludes readers registered later.

A non-bottom gather counts the raw bytes of retained deletion markers.
It samples one row in 1,024, including deletes, to estimate the size of
the records hidden in older stripes. A positive filter requires a point
lookup. Only the newest older value counts. An older deletion already
counted as a marker stops the search. At an estimated third dead, a
full fold costs at most three input bytes per estimated byte reclaimed.
This is an estimate, especially for uneven records or concurrent gathers.
A failed build returns its claim and parks the pool until an explicit settle.
A panic stops progress and is reported at close. Oversized outputs split
between distinct keys within the same claim.

Each keyspace has one immutable picture of rows below
the tables. Each row is a sequence of disjoint files indexed by shared B+
pages. A point lookup searches from newest to oldest, stopping at the first
hit including a deletion. A scan compares waiting and packed heap heads
before requesting the winner's value. Waiting files and packed runs build
the [keyspace prefix filter](docs/options.md#keyspaceoptionsprefix_filter)
as keys pass the encoder, including deletions. A matching rule may reject
the first file reaching the lower bound before either cursor seeks. A rule
change leaves older files readable and their mismatched filters unused.
Both cursors stop at the scan bound even when the remaining keys are
deletions. Snapshots keep their original picture.

The [caches](docs/guide.md#caches) use the same admission and charges on both
paths. For a picture, the last published table number is the record-cache
generation within that keyspace. A compaction preserves every answer and
keeps the generation. A latest get or multi-get checks tables first, including
tombstones. Snapshot gets bypass records. Both kinds of point get share
immutable packed blocks. Waiting pages use reader scratch with page addresses
valid only within a pinned read.

Starting a job only chooses weighted key boundaries. Both kinds of index
know the raw bytes before each fence, exactly or by share of the stored bytes,
so the samples grow with pieces times rows, not with data. Every piece stays
below twice the mean unless single fences or records weigh more. The input
rows stay as they are. A worker reads its interval out of the files that reach
into it and looks up the keys next to it in those that cross its ends.
Publication takes the interval out of each input row: covered files go,
crossing ones are replaced by views of what is left, and the output enters at
the inputs' age. Directory entries therefore grow only with unfinished
intervals. Beginning verifies the original roots. Only a gather or fold
covering the oldest data can discard deletions. Replaced pictures can be
released outside publication.

Diagnostics put waiting rows at level zero and align packed stripes from
the bottom across keyspaces. A physical backing counts once within a level.
The build counters group flushes separately from upper and bottom jobs.
Input counts once per job and output counts per published piece, including
data it shares with an input. Use compression counters for encoder work.
Sealing a backing transfers its charge to runs, so stored files do not
remain in build output after settling.

## Reads and caches

- **Run directory.** Immutable versions share B+ pages with the scheduling
  owner (`src/engine/directory.rs`, `src/engine/pages.rs`). Named publication
  edits copy index paths and O(levels) descriptors. Level 0 has an interval
  index for lookups and a weighted catalog of disjoint per-flush scan lists;
  deeper levels share their sorted run pages directly. A point read visits
  containing L0 entries and at most one candidate per deeper level, so at most
  one range-rejected candidate per deeper level exceeds the whole-set maximum
  overlap. Those candidates cause no filter probe or decode. Every publication
  that changes the run set gets a unique process-wide `generation`; a
  level-only move keeps the old one, since it changes no run's records.
  Snapshots keep their own roots.
  Per-reader `ReaderCache` slots cache the shared `Directories` catalog and
  clear when runs retire. A read moves the catalog out of its slot while
  decoding and returns it only if current, so clearing never waits for a read.
  Live membership and per-level/per-keyspace physical backing counts update
  by named acquisitions and releases; aliases count once in each owner's
  totals. Retirement pruning advances a bounded cursor. Recovery stages these
  owners before taking the shared lock.
- **Split blocks.** A block stores its lengths and keys before its values. With
  a dictionary, the Zstd frame of a block with at least 8 KiB of values is
  flushed between the two, so the lengths and keys decode alone; values may
  still refer back to the keys and decode with them. In compacted runs, a block
  stays whole if its compressed keys exceed a quarter of the target stored
  length, where the flush costs more bytes and saves less. Fresh leveled
  flushes and capped upper wave files allow up to the frame header's
  1023-byte bound. Capped bottom wave files allow a third of the target
  to reduce full decodes on misses without a whole-key filter. Any block longer
  than 128 KiB stays whole, which bounds the encoder's copy of its input
  (`src/run/codec.rs`). Readers
  decode the keys first where a value may not be needed, and both parts at
  once where it probably is:
  - A scan over several runs starts with keys in every filtered run's block it
    seeks to, and decodes values once the merge stops on one of the block's
    records; the run's next block is then decoded whole. Unfiltered bottom
    runs, a scan over one run, and a merge decode whole blocks from the start.
  - A point read decodes whole blocks of runs whose key filter let the key
    through. Bottom runs have no such filter: there it starts with the keys
    after three consecutive absent lookups, and otherwise decodes whole blocks,
    which is cheaper for a key that is there.
  - Merges that copy a block decode only its keys to find its last one.

  The CRC covers both parts and is checked before either is decoded, so
  changed bytes are always reported. A read that needs no value does not notice
  values that were written wrongly under a valid CRC; recovery decodes and
  checks both parts.
- **Reader buffers.** One idle set per thread and engine reuses decoding
  storage, contexts, directory registration and result vectors. Its retained
  Rust capacity is charged on return, and released on checkout, clearing or
  thread exit. Convenience gets borrow the buffers in place: once warm, the
  unchanged capacity makes no shared ledger write. Native contexts and
  checked-out reader buffers are outside this charge.
  Engine drop clears registered idle slots; thread exit frees its slots. Weak
  lifetime tokens distinguish engines without keeping their state alive.
  The two point-lookup buffers also memoize decoded blocks by a never-reused
  process-wide backing identity and block index. Hits skip decompression and
  checksum work while preserving run search order and sequence overrides. A
  memo of a block's keys alone answers absent keys; finding a key there decodes
  the values.
  They own bytes, never runs. Memoization admits any decoded block up to the
  buffer trim bound (1 MiB per buffer, at most 2 MiB across both point-lookup
  buffers per idle thread/engine set), retaining no bytes beyond the scratch
  capacity already reused up to 1 MiB per buffer; larger single-record buffers
  are neither memoized nor retained on return. A point-lookup slot can also
  borrow an immutable block shared with the block cache; its payload
  contributes zero to reader capacity and the reader memory charge. Decoding
  into the slot drops the shared block and reuses the slot's owned scratch,
  and returning buffers idle retains shared blocks only while the cache still
  owns them, checked by an atomic membership flag rather than reference counts.
  Eviction clears that flag; an idle set may pin up to two blocks evicted
  after it went idle, uncharged, until its next read or thread exit. Scan and multi-get
  workspaces include their retained Rust capacity in the same idle charge.
- **Point lookups and multi-get.** A latest-state get probes the active memtable
  under its key's partition read lock. If the lock is busy during a
  [multi-partition batch](#concurrency), the get can instead try the
  partition's job mutex once and copy a live keyspace's active record
  (including a tombstone) whose sequence precedes the group's reservation.
  Any other result requires the ordinary lock. After an active miss the get
  releases the lock, checks
  any visible frozen cohorts in `CohortQueue` (skipped with one atomic load when
  none are frozen), and searches the keyspace's `RunDirectory` (at most one
  candidate per group by binary search, pruned by key range, Bloom filter and
  sequence floor before decoding one block per admitted candidate into reused
  buffers). Each block a lookup decodes is at most its run's raw cap plus one
  record (an oversized single record occupies its own block); a get on settled
  data (disjoint runs with at most one candidate per key) decodes at most one
  such block, while overlapping runs (for example, a miss that passes multiple
  L0 Bloom filters) may decode one block per admitted candidate.
  `multi_get` routes keys by partition, sorts them and decodes each block once
  per call.
- **Record cache.** Opt-in (`record_cache_size`), 16 mutex-sharded maps with a
  second-chance eviction queue and second-miss admission filter. A latest-state
  get or multi-get that misses memtables probes the cache with the exact
  `RunDirectory::generation` it is about to read and stores found values or
  absences tagged with that generation, if the ledger has room below the
  writer ceiling. Any publication that changes the run
  set produces a new generation, so stale entries are never served and
  writes/publications do zero cache work. Older-generation inserts never
  overwrite newer entries. Dropping a keyspace sweeps its entries out of every
  shard. Snapshots skip the cache.
- **Block cache.** Opt-in (`block_cache_size`, `src/run/cache.rs`): decoded
  blocks keyed by backing identity and block index, so an entry never goes
  stale and publications do no cache work. A point or snapshot get whose
  block misses its thread's memo probes one shard mutex (shards are a power of
  two, about four per CPU, merged until each holds 16 of the largest
  multi-record blocks). A hit clones the block's `Arc` into the memo slot
  under the lock. On a miss the shard records the hash in its
  [first-request filter](docs/guide.md#block-cache) if space permits.
  A second miss decodes the whole block outside the lock, copies it into an `Arc`
  and inserts it, evicting by CLOCK, if the ledger has room below the writer
  ceiling. Each shard charges the `Cache` ledger
  account in steps of a sixteenth of the shard, so steady traffic writes no
  shared ledger line. Writers that need memory shed both caches in proportion
  to their charges. A backing lazily allocates one residency bit per block on
  its first admission. Admission sets the bit and eviction clears it under
  the owning shard lock. Final backing drop queues its bitmap, after all
  snapshots and bounded aliases release it. Admissions and shedding take
  the retired queue and release its lock before removing blocks; publication
  and backing drop never wait for removal. Removal visits only the retired
  run's bitmap words and set bits. Multi-gets, scans and uncompressed frames
  bypass the cache.
- **Scans and conflicts.** A scan whose prefix, or the common prefix of its
  range bounds, contains a complete partition key snapshots one partition;
  other scans snapshot all partitions. A snapshot takes only shared partition
  locks, and only while it notes each table and its last sequence number.
  Scans merge the memtables in a heap (dropping empty and exhausted tables
  so per-record merging visits only active sources) with one cursor per disjoint
  directory group, deferring unopened runs until their key range reaches the
  merge frontier. When every key in bounds shares one prefix under the
  keyspace's current `PrefixFilter`, a group whose run at the seek target carries
  a matching-tag prefix filter that rules that prefix out decodes nothing: that
  run lies above the bounds, and so do later ones. Under `SegmentsUpTo` the
  prefix probed in each run is the one at that run's deepest kept level
  complete within the shared bytes; a run that keeps none of those levels is
  read. Identical copies of an update deduplicate; differing copies
  at the same key and sequence fail with `ErrorKind::Corruption`.

## Memory accounting

`memory_limit` caps charged memory at admission, not through an allocation
hook; see [Memory and admission](docs/guide.md#memory-and-admission) for the
components summed in `Stats::memory_used`, the shares, the
`Open`/`Full`/`Refused` states, dictionary training and the overshoot bound.
Shared sources count once. Maintenance (flushes, compaction, checkpoints) is
never refused so reclamation always makes progress.

Builders charge emitted frame bytes and output metadata as they grow. Finishing
hands the charge to the immutable run backing; retirement moves it to the
retained account and the last backing reference returns it. Bounded views share
one charge. Run usage needs no retired-source scan. Directory pages hold their
own allocation charges through final drop; shared versions count each page once.
Idle reader slots hold a charge that changes only with retained capacity.
The ledger reads checked-out pool slack from shared partition counters;
capacity changes only at chunk checkout and return, while appends update the
partition's existing used-byte counter. Chunks keep those counters alive through
final drop, including when they outlive the pool.
An active table reserves credit in 64 KiB
steps before insertion and spends it under its existing partition lock. Unused
credit is less than one step per active partition and is returned at freeze.
Frozen tables carry exact charges; publication moves them to the retained
account. A view holds its whole table, which its last reference releases, so
a forgotten snapshot or scan holds at most the active tables of its time, one
`memtable_size` in all, the frozen cohorts and the runs.
Workspace upper bounds, dictionaries and cache shards hold
charges in one per-engine ledger (`src/ledger.rs`), whose per-account atomics
are read without a lock. Admitting an `Open` writer or a cache entry reads
only ledger totals,
without catalog or pool locks or a retired-memtable scan. Writes between
credit refills make no shared ledger write.

A writer to one partition, alone or leading a group, is admitted in one loop
(`admit_at`): under its partition lock it checks the level-0 stop, the
partition's pacing debt and memory, in that order. Any wait releases the
lock, and all three are checked again once it is retaken. Multi-partition
batches make the same checks in the same order over all their partitions
(`apply_wide`); a combined group that would have to wait splits, so that each
caller waits alone. The stop is a hold with no grant, and it and the credit
hold share one wait: request a compaction pass, and another whenever one ends
with the hold in place; after a failed pass or a stopped worker the writer
compacts itself. Memory has one wait too: a writer over its ceiling asks for
relief and waits; the compaction worker relieves before its next step,
freeing memory or deciding that nothing more can be freed, and one relief
answers every writer waiting when it starts (see
[Memory and admission](docs/guide.md#memory-and-admission)). Relief
compacts first while level 0 is at its stop and finishes the worker's own
training attempt before waiting for builds in flight. If another rotation
fills the last cohort slot, relief waits on the ledger for room and takes
over unpublished cohorts if the flusher fails. Relief sees a build in
flight only through the ledger, so every build holds a non-zero build output
or workspace charge through publication. An ingestion keeps its key scratch
charged. A compaction returns its parallel build slot after encoding and
keeps one byte of workspace charged until it drops its retired inputs.
Admission waits for level 0, pacing and memory use the
ledger. Returned or shrunk charges, publications, compaction steps, relief
answers and pass ends wake its waiters. Writers also wait directly on the
cohort queue for room or release, on ingest gates and on replies from the
partition write queue or the multi-partition batch queue.

## Checkpoints

A checkpoint flushes nothing. In one section under every partition lock and
the shared state lock it pins the runs, the frozen cohorts not yet published
and a view of each active table at one sequence ceiling, then writes
files outside those locks; level 0 is unchanged. Each run is written once
under a stable `u128` ID (exact run bytes, key and prefix filter words — with
an 8-byte kept-levels mask prepended to the prefix filter words for
`SegmentsUpTo` — the prefix filter rule's tag, the key filter length and a
CRC-32) and reused by later
checkpoints. Memtable records go to table files. Each cohort has a `u128` ID
from the run-ID space, taken when its tables become the active ones. For each
unflushed cohort, a checkpoint lists the previous commit's table files of that
cohort (if all are present at their lengths; otherwise it writes the cohort
in full) and adds one file with the cohort's records whose sequence numbers
lie above them. So a checkpoint writes the records changed since the previous
one. A cohort published since is in the runs and leaves the manifest; its
files are collected like runs. Commit protocol: sync new run, table and
dictionary files, `runs/`, `tables/` and `dicts/`, `MANIFEST`, generation
directory and parent; write and sync `CURRENT.tmp`, rename over `CURRENT`,
sync parent; then GC files outside the union of the new and previous
manifests. Recovery reads only `CURRENT` and validates every frame,
dictionary, record, filter and cross-run copy. Then, for each cohort in the
table files, it checks that every live record is newer than any run version of
the same key, routes the records to the opening engine's partitions,
skipping dropped keyspaces' records, sorts each partition's by key, keeps
each key's newest record and builds a frozen table from them leaf by leaf.
The cohort returns frozen under its ID, so checkpoints list its files again,
writing nothing for it, until the flush worker publishes it.

Table file format 1 (little-endian): magic `TSRTBL\0\x01`, file ID and cohort
ID (`u128`), range `from` and `to` (`u64`); records of stored-key length `u32`
(bit 31 tombstone), value length `u32`, sequence `u64`, stored key (keyspace
prefix and key) and value, each with a sequence in `(from, to]`; record count
`u64` and a CRC-32 of everything before it.

Run format 6, manifest format 4, table file format 1, dictionary file format 1
and CURRENT format 1 are accepted; older run and manifest formats are
rejected. Dictionary files
contain magic `TSRDICT1`, ID `u64`, content length `u32`, trained bytes and a
trailing CRC-32. Recovery validates them before any run. The manifest lists
each keyspace's active ID and every dictionary referenced by its runs.

Manifest format (all little-endian, trailing CRC-32):

```text
header (92 bytes)  magic "TSRCKPT\x01", version 4, flags (bit 0: metadata present);
                   generation, sequence ceiling, run records, next run ID,
                   previous generation (u64 each); next keyspace ID, keyspace
                   count, keyspace-table bytes, run count (u32 each); bounds
                   bytes, metadata bytes (u64 each); table-file count (u32)
keyspace table     per keyspace, ascending ID: ID u32, level depth u32,
                   active dictionary ID u64, prefix filter tag u64, dictionary
                   count u32, name length u8, name; dictionary entries (ID u64,
                   file length u32, CRC u32)
run entries        80 bytes each: run ID u128, keyspace u32, level, flags,
                   sequence override, flush group, file length, run length,
                   CRC, two bound lengths, dictionary ID; grouped by keyspace, level, flush
table entries      68 bytes each: file ID u128, cohort ID u128, from, to, records,
                   file length (u64 each), CRC u32; cohorts oldest first, each
                   cohort's files together with adjoining ranges
bounds, metadata   bounded views' keys, then the application metadata blob
```

Recovery checks version before length and rejects unknown/duplicate keyspaces,
IDs `>= next_keyspace`, malformed tables (`> 4096` keyspaces, bad names,
depth outside `1..=64`, unsorted IDs), out-of-order runs, and table files whose framing, ranges
or sequence order disagree as `ErrorKind::Corruption`.

## Concurrency

- **Lock hierarchy.** Separate locks guard checkpointing, flushing, compaction,
  each partition `part[0..K]` and `SharedState`, strictly ordered as:
  `checkpointing → flushing → compacting → part[0] → … → part[K-1] → shared`
  (asserted in debug/test builds by `lock_order`).
- **Per-partition write queue.** Each partition pairs a writer-priority RwLock
  with a cache-line-aligned `WriteQueue` holding an atomically encoded
  `Phase { Idle, Applying, ApplyingWithWaiters, Closed }` and a FIFO waiting
  list of tickets under a leaf mutex (`src/engine/write_queue.rs`). When the
  queue is `Idle`, a writer transitions it to `Applying` atomically without
  locking the mutex, copying, or allocating, and returns to `Idle` the same
  way when no tickets arrived. Under contention, writers build their ticket
  outside the mutex, transition `Applying` to `ApplyingWithWaiters` while
  enqueuing, and poll an atomic readiness flag briefly before parking on the
  ticket's condvar. These tickets poll independently of reader contention.
  The active applier drains up to 64 groupable requests
  (capped at 1 MiB of payload), admits the group once, applies each fitting
  run in one sequence allocation, and hands `Lead` to the next waiting ticket
  (or returns to `Idle`). Requests larger than 1 MiB (or batches at or above
  `bulk_ingest_min`) queue without a copy and apply only when promoted to
  `Lead`.
- **Shared-line layout.** Data written by one core leaves every other core's
  cache, so the engine's shared state is grouped by writer and rate, each
  group on 128-byte-aligned lines: per-partition state; the sequence counter
  and coarse active charge (written by every write); the level-0 and
  directory-version gates (read by every operation, written about once per
  memtable); `CohortQueue` (with its reader-side frozen flag separated from its
  queue lock and waits); the state lock, the compaction and ingest-gate signals
  and resource progress (written by scans, waits or background work); and the
  settings, which are only read. The `diagnostics` feature counts each
  operation's writes to shared memory (`diagnostics::shared_writes`).
- **Builder pool.** `background_threads` threads start with the engine and
  build the tasks of flushes and compactions, flush slices before compaction
  pieces and dictionary training attempts; no thread is spawned per job. The flush worker and the compaction
  worker still decide what to build and publish it, one flush and one
  compaction at a time. Tasks own what they read (cohort, runs, dictionaries),
  since safe Rust lends nothing to a long-lived thread. A coordinator collects
  its tasks' results and, whenever the idle builders cannot take every queued
  task (busy, stopped, or woken for other jobs' tasks), runs its own unstarted
  tasks, so no job waits on a task nobody can start. A piecewise merge's
  coordinator does so only while none of its pieces builds, so it stays free
  to start and publish pieces as others finish.
  A job with one publication can still divide the build at index keys.
  Each estimated full run of input gets a task, with the remainder in the
  last task. The estimate excludes index and filter bytes and allows for
  one straddling block per input, up to a sixteenth of a run. Equal keys
  stay together. The coordinator assembles the results
  in key order. Single-output neighbour merges stay intact. The workspace
  charge covers planning and every active builder. If the index scratch
  cannot fit, or only one builder fits, diagnostics report `workspace`.
  A task's panic resumes in its coordinator after the job's running
  tasks end, failing the job as a serial build would. Shutdown joins the two
  workers, then the pool.
- **Multi-partition batches.** A leader drains queued callers into its own
  first group (up to 16 batches, 2,048 operations and 1 MiB of payload in
  total, or up to `min(memtable_size / 16, 4 MiB)` with recycled queue
  buffers on the keys-first path) and hands leadership directly to the next
  waiting caller when it
  leaves. Larger individual requests skip the queue. An uncontended small
  batch (under 32 operations with no waiters) stays borrowed, and the leader
  drains at most one warm follow-up group before releasing leadership. The
  leader groups operation indexes by partition, locks the union in ascending
  order and reserves one contiguous sequence range after admission; each
  operation keeps its original offset. A group that fails admission or a
  keyspace-liveness check splits before reservation so each caller waits or
  fails independently. Any group of at least 32 operations publishes for
  parallel partition inserts so both drained callers and late arrivals can
  claim partitions while the leader retains every exclusive guard; the leader
  finishes unclaimed or abandoned work and restores every partition before
  unlocking. Waiting callers and helpers poll briefly off-lock before
  parking on a condition variable. Restoring a partition empties its
  job slot under the same mutex used by point lookups, so no lookup can
  still access the old state after publication. An update from the group itself requires the
  reader to wait for publication. A reader that must wait
  for a partition lock signals the wide queue. If a wide group starts while the hint is
  set, callers starting a ticket wait skip polling. A contended reader
  acquiring its lock clears the hint even if others still wait. Helpers
  keep their bounded poll for commit. Each queued caller
  receives one reply, and parallel helpers finish on the group's commit
  state. The leader marks it committed once every partition insert is
  applied; a drop guard marks it aborted on an earlier unwind so no
  participant hangs.
  Per-thread caches recycle wait slots and small queued batch buffers.
  Single-partition batches stay on their partition's write queue.
- **Batches without atomicity.** On the keys-first path `Engine::write_each`
  splits every batch that spans partitions, so that callers work on different
  partitions at once and none copies its batch for another to apply. Without
  it, it calls `write` for a
  batch on one partition, one of 32 operations or more, or a call meeting
  no other `write_each` call. The test is a counter of calls in flight,
  raised and lowered once per call whose batch spans partitions and is small
  enough to slice; it shares the line of the sequence counter, which every
  slice moves anyway. A larger batch gains little from
  slicing: the atomic path already spreads it over partitions with helpers
  and commits concurrent callers together, while callers left to run apart
  drift, so that each memtable holds more scattered keys and flushes and
  merges cost more. A batch to slice is first checked as `write` checks it
  (engine, sizes, live keyspaces); one charged at least the bulk-ingest
  minimum goes to `write` instead. It is then split by partition with a
  stable counting sort, so operations on one key keep their order, and each
  partition's slice goes through that partition's write queue: admitted,
  checked for its own keyspaces' liveness and ingest gates, and sequenced
  like any single-partition batch. A slice borrows the caller's batch and is
  copied only if it queues. The partition order is drawn per call, since
  callers visiting partitions in one fixed order convoy behind each other.
  The call stops at the first failed slice; the error lists the positions
  in slices not applied.
- **Shutdown.** Sixteen cache-line-aligned open-state stripes let
  operations check openness without bouncing one line. Point operations
  resolve routing before taking a stripe, so a custom `PartitionKey` rule
  cannot block close while holding one. Before draining those
  stripes exclusively, `Engine::close` sets the core's closing latch, stops
  the multi-partition batch queue and every partition write queue, and
  notifies the ledger, ingest gate and cohort waits.
  Admission and writer waits check that one latch, including ingestion's wait
  for earlier cohorts to release. Each notification pairs with the wait's
  mutex or registered ledger predicate so a writer cannot miss shutdown while
  parking. An applying group finishes its current writes; any remaining
  requests that need admission after a wait are refused before taking sequences.
  The fully closed state is committed only after the stripes drain, so an
  admitted checkpoint finishes before shutdown joins the workers. The directory
  lock is explicitly unlocked when its owning engine releases it, even if a
  forked child still holds the same open file description before executing.

## Design decisions

- **Partitioned memtables with cohort rotation.** One global write lock caps
  multi-writer scaling, and a B+ tree with many writers is invasive to maintain.
  Partitioning by `partition_key` with per-partition write queues scales
  partition-local writers while cohort rotation keeps one shared `memtable_size`
  budget and atomic multi-partition/cross-keyspace batches.
- **One engine-wide partition rule.** A rule per keyspace must be fixed per
  session and reopened in order, since nothing stores it. Partitions are
  shared by all keyspaces and runs hold none, so one open-time option routes
  every keyspace, a key it does not fit hashes whole rather than crowding one
  partition, and keyspaces that need different groups use `Custom`.
- **Adaptive stored blocks with bounded raw decoding.** Actual dictionary
  compression determines the length estimate; the raw cap bounds point-read
  work independently of compression ratio.
- **Shared trained dictionaries with held-out adoption.** Dictionary content
  and entropy tables amortize across a keyspace's runs. The lifecycle and
  byte-based drift policy are described under [Runs](#runs).
- **Zstd level 3; `ZstdFastDecode` and `Uncompressed` opt-ins.** Flush and
  compaction use the same level. Raw literals remain an opt-in trade between
  stored size and decode work.
- **Frame CRCs on decode; dictionaries trusted after build/validation.**
  Per-decode dictionary CRCs add write and read CPU on bytes already validated
  like run structure.
- **Bounded buffering, non-bottom key filters and per-keyspace prefix filters.**
  Raw prefixes are re-cut using real encoder observations; bottom-level key
  filters would cost the most RAM where lookups usually hit. Opt-in per-keyspace
  prefix filters are decoupled from memtable routing, persisted with each
  keyspace, and built unconditionally on upper runs and with a 16-record density
  gate on bottom runs (applied to each level separately under `SegmentsUpTo`)
  so absent prefix scans skip excluded runs in both settled stores and
  scattered-update level-0 flushes.
- **Generation cascades (4-flush initial generation, trigger 8, stop 20),
  piecewise merges, erasure and copy-forward.** Batching 8-flush generations
  (4 flushes for the first generation while deeper levels are empty) reduces
  bottom-level rewrites
  while `LEVEL0_STOP = 20` leaves room for one compacting generation, one
  accumulating and deeper steps. Piecewise L0 → bottom merges bound transient
  memory. Per-record bottom-level sequence erasure, debt-scheduled bottom
  normalisation and verbatim copy-forward of settled blocks (on overlapping
  merges into the bottom from any upper level and segment-sized adjacent
  bottom absorptions) keep settled size tied
  to live data rather than write history while avoiding recompressing untouched
  key ranges without cross-run chunk sharing. Quiet flushes require `memtable_size / 8` so small write trickles do not
  rewrite bottom runs.
- **One memory budget, 80 B/entry charge, external allocator tuning.** Charging
  80 B bounds worst-case half-full leaf occupancy; glibc retention is handled
  via allocator settings rather than engine-side mega-regions.
- **Generation-tagged record cache (off by default).** Exact directory
  generations keep invalidation sound with zero write/publication overhead,
  avoiding per-key invalidation cost and uncompressed-memory waste on
  read-modify-write workloads.
- **Keyspace IDs only in memtables; shared level-0 stop.** Cutting flushes at
  keyspace boundaries keeps runs zero-prefix and makes `drop_keyspace` instant.
  Shared memtables require a shared level-0 stop; priority scheduling keeps
  stalls brief.
- **Per-partition FIFO write queue.** One mutex-guarded phase enum and FIFO
  ticket queue per partition amortises exclusive partition-lock acquisitions
  under contention while keeping uncontended writes zero-copy and bounding
  waiting writers' tail latency without sharded bitmasks; a brief `try_lock`
  poll avoids kernel park/wake latency on short in-memory groups while parking
  on longer stalls.
