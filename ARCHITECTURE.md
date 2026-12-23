# Architecture

Tessera serves the latest value of each key from memory. Small writes enter
partitioned tables. Background workers turn those tables into immutable
files, first combining overlapping keys and then packing their values.
A checkpoint saves the current state without forcing this work to finish.

## Data flow

```text
                              ┌─ ordered extension ──────────┐
writes → active tables → frozen cohort                      ↓
                              └─ waiting rows → gather → packed stripes
bulk batch ────────────────────────────────────────────────┘     ↓
                                                       fold older data
```

Start at [the public handles](src/engine/handle.rs). The engine owns
partition locks, shared keyspace metadata and one [worker pool](src/engine/waves.rs).
The [planner](src/engine/planner.rs) chooses work and tracks progress.
The [catalog](src/engine/catalog.rs) owns the ordered files and publishes
immutable views called pictures. Each keyspace has one picture. A row
contains files with disjoint key ranges. A packed row is a stripe.
A wave groups waiting rows for a gather. A fold merges packed stripes.
The rows in a picture carry the order of updates. A point lookup can stop
at the first match, including a deletion, even while workers are replacing
intervals of older rows.

## Keyspaces

Names map to engine-local IDs. The ID prefixes the key inside a memtable,
so a table can serve several keyspaces. Immutable files belong to a single
keyspace and store user keys. Routing hashes user key bytes according to
[partition_key](docs/options.md#partition_key). The check for a dropped
keyspace uses its ID, so reusing a name never revives a handle. Snapshots
pin the set of live IDs, including empty keyspaces, together with their
tables and pictures.

## Runs

Keys rise strictly within a [block](src/block/) and across a packed run.
Each key has one value or tombstone. Restart points bound reconstruction
of prefix-compressed keys.
For dense series of fixed-width records, the block stores each consecutive
range's first key and ordinal. When values increase with the keys it stores
one value per range too. A lookup reconstructs just the requested row.
Wide fixed-width values can store a common ending once if it covers at
least half the width. Without a dictionary only uniform padding qualifies,
leaving repeated text available for training.
The reader assembles one value at a time in reusable scratch. The ordinary
prefix layout still sets the limit on how many records enter a block.

The [run builder](src/run/builder.rs) cuts before the next record would
exceed the raw target, except that a record always fits an empty block.
For Zstandard it starts at the raw cap and measures the first multi-record
block, including its frame header. If the projected length exceeds the
target learned from that block, the builder replays its sealed bytes once
into smaller blocks. Later cuts use the ratio of projected to stored bytes,
halving past counts once they exceed sixteen raw caps. A short tail forced
by a copied frame does not change the estimate.
With a dictionary a block could reach the stored target with many times
more raw bytes, all of which a hit decodes. Small values therefore end a
block once those besides the one wanted take up twice the target. Values
too large for four records to fit that limit normally use four fifths of
the stored target. The builder will use the rest to fit four average
records if it can. Series and small fixed-width values stored without
byte planes gain from length and use the stored target alone.
The index uses shortened separators and periodic full keys. A point
lookup searches the first block whose separator reaches the key. Only
that block can hold the key. Within it, point and scan seeks
compare suffixes from a restart. A scan rebuilds the first matching key
using the prefix it shares with the seek target.

A scan can skip individual end checks when the separator stays in
bounds. Every separator lies strictly below the next block's first key.
When it reaches the end, even an inclusive end, the scan can finish in
the current block. A separator inside a prefix can still leave the next
block undecided.

Checksummed frames can split off the keys so a merge can compare candidates
before decoding the winning value. If the final Zstandard block holds
raw values, reads borrow them after the checksum and length checks.
See the [run format](src/run/mod.rs) for the byte layout.

Each builder captures its keyspace's dictionary and prefix rule. A new
dictionary applies to future builds. Files and readers retain the decoding
tables they require until the last reference goes away. A prefix rule
change invalidates mismatched filters for querying, while old files retain
their original rule for verification.

### Waiting runs

The planner allows two frozen cohorts. The first
worker chooses cuts outside the scheduler lock and records the highest key
per keyspace in cohort order, including deletions. A range wholly above that
watermark extends packed data directly. See [publishing an interval](#publishing-an-interval)
for the deletion rule. With no watermark the worker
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

### Dictionary training

One worker at a time [trains a dictionary](src/engine/dictionaries.rs)
in the background. It samples packed blocks and waiting rows in proportion
to their raw size. It holds back the first sampled block and every tenth
one thereafter, keeping at most the first 128 KiB of each for scoring.
It skips waiting records over 1 MiB to bound decoding scratch. Those records
become eligible in packed files, where the worker reserves room for the
largest block. Zstandard trains on the remaining chunks. The sample targets
one sixteenth of raw data,
between 1 and 32 MiB when space allows. The candidate targets the smaller
of one sixteenth of stored bytes and one eighth of the sample, subject to
a 16 KiB minimum and a 512 KiB maximum.

The worker compresses the held-out blocks with each dictionary and with
none. It adds a proportional share of the memory held by the dictionary
and its prepared tables. A change must save 2 percent because it rewrites
packed files. If the candidate misses that threshold against plain blocks,
the worker tries the minimum size before giving up.

The first training needs 1 MiB of stored data. Another is due when the
published writes since the last sample reach the size of the sampled
keyspace or sixteen times the sample size, whichever is larger. When
writers pause, growth of a quarter is enough. Gathers wait for a training
that is due. If a pause finds one too far behind, the worker discards its
result and samples again. A call already in Zstandard runs to completion.

### Waiting files and value pages

A waiting flush writes one record per key in strictly increasing order.
The prefix-compressed stream has a filter and checksummed restart groups.
Neither the stream nor its value pages store sequences.
Merges and gathers take adjacent rows oldest first. Within a row files
are disjoint, so the last input containing a key always wins.
Four-byte values and eight-byte values with either four-byte half all
zero fit directly in the key stream's address field. A two-byte header
holds the shared prefix, suffix and value lengths or inline tags. Longer
fields follow the address. It takes two bytes if it fits, including the
zero address for an empty value or deletion, and four otherwise. Other
nonempty values use a 16-bit local source, a 10-bit page and a 6-bit slot.
A page fills up to 32 KiB or 64 values, with only the occupied slots in
its offset directory.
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

### Sealing and gathering a wave

A wave seals when its waiting reservation reaches an eighth of the raw
bytes in stripes and waiting rows together, with a floor of one table
budget. Cheap waiting pages therefore need fewer gathers. The ceilings
are 1,024 cohorts of one keyspace, a raw-byte allowance, or a reservation equal to
one sixteenth of that allowance. A fresh file reserves its charged
key stream, restart index, filters, source descriptors, page indexes
and encoded value backings. Empty values and deletions need only the
key stream and its indexes. Each entry takes at least four encoded
bytes. An independent ceiling of one record per byte of the table
budget limits the number of winners a gather may need to process.
The reservation remains with a part until its gather completes or its
keyspace is dropped. At twice either the byte or record allowance, workers finish
sealed work before claiming new flushes. An open wave alone cannot block
flushes if dropping a keyspace shrinks the allowance. Cohorts already in
progress can finish. Merges, decoded-page workspace and snapshots have their own allocations.

On an unlimited store, when initial dictionary training releases two
sealed parts before either has started gathering, they can share the
first gather. Together they must fit the two-wave reservation and one
wave's table, record and raw byte ceilings. This spends no extra time
waiting for another table.

A key run is written in about 16 files or more, unless they would be very small.
A file is the unit in which keys and values are freed, so a later job that
works in key order holds back about a file's width of each run. A merge
renumbers surviving sources without decoding values. If a span overflows
the file limits, the worker splits at the middle distinct winning key
and retries each half. It cannot split a single winner.

A flush gives each slice its own allocation. For each loose source of at
most one chunk, a merge counts the span from its first through its last
referenced page. Once those spans together reach seven eighths of a chunk,
the merge groups whole spans up to one chunk at a time. A group at least
seven eighths full uses a pool chunk. Smaller groups use exact allocations,
leaving a single intact slice in place. Later merges can share the grouped
bytes. The charge follows the backing through its last reference, including
snapshots.

Waiting-value scans retain up to 64 decoded ordinary pages (at most 2 MiB),
one current page per source. A new source at capacity takes the oldest
slot in rotation. Oversized values use a separate scratch buffer. Point reads
retain only their current decoded page.

A gather streams winners directly into the ordinary run builder. It keeps
up to 40 MiB of ordinary pages in the same rotating cache, reused across
consecutive gather intervals and released when leaving gathers or going idle,
enough for a page per table in a full wave plus some overlap between slices.
Packed stripes omit sequences. Their groups enter scans and folds
newest first. A fold into the bottom can copy a winning singleton larger
than the raw block cap after checking its checksum, if the dictionary
matches and no prefix hashes are needed. The key can still require a
decode to establish the winner.
### Packed files and filters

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
including deletions. See [checkpoints](#checkpoints) for how this order survives recovery.

### Wave admission

Given a limit `L`, leave `min(L / 12, 320 MiB)` for background work,
`min(L / 128, 32 MiB)` in whole free chunks and `L / 64` for deletes
(clamped to 512 KiB through 8 MiB and at most `L / 16`). Writers share
the remainder with all live and pinned data. Active cohorts rotate at
most every `L / 24` charged bytes, except for a larger single request.
Shorter arena pages reduce the unused space at the end of each partition.
Waiting files can reserve at most half the usable memory per wave.

Before each interval, subtract live charges and the reservations of other
workers. Allow two mean intervals of raw output, an open chunk, codec
scratch and a gather cache. The planner targets at most `min(L / 48,
64 MiB)` per interval. Fewer distinct boundaries can raise the actual mean.
The cache holds at most `min(L / 32, 40 MiB)` and is released
between intervals in a memory-limited engine. Each cohort in a wave needs one ordinary page slot.
For inputs averaging more than half a page per 64 waiting records, the
planner limits wave width to the slots in `L / 64` (at least one).
Smaller records may use the entire cache to combine short rotations. The last worker can shrink its cache and count the
open chunk towards one mean interval of output. The ledger tracks
allocations as work progresses. No decision assumes inputs will disappear
when an interval publishes.

If space runs out, finish frozen tables one slice at a time. With no
tables left, park rewrites until another request or a deadline. Writers wait outside
partition locks and never wait for a parked worker. Work can overshoot
by a skewed interval, a large record or the last increments of concurrent
writers. The [guide](docs/guide.md#memory-and-admission) describes refusal
and recovery.

### Catalog

The scheduler owns the planner and catalogs. It follows the partition and
shared metadata locks and precedes the cohort queue. The last slice assembles
the files and sums their raw sizes outside the scheduler lock. It stays
claimed until then, so a failure in between is repeated like any other and
a frozen table always has a worker to finish it. Complete
cohorts publish in freeze order. Publication installs all the pictures under
these locks before removing the cohort. Readers take the current pictures from
a map with a lock of its own, held for a few pointers, so they never wait for
the scheduler.
Writers waiting for a slot sleep on the queue. Whoever has something for
the workers wakes one. A worker that takes a task wakes another if more is
left to begin or a deadline has nobody to wake up for it. A worker that falls
asleep sets its alarm for the first deadline, unless another one has. This
also holds while the pool is parked.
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

## Reads and caches

A latest get, nonempty multi-get or scan registers its reader once, then
takes that reader's private lock and checks the closed flag on each call.
Key conversion and custom routing run before entry. Close sets the flag
before draining registered readers, so a reader missed by that walk sees
the flag. A scan releases the lock as soon as it has its sources. It keeps
them until the reader's next call or drop.

The [five pinning steps](src/engine/pins.rs) explain which changes require
a retry. Readers take no partition lock. Each caches pictures of the
keyspaces it has read and, when needed, the active and frozen tables of
every partition. A read borrows these pins and puts them back only if the
directory version still matches. Publishers clear older idle pins outside
the scheduler lock. A snapshot takes all live keyspace IDs and pictures
once, including tables only when the files do not cover every write.
A flush covers the sequence reached at freeze. A bulk load extends coverage
only if every earlier sequence was already covered.

A read of one partition takes its latest commit. A multi-get spans the
lowest through highest routed partition. A scan uses one partition when
the bounds and routing rule identify it, otherwise all partitions. For
several partitions, a reader samples the commit counter once and takes
the newest entry up to that number from each [log](src/engine/commits.rs).
If a log has forgotten that cut, the reader starts again. Neither this
retry nor a directory version retry has a fixed limit.

Point and batch reads take the newest table match, including a deletion.
For remaining keys a latest reader can consult the record cache. A batch
visits distinct keys in sorted order and groups probes by packed block.
If a keys-only search finds a live value, the batch reuses its offset
after decoding the full block. Both read paths copy results into reader
buffers before releasing pins.

A non-bottom gather counts the raw bytes of retained deletion markers.
It samples one row in 1,024, including deletes, to estimate the size of
the records hidden in older stripes. A positive filter requires a point
lookup. Only the newest older value counts. An older deletion already
counted as a marker stops the search. At an estimated third dead, a
full fold costs at most three input bytes per estimated byte reclaimed.
This is an estimate, especially for uneven records or concurrent gathers.
Oversized outputs split between distinct keys within the same claim.

Each keyspace has one immutable picture of rows below
the tables. Each row is a sequence of disjoint files indexed by shared B+
pages. A scan compares waiting and packed heap heads
before requesting the winner's value. Packed heads can skip assembly
of byte planes and shared endings even in a fully decoded block. Waiting files and packed runs build
the [keyspace prefix filter](docs/options.md#keyspaceoptionsprefix_filter)
as keys pass the encoder, including deletions. A matching rule may reject
the first file reaching the lower bound. For a waiting file the reader
first checks whether an endpoint already proves a match or a miss. A rule
change leaves older files readable and their mismatched filters unused.
Both cursors stop at the scan bound even when the remaining keys are
deletions. Snapshots keep their original picture.

A [record-cache entry](docs/guide.md#record-cache) uses the last published
table number of its keyspace as its generation. Rewriting files without
changing the answers keeps the generation. Waiting pages use reader scratch
with page addresses valid only within a pinned read. The
[block cache](docs/guide.md#block-cache) uses immutable backing identities.

### Publishing an interval

A merge, gather or fold reserves neighbouring rows. The planner and catalog
share one [plan](src/engine/planner.rs) naming the keyspace, job and inputs
in age order. The planner counts unfinished pieces and logical bytes. The
[catalog](src/engine/catalog.rs) records the cuts and which pieces finished.

The first worker pins the inputs and chooses weighted cuts outside the
scheduler lock. Each index supplies the weight before a fence. Waiting rows
use logical bytes and packed rows use raw block bytes. Many versions of one
key can outweigh a piece, so only distinct sampled boundaries survive.
Under the lock the worker verifies the original roots, adds an empty output
row at the inputs' age and installs the actual count before siblings start.

Workers build disjoint half-open intervals. The newest version wins, even
when it is a deletion. `Coverage::may_forget` lets a flush omit a deletion
if there is no earlier high key or the whole range starts above it.
The high key includes earlier unpublished cohorts. Key merges keep markers.
A gather or fold can drop them when it covers the oldest data. Any stripes
added below such a gather must start above all its keys.
A younger gather that finishes first waits
for older parts to settle before its row can join a fold or an extension.

Publication checks the job identity and the unfinished bit. Cumulative
output cannot exceed logical input since each winner came from one input,
with the same key, value and fixed charge. One picture swap removes the
interval from the inputs and makes its output visible. Boundary files lend
views of the surviving keys. A fold of a single stripe must be at the
bottom. It can reuse a whole file, but must rewrite a slice to count
only its remaining records. The
[file index](src/engine/pages.rs) copies only edited paths, so older
pictures keep their original files. The last piece releases the inputs and
any empty packed output. A dropped keyspace has no publisher and its
replacement has a different ID.

### Measuring work

The [progress counters](src/engine/stats.rs) track partition locks, queue
groups and waits in tests and diagnostics builds. The same builds count
reader and flush work. Ordinary flushes skip the walk to count shared
storage. Admission charges and public block cache statistics stay live.

[`diagnostics::stripes`](src/engine/diagnostics.rs) reserves slot zero for
waiting files. Packed stripes align across keyspaces at the oldest stripe.
Within a slot the memory breakdown counts a physical backing once, even
if several views refer to it. See [drain and fold checks](docs/guide.md#checking-a-wave-catalog).
Lifetime flush counters wrap. Subtracting two samples modulo the counter
width gives the work between them if that work fits in the counter.
The build counters group flushes separately from upper and bottom jobs.
Input counts once per job and output counts per published interval, including
data it shares with an input. Use compression counters for encoder work.
Sealing a backing transfers its charge to runs, so stored files do not
remain in build output after settling.

## Memory accounting

The [writer ceiling](docs/guide.md#memory-and-admission) applies to all
live charges. For admission to a table, count each record as a new key.
Subtract the charge beyond one credit step from the ceiling,
then twice the excess over a rotation for flush and compression workspace.
The resulting ceiling belongs to just that request.

A chunk starts entirely unused. As its owner pays for bytes, the writer
subtracts them from its partition's unused capacity. The last owner
returns the rest, even if the pool has gone away. Only checkout and
return change total checked-out capacity. Admission counts that whole
capacity first. If it still fits, there is no need to read the partition
counters. Otherwise the ledger sums them to count only unused space.
Statistics always take that sum.

An active table reserves credit in 64 KiB steps before insertion and
spends it under its existing partition lock. Unused
credit is less than one step per active partition. Freezing returns it.
When a put under pressure leaves a small table active, admission returns
its unused credit under the same lock. The next grant starts at the exact
charge, so crossing the old step boundary costs no extra step.
Frozen tables carry exact charges; publication moves them to the retained
account. A view retains its entire table until the final reference drops.
The [ledger](src/ledger.rs) also tracks worker outputs, dictionaries,
cache entries and reusable reader buffers. It samples build output before
runs and memtables before retained tables. A transfer during the sample
can count a charge twice, but cannot hide it. A writer checks memory with
the relevant partitions locked. To make room it releases those locks
and requests relief from the pool, then reacquires them and rechecks.
When reclaiming space, the planner considers eligible keyspaces in
ascending ID order.
See [wave admission](#wave-admission) for the worker reservations.

Queue copies have a separate allowance of `L / 64` in input charges
across the engine. A waiting caller holds its share until the reply.
A wide leader also reserves a share because it may lend its batch to
helpers. If no share fits, the caller writes from its own buffers.
This bounds reserved input. Ticket metadata, spare buffers and ordering
arrays also use memory outside the ledger.

### Sharing a memory table

One writer appends immutable records and updates a B+ tree. Readers
borrow sealed pages and take a read lock for the page still being filled.
A reader checks the split version around its descent and the leaf version
around its search or copy. Every child slot leads down one level even
when a reader sees a new count with old entries. A version change sends
the reader back to the root. A scan that already copied a leaf keeps
its link to the next one. Nodes live as long as the table.

## Checkpoints

Tessera 0.8.0 requires [manifest](src/engine/checkpoint/manifest.rs)
version 7 with a catalog, [run format](src/run/mod.rs) 8 and
[table format](src/engine/checkpoint/tables.rs) 2. Recovery checks the
manifest magic and version before interpreting the rest of the header.
For earlier releases see [Moving to a new format](docs/releases.md#moving-to-a-new-format).

One file list gives each file's kind, ID, length, CRC-32 and fields
specific to its kind. A packed file's checksum covers the run, both
filters and their trailer. Each view names a packed file by its position
among the packed entries, with a row number and optional inclusive limits.
Opening checks the file once even when several views share it.

Each keyspace records its high key, row order and visible ranges. A
partial job saves its cuts, completed intervals, remaining inputs and
output row. Recovery rebuilds scheduler counts from open and sealed waves
and queues only unfinished intervals. Worker claims, reservations and
quiet deadlines start fresh. Cuts rise strictly, so an input file never
reaches into a finished interval, nor an output file into an unfinished
one.

After releasing the writer locks, the checkpoint writer decodes the saved
schedule and checks it against the pinned rows. Recovery applies the same
[checks](src/engine/catalog/persist.rs) to the rows rebuilt from files.
A disagreement fails the checkpoint before it replaces `CURRENT`.

The catalog names waiting key files and their shared value backings.
Recovery checks the restart groups, filters and page references, and
requires each waiting key file to belong to one row. Copies of the same
value pages must agree where their bytes overlap, since scans share
decoded pages by directory and page number. Saved sizes of complete
rows and job outputs must match their files. With a memory limit,
recovery validates one file at a time and can refuse if scratch will
not fit.

A checkpoint flushes nothing. In one section under every partition lock and
the shared state lock it pins the runs, the frozen cohorts not yet published
and a view of each active table at one sequence ceiling, then writes
files outside those locks. A data file is named by its ID and never
changes, so later checkpoints reuse it, even when the visible range of a run
does change. [All data files](src/engine/checkpoint/files.rs) share
[one directory](docs/guide.md#durability-checkpoints-and-recovery).

Memtable records go to table files. Each cohort has a `u128` ID
from the run-ID space, taken when its tables become the active ones. For each
unflushed cohort, a checkpoint lists the previous commit's table files of that
cohort (if all are present at their lengths; otherwise it writes the cohort
in full) and adds one file with the cohort's records whose sequence numbers
lie above them. Small records use an eight-byte header with both lengths
and the distance back from the file's sequence ceiling. Larger lengths or
distances use a full sixteen-byte header. Once the cohort publishes, the
next checkpoint references its runs and omits its table files.

The [module's introduction](src/engine/checkpoint.rs) gives the order in which
a commit reaches the disk and why a crash at any point leaves a directory
that opens. The writer decodes its own manifest with the code that opening
uses before it commits.

For validation and failure handling see [recovery](src/engine/checkpoint/recover.rs)
and the [durability guide](docs/guide.md#durability-checkpoints-and-recovery).

## Concurrency

### From a call to a visible write

1. Enter the open engine and validate the records. A [batch](src/engine/batch.rs)
   belongs to one engine. For [independent updates](src/engine/batch/each.rs)
   that use slices, check the whole input first. Each slice is one request
   in input order.
2. Take the large-write turn if needed. Join a queue for groupable writes.
   Lock the affected partitions in ascending order. Check shutdown, worker
   health and live keyspaces. A writer held by a bulk load notes the gate
   generation, releases its locks and waits outside the queue.
3. Check memory and table room before reserving any sequence numbers.
   A group must fit the ordinary writer ceiling and the charge allowed
   without the large-write turn. Otherwise admit requests separately.
   A request may use the reserve only for deletes in populated
   keyspaces. Repeat the checks after relief or rotation.
4. Reserve a contiguous sequence range. Insert records with their original
   offsets. A [bulk load](src/engine/ingest.rs) builds privately,
   drains older copies and checks the locked pool before taking one
   sequence for all its pictures.
5. [Commit](src/engine/commits.rs) under the partition locks before
   answering callers. A sequence orders updates to a key. The commit
   number determines which updates a reader can see.

The [partition queue](src/engine/write_queue.rs) applies a fitting prefix
in ticket order and keeps its turn across rotations. A [wide group](src/engine/batch/wide.rs)
splits before waiting for room, memory or a gate. For larger groups the
leader can lend partitions to helpers. It retains their locks, finishes
any abandoned work and publishes the entire group together.

### Workers

Workers claim pieces under the planner lock and build outside it.
See [publishing an interval](#publishing-an-interval) for publication order.
A failed build leaves its inputs readable and returns its claim. [Writer admission](src/engine/waves.rs)
can restart the pool at unfinished intervals. A panic with the scheduler
locked may leave the planner and a catalog at odds. The pool then stops for good.
See [errors](docs/guide.md#errors) for failure reporting.

[Close](src/engine/handle.rs) wakes waiting writers, then takes all 16
open-state locks exclusively. Each admitted write holds one shared lock
for the call. Checking shutdown under partition locks can cancel publication
but cannot drain a private bulk build between lock acquisitions. Close
marks the engine closed before draining each latest reader's own gate.
Scans release that gate once they own their pins. Close joins the workers
before releasing the directory lock. Snapshots own their sources too.
