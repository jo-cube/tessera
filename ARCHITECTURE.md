# Architecture

Tessera orders updates in two places. In a memtable, sequence numbers
distinguish versions of a key. In published files, the order of the rows
in the catalog determines which copy wins. A reader must see the same
answer across the transition. A checkpoint must preserve both kinds of
order, even halfway through a rewrite.

## Data flow

```text
write → active tables → frozen cohort ── ordered extension ──┐
                                  └─ waiting rows → gather ─┤
                                      ↺ merge               ↓
bulk write → private packed files ───────────────────→ packed stripes
                                                        ↺ fold
```

A file here is an immutable object in RAM. Only a checkpoint needs a
filesystem. The [public handles](src/engine/handle.rs) share one
[core](src/engine.rs) with one shared write table, a keyspace directory
and a worker pool. Follow a write through [publication](#catalog), then
look at [reads](#reads-and-caches), [memory](#memory-accounting) and
[recovery](#checkpoints).

## From a call to a visible write

Each [keyspace](src/engine/keyspaces.rs) has a numeric ID. The memtable
stores its prefix-free LEB128 encoding before the user's key. This keeps
one keyspace's entries contiguous. A drop retires the ID.
Reusing the name creates a distinct keyspace.

### Admission and insertion

1. Validate the engine and [batch](src/engine/batch.rs). Count each
   operation at the full [record charge](docs/guide.md#limits). A large
   batch can take the [bulk path](#bulk-publication).
   The independent operations of `write_each` use the same insertion
   path in groups that fit the rotation target, in input order.
2. Take one writer stripe, chosen by thread. Check closure, worker health,
   keyspace liveness, overlapping ingestion and [memory](#wave-admission).
   Release the stripe before waiting for relief, a rotation or the bulk
   gate. Recheck on each retry.
3. Reserve the group's bytes and consecutive row numbers together. Copy
   each key and value into [pooled pages](src/memtable/shared/arena.rs).
   Each stripe fills one open page. Readers borrow sealed bytes directly
   and take a short read lock to inspect an open page. All stripes
   together have at most one chunk open. Records too large to share a
   page with a peer use exact allocations.
4. Each [radix tree](src/memtable/shared.rs) edge names a fork or a row.
   A writer changes one edge per insertion. A failed compare and exchange
   resumes at that edge. Growing a parent above an edge preserves the
   subtree and the order of its leaves.

### Visibility

The last row of a group holds its stamp. After all links are in place,
the writer marks this row ready and adds the group length to the engine
clock. It tries to install the resulting number in the empty stamp.
A reader that finds a ready group without a stamp makes the same offer.
Only one offer wins. The rest leave gaps. A stalled writer holds up
neither a reader nor publication by other writers. The clock stops at
2^63. Concurrent offers can overshoot internally, but no reader sees a
higher number and no group can use part of its interval.

A snapshot takes one clock reading. A group still linking cannot get a
number that low. An earlier offer can still win, so a reader resolves
any ready group before deciding whether its stamp falls within the
snapshot. All rows in the group pass or fail together. Their individual
sequence numbers follow input order, ending at the winning stamp.

Replacement links to the previous head. Installation order can differ
from publication order. A visible row can skip versions it supersedes
but must still consider any rival with a later stamp. For old snapshots,
each longer jump records a lower bound on the stamps it skips. An
unready row can get only a number above the clock sampled before checking
it. A reader takes the jump only if the entire interval is too new.

### Bulk publication

At the [ingestion threshold](docs/guide.md#bulk-loading-and-write-heavy-tuning),
the caller [builds private packed files](src/engine/ingest.rs) outside
writer stripes. Sorting unsorted input by stored key and then by descending
operation index lets it keep the final operation per key. Sorted input can
avoid staging keys until overlap checks need them.

Before publication, older frozen cohorts must finish, even disjoint ones
that could be extending a stripe. An active copy of a batch key would
hide the new file. If draining once leaves an overlap, a gate keeps
writers from replacing those keys again. The final drain can hold back
freezes. Memory relief releases the gates and requires fresh checks.

[Pool::ingest](src/engine/waves.rs) checks for failure under the scheduler
lock before allocating one sequence for the batch. It installs the affected
pictures together, changes the directory version and advances the clock under the picture map lock. It advances the published sequence
only if the preceding sequence was already covered. Otherwise an earlier
unrelated write could still be in an active table.

## From tables to files

### Rotation and flush

When the next reservation would exceed the target, `Core::freeze_cohort`
takes all writer stripes, seals the active pages and installs an empty
successor. The [queue](src/engine/cohorts.rs) keeps frozen tables visible,
oldest cohort first. Normal rotation permits two
frozen cohorts. Recovery can start with more. A table waiting for publication
and a published table still being released have separate progress markers.

If a rotation fills the queue and the waiting-file ceiling prevents the
oldest cohort from starting, an unlimited engine can pace the next active
table against a queued gather. Before admission, requests
take positions by byte charge. The first share is available immediately.
Each gather interval completed makes another share available. A request
can start when its first byte fits. Finishing the gather or lifting the
ceiling releases the rest. Closure and worker failure wake these callers
for the usual admission checks. The [workers](#workers) never need a
writer to advance the gather.

The first [flush worker](src/engine/waves/flush.rs) chooses slices outside
the scheduler lock. In cohort order it records each keyspace's high key,
including deletions. An input wholly above that high key can extend
packed data. With no previous high key, the worker samples write sequences
in key order to predict an append. That prediction affects the destination,
never the order of updates. Each slice walks the frozen tree, strips keyspace
prefixes and emits one winning record per key.

The last slice assembles files outside the scheduler lock. [Publication](src/engine/waves/table.rs)
waits for complete cohorts in freeze order. It installs the new pictures,
increments the directory version, removes the frozen cohort from view and
records the sequence covered. A reader missing both table and file would
have crossed the version change and must retry.

### Waiting runs

Overlapping updates can wait in [sorted key streams](src/run/waiting.rs)
with separately encoded values. Small values can fit directly in an
address field. Otherwise a reference selects a source, page and slot.
Deletes and empty values use no page. [Value pages](src/run/waiting/values.rs)
hold up to 64 slots. A dictionary lets the flush aim for 4 KiB. Without
one, it starts at 32 KiB to give the compressor more history. A page
that Zstandard cannot shrink brings the next target down to 4 KiB until
compression pays again. Fixed-width values can use shorter pages and a
large value can occupy a page alone.
With a [word dictionary](#dictionary-training), flush packs the values
before cutting pages. Readers keep the key until the value is decoded,
since a field can reuse its digits. The keys keep original lengths.
Slots 1 through 63 use a directory of packed ends, leaving slot 0 for
a large value alone.
Inline values, empty values and deletes keep their usual representation.

A **merge** combines eight available neighbouring rows at the same merge
level, for up to two levels. It assigns new local source numbers to
surviving references. It can share or regroup encoded bytes without
decoding values. A single surviving reference can keep a backing alive.

A **wave** groups waiting work. Each keyspace has an open part. Sealing
moves it to the queue for a [gather](src/run/waiting/gather.rs), which
reads winning values into packed blocks once outstanding key merges end.
A file size or source limit can split a build at a distinct winning key.
Waiting inputs arrive oldest first, so the last input wins a tie.

### Runs

A packed row, or **stripe**, holds disjoint [runs](src/run/mod.rs). Each
run holds strictly increasing user keys, each with a value or tombstone.
The index stores an upper separator for each block, strictly below the
next block's first key. Only the first separator reaching a lookup key
can identify a matching block.

The [builder](src/run/builder.rs) measures compressed output, can recut
its first substantial block and adapts later cuts to the observed ratio.
With a dictionary it also considers how many other values a hit would
decode. If a cut would leave one record, neighbours sharing its value
prefix can join it within the raw cap. The builder projects their cost
from the next record's unshared bytes, allowing an eighth of the stored
target in total. These extended blocks do not update the ratio.

When Zstandard stores an ordinary block raw without a dictionary, the
[encoder](src/run/codec.rs) can write subsequent blocks directly as raw
Zstandard blocks if their byte counts are close to uniform. It tries
compression at least once every sixteen blocks. Evenly distributed bytes
can still contain repeated strings. A compressed result ends the shortcut.

The [block layout](src/block/mod.rs) can represent consecutive
keys as ranges, transpose fixed-width values into byte planes or store a
shared ending once. The last two forms can require assembling a value even
from an uncompressed block.

For live values with repeated text, the Zstandard builder can store
[columns](src/block/columns.rs) behind the usual prefix keys. It tries
neighbouring values of 128 to 2,048 bytes that start with the same byte.
Punctuation and tabs suggest field boundaries. Matching key bytes can
supply a field anywhere in the value. The initial trial needs at least
32 records and a sixteenfold reduction including keys before compression.
That saving can qualify a shorter retry even before the first column
frame is written. A fourfold reduction lets the next trial use shorter
or less uniform groups. A failed attempt goes through the ordinary cuts.
The builder reserves extra workspace on the first promising pair and
keeps it for the run.

A column block holds at most eight key restart spans. The builder
estimates how many rows fit in 16 KiB decoded and in the stored target.
Above twice the stored target it can try a shorter cut once. It keeps
columns only when their cost per input byte beats its estimate for
ordinary blocks. Until an ordinary cut supplies that price, the builder
packs an ordinary prefix of the trial and uses its layout to estimate
the next cut. Accepted columns inform later cuts but never set their
own price to beat.

A hit needs only one group description and one reconstructed value.
Within a block the cursor keeps a running count per group and the next
offset in each short column. A jump can recover the offset from a
restart. No field can refer outside its block or the current key. Deletes
use ordinary blocks.

A **fold** combines packed stripes. [Packed inputs](src/run/merge.rs)
arrive newest first, so the first equal key wins. When rewriting one
stripe, the [fold builder](src/engine/catalog/build.rs) can reuse whole
interior files. When combining several at the bottom it can copy an
oversized single-record frame if its encoding and dictionary still fit.
It re-encodes the rest.

### Packed files and filters

Whole-key filters and [prefix filters](docs/options.md#keyspaceoptionsprefix_filter)
serve different queries. Waiting streams can carry both. Worker-built
bottom runs omit the whole-key filter. Upper runs may omit it if hashes
exceed the build allowance. Direct bulk builders disable whole-key filter
construction under a memory limit. The absence of a filter requires
checking candidate data.

A [split frame](src/run/codec.rs) lets a reader inspect keys before
decoding values. The frame checksum covers both parts. Some frames allow
borrowing raw values directly. A hit can otherwise require completing the
decode. See [the run format](src/run/mod.rs) for the frame and index layout.

## Catalog

The [catalog](src/engine/catalog.rs) exposes one immutable **picture**
per keyspace with published data. It orders rows from oldest to newest.
A row holds files with disjoint key ranges. Several rows may hold the
same key. An ordered extension may go below waiting rows only when its
keys are above their high keys. Overlapping bulk input seals earlier
waiting work and takes its place as an already gathered part.

### Publishing an interval

A job owns adjacent rows. Its [plan](src/engine/planner.rs) identifies
the inputs in age order. The catalog tracks interval boundaries and
completion, while the planner tracks claims and remaining work.

1. The first worker pins inputs and chooses [weighted cuts](src/engine/catalog/cuts.rs)
   outside the scheduler lock. Waiting restarts give logical weights and
   packed separators give block weights. Equal keys across rows must stay
   together. Fewer distinct boundaries can mean fewer pieces.
2. Under the lock it checks the roots, installs an empty output row at
   the inputs' age and fixes the piece count before siblings start.
3. Workers build half-open intervals independently. `Coverage::may_forget`
   permits dropping a tombstone only when it cannot expose older data.
   A flush needs an empty or disjoint earlier range. Key merges keep
   markers. A bottom gather can have disjoint ordered extensions below
   it. A bottom fold has no older row.
4. Publication checks the job and unfinished interval, removes the
   interval from the inputs and exposes the output in one new picture.
   Boundary files can lend views of the surviving ranges. The
   [file index](src/engine/pages.rs) shares unchanged pages with older
   pictures. Replaced pictures are released outside the scheduler lock.

A reader sees the inputs or the replacement for a key. A younger gather
can finish first, but its stripe waits for older parts before joining a
fold. A checkpoint can save this intermediate state.

### Workers

The [pool](src/engine/waves.rs) owns the planner and catalogs. When
nested, the main lock order is writer stripes in ascending order, shared
metadata, scheduler, then cohort queue. Readers take pictures through a
separate map. Workers claim under the scheduler lock, then choose cuts,
build files or train outside it.

The [planner](src/engine/planner.rs) chooses key merges first, then
gathers and folds owed by flushed bytes, then the oldest eligible table.
It can work ahead or tidy up when capacity allows. A ceiling on waiting
cost, records, bytes, runs or stripes can stop new flushes. Work already
started can finish. Without a memory limit, a gather opened at the waiting
ceiling targets smaller intervals so more workers can finish the oldest
reservation together. The wave's table count is the largest contribution
from any one keyspace. Its cost and record thresholds span keyspaces.

Normally a wave can reserve an eighth of the raw weight of stripes and
waiting records, with a floor of one table before the configured caps.
Without a memory limit the flush worker tries packing a short stretch
of adjacent keys from one slice per keyspace, outside the pool lock.
The sample covers at most 1/128 of the input weight, up to one chunk.
The sample skips deletion markers to estimate how the surviving values
will pack together. The planner uses just the floor when the
projected savings exceed a third of the total waiting charge. Estimates
leave with the charge and start afresh after recovery. The open wave
seals at the reservation. With work already sealed, twice the reservation
across all unfinished parts stops new flushes.
After reopening with a smaller table budget, a frozen table can push
the open wave past the raw byte ceiling. The planner seals that wave
so workers can gather it immediately.

A fold normally takes the widest eligible suffix where newer stripes
together weigh at least as much as the oldest. The width threshold
depends on writer activity. A non-bottom gather counts retained tombstones
and samples older hidden values. When estimated dead bytes reach a third
of packed weight across several stripes, a full fold can reclaim them.
With writers quiet, credit from input or a quiet deadline can pay for
an earlier fold. A single stripe with an outdated dictionary can refresh
in the idle lane without waiting for more credit. Returning writers
defer a refresh that has yet to begin.

A keyspace's quiet deadline can seal waiting work. A separate
[active-table watch](src/engine/waves/tail.rs) checks for five seconds
of silence or low growth once active charges reach one eighth of
`memtable_size`. It rechecks under writer stripes before freezing.
When this watch is active, the quiet deadline allows one check and
one tail period for the remaining rows to join the last gather.
Further writes in other keyspaces cannot extend that deadline again.
Neither mechanism makes writes durable.

### Dictionary training

One worker at a time [trains](src/engine/dictionaries.rs) for a live
keyspace using Zstandard. It [samples](src/engine/catalog/sampling.rs)
packed and waiting data in bounded chunks. It holds out the first place
and every tenth thereafter for scoring, then mixes the training chunks. This spreads files and key ranges across the prefix
FastCover trains on and the tail it uses to compare results.

The ordinary comparison includes a share of [dictionary and prepared table
memory](src/run/dictionary.rs). A candidate must beat plain encoding by
more than 2% and still beat the current choice after raising the
candidate's estimate and lowering the current one by 2% each. The engine
can also retire an active dictionary.

The sample budget and the turnover threshold use original lengths,
including bytes reconstructed when reading a value. The worker takes
at most the available decoded bytes. The compact target is a sixteenth
of stored bytes. During growth the worker tries at least the incumbent's
size, subject to a ceiling of one eighth of the sample and the dictionary
size limits. On a single packed stripe it tries the ceiling even when the
files have shrunk. If the compact target is smaller, it also tries that
size and the minimum for ordinary dictionaries. It trains once per
distinct size and chooses the lowest qualifying memory cost.

The worker samples an ordinary block directly, including any column or
series encoding. A large singleton can supply several bounded slices.
For waiting records and word blocks, the [run builder](src/run/builder.rs)
packs a sample of adjacent rows without a dictionary. The worker takes
the blocks the builder chose, before frame compression. It releases the
files as soon as sampling finishes.

Under a memory limit, the block sample and the allowance for whole rows
each need at least 1 MiB, or all the available decoded data if smaller.
While writes or builds continue, the block sample has first claim.
Once writers pause and the last build releases its reservation, the
trainer can use the writer allowance. It keeps a flush slot free and
gives blocks and whole rows equal space if both minimum samples fit.
Each keyspace that lacked room during other work gets one more check
then. A shortened trial runs again only if more whole rows fit or the
usual growth, turnover or packing rules call for it.
If only the block sample fits, training can still adopt, refresh or
retire an ordinary dictionary. A keyspace using words keeps its
dictionaries and key ranges until both forms can be compared.

Whole examples use a separate allowance, including keys and offsets.
A quarter is reserved for held-out rows. These places can extend into
following blocks up to a raw block's worth of neighbours. None of those
neighbours supply training text. A pilot [word table](src/run/words.rs)
must shrink a held-out value before the worker learns from the full
training examples.

If the examples missed training rows and every training chunk is a
complete block, the worker can get more text from the same chunks after
ordinary training. It skips blocks while ahead on both original and
packed bytes. The goals are one sample of original text and sixteen
dictionary lengths of packed text. Packed bytes and their lengths share
one sample budget. When the sample includes slices, the worker uses
the whole examples so that large records are represented too.

If packing shrinks the training values in total, the worker tries the
same Zstandard capacity as for ordinary blocks, up to the available
packed text. Zstandard trains the entropy tables on a bounded prefix.
For the content, each section of the sample contributes a window that
covers frequent eight-byte strings. A string scores once per window and
stops scoring after selection. Even a section with no new matches leaves
room for later sections. One dictionary ID covers both tables.

To compare layouts, the worker packs the same held-out rows for each
choice, ending the open block and restarting column probes between
places. It counts stored bytes including a proportional share of the
serialized dictionary. The same 2% allowance applies to both layouts
and to extensions of a word list. An incumbent must earn its place
against ordinary encoding during growth. On a packed stripe refresh
the challenger must cover the allowance on both estimates.
Word blocks have a [smaller target](docs/options.md#block_size).

The same trials give the cost of each place in key order. The worker
keeps the cheapest sequence ending in each form, charging 2% of the
better single form's total for each switch. Using both forms must still
save 2% after paying for both dictionaries. A switch uses the shortest
prefix of the next place that separates it from the preceding place.
The worker also scores keeping the current cuts. They have already
paid the switching cost, but both dictionaries must still earn their
place. Moving the cuts must cover the replacement margin. Flushes,
sorted batches, gathers and folds start a new file at each switch. A file
crossing a cut or using the wrong dictionary for its range counts as
stale. A running job publishes its original interval even if the cuts
change, then the pool checks the resulting stripe.

Each value stands alone. A word supplies the text before a number and
its spelling rule, or the remaining text. An unknown word travels inline.
Integers, exact decimal spellings, calendar dates and matching digits at
the ends of the key can supply fields. A repeated group describes up to
64 fields once, with constants, strides, differences or absolute numbers.
If that would not shrink the value, a zero marker precedes the original
bytes. This extra byte is allowed only in the stored representation.
Empty values stay empty.

A new word table appends profitable spellings to the previous list.
If no new spelling fits, the worker can try a fresh list. A gather or
fold copies packed values directly for equal lists. If the source list
is a shorter prefix, it replaces newly known inline spellings with their
codes and repacks values kept whole. Other list changes require reconstructing
every winning value. Whole frames still require the same dictionary ID.
Readers reconstruct just the selected values into reusable scratch.
Recovery checks the spellings, references, counts and original lengths
without reserving the claimed output size. Later reads rely on the frame
checksum and the checked representation.

Growth or turnover can trigger a new trial. At a pause, a quarter more
input earns another look. Once both forms are in use, this growth check
uses stored bytes, since a new range can dominate space while accounting
for little input. A pause can defer gathers for
a fresh sample, unless flush pressure requires progress. A trial that
saw waiting files or several stripes gets one more comparison when the
files form a single packed stripe. A new publication during that comparison
cancels the result. Recovery
counts growth from the picture in the checkpoint. A new choice affects
later builds. A bulk batch that finishes after a change flags files
using an earlier dictionary for the same refresh as existing stripes. Old files retain their own
dictionaries until the last reference drops.

## Reads and caches

The [pinning protocol](src/engine/pins.rs) brackets source selection with
the directory version. A latest reader takes pictures, the active table and
frozen tables in that order, then samples the clock. When published files
cover all allocated sequences it can omit tables. It retries on a version
change. A snapshot also captures live IDs, including empty keyspaces.
Directory changes can require any number of retries.

- [Gets](src/engine/read.rs) search the newest table first, then rows
  newest first. A deletion ends the search. The [record cache](src/engine/records.rs)
  keys answers by prefixed key and checks the picture's generation.
  Publishing new data changes that generation. Rewriting the same data
  preserves it.
- [Multi-get](src/engine/multi.rs) sorts indices when needed, resolves
  each distinct key once and groups probes by packed block. It returns
  values in input order. Both lookup paths copy answers to reader buffers
  before releasing their active pins.
- [Scans](src/engine/catalog/read.rs) compare waiting and packed heads
  before requesting a winning value. A [table](src/engine/tables.rs) can
  still hide it. A separator reaching a range end rules out later blocks
  even for an inclusive end. A separator still matching a prefix leaves
  the next block undecided.
- The [block cache](src/run/cache.rs) identifies immutable backing and
  block number. Point readers reserve one local slot for the oldest row
  and another for newer rows. See [cache selection](docs/guide.md#caches).

## Failure and shutdown

A failed build leaves its inputs readable. The pool can return an
unfinished claim and resume on writer admission. A panic while changing
the schedule can leave it inconsistent with a catalog. The pool then
refuses further work. See [failure reporting](docs/guide.md#errors).

[Close](src/engine/handle.rs) wakes writers, takes all open-state stripes
exclusively and marks the engine closed. A latest reader registers its
own gate before checking that flag. Close drains those gates and joins
workers before releasing the directory lock. Scans release their gate
after pinning and can continue, as can snapshots.

## Memory accounting

The [ledger](src/ledger.rs) tracks charges by owner. An active table
charges allocated index pages and buys arena [credit](src/memtable/credit.rs)
in 64 KiB steps. Freezing returns
unused credit. Publication moves the exact table charge to retained
memory until the last reference drops. Build output moves to run storage.
A concurrent sample can count a transfer twice. Directory charges cover
live keyspace entries and their shared state, planner map capacity and
immutable catalog pages. Each packed run pays once for its shared header.
Filters, dictionary tables, workspace, caches and idle reader buffers also
count. Unused tree map capacity and small allocations such as handles can
still make the live heap larger than the ledger total.

Admission initially counts full checked-out [chunks](src/chunk.rs)
alongside the other charges. Near the ceiling it sums unused capacity by
stripe to avoid counting used bytes twice. Statistics take that more
precise sum. With a limit, idle reader buffers across threads can keep up
to one sixteenth of the ordinary writer ceiling.

Spare buffers, active readers, checkpoint buffers, thread stacks
and allocator overhead also affect [resident memory](docs/performance.md#sizing-a-store).

### Wave admission

With a memory limit `L`, [pool setup](src/engine/waves.rs) and
[writer admission](src/engine/resources.rs) use integer byte counts.

| Quantity | Calculation |
| --- | --- |
| Background allowance `B` | `min(L / 12, 320 MiB)` |
| Free chunk reserve `R` | `min(L / 128, 32 MiB)` rounded down to whole MiB |
| Delete reserve `D` | `min(clamp(L / 64, 512 KiB, 8 MiB), L / 16)` |
| Ordinary ceiling `W` | `L - B - R - D` |
| Rotation target `T` | `min(memtable_size, L / 24)` |
| Extra for a table request charged `n` | `max(0, n - 64 KiB) + 2 × max(0, n - T)` |

Ordinary table admission requires usage strictly below `W` less the
extra. Eligible delete-only requests can add `D`. A zero ceiling refuses
immediately. Bulk ingestion can fill `W` exactly and cannot spend `D`.
Under pressure the engine sheds caches and seals the open wave before
waiting for builds. This keeps another flush from adding a key merge
to the work ahead of the gather. If frozen tables filled another wave
while the writer waited, the engine seals that wave too. It can also
freeze tables, reclaim buffers or request folds. For ordinary writes
below the active floor of `ceil(T / 16)` it can return credit in place of
a tiny flush. A table with deletes still flushes under pressure
because a few tombstones can free large values. See [handling refusal](docs/guide.md#memory-and-admission).

[Worker reservations](src/engine/waves/memory.rs) gate dispatch separately
from charges. A slot allows two target pieces, a chunk, scratch and a
gather cache. The piece target is `min(L / 48, 64 MiB)` and the cache
budget is `min(L / 32, 40 MiB)`. Subtract current charges and active
reservations from `L - R`. If another full slot will not fit, wait for
running work. A lone worker can trim its cache and drain frozen tables
before parking rewrites. A large record or uneven interval can overshoot
the estimate.

A fold publishes one interval at a time. An input file that straddles a
cut stays charged until the fold clears its last keys and readers let go.
Under a limit the planner caps a gather's interval target at a quarter
of the worker piece target. This lets a later fold release files as it
advances without forcing small gathers to split into many files.

[Dictionary training](#dictionary-training) leaves room for unfinished
pieces, a flush slot and, during writes or builds, `min(L / 8, 64 MiB)` for writers. After publication, only
the bytes still held by a piece count against the training budget.
The trainer charges its workspace up front. When it holds the only
reservation, a builder can use that slot to drain frozen tables or run
with a smaller gather cache. Only other builds can delay this handoff.

## Checkpoints

The [manifest](src/engine/checkpoint/manifest.rs) is version 10,
[packed runs](src/run/mod.rs) version 9 and [tables](src/engine/checkpoint/tables.rs)
version 3. Dictionary files (`TSRDICT3`) store the ordered word spellings
after the compression dictionary under the same checksum. Recovery
rebuilds the lookup tables. When a keyspace uses both forms, an optional
manifest flag adds the other dictionary ID and the keys where the form
switches. Files alone cannot locate a switch in a gap or distinguish
an older dictionary from one still in use during a fold. See [directory layout and recovery decisions](docs/guide.md#opening-and-backups)
and [migration](docs/releases.md#moving-to-a-new-format).

1. [Serialize checkpoints](src/engine/handle.rs) and read the committed
   manifest, if present. The [writer](src/engine/checkpoint/write.rs)
   pins published pictures, schedules, frozen cohorts and active views
   under all writer stripes and shared metadata at one sequence ceiling.
   It releases those locks before file I/O.
2. Check the saved [schedule](src/engine/waves/persist.rs) against the
   pinned rows. The manifest lists shared [data files](src/engine/checkpoint/files.rs)
   by kind, ID, length and checksum. A packed view names its file by
   position in the packed list, row and optional inclusive bounds.
   Reuse checks the expected length. The writer can save independent
   packed and waiting files concurrently. It joins every writer before
   syncing the data directory and records results in catalog order.
3. For each unflushed cohort, carry forward its previous table files
   if all have the recorded lengths. Add a file for newer live records
   if needed. Otherwise rewrite the cohort from its pinned views. Once
   published, its files in the catalog take the place of these tables.
4. Sync new data and the data directory, encode and decode the manifest,
   then sync it and the directories leading to it. Write the generation
   and the manifest's XXH64 to `CURRENT.tmp` with their own checksum,
   sync the file, rename it over `CURRENT` and sync the store directory.
   Only then try to reclaim files outside the new and previous generations. See
   [commit outcomes](docs/guide.md#durability-checkpoints-and-recovery).

[Recovery](src/engine/checkpoint/recover.rs) checks the manifest version
before interpreting the rest of the header. It loads dictionaries and
opens each [packed run](src/run/reader/checkpoint.rs) once per backing.
The frames, index and footer are stored verbatim. Logical size, payload,
largest block, sample weight, raw bytes and column expansion follow,
then the tombstone flag and the width and bytes of the
[settled block counts](src/run/settled.rs).
[Waiting files](src/run/waiting/persist.rs) already contain the weights,
restart index and page directories. Recovery reads them in parallel and
links key streams to pages in manifest order.

In unit tests each checkpoint also goes through the full record walk.
It checks keys, filters, word lengths, overlapping page copies and the
stored counts against the decoded records.

Recovery rejects a clock beyond the [last sequence number](#visibility).
It resumes above the saved clock, including unused numbers, and
rebuilds each frozen table from its checkpoint files, sorting by
key then descending sequence and keeping the newest copy per key within
a cohort. Recovered tables start frozen.

The [catalog checks](src/engine/catalog/persist.rs) require strictly
increasing cuts and agreement between rows and completed intervals.
A partial job retains its input ranges and its visible output. Recovery
[rebuilds the planner](src/engine/planner/persist.rs) for unfinished work.
Worker claims, memory reservations and quiet deadlines start afresh.
