# Development

`rust-toolchain.toml` pins Rust 1.98.1 with `rustfmt` and `clippy`. The
crate's minimum supported Rust version is 1.89 (`rust-version`), verified by
`just msrv`. Other tools: [just](https://just.systems), Python 3.9+ (for
`scripts/release.py`, `scripts/repeat.py`, `tools/bench/ab.py`), a C compiler
(for bundled Zstandard), plus Colima and Docker for container validation.

## Recipes

CI and `scripts/validate.sh` use the same `justfile` recipes.

| Recipe | What it runs |
| --- | --- |
| `just` | list recipes |
| `just fmt` | `cargo fmt --check` (`cargo fmt` fixes formatting) |
| `just clippy` | all targets with default and all features, plus the library and `counters` with only `diagnostics`, warnings denied |
| `just test` | `test-default` followed by `test-diagnostics` |
| `just test-default` | unit, integration and doc tests with default features |
| `just test-diagnostics` | library tests whose path contains `diagnostics` and the four integration targets that require it |
| `just doc` | rustdoc with warnings and `missing_docs` denied |
| `just examples` | runs every example in `examples/`; each asserts its own output |
| `just long` | ignored long correctness campaigns on 2 test threads |
| `just work-counts` | [catalog measurements and planner simulations](#work-counts), one at a time |
| `just repeat N FILTER... [--load]` | builds library test binary once, repeats matching tests in fresh processes |
| `just build` | release build of the library |
| `just package` | `cargo package --locked` + `scripts/release.py check-package` |
| `just msrv` | `cargo check` and Clippy on all targets with Rust 1.89 |
| `just scripts-test` | unit tests for `scripts/release.py` and `tools/bench/ab.py` |
| `just all` | `fmt`, `clippy`, `test`, `doc`, `examples`, `long`, `package`, `scripts-test` |
| `just validate [STEP]` | `scripts/validate.sh STEP` |
| `just bench [ARGS]` | macOS comparison harness (`tools/bench/run.sh`) |
| `just release-prep X.Y.Z` | prepare release commit; see [Releasing](releases.md#releasing) |

These are the recipes inside CI and validation. Use the
[container commands](#container-validation) below for local execution.

`just package` inspects the committed tree, so commit before running it.

The default suite includes bounded mutation tests, a concurrent sequence model
(20-second process deadline) and a five-keyspace model with drops, snapshots,
reopens and checkpoints taken inside flushes, compactions and ingestion. `just long` runs longer variants (splitting keyspace seeds 3–7 and
8–11 across two threads). Set `TESSERA_TEST_SEED=<u64>` to vary campaign seeds
reproducibly, for example:
`scripts/validate.sh exec 300 env TESSERA_TEST_SEED=7 just long`.
Large-allocation boundary tests run only in the container via
`scripts/validate.sh limits`.

### Work counts

Run `scripts/validate.sh exec 900 just work-counts` to print the results of
these ignored tests. They run on demand, outside the correctness campaigns.

| Test | What to look for |
| --- | --- |
| `catalog_work_counts` | Compare lookup and scan work at rest, after a burst and midway through a fold and gather. |
| `publication_copies_only_paths_at_both_scales` | Check that publishing an edit copies few index pages even in a large catalog. |
| `job_start_work_counts` | Check merge and gather startup costs, piece sizes and how much input remains pinned. |
| `fold_start_work_counts` | Check startup work and piece balance for a fold across many files. |
| `loads_of_all_sizes` | Check planner bounds across load sizes, write patterns and worker counts. |
| `settings_compared` | Compare simulated compaction work at different stripe limits and wave sizes. |
| `steady_arrivals_and_frozen_tables` | Inspect folds under steady arrivals and compare limits on frozen tables. |

## Repeat gate and CI tiers

For concurrency changes, repeat affected tests 20 times alone and under CPU
load: `scripts/validate.sh repeat 20 write_queue:: waves::tests::quiet_ waves::tests::low_rate_trickle --load` (omit
`--load` for the solo run). Filters are OR-combined substrings of library test
names; each iteration spawns a fresh process with 2 test threads and stops on
the first failure. `--load` schedules CPU ballast
using the block codec model. The runner checks every filter, including
the load test, against the compiled test list before the first pass. The
container timeout is `300 + 30 × N` seconds.

PR and push CI run `checks`, `long` and `msrv` in parallel, with the four
platform jobs depending on `checks`. The weekly Monday `stress` workflow runs
on Ubuntu: `long` seeded by run number, 20 runs of `just test`, and 20
`--load` repeats of `write_queue::`, quiet and trickle flushes, `bounded_concurrent_model`
and `partition_tests::`.

## Container validation

Run tests, Clippy, fault injection and any unbounded workload through
`scripts/validate.sh`, not directly on macOS (macOS cannot enforce a
per-process memory ceiling). Each step runs in an offline Linux container
inside Colima (4 GiB VM, 3 GiB cgroup with no swap, 2 CPUs, 256 pids, 512 MiB
`/tmp` tmpfs and a per-step timeout). Image builds and dependency fetches use the network. Validation runs offline.

```sh
colima start
scripts/validate.sh image        # once: build toolchain image (online)
scripts/validate.sh msrv-image   # once: add Rust 1.89 (online)
scripts/validate.sh deps         # after dependency changes (online)
scripts/validate.sh verify       # prove memory, pid and time limits hold
scripts/validate.sh exec 300 just examples
scripts/validate.sh quick        # cached fmt, Clippy and default tests
scripts/validate.sh              # clean check (also scripts/validate.sh check)
scripts/validate.sh full         # check, package, release build and limits
scripts/validate.sh msrv         # `just msrv`
scripts/validate.sh repeat 20 write_queue:: waves::tests::quiet_ waves::tests::low_rate_trickle --load
scripts/validate.sh coverage DIR # line coverage of the default tests
scripts/validate.sh exec 60 CMD  # run any command under the same limits
```

Use `quick` while editing. It keeps the checkout's build cache and lets Cargo
compile incrementally. For a clean verdict, run `check`. It starts with an
empty cache and disables incremental compilation. It runs the same steps as
`quick`, then `test-diagnostics`, `doc`, `examples`, `long` and `scripts-test`.
Each test step builds and runs its suite under one timeout. CI also checks the
package and builds the release library. Use `full` to include both locally
along with the large-allocation tests.

`coverage` builds the default tests (not doctests) with
`-C instrument-coverage` in a target directory of their own, runs them, and
writes `DIR/coverage.txt` (default `target/coverage`): covered and total
lines for each library file and directory, from the image's `llvm-profdata`
and `llvm-cov`, and `DIR/uncovered.txt`: each library line no test reached,
as `path:line`, to compare two runs line by line. Test code, `#[cfg(test)]`
modules and `tests/`, is left out, so removing a test lowers a number only if
a library line loses its last test.

Each step prints exit status, peak memory, OOM kills, wall time and bytes
written. To test a separate worktree or copy, set `TESSERA_SOURCE=$PWD`. Each
git checkout or worktree has its own build cache. The first run after the
checkout is deleted removes its cache.
Any other copy gets a cache for that run only. Wrap long runs with
`caffeinate -i` so host idle sleep cannot pause the VM under the step timeout.
Check `docker --context colima ps -q --filter label=tessera.validate` before
starting so two containers do not contend for the VM's RAM, and stop Colima
when done if nothing else is using it.

## Tests

The names of a layer's tests list what it promises. Its model then checks all
of that together on random input:

| Layer | Model |
| --- | --- |
| Blocks | `src/block/tests.rs` |
| Memtable | `src/memtable/tests.rs` |
| Packed runs | `src/run/tests/model.rs` |
| Catalog and waiting files | `src/engine/catalog/tests/pictures.rs` |
| Planner | `src/engine/planner/tests.rs` |
| Write queue | `src/engine/write_queue/tests.rs` |
| Memory limit | `tests/memory.rs` |
| Damaged checkpoints | `src/engine/checkpoint/robustness.rs` |
| A whole store, with crashes and panics | `tests/model.rs` |

1. A test is named for the behaviour it proves, in the present tense, never
   for a bug, a fix or a mechanism.
2. Public behaviour is tested through the public API in `tests/`. An internal
   test needs a documented invariant, a documented work bound or a state the
   API cannot reach.
3. A model draws the edge shapes (`edge_keys`, oversized records), and fails
   if its default run misses a state it is there to reach.
4. Point cases are a few worked examples of a behaviour. Extend a test before
   adding a near-duplicate.
5. A bug is caught first by making the model or the behaviour's test fail on
   it. A test of its own is added only if neither can.
6. Tests of a mechanism leave with it. Work is asserted as a bound.
7. A concurrency test stops a thread at a point of `src/engine/hooks.rs` and
   waits for the event it is about. A timeout only ends a hang, and only a
   test about time may sleep.
8. What only tests call stands in a test module. Library files keep the
   points where a test steps in. A library test that needs `diagnostics` has
   the word in its name, or no recipe runs that part.
9. A default test takes about a second. Heavier work is a seeded model with
   a `long_` variant, which `just long` runs.

## Checking for regressions

Use two complementary tools before merging performance-sensitive changes:

1. **Work and memory counters (container):** the hidden `diagnostics` feature
   exposes work by destination, write amplification, decoded bytes and wait
   counters. Run `tools/counters.rs` as `--example counters` under container
   limits (add `,tools-memory` on Linux for Rust heap tracking):
   ```sh
   scripts/validate.sh exec 600 cargo run --locked --release \
     --features diagnostics --example counters -- --scale 4 A B
   ```
   See [tools/README.md](../tools/README.md) for all scenarios and audit flags.
2. **Interleaved A/B comparison (macOS host):** `tools/bench/ab.py` compares
   two commits (or one commit with different env settings) in alternating
   `ABBA...` replicates under `caffeinate -i`, excluding runs overlapped by
   system sleep, and reports changes using the [metric thresholds](../tools/bench/README.md). Smoke-test new paths first with
   `TESSERA_BENCH_SCALE=32`:
   ```sh
   TESSERA_BENCH_SCALE=32 tools/bench/ab.py dev my-branch -- --case load,reads --dataset C --engine tessera
   tools/bench/ab.py dev dev --variant-env TESSERA_BENCH_COMPRESSION=fast-decode -- --dataset C --engine tessera
   ```
   Results (`ab.csv`, `ab.md`, `meta.json`) write to `target/ab/<timestamp>/`.
   For RocksDB comparisons (`just bench`) and Homebrew/RocksDB prerequisites,
   see [tools/bench/README.md](../tools/bench/README.md). Keep `environment.txt`
   and raw bench outputs out of commits.

## Commits

Use [Conventional Commits](https://www.conventionalcommits.org):
`type(scope): lower-case imperative summary`, at most 72 characters, with no
attribution trailers (`Co-Authored-By`, `Signed-off-by`, etc.).

- **Types:** `feat`, `fix`, `perf`, `refactor`, `test`, `docs`, `build`, `ci`,
  `chore`, `revert`.
- **Scopes:** `engine`, `api`, `memtable`, `run`, `block`, `compaction`,
  `read`, `checkpoint`, `memory`, `bench`, `tools`, `ci`, `docs`, `deps`.

By default `scripts/release.py` appends grouped commit subjects after any
hand-written `## Unreleased` notes. For a complete hand-written section,
start its body with `<!-- curated -->` on its own line. Preparation removes
the marker, requires nonempty notes and omits the generated list. Preview
the result as described in [Releasing](releases.md#releasing).

In the generated list, `feat`, `fix`
and `perf` map to Features, Fixes and Performance; any `api`-scoped commit
maps to API; `test`, `ci`, `chore` and `docs` are omitted unless scoped `api`;
all others go under Other. Append `!` after the type or scope for breaking
changes.
