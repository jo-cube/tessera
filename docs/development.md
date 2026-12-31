# Development

`rust-toolchain.toml` pins Rust 1.98.1 with `rustfmt` and `clippy`. The
crate's minimum supported Rust version is 1.89 (`rust-version`), verified by
`just msrv`. Other tools include [just](https://just.systems), Python 3.9+ (for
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
| `just test-default` | `test-guide`, then unit, integration and doc tests with default features |
| `just test-guide` | build the default library and run the Rust examples in `docs/guide.md` with rustdoc |
| `just test-diagnostics` | library tests whose path contains `diagnostics` and the four integration targets that require it |
| `just doc` | rustdoc with warnings and `missing_docs` denied |
| `just examples` | runs every example in `examples/`; each asserts its own output |
| `just long` | ignored long correctness campaigns on 2 test threads |
| `just work-counts` | [catalog measurements and planner simulations](#work-counts), one at a time |
| `just repeat N FILTER... [--load]` | builds library test binary once, repeats matching tests in fresh processes |
| `just build` | release build of the library |
| `just package` | `cargo package --locked` + `scripts/release.py check-package` |
| `just msrv` | `cargo check` and Clippy on all targets with all features on Rust 1.89 |
| `just scripts-test` | unit tests for `scripts/release.py` and `tools/bench/ab.py` |
| `just all` | `fmt`, `clippy`, `test`, `doc`, `examples`, `long`, `package`, `scripts-test` |
| `just validate [STEP]` | `scripts/validate.sh STEP` |
| `just bench [ARGS]` | macOS benchmarks and portable replay (`tools/bench/run.sh`) |
| `just release-prep X.Y.Z` | prepare release commit; see [Releasing](releases.md#releasing) |

These are the recipes inside CI and validation. Use the
[container commands](#container-validation) below for local execution.

The [README quick start](../README.md#quick-start) runs as a library doc test. The
[guide](guide.md) is outside the crate archive, so its examples have a
separate recipe. Run `scripts/validate.sh exec 300 just test-guide` while
editing it. Commit before verifying the archive with `just package`.

The default suite includes a concurrent sequence model with a 20-second
child process deadline and a [store model](../tests/model.rs) covering
panics, crashes, concurrent checkpoints and reopen with different options.
`just long` runs extended campaigns. To vary campaign seeds reproducibly
set `TESSERA_TEST_SEED` to an unsigned 64-bit integer, for example with
`scripts/validate.sh exec 300 env TESSERA_TEST_SEED=7 just long`.
Large-allocation boundary tests run only in the container via
`scripts/validate.sh limits`.

### Work counts

Run `scripts/validate.sh exec 900 just work-counts` to print the results of
these ignored tests. See the [catalog](../ARCHITECTURE.md#catalog) for
how workers publish and combine files.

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

For concurrency changes, repeat affected tests 20 times alone and under
CPU load. For example, run this selection with and without `--load`.

```sh
scripts/validate.sh repeat 20 memtable::shared:: engine::table_tests:: \
  api_batch_tests:: waves::tests::quiet_ waves::tests::low_rate_trickle \
  bounded_concurrent_model --load
```

Each filter matches a substring of a library test name. A test runs if
any filter matches. Each iteration starts a fresh process with two test
threads. The first failure stops the run. `--load` adds the block codec
model to each pass. The [runner](../scripts/repeat.py) checks every
filter against the compiled test list first. The container timeout is
`300 + 30 × N` seconds.

PR and push CI run `checks`, `long` and `msrv` in parallel. Each platform
job builds the release library. Linux x86-64 runs its tests in `checks`,
the other platforms in their matrix jobs. CI also tests the portable replay
driver on Linux and the synthetic driver on macOS arm64, both without
RocksDB. Release verification uses the same jobs at the resolved commit.

Monday's [stress workflow](../.github/workflows/stress.yml) seeds
`long` with the run number. When moving or renaming tests, update its
repeat filters too. A filter that matches no test stops the repeat step
before the first iteration.

## Container validation

On macOS use `scripts/validate.sh` for tests, Clippy, examples and fault
injection. The runner sets a 3 GiB memory limit with no swap, 2 CPUs,
256 pids, a 512 MiB `/tmp` tmpfs and a timeout per step. Allow room in
the VM for Docker as well. Image builds and dependency fetches use the
network. Validation runs offline.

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

`coverage` instruments the default unit and integration tests and the
diagnostics selection in a separate target directory. It skips doctests
and the guide. Compare `coverage.txt` for line totals and `uncovered.txt`
for missed library lines. The default output directory is `target/coverage`.
See [coverage.py](../scripts/coverage.py) for test code exclusions.

Each bounded step reports exit status, peak memory including page cache,
out-of-memory kills and wall time. `disk_written` and `tmp_left` are in MiB.
The write count is a lower bound from the container at step exit. It
excludes tmpfs and can miss later writeback.

To test another checkout set `TESSERA_SOURCE` to its absolute path.
Each checkout has its own build cache. A later invocation prunes caches
whose source paths have disappeared. An exported copy gets a temporary
cache. Use `caffeinate -i` for long runs. Before starting, check
`docker --context colima ps -q --filter label=tessera.validate` and
`pgrep -f tessera-bench`. Run one container or benchmark at a time.

## Tests

Start at the suite for the layer you changed. [Engine tests](../src/engine.rs)
include files from `tests/` as library modules. For example, the filter
`api_batch_tests::write_each::` selects the independent-write tests in
`tests/batch.rs`.

| Layer | Model |
| --- | --- |
| Blocks | `src/block/tests.rs` |
| Memtable | `src/memtable/tests.rs` |
| Packed runs | `src/run/tests/model.rs` |
| Catalog and waiting files | `src/engine/catalog/tests/pictures.rs` |
| Planner | `src/engine/planner/tests.rs` |
| Shared table and batch visibility | `src/memtable/shared/tests.rs`, `src/engine/table_tests.rs`, `tests/batch.rs` |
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

Use both tools before merging performance-sensitive changes.

1. **Work and memory counters.** The hidden `diagnostics` feature
   exposes work by destination, write amplification, decoded bytes and
   writer waits. Run `tools/counters.rs` as `--example counters` under
   container limits. Add `,tools-memory` on Linux for Rust heap tracking.
   ```sh
   scripts/validate.sh exec 600 cargo run --locked --release \
     --features diagnostics --example counters -- --scale 4 A B
   ```
   See [tools/README.md](../tools/README.md) for all scenarios and audit flags.
2. **Timings on macOS.** Run
   `caffeinate -i env TESSERA_BENCH_SCALE=128 tools/bench/ab.py dev . --control -- --case load,reads --dataset C`.
   See the [comparison guide](../tools/bench/README.md#ab-comparisons)
   for six-round ordering, exclusions and how to interpret the ranges.
   Keep environment files and raw output out of commits. For the command
   above both sides use Tessera. [RocksDB](../tools/bench/README.md) is optional.

## Commits

Use the [Conventional Commits](https://www.conventionalcommits.org) form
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

In the generated list any `api` scope goes under API. Otherwise `feat`,
`fix` and `perf` go under Features, Fixes and Performance. The script
omits `test`, `ci`, `chore` and `docs` and groups the rest under Other.
Append `!` after the type or scope for breaking
changes.
