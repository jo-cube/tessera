# Installation and releases

Tessera is distributed as a library by Git tag (`publish = false`).
Each release is a `vX.Y.Z` Git tag with a
[GitHub Release](https://github.com/jo-cube/tessera/releases) carrying
maintainer notes (falling back to [CHANGELOG.md](../CHANGELOG.md)), the
archived `.crate` source package and `SHA256SUMS`.

## Install

Add Tessera by Git release tag in `Cargo.toml`—see
[README.md](../README.md#install) for the current release tag. Cargo records
the tagged commit in `Cargo.lock`. Change the tag to upgrade. For private Git
access, set `net.git-fetch-with-cli = true` in `.cargo/config.toml` so Cargo
reuses your `git` credentials.

Building requires Rust 1.89 or newer (`rust-version`) and a C compiler for the
bundled Zstandard (`zstd-sys`). There are no other system dependencies.

## Versioning and compatibility

Tessera follows [Semantic Versioning](https://semver.org). Until 1.0 the following rules apply.

- a minor release (`0.x` → `0.y`) may break the public API, the checkpoint
  format or the minimum Rust version (called out in the changelog).
- a patch release (`0.x.y` → `0.x.z`) preserves all three.

The `diagnostics` and `tools-memory` features are internal tools outside
the stable API.

### Checkpoint format

Accepted format versions are listed in
[Checkpoints](../ARCHITECTURE.md#checkpoints), and the directory layout in
[Durability, checkpoints and recovery](guide.md#durability-checkpoints-and-recovery).
Patch releases retain the same layout. A minor release that changes an
existing file layout bumps its version. An older reader may also reject
files written with a new option. See the [changelog](../CHANGELOG.md) before
upgrading or rolling back.

### Moving to a new format

**From 0.8.0, rebuild in a fresh directory.** The two releases cannot
open each other's checkpoints. The [compatibility notes](../CHANGELOG.md#compatibility-with-080)
give the exact `CURRENT` errors and the API changes. Leave the original
files together. Replacing or deleting `CURRENT` cannot convert a store.

1. **Save the source.** Pause writes and keyspace changes. Take a checkpoint
   with 0.8.0 and record the matching input position. Close the store,
   back up the whole directory and keep the 0.8.0 executable. Record the
   prefix filters from your configuration. Version 0.8.0 has no getter
   for them.
2. **Export with 0.8.0.** Check that `CURRENT` exists before calling
   `Engine::open`, which otherwise starts empty. Verify the expected
   keyspaces and resume position. Take one snapshot and make a reader
   with `snapshot.reader()`. For each name in `engine.keyspaces()`, save
   the name even if the keyspace is empty. Look it up with
   `existing_keyspace` and scan `reader.range(&space, ..)`. Write each
   key and value before calling `next()?` again. Length-prefixed bytes
   preserve empty fields and arbitrary binary data. Save `engine.metadata()`
   separately, distinguishing `None` from `Some(Vec::new())`. Close the store.
3. **Import with the target release.** Open the fresh directory with
   `Engine::open`. Recreate each keyspace with `keyspace_with` and its
   [saved settings](options.md#keyspace-options). Use bounded batches
   and `Engine::write`. IDs can change, so allow for the
   [keyspace prefix](guide.md#limits). If you have the complete source log,
   you can replay it to the saved position instead of exporting and importing.
4. **Save and verify.** Call `checkpoint_with` for present metadata,
   including an empty blob, or `checkpoint` for none. Close and reopen with
   `Engine::open_existing`. Compare the names, `Keyspace::options()`,
   every ordered key and value, metadata and resume position against the
   source and recorded settings before switching traffic. Keep the old
   store and later input. Rolling back after accepting writes requires
   replaying those changes with 0.8.0.

## Supported platforms

| Platform | CI runner | Verified by CI |
| --- | --- | --- |
| Linux x86-64 | `ubuntu-24.04` | standard checks, long tests, release build, MSRV |
| Linux arm64 | `ubuntu-24.04-arm` | tests, release build |
| macOS arm64 | `macos-15` | tests, release build |
| macOS x86-64 | `macos-15-intel` | tests, release build |

**Windows is unsupported.** The checkpoint protocol relies on opening and
syncing directories. Other Unix platforms are outside this CI matrix.

## Limitations

- Keep the working data and [peak memory requirements](performance.md#sizing-a-store)
  within RAM. There is no disk tier.
- Use [explicit checkpoints](guide.md#durability-checkpoints-and-recovery)
  and replay. Network filesystems and external writers are unsupported.
  The tests cannot establish how hardware behaves on power loss.
- Atomic batches span keyspaces. Serialize read-modify-write operations in
  the application. The engine provides neither read/write transactions nor
  replication.
- See [input and keyspace limits](guide.md#limits) and
  [handling worker failures](guide.md#errors).

## Releasing

1. On a clean, CI-green `dev`, preview with
   `just release-prep X.Y.Z --dry-run /tmp/tessera-notes.md`. Check the
   [notes](development.md#commits) and run `just release-prep X.Y.Z`.
   This updates the manifest, all lockfiles and README install tag,
   moves the notes into a dated section of `CHANGELOG.md` and commits
   `chore(ci): release X.Y.Z`. A missing or ambiguous install line stops
   preparation before any of these files change.
2. Review the commit. Run the [container gates](development.md#container-validation)
   (`msrv`, `full`, `verify`). Push the release commit on `dev`, wait for CI
   and merge the PR into `main`.
3. In the [GitHub Releases UI](https://github.com/jo-cube/tessera/releases/new),
   create tag `vX.Y.Z` on `main`, write release notes and publish. The new tag
   triggers three **release** jobs on the same resolved commit.
   - **prepare** validates the tag matches `Cargo.toml`, `Cargo.lock` and the
     lockfiles under `tools/`, plus `origin/main` ancestry and `CHANGELOG.md`.
   - **verify** runs the full **ci** workflow with `package: true` (all four
     platforms + MSRV) and uploads the checked `.crate` artifact.
   - **publish** adopts the release if it has no assets (or creates a draft),
     uploads `tessera-X.Y.Z.crate` and `SHA256SUMS`, verifies names, sizes and
     server SHA-256 digests, rechecks the tag, and publishes drafts. Never
     overwrites existing assets.

**Release candidates** use the form `X.Y.Z-rc.N` (tag `vX.Y.Z-rc.N`, `N >= 1`)
with SemVer precedence (`0.3.0 < 0.4.0-rc.1 < 0.4.0`). Generated lists for candidates
and the final release both start at the previous stable tag. Candidate
sections remain in the changelog. Tick **Set as a
pre-release** in the Releases UI. The **publish** job also enforces
`prerelease: true` and never marks an RC as latest.

Manual dispatch resolves the requested `ref` and runs verification. It
skips tag validation and publication. Protect `v*` tags with a repository rule so published tags cannot
be moved or deleted.

### If a release fails midway

- **If preparation fails**, no assets were attached. Fix the cause. For a
  source change, cut a new version and leave the old tag.
- **If verification fails**, retry transient runner failures or fix on
  `dev` and release a new version.
- **If publishing fails before upload**, keep the tag and release and
  rerun while the verified artifact remains available (14 days).
- **If only some assets arrived**, retries refuse existing assets. Inspect
  the draft before deleting an incomplete draft and rerunning. For a
  published release, cut a new version.
- **If both assets arrived before a timeout**, verify names, sizes,
  checksums and draft state before acting.
