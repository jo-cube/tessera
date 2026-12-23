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

The `diagnostics` and `tools-memory` features are unstable internal tools, not
part of the public API.

### Checkpoint format

Accepted format versions are listed in
[Checkpoints](../ARCHITECTURE.md#checkpoints), and the directory layout in
[Durability, checkpoints and recovery](guide.md#durability-checkpoints-and-recovery).
Patch releases retain the same layout. A minor release that changes an
existing file layout bumps its version. An older reader may also reject
files written with a new option. See the [changelog](../CHANGELOG.md) before
upgrading or rolling back.

### Moving to a new format

Tessera 0.8.0 cannot open checkpoints from 0.7.0 or earlier. Opening a
0.7.0 checkpoint returns `ErrorKind::Corruption` with the reason
`unsupported manifest version 6`. The engine leaves the checkpoint files in place. There is no in-place
conversion. A directory without `CURRENT` [opens empty](guide.md#opening-and-backups),
so check that the old executable sees the expected state before exporting.

1. Pause writes. Checkpoint with the old release and record the matching
   input position. Close it, back up the whole directory and keep the old
   executable. Record the intended prefix filters from your configuration.
   The public API lists names but has no getter for the filter rule.
2. Rebuild from the source log, or export with the old executable. For an
   export, enumerate `engine.keyspaces()`, open each with `existing_keyspace`
   and use `snapshot.reader()` with `reader.range(&space, ..)`. Consume
   each pair before calling `next()?` again. Preserve empty keyspaces and
   arbitrary bytes, for example with length-prefixed fields. Distinguish
   `None` from `Some(Vec::new())` in `engine.metadata()`.
3. With the new release, create a **fresh directory**. Reapply the intended
   [keyspace options](options.md#keyspace-options) and import in bounded
   batches. Check the [record limit](guide.md#limits) for the new IDs.
   Use `checkpoint_with` for matching metadata or `checkpoint` if
   there was none. Close the engine.
4. Reopen and compare the names, contents and resume position with the
   source before switching traffic. Keep the old checkpoint until you can
   recover the new one and replay any later writes. To roll back after
   accepting writes, replay those changes against the old format too.

## Supported platforms

| Platform | CI runner | Verified by CI |
| --- | --- | --- |
| Linux x86-64 | `ubuntu-24.04` | `just all`, tests, release build, MSRV |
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
