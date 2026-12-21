# Installation and releases

Tessera is a library crate (`publish = false`, not on crates.io, no binaries).
Each release is a `vX.Y.Z` Git tag with a
[GitHub Release](https://github.com/jo-cube/tessera/releases) carrying
maintainer notes (falling back to [CHANGELOG.md](../CHANGELOG.md)), the
archived `.crate` source package and `SHA256SUMS`.

## Install

Add Tessera by Git release tag in `Cargo.toml`—see
[README.md](../README.md#install) for the current release tag. Cargo records
the tagged commit in `Cargo.lock`; bump the tag to upgrade. For private Git
access, set `net.git-fetch-with-cli = true` in `.cargo/config.toml` so Cargo
reuses your `git` credentials.

Building requires Rust 1.89 or newer (`rust-version`) and a C compiler for the
bundled Zstandard (`zstd-sys`). There are no other system dependencies.

## Versioning and compatibility

Tessera follows [Semantic Versioning](https://semver.org). Before 1.0:

- a minor release (`0.x` → `0.y`) may break the public API, the checkpoint
  format or the minimum Rust version (called out in the changelog);
- a patch release (`0.x.y` → `0.x.z`) preserves all three.

The `diagnostics` and `tools-memory` features are unstable internal tools, not
part of the public API.

### Checkpoint format

Accepted format versions are listed in
[Checkpoints](../ARCHITECTURE.md#checkpoints), and the directory layout in
[Durability, checkpoints and recovery](guide.md#durability-checkpoints-and-recovery).
No cross-version checkpoint compatibility is promised before 1.0.

- Patch releases read and write the exact format of their minor release.
- A minor release that changes the layout of existing files bumps their
  version and notes it in `CHANGELOG.md`; files written with a newly added
  option may be rejected by older releases without a version change. Recovery
  rejects unsupported file versions with `ErrorKind::Corruption` without
  altering the directory.
- There is no in-place converter: to cross a format change, open the directory
  with the older release, read every keyspace into an engine on the target
  release, and checkpoint to a fresh directory.

## Supported platforms

| Platform | CI runner | Verified by CI |
| --- | --- | --- |
| Linux x86-64 | `ubuntu-24.04` | `just all`, tests, release build, MSRV |
| Linux arm64 | `ubuntu-24.04-arm` | tests, release build |
| macOS arm64 | `macos-15` | tests, release build |
| macOS x86-64 | `macos-15-intel` | tests, release build |

**Windows is not supported.** Checkpoints sync modified directories by opening
them with `File::open` and calling `sync_all`. On Windows that invokes
`FlushFileBuffers` on a read-only handle and fails with access denied. A
Windows port needs its own durability design, so CI does not target Windows.
Other Unix platforms are untested.

## Limitations

- The compressed dataset must fit in RAM; `memory_limit` is a writer admission
  budget, not a hard cap on process RSS.
- Persistence is strictly explicit checkpoints; closing or crashing discards
  all writes since the last checkpoint.
- Checkpoints require local POSIX file/directory `fsync`, advisory locks and
  atomic rename; network filesystems are unsupported and tests cannot prove
  power-loss hardware behaviour.
- Atomic batches span keyspaces, but read/write transactions, replication and
  disk tiering are out of scope.
- Open snapshots and latest-state scans retain the runs and memtables they see
  until dropped, counting toward writer admission.
- Keyspace counts are bounded; see [Limits](guide.md#limits).
- Worker panics are reported by `Engine::close`. See [retry behaviour](guide.md#errors).

## Releasing

1. On a clean, CI-green `dev`, run `just release-prep X.Y.Z`. It rejects older
   versions or existing tags/sections, updates `Cargo.toml`, `Cargo.lock` and
   the lockfiles under `tools/`, prepends a `CHANGELOG.md` section from
   conventional commits since the previous tag (folding `## Unreleased`), and
   commits `chore: release X.Y.Z`. Review the generated list and update the
   [installation tag](../README.md#install) in the release commit. The script
   leaves the README unchanged.
   (`--dry-run FILE` previews the changelog without modifying files.)
2. Run the container gates: `scripts/validate.sh verify`,
   `scripts/validate.sh full` and `scripts/validate.sh msrv`
   ([docs/development.md](development.md#container-validation)). Merge to
   `main` via PR.
3. In the [GitHub Releases UI](https://github.com/jo-cube/tessera/releases/new),
   create tag `vX.Y.Z` on `main`, write release notes and publish. The
   **release** workflow runs three jobs on the same resolved commit:
   - **prepare:** validates the tag matches `Cargo.toml`, `Cargo.lock` and the
     lockfiles under `tools/`, plus `origin/main` ancestry and `CHANGELOG.md`.
   - **verify:** runs the full **ci** workflow with `package: true` (all four
     platforms + MSRV) and uploads the checked `.crate` artifact.
   - **publish:** adopts the release if it has no assets (or creates a draft),
     uploads `tessera-X.Y.Z.crate` and `SHA256SUMS`, verifies names, sizes and
     server SHA-256 digests, rechecks the tag, and publishes drafts. Never
     overwrites existing assets.

**Release candidates** use the form `X.Y.Z-rc.N` (tag `vX.Y.Z-rc.N`, `N >= 1`)
with SemVer precedence (`0.3.0 < 0.4.0-rc.1 < 0.4.0`). Both release candidates
and the final `X.Y.Z` release list commits since the previous stable `vX.Y.Z`
tag (RC sections stay in `CHANGELOG.md` as history). Tick **Set as a
pre-release** in the Releases UI; the **publish** job also enforces
`prerelease: true` and never marks an RC as latest.

Manual workflow dispatch with a `ref` runs only `prepare` and `verify` (never
publishes). Protect `v*` tags with a repository rule so published tags cannot
be moved or deleted.

### If a release fails midway

- **prepare failed:** no assets attached. Fix the cause; if source is bad, fix
  on `dev` and cut a new version (leave the old tag).
- **verify failed:** no assets attached. Re-run for runner flakes, or fix on
  `dev` and release a new version.
- **publish failed with no assets:** keep the tag and release and re-run
  (verified artifacts stay for 14 days).
- **publish failed with partial assets:** retries refuse partial assets. Delete
  an incomplete draft explicitly and re-run; never replace a published release
  (cut a new version instead).
- **publish timed out with both assets present:** verify names, sizes,
  checksums and draft state before acting—a retry refuses existing assets.
