#!/usr/bin/env bash
# Runs Tessera's validation inside a resource-limited Linux container.
#
#   scripts/validate.sh image              build the toolchain image (online)
#   scripts/validate.sh deps               resolve and fetch crates (online)
#   scripts/validate.sh [check]            `just all`, one recipe per step, then a
#                                          release build (default)
#   scripts/validate.sh repeat N FILTER... [--load]  repeat library tests
#   scripts/validate.sh limits             the large-allocation boundary tests
#   scripts/validate.sh coverage [DIR]     line coverage of the default tests,
#                                          written to DIR/coverage.txt
#   scripts/validate.sh full               check, then limits
#   scripts/validate.sh msrv-image         add the minimum Rust toolchain (online)
#   scripts/validate.sh msrv               check and Clippy on that toolchain
#   scripts/validate.sh verify             prove the limits are enforced
#   scripts/validate.sh exec SECONDS CMD…  any command under the same limits
#
# macOS cannot enforce a per-process memory ceiling, and Cargo job counts bound
# parallelism rather than memory. The hard limits here are the Colima VM, which
# the hypervisor caps at 4 GiB in total, and a 3 GiB cgroup inside it. The
# cgroup sits below the VM size so an out-of-memory kill lands on the workload
# instead of on the guest kernel or Docker daemon.
#
# The image adds just, the prebuilt 1.59.0 binary checked against its
# published SHA-256 (see validate.Dockerfile).
#
# Anything that can loop or allocate without bound, including tests of
# deliberately broken code, belongs in this script and not in a host shell.
#
# Validation is offline. Only `image` and `deps` reach the network, and both
# run inside the same 4 GiB VM. `deps` downloads crates and updates Cargo.lock
# without compiling anything, so dependency build scripts only ever run in the
# offline container. Every other step uses the locked crates read-only.

set -euo pipefail

repo="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source_dir="${TESSERA_SOURCE:-$repo}"
image="${TESSERA_IMAGE:-tessera-validate:1.98.1}"
# The minimum supported Rust version, from Cargo.toml, as a full toolchain.
msrv="$(sed -n 's/^rust-version = "\(.*\)"$/\1/p' "$repo/Cargo.toml")"
case "$msrv" in *.*.*) ;; *) msrv="$msrv.0" ;; esac
msrv_image="$image-msrv$msrv"
docker=(docker --context "${TESSERA_DOCKER_CONTEXT:-colima}")

# Cargo fingerprints by path and mtime, and every source mounts at /work, so
# two sources must never share a build cache. A git checkout (its top level,
# main or worktree) keeps a volume of its own, named after its physical path.
# Any other source, such as an exported copy, may be replaced by files with old
# mtimes, so its volume lasts for this run only. Both carry the source path as
# a label, by which `prune_caches` finds those whose source is gone. Downloaded
# crates are the same for every source and live in their own volume.
source_path="$(cd "$source_dir" && pwd -P)"
# A git hook's GIT_DIR would make any directory look like a checkout.
if [ "$(env -u GIT_DIR -u GIT_WORK_TREE git -C "$source_path" rev-parse --show-toplevel 2>/dev/null)" = "$source_path" ]; then
  keep_cache=true
  path_hash="$(printf '%s' "$source_path" | git hash-object --stdin)"
  cache="tessera-cache-${path_hash:0:12}"
else
  keep_cache=false
  cache="tessera-cache-run-$$-$(date +%s)"
fi
crates_mount=tessera-crates:/crates:ro
network=none
offline=true
extra_mounts=()

memory=3g
# The /tmp tmpfs, charged to the container's memory.
tmpfs_size=512m
cpus=2
pids=256
run_label="tessera.validate=$$"

cleanup() {
  local ids tries=10
  ids="$("${docker[@]}" ps -q --filter "label=$run_label" 2>/dev/null || true)"
  if [ -n "$ids" ]; then
    # Word splitting is intended: one argument per container.
    # shellcheck disable=SC2086
    "${docker[@]}" kill $ids >/dev/null 2>&1 || true
  fi
  # A killed container releases its volume a moment later.
  while [ "$keep_cache" = false ] && [ "$tries" -gt 0 ] &&
    "${docker[@]}" volume inspect "$cache" >/dev/null 2>&1; do
    "${docker[@]}" volume rm "$cache" >/dev/null 2>&1 || sleep 1
    tries=$((tries - 1))
  done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Removes the build caches whose source directory no longer exists. One that is
# still in use stays until a later run.
prune_caches() {
  local line
  while IFS= read -r line; do
    [ -d "${line#* }" ] || "${docker[@]}" volume rm "${line%% *}" >/dev/null 2>&1 || true
  done < <("${docker[@]}" volume ls --filter label=tessera.source \
    --format '{{.Name}} {{.Label "tessera.source"}}')
}

preflight() {
  local limits
  if ! limits="$("${docker[@]}" info --format '{{.MemoryLimit}} {{.SwapLimit}} {{.PidsLimit}}' 2>/dev/null)"; then
    echo "error: the container runtime is not reachable. Start it with: colima start" >&2
    exit 2
  fi
  if [ "$limits" != "true true true" ]; then
    echo "error: runtime cannot enforce memory, swap and pid limits: $limits" >&2
    exit 2
  fi
}

require_image() {
  if ! "${docker[@]}" image inspect "$image" >/dev/null 2>&1; then
    echo "error: image $image is missing. Build it with: scripts/validate.sh image" >&2
    exit 2
  fi
}

build_image() {
  "${docker[@]}" build --pull=false --tag "$image" - < "$repo/scripts/validate.Dockerfile"
}

# The timeout runs inside the container, so it holds even if this script dies.
# Peak memory is the cgroup's and includes page cache, which is reclaimable.
# disk_written is what the container's cgroup had written to block devices
# when the step ended (the build cache on the VM's disk, whose image lives on
# the host's SSD): a lower bound, since dirty pages written back after the
# step are not counted, and logical, since the host's own writes are not
# visible here. Writes to the /tmp tmpfs are not among them. tmp_left is what
# /tmp still holds.
readonly INNER='
limit=$1; shift
start=$(date +%s)
status=0
timeout --kill-after=5 "$limit" "$@" || status=$?
oom=$(awk "\$1 == \"oom_kill\" { print \$2 }" /sys/fs/cgroup/memory.events)
peak=$(( $(cat /sys/fs/cgroup/memory.peak) / 1048576 ))
wrote=$(awk "{ for (i = 2; i <= NF; i++) if (\$i ~ /^wbytes=/) { sub(/wbytes=/, \"\", \$i); n += \$i } } END { printf \"%d\", n / 1048576 }" /sys/fs/cgroup/io.stat 2>/dev/null || echo "?")
tmp=$(df -Pm /tmp 2>/dev/null | awk "NR == 2 { print \$3 }")
[ -n "$tmp" ] || tmp="?"
echo "[$STEP] exit=$status peak=${peak}MiB oom_kills=$oom wall=$(( $(date +%s) - start ))s disk_written=${wrote}MiB tmp_left=${tmp}MiB"
exit $status
'

# Usage: bounded LABEL SECONDS COMMAND...
bounded() {
  local label=$1 seconds=$2
  shift 2
  # Keeps the volume if it exists; `run` alone would create it without a label.
  "${docker[@]}" volume create --label "tessera.source=$source_path" "$cache" >/dev/null
  "${docker[@]}" run --rm --init --pull never --network "$network" \
    --label "$run_label" \
    --memory "$memory" --memory-swap "$memory" --cpus "$cpus" --pids-limit "$pids" \
    --ulimit core=0 --cap-drop ALL --security-opt no-new-privileges \
    --tmpfs "/tmp:rw,exec,size=$tmpfs_size,mode=1777" \
    --volume "$source_dir:/work:ro" --volume "$cache:/cache" --volume "$crates_mount" \
    ${extra_mounts[@]+"${extra_mounts[@]}"} --workdir /work \
    --env STEP="$label" --env CARGO_HOME=/crates --env CARGO_TARGET_DIR=/cache/target \
    --env CARGO_BUILD_JOBS=2 --env RUST_TEST_THREADS=2 --env CARGO_NET_OFFLINE="$offline" \
    --env TESSERA_TEST_SEED \
    "$image" sh -c "$INNER" sh "$seconds" "$@"
}

# /tmp is a 512 MiB tmpfs, charged to the container's memory, so checkpoint
# tests write only to bounded scratch space that disappears with the
# container. fsync is free there; durability is not what those tests check.
# It must allow exec: rustdoc runs merged doctest binaries from /tmp.

# The one writable path in the repository is Cargo.lock, mounted over the
# read-only source. `cargo fetch` honours existing pins and never compiles.
fetch_crates() {
  network=bridge
  offline=false
  crates_mount=tessera-crates:/crates
  extra_mounts=(--volume "$repo/Cargo.lock:/work/Cargo.lock")
  bounded deps 300 cargo fetch
}

# One justfile recipe per step, so each keeps its own bound. `build-tests`
# compiles the test binaries first, so `test`'s bound covers running them. The
# steps share a cache that starts empty, so the verdict never rests on older
# artifacts and a kept cache cannot grow for ever. Fails if the cache is in use.
check() {
  "${docker[@]}" volume rm --force "$cache" >/dev/null
  bounded fmt 60 just fmt
  bounded clippy 300 just clippy
  bounded build-tests 300 cargo test --locked --no-run
  bounded test 300 just test
  bounded test-waves 300 env TESSERA_KEYS_FIRST=1 just test
  bounded doc 120 just doc
  bounded examples 300 just examples
  bounded examples-waves 300 env TESSERA_KEYS_FIRST=1 just examples
  bounded long 300 just long
  bounded long-waves 300 env TESSERA_KEYS_FIRST=1 just long
  bounded package 300 just package
  bounded scripts-test 60 just scripts-test
  bounded release 300 just build
}

# The minimum Rust version is a compile contract: every target type-checks and
# passes Clippy on it with the locked crates. Its artifacts live apart from
# the main toolchain's, and `check` writes metadata only, not binaries.
msrv_check() {
  image="$msrv_image"
  require_image
  bounded msrv 600 env CARGO_TARGET_DIR=/cache/msrv just msrv
}

# The default tests, built with `-C instrument-coverage` in their own target
# directory. Profiles stay on the /tmp tmpfs; only the summary leaves the
# container, through the one writable mount.
coverage() {
  local out="${1:-$source_dir/target/coverage}"
  mkdir -p "$out"
  extra_mounts=(--volume "$(cd "$out" && pwd):/out")
  bounded coverage 1500 python3 scripts/coverage.py /out
}

limits() {
  bounded limits 180 cargo test --locked --lib limits_tests -- --ignored --test-threads=1
}

# Write budgets: tests and fixtures stay on the 512 MiB /tmp tmpfs (charged
# to the container's 3 GiB), a few MiB per database and never more than a
# few hundred MiB at once; each test removes its directory. Builds write the
# cache volume (tens of MiB for an incremental test build, a few hundred MiB
# when every test binary relinks or the cache is empty). `check` starts from an
# empty cache, so prefer focused runs, then one final `full`.
# Each probe is bounded on its own, so a failed limit cannot run away.
verify() {
  local failures=0 status output

  output="$(bounded limits-visible 10 sh -c 'echo "memory.max=$(cat /sys/fs/cgroup/memory.max) swap.max=$(cat /sys/fs/cgroup/memory.swap.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max) pids.max=$(cat /sys/fs/cgroup/pids.max) nproc=$(nproc) timeout=$(command -v timeout)"')"
  echo "$output"
  case "$output" in
    *"memory.max=3221225472 swap.max=0 cpu.max=200000 100000 pids.max=$pids"*) ;;
    *) echo "FAIL: reported limits are wrong"; failures=$((failures + 1)) ;;
  esac

  # Touches at most 4 GiB, which exceeds the cgroup limit.
  status=0
  output="$(bounded memory-probe 60 perl -e 'my @b; for (1 .. 4096) { push @b, "x" x (1 << 20) } print "allocated all\n"' 2>&1)" || status=$?
  echo "$output"
  case "$output" in
    *"allocated all"*) echo "FAIL: memory limit did not stop the probe"; failures=$((failures + 1)) ;;
    *"oom_kills=0"*) echo "FAIL: no out-of-memory kill was recorded"; failures=$((failures + 1)) ;;
    *) echo "PASS: memory limit killed the probe (exit $status)" ;;
  esac

  status=0
  output="$(bounded pid-probe 10 perl -e 'my $n = 0; while ($n < 400) { my $p = fork(); last unless defined $p; if (!$p) { sleep 5; exit } $n++ } print "forked $n\n"' 2>&1)" || status=$?
  echo "$output"
  case "$output" in
    *"forked 400"*) echo "FAIL: pid limit did not stop the probe"; failures=$((failures + 1)) ;;
    *forked*) echo "PASS: pid limit stopped forking" ;;
    *) echo "FAIL: pid probe gave no result"; failures=$((failures + 1)) ;;
  esac

  status=0
  bounded timeout-probe 2 sleep 30 || status=$?
  if [ "$status" -eq 124 ]; then
    echo "PASS: timeout stopped the command"
  else
    echo "FAIL: timeout probe exited $status"
    failures=$((failures + 1))
  fi

  [ "$failures" -eq 0 ]
}

preflight
command="${1:-check}"
[ $# -eq 0 ] || shift
case "$command" in image | msrv-image | msrv) ;; *) require_image ;; esac
prune_caches
case "$command" in
  image) build_image ;;
  msrv-image)
    require_image
    "${docker[@]}" build --pull=false --tag "$msrv_image" \
      --build-arg BASE="$image" --build-arg TOOLCHAIN="$msrv" - < "$repo/scripts/msrv.Dockerfile"
    ;;
  msrv) msrv_check ;;
  deps) fetch_crates ;;
  check) check ;;
  repeat)
    count="${1:-}"
    [[ "$count" =~ ^[1-9][0-9]{0,5}$ ]] || { echo "repeat needs N in 1..999999" >&2; exit 2; }
    bounded repeat "$((300 + count * 30))" just repeat "$@"
    ;;
  limits) limits ;;
  coverage) coverage "$@" ;;
  full) check; limits ;;
  verify) verify ;;
  exec) seconds="$1"; shift; bounded exec "$seconds" "$@" ;;
  *) sed -n '2,17p' "$0"; exit 2 ;;
esac
