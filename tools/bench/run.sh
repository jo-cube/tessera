#!/usr/bin/env bash
# Runs the full Tessera vs RocksDB comparison on a 4 GiB APFS RAM disk.
# Results go to target/bench/<date>-<sha>/, which git ignores, or to
# TESSERA_BENCH_OUT. See README.md.
set -euo pipefail
if [[ "${1:-}" == --help ]]; then
  echo 'usage: run.sh [--dataset A,B,C] [--engine tessera,r-small,r-large] [--case CASE,...]'
  echo 'replay: run.sh --case replay --oplog PATH [--oracle] [--threads 1,4] [--reps 3]'
  exit 0
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
# The portable replay runner needs neither RocksDB nor a RAM disk.
replay_case=0
replay_rocks=0
previous=
for arg in "$@"; do
  if [[ "$previous" == --case && "$arg" == replay ]]; then replay_case=1; fi
  if [[ "$previous" == --engine && ",$arg," == *,rocksdb,* ]]; then replay_rocks=1; fi
  previous=$arg
done
# A RocksDB replay, or any replay given TESSERA_BENCH_DISK_GIB, stages the
# decompressed oplog on a RAM disk.
[ -z "${TESSERA_BENCH_DISK_GIB:-}" ] || replay_rocks=1
if [[ "$replay_case" == 1 && "$replay_rocks" == 0 ]]; then
  export CARGO_TARGET_DIR=$root/target
  cargo build --release --locked --quiet --manifest-path "$root/tools/bench/replay/Cargo.toml"
  exec python3 "$root/tools/bench/replay.py" "$@"
fi
rocks=$HOME/.cache/tessera-bench/rocksdb-11.13.2
[ -f "$rocks/librocksdb.a" ] || { echo "missing $rocks/librocksdb.a; see tools/bench/README.md" >&2; exit 1; }
export ROCKSDB_DIR=$rocks CARGO_TARGET_DIR=$root/target
export MACOSX_DEPLOYMENT_TARGET=$(sw_vers -productVersion | cut -d. -f1).0
cargo build --release --locked --quiet --manifest-path "$root/tools/bench/Cargo.toml"
# A RocksDB replay keeps its SST files on the RAM disk, like the regular suite.
if [[ "$replay_case" == 1 ]]; then
  cargo build --release --locked --quiet --manifest-path "$root/tools/bench/replay/Cargo.toml"
  [ ! -e /Volumes/tessbench ] || { echo "/Volumes/tessbench already exists" >&2; exit 1; }
  disk_gib=${TESSERA_BENCH_DISK_GIB:-4}
  [[ "$disk_gib" =~ ^[1-9][0-9]*$ ]] || { echo "invalid RAM-disk GiB: $disk_gib" >&2; exit 1; }
  dev=$(hdiutil attach -nomount ram://$((disk_gib * 2097152)) | awk '{print $1}')
  trap 'hdiutil detach "$dev" >/dev/null || hdiutil detach -force "$dev" >/dev/null' EXIT
  diskutil erasevolume APFS tessbench "$dev" >/dev/null
  TESSERA_BENCH_STAGE=/Volumes/tessbench python3 "$root/tools/bench/replay.py" "$@"
  exit
fi

sha=$(git -C "$root" rev-parse --short HEAD)
out=$root/target/bench/$(date +%Y-%m-%d)-$sha${TESSERA_BENCH_SCALE:+-scale$TESSERA_BENCH_SCALE}${1:+-$(date +%H%M%S)}
# TESSERA_BENCH_OUT names a fresh output directory instead.
out=${TESSERA_BENCH_OUT:-$out}
[ -z "${TESSERA_BENCH_OUT:-}" ] || [ ! -e "$out" ] || { echo "$out already exists" >&2; exit 1; }
mkdir -p "$out"
# A Tessera-only selection needs no RAM disk or privileged volume setup,
# except stream_state and view, whose engines checkpoint into the RAM disk.
engine_filter=
case_filter=
previous=
for arg in "$@"; do
  if [[ "$previous" == --engine ]]; then engine_filter=$arg; fi
  if [[ "$previous" == --case ]]; then case_filter=$arg; fi
  previous=$arg
done
disk_gib=0
if [[ "$engine_filter" == tessera && ",$case_filter," != *,stream_state,* && ",$case_filter," != *,view,* ]]; then
  export TESSERA_BENCH_NO_DISK=1
else
  unset TESSERA_BENCH_NO_DISK
  [ ! -e /Volumes/tessbench ] || { echo "/Volumes/tessbench already exists" >&2; exit 1; }
  disk_gib=4
  disk_gib=${TESSERA_BENCH_DISK_GIB:-$disk_gib}
  [[ "$disk_gib" =~ ^[1-9][0-9]*$ ]] || { echo "invalid RAM-disk GiB: $disk_gib" >&2; exit 1; }
  sectors=$((disk_gib * 2097152))
  dev=$(hdiutil attach -nomount ram://$sectors | awk '{print $1}')
  trap 'hdiutil detach "$dev" >/dev/null || hdiutil detach -force "$dev" >/dev/null' EXIT
  diskutil erasevolume APFS tessbench "$dev" >/dev/null
fi

{
  echo "RAM disk: $disk_gib GiB (0 means none)"
  echo "Tessera level ratio: ${TESSERA_BENCH_LEVEL_RATIO:-default}"
  echo "Tessera compression: ${TESSERA_BENCH_COMPRESSION:-zstd}"
  echo "Tessera record cache MiB: ${TESSERA_BENCH_RECORD_CACHE_MIB:-0}"
  echo "date: $(date '+%Y-%m-%d %H:%M:%S %z')"
  echo "sha: $(git -C "$root" rev-parse HEAD) (branch $(git -C "$root" branch --show-current), $(git -C "$root" status --porcelain | wc -l | tr -d ' ') uncommitted paths)"
  echo "machine: $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.physicalcpu) cores ($(sysctl -n hw.perflevel0.physicalcpu)P+$(sysctl -n hw.perflevel1.physicalcpu)E), $(( $(sysctl -n hw.memsize) >> 30 )) GiB"
  echo "macOS: $(sw_vers -productVersion); $(rustc --version)"
  echo "power: $(pmset -g batt | head -1)"
  echo "rocksdb: $rocks (librocksdb.a sha256 $(shasum -a 256 "$rocks/librocksdb.a" | cut -c1-16))"
} > "$out/environment.txt"
"$CARGO_TARGET_DIR/release/tessera-bench" all "$out" "$@"
