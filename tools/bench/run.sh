#!/usr/bin/env bash
# Build only the requested drivers. RocksDB stores live on a RAM disk.
# Results go to target/bench/<date>-<sha>/, which git ignores, or to
# TESSERA_BENCH_OUT. See README.md.
set -euo pipefail
if [[ "${1:-}" == --help ]]; then
  echo 'usage: run.sh [--dataset A,B,C] [--engine tessera,r-small,r-large] [--case CASE,...]'
  echo 'replay: run.sh --case replay --oplog PATH [--oracle] [--threads 1,4] [--reps 3]'
  exit 0
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
export CARGO_TARGET_DIR=$root/target
unset ROCKSDB_DIR
replay=0
engines=tessera
previous=
for arg in "$@"; do
  if [[ "$previous" == --case && "$arg" == replay ]]; then replay=1; fi
  if [[ "$previous" == --engine ]]; then engines=$arg; fi
  previous=$arg
done
bins=()
if [[ "$replay" == 1 ]]; then bins+=(--bin tessera-replay); fi
if [[ "$replay" == 0 || "$engines" != tessera ]]; then
  bins+=(--bin tessera-bench)
  export MACOSX_DEPLOYMENT_TARGET=$(sw_vers -productVersion | cut -d. -f1).0
fi
disk_gib=0
if [[ "$engines" != tessera ]]; then
  export ROCKSDB_DIR=$HOME/.cache/tessera-bench/rocksdb-11.13.2
  [ -f "$ROCKSDB_DIR/librocksdb.a" ] || { echo "missing RocksDB; see tools/bench/README.md" >&2; exit 1; }
fi
cargo build --release --locked --quiet --manifest-path "$root/tools/bench/Cargo.toml" "${bins[@]}"
if [[ "$engines" != tessera ]]; then
  [ ! -e /Volumes/tessbench ] || { echo "/Volumes/tessbench already exists" >&2; exit 1; }
  disk_gib=${TESSERA_BENCH_DISK_GIB:-4}
  [[ "$disk_gib" =~ ^[1-9][0-9]*$ ]] || { echo "invalid RAM-disk GiB: $disk_gib" >&2; exit 1; }
  dev=$(hdiutil attach -nomount ram://$((disk_gib * 2097152)) | awk '{print $1}')
  trap 'hdiutil detach "$dev" >/dev/null || hdiutil detach -force "$dev" >/dev/null' EXIT
  diskutil erasevolume APFS tessbench "$dev" >/dev/null
  export TESSERA_BENCH_STAGE=/Volumes/tessbench
fi
if [[ "$replay" == 1 ]]; then
  python3 "$root/tools/bench/replay.py" "$@"
  exit
fi

sha=$(git -C "$root" rev-parse --short HEAD)
out=${TESSERA_BENCH_OUT:-$root/target/bench/$(date +%Y-%m-%d-%H%M%S)-$sha-$$}
mkdir -p "$(dirname "$out")"
mkdir "$out"
{
  echo "RAM disk: $disk_gib GiB (0 means none)"
  echo "Tessera compression: ${TESSERA_BENCH_COMPRESSION:-zstd}"
  echo "Tessera record cache MiB: ${TESSERA_BENCH_RECORD_CACHE_MIB:-0}"
  echo "date: $(date '+%Y-%m-%d %H:%M:%S %z')"
  echo "sha: $(git -C "$root" rev-parse HEAD) (branch $(git -C "$root" branch --show-current), $(git -C "$root" status --porcelain | wc -l | tr -d ' ') uncommitted paths)"
  echo "machine: $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.physicalcpu) cores ($(sysctl -n hw.perflevel0.physicalcpu)P+$(sysctl -n hw.perflevel1.physicalcpu)E), $(( $(sysctl -n hw.memsize) >> 30 )) GiB"
  echo "macOS: $(sw_vers -productVersion); $(rustc --version)"
  echo "power: $(pmset -g batt | head -1)"
  if [[ "$disk_gib" != 0 ]]; then shasum -a 256 "$ROCKSDB_DIR/librocksdb.a"; fi
} > "$out/environment.txt"
"$CARGO_TARGET_DIR/release/tessera-bench" all "$out" "$@"
