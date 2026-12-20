#!/usr/bin/env python3
"""Portable oplog staging and interleaved, process-isolated replay matrix."""
import argparse
import csv
import hashlib
import itertools
import json
import os
import shutil
from pathlib import Path
import struct
import subprocess
import tempfile
import time


SCAN_SPECS = {
    "cc-cdx": "0:until:41",
    "ghcn-windows": "1:prefix:11",
    "openalex-index": "0:until:0",
    "openfda-faers": "0:until:0",
    "wm-history-stream": "3:until:0",
}


def run(binary, raw, header, out, label, threads, limit, scale, rule, oracle, timeout, engine="tessera", keys_first=None):
    command = [str(binary), str(raw), str(threads), str(limit), str(scale), str(int(oracle)), rule,
               *header["keyspaces"]]
    env = dict(os.environ)
    if keys_first is not None:
        env["TESSERA_KEYS_FIRST"] = keys_first
    if os.environ.get("TESSERA_BENCH_REPLAY_READS") and "TESSERA_BENCH_REPLAY_SCAN_SPEC" not in os.environ:
        spec = SCAN_SPECS.get(header["workload"])
        if spec:
            env["TESSERA_BENCH_REPLAY_SCAN_SPEC"] = spec
    if engine == "rocksdb":
        command[1:1] = ["replay"]
        db = Path("/Volumes/tessbench") / f"{out.name}-{label}"
        env["TESSERA_BENCH_REPLAY_DB"] = str(db)
    began = time.time()
    status = "ok"
    with (out / f"{label}.csv").open("w") as log:
        try:
            child = subprocess.run(command, stdout=log, stderr=subprocess.PIPE, timeout=timeout, env=env)
            if child.returncode:
                status = f"exit:{child.returncode}"
            (out / f"{label}.stderr").write_bytes(child.stderr)
        except subprocess.TimeoutExpired as error:
            status = "timeout"
            (out / f"{label}.stderr").write_bytes(error.stderr or b"")
    if engine == "rocksdb" and db.exists():
        shutil.rmtree(db)
    metrics = {}
    for line in (out / f"{label}.csv").read_text().splitlines():
        if line.startswith("metric,"):
            _, name, value = line.split(",")
            metrics[name] = float(value)
    if metrics.get("errors", 0):
        status = "refused"
    if oracle and engine == "tessera" and status == "ok" and metrics.get("oracle_pass") != 1:
        status = "oracle_missing"
    result = dict(label=label, threads=threads, memory_limit=limit, rule=rule,
                  scale=scale, oracle=oracle, start=began, end=time.time(),
                  status=status, metrics=metrics)
    (out / f"{label}.json").write_text(json.dumps(result, indent=2) + "\n")
    print(f"{header['workload']} {label}: {status}, {metrics.get('ops_s', 0):.0f} ops/s", flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oplog", action="append", type=Path, default=[])
    parser.add_argument("--threads", default="1,4")
    parser.add_argument("--memory", default="off,tight")
    parser.add_argument("--partition", default="plain,partitioned")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--rules", type=Path, help="JSON: workload -> whole/prefix:N/until:BYTE")
    parser.add_argument("--oracle", action="store_true")
    parser.add_argument("--keys-first", choices=["0", "1", "both"],
                        help="compare the two Tessera write paths in alternating order")
    parser.add_argument("--reference-binary", type=Path,
                        help="also replay with an earlier Tessera binary and keys-first enabled")
    parser.add_argument("--timeout", type=float, default=1800)
    parser.add_argument("--delete-probe", action="store_true")
    # Accept the regular harness selection flags only when selecting this case.
    parser.add_argument("--case", choices=["replay"], default="replay")
    parser.add_argument("--engine", default="tessera", help="tessera,rocksdb")
    args = parser.parse_args()
    paths = ["0", "1"] if args.keys_first == "both" else [args.keys_first]
    if args.keys_first == "both" and args.memory != "off":
        parser.error("select --memory off for a write-path comparison")
    if args.reference_binary and args.keys_first != "both":
        parser.error("--reference-binary requires --keys-first both")
    if args.reference_binary:
        args.reference_binary = args.reference_binary.resolve(strict=True)
    engines = args.engine.split(",")
    if set(engines) - {"tessera", "rocksdb"}:
        parser.error("engine is tessera,rocksdb")
    if not args.oplog and os.environ.get("TESSERA_BENCH_OPLOG"):
        args.oplog = [Path(os.environ["TESSERA_BENCH_OPLOG"])]
    if not args.oplog and not args.delete_probe:
        parser.error("set TESSERA_BENCH_OPLOG or pass --oplog (repeatable)")
    threads = [int(t) for t in args.threads.split(",")]
    memories = args.memory.split(",")
    partitions = args.partition.split(",")
    scale = int(os.environ.get("TESSERA_BENCH_SCALE", "1"))
    cycles = int(os.environ.get("TESSERA_BENCH_REPLAY_CYCLES", "1"))
    if min(threads) < 1 or min(scale, cycles) < 1 or args.reps < 1 or args.timeout <= 0:
        parser.error("threads, scale, reps and timeout must be positive")
    if set(memories) - {"off", "tight"} or set(partitions) - {"plain", "partitioned"}:
        parser.error("memory is off,tight; partition is plain,partitioned")
    root = Path(__file__).resolve().parents[2]
    sha = subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    out = Path(os.environ.get("TESSERA_BENCH_OUT", root / "target" / "bench" / f"replay-{time.time_ns()}"))
    out.mkdir(parents=True, exist_ok=False)
    binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release" / "tessera-replay"
    rocks_binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release" / "tessera-bench"
    rule_map = json.loads(args.rules.read_text()) if args.rules else {}
    (out / "environment.json").write_text(json.dumps(dict(
        commit=sha, dirty=bool(subprocess.check_output(["git", "-C", str(root), "status", "--porcelain"])),
        cores=os.cpu_count(), threads=threads, scale=scale, cycles=cycles, reps=args.reps,
        keys_first=args.keys_first,
        reference_sha256=(hashlib.sha256(args.reference_binary.read_bytes()).hexdigest()
                          if args.reference_binary else None),
        toolchain=subprocess.check_output(["rustc", "--version"], text=True).strip(),
        heap="requested Rust allocations; excludes native Zstd and allocator metadata",
        latency="all write operations including RMW get; stall and write_wall exclude get",
        series="one-second snapshots; phase 0 replay, phase 1 drain; progress published per 1024 ops",
        options="Options::default except memory_limit; actual options in child CSV",
        instrument_sha256={str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in [Path(__file__).resolve(), root / "tools/bench/replay/replay.rs",
                                     root / "tools/bench/replay/main.rs", root / "tools/bench/replay/Cargo.lock",
                                     root / "tools/bench/src/replay.rs", root / "tools/bench/native.cc"]},
    ), indent=2) + "\n")
    failures = 0
    for index, path in enumerate(args.oplog):
        target = out / f"workload-{index}"
        target.mkdir()
        with tempfile.TemporaryDirectory(prefix="stage-", dir=os.environ.get("TESSERA_BENCH_STAGE", out)) as tmp:
            raw = Path(tmp) / "oplog"
            with raw.open("wb") as f:
                subprocess.run(["zstd", "-dc", "--long=27", "--", str(path)], stdout=f, check=True)
            digest = hashlib.sha256()
            with raw.open("rb") as f:
                assert f.read(8) == b"TSOPLOG1", "bad magic"
                size, = struct.unpack("<I", f.read(4))
                assert size <= 1 << 20, "header too large"
                header = json.loads(f.read(size))
                assert header["format"] == "tessera-oplog" and header["version"] == 1
                assert 0 < len(header["keyspaces"]) <= 256
                assert len(set(header["keyspaces"])) == len(header["keyspaces"])
                f.seek(0)
                for block in iter(lambda: f.read(1 << 20), b""):
                    digest.update(block)
            identity = dict(file=path.name, sha256=digest.hexdigest(), raw_bytes=raw.stat().st_size, header=header)
            (target / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
            limits = {}
            for partition in partitions:
                rule = "prefix:0" if partition == "plain" else rule_map.get(header["workload"], "whole")
                if "tight" in memories:
                    calibration = run(binary, raw, header, target, f"calibrate-{partition}",
                                      1, 0, scale, rule, args.oracle, args.timeout, keys_first=paths[0])
                    if calibration["status"] != "ok":
                        raise RuntimeError("unlimited calibration failed")
                    stored = int(calibration["metrics"]["drained_stored"])
                    limits[partition] = int(os.environ.get("TESSERA_BENCH_REPLAY_LIMIT", max(2 << 20, (3 * stored + 1) // 2)))
                    if limits[partition] < 2 << 20: raise ValueError("replay limit must be at least 2 MiB")
            (target / "limits.json").write_text(json.dumps(limits, indent=2) + "\n")
            cells = []
            if "tessera" in engines:
                for partition, thread, memory in itertools.product(partitions, threads, memories):
                    for keys_first in paths:
                        if keys_first == "1" and args.reference_binary:
                            cells.append(("tessera-reference", partition, thread, memory, keys_first))
                        cells.append(("tessera", partition, thread, memory, keys_first))
            # RocksDB: one writer, no limit, one column family per keyspace.
            if "rocksdb" in engines:
                cells.append(("rocksdb", "plain", 1, "off", None))
            for rep in range(args.reps):
                order = cells if rep % 2 == 0 else list(reversed(cells))
                for engine, partition, thread, memory, keys_first in order:
                    rule = "prefix:0" if partition == "plain" else rule_map.get(header["workload"], "whole")
                    label = f"r{rep + 1}-{partition}-t{thread}-{memory}"
                    if keys_first is not None:
                        label += f"-keys{keys_first}"
                    if engine == "rocksdb":
                        label = f"r{rep + 1}-rocksdb"
                    executable = binary
                    child_engine = engine
                    if engine == "rocksdb":
                        executable = rocks_binary
                    elif engine == "tessera-reference":
                        label += "-reference"
                        executable = args.reference_binary
                        child_engine = "tessera"
                    result = run(executable, raw, header, target,
                                 label, thread, 0 if memory == "off" else limits[partition], scale,
                                 rule, args.oracle, args.timeout, child_engine, keys_first)
                    failures += result["status"] != "ok"
                    with (out / "results.csv").open("a", newline="") as f:
                        writer = csv.writer(f)
                        if not f.tell():
                            writer.writerow(["dataset", "engine", "case", "metric", "value"])
                        rename = dict(stored="stored_bytes", rust_heap="heap_bytes", sampled_peak_rust_heap="peak_heap_bytes")
                        for metric, value in result["metrics"].items():
                            writer.writerow([f"{header['workload']}.{header['variant']}.{digest.hexdigest()[:16]}",
                                             engine, f"replay_{partition}_t{thread}_{memory}" +
                                             (f"_keys{keys_first}" if keys_first is not None else ""),
                                             rename.get(metric, metric), value])
    if args.delete_probe:
        with (out / "delete-probe.csv").open("w") as f:
            subprocess.run([str(binary), "delete-probe"], stdout=f, check=True, timeout=args.timeout)
    print(f"Results: {out}; {failures} incomplete cells", flush=True)
    return bool(failures)


if __name__ == "__main__":
    raise SystemExit(main())
