#!/usr/bin/env python3
"""Portable process-isolated replay matrix."""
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
from contextlib import contextmanager
import time


SCAN_SPECS = {
    "cc-cdx": "0:until:41",
    "ghcn-windows": "1:prefix:11",
    "openalex-index": "0:until:0",
    "openfda-faers": "0:until:0",
    "wm-history-stream": "3:until:0",
}


@contextmanager
def decompress(path):
    with subprocess.Popen(["zstd", "-dc", "--long=27", "--", str(path)],
                          stdout=subprocess.PIPE) as source, source.stdout as stream:
        yield stream
    if source.returncode:
        raise ValueError(f"cannot decompress {path}")


def identify(path):
    digest = hashlib.sha256()
    with decompress(path) as stream:
        prefix = stream.read(12)
        if len(prefix) != 12 or prefix[:8] != b"TSOPLOG1":
            raise ValueError("bad oplog magic")
        size, = struct.unpack("<I", prefix[8:])
        if size > 1 << 20:
            raise ValueError("oplog header too large")
        encoded = stream.read(size)
        header = json.loads(encoded)
        names = header["keyspaces"]
        if (header["format"] != "tessera-oplog" or header["version"] != 1
                or not 0 < len(names) <= 256 or len(set(names)) != len(names)):
            raise ValueError("unsupported oplog header")
        digest.update(prefix + encoded)
        raw_bytes = 12 + size
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
            raw_bytes += len(block)
    return dict(file=path.name, sha256=digest.hexdigest(), raw_bytes=raw_bytes, header=header)


def run(binary, path, identity, out, label, threads, limit, scale, rule, oracle, timeout, engine="tessera"):
    header = identity["header"]
    command = [str(binary), str(identity["raw_bytes"]), str(threads), str(limit), str(scale), str(int(oracle)), rule,
               *header["keyspaces"]]
    env = dict(os.environ)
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
            with decompress(path) as stream:
                child = subprocess.run(command, stdin=stream, stdout=log, stderr=subprocess.PIPE,
                                       timeout=timeout, env=env)
            if child.returncode:
                status = f"exit:{child.returncode}"
            (out / f"{label}.stderr").write_bytes(child.stderr)
        except ValueError as error:
            status = str(error)
        except subprocess.TimeoutExpired as error:
            status = "timeout"
            (out / f"{label}.stderr").write_bytes(error.stderr or b"")
    if engine == "rocksdb" and db.exists():
        shutil.rmtree(db)
    metrics = {}
    for line in (out / f"{label}.csv").read_text().splitlines():
        if line.startswith("metric,"):
            _, name, value = line.split(",")
            metrics[name] = int(value) if value.isdecimal() else float(value)
    if status == "ok" and not metrics.get("ops"):
        status = "empty"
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
    parser.add_argument("--threads", default="1")
    parser.add_argument("--memory", default="off")
    parser.add_argument("--partition", default="plain")
    parser.add_argument("--reps", type=int, default=1)
    parser.add_argument("--rules", type=Path, help="JSON: workload -> whole/prefix:N/until:BYTE")
    parser.add_argument("--oracle", action="store_true")
    parser.add_argument("--timeout", type=float, default=1800)
    # Accept the regular harness selection flags only when selecting this case.
    parser.add_argument("--case", choices=["replay"], default="replay")
    parser.add_argument("--engine", default="tessera", help="tessera,rocksdb")
    args = parser.parse_args()
    engines = args.engine.split(",")
    if set(engines) - {"tessera", "rocksdb"}:
        parser.error("engine is tessera,rocksdb")
    if not args.oplog and os.environ.get("TESSERA_BENCH_OPLOG"):
        args.oplog = [Path(os.environ["TESSERA_BENCH_OPLOG"])]
    if not args.oplog:
        parser.error("set TESSERA_BENCH_OPLOG or pass --oplog (repeatable)")
    threads = [int(t) for t in args.threads.split(",")]
    memories = args.memory.split(",")
    partitions = args.partition.split(",")
    for values in (threads, memories, partitions, engines):
        if len(values) != len(set(values)):
            parser.error("duplicate cell parameter")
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
        toolchain=subprocess.check_output(["rustc", "--version"], text=True).strip(),
        heap="requested Rust allocations; excludes native Zstd and allocator metadata",
        latency="all write operations including RMW get; stall and write_wall exclude get",
        series="one-second snapshots; phase 0 replay, phase 1 drain; progress published per 1024 ops",
        options="Options::default except memory_limit; actual options in child CSV",
        instrument_sha256={str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in [Path(__file__).resolve(), root / "tools/bench/replay/replay.rs",
                                     root / "tools/bench/replay/main.rs", root / "tools/bench/Cargo.lock",
                                     root / "tools/bench/src/replay.rs", root / "tools/bench/native.cc"]},
    ), indent=2) + "\n")
    failures = 0
    for index, path in enumerate(args.oplog):
        target = out / f"workload-{index}"
        target.mkdir()
        identity = identify(path)
        header = identity["header"]
        (target / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
        limits = {}
        cells = []
        if "tessera" in engines:
            if "tight" in memories:
                for partition in partitions:
                    limit = os.environ.get("TESSERA_BENCH_REPLAY_LIMIT")
                    if limit is None:
                        rule = rule_map.get(header["workload"], "whole") if partition == "partitioned" else "prefix:0"
                        calibration = run(binary, path, identity, target, f"calibrate-{partition}",
                                          1, 0, scale, rule, args.oracle, args.timeout)
                        if calibration["status"] != "ok":
                            raise RuntimeError("unlimited calibration failed")
                        stored = calibration["metrics"]["drained_stored"]
                        limit = max(2 << 20, (3 * stored + 1) // 2)
                    if int(limit) < 2 << 20:
                        raise ValueError("replay limit must be at least 2 MiB")
                    limits[partition] = int(limit)
            cells.extend(itertools.product(["tessera"], partitions, threads, memories))
        (target / "limits.json").write_text(json.dumps(limits, indent=2) + "\n")
        if "rocksdb" in engines:
            cells.append(("rocksdb", "plain", 1, "off"))
        for rep in range(args.reps):
            for engine, partition, thread, memory in (cells if rep % 2 == 0 else reversed(cells)):
                rocks = engine == "rocksdb"
                rule = rule_map.get(header["workload"], "whole") if partition == "partitioned" else "prefix:0"
                name = "rocksdb" if rocks else f"{partition}-t{thread}-{memory}"
                result = run(rocks_binary if rocks else binary, path, identity, target,
                             f"r{rep + 1}-{name}", thread, limits.get(partition, 0) if memory == "tight" else 0,
                             scale, rule, args.oracle and not rocks, args.timeout, engine)
                failures += result["status"] != "ok"
                with (out / "results.csv").open("a", newline="") as f:
                    writer = csv.writer(f)
                    if not f.tell():
                        writer.writerow(["dataset", "engine", "case", "metric", "value"])
                    rename = dict(stored="stored_bytes", rust_heap="heap_bytes", sampled_peak_rust_heap="peak_heap_bytes")
                    for metric, value in result["metrics"].items():
                        writer.writerow([f"{header['workload']}.{header['variant']}.{identity['sha256'][:16]}",
                                         engine, f"replay_{partition}_t{thread}_{memory}",
                                         rename.get(metric, metric), value])
    print(f"Results: {out}; {failures} incomplete cells", flush=True)
    return bool(failures)


if __name__ == "__main__":
    raise SystemExit(main())
