#!/usr/bin/env python3
"""Run the default tests with coverage and write a per-file line summary.

Beside the summary, `uncovered.txt` lists each library line no test reached,
as `path:line`, so two runs can be compared line by line.

Test code is left out of the counts: files of `#[cfg(test)]` modules, inline
`#[cfg(test)] mod` blocks and `tests/`. What remains is the library as it
ships, so removing a test changes a number only if the library loses lines.
Doctests are not instrumented.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

# The test commands of `just test`, without doctests.
RUNS = [
    ["--tests"],
    ["--features", "diagnostics", "--lib", "diagnostics"],
    ["--features", "diagnostics", "--test", "lookup_allocations", "--test", "retention",
     "--test", "ledger", "--test", "workspace"],
]
CFG_TEST = re.compile(r"^\s*#\[cfg\((all\()?test\b")
PATH = re.compile(r'^\s*#\[path = "([^"]+)"\]')
MOD = re.compile(r"^(\s*)(pub(\([a-z]+\))? )?mod ([a-z0-9_]+)\s*([;{])")


def test_lines(root):
    """Map each library file to the set of its lines that are test code."""
    excluded = {}
    test_dirs = []
    for path in sorted(path.resolve() for path in (root / "src").rglob("*.rs")):
        lines = path.read_text().splitlines()
        index = 0
        while index < len(lines):
            if not CFG_TEST.match(lines[index]):
                index += 1
                continue
            start = index
            index += 1
            explicit = None
            while index < len(lines) and lines[index].lstrip().startswith(("#[", "//")):
                if found := PATH.match(lines[index]):
                    explicit = path.parent / found.group(1)
                index += 1
            found = MOD.match(lines[index]) if index < len(lines) else None
            if not found:
                continue
            indent, name, form = found.group(1), found.group(4), found.group(5)
            if form == "{":
                end = index + 1
                while end < len(lines) and lines[end] != indent + "}":
                    end += 1
                excluded.setdefault(path, set()).update(range(start + 1, end + 2))
                index = end + 1
                continue
            parent = path.parent if path.name in ("lib.rs", "mod.rs") else path.with_suffix("")
            candidates = [explicit] if explicit else [parent / f"{name}.rs", parent / name / "mod.rs"]
            for candidate in candidates:
                if candidate.exists():
                    candidate = candidate.resolve()
                    excluded[candidate] = None
                    test_dirs.append(candidate.with_suffix("") if candidate.name != "mod.rs"
                                     else candidate.parent)
            index += 1
    for directory in test_dirs:
        for path in directory.rglob("*.rs"):
            excluded[path.resolve()] = None
    return excluded


def binaries(cargo, run, env):
    """Build one test command's binaries and return their paths."""
    out = subprocess.run(cargo + run + ["--no-run", "--message-format=json"], env=env,
                         stdout=subprocess.PIPE, text=True, check=True).stdout
    return [item["executable"] for line in out.splitlines()
            if (item := json.loads(line)).get("reason") == "compiler-artifact"
            and item.get("executable") and item["profile"]["test"]]


def tool(name):
    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    found = sorted(Path(sysroot).glob(f"lib/rustlib/*/bin/{name}"))
    if not found:
        sys.exit(f"{name} is missing: add the llvm-tools component")
    return str(found[0])


def summarise(lcov, root, excluded):
    """Per-file (covered, total) line counts from lcov, test lines removed,
    and the library lines no test reached."""
    files = {}
    missed = []
    path = None
    for line in lcov.splitlines():
        if line.startswith("SF:"):
            path = Path(line[3:]).resolve()
        elif line.startswith("DA:") and path is not None:
            number, count = (int(value) for value in line[3:].split(",")[:2])
            try:
                relative = path.relative_to(root)
            except ValueError:
                continue
            if relative.parts[0] != "src":
                continue
            skip = excluded.get(path, set())
            if skip is None or number in skip:
                continue
            covered, total = files.get(relative.as_posix(), (0, 0))
            files[relative.as_posix()] = (covered + (count > 0), total + 1)
            if count == 0:
                missed.append((relative.as_posix(), number))
    return files, missed


def report(files):
    groups = {}
    for name, (covered, total) in files.items():
        parts = name.split("/")
        for depth in range(1, len(parts)):
            key = "/".join(parts[:depth]) + "/"
            previous = groups.get(key, (0, 0))
            groups[key] = (previous[0] + covered, previous[1] + total)
    rows = ["lines covered  lines  percent  path"]
    for name, (covered, total) in sorted(groups.items()) + [("", (0, 0))] + sorted(files.items()):
        if name:
            rows.append(f"{covered:13}  {total:5}  {100 * covered / max(total, 1):6.2f}%  {name}")
        else:
            rows.append("")
    return "\n".join(rows) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="directory for coverage.txt")
    args = parser.parse_args()
    root = Path.cwd().resolve()
    profiles = Path(os.environ.get("TMPDIR", "/tmp")) / "tessera-coverage"
    shutil.rmtree(profiles, ignore_errors=True)
    profiles.mkdir(parents=True)
    env = dict(os.environ)
    env["RUSTFLAGS"] = (env.get("RUSTFLAGS", "") + " -C instrument-coverage").strip()
    env["LLVM_PROFILE_FILE"] = str(profiles / "tessera-%4m.profraw")
    target = Path(env.get("CARGO_TARGET_DIR", "target")) / "coverage"
    env["CARGO_TARGET_DIR"] = str(target)
    cargo = ["cargo", "test", "--locked"]
    objects = []
    status = 0
    for run in RUNS:
        objects += binaries(cargo, run, env)
        status = status or subprocess.run(cargo + run, env=env).returncode
    merged = profiles / "merged.profdata"
    subprocess.run([tool("llvm-profdata"), "merge", "-sparse", "-o", str(merged),
                    *map(str, profiles.glob("*.profraw"))], check=True)
    command = [tool("llvm-cov"), "export", "-format=lcov", f"-instr-profile={merged}"]
    command += [part for path in sorted(set(objects)) for part in ("-object", path)]
    lcov = subprocess.run(command, stdout=subprocess.PIPE, text=True, check=True).stdout
    args.out.mkdir(parents=True, exist_ok=True)
    files, missed = summarise(lcov, root, test_lines(root))
    (args.out / "coverage.txt").write_text(report(files))
    (args.out / "uncovered.txt").write_text(
        "".join(f"{name}:{number}\n" for name, number in sorted(set(missed))))
    print(f"coverage written to {args.out / 'coverage.txt'}; tests exit={status}")
    return status


if __name__ == "__main__":
    sys.exit(main())
