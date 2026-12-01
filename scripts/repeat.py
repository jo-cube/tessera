#!/usr/bin/env python3
"""Build once and repeat selected library tests in fresh processes."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

BALLAST = "engine::ballast_tests::tiny_runs_fit_the_default_concurrent_allowance"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("count", type=int)
    parser.add_argument("filters", nargs="+")
    parser.add_argument("--load", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.count <= 999999:
        parser.error("count must be between 1 and 999999")
    if any(value.startswith("-") for value in args.filters):
        parser.error("filters must be test-name substrings")
    build = subprocess.run(
        ["cargo", "test", "--locked", "--lib", "--no-run", "--message-format=json"],
        stdout=subprocess.PIPE, text=True,
    )
    if build.returncode:
        print(build.stdout, file=sys.stderr)
        return build.returncode
    binaries = [item["executable"] for line in build.stdout.splitlines()
                if (item := json.loads(line)).get("reason") == "compiler-artifact"
                and item.get("executable") and item["profile"]["test"]]
    if len(binaries) != 1:
        parser.error("expected one library test binary")
    binary = str(Path(binaries[0]).resolve())
    # Check each requested filter before adding ballast: a typo must not pass.
    for value in args.filters:
        listing = subprocess.check_output([binary, value, "--list"], text=True)
        if not any(line.endswith(": test") for line in listing.splitlines()):
            parser.error(f"no library tests match {value!r}")
    filters = args.filters + ([BALLAST] if args.load else [])
    seed = os.environ.get("TESSERA_TEST_SEED", "fixed")
    for iteration in range(1, args.count + 1):
        print(f"repeat iteration={iteration}/{args.count} seed={seed}", flush=True)
        status = subprocess.run([binary, *filters, "--test-threads=2"]).returncode
        if status:
            print(f"repeat failed iteration={iteration} seed={seed}", file=sys.stderr)
            return status if status > 0 else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
