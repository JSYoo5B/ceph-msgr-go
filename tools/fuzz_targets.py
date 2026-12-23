#!/usr/bin/env python3
"""Verify the compiled fuzz inventory and run every registered target, bounded.

Listing is Linux/default-build selection evidence, not fuzz execution. Inventory
changes require an explicit review; newly compiled targets may not silently miss
periodic and requested fuzz runs. Native fixtures are not started.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

# The Go listings this tool runs: (subcommands that run Go, or None for every
# invocation; the module directories Go loads). tools/test_workflow_toolchains.py
# reads this declaration to require a Go that can list those modules.
GO_LISTING = (None, (".",))

ROOT = Path(__file__).resolve().parent.parent
INVENTORY = Path(".github/scenarios/fuzz-targets.json")
TEST = re.compile(r"Fuzz[A-Za-z0-9_]+\Z")
PACKAGE = re.compile(r"[A-Za-z0-9_]+(?:/[A-Za-z0-9_]+)*\Z")
# Fuzzing time of each target in CI, and the two bounds of one target: the Go
# test binary's own -timeout and the process limit that also covers its build.
# tools/test_platform_fuzz_budget.py budgets the platform fuzz job from these.
CI_FUZZTIME = "20s"
TARGET_GO_TIMEOUT = "90s"
TARGET_PROCESS_TIMEOUT = 120


def inventory(root):
    data = json.loads((root / INVENTORY).read_text())
    if data.get("version") != 1 or not data.get("targets"):
        raise ValueError("empty or unsupported fuzz inventory")
    targets = []
    for row in data["targets"]:
        package, test = row["package"], row["test"]
        if not PACKAGE.fullmatch(package) or not TEST.fullmatch(test):
            raise ValueError("invalid fuzz package or test")
        targets.append((package, test))
    if targets != sorted(set(targets)):
        raise ValueError("fuzz inventory must be sorted and unique")
    return targets


def compiled_events(text, module):
    targets = []
    for line in text.splitlines():
        event = json.loads(line)
        name = event.get("Output", "").strip()
        if event.get("Action") != "output" or not TEST.fullmatch(name):
            continue
        package = event.get("Package", "")
        if not package.startswith(module + "/"):
            raise ValueError("fuzz target outside root module")
        targets.append((package[len(module) + 1:], name))
    if not targets or len(set(targets)) != len(targets):
        raise ValueError("empty or duplicate compiled fuzz inventory")
    return sorted(targets)


def compare(expected, actual):
    problems = []
    for package, name in sorted(set(actual) - set(expected)):
        problems.append("unregistered compiled target: %s/%s" % (package, name))
    for package, name in sorted(set(expected) - set(actual)):
        problems.append("registered target missing from build: %s/%s" % (package, name))
    if problems:
        raise ValueError("; ".join(problems))


def verify(root):
    expected = inventory(root)
    env = dict(os.environ, CGO_ENABLED="0", GOWORK="off")
    module = subprocess.check_output(["go", "list", "-m"], cwd=root, env=env, text=True, timeout=60).strip()
    result = subprocess.run(["go", "test", "-mod=readonly", "-json", "-list", "^Fuzz", "./..."],
                            cwd=root, env=env, text=True, capture_output=True, timeout=300)
    if result.returncode:
        raise ValueError("compiled fuzz discovery failed: " + result.stderr[-2000:])
    compare(expected, compiled_events(result.stdout, module))
    return expected


def completed(text, name):
    """A successful process alone must not turn an empty/skip run into a pass."""
    events = [json.loads(line) for line in text.splitlines() if line.strip()]
    return (sum(e.get("Action") == "run" and e.get("Test") == name for e in events) == 1
            and sum(e.get("Action") == "pass" and e.get("Test") == name for e in events) == 1
            and any(e.get("Action") == "pass" and not e.get("Test") for e in events)
            and not any(e.get("Action") in ("fail", "skip") for e in events))


def write_results(output, fuzztime, targets, rows, complete):
    """results.json after every target: a run stopped from outside (a step or
    job limit) leaves the targets it finished and "complete": false."""
    report = {"version": 1, "fuzztime": fuzztime, "expected": len(targets),
              "complete": complete, "results": rows}
    partial = output / "results.json.partial"
    partial.write_text(json.dumps(report, indent=2) + "\n")
    os.replace(partial, output / "results.json")


def corpus_files(directory):
    """Go writes reproducing inputs directly into the target's corpus."""
    if directory.resolve() != directory.absolute() or not directory.is_dir():
        return set()
    return {path for path in directory.iterdir() if not path.is_symlink() and path.is_file()}


def run_targets(root, targets, output, fuzztime):
    root = root.resolve()
    output.mkdir(parents=True, exist_ok=False)
    env = dict(os.environ, CGO_ENABLED="0", GOWORK="off")
    rows = []
    complete = False
    write_results(output, fuzztime, targets, rows, complete)
    try:
        for index, (package, name) in enumerate(targets):
            log = output / ("%02d-%s.jsonl" % (index, name))
            corpus = root / package / "testdata" / "fuzz" / name
            seeds = corpus_files(corpus)
            outcome = "failed"
            with log.open("w") as stream:
                try:
                    result = subprocess.run(["go", "test", "-mod=readonly", "-json", "./" + package,
                                             "-run", "^$", "-fuzz", "^" + name + "$", "-fuzztime=" + fuzztime,
                                             "-parallel=2", "-timeout=" + TARGET_GO_TIMEOUT], cwd=root, env=env,
                                            stdout=stream, stderr=subprocess.STDOUT,
                                            timeout=TARGET_PROCESS_TIMEOUT)
                except subprocess.TimeoutExpired:
                    outcome = "timeout"
                else:
                    stream.flush()
                    try:
                        if result.returncode == 0 and completed(log.read_text(), name):
                            outcome = "passed"
                    except (ValueError, TypeError):
                        pass
            inputs = []
            if outcome != "passed":
                for path in sorted(corpus_files(corpus) - seeds):
                    relative = path.relative_to(root)
                    destination = output / relative
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(path, destination)
                    inputs.append(relative.as_posix())
            rows.append({"package": package, "test": name, "outcome": outcome,
                         "log": log.name, "inputs": inputs})
            print("%s/%s: %s" % (package, name, outcome), flush=True)
            write_results(output, fuzztime, targets, rows, complete)
        complete = True
    finally:
        write_results(output, fuzztime, targets, rows, complete)
    return 0 if len(rows) == len(targets) and all(row["outcome"] == "passed" for row in rows) else 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("verify", "run"))
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--fuzztime", choices=("1s", CI_FUZZTIME), default=CI_FUZZTIME,
                        help="1s is a smoke run; CI uses %s per target" % CI_FUZZTIME)
    args = parser.parse_args(argv)
    try:
        targets = verify(args.root)
        print("Verified %d compiled fuzz targets" % len(targets), flush=True)
        if args.command == "run":
            if args.output is None:
                raise ValueError("run requires --output")
            return run_targets(args.root, targets, args.output, args.fuzztime)
    except (ValueError, KeyError, TypeError, OSError, subprocess.SubprocessError) as error:
        print("fuzz inventory: %s" % error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
