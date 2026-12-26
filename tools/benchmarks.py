"""Run from the checkout root. Emit one JSON document per invocation."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys


GO_LISTING = (None, (".", "integration/fixture", "tools/msgrcap", "tools/msgrcap/providercap", "tools/quality"))

SCAFFOLD = {
    "internal/alloctest": "allocation refusal assertions",
    "internal/apiinventory": "source and documentation tests",
    "internal/cleanuptest": "test cleanup helpers",
    "internal/clienttest": "synthetic client peers",
    "internal/clienttest/controltest": "synthetic control options",
    "internal/daemontest": "synthetic daemon peers",
    "internal/framelink": "test transport accessors",
    "internal/messengertest": "messenger test helpers",
    "internal/peertest": "test peer scripts",
    "internal/prototest": "test protocol vectors",
    "internal/testcluster": "disposable cluster helpers",
}
DECLARATIONS = {"ceph/" + area for area in ("command", "maps", "mds", "mgr", "mon")}


# Runs one trace per process and needs an output directory of its own.
SKIP = "^BenchmarkClientLoad$"


def output(*command):
    return subprocess.check_output(command, text=True, timeout=120).strip()


def inventory():
    product, separate = {}, {}
    for directory in output("go", "list", "-mod=readonly", "-f", "{{.ImportPath}} {{.Dir}}", "./...").splitlines():
        package, path = directory.split(" ", 1)
        name = Path(path).relative_to(Path.cwd()).as_posix()
        if name == "integration" or name.startswith("integration/"):
            separate[name] = "integration harness"
        elif name in SCAFFOLD:
            separate[name] = SCAFFOLD[name]
        elif name in DECLARATIONS:
            separate[name] = "declarations only"
        else:
            product[package] = name
    for mod in sorted(Path(".").rglob("go.mod")):
        if mod.parent == Path(".") or "testdata" in mod.parts or "vendor" in mod.parts:
            continue
        module = str(mod.parent)
        for pkg in output("go", "-C", module, "list", "-mod=readonly", "./...").splitlines():
            separate[pkg] = module + " development module"
    return product, separate


def measurement(line):
    """One benchmark result line as name, iterations and metrics by unit, else None."""
    if not (line.startswith("Benchmark") and "ns/op" in line):
        return None
    name, count, *fields = line.split()
    metrics = dict(zip(fields[1::2], map(float, fields[::2]), strict=True))
    # Existing framing and ownership cases label the payload size.
    if name.startswith(("BenchmarkLinkOwnership/", "BenchmarkMessageFrame/")):
        size = {"empty": 0, "small": 117, "4MiB": 117 + (4 << 20)}.get(name.split("/")[1])
        if size and metrics.get("ns/op"):
            metrics["MB/s"] = size * 1000 / metrics["ns/op"]
    if not {"ns/op", "B/op", "allocs/op"} <= metrics.keys():
        return None
    return dict(name=name, iterations=int(count), **metrics)


def results(product, events):
    rows = {name: {"status": "missing", "measurements": [], "skipped": []}
            for name in product.values()}
    # test2json can flush the benchmark name and tab before its metrics.
    # Join output per package so interleaved events cannot split a result.
    chunks = {name: [] for name in product.values()}
    passed = set()
    for event in events:
        if event.get("Package") not in product:
            continue
        name = product[event["Package"]]
        row = rows[name]
        action = event["Action"]
        if action == "output":
            chunks[name].append(event["Output"])
        if action == "pass" and "Test" not in event:
            passed.add(name)
        if action == "fail":
            row["status"] = "failed"
        elif action == "skip" and event.get("Test"):
            row["skipped"].append(event["Test"])
    for package, row in rows.items():
        for line in "".join(chunks[package]).splitlines():
            if line.startswith("cpu:"):
                row["cpu"] = line[4:].strip()
            elif found := measurement(line):
                row["measurements"].append(found)
        if package in passed and row["status"] != "failed":
            if row["measurements"]:
                row["status"] = "measured"
            elif row["skipped"]:
                row["status"] = "skipped"
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=8)
    args = parser.parse_args()
    if not 1 <= args.iterations <= 256:
        parser.error("iterations must be between 1 and 256")
    os.environ.update(GOWORK="off", GOMAXPROCS="2")
    product, separate = inventory()
    report = json.loads(output("go", "env", "-json", "GOVERSION", "GOOS", "GOARCH", "CGO_ENABLED", "GOFLAGS"))
    report.update(commit=output("git", "rev-parse", "HEAD"), GOMAXPROCS=2, excluded=separate,
                  dirty=bool(output("git", "status", "--porcelain")))
    run = subprocess.run(["go", "test", "-mod=readonly", "-json", "-run=^$", "-bench=.",
                          "-skip=" + SKIP, "-benchmem", "-count=1", "-p=1",
                          "-timeout=90s", f"-benchtime={args.iterations}x", *product],
                         stdout=subprocess.PIPE, text=True, timeout=600)
    events = [json.loads(line) for line in run.stdout.splitlines()]
    if run.returncode:
        for event in events:
            sys.stderr.write(event.get("Output", ""))
    report["packages"] = results(product, events)
    print(json.dumps(report, indent=2, sort_keys=True))
    return run.returncode or int(not product or any(row["status"] != "measured"
                                                   for row in report["packages"].values()))


if __name__ == "__main__":
    sys.exit(main())
