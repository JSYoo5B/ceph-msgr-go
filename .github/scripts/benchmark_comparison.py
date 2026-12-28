#!/usr/bin/env python3
"""Compare the package benchmarks of two revisions when library code changed.

The read-only Benchmark comparison evidence workflow runs this for a pull
request. A package is measured only if its benchmark binary differs between the
revisions, so a change that compiles to the same code costs no measurement and
gets no report. Both binaries are built once and then run alternately on the
same machine with the same iteration count.

A metric is reported only when the ranges of the two sides do not overlap and
the medians differ by the metric's threshold. Shared runners are noisy, so an
unreported metric is not proof of equal cost, and a reported time needs a
repeat on an idle host before it is attributed to the change. No result gates
a merge. Locally, with both commits present and a new output directory outside
the checkout:

    python3 .github/scripts/benchmark_comparison.py \
      --base BASE_SHA --head HEAD_SHA --output REPORT_DIRECTORY
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
import tarfile
import tempfile
import time

import structural_review as review

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import benchmarks  # noqa: E402

SCHEMA = "ceph-benchmark-comparison/v1"
OUTPUTS = ("summary.md", "details.md", "comparison.json")
# With eight samples a side, one unchanged metric has separate ranges by chance
# in 2 of 12870 orderings, few enough for some hundred metrics in one report.
ROUNDS = 8
ITERATIONS = 64
LIMIT_SECONDS = 900
NAME_LIMIT = 25
PACKAGE_ROWS = 5
# These report the live heap of their last iteration, so each runs one
# iteration in a process of its own. The idle sessions also open 64 connections
# an iteration, which at the common count exhausts the local ports.
SINGLE = {"messenger": ("BenchmarkIdleSessionMemory", "BenchmarkLinkRetention")}
# Its contract rules out thresholds because of GC noise.
UNSUITABLE = {"client/osd": "BenchmarkObjectReplyLive"}
# Its contract gives ns/op no meaning.
UNTIMED = "BenchmarkIdleSessionMemory"
DECLARED = re.compile(r"(?m)^func Benchmark\w*\(\w+ \*testing\.B\)")
TIMES = ("ns/op", "cpu-ns/op")
# MB/s restates ns/op for a fixed payload.
DERIVED = ("name", "iterations", "MB/s")
ENVIRONMENT = {"GOWORK": "off", "GOTOOLCHAIN": "local", "GOFLAGS": "", "CGO_ENABLED": "0"}


class Clock:
    """The time left for the whole comparison."""

    def __init__(self, seconds):
        self.end = time.monotonic() + seconds

    def left(self):
        # An exhausted clock still gives subprocess a positive timeout to miss.
        return max(self.end - time.monotonic(), 0.001)


def run(clock, *command, cwd, **env):
    return subprocess.run(command, cwd=cwd, env={**os.environ, **ENVIRONMENT, **env}, text=True, check=True,
                          stdout=subprocess.PIPE, timeout=clock.left()).stdout


def declared(clock, source):
    """{package directory: digest of its test files} for packages with benchmarks."""
    source = source.resolve()
    listing = run(clock, "go", "list", "-mod=readonly", "-f",
                  '{{.Dir}}{{range .TestGoFiles}}\t{{.}}{{end}}{{range .XTestGoFiles}}\t{{.}}{{end}}', "./...", cwd=source)
    found = {}
    for line in listing.splitlines():
        directory, *files = line.split("\t")
        name = Path(directory).relative_to(source).as_posix()
        texts = [(Path(directory) / file).read_text(encoding="utf-8") for file in sorted(files)]
        if not review.test_only(name) and any(DECLARED.search(text) for text in texts):
            found[name] = hashlib.sha256("\0".join(texts).encode()).hexdigest()
    return found


def build(clock, source, package, binary):
    """Build one benchmark binary that depends on the source alone; return its digest."""
    run(clock, "go", "test", "-c", "-mod=readonly", "-trimpath", "-ldflags=-s -w -buildid=",
        "-o", str(binary), "./" + package, cwd=source)
    return hashlib.sha256(binary.read_bytes()).hexdigest()


def measure(clock, source, package, binary):
    """One sample of every benchmark in the package, or None if the run failed."""
    single = SINGLE.get(package, ())
    apart = single + ((UNSUITABLE[package],) if package in UNSUITABLE else ())
    skip = "|".join([benchmarks.SKIP, *("^%s$" % name for name in apart)])
    rows = []
    for pattern, iterations in [(".", ITERATIONS), *(("^%s$" % name, 1) for name in single)]:
        try:
            text = run(clock, str(binary), "-test.run=^$", "-test.bench=" + pattern,
                       "-test.skip=" + (skip if pattern == "." else benchmarks.SKIP), "-test.benchmem",
                       "-test.count=1", "-test.timeout=90s", "-test.benchtime=%dx" % iterations,
                       cwd=source / package, GOMAXPROCS="2")
        except subprocess.CalledProcessError as err:
            print("The benchmarks of %s failed:\n%s" % (package, err.stdout), flush=True)
            return None
        rows += [found for line in text.splitlines() if (found := benchmarks.measurement(line))]
    for row in rows:
        if row["name"].removesuffix("-2") == UNTIMED:
            del row["ns/op"]
    return rows


def collect_samples(clock, sources, binaries):
    """Alternate the sides within each package so that machine drift meets both.

    Returns {package: {side: {benchmark: {metric: [values]}}}} and the failed
    (package, side) pairs. A failed package has no comparison.
    """
    samples, failed = {}, set()
    for number in range(ROUNDS):
        for package, sides in sorted(binaries.items()):
            for side in sorted(sides, reverse=bool(number % 2)):
                if any((package, other) in failed for other in sides):
                    continue
                rows = measure(clock, sources[side], package, sides[side])
                if rows is None:
                    failed.add((package, side))
                    continue
                for row in rows:
                    metrics = samples.setdefault(package, {}).setdefault(side, {}).setdefault(
                        row["name"].removesuffix("-2"), {})
                    for unit, value in row.items():
                        if unit not in DERIVED:
                            metrics.setdefault(unit, []).append(value)
        print("Round %d of %d finished." % (number + 1, ROUNDS), flush=True)
    for package, _ in failed:
        samples.pop(package, None)
    return samples, sorted(failed)


def separated(unit, base, head):
    """Whether two sample lists differ by more than their spread and the threshold."""
    if max(base) >= min(head) and max(head) >= min(base):
        return False
    before, after = median(base), median(head)
    # A live heap delta can be negative.
    return abs(after - before) >= (0.05 if unit in TIMES else 0.01) * abs(before)


def compare(samples):
    """The changed metrics, the number of compared benchmarks, the names found
    on one side alone and the metrics without a sample from every run."""
    rows, paired, unpaired, incomplete = [], 0, {"base": [], "head": []}, []
    for package, sides in sorted(samples.items()):
        base, head = sides.get("base", {}), sides.get("head", {})
        for side, own, other in (("base", base, head), ("head", head, base)):
            unpaired[side] += ["%s %s" % (package, name) for name in sorted(own.keys() - other.keys())]
        for name in sorted(base.keys() & head.keys()):
            units = base[name].keys() | head[name].keys()
            complete = {unit for unit in units if all(len(side[name].get(unit, ())) == ROUNDS for side in (base, head))}
            incomplete += ["%s %s %s" % (package, name, unit) for unit in sorted(units - complete)]
            paired += bool(complete)
            for unit in sorted(complete):
                if separated(unit, base[name][unit], head[name][unit]):
                    rows.append({"package": package, "benchmark": name, "metric": unit,
                                 "base": median(base[name][unit]), "head": median(head[name][unit])})
    return rows, paired, unpaired, incomplete


def number(value):
    return "{:,.0f}".format(value) if abs(value) >= 1000 else "{:.4g}".format(value)


def relative(row):
    return (row["head"] - row["base"]) / abs(row["base"]) if row["base"] else float("inf")


def shown(row):
    change = " ({:+.1%})".format(relative(row)) if row["base"] else ""
    return "%s → %s%s" % (number(row["base"]), number(row["head"]), change)


def table(rows):
    """One line per changed benchmark, the costliest increases first, a few per package."""
    found = {}
    for row in rows:
        found.setdefault((row["package"], row["benchmark"]), []).append(row)

    # Counts and sizes repeat better than times, so they rank first.
    def rank(changes):
        rising = [row for row in changes if row["head"] > row["base"]]
        return (not rising, all(row["metric"] in TIMES for row in rising or changes),
                -max(abs(relative(row)) for row in rising or changes))

    packages = {}
    for (package, name), changes in sorted(found.items(), key=lambda item: rank(item[1])):
        packages.setdefault(package, []).append((name, changes))
    out = ["| Package | Benchmark | allocs/op | B/op | ns/op | Other |", "| --- | --- | --- | --- | --- | --- |"]
    hidden = []
    for package, entries in packages.items():
        for name, changes in entries[:PACKAGE_ROWS]:
            cells = {row["metric"]: shown(row) for row in changes}
            fixed = [cells.pop(unit, "") for unit in ("allocs/op", "B/op", "ns/op")]
            other = "; ".join("%s %s" % (review.cell(unit), text) for unit, text in sorted(cells.items()))
            out.append("| %s |" % " | ".join([review.cell(package), review.cell(name.removeprefix("Benchmark")), *fixed, other]))
        if len(entries) > PACKAGE_ROWS:
            hidden.append("%d of %s" % (len(entries) - PACKAGE_ROWS, package))
    if hidden:
        out += ["", "Changed benchmarks not shown: %s. See comparison.json." % listed(hidden)]
    return out + [""]


def listed(names):
    shown = ", ".join(review.cell(name) for name in names[:NAME_LIMIT])
    return shown + (" and %d more" % (len(names) - NAME_LIMIT) if len(names) > NAME_LIMIT else "")


def render(rows, paired, unpaired, incomplete, failed, retested, packages):
    """The visible report and its collapsed details."""
    higher = sum(row["head"] > row["base"] for row in rows)
    lines = ["Compared %d benchmarks in %d affected packages, %d alternating runs of %d iterations a side. "
             "%d metrics are higher in head and %d lower. The others show no difference beyond the noise of this runner." % (
                 paired, len(packages), ROUNDS, ITERATIONS, higher, len(rows) - higher), ""]
    if failed:
        lines += ["Not compared because the benchmarks failed: %s." % listed(["%s (%s)" % pair for pair in failed]), ""]
    if incomplete:
        lines += ["Not compared because some runs gave no sample: %s." % listed(incomplete), ""]
    changed = sorted({row["package"] for row in rows} & set(retested))
    if changed:
        lines += ["Test files changed too in %s. A difference there can come from the benchmark itself." % listed(changed), ""]
    if rows:
        lines += table(rows)
    details = ["A filled cell needs separate sample ranges and medians at least 5% apart for times or 1% for other metrics. "
               "Values are medians, merge base → head. Repeat a time difference on an idle host before attributing it to the change.", "",
               "Affected packages, whose benchmark binaries differ: %s." % listed(packages), ""]
    for package in sorted(SINGLE.keys() & set(packages)):
        details += ["%s in %s run one iteration, each in a process of its own." % (" and ".join(SINGLE[package]), package), ""]
    for package in sorted(UNSUITABLE.keys() & set(packages)):
        details += ["%s in %s is not measured, because GC noise makes it unsuitable for thresholds." % (UNSUITABLE[package], package), ""]
    for side, text in (("head", "Benchmarks only in head"), ("base", "Benchmarks only in the merge base")):
        if unpaired[side]:
            details += ["%s: %s." % (text, listed(unpaired[side])), ""]
    details += ["All samples are in comparison.json."]
    return "\n".join(lines), "\n".join(details) + "\n"


def collect(base, head, output):
    """Return the report texts and status, or None when no benchmark is affected."""
    eligible, reason = review.eligibility(base, head)
    if not eligible:
        print("Not measured: %s." % reason)
        return None
    clock = Clock(LIMIT_SECONDS)
    with tempfile.TemporaryDirectory(prefix="benchmark-comparison-") as tmp:
        root = Path(tmp)
        sources = {side: review.snapshot(ref, root / side) for side, ref in (("base", base), ("head", head))}
        packages = {side: declared(clock, source) for side, source in sources.items()}
        binaries = {}
        for index, package in enumerate(sorted(packages["base"].keys() | packages["head"].keys())):
            built = {side: root / ("%s-%d.test" % (side, index)) for side in sources if package in packages[side]}
            digests = {side: build(clock, sources[side], package, binary) for side, binary in built.items()}
            if len(digests) == 1 or digests["base"] != digests["head"]:
                binaries[package] = built
        if not binaries:
            print("Not measured: every benchmark binary is identical.")
            return None
        print("Measuring %s." % ", ".join(sorted(binaries)), flush=True)
        samples, failed = collect_samples(clock, sources, binaries)
    rows, paired, unpaired, incomplete = compare(samples)
    (output/"comparison.json").write_text(json.dumps(
        {"rounds": ROUNDS, "iterations": ITERATIONS, "changed": rows, "samples": samples,
         "incomplete": incomplete, "failed": failed}, sort_keys=True, indent=1) + "\n", encoding="utf-8")
    retested = [name for name in packages["base"].keys() & packages["head"].keys()
                if packages["base"][name] != packages["head"][name]]
    return *render(rows, paired, unpaired, incomplete, failed, retested, sorted(binaries)), "complete"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument("--target-base", help="target branch SHA at the PR event; defaults to base")
    parser.add_argument("--output", type=Path, required=True, help="new report directory")
    args = parser.parse_args()
    args.target_base = args.target_base or args.base
    if not all(review.SHA.fullmatch(ref) for ref in (args.base, args.head, args.target_base)):
        parser.error("base and head must be full commit SHAs")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    try:
        report = collect(args.base, args.head, output)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError, tarfile.TarError) as err:
        print("::warning::Benchmark comparison unavailable (%s); no result is inferred." % type(err).__name__)
        report = ("Benchmark comparison unavailable. Inspect the Benchmark comparison evidence workflow. "
                  "No result is inferred.\n", "", "unavailable")
    if report is None:
        output.rmdir()
        return 0
    text, details, status = report
    elapsed = round(time.monotonic() - started, 3)
    details += "\nThe comparison took %.0f s, builds included.\n" % elapsed
    review.seal(output, SCHEMA, "Benchmark comparison", args, status, (text, details), OUTPUTS, {"elapsed_seconds": elapsed},
                ENVIRONMENT)
    # The workflow uploads only a report that exists.
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
            stream.write("report=true\n")
    return int(status == "unavailable")


if __name__ == "__main__":
    raise SystemExit(main())
