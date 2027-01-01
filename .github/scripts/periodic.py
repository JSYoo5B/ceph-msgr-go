#!/usr/bin/env python3
"""Spread the native tests evenly over the Ceph patches, a little several times a day.

The ledger, periodic.json on the scenario-history branch, counts how often each
patch has run each case of tests.py:

  {"20.2.6": {"TestCephMapWaitIntegration key_type=aes": {
      "runs": 2, "last": "2026-12-29", "result": "pass", "seconds": 95}}}

The release check and this rotation use the same full runs and earlier
client probes. Historical rows survive a patch change.

record adds the results to the ledger and writes the same numbers as a table,
README.md, for people.
"""
import argparse
import datetime
import json
from pathlib import Path
import random
import sys

import tests

JOBS = 6               # of one run; periodic.yml starts three runs a day, each with one job after another
MINUTES = 20           # test time of one job
UNKNOWN_SECONDS = 240  # a case that has not run yet; a suite is expected to fill a job


def automatic():
    """Exactly the full release checks and the advisory client probes."""
    cases, others = tests.find_cases()
    full = {release: list(tests.select(["all"], cases, others, release)) for release in tests.RELEASES}
    return {**full, **dict.fromkeys(tests.PROBES, tests.probe_cases(cases))}


def runs(ledger, release, name):
    return ledger.get(release, {}).get(name, {}).get("runs", 0)


def plan(ledger, names, seed, jobs=JOBS, minutes=MINUTES):
    """[(release, [case])] of one run, from {release: the cases it can run}."""
    order = random.Random(seed)
    seconds = {}
    for cell in ledger.values():
        for name, record in cell.items():
            seconds[name] = max(seconds.get(name, 0), record["seconds"])
    everywhere = {name: sum(runs(ledger, release, name) for release in ledger) for own in names.values() for name in own}
    failed = {release: {name for name in own if ledger.get(release, {}).get(name, {}).get("result") == "fail"}
              for release, own in names.items()}
    releases = list(names)
    order.shuffle(releases)
    releases.sort(key=lambda release: (not failed[release], sum(runs(ledger, release, name) for name in names[release]) / len(names[release])))
    planned = []
    for release in releases[:jobs]:
        candidates = sorted(names[release])
        order.shuffle(candidates)
        candidates.sort(key=lambda name: (name not in failed[release], runs(ledger, release, name), everywhere[name]))
        chosen, left = [], minutes * 60
        for name in candidates:
            cost = seconds.get(name, minutes * 60 if " suite" in name else UNKNOWN_SECONDS)
            if chosen and cost > left:
                continue
            chosen.append(name)
            everywhere[name] += 1
            left -= cost
        planned.append((release, chosen))
    return planned


def record(ledger, results, today):
    """Add the results of finished jobs."""
    for job in results:
        cell = ledger.setdefault(job["release"], {})
        for name, result in job["results"].items():
            before = cell.get(name, {"runs": 0})
            cell[name] = {"runs": before["runs"] + 1, "last": today, **result}
    return ledger


def table(ledger, names, today):
    """The ledger for people: how evenly each patch is covered, and what fails."""
    lines = ["# Periodic coverage", "", "Written by `.github/scripts/periodic.py`. Runs are per case.", "",
             "| Ceph | Cases run | Fewest runs | Most runs | Last run | Oldest run | Failing |", "| --- | --- | --- | --- | --- | --- | --- |"]
    for release in reversed(names):
        cell = ledger.get(release, {})
        counts = [runs(ledger, release, name) for name in names[release]]
        failing = sorted(name for name in names[release] if cell.get(name, {}).get("result") == "fail")
        dates = [cell[name]["last"] for name in names[release] if name in cell]
        age = "never"
        if dates:
            days = (datetime.date.fromisoformat(today) - datetime.date.fromisoformat(min(dates))).days
            age = "1 day" if days == 1 else "%d days" % days
            if len(dates) < len(counts):
                age += " (some never run)"
        lines.append("| %s | %d of %d | %d | %d | %s | %s | %s |" % (
            release, sum(1 for count in counts if count), len(counts), min(counts), max(counts),
            max(dates, default="never"), age, ", ".join(failing) or "none"))
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    child = commands.add_parser("plan", help="print the jobs of one run")
    child.add_argument("--ledger", type=Path, required=True)
    child = commands.add_parser("record", help="add results to the ledger")
    child.add_argument("--ledger", type=Path, required=True)
    child.add_argument("--table", type=Path, required=True)
    child.add_argument("results", type=Path, nargs="*")
    args = parser.parse_args(argv)
    ledger = json.loads(args.ledger.read_text(encoding="utf-8")) if args.ledger.is_file() else {}
    today = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    if args.command == "plan":
        planned = plan(ledger, automatic(), today)
        tests.write_output("jobs", json.dumps(tests.matrix(
            (release, [{**tests.job(chosen, "rotation", release), "cases": chosen}]) for release, chosen in planned)))
        return 0
    results = [json.loads(path.read_text(encoding="utf-8")) for path in args.results]
    record(ledger, results, today)
    args.ledger.write_text(json.dumps(ledger, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    args.table.write_text(table(ledger, automatic(), today), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
