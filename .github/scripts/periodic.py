#!/usr/bin/env python3
"""Spread the native tests evenly over the Ceph patches, a little several times a day.

The ledger, periodic.json on the scenario-history branch, counts how often each
patch has run each case of tests.py:

  {"20.2.4": {"TestCephMapWaitIntegration key_type=aes": {
      "runs": 2, "last": "2026-12-29", "result": "pass", "seconds": 95}}}

plan always takes what has run least: first the patch, then its cases, until the
job is full. New patches, which the Ceph registry names, and new cases have run
zero times, so they come first without any list to maintain. A tie goes to the
case that has run least anywhere, and then to a shuffle seeded with the date.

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


def visited(found):
    """The pinned patches, and which of the found ones are later ones of these."""
    return [*tests.RELEASES, *sorted((patch for patch in set(found).difference(tests.RELEASES) if tests.pinned_before(patch)),
                                     key=tests.version)]


def published():
    """What the registry has. A release that cannot be read keeps its pinned patches."""
    found = set()
    for major in sorted({tests.number(release) for release in tests.RELEASES}):
        try:
            found |= tests.published(major)
        except ValueError as error:
            print("::warning title=No newer patches of Ceph %d::%s" % (major, error), file=sys.stderr)
    return found


def automatic(releases):
    """{release: the cases it can run}"""
    cases, _ = tests.find_cases()
    return {release: [name for name, case in cases.items() if not case.manual and case.runs_on(release)] for release in releases}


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
    releases = list(names)
    order.shuffle(releases)
    releases.sort(key=lambda release: sum(runs(ledger, release, name) for name in names[release]) / len(names[release]))
    planned = []
    for release in releases[:jobs]:
        candidates = sorted(names[release])
        order.shuffle(candidates)
        candidates.sort(key=lambda name: (runs(ledger, release, name), everywhere[name]))
        chosen, left = [], minutes * 60
        for name in candidates:
            cost = seconds.get(name, minutes * 60 if " suite" in name else UNKNOWN_SECONDS)
            if chosen and cost > left:
                break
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


def table(ledger, names):
    """The ledger for people: how evenly each patch is covered, and what fails."""
    lines = ["# Periodic coverage", "", "Written by `.github/scripts/periodic.py`. Runs are per case.", "",
             "| Ceph | Cases run | Fewest runs | Most runs | Last run | Failing |", "| --- | --- | --- | --- | --- | --- |"]
    for release in reversed(names):
        cell = ledger.get(release, {})
        counts = [runs(ledger, release, name) for name in names[release]]
        failing = sorted(name for name in names[release] if cell.get(name, {}).get("result") == "fail")
        lines.append("| %s | %d of %d | %d | %d | %s | %s |" % (
            release, sum(1 for count in counts if count), len(counts), min(counts), max(counts),
            max((row["last"] for row in cell.values()), default="never"), ", ".join(failing) or "none"))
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
        planned = plan(ledger, automatic(visited(published())), today)
        tests.write_output("jobs", json.dumps(tests.matrix(
            (release, [tests.job(chosen, "least run tests", release)]) for release, chosen in planned)))
        return 0
    results = [json.loads(path.read_text(encoding="utf-8")) for path in args.results]
    record(ledger, results, today)
    args.ledger.write_text(json.dumps(ledger, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    args.table.write_text(table(ledger, automatic(visited(ledger))), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
