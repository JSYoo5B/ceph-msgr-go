"""Measure hosted runner usage across completed GitHub Actions attempts.

Pass RUN_ID/ATTEMPT pairs, including overlapping runs to see their joint peak.
All times are observed seconds, with no billing rounding or platform multiplier.
Acquisition includes waits for concurrency and matrix capacity after job creation.
Jobs without an assigned runner do not consume runner time.
"""
import argparse
from datetime import datetime
import json
import re
from statistics import median
import subprocess

import release


# Use the workflow steps instead of display names: the same job can run under
# different reusable-workflow prefixes and with a candidate's scenario name.
NATIVE_STEPS = {
    "Start the job budget clock",
    "Race detector with actual Tentacle MON and MGR sessions",
    "Import dedicated WSL2 development fixture",
    "Run the selected native test under an exclusive lock",
    "Capture and analyze one MON session (reference and provider capture)",
}


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def usage(jobs):
    delays = []
    events = []
    seconds = 0
    for job in jobs:
        if job["conclusion"] == "skipped" or not job.get("runner_id"):
            continue
        created, start, end = (timestamp(job[key]) for key in ("created_at", "started_at", "completed_at"))
        if not created <= start <= end:
            raise ValueError("inconsistent job timestamps for %s" % job["id"])
        delays.append((start - created).total_seconds())
        seconds += (end - start).total_seconds()
        if start != end:
            events.extend([(start, 1), (end, -1)])

    # Half-open intervals: free the old slot before a same-second start.
    active = peak = 0
    for _, change in sorted(events):
        active += change
        peak = max(peak, active)
    return {
        "assigned_jobs": len(delays),
        "runner_minutes": round(seconds / 60, 2),
        "median_acquisition_seconds": median(delays) if delays else None,
        "max_acquisition_seconds": max(delays, default=None),
        "peak_concurrency": peak,
    }


def measure(attempts, get=release.api):
    seen = set()
    jobs = []
    for pair in attempts:
        if not re.fullmatch(r"[1-9][0-9]*/[1-9][0-9]*", pair):
            raise ValueError("expected RUN_ID/ATTEMPT, got " + pair)
        run, attempt = map(int, pair.split("/"))
        path = "actions/runs/%d/attempts/%d" % (run, attempt)
        info = get(path)
        if (info["id"], info["run_attempt"], info["status"]) != (run, attempt, "completed"):
            raise ValueError("wrong or unfinished run attempt " + pair)
        for job in release.jobs(get, path):
            if (job["run_id"], job["run_attempt"], job["status"]) != (run, attempt, "completed"):
                raise ValueError("wrong or unfinished job in " + pair)
            if job["id"] in seen:
                raise ValueError("duplicate job in " + pair)
            seen.add(job["id"])
            jobs.append(job)
    native = [job for job in jobs if any(step["name"] in NATIVE_STEPS for step in job["steps"])]
    return {"attempts": attempts, "all": usage(jobs), "native": usage(native)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("attempts", nargs="+", metavar="RUN_ID/ATTEMPT")
    args = parser.parse_args()
    try:
        print(json.dumps(measure(args.attempts), indent=2))
    except (ValueError, KeyError, release.ServerError, subprocess.TimeoutExpired) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
