#!/usr/bin/env python3
"""The aggregate verdict of every native job one controller run dispatched.

The controllers (.github/workflows/ci-command-request.yml, periodic.yml) plan once
(scenario_plan.py plan), keep that plan as the run's native-plan artifact and
call native-scenarios.yml once per batch of it. Each native job records
scenario-result/result.json (native_terminal.py) in its scenario-* artifact.
A read-only job of the controller downloads the plan and those artifacts and
runs this check, which passes only when:

- the plan's batches are numbered in order, within the matrix limit, and run
  no row or fixture sequence row twice (scenario_plan.batch_problems); the
  planner refused to print batches that leave out a planned job;
- every planned job, identified by the rows it runs, has a result of this run
  on the requested commit, and the latest attempt that recorded it recorded
  it once, accepted, with result success;
- a job the plan placed on an architecture (scenario_plan.py ARCH) has a
  result whose runner and observed image architectures are that one
  (architecture_check matched, native_terminal.py), so a result from
  another runner never stands for it;
- a result's daemon image is the planned one: the row's own image or the
  pin of its release family. The summary lists the images of the accepted
  jobs;
- no result belongs to an unplanned job, another run or a later attempt.

A job that was skipped, canceled before its trusted recorder ran, or never
dispatched leaves no result and is missing; a failed or canceled job's
result is not accepted. Either fails the verdict, as does a result that
cannot be read. A job re-run in a later attempt is judged by that attempt's
result; a job not re-run keeps its earlier attempt's result, which must
still name the requested commit.

  native_verdict.py --plan FILE --results DIR --sha SHA --run-id N --attempt N

prints one line per problem and a summary, and exits 1 on any problem.
"""
import argparse
import json
from pathlib import Path
import re
import sys

import native_env
import scenario_plan

RESULT = "result.json"


def read_results(directory):
    """([(path, record)], problems) for every result.json under directory."""
    records, problems = [], []
    for path in sorted(Path(directory).rglob(RESULT)):
        try:
            record = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            problems.append("%s is unreadable: %s" % (path, error))
            continue
        if not isinstance(record, dict):
            problems.append("%s is not a result object" % path)
            continue
        records.append((str(path), record))
    return records, problems


def release_matches(family, record):
    """Only historical reference records may omit the release identity."""
    if record.get("planned_ceph", native_env.REFERENCE) != family:
        return False
    observed = record.get("observed_ceph", "unobserved")
    check = record.get("ceph_check", "unobserved")
    if family == native_env.REFERENCE:
        return (observed in (family, "unobserved") and check in ("matched", "unobserved")
                and not any(record.get("image") == pin["image"] for name, pin in native_env.RELEASES.items()
                            if name != family))
    return (observed == family and check == "matched" and family in native_env.RELEASES
            and record.get("image") == native_env.RELEASES[family]["image"])


def verdict(planned, records, sha, run_id, attempt):
    """(problems, summary line) for a plan and the results [(source, record)]."""
    problems = list(scenario_plan.batch_problems(planned))
    if not re.fullmatch(r"[0-9a-f]{40}", sha or ""):
        problems.append("requested commit %r is not a full SHA" % sha)
    dispatched = scenario_plan.dispatched_jobs(planned)
    jobs = [tuple(scenario_plan.job_rows(job)) for job in dispatched]
    arch = {tuple(scenario_plan.job_rows(job)): job.get(scenario_plan.ARCH) for job in dispatched}
    ceph = {tuple(scenario_plan.job_rows(job)): job.get(native_env.RELEASE_PARAM, native_env.REFERENCE) for job in dispatched}
    found = {job: [] for job in jobs}
    for source, record in records:
        rows = record.get("scenarios")
        if not isinstance(rows, list) or not all(isinstance(row, str) for row in rows):
            problems.append("%s names no rows" % source)
            continue
        job = tuple(rows)
        if job not in found:
            problems.append("%s records unplanned job %s" % (source, " ".join(job)))
            continue
        if record.get("run_id") != run_id:
            problems.append("%s belongs to run %r, not %d" % (source, record.get("run_id"), run_id))
            continue
        if not isinstance(record.get("run_attempt"), int) or not 1 <= record["run_attempt"] <= attempt:
            problems.append("%s has attempt %r outside 1..%d" % (source, record.get("run_attempt"), attempt))
            continue
        found[job].append((source, record))
    images = {tuple(scenario_plan.job_rows(job)): native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"] for job in dispatched}
    accepted, ran = 0, {}
    for job in jobs:
        name = " ".join(job)
        results = found[job]
        if not results:
            problems.append("job %s has no result" % name)
            continue
        latest = max(record["run_attempt"] for _, record in results)
        chosen = [(source, record) for source, record in results if record["run_attempt"] == latest]
        if len(chosen) > 1:
            problems.append("job %s has %d results in attempt %d" % (name, len(chosen), latest))
            continue
        source, record = chosen[0]
        if record.get("commit") != sha:
            problems.append("job %s tested %r, not %s (%s)" % (name, record.get("commit"), sha, source))
        elif record.get("failed_preparation"):
            problems.append("job %s failed preparation: %r (%s)" % (
                name, record["failed_preparation"], source))
        elif record.get("result") != "success" or record.get("accepted") is not True:
            problems.append("job %s was not accepted: result %r, test %r, cleanup %r (%s)" % (
                name, record.get("result"), record.get("test_result"), record.get("native_cleanup"), source))
        elif arch[job] and (record.get("planned_arch"), record.get("runner_arch"), record.get("architecture_check")) != (
                arch[job], arch[job], "matched"):
            problems.append("job %s planned on %s ran on %r with architecture check %r (%s)" % (
                name, arch[job], record.get("runner_arch"), record.get("architecture_check"), source))
        elif not release_matches(ceph[job], record):
            problems.append("job %s planned on %s recorded %r with release check %r (%s)" % (
                name, ceph[job], record.get("planned_ceph"), record.get("ceph_check"), source))
        elif record.get("image") != images[job]:
            problems.append("job %s planned on image %s ran on %r (%s)" % (name, images[job], record.get("image"), source))
        else:
            accepted += 1
            ran[images[job]] = ran.get(images[job], 0) + 1
    rows = sum(len(job) for job in jobs)
    summary = "commit %s: %d of %d planned native jobs (%d rows, %d batches) accepted; %d problems" % (
        sha, accepted, len(jobs), rows, len(planned.get("batches") or []), len(problems))
    if ran:
        summary += "; images of accepted jobs: " + ", ".join("%s (%d)" % item for item in sorted(ran.items()))
    return problems, summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--plan", required=True)
    parser.add_argument("--results", required=True)
    parser.add_argument("--sha", required=True)
    parser.add_argument("--run-id", required=True, type=int)
    parser.add_argument("--attempt", required=True, type=int)
    args = parser.parse_args(argv)
    try:
        planned = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        print("the dispatched plan is unreadable: %s" % error)
        return 1
    if not isinstance(planned, dict):
        print("the dispatched plan is not a plan object")
        return 1
    records, problems = read_results(args.results)
    more, summary = verdict(planned, records, args.sha, args.run_id, args.attempt)
    for problem in problems + more:
        print(problem)
    print(summary)
    return 1 if problems or more else 0


if __name__ == "__main__":
    sys.exit(main())
