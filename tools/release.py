"""Plan an exact revision, judge the dispatched batches and recheck a release.

The controller comes from main. Only the declaration reader examines Git
objects of the selected revision. The candidate may predate the controller.
A campaign's batches need distinct numbers even when the same scenario
occurs on another runner architecture or in another repetition: that number
is part of every native artifact's name.
"""
import argparse
import ast
import collections
import json
import os
from pathlib import Path
import re
import subprocess
import sys

import native_verdict
import scenario_plan as planner
import windows_interop


REPOSITORY = "JSYoo5B/ceph-msgr-go"
WORKFLOW = ".github/workflows/release.yml"
CHECKS = ("unit", "fixture-tools", "race", "fuzz", "windows-ceph")
REHEARSAL_ROW = "mon-mgr.aes256k.ip4"
ARM64 = (
    REHEARSAL_ROW,
    "osd.aes256k.ip4.osd-store-bluestore",
    "mds-cephfs.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-suite-1c00e7",
)
MAX_REPETITIONS, MAX_JOBS, MAX_MINUTES = 10, 100, 3000


def require(condition, message):
    if not condition:
        raise ValueError(message)


def revision(sha, checkout=False):
    require(re.fullmatch("[a-f0-9]{40}", sha), "expected one full lowercase commit SHA")
    actual = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD" if checkout else sha + "^{commit}"],
                                     text=True).strip()
    require(sha == actual, "checkout or commit identity mismatch")


def windows_rows(source):
    """Compare ordered suites and parent tests without running candidate code."""
    values = {}
    for node in ast.parse(source).body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id in ("API_TESTS", "PROFILES"):
                require(target.id not in values, "duplicate Windows declaration")
                values[target.id] = node.value
    require(set(values) == {"API_TESTS", "PROFILES"}, "missing Windows declarations")
    api_tests = ast.literal_eval(values["API_TESTS"])
    require(api_tests == windows_interop.API_TESTS, "candidate Windows API tests differ")

    def read(node):
        if isinstance(node, ast.Tuple):
            return tuple(read(item) for item in node.elts)
        if isinstance(node, ast.Name) and node.id == "API_TESTS":
            return api_tests
        return ast.literal_eval(node)

    profiles = read(values["PROFILES"])
    expected = windows_interop.PROFILES
    require(isinstance(profiles, tuple) and len(profiles) == len(expected), "invalid Windows profiles")
    for entry, (row, suites) in zip(profiles, expected):
        require(isinstance(entry, tuple) and len(entry) == 2 and entry[0] == row,
                "candidate Windows profiles differ")
        selected = entry[1]
        require(isinstance(selected, tuple) and len(selected) == len(suites),
                f"candidate Windows suites differ for {row}")
        for suite, required in zip(selected, suites):
            require(isinstance(suite, tuple) and len(suite) == 3 and suite[:2] == required[:2],
                    f"candidate Windows suite or parents differ for {row}")
    return [row for row, _ in profiles]


def validate_scope(plan, catalog):
    """Prove one occurrence per required (architecture, row), including long rows."""
    rows = catalog["scenarios"]
    expected = collections.Counter(("amd64", row["id"]) for row in rows)
    expected.update(("arm64", sid) for sid in ARM64)
    actual = collections.Counter((job.get("arch", "amd64"), sid)
                                 for job in planner.dispatched_jobs(plan) for sid in planner.job_rows(job))
    require(actual == expected, "native release scope mismatch: missing %s, extra %s" %
            (expected - actual, actual - expected))
    require(sorted(plan["fixed"]) == sorted(CHECKS), "platform release scope mismatch")
    require(any(planner.long_row_minutes(row["params"]) for row in rows), "no long workloads declared")
    require(all(("amd64", row) in expected for row, _ in windows_interop.PROFILES),
            "missing Windows relay control row")


def build(sha, catalog, mode, selectors=(), repetitions=1, *, plan_attempt=1):
    rows = catalog["scenarios"]
    problems = planner.validate_catalog(rows)
    require(not problems, "; ".join(problems))
    require(1 <= repetitions <= MAX_REPETITIONS, "repetitions outside 1..10")
    fixed = []
    if mode == "replay":
        arch, names = planner.request_architecture(selectors)
        if arch:
            problems = planner.architecture_problems(arch, names, rows)
            require(not problems, "; ".join(problems))
        selected, _ = planner.select(rows, names)
        require(selected, "select at least one native row")
        jobs = planner.matrix(selected)["include"]
        if arch:
            jobs = [dict(job, arch=arch) for job in jobs]
        require(len(jobs) * repetitions <= MAX_JOBS, "more than 100 jobs")
        require(sum(int(job.get("job_minutes", 45)) for job in jobs) * repetitions <= MAX_MINUTES,
                "more than 3000 job-minutes")
        batches = [{"batch": i, "include": jobs, "repetition_id": i + 1} for i in range(repetitions)]
    else:
        require(not selectors and repetitions == 1, "only replay takes selectors or repetitions")
        require(mode in ("qualify", "rehearse"), "unknown campaign mode")
        # Run rows individually so each failure, inventory and retry belongs
        # to exactly one row. A shared fixture could stop before later rows.
        problems = planner.architecture_problems("arm64", ARM64, rows)
        require(not problems, "; ".join(problems))
        arm, _ = planner.select(rows, ARM64)
        if mode == "qualify":
            fixed = [entry["id"] for entry in catalog["fixed_jobs"]]
            batches = planner.batches(planner.matrix(rows)["include"])
        else:
            # select returns catalog order, independent of the selector order.
            arm, _ = planner.select(arm, [REHEARSAL_ROW])
            batches = planner.batches(planner.matrix(arm)["include"])
        batches.append({"batch": len(batches), "include": planner.on_architecture(
            planner.matrix(arm), "arm64")["include"]})
    plan = dict(sha=sha, mode=mode, plan_attempt=plan_attempt, batches=batches, fixed=fixed,
                batch_ids=list(range(len(batches))))
    for batch in batches:
        problems = planner.batch_problems(planner.dispatch({"include": batch["include"], "fixed": []}))
        require(len(batch["include"]) <= planner.MATRIX_JOB_LIMIT and not problems, "invalid batch: %s" % problems)
    if mode == "qualify":
        validate_scope(plan, catalog)
    return plan


def plan_command(args):
    revision(args.sha, checkout=True)
    plan = build(args.sha, planner.load_catalog_document(args.sha), args.mode,
                 args.selectors.split(), args.repetitions, plan_attempt=int(os.getenv("GITHUB_RUN_ATTEMPT", "1")))
    if args.mode == "qualify":
        plan["windows"] = windows_rows(subprocess.check_output(["git", "show", args.sha + ":tools/windows_interop.py"]))
        platform_names(planner.CHECKS_WORKFLOW.read_text(encoding="utf-8"))
    content = json.dumps(plan, separators=(",", ":"))
    require(len(content.encode("utf-16-le")) + 1000 <= planner.PLAN_OUTPUT_LIMIT, "plan too large for job output")
    args.output.write_text(content + "\n")
    print("matrix=" + content)
    print("checks=" + json.dumps({"fixed": plan["fixed"]}))


def evaluate(plan, results, sha, mode, run, attempt):
    """Run the native verdict separately per batch, including previous attempts."""
    require(plan["sha"] == sha and plan["mode"] == mode, "plan identity mismatch")
    require(1 <= plan["plan_attempt"] <= attempt, "wrong plan attempt")
    found = collections.defaultdict(list)
    records, problems = native_verdict.read_results(results)
    for source, record in records:
        name = Path(source).relative_to(results).parts[0]
        match = re.fullmatch(r"scenario-(\d+)-(\d+)-(\d+)-(\d+)-(.+)", name)
        require(match is not None, "malformed scenario artifact")
        run_id, number, batch, index = map(int, match.groups()[:4])
        require(run_id == run and 1 <= number <= attempt and record.get("run_attempt") == number,
                "wrong run or attempt")
        if number < plan["plan_attempt"]:
            continue
        require(batch in plan["batch_ids"] and index < len(plan["batches"][batch]["include"]),
                "artifact outside the plan")
        job = plan["batches"][batch]["include"][index]
        require(match[5] == job["scenario"] == record["scenario"] and
                job.get("arch", "amd64") == record["planned_arch"], "wrong scenario or architecture")
        retry_path = Path(source).with_name("release-retry.json")
        if retry_path.exists() and record.get("accepted") is True:
            retry = json.loads(retry_path.read_text())
            require(mode == "qualify" and retry["passed_on_retry"] is True and
                    record["native_cleanup"] == "verified", "incomplete retry evidence")
        found[batch].append((source, record))
    for batch in plan["batches"]:
        key = batch["batch"]
        local = planner.dispatch({"include": batch["include"], "fixed": []})
        errors, summary = native_verdict.verdict(local, found[key], sha, run, attempt)
        print("Batch %d, repetition %s: %s" % (key, batch.get("repetition_id", "-"), summary))
        problems.extend(errors)
    require(plan["batches"] and not problems, "\n".join(problems) or "no batches")


def platform_names(text):
    """Read the actual runner and toolchain labels of the platform workflow."""
    names = set()
    for check in CHECKS:
        body = text.split("\n  " + check + ":\n", 1)[1]
        body = re.split(r"\n  [a-z][\w-]*:\n", body, maxsplit=1)[0]
        display = re.search(r"(?m)^    name: (.+)$", body)
        if check in ("unit", "fixture-tools"):
            systems = re.search(r"(?m)^        os: \[(.+)\]$", body)[1].split(", ")
            require(sorted(system.split("-")[0] for system in systems) == ["macos", "ubuntu", "windows"],
                    "platform OS matrix incomplete")
            if check == "unit":
                versions = re.search(r"(?m)^        go: \[(.+)\]$", body)[1].replace("'", "").split(", ")
                require(len(set(versions)) == 2, "unit toolchain matrix incomplete")
                names.update("unit (%s, %s)" % (system, go) for system in systems for go in versions)
            else:
                names.update(display[1].replace("${{ matrix.os }}", system) for system in systems)
        else:
            names.add(display[1] if display else check)
    return {"Platform / " + name for name in names}


def expected_names(plan, attempt, platform):
    return platform_names(platform) | {
        "Plan " + plan["sha"], "Qualification %s attempt %d" % (plan["sha"], attempt),
    } | {"Native (%d) / %s" % (batch["batch"], job["scenario"])
         for batch in plan["batches"] for job in batch["include"]}


class ServerError(Exception):
    pass


def api(path, data=None):
    command = ["gh", "api", "repos/%s/%s" % (REPOSITORY, path)]
    if data is not None:
        command += ["--input", "-"]
    result = subprocess.run(command, input=None if data is None else json.dumps(data),
                            capture_output=True, text=True, timeout=90)
    if result.returncode:
        if re.search(r"HTTP 5\d\d", result.stderr):
            raise ServerError(result.stderr)
        raise ValueError(result.stderr)
    return json.loads(result.stdout)


def jobs(get, path):
    # Restart pagination at page one when reducing the page size.
    for size in (100, 30, 10):
        page, found = 1, []
        try:
            while True:
                result = get("%s/jobs?per_page=%d&page=%d" % (path, size, page))
                found.extend(result["jobs"])
                if len(found) >= result["total_count"]:
                    require(len(found) == result["total_count"], "inconsistent jobs page")
                    return found
                require(result["jobs"], "truncated jobs page")
                page += 1
        except ServerError:
            if size == 10:
                raise


def verify(get, run, attempt, sha, names):
    path = "actions/runs/%d" % run
    info = get(path)
    require(attempt > 0 and info["id"] == run and info["run_attempt"] == attempt and
            info["path"] == WORKFLOW and info["event"] == "workflow_dispatch" and
            info["head_branch"] == "main" and info["display_title"] == "qualify " + sha and
            info["status"] == "completed" and info["conclusion"] == "success", "wrong or incomplete qualification")
    # head_sha identifies the trusted dispatcher. The checked-out candidate
    # is bound by the input in the run title, plan and aggregate job names.
    effective = {}
    for number in range(1, attempt + 1):
        seen = set()
        attempt_jobs = jobs(get, path + "/attempts/%d" % number)
        # A fresh plan replaces the dispatch. Only retries that reuse the
        # previous plan may inherit successes from that dispatch.
        if any(job["name"] == "Plan " + sha for job in attempt_jobs):
            effective.clear()
        for job in attempt_jobs:
            name = job["name"]
            require(job["run_id"] == run and job["run_attempt"] == number and
                    job["head_sha"] == info["head_sha"] and name not in seen, "ambiguous job " + name)
            seen.add(name)
            if name.startswith("Qualification ") and number != attempt:
                continue
            effective[name] = job
    require(set(effective) == names, "missing jobs %s, extra jobs %s" %
            (names - effective.keys(), effective.keys() - names))
    for name, job in effective.items():
        require(job["status"] == "completed" and job["conclusion"] == "success", "unaccepted job " + name)
    latest = get(path)
    identity = ("id", "run_attempt", "head_sha", "path", "event", "head_branch",
                "display_title", "status", "conclusion")
    require(all(latest[key] == info[key] for key in identity), "run changed during verification")
    return info["head_sha"]


def evidence(args):
    revision(args.sha)
    plan = build(args.sha, planner.load_catalog_document(args.sha), "qualify")
    names = expected_names(plan, args.attempt, planner.CHECKS_WORKFLOW.read_text(encoding="utf-8"))
    controller = verify(api, args.run, args.attempt, args.sha, names)
    print("Qualified %s in run %d attempt %d, controller %s, %d jobs" %
          (args.sha, args.run, args.attempt, controller, len(names)))


def report_recoveries(results, sha, run, attempt, request=api):
    """File one typed issue for each recovered job, including every failed parent.

    Never publish candidate-controlled logs. Only validated identifiers and
    a link to the original run leave the artifacts.
    """
    known = None
    for path in sorted(results.glob("*/release-retry.json")):
        report = json.loads(path.read_text())
        if report["passed_on_retry"] is not True:
            continue
        match = re.fullmatch(r"scenario-(\d+)-(\d+)-(\d+)-(\d+)-([a-z0-9._-]{1,160})", path.parent.name)
        require(match and int(match[1]) == run and 1 <= int(match[2]) <= attempt, "wrong recovery identity")
        artifact = "first-failure-" + "-".join(match.groups()[:4])
        title = "Release qualification: investigate " + artifact
        tests = ["%s/%s" % (suite, test) for suite, test in report["failed"]]
        require(tests and len(tests) <= 500 and all(re.fullmatch(
            r"(api|client|daemon)/Test[A-Za-z0-9_]{1,200}", item) for item in tests), "invalid failed parents")
        if known is None:
            known = {}
            page = 1
            while True:
                items = request("issues?state=all&creator=github-actions%%5Bbot%%5D&per_page=100&page=%d" % page)
                known.update({item["title"]: item for item in items})
                if len(items) < 100:
                    break
                page += 1
        issue = known.get(title)
        if issue is None:
            body = (
                "### Area\n\nFixture or native test\n\n"
                f"### Module version or commit\n\n`{sha}`\n\n"
                "### Ceph release and image\n\nUnknown. Check the preserved job record.\n\n"
                f"### Host platform or CI job\n\n[Run {run}, attempt {match[2]}]"
                f"(https://github.com/{REPOSITORY}/actions/runs/{run}/attempts/{match[2]}), "
                f"batch {match[3]}, job index {match[4]}.\n\n"
                f"### Minimal reproduction\n\nReplay row `{match[5]}` on the candidate above.\n\n"
                "### Expected behavior\n\nEvery selected parent passes on the first run.\n\n"
                "### Actual behavior\n\nThe first native run failed. Its only retry passed. "
                "The cause remains unresolved.\n\n"
                f"### Redacted evidence\n\nSee artifact `{artifact}` for these failed parents.\n\n"
                + "\n".join("- `%s`" % name for name in tests)
            )
            issue = request("issues", {"title": title, "body": body, "type": "Bug", "labels": ["area:ci"]})
        require((issue.get("type") or {}).get("name") == "Bug" and
                any(label["name"] == "area:ci" for label in issue["labels"]), "check issue type and area: " + title)
        print("Intermittent failure tracked in #%d" % issue["number"])


def verdict(args):
    plan = json.loads(args.plan.read_text())
    require(re.fullmatch("[a-f0-9]{40}", args.sha) and plan["sha"] == args.sha and
            plan["mode"] == args.mode, "wrong frozen plan")
    if args.mode == "qualify":
        report_recoveries(args.results, args.sha, args.run, args.attempt)
    else:
        print("Observations only. This run cannot qualify a candidate.")
    evaluate(plan, args.results, args.sha, args.mode, args.run, args.attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    for name, handler in (("plan", plan_command), ("evidence", evidence), ("verdict", verdict)):
        command = commands.add_parser(name)
        command.set_defaults(handler=handler)
        command.add_argument("--sha", required=True)
        if name != "evidence":
            command.add_argument("--mode", choices=["qualify", "replay", "rehearse"], required=True)
        if name == "plan":
            command.add_argument("--selectors", default="")
            command.add_argument("--repetitions", type=int, default=1)
            command.add_argument("--output", type=Path, required=True)
        else:
            command.add_argument("--run", type=int, required=True)
            command.add_argument("--attempt", type=int, required=True)
        if name == "verdict":
            command.add_argument("--plan", type=Path, required=True)
            command.add_argument("--results", type=Path, required=True)
    args = parser.parse_args()
    try:
        args.handler(args)
    except (ValueError, KeyError, OSError, ServerError, subprocess.SubprocessError, planner.PlanError) as error:
        sys.exit("release: %s" % error)


if __name__ == "__main__":
    main()
