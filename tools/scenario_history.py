#!/usr/bin/env python3
"""Collect scheduled native observations without changing the result gate.

The History job runs the publisher from the workflow commit. Only the
platform snapshot runs on a test runner. It keeps fixed fields, terminal
parents and hashes, never assertion text, diagnostics or a runner path.
"""
import argparse
from collections import defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

import scenario_plan

SCHEMA = "ceph-msgr-scenario-history/v1"
BRANCH = "scenario-history"
REF = "refs/heads/" + BRANCH
SHA = r"[0-9a-f]{40}"
DIGEST = r"[0-9a-f]{64}"
IMAGE = r"[a-z0-9./_:-]+@sha256:" + DIGEST
IMAGE_ID = "sha256:" + DIGEST
PROFILE = r"[a-zA-Z0-9_.-]{1,240}"
TEST = r"(api|daemon|client|fixture)/Test\w*"
UNKNOWN = "unobserved"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def checked(pattern, value):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError("unexpected field in scheduled native history")
    return value


def parents(observed):
    tests = {}
    for terminal in observed:
        name = checked(TEST, terminal["suite"] + "/" + terminal["test"])
        if name in tests:
            raise ValueError("duplicate terminal test")
        tests[name] = checked("PASS|FAIL|SKIP", terminal["result"])
    return tests


def windows_observations(directory):
    """Restrict test2json to the configured package and top-level tests."""
    import windows_interop as windows
    for path in directory.glob("run-*/fixtures.json"):
        for index, record in enumerate(json.loads(path.read_bytes())):
            profile, suites = windows.PROFILES[index]
            if record["row"] != profile:
                raise ValueError("unexpected Windows profile")
            observed = []
            hashes = {"fixtures": digest(record)}
            for suite, names, _ in suites:
                source = path.parent / ("fixture-%d" % (index + 1)) / (suite + "-tests.jsonl")
                if not source.is_file():
                    continue
                data = source.read_bytes()
                hashes[suite] = hashlib.sha256(data).hexdigest()
                for line in data.splitlines():
                    event = json.loads(line)
                    if event.get("Package") != windows.MODULE + "/" + windows.SUITE_PACKAGES[suite]:
                        raise ValueError("unexpected Windows package")
                    if event.get("Test") in names and event.get("Action") in ("pass", "fail", "skip"):
                        observed.append(dict(suite=suite, test=event["Test"], result=event["Action"].upper()))
            yield dict(scenarios=[profile], image=record.get("profile", {}).get("image", UNKNOWN),
                       image_id=record.get("image_id") or UNKNOWN, tests=parents(observed), inputs=hashes,
                       arch=record.get("profile", {}).get("architecture", UNKNOWN),
                       cleanup="verified" if record.get("cleanup_complete") else "inconclusive")


def race_observation(directory):
    import native_test_results
    manifest = directory / "ceph-diagnostics/fixture-manifest.json"
    profile = json.loads(manifest.read_bytes()) if manifest.is_file() else {}
    log = directory / "ceph-tests.log"
    data = log.read_bytes() if log.is_file() else b""
    gate = native_test_results.verify({"selector": "", "expected": []}, data.decode(errors="replace"))
    return dict(scenarios=["race"], image=profile.get("image", UNKNOWN),
                image_id=profile.get("image_id") or UNKNOWN, tests=parents(gate["observed"]),
                inputs={"manifest": digest(profile), "log": hashlib.sha256(data).hexdigest()},
                arch=profile.get("architecture", UNKNOWN), cleanup=UNKNOWN)


def platform(kind):
    root = Path(os.environ["RUNNER_TEMP"])
    if kind == "race":
        reports = [race_observation(root)]
    else:
        reports = list(windows_observations(root / "ceph-windows-diagnostics"))
    # A job that failed before creating a fixture still has a phase outcome.
    snapshot = dict(run_id=int(os.environ["GITHUB_RUN_ID"]), attempt=int(os.environ["GITHUB_RUN_ATTEMPT"]),
                    job=kind, commit=os.environ["TESTED_SHA"], go_version=os.getenv("GO_VERSION") or UNKNOWN,
                    result=os.environ["RESULT"], test_result=os.environ["TEST_RESULT"] or UNKNOWN,
                    reports=reports or [dict(scenarios=[kind], tests={}, inputs={}, image=UNKNOWN,
                                             image_id=UNKNOWN, arch=UNKNOWN, cleanup=UNKNOWN)])
    (root / "platform-history.json").write_text(canonical(snapshot) + "\n", encoding="utf-8")


def normalize(key, source, report, configuration, phases):
    """One execution key per catalog job (possibly a sequence) or platform fixture."""
    run, attempt, kind = key
    profiles = [checked(PROFILE, name) for name in report["scenarios"]]
    if not profiles:
        raise ValueError("no history profile")
    arch = checked("amd64|arm64|unobserved", report["arch"])
    image = checked(IMAGE + "|unobserved", report["image"])
    image_id = checked(IMAGE_ID + "|unobserved", report["image_id"])
    go = checked(r"(?:go)?[0-9]+\.[0-9]+\.[0-9]+|unobserved", report["go_version"])
    tests = {checked(TEST, k): checked("PASS|FAIL|SKIP", v) for k, v in report["tests"].items()}
    outcomes = {checked("[a-z_]+", k): checked(
        "success|failure|skipped|cancelled|unknown|unobserved|passed|failed|inconclusive|leaked|verified"
        "|partial|completed|missing|complete|incomplete|not_requested", v) for k, v in phases.items()}
    hashes = {checked("[a-z_]+", k): checked(DIGEST, v) for k, v in report["inputs"].items()}
    build = digest([source["tree"], kind, arch, go, configuration])
    identity = dict(profiles=profiles, kind=kind, arch=arch, image=image, image_id=image_id,
                    go=go, build=build, controller=source["controller"])
    comparable = UNKNOWN not in (arch, image, image_id, go) and report.get("matched", True)
    return dict(schema=SCHEMA, run_id=run, attempt=attempt, job=kind, profiles=profiles, source=source,
                identity=identity, config=digest(identity) if comparable else None, phases=outcomes,
                tests=tests, inputs=hashes)


def native_row(path, key, source, job):
    result = json.loads(path.read_bytes())
    if (result["run_id"], result["run_attempt"], result["commit"], result["controller_sha"],
        result["scenario"], result["scenarios"]) != (
            key[0], key[1], source["commit"], source["controller"], job["scenario"], scenario_plan.job_rows(job)):
        raise ValueError("scenario artifact does not match dispatch")
    fields = ("result", "test_result", "test_evidence", "native_cleanup", "evidence_result")
    phases = {name: result[name] for name in fields}
    for name, item in result["preparation"].items():
        phases["prepare_" + name] = item["conclusion"]
    gate = path.with_name("tests.json")
    hashes = {"result": digest(result)}
    tests = {}
    if gate.is_file():
        data = json.loads(gate.read_bytes())
        hashes["tests"] = digest(data)
        tests = parents(data["observed"])
    arch = result["runner_arch"]
    matched = (arch == job.get("arch", "amd64") == result["planned_arch"] == result["pulled_image_arch"]
               and result["architecture_check"] != "mismatched")
    report = dict(result, arch=arch, tests=tests, inputs=hashes, matched=matched)
    return normalize(key, source, report, job, phases)


def incoming(root, source, run, attempt, plan, *, prior=False):
    if scenario_plan.batch_problems(plan):
        raise ValueError("invalid history plan")
    for path in sorted(root.glob(f"scenario-{run}-{attempt}-*/result.json")):
        artifact = re.fullmatch(r"scenario-(\d+)-(\d+)-(\d+)-(\d+)-(.+)", path.parent.name)
        if not artifact or (int(artifact[1]), int(artifact[2])) != (run, attempt):
            raise ValueError("wrong history attempt")
        if prior and json.loads(path.read_bytes())["commit"] != source["commit"]:
            continue  # A full rerun can plan the default branch again at a different SHA.
        job = plan["batches"][int(artifact[3])]["include"][int(artifact[4])]
        if job["scenario"] != artifact[5]:
            raise ValueError("unexpected scenario artifact")
        yield native_row(path, (run, attempt, "native"), source, job)
    for path in sorted(root.glob(f"platform-history-{run}-{attempt}-*/platform-history.json")):
        artifact = re.fullmatch(f"platform-history-{run}-{attempt}-(race|windows-ceph)", path.parent.name)
        data = json.loads(path.read_bytes())
        if prior and data["commit"] != source["commit"]:
            continue
        if (not artifact or artifact[1] not in plan["fixed"] or data["commit"] != source["commit"]
                or (data["run_id"], data["attempt"], data["job"]) != (run, attempt, artifact[1])):
            raise ValueError("unexpected platform artifact")
        for report in data["reports"]:
            phases = dict(result=data["result"], test_result=data["test_result"], native_cleanup=report["cleanup"])
            yield normalize((run, attempt, artifact[1]), source, dict(report, go_version=data["go_version"]),
                            report["scenarios"], phases)


def classification(passed, failed, signatures):
    if passed + failed < 2:
        return "insufficient_samples"
    if not failed:
        return "confirmed_pass"
    if passed:
        return "suspected_intermittent"
    return "deterministic_failure" if len(signatures) == 1 else "confirmed_fail"


def order(row):
    return row["run_id"], row["attempt"]


def classify(rows, notify=()):
    """Fold in execution order. Only observed terminal PASS and FAIL count."""
    counts = defaultdict(int)
    groups = {}
    signatures = defaultdict(set)
    for row in sorted(rows, key=order):
        config = row["config"]
        announce = order(row) in notify
        label = f"attempt {row['attempt']} {row['job']} {row['profiles'][0]}"
        failed = tuple(sorted(k for k, v in row["tests"].items() if v == "FAIL"))
        excluded = row["phases"]["result"] == "cancelled" or row["phases"]["test_result"] in (
            "skipped", "cancelled", "unknown", UNKNOWN)
        # A partial sequence may never have started its last profile.
        if (row["job"] == "native" and not excluded and row["phases"].get("test_evidence") == "completed"
                and any(value in ("PASS", "FAIL") for value in row["tests"].values())):
            for profile in row["profiles"]:
                counts[profile] += 1
        for name, outcome in row["tests"].items():
            if outcome == "SKIP":
                continue
            if not config or excluded:
                if announce and outcome == "FAIL":
                    print(f"::notice title=Native history::{label} {name}: no comparable observation")
                continue
            group = groups.setdefault(config, {"identity": row["identity"], "tests": {}})
            stats = group["tests"].setdefault(name, {"passed": 0, "failed": 0})
            if announce and outcome == "FAIL":
                count = stats["passed"] + stats["failed"]
                print(f"::notice title=Native history::{label} {name} "
                      f"failed {stats['failed']}/{count} earlier same-config attempts that ran it")
            if outcome == "FAIL":
                stats.setdefault("first_failure", order(row))
                signatures[config, name].add(failed)
                stats["failed"] += 1
            else:
                stats["passed"] += 1
            stats["classification"] = classification(stats["passed"], stats["failed"], signatures[config, name])
    return {"schema": SCHEMA, "configs": groups, "periodic_counts": counts}


def ingest(directory, rows, current):
    """One immutable file per run attempt. Never replace a differing row."""
    folder = directory / "runs"
    folder.mkdir(exist_ok=True)
    indexed = {}
    for path in sorted(folder.glob("*.json")):
        for row in json.loads(path.read_bytes()):
            if row["schema"] != SCHEMA or path.name != "%d-%d.json" % order(row):
                raise ValueError("history identity mismatch")
            key = (*order(row), row["job"], row["profiles"][0])
            if key in indexed:
                raise ValueError("duplicate stored history key")
            indexed[key] = row
    additions = defaultdict(dict)
    for row in rows:
        if row["run_id"] != current[0] or not 1 <= row["attempt"] <= current[1]:
            raise ValueError("wrong incoming history attempt")
        key = (*order(row), row["job"], row["profiles"][0])
        if key in indexed and indexed[key] != row:
            raise ValueError("conflicting history key")
        if key not in indexed:
            indexed[key] = additions[order(row)][key] = row
    for execution, batch in additions.items():
        path = folder / ("%d-%d.json" % execution)
        # A completed attempt file is immutable, including its set of jobs.
        with path.open("x", encoding="utf-8") as out:
            print(canonical([batch[key] for key in sorted(batch)]), file=out)
    # A writer-only retry may add failures from earlier attempts. Use
    # their original position in the history for both notices and counts.
    summary = classify(indexed.values(), notify=additions)
    (directory / "summary.json").write_text(canonical(summary) + "\n", encoding="utf-8")


def publish(remote, rows, current):
    """Start without parents or fast-forward the history tip. Re-read after a race."""
    if not rows:
        raise ValueError("no scheduled native receipts")

    def update(directory):
        ingest(directory, rows, current)
        return sorted({"runs/%d-%d.json" % order(row) for row in rows}) + ["summary.json"]

    append(remote, "Record scheduled native run %d attempt %d" % current, update)


def append(remote, message, update):
    """Apply an idempotent data-only update to the latest protected tip."""
    for retry in range(3):
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)

            def git(*args, check=True):
                return subprocess.run(
                    ["git", "-c", "credential.helper=!gh auth git-credential", *args],
                    cwd=directory, text=True, stdout=subprocess.PIPE, check=check, timeout=90)

            git("init", "-q", "-b", BRANCH)
            git("remote", "add", "origin", remote)
            probe = git("ls-remote", "--exit-code", "origin", REF, check=False)
            if probe.returncode == 0:
                git("fetch", "-q", "--depth=1", "origin", REF)
                # Never check out source files or symlinks from the history branch.
                tree = git("ls-tree", "-r", "FETCH_HEAD").stdout.splitlines()
                if not tree or not all(re.fullmatch(
                        r"100644 blob [0-9a-f]{40}\t(summary\.json|plans/[0-9]+\.json|runs/[0-9]+-[0-9]+\.json)", line)
                        for line in tree):
                    raise ValueError("unexpected history tree")
                git("checkout", "-q", "--detach", "FETCH_HEAD")
            elif probe.returncode != 2:
                probe.check_returncode()
            git("add", "--", *update(directory))
            if git("diff", "--cached", "--quiet", check=False).returncode == 0:
                return
            git("-c", "user.name=github-actions[bot]", "-c",
                "user.email=41898282+github-actions[bot]@users.noreply.github.com",
                "commit", "-q", "-m", message)
            pushed = git("push", "-q", "origin", "HEAD:" + REF, check=False)
            if not pushed.returncode:
                return
            if retry == 2:
                pushed.check_returncode()
            time.sleep(2 ** retry)


def require_periodic_source(env, *, allow_manual=False):
    branch = env.get("PERIODIC_DEFAULT_BRANCH")
    event = env["GITHUB_EVENT_NAME"]
    if event != "schedule" and not (allow_manual and event == "workflow_dispatch"):
        raise ValueError("only the scheduled run may publish observations")
    if branch not in ("main", "develop") or env["GITHUB_REF"] != f"refs/heads/{branch}":
        raise ValueError("periodic source must match the designated default branch")


def require_protection(repo):
    # Reruns retain their original event. Recheck the live default before writing.
    branch = subprocess.check_output(["gh", "api", f"repos/{repo}", "--jq", ".default_branch"],
                                     text=True, timeout=60).strip()
    if branch != os.environ["PERIODIC_DEFAULT_BRANCH"]:
        raise ValueError("periodic source is no longer the default branch")

    # The effective rules endpoint also evaluates a branch before it exists.
    rules = subprocess.check_output(["gh", "api", f"repos/{repo}/rules/branches/{BRANCH}",
                                     "--paginate", "--jq", ".[].type"], text=True, timeout=60)
    if not {"deletion", "non_fast_forward"} <= set(rules.splitlines()):
        raise ValueError("enable the scenario-history ruleset before publishing")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["race", "windows-ceph", "publish"])
    args = parser.parse_args()
    if args.command != "publish":
        platform(args.command)
        return
    env = os.environ
    require_periodic_source(env)
    if env["TESTED_SHA"] != env["GITHUB_SHA"] or env["CONTROLLER_SHA"] != env["GITHUB_SHA"]:
        raise ValueError("scheduled history must describe the workflow revision")
    repo = env["GITHUB_REPOSITORY"]
    require_protection(repo)
    source = {"tree": checked(SHA, env["TESTED_TREE"]), "commit": checked(SHA, env["TESTED_SHA"]),
              "controller": checked(SHA, env["CONTROLLER_SHA"])}
    current = int(env["GITHUB_RUN_ID"]), int(env["GITHUB_RUN_ATTEMPT"])
    root = Path(env["RUNNER_TEMP"])
    plan = json.loads((root / "history-plan/native-plan.json").read_bytes())
    # A failed-jobs rerun may retry just the writer. Recover receipts it
    # missed on earlier attempts, without counting them as fresh outcomes.
    rows = [row for attempt in range(1, current[1] + 1)
            for row in incoming(root / "history-results", source, current[0], attempt, plan,
                                prior=attempt < current[1])]
    publish(f"{env['GITHUB_SERVER_URL']}/{repo}.git", rows, current)


if __name__ == "__main__":
    main()
