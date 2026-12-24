"""Compact evidence for a tested publication merge. Never archive raw runner output."""
import hashlib
import json
import os
from pathlib import Path
import re

import candidate_check
import release
from release import fingerprint, require


def commit(get, sha):
    data = get("git/commits/" + release.full_sha(sha))
    require(data["sha"] == sha, "wrong commit")
    return dict(tree=release.full_sha(data["tree"]["sha"]),
                parents=[release.full_sha(item["sha"]) for item in data["parents"]])


def executions(plan, attempt, jobs, get):
    # The latest jobs listing reissues carried jobs with new IDs but
    # retains their start times. Recover the execution window separately.
    run = plan["execution"]["run_id"]
    starts = {}
    for index in range(plan["plan_attempt"], attempt + 1):
        info = get(f"actions/runs/{run}/attempts/{index}")
        require(info["run_attempt"] == index and info["id"] == int(run), "wrong attempt")
        starts[index] = info["run_started_at"]
    require(list(starts.values()) == sorted(set(starts.values())), "ambiguous attempt windows")
    evidence = {}
    for name, job in jobs.items():
        index = max((n for n, start in starts.items() if start <= job["started_at"]), default=0)
        require(index and job["started_at"] <= job["completed_at"]
                and (index == attempt or job["completed_at"] < starts[index+1]), "job outside plan")
        evidence[name] = dict(id=job["id"], attempt=index, verdict=job["conclusion"])
    return evidence


def native(folder, evidence, event, job, index):
    compact = json.loads((evidence/"qualification-record.json").read_text())
    hashes = compact["sha256"]
    for key in ("result.json", "tests.json", "cleanup-inventory.json", "release-retry.json"):
        path = folder/key
        if key == "release-retry.json" and "retry" not in compact and not path.exists():
            continue
        name = key if key == "release-retry.json" else "scenario-result/" + key
        require(hashlib.sha256(path.read_bytes()).hexdigest() == hashes[name], "different native artifact")
    tests = json.loads((folder/"tests.json").read_text())
    require(tests["passed"] is True, "failed parent gate")
    record = json.loads((folder/"result.json").read_text())
    inventory = json.loads((folder/"cleanup-inventory.json").read_text())
    require(record == compact["result"] and record["run_attempt"] == index and record["controller_sha"] == event["controller"]
            and record["native_cleanup"] == inventory["verdict"] == "verified"
            and record["accepted"] is True and record["test_result"] == "passed"
            and record["image"] == release.native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"]
            and re.fullmatch(r"sha256:[a-f0-9]{64}", record["image_id"])
            and re.fullmatch(r"(?:go)?1\.\d+\.\d+", record["go_version"]), "invalid runtime evidence")
    details = {key: record[key] for key in ("image", "image_id", "go_version", "native_cleanup", "planned_arch")}
    details["evidence_digest"] = fingerprint(compact)
    retry = folder/"release-retry.json"
    if retry.exists():
        report = json.loads(retry.read_text())
        failed = report["failed"]
        details["first_digests"] = {name: hashes["first-failure/" + name]
                                    for name in ("native-tests.json", "cleanup-inventory.json", "ceph-tests.log")}
        require(all(re.fullmatch(r"[a-f0-9]{64}", value) for value in details["first_digests"].values())
                and report == compact["retry"] and sorted(failed) == sorted(tests["expected"])
                and report["passed_on_retry"] is True and failed and len(failed) <= 500 and all(
            suite in ("api", "client", "daemon") and re.fullmatch(r"Test[A-Za-z0-9_]{1,200}", test)
            for suite, test in failed), "invalid retry")
        details.update(failed=failed, passed_on_retry=True,
                       first_failure="first-failure-" + "-".join(folder.name.split("-")[1:5]))
    return details


def record(plan, attempt, root, get):
    event = plan["execution"]
    revision = commit(get, event["tested"])
    if event["event"] == "workflow_run":
        require(revision["parents"] == [event["base"], event["head"]], "wrong merge parents")
    jobs = candidate_check.matrix_jobs(plan, attempt, get)
    rows = executions(plan, attempt, jobs, get)
    for batch in plan["batches"]:
        for i, job in enumerate(batch["include"]):
            number, name = batch["batch"], job["scenario"]
            row = rows[f"Native ({number}) / {name}"]
            index = row["attempt"]
            folder = root / f"scenario-{event['run_id']}-{index}-{number}-{i}-{name}"
            evidence = root.parent/"records"/f"native-qualification-{event['run_id']}-{index}-{number}-{i}"
            row.update(native(folder, evidence, event, job, index))
    for group, check in plan["coverage"]["platform"].items():
        for name in check["jobs"]:
            row = rows["Platform / " + name]
            row.update(toolchains=check["toolchains"], runner=check["runner"], cleanup="job conclusion")
            if group in ("race", "windows-ceph"):
                row["image"] = plan["runtime_images"]["windows"]
    receipt = dict(version=1, repository=release.REPOSITORY, workflow=release.WORKFLOW, execution=event,
                   attempt=attempt, plan_attempt=plan["plan_attempt"], plan_digest=fingerprint(plan),
                   coverage=plan["coverage_sha256"], jobs_digest=fingerprint(rows), **revision)
    return receipt, rows


def save(directory, receipt, rows):
    directory.mkdir()
    for name, data in (("receipt", receipt), ("jobs", rows)):
        (directory / (name + ".json")).write_bytes(release.canonical(data))


if __name__ == "__main__":
    root = Path(os.environ["RUNNER_TEMP"])
    plan = json.loads((root/"plan/plan.json").read_text())
    require(fingerprint(plan) == os.environ["PLAN_DIGEST"], "wrong plan")
    save(root/"promotion", *record(plan, int(os.environ["GITHUB_RUN_ATTEMPT"]), root/"results", release.api))
