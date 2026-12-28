"""Evaluate an exact publication push with read-only GitHub access."""
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import zipfile
import zlib

import candidate_check
import periodic
import promotion
import release
from release import fingerprint, require


class Unavailable(ValueError):
    """Evidence that reading again cannot recover, unlike a failed request."""


def archive(run, name, files, get):
    listing = get(f"actions/runs/{run}/artifacts?name={name}&per_page=100")
    if listing["total_count"] != 1:
        raise Unavailable("missing or duplicate evidence")
    artifact, = listing["artifacts"]
    if artifact["expired"] or artifact["name"] != name:
        raise Unavailable("expired evidence")
    blob = subprocess.check_output(["gh", "api", f"repos/{release.REPOSITORY}/actions/artifacts/{int(artifact['id'])}/zip"],
                                   timeout=90)
    require("sha256:" + hashlib.sha256(blob).hexdigest() == artifact["digest"], "artifact digest mismatch")
    try:
        with zipfile.ZipFile(io.BytesIO(blob)) as data:
            if sorted(data.namelist()) != sorted(files) or sum(f.file_size for f in data.infolist()) >= 16_000_000:
                raise Unavailable("unexpected evidence layout")
            return [json.loads(data.read(name)) for name in files]
    except (json.JSONDecodeError, UnicodeDecodeError, EOFError, RuntimeError, zipfile.BadZipFile, zlib.error) as error:
        raise Unavailable("unreadable evidence") from error


def successful(run, event, workflow=release.WORKFLOW):
    require(run["repository"]["full_name"] == release.REPOSITORY and run["path"] == workflow
            and run["event"] == event and run["status"] == "completed" and run["conclusion"] == "success",
            "unsuccessful or foreign run")


def validate(plan, receipt, rows, run, get):
    event = receipt["execution"]
    attempt = run["run_attempt"]
    require(receipt["version"] == 1 and receipt["repository"] == release.REPOSITORY
            and receipt["workflow"] == run["path"] and event["run_id"] == str(run["id"])
            and release.run_head(event) == run["head_sha"] and receipt["attempt"] == attempt
            and 1 <= receipt["plan_attempt"] <= attempt and event["mode"] == "qualify"
            and event["stage"] == "full" and event["event"] == run["event"]
            and receipt["coverage"] == plan["coverage_sha256"] and fingerprint(rows) == receipt["jobs_digest"],
            "receipt identity or digest mismatch")
    original = dict(plan, execution=event, sha=event["tested"], plan_attempt=receipt["plan_attempt"])
    require(receipt["plan_digest"] == fingerprint(original), "different planning evidence")
    release.verify_coverage(plan, release.coverage(plan, release.planner.CHECKS_WORKFLOW.read_text()))
    jobs = candidate_check.matrix_jobs(original, attempt, get)
    expected = promotion.executions(original, attempt, jobs, get)
    require(rows.keys() == expected.keys(), "incomplete evidence")
    native = release.native_jobs(plan)
    for name, fields in expected.items():
        row = rows[name]
        require(all(row.get(key) == value for key, value in fields.items())
                and fields.get("workflow_failure") == row.get("workflow_failure"), "job or execution mismatch")
        if name in native:
            batch, index, job = native[name]
            require(row["scenario"] == job["scenario"], "different scenario")
            if "workflow_failure" in fields:
                require(row["failure_evidence"]["native_cleanup"] in
                        ("verified", "leaked", "inconclusive", "unobserved"), "missing failure cleanup")
            require(row["native_cleanup"] == "verified" and row["image_id"] and row["go_version"]
                    and row["evidence_digest"] and row["planned_arch"] == job.get("arch", "amd64")
                    and row["image"] == release.native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"],
                    "incomplete native evidence")
            if any(key in row for key in ("failed", "passed_on_retry", "first_failure", "first_digests")):
                artifact = f"first-failure-{run['id']}-{row['attempt']}-{batch}-{index}"
                require(row["failed"] and row["passed_on_retry"] is True and row["first_failure"] == artifact
                        and len(row["first_digests"]) == 3, "retry evidence mismatch")
        else:
            check, = [c for c in plan["coverage"]["platform"].values() if name.removeprefix("Platform / ") in c["jobs"]]
            require(row["runner"] == check["runner"] and row["toolchains"] == check["toolchains"]
                    and row["cleanup"] == "job conclusion", "platform evidence mismatch")


def resolve(plan, get=release.api, download=archive, *, pinned=None):
    event = plan["execution"]
    require(event["event"] == "push" and event["stage"] == "full" and event["mode"] == "qualify",
            "not a publication push")
    sha, target = event["tested"], event["target"]
    actual = promotion.commit(get, sha)
    pulls = get(f"commits/{sha}/pulls?per_page=100")
    matches = [p for p in pulls if p["merged_at"] and p["merge_commit_sha"] == sha
               and p["base"]["ref"] == target and p["base"]["repo"]["full_name"] == release.REPOSITORY]
    require(len(pulls) < 100 and len(matches) == 1, "no unique merged PR")
    pr, = matches
    head = pr["head"]["sha"]
    require(actual["parents"] == [event["base"], head], "push parent mismatch")
    release.main_rules.classify_pr(target, pr["head"]["ref"], pr["head"]["repo"]["full_name"], [target])
    def matches_pr(run):
        match = periodic.candidate_run(run)
        return match and match.groups() == (target, str(pr["number"]), head)

    if pinned is None:
        # Bound discovery at push time. A miss costs a fresh matrix.
        runs = get("actions/workflows/release.yml/runs?event=pull_request&per_page=100")["workflow_runs"]
        candidates = [r for r in runs if matches_pr(r)]
        require(candidates, "no recent matching candidate")
        run = max(candidates, key=lambda r: r["id"])
    else:
        # The publication already selected a run. Its latest attempt
        # must still be the one whose digest the push verified.
        number = int(pinned["source"])
        run = get(f"actions/runs/{number}")
        require(run["id"] == number and run["run_attempt"] == pinned["attempt"] and matches_pr(run),
                "different promotion")
    successful(run, "pull_request")
    number, attempt = run["id"], run["run_attempt"]
    receipt, rows = download(number, f"promotion-{number}-{attempt}", ["receipt.json", "jobs.json"], get)
    source = receipt["execution"]
    require((source["pull"], source["target"], source["head"], source["base"]) ==
            (pr["number"], target, head, event["base"]), "different candidate")
    require(actual == promotion.commit(get, source["tested"]) ==
            dict(tree=receipt["tree"], parents=receipt["parents"]), "different tested merge")
    name = candidate_check.context(source)
    matching = [job for job in release.jobs(get, f"actions/runs/{number}/attempts/{attempt}") if job["name"] == name]
    require(len(matching) == 1 and matching[0]["conclusion"] == "success" and matching[0]["head_sha"] == head,
            "missing or ambiguous check")
    # A job and its check run share an ID.
    notes = [note["message"] for note in get(f"check-runs/{int(matching[0]['id'])}/annotations?per_page=100")
             if note["title"] == promotion.EVIDENCE]
    require(notes == [fingerprint(receipt)], "unverified receipt")
    validate(plan, receipt, rows, run, get)
    latest = get(f"actions/runs/{number}")
    successful(latest, "pull_request")
    require(latest["run_attempt"] == attempt and latest["id"] == number, "candidate changed")
    return receipt, rows


def decision(plan, lookup=resolve):
    try:
        receipt, _ = lookup(plan)
        return fingerprint(receipt), f"Equivalent promotion run {receipt['execution']['run_id']} attempt {receipt['attempt']}"
    except Exception as error:
        # API, transport and schema failures are all cache misses. Do not
        # copy exception text from untrusted JSON into the step summary.
        reason = str(error) if type(error) is ValueError and str(error) in (
            "different tested merge", "push parent mismatch", "no unique merged PR", "no recent matching candidate",
            "expired evidence", "receipt identity or digest mismatch", "unverified receipt") else type(error).__name__
        return "", "Full qualification required. " + reason


def main():
    root = Path(os.environ["RUNNER_TEMP"])
    if sys.argv[1:] == ["verify"]:
        plan = json.loads((root/"plan/plan.json").read_text())
        require(fingerprint(plan) == os.environ["PLAN_DIGEST"] and
                plan["execution"] == json.loads(os.environ["RELEASE_EXECUTION"]), "push changed")
        receipt, _ = resolve(plan)
        require(fingerprint(receipt) == os.environ["REUSE"], "reuse changed")
        promotion.save(root/"promotion", dict(execution=plan["execution"], reuse=fingerprint(receipt),
                       source=receipt["execution"]["run_id"], attempt=receipt["attempt"]), {})
        return
    plan = json.loads((root/"plan.json").read_text())
    digest, message = decision(plan)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
        print(message, file=out)
    print("reuse=" + digest)


if __name__ == "__main__":
    main()
