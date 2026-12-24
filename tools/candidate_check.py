"""Publish a target-specific check on the test merge from the trusted controller."""
import json
import os
from pathlib import Path
import subprocess
import sys

import periodic
import release
from release import require


def context(event):
    require(event["event"] == "workflow_run" and event["stage"] == "full"
            and event["mode"] == "qualify", "not a publication PR")
    return f"Release candidate validated ({event['target']})"


def identity(event, digest):
    return dict(name=context(event), head_sha=event["tested"],
                external_id=f"{event['run_id']}:{event['pull']}:{digest}")


def matrix_jobs(plan, attempt, get):
    event = plan["execution"]
    run = int(event["run_id"])
    path = f"actions/runs/{run}"
    info = get(path)
    require(info["id"] == run and info["path"] == release.WORKFLOW and info["event"] == event["event"]
            and info["head_sha"] == event["controller"] and info["run_attempt"] == attempt,
            "wrong controller or attempt")
    expected = release.expected_names(plan, attempt, release.planner.CHECKS_WORKFLOW.read_text())
    expected = {name for name in expected if name.startswith(("Native (", "Platform / "))}
    seen = {}
    for job in release.jobs(get, f"{path}/attempts/{attempt}"):
        name = job["name"]
        if not name.startswith(("Native", "Platform")):
            continue
        require(name not in seen and job["run_id"] == run and job["run_attempt"] == attempt
                and job["head_sha"] == event["controller"] and job["status"] == "completed"
                and job["conclusion"] == "success", "unaccepted job " + name)
        seen[name] = job
    require(expected == seen.keys(), "incomplete or unexpected qualification matrix")
    return seen


def obsolete(run, event):
    match = periodic.candidate_run(run)
    return bool(match and run["path"] == release.WORKFLOW and run["id"] < int(event["run_id"])
                and int(match[2]) == event["pull"] and match[3] != event["head"]
                and run["status"] in ("queued", "in_progress", "waiting", "pending", "requested"))


def cancel_previous(event):
    # Only the trusted live route can retire an earlier controller. In
    # particular a delayed signal or a rerun cannot evict a newer run.
    path = f"repos/{release.REPOSITORY}/actions"
    cancelled = set()
    for status in ("requested", "waiting", "pending", "queued", "in_progress"):
        url = f"{path}/workflows/release.yml/runs?event=workflow_run&status={status}"
        for run in periodic.pages(url, "workflow_runs"):
            # One attempt may move between status listings during this scan.
            key = (run["id"], run.get("run_attempt"))
            if key not in cancelled and obsolete(run, event):
                require(event == release.event_execution(), "superseded candidate")
                subprocess.run(["gh", "api", "-X", "POST", f"{path}/runs/{int(run['id'])}/cancel"],
                               check=True, stdout=subprocess.DEVNULL, timeout=30)
                cancelled.add(key)


def main(command):
    event = release.event_execution()
    digest = os.environ["PLAN_DIGEST"]
    require(digest and event == json.loads(os.environ["PLANNED_EVENT"]), "candidate changed")
    fields = identity(event, digest)
    if command == "open":
        run = event["run_id"]
        check = release.api("check-runs", dict(fields, status="in_progress",
                            details_url=f"https://github.com/{release.REPOSITORY}/actions/runs/{run}"))
        print("check_id=%d" % check["id"])
        try:
            cancel_previous(event)
        except (subprocess.SubprocessError, release.ServerError, ValueError) as error:
            print(f"::warning::Could not retire previous runs: {type(error).__name__}", file=sys.stderr)
        return
    check_id = int(os.environ["CHECK_ID"])
    path = f"check-runs/{check_id}"
    check = release.api(path)
    require(all(check[k] == v for k, v in fields.items()) and check["app"]["id"] == 15368,
            "wrong candidate check")
    success = command == "success"
    output = []
    if success:
        plan = json.loads((Path(os.environ["RUNNER_TEMP"]) / "plan/plan.json").read_text())
        require(release.fingerprint(plan) == digest and plan["execution"] == event, "wrong planning attempt")
        receipt = json.loads((Path(os.environ["RUNNER_TEMP"]) / "promotion/receipt.json").read_text())
        require(receipt["plan_digest"] == digest, "wrong receipt")
        output = ["-f", "output[title]=Promotion evidence", "-f", "output[summary]=" + release.fingerprint(receipt)]
        require(event == release.event_execution(), "superseded candidate")
    subprocess.run(["gh", "api", "--method", "PATCH", f"repos/{release.REPOSITORY}/{path}",
                    *output, "-f", "status=completed", "-f", "conclusion=" + ("success" if success else "failure")],
                   check=True, stdout=subprocess.DEVNULL, timeout=90)


if __name__ == "__main__":
    main(sys.argv[1])
