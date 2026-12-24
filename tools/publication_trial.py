"""Bounded observation on one temporary ref, isolated from release evidence."""
import json
import os
from pathlib import Path
import re
import sys

import promotion
import publication
import release
from release import fingerprint, require

TARGET = "rehearsal/qualification"
WORKFLOW = ".github/workflows/publication-trial.yml"
CHECK = "Rehearsal observation"


def route(env, payload, get):
    require(env["GITHUB_REPOSITORY"] == release.REPOSITORY, "wrong repository")
    event = env["GITHUB_EVENT_NAME"]
    if event == "push":
        require(env["GITHUB_REF_PROTECTED"] == "true" and payload["ref"] == "refs/heads/" + TARGET
                and not payload["deleted"] and payload["after"] == env["GITHUB_SHA"] == env["GITHUB_WORKFLOW_SHA"]
                and env["GITHUB_REF"] == payload["ref"], "wrong rehearsal push")
        sha = payload["after"]
        fields = dict(base=payload["before"])
    else:
        signal = payload["workflow_run"]
        match = re.fullmatch(r"(opened|reopened|synchronize|edited) rehearsal/qualification ([1-9][0-9]*)",
                             signal["display_title"])
        require(event == "workflow_run" and payload["action"] == "requested" and match
                and signal["path"] == ".github/workflows/pr-target.yml" and signal["event"] == "pull_request"
                and signal["repository"]["full_name"] == release.REPOSITORY
                and signal["head_repository"]["full_name"] == release.REPOSITORY, "wrong rehearsal event")
        identity = (int(match[2]), release.REPOSITORY, TARGET, release.REPOSITORY,
                    signal["head_branch"], signal["head_sha"])
        pr = release.current_merge(identity, get)
        sha = pr["merge_commit_sha"]
        fields = dict(signal_run=signal["id"], pull=pr["number"],
                      head=signal["head_sha"], base=get("git/ref/heads/" + TARGET)["object"]["sha"])
    revision = promotion.commit(get, sha)
    if event == "workflow_run":
        require(revision["parents"] == [fields["base"], fields["head"]], "stale trial merge")
    return dict(event=event, run=int(env["GITHUB_RUN_ID"]), tested=sha, target=TARGET, check=CHECK,
                controller=env["GITHUB_WORKFLOW_SHA"], **revision, **fields)


def observation(trial, get, download):
    pulls = get(f"commits/{trial['tested']}/pulls?per_page=100")
    require(len(pulls) == 1, "ambiguous trial")
    pr, = pulls
    head = pr["head"]["sha"]
    require(pr["merged_at"] and pr["merge_commit_sha"] == trial["tested"] and pr["base"]["ref"] == TARGET
            and trial["parents"] == [trial["base"], head], "different trial merge")
    runs = get("actions/workflows/publication-trial.yml/runs?event=workflow_run&per_page=100")["workflow_runs"]
    pattern = rf"Trial (opened|reopened|synchronize|edited) {TARGET} {pr['number']} {head}"
    run = max((r for r in runs if re.fullmatch(pattern, r["display_title"])), key=lambda r: r["id"])
    number, attempt = run["id"], run["run_attempt"]
    publication.successful(run, "workflow_run", WORKFLOW)
    jobs = release.jobs(get, f"actions/runs/{number}/attempts/{attempt}")
    check, = [job for job in jobs if job["name"] == CHECK]
    require(check["run_id"] == number and check["run_attempt"] == attempt and check["head_sha"] == run["head_sha"]
            and check["status"] == "completed" and check["conclusion"] == "success", "missing observation")
    data, = download(number, f"trial-{number}-{attempt}", ["trial.json"], get)
    require(data["run"] == number and data["attempt"] == attempt and data["check"] == CHECK
            and data["head"] == head and data["base"] == trial["base"] and not data["reuse"]
            and data["signal_run"] > 0 and data["pull"] == pr["number"]
            and data["event"] == "workflow_run" and data["target"] == TARGET
            and data["controller"] == run["head_sha"] and data["cleanup"] == "verified"
            and data["tree"] == trial["tree"] and data["parents"] == trial["parents"]
            and promotion.commit(get, data["tested"]) == dict(tree=trial["tree"], parents=trial["parents"]),
            "trial comparison failed")
    return data


def reuse(trial, scope, get, download, *, mismatch=False):
    if trial["event"] != "push":
        return "", ""
    data = observation(trial, get, download)
    reference = f"{data['run']}/{data['attempt']}/{fingerprint(data)}"
    control = ""
    if mismatch:
        require(data["scope"] == scope, "expected equivalent control")
        control = reference
        scope = fingerprint([scope, "controlled mismatch"])
    return (reference if data["scope"] == scope else ""), control


def main(command):
    env = os.environ
    trial = route(env, json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text()), release.api)
    attempt = int(env["GITHUB_RUN_ATTEMPT"])
    if command == "plan":
        plan = release.build(trial["tested"], release.planner.load_catalog_document(), "rehearse", plan_attempt=attempt)
    else:
        require(trial == json.loads(env["TRIAL"]), "trial changed")
        plan = json.loads(env["MATRIX"])
        require(plan == release.build(trial["tested"], release.planner.load_catalog_document(), "rehearse",
                                      plan_attempt=plan["plan_attempt"]), "different rehearsal matrix")
    scope = fingerprint([plan["batches"], release.native_env.IMAGE])
    mismatch = trial["event"] == "push" and env.get("FORCE_MISMATCH") == "true"
    try:
        source, control = reuse(trial, scope, release.api, publication.archive, mismatch=mismatch)
    except Exception as error:
        # Missing evidence cannot demonstrate the controlled mismatch.
        if mismatch:
            raise
        print("Rehearsal fallback", type(error).__name__, file=sys.stderr)
        source, control = "", ""
    if command == "plan":
        print("trial=" + release.canonical(trial).decode())
        print("matrix=" + release.canonical(plan).decode())
        print("sha=" + trial["tested"])
        print("reuse=" + source)
        print("control=" + control)
        return
    root = Path(env["RUNNER_TEMP"])
    require(control == env["CONTROL"], "mismatch control changed")
    if env["REUSE"]:
        require(env["NATIVE"] == "skipped" and source == env["REUSE"], "missing trial evidence")
    else:
        require(env["NATIVE"] == "success", "incomplete trial")
        plan["execution"] = dict(event="workflow_run")
        release.evaluate(plan, root/"results", trial["tested"], "rehearse", trial["run"], attempt)
    data = dict(trial, scope=scope, attempt=attempt, control=control, reuse=env["REUSE"], cleanup="verified")
    (root/"trial.json").write_bytes(release.canonical(data))
    print("Observation only", release.canonical(data).decode())


if __name__ == "__main__":
    main(sys.argv[1])
