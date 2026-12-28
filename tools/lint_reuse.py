"""Reuse a develop push's lint result in the promotion PR of the same tree.

The push always lints and records what it checked. The promotion looks up
that push run and its lint jobs share the push jobs' concurrency groups, so
they wait without holding a runner. Every doubt about the evidence leads to
an independent lint in the same job, never to a pass.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time

import promotion
import publication
import release
from release import require

# These commands read the version of the installed Go and list nothing.
# tools/test_workflow_toolchains.py requires a setup-go step before them.
GO_LISTING = (("locate", "record"), (".",))

WORKFLOW = ".github/workflows/code.yml"
SOURCE = "develop"
MODULES = (".", "integration/fixture", "tools/quality")
# The push's plan precedes its lint jobs by about ten seconds.
LOCATE_SECONDS, SETTLE_SECONDS, POLL_SECONDS = 120, 15, 5


def check(module):
    return f"Lint ({module})"


def promoted(payload):
    """The head of a promotion PR, the only event that may reuse a result."""
    pr = payload["pull_request"]
    require(pr["base"]["repo"]["full_name"] == release.REPOSITORY and release.main_rules.classify_pr(
        pr["base"]["ref"], pr["head"]["ref"], pr["head"]["repo"]["full_name"], []) == "promotion", "not a promotion")
    return release.full_sha(pr["head"]["sha"])


def require_source(run, head):
    require(run["path"] == WORKFLOW and run["event"] == "push" and run["head_branch"] == SOURCE
            and run["head_sha"] == head and run["repository"]["full_name"] == release.REPOSITORY
            and run["head_repository"]["full_name"] == release.REPOSITORY, "foreign source run")


def locate(payload, tested, get=release.api, clock=time.monotonic, sleep=time.sleep):
    """Return the push run once its lint jobs exist and hold their groups."""
    head = promoted(payload)
    require(promotion.commit(get, head)["tree"] == promotion.commit(get, tested)["tree"], "different merge tree")
    deadline = clock() + LOCATE_SECONDS
    while True:
        runs = get(f"actions/workflows/code.yml/runs?event=push&branch={SOURCE}&head_sha={head}&per_page=100")
        found = runs["workflow_runs"]
        require(len(found) <= 1, "ambiguous source run")
        if found:
            run, = found
            require_source(run, head)
            jobs = release.jobs(get, f"actions/runs/{run['id']}/attempts/{run['run_attempt']}")
            if {check(module) for module in MODULES} <= {job["name"] for job in jobs}:
                return run["id"]
            require(run["status"] != "completed", "source run has no lint jobs")
        require(clock() < deadline, "no source lint in time")
        sleep(POLL_SECONDS)


def identity(run, attempt, module, commit, tree, go):
    return dict(version=1, repository=release.REPOSITORY, workflow=WORKFLOW, run=int(run), attempt=int(attempt),
                check=check(module), commit=commit, tree=tree, go=go)


def verify(payload, tree, go, run, module, get=release.api, download=publication.archive,
           clock=time.monotonic, sleep=time.sleep):
    """Return the source receipt and job ID, or raise if they prove nothing."""
    head = promoted(payload)
    path = f"actions/runs/{int(run)}"
    deadline = clock() + SETTLE_SECONDS
    while True:
        info = get(path)
        require(info["id"] == int(run), "wrong source run")
        require_source(info, head)
        attempt = info["run_attempt"]
        matches = [job for job in release.jobs(get, f"{path}/attempts/{attempt}") if job["name"] == check(module)]
        require(len(matches) == 1, "missing or ambiguous source job")
        job, = matches
        require(job["run_id"] == int(run) and job["run_attempt"] == attempt and job["head_sha"] == head,
                "foreign source job")
        # The API can trail the release of the concurrency group.
        if job["status"] == "completed" or clock() >= deadline:
            break
        sleep(POLL_SECONDS)
    require(job["status"] == "completed" and job["conclusion"] == "success", "source lint did not succeed")
    require([step["conclusion"] for step in job["steps"] if step["name"] == "Lint module"] == ["success"],
            "source job did not lint")
    # A job carried into a later attempt keeps its first attempt's receipt.
    # Reject it: the listing alone cannot tell which attempt produced it.
    _, receipt = download(int(run), f"lint-{MODULES.index(module)}", ["lint.json", "receipt.json"], get)
    require(go and receipt == identity(run, attempt, module, head, tree, go), "different lint inputs")
    require(get(path)["run_attempt"] == attempt, "source run restarted")
    return receipt, job["id"]


def git(revision):
    return subprocess.check_output(["git", "rev-parse", "--verify", revision], text=True).strip()


def toolchain():
    return subprocess.check_output(["go", "version"], text=True).strip()


def save(receipt):
    (Path(os.environ["RUNNER_TEMP"]) / "receipt.json").write_bytes(release.canonical(receipt))


def lookup(operation):
    """A failed lookup of any kind leaves the check to run by itself."""
    try:
        return operation()
    except Exception as error:
        reason = str(error) if type(error) is ValueError else type(error).__name__
        print("Lint independently: " + " ".join(reason.split()))
        return None


def output(**values):
    with open(os.environ["GITHUB_OUTPUT"], "a") as file:
        for name, value in values.items():
            file.write(f"{name}={value}\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("locate")
    for name in ("record", "verify"):
        command = commands.add_parser(name)
        command.add_argument("module", choices=MODULES)
        if name == "verify":
            command.add_argument("--run", type=int, required=True)
            command.add_argument("--go", required=True)
    args = parser.parse_args()
    if args.command == "record":
        save(identity(os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"], args.module,
                      git("HEAD"), git("HEAD^{tree}"), toolchain()))
        return
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    if args.command == "locate":
        run = lookup(lambda: locate(payload, os.environ["GITHUB_SHA"]))
        if run:
            print(f"Source run {run}")
            output(run=run, go=toolchain())
        return
    found = lookup(lambda: verify(payload, git("HEAD^{tree}"), args.go, args.run, args.module))
    if not found:
        return
    receipt, job = found
    save(dict(reused=receipt, job=job))
    link = f"https://github.com/{release.REPOSITORY}/actions/runs/{receipt['run']}/attempts/{receipt['attempt']}"
    text = f"{receipt['check']} reuses run {receipt['run']} attempt {receipt['attempt']} job {job}, tree {receipt['tree']}"
    print(f"::notice title=Reused lint result::{text}. {link}")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as file:
        file.write(f"[{text}]({link})\n")
    output(reused="true")


if __name__ == "__main__":
    main()
