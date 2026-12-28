"""Select scheduled coverage from history and defer to the release workflow."""
import argparse
import json
import os
import random
import re
import subprocess
import sys
import tempfile

LIMIT = 21  # Four waves at six parallel jobs before fixture sharing.


def sample(ids, counts, rng):
    """Reserve two fifths for the least observed cells, breaking ties randomly."""
    pool = list(ids)
    if not pool:
        raise ValueError("empty periodic population")
    rng.shuffle(pool)
    size = min(len(pool), LIMIT)
    rare = sorted(pool, key=lambda name: counts.get(name, 0))[:size * 2 // 5]
    chosen = set(rare)
    return rare + [name for name in pool if name not in chosen][:size - len(rare)]


def counters(remote):
    import scenario_history as history

    with tempfile.TemporaryDirectory() as directory:
        return read_counts(remote, directory, history)


def read_counts(remote, directory, history):
    def git(*args, check=True):
        return subprocess.run(["git", "-c", "credential.helper=!gh auth git-credential", *args],
                              cwd=directory, stdout=subprocess.PIPE, check=check, timeout=90)

    git("init", "-q")
    probe = git("ls-remote", "--exit-code", remote, history.REF, check=False)
    if probe.returncode == 2:
        return {}  # The first scheduled writer creates the orphan branch.
    probe.check_returncode()
    git("fetch", "--no-tags", "--depth=1", remote, history.REF)
    summary = json.loads(git("show", "FETCH_HEAD:summary.json").stdout)
    if summary["schema"] != history.SCHEMA:
        raise ValueError("unexpected history schema")
    if "periodic_counts" not in summary:
        # The previous writer published classifications alone.
        paths = git("ls-tree", "-r", "--name-only", "FETCH_HEAD", "runs/").stdout.decode().splitlines()
        rows = (row for path in paths for row in json.loads(git("show", "FETCH_HEAD:" + path).stdout))
        return history.classify(rows)["periodic_counts"]
    counts = summary["periodic_counts"]
    if not isinstance(counts, dict) or any(type(n) is not int or n < 0 for n in counts.values()):
        raise ValueError("invalid periodic counts")
    return counts


def pages(url, key):
    page = 1
    while True:
        rows = json.loads(subprocess.check_output(
            ["gh", "api", f"{url}&per_page=100&page={page}"], timeout=30))[key]
        yield from rows
        if len(rows) < 100:
            break
        page += 1


def candidate_run(run):
    # Runs before the matrix moved to the PR have the event workflow_run.
    if run["event"] in ("pull_request", "workflow_run"):
        return re.fullmatch(r"candidate (?:opened|reopened|synchronize|edited) (main|support/0\.[0-9]+) "
                            r"([1-9][0-9]*) ([a-f0-9]{40})", run.get("display_title", ""))


def release_active(repo):
    # Query by status, including retries of old dispatches. Check queued first
    # so a transition to in_progress cannot slip between the two queries.
    actions = f"repos/{repo}/actions"
    for status in ("requested", "waiting", "pending", "queued", "in_progress"):
        url = f"{actions}/workflows/release.yml/runs?status={status}"
        for run in pages(url, "workflow_runs"):
            if run.get("status") == "completed":
                continue
            if (run["event"] == "workflow_dispatch" or candidate_run(run) or
                    (run["event"] == "push" and re.fullmatch(r"publication [a-f0-9]{40}", run.get("display_title", "")))):
                return True
            # A queued rerun can have no current jobs yet. For controllers
            # without queue markers, include matrix evidence from prior attempts.
            selection = "all" if run.get("run_attempt", 1) > 1 else "latest"
            jobs = f"{actions}/runs/{run['id']}/jobs?filter={selection}"
            if any(job["conclusion"] != "skipped" and job["name"].startswith(("Native (", "Platform / "))
                   for job in pages(jobs, "jobs")):
                return True
    return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["sample", "gate", "guard", "count"])
    command = parser.parse_args().command
    if command in ("gate", "guard"):
        if release_active(os.environ["GITHUB_REPOSITORY"]):
            if command == "guard":
                sys.exit("Release workflow became active. Retry this frozen plan after it completes.")
            print("::notice::Deferring scheduled coverage to the release workflow")
            if os.getenv("GITHUB_STEP_SUMMARY"):
                with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
                    print("Deferred frozen sample. No coverage verdict or history. Rerun all jobs.", file=summary)
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as out:
                print("deferred=true", file=out)
        return

    import scenario_plan as plan
    if command == "count":
        document = json.load(sys.stdin)
        print(sum(len(plan.job_rows(job)) for job in plan.dispatched_jobs(document)) + len(document["fixed"]))
        return

    env = os.environ
    counts = counters(f"{env['GITHUB_SERVER_URL']}/{env['GITHUB_REPOSITORY']}.git")
    entries, _ = plan.select(plan.load_catalog(), ["all"])
    selected = sample([entry["id"] for entry in entries], counts, random.Random(env["GITHUB_RUN_ID"]))
    for name in selected:
        print(name)


if __name__ == "__main__":
    main()
