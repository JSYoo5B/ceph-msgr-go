"""Persist a periodic run's first selection independently of Actions artifacts."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile

import scenario_history as history
import scenario_plan


def record(run, sha, data):
    # The planner emits one compact JSON line for the matrix job output.
    plan = json.loads(data)
    if (not isinstance(plan, dict) or scenario_plan.batch_problems(plan)
            or data != (json.dumps(plan, separators=(",", ":")) + "\n").encode()):
        raise ValueError("invalid periodic plan")
    return {"run": run, "sha": sha, "digest": hashlib.sha256(data).hexdigest(), "plan": plan}


def freeze(remote, run, sha, data):
    frozen = record(run, sha, data)

    def update(directory):
        path = directory / "plans" / f"{run}.json"
        path.parent.mkdir(exist_ok=True)
        if path.exists():
            if json.loads(path.read_bytes()) != frozen:
                raise ValueError("conflicting frozen plan")
        else:
            with path.open("x", encoding="utf-8") as out:
                print(json.dumps(frozen, separators=(",", ":")), file=out)
        files = [f"plans/{run}.json"]
        # A manual or deferred run can create the branch before any receipts.
        if not (directory / "summary.json").exists():
            history.ingest(directory, [], (run, 1))
            files.append("summary.json")
        return files

    history.append(remote, f"Freeze periodic run {run}", update)


def recover(remote, run, sha, expected=None):
    with tempfile.TemporaryDirectory() as directory:
        def git(*args):
            return subprocess.check_output(["git", "-c", "credential.helper=!gh auth git-credential", *args],
                                           cwd=directory, timeout=90)

        git("init", "-q")
        git("fetch", "-q", "--no-tags", "--depth=1", remote, history.REF)
        frozen = json.loads(git("show", f"FETCH_HEAD:plans/{run}.json"))
    data = (json.dumps(frozen["plan"], separators=(",", ":")) + "\n").encode()
    if frozen != record(run, sha, data) or (expected is not None and expected != frozen["digest"]):
        raise ValueError("frozen plan identity mismatch")
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["freeze", "recover"])
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    env = os.environ
    if env["GITHUB_REF"] != "refs/heads/main" or env["GITHUB_EVENT_NAME"] not in ("schedule", "workflow_dispatch"):
        raise ValueError("only periodic runs on main may use frozen plans")
    repo = env["GITHUB_REPOSITORY"]
    remote = f"{env['GITHUB_SERVER_URL']}/{repo}.git"
    run = int(env["GITHUB_RUN_ID"])
    sha = history.checked(history.SHA, env["GITHUB_SHA"])
    if args.command == "freeze":
        if env["GITHUB_RUN_ATTEMPT"] != "1":
            raise ValueError("only attempt one may freeze a plan")
        history.require_protection(repo)
        freeze(remote, run, sha, args.path.read_bytes())
    else:
        data = recover(remote, run, sha, env.get("EXPECTED_PLAN_DIGEST"))
        args.path.parent.mkdir(parents=True, exist_ok=True)
        args.path.write_bytes(data)


if __name__ == "__main__":
    main()
