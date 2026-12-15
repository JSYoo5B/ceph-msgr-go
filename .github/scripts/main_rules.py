"""Read-only verification of the effective rules on main and rollout readiness."""
import argparse
import difflib
import json
from pathlib import Path
import subprocess
import sys

DEFINITION = Path(__file__).resolve().parents[1] / "rulesets/main.json"
REPO = "repos/JSYoo5B/ceph-msgr-go/"


def pages(path):
    data = subprocess.check_output(["gh", "api", REPO + path, "--paginate", "--slurp"], text=True)
    return json.loads(data)


def normalized(rules):
    # rules/branches/main includes source identity; compare enforcement, not IDs.
    result = []
    for rule in rules:
        item = {"type": rule["type"]}
        if "parameters" in rule:
            params = item["parameters"] = dict(rule["parameters"])
            if "required_status_checks" in params:
                params["required_status_checks"] = sorted(params["required_status_checks"], key=lambda c: c["context"])
        result.append(item)
    return json.dumps(sorted(result, key=lambda r: r["type"]), indent=2, sort_keys=True).splitlines()


def checks(rules):
    return {c["context"] for rule in rules if rule["type"] == "required_status_checks"
            for c in rule["parameters"]["required_status_checks"]}


REQUESTED = "Required requested CI"


def requested_status(sha):
    # GitHub lists statuses newest first. A newer publisher supersedes an
    # earlier bot record. The state itself belongs to pre-merge review.
    for page in pages(f"commits/{sha}/statuses?per_page=100"):
        for status in page:
            if status["context"].casefold() == REQUESTED.casefold():
                if (status.get("creator") or {}).get("login") == "github-actions[bot]":
                    return status
                return None
    return None


def workflow(name):
    if name == "Native baseline":
        return ".github/workflows/native-baseline.yml"
    if name in ("Build, lint and unit tests", "Fixture build and unit checks without a cluster"):
        return ".github/workflows/ci.yml"
    if name == "Quality tooling tests" or name.startswith(("Lint (", "Vulnerabilities (")):
        return ".github/workflows/code.yml"
    return None


def delivery(pr, expected):
    """Check PR jobs and the shared head status through their respective APIs."""
    sha = pr["head"]["sha"]
    sources = {name: workflow(name) for name in expected if name != REQUESTED}
    runs = {}
    for page in pages(f"actions/runs?event=pull_request&head_sha={sha}&per_page=100"):
        for run in page["workflow_runs"]:
            if run["head_sha"] != sha or run["event"] != "pull_request":
                continue
            if run["path"] not in sources.values():
                continue
            if any(link["number"] == pr["number"] and link["base"]["ref"] == pr["base"]["ref"]
                   for link in run["pull_requests"]):
                key = run["path"]
                if key not in runs or run["id"] > runs[key]["id"]:
                    runs[key] = run
    seen = {}
    for run in runs.values():
        for page in pages(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"):
            for job in page["jobs"]:
                name = job["name"]
                if sources.get(name) == run["path"]:
                    result = job["conclusion"] or job["status"]
                    seen[name] = f"run {run['id']} attempt {run['run_attempt']} job {job['id']} {result}"
    if REQUESTED in expected:
        status = requested_status(sha)
        if status:
            seen[REQUESTED] = f"status {status['id']} {status['state']} {status.get('description') or ''}"
    return seen


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["verify", "ready"])
    args = parser.parse_args()
    rules = json.loads(DEFINITION.read_text())["rules"]
    if args.command == "verify":
        live = [r for page in pages("rules/branches/main") for r in page]
        diff = list(difflib.unified_diff(normalized(rules), normalized(live), "main.json", "rules/branches/main", lineterm=""))
        if diff:
            print("\n".join(diff))
            return 1
        print("Effective rules match main.json")
        return 0
    prs = [pr for page in pages("pulls?state=open&per_page=100") for pr in page]
    failures = 0
    expected = checks(rules)
    for pr in prs:
        evidence = delivery(pr, expected)
        gaps = expected - evidence.keys()
        source = "Dependabot " if pr["user"]["login"] == "dependabot[bot]" else ""
        summary = "missing " + ", ".join(sorted(gaps)) if gaps else "contexts present"
        print(f"{source}PR {pr['number']} {pr['head']['sha']}: {summary}")
        for name, detail in sorted(evidence.items()):
            print(f"  {name}: {detail}")
        failures += bool(gaps)
    if not prs:
        print("No open pull requests to demonstrate delivery.")
        return 1
    return int(failures > 0)


if __name__ == "__main__":
    sys.exit(main())
