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


def requested_delivered(sha):
    # GitHub lists statuses newest first. A newer publisher supersedes an
    # earlier bot record. The state itself belongs to pre-merge review.
    for page in pages(f"commits/{sha}/statuses?per_page=100"):
        for status in page:
            if status["context"].casefold() == REQUESTED.casefold():
                return (status.get("creator") or {}).get("login") == "github-actions[bot]"
    return False


def missing(pr, expected):
    """Check PR jobs and the shared head status through their respective APIs."""
    sha = pr["head"]["sha"]
    runs = {}
    for page in pages(f"actions/runs?event=pull_request&head_sha={sha}&per_page=100"):
        for run in page["workflow_runs"]:
            if run["head_sha"] != sha or run["event"] != "pull_request":
                continue
            if any(link["number"] == pr["number"] and link["base"]["ref"] == pr["base"]["ref"]
                   for link in run["pull_requests"]):
                key = run["workflow_id"]
                if key not in runs or run["id"] > runs[key]["id"]:
                    runs[key] = run
    seen = set()
    for run in runs.values():
        for page in pages(f"actions/runs/{run['id']}/attempts/{run['run_attempt']}/jobs?per_page=100"):
            for job in page["jobs"]:
                name = job["name"]
                if name == "Native baseline" and run["path"] != ".github/workflows/native-baseline.yml":
                    continue
                if name != REQUESTED:
                    seen.add(name)
    if REQUESTED in expected and requested_delivered(sha):
        seen.add(REQUESTED)
    return expected - seen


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
    for pr in prs:
        gaps = missing(pr, checks(rules))
        print(f"PR {pr['number']} {pr['head']['sha']}: " + ("missing " + ", ".join(sorted(gaps)) if gaps else "contexts present"))
        failures += bool(gaps)
    if not prs:
        print("No open pull requests to demonstrate delivery.")
        return 1
    return int(failures > 0)


if __name__ == "__main__":
    sys.exit(main())
