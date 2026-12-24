"""Check offline branch eligibility or verify live main rules and readiness."""
import argparse
import difflib
import json
from pathlib import Path
import re
import subprocess
import sys

DEFINITION = Path(__file__).resolve().parents[1] / "rulesets/main.json"
REPOSITORY = "JSYoo5B/ceph-msgr-go"
REPO = f"repos/{REPOSITORY}/"
SUPPORT = re.compile(r"support/0\.(0|[1-9][0-9]*)")
STABLE = re.compile(r"v0\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


def require_support(target, registered):
    if not SUPPORT.fullmatch(target) or target not in registered:
        raise ValueError(f"unregistered v0 maintenance target: {target}")


def classify_pr(base, head, head_repo, registered):
    """Use short PR branch names and the full source repository name."""
    if not re.fullmatch(r"[A-Za-z0-9-]+/[A-Za-z0-9_.-]+", head_repo):
        raise ValueError("missing or invalid source repository")
    if base == "main":
        if head == "develop" and head_repo == REPOSITORY:
            return "promotion"
        raise ValueError("only this repository's develop can promote to main")
    if (head.split("/", 1)[0] in {"refs", "release", "support"}
            or head in {"main", "develop", "HEAD", "@"} or head.startswith("-")
            or subprocess.run(["git", "check-ref-format", f"refs/heads/{head}"]).returncode):
        raise ValueError("expected an ordinary work branch")
    if base == "develop":
        return "development"
    require_support(base, registered)
    return "maintenance"


def patch_base(target, registered, releases, *, patch_needed, proposed=None):
    """Select from a complete snapshot of GitHub releases for this repository."""
    require_support(target, registered)
    if not patch_needed:
        raise ValueError("support branches are created only for a requested patch")
    if not isinstance(releases, list):
        raise ValueError("expected an array of releases")
    patches = {}
    for release in releases:
        if not isinstance(release, dict) or not isinstance(release.get("tag_name"), str):
            raise ValueError("expected a release with a tag_name")
        tag = release["tag_name"]
        version = STABLE.fullmatch(tag)
        if not version or target != f"support/0.{version[1]}":
            continue
        if release.get("draft") is True or release.get("prerelease") is True:
            continue
        if release.get("draft") is not False or release.get("prerelease") is not False:
            raise ValueError(f"unknown release status for {tag}")
        if not isinstance(release.get("published_at"), str) or not release["published_at"].strip():
            raise ValueError(f"missing publication date for {tag}")
        patches[int(version[2])] = tag
    if not patches:
        raise ValueError(f"no published stable release for {target}")
    latest = patches[max(patches)]
    if proposed is not None and proposed != latest:
        raise ValueError(f"expected the latest published stable tag {latest}")
    return latest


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


def desired(target, registered):
    policy = json.loads(DEFINITION.with_name("publication-policy.json").read_text())
    kind = target
    if target not in ("develop", "main"):
        require_support(target, registered)
        kind = "support"
    settings = policy["branches"][kind]
    model = json.loads(DEFINITION.with_name(policy["template"]).read_text())
    model["name"] = "Protect " + target
    model["conditions"]["ref_name"]["include"] = ["refs/heads/" + target]
    status, = [rule["parameters"] for rule in model["rules"] if rule["type"] == "required_status_checks"]
    status["strict_required_status_checks_policy"] = settings["strict"]
    if settings["candidate"]:
        status["required_status_checks"].append(dict(context=policy["candidate"].format(target=target),
                                                     integration_id=policy["integration_id"]))
    return model


def policy_diff(current, expected):
    def lines(items):
        result = {}
        for name, item in items.items():
            obj = {key: item[key] for key in ("name", "target", "conditions", "enforcement", "bypass_actors")}
            obj["rules"] = json.loads("\n".join(normalized(item["rules"])))
            result[name] = obj
        return json.dumps(result, indent=2, sort_keys=True).splitlines()
    return list(difflib.unified_diff(lines(current), lines(expected), "current", "desired", lineterm=""))


def snapshot(targets):
    available = [item for page in pages("rulesets?per_page=100") for item in page if item["target"] == "branch"]
    result = {}
    for target in targets:
        matches = [item for item in available if item["name"] == "Protect " + target]
        if len(matches) > 1:
            raise ValueError("ambiguous rulesets for " + target)
        if matches:
            result[target], = pages("rulesets/" + str(matches[0]["id"]))
    return result


def verify_producers(target, model, registered):
    # Confirm delivery on a real PR before depending on the contexts.
    pulls = [p for page in pages(f"pulls?state=open&base={target}&per_page=100") for p in page]
    if not pulls:
        raise ValueError("no representative PR for " + target)
    for pr in pulls:
        classify_pr(target, pr["head"]["ref"], pr["head"]["repo"]["full_name"], registered)
        expected = checks(model["rules"])
        if target != "develop":
            name = f"Release candidate validated ({target})"
            expected.remove(name)
            sha = pr["merge_commit_sha"]
            rows = [c for page in pages(f"commits/{sha}/check-runs?per_page=100") for c in page["check_runs"]
                    if c["name"] == name]
            if (len(rows) != 1 or rows[0]["app"]["id"] != 15368 or rows[0]["head_sha"] != sha
                    or not re.fullmatch(r"[0-9]+:" + str(pr["number"]) + r":[a-f0-9]{64}", rows[0]["external_id"] or "")):
                raise ValueError("missing or foreign candidate producer on " + target)
            run, = pages("actions/runs/" + rows[0]["external_id"].split(":")[0])
            if run["event"] != "workflow_run" or run["path"] != ".github/workflows/release.yml":
                raise ValueError("wrong candidate controller")
        missing = expected - delivery(pr, expected).keys()
        if missing:
            raise ValueError(f"missing producers for {target}: {sorted(missing)}")


def policy(args):
    targets = ["develop", "main", *args.registered]
    for target in args.registered:
        require_support(target, args.registered)
    models = {target: desired(target, args.registered) for target in targets}
    current = snapshot(targets)
    if args.operation == "snapshot":
        print(json.dumps(current, indent=2))
        return 0
    if args.operation == "rollback":
        if not args.before:
            raise ValueError("supply the pre-cutover snapshot")
        models = json.loads(args.before.read_text())
        if not models.keys() <= set(targets):
            raise ValueError("unrelated rollback target")
    diff = policy_diff(current, models)
    if diff:
        print("\n".join(diff))
    if args.operation in ("verify", "ready"):
        if args.operation == "verify" and diff:
            return 1
        for target, model in models.items():
            if args.operation == "verify":
                live = [item for page in pages("rules/branches/" + target.replace("/", "%2F")) for item in page]
                if normalized(live) != normalized(model["rules"]):
                    raise ValueError("effective rule drift on " + target)
            verify_producers(target, model, args.registered)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    flow = commands.add_parser("policy")
    flow.add_argument("operation", choices=["snapshot", "plan", "ready", "verify", "rollback"])
    flow.add_argument("--before", type=Path)
    flow.add_argument("--registered", action="append", default=[])
    commands.add_parser("verify")
    commands.add_parser("ready")
    pr = commands.add_parser("classify-pr")
    pr.add_argument("base")
    pr.add_argument("head")
    pr.add_argument("head_repo")
    patch = commands.add_parser("patch-base")
    patch.add_argument("target")
    patch.add_argument("releases", type=Path)
    patch.add_argument("--patch-needed", action="store_true")
    patch.add_argument("--proposed")
    for command in (pr, patch):
        command.add_argument("--registered", action="append", default=[])
    args = parser.parse_args()
    try:
        if args.command == "policy":
            return policy(args)
        if args.command == "classify-pr":
            print(classify_pr(args.base, args.head, args.head_repo, args.registered))
            return 0
        if args.command == "patch-base":
            print(patch_base(args.target, args.registered, json.loads(args.releases.read_text()),
                             patch_needed=args.patch_needed, proposed=args.proposed))
            return 0
    except (ValueError, OSError) as error:
        parser.error(str(error))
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
