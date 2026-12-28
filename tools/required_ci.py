#!/usr/bin/env python3
"""Record required selections and publish one commit status for all PRs sharing a head.

The trusted request and report jobs and the new-head evaluator hold the same
publication queue. The request job alone chooses the next retry, validates
the selectors with the ordinary planner and registers the resulting attempt.
Never use PR checkouts, artifacts or editable user comments as gate records.
"""
import json
import os
import subprocess
import sys

from ci_command import MAX_SELECTORS, SELECTOR, SHA, check_pull, write_output

CONTEXT = "Required requested CI"
MARKER = "<!-- ceph-msgr-required-ci "
BASELINE, RELEASE = (".github/workflows/" + name + ".yml" for name in ("native-baseline", "release"))
REQUIRED_WORKFLOWS = {".github/workflows/" + name + ".yml" for name in ("ci", "code", "native-baseline")}
STATES = ("error", "failure", "pending", "success")


# Request one ordered union. A manual move may precede or follow a stack update.
TIMELINE = """
fragment Target on PullRequest {
  headRefOid baseRefName
  timelineItems(itemTypes:[BASE_REF_CHANGED_EVENT,AUTOMATIC_BASE_CHANGE_SUCCEEDED_EVENT], last:1) {
    nodes {
      ... on BaseRefChangedEvent { createdAt currentRefName }
      ... on AutomaticBaseChangeSucceededEvent { createdAt oldBase newBase }
    }
  }
}
"""


class GitHub:
    def __init__(self, repo):
        self.repo = repo

    def api(self, resource, body=None, pages=False):
        args = ["gh", "api", "repos/" + self.repo + "/" + resource]
        if pages:
            args.extend(["--paginate", "--slurp"])
        if body is not None:
            args.extend(["--input", "-"])
        reply = json.loads(subprocess.check_output(
            args, input=json.dumps(body).encode() if body is not None else None))
        if pages:
            if not reply or not all(isinstance(page, list) for page in reply):
                raise ValueError("invalid paged response")
            return [row for page in reply for row in page]
        return reply

    def targets(self, query, *args):
        owner, name = self.repo.split("/")
        return json.loads(subprocess.check_output([
            "gh", "api", "graphql", "-f", "query=" + query + TIMELINE, "-f", "owner=" + owner,
            "-f", "name=" + name, *args], timeout=30))

    def last_retarget(self, number, base, sha):
        result = self.targets("""
        query($owner:String!, $name:String!, $number:Int!) {
          repository(owner:$owner, name:$name) {
            pullRequest(number:$number) { ...Target }
          }
        }""", "-F", f"number={number}")
        pull = result["data"]["repository"]["pullRequest"]
        changes = pull["timelineItems"]["nodes"]
        if pull["headRefOid"] != sha or pull["baseRefName"] != base:
            raise ValueError("PR changed during status evaluation")
        if changes:
            change = changes[0]
            if change.get("newBase", change.get("currentRefName")) != base:
                raise ValueError("timeline target differs from live PR")
            return change["createdAt"]
        return None

    def deleted_base_heads(self, branch):
        """Find stacks even if the delete signal arrives before the base moves."""
        pages = self.targets("""
        query($owner:String!, $name:String!, $endCursor:String) {
          repository(owner:$owner, name:$name) {
            pullRequests(states:OPEN, first:100, after:$endCursor) {
              pageInfo { hasNextPage endCursor }
              nodes { ...Target }
            }
          }
        }""", "--paginate", "--slurp")
        heads = set()
        for page in pages:
            for pull in page["data"]["repository"]["pullRequests"]["nodes"]:
                changes = pull["timelineItems"]["nodes"]
                if pull["baseRefName"] == branch or (changes and changes[0].get("oldBase") == branch):
                    heads.add(pull["headRefOid"])
        return heads

    def fresh_checks(self, number, base, sha):
        changed = self.last_retarget(number, base, sha)
        if not changed:
            return True
        # The release matrix replaces the native baseline on a release branch.
        # On a promotion, the push to develop supplies the other two.
        missing = REQUIRED_WORKFLOWS.copy()
        if base != "develop":
            missing = {RELEASE} if base == "main" else missing - {BASELINE} | {RELEASE}
        page = 1
        while missing:
            # Reruns retain the original creation time. A matching name on
            # another PR sharing this commit cannot clear the hold.
            runs = self.api(f"actions/runs?event=pull_request&head_sha={sha}&per_page=100&page={page}")["workflow_runs"]
            for run in runs:
                if (run["event"] == "pull_request" and run["head_sha"] == sha and run["created_at"] > changed
                        and any(pr["number"] == number and pr["base"]["ref"] == base for pr in run["pull_requests"])):
                    missing.discard(run["path"])
            if len(runs) < 100:
                break
            page += 1
        return not missing

    def comments(self, number):
        return self.api(f"issues/{number}/comments?per_page=100", pages=True)

    def status(self, sha, state, description):
        self.api(f"statuses/{sha}", {"context": CONTEXT, "state": state,
                                    "description": description[:140]})

    def open_pulls(self):
        return self.api("pulls?state=open&per_page=100", pages=True)


def validate(record, number):
    fields = {"v", "op", "pull", "selectors", "sha", "comment", "run", "attempt"}
    if not isinstance(record, dict) or record.get("op") not in ("require", "retry", "drop", "result"):
        raise ValueError("unknown operation")
    if record["op"] == "result":
        fields.add("state")
        if record.get("state") not in ("error", "failure", "success"):
            raise ValueError("invalid result")
    # Legacy requirements survive migration, but their unbound passes do not.
    if record.get("v") == 2:
        fields.add("base")
        base = record.get("base")
        if not isinstance(base, str) or not base or any(c.isspace() for c in base):
            raise ValueError("missing base branch")
    if set(record) != fields or record["v"] not in (1, 2) or record["pull"] != number:
        raise ValueError("wrong record type or PR")
    for field in ("pull", "run", "attempt", "comment"):
        if type(record[field]) is not int or record[field] < 1:
            raise ValueError("invalid attempt identity")
    names = record["selectors"]
    if (not SHA.fullmatch(record["sha"]) or not isinstance(names, list)
            or not 1 <= len(names) <= MAX_SELECTORS
            or not all(isinstance(s, str) and len(s) <= 160 and SELECTOR.fullmatch(s) for s in names)
            or names != sorted(set(names))):
        raise ValueError("invalid revision or selectors")


def line(record):
    return MARKER + json.dumps(record, sort_keys=True, separators=(",", ":")) + " -->"


def ledger(comments, number):
    """Only intact, canonical first lines from the Actions bot carry state."""
    records = []
    for comment in sorted(comments, key=lambda c: c["id"]):
        user = comment.get("user") or {}
        if user.get("type") != "Bot" or user.get("login") != "github-actions[bot]":
            continue
        first = comment["body"].split("\n", 1)[0].rstrip()
        if not first.startswith(MARKER):
            if MARKER in comment["body"]:
                raise ValueError("misplaced requirement record")
            continue
        if not comment.get("created_at") or comment["created_at"] != comment["updated_at"]:
            raise ValueError("edited requirement record")
        record = json.loads(first[len(MARKER):].removesuffix(" -->"))
        validate(record, number)
        if first != line(record):
            raise ValueError("malformed requirement record")
        records.append(record)
    return records


def active(records):
    """Map each selector set to its most recently registered attempt."""
    selections = {}
    for record in records:
        key = tuple(record["selectors"])
        current = selections.get(key)
        op = record["op"]
        if op == "require":
            selections.setdefault(key, dict(record, state="pending"))
        elif op == "drop":
            selections.pop(key, None)
        elif op == "retry":
            if current is None:
                raise ValueError("retry without a requirement")
            del selections[key]  # Move to the back of the retry order.
            selections[key] = dict(record, state="pending")
        elif current and current.get("base") == record.get("base") and all(
                current[k] == record[k] for k in ("pull", "comment", "sha", "run", "attempt")):
            if current["state"] != "pending":
                raise ValueError("duplicate attempt result")
            current["state"] = record["state"]
    return selections


def outcome(selection, head, base):
    if not base or selection.get("base") != base or selection["sha"] != head:
        return "pending"
    return selection["state"]


def prepare(records, op, selectors, head, base, comment):
    """One retry handles one original selection, retaining its architecture."""
    required = active(records)
    key = tuple(sorted(selectors))
    if any(r["op"] != "result" and r["comment"] >= comment
           and (op == "retry" or tuple(r["selectors"]) == key) for r in records):
        return (), "A newer or identical command for that selection has already been recorded."
    if op == "retry":
        for key, selection in required.items():
            if outcome(selection, head, base) != "success":
                return key, ""
        return (), "No selection needs a retry on this base and head."
    if op == "require" and key in required:
        return (), "This selection is already required. Use `/ci retry` to retry outstanding selections."
    if op == "drop" and key not in required:
        return (), "That exact selection is not required."
    return key, ""


def evaluate(api, sha, expected=None, *, deleted=None, workflow_run=False):
    """Reduce every PR on this head, including no-requirement and fork PRs."""
    shared = [p for p in api.open_pulls() if p["head"]["sha"] == sha]
    pulls = {p["number"]: p["base"]["ref"] for p in shared}
    if expected and expected["op"] != "result" and pulls.get(expected["pull"]) != expected["base"]:
        raise ValueError("the registered PR no longer has this base and head")
    if not pulls:
        if workflow_run:
            print(f"No open PR on {sha}. Leaving the status unchanged.")
            return
        if expected and expected["op"] == "result":
            return  # A delayed result for a superseded head.
        raise ValueError("no open PR on this head, refresh after checking the revision")
    states = []
    waiting = []
    for number, base in pulls.items():
        if (deleted and base == deleted) or not api.fresh_checks(number, base, sha):
            waiting.append(number)
        records = ledger(api.comments(number), number)
        if expected and expected["pull"] == number and expected not in records:
            raise ValueError("the new record is not yet visible")
        states.extend(outcome(row, sha, base) for row in active(records).values())
    state = min(states, key=STATES.index, default="success")
    description = ("No requested CI is required" if not states else
                   f"{states.count('success')} of {len(states)} required selections passed across {len(pulls)} PR(s)")
    if waiting and state in ("success", "pending"):
        state = "pending"
        description = "Push or reopen for fresh PR checks after retargeting " + ", ".join(map(str, waiting))
        if any(p["number"] in waiting and (p["head"].get("repo") or {}).get("full_name") != api.repo
               for p in shared):
            description = "Unlinked fork checks after retarget. See fork PR recovery in the scenario guide."
    api.status(sha, state, description)


def result(env):
    """An empty or partial selection cannot pass through workflow roll-up."""
    if env["STATE"] != "success":
        return env["STATE"]
    native = env["EXPECTED_NATIVE"]
    fixed = json.loads(env["EXPECTED_CHECKS"])["fixed"]
    if native not in ("true", "false") or not isinstance(fixed, list):
        raise ValueError("invalid plan outputs")
    if native == "true":
        if env["NATIVE_RUN"] != "success" or env["NATIVE_VERDICT"] != "success":
            return "error"
    elif not fixed:
        return "error"
    if fixed:
        jobs = json.loads(env["PLATFORM_JOBS"] or "{}")
        if env["PLATFORM_RUN"] != "success" or any(jobs.get(name, {}).get("result") != "success" for name in fixed):
            return "error"
    return "success"


def refresh_deleted_base(api, branch):
    # This signal has no single event SHA for the workflow fallback. Withdraw
    # stale successes for every affected head before evaluating any ledger.
    heads = api.deleted_base_heads(branch)
    for sha in heads:
        api.status(sha, "pending", "Checking targets after branch deletion")
    for sha in heads:
        evaluate(api, sha, deleted=branch)


def apply(api, env, phase):
    if phase == "evaluate" and env.get("GITHUB_EVENT_NAME") == "delete":
        refresh_deleted_base(api, env["DELETED_BRANCH"])
        write_output(settled="true")
        return
    sha = env["SHA"]
    if not SHA.fullmatch(sha):
        raise ValueError("missing full head SHA")
    if phase == "coverage":
        print(result(env))
        return
    if phase == "evaluate":
        evaluate(api, sha, workflow_run=env.get("GITHUB_EVENT_NAME") == "workflow_run")
        write_output(settled="true")
        return

    base = env["BASE"]
    number = int(env["NUMBER"])
    comment = int(env["COMMENT_ID"])
    op = env["VERB"]
    if env["GITHUB_EVENT_NAME"] != "issue_comment" or op not in ("require", "retry", "drop"):
        raise ValueError("requirements can only originate from a PR comment")
    attempt = int(env["GITHUB_RUN_ATTEMPT"])
    names = env["SELECTORS"].split()
    if phase == "prepare":
        records = ledger(api.comments(number), number)
        key, note = prepare(records, op, names, sha, base, comment)
        if attempt != 1:
            key, note = (), "A workflow re-run cannot register a requirement. Post a fresh command."
        write_output(selectors=" ".join(key), note=note)
        return

    record = dict(v=2, base=base, pull=number, comment=comment, sha=sha, selectors=names,
                  op=op, run=int(env["GITHUB_RUN_ID"]), attempt=attempt)
    if phase == "register":
        pull = api.api(f"pulls/{number}")
        head = pull["head"]
        if (check_pull((head.get("repo") or {}).get("full_name"), api.repo, head["sha"], pull["state"])
                or head["sha"] != sha or pull["base"]["ref"] != base):
            raise ValueError("the PR changed while planning, post a fresh command")
        records = ledger(api.comments(number), number)
        key, note = prepare(records, op, names, sha, base, comment)
        if attempt != 1 or note or tuple(names) != key:
            raise ValueError("the registration is no longer current")
        description = {"require": "Required", "retry": "Retrying", "drop": "Removed"}[op]
    elif phase == "result":
        record.update(op="result", state=result(env))
        description = "Result: " + record["state"]
    else:
        raise ValueError("unknown phase")
    validate(record, number)
    if phase == "register":
        api.status(sha, "pending", "Recording required CI")
    body = (line(record) + "\n" + description + " `" + " ".join(names) + "` on `" + sha + "` targeting `" + base + "`. "
            + f"[Command](https://github.com/{api.repo}/pull/{number}#issuecomment-{comment}) "
            + f"[Run](https://github.com/{api.repo}/actions/runs/{record['run']}/attempts/{attempt})")
    api.api(f"issues/{number}/comments", {"body": body})
    evaluate(api, sha, expected=record)
    write_output(settled="true")


if __name__ == "__main__":
    apply(GitHub(os.environ["GITHUB_REPOSITORY"]), os.environ, sys.argv[1])
