#!/usr/bin/env python3
"""The /ci comments of a pull request and the merge gate they control.

  /ci run osd                          run it; the result is only information
  /ci require TestCephOSD* on 20.2.4   run it, and block the merge until it passes
  /ci retry osd                        run it again on the newest commit
  /ci retry                            run every required one that has not passed
  /ci drop osd                         stop requiring it

The words are those of tests.py. "on" takes releases or all; without it the
default release runs. Every word on every release is one item, such as
"osd on 20.2.6". It reports in the commit status "ci run: osd on 20.2.6" or, if
it is required, "ci require: osd on 20.2.6". Only the second one counts.

A comment is checked at once and refused as a whole if any of it is wrong. Its
tests then wait until those of earlier comments have ended, and run on the commit
that is the newest when their turn comes.

There is no ledger. What a pull request requires is read from its comments,
oldest first: require adds items and drop removes them. What passed is read from
the statuses of its newest commit, so a push invalidates every result, and of
several runs of one item only the last one started counts. The reaction of the
bot tells what it said to a comment: a refused one is "confused" and does not
count, and only one with "eyes" can drop something. Commands are not edited: an
edited one closes the gate until it is deleted. If any of this cannot be read,
the gate closes until it can.
"""
import argparse
import json
import os
import re
import subprocess
import sys
from urllib.parse import quote

import tests

GATE = "Required requested CI"
RUN, REQUIRE = "ci run: ", "ci require: "  # and the item: the commit statuses
CALLED = "Tests / "  # GitHub puts it before the names of the jobs in ci-command-run.yml
BOT = "github-actions[bot]"
TRUSTED = ("OWNER", "MEMBER", "COLLABORATOR")
VERBS = ("run", "require", "retry", "drop")
REPO = "repos/" + os.environ.get("GITHUB_REPOSITORY", "")


def api(path, method="GET", **fields):
    command = ["gh", "api", REPO + "/" + path, "--method", method]
    if method == "GET":
        command += ["--paginate", "--slurp"]
    reply = subprocess.run(command + (["--input", "-"] if fields else []), check=True, text=True,
                           input=json.dumps(fields) if fields else None, stdout=subprocess.PIPE).stdout
    if method != "GET":
        return None
    pages = json.loads(reply)
    return [item for page in pages for item in page] if isinstance(pages[0], list) else pages[0]


# --- The commands ----------------------------------------------------------

def command_lines(body):
    """The lines that are commands: they start with /ci and are no example. Text
    in a code fence, indented text and quotes are."""
    lines, fence = [], ""
    for line in body.replace("\r", "\n").split("\n"):
        marker = re.match(r" {0,3}(`{3,}(?=[^`]*$)|~{3,})(.*)", line)
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
        elif marker:
            fence = marker[1]
        elif re.match(r"/ci( |$)", line):  # the workflow looks for "/ci "
            lines.append(line.strip())
    return lines


def parse(body):
    """[(verb, [item])] of a comment. Raises ValueError with the reason."""
    commands = []
    for line in command_lines(body):
        words = line.split()
        verb, rest = (words[1:2] or [""])[0], words[2:]
        if verb not in VERBS:
            raise ValueError("use one of: /ci " + ", /ci ".join(VERBS))
        releases = [tests.DEFAULT]
        if "on" in rest:
            split = rest.index("on")
            rest, named = rest[:split], rest[split + 1:]
            releases = [r for word in named for r in (tests.RELEASES if word == "all" else (word,))]
        if not releases or not rest and verb != "retry" or not rest and "on" in words:
            raise ValueError("write /ci %s <tests> [on <releases>]" % verb)
        commands.append((verb, ["%s on %s" % (word, release) for word in dict.fromkeys(rest)
                                for release in dict.fromkeys(releases)]))
    return commands


def change(required, commands):
    """(what is required after these commands, what they retry or drop although
    it was not required)"""
    after, unknown = list(required), []
    for verb, items in commands:
        if verb == "require":
            after = list(dict.fromkeys(after + items))
        elif verb != "run":
            unknown += [item for item in items if item not in after]
            if verb == "drop":
                after = [item for item in after if item not in items]
    return after, unknown


def requirements(comments):
    """(the items that these comments require, oldest comment first, whether a
    command was edited). Only accept() knows whether a comment is right, so a
    drop waits for its answer. What a comment required before an edit is lost."""
    required, changed = [], False
    for comment in comments:
        if comment["author_association"] not in TRUSTED or comment["user"]["type"] == "Bot" or answered(comment, "confused"):
            continue
        if edited(comment) and (command_lines(comment["body"]) or answered(comment, "eyes")):
            changed = True
            continue
        try:
            commands = parse(comment["body"])
        except ValueError:
            continue
        if any(verb == "drop" for verb, _ in commands) and not answered(comment, "eyes"):
            commands = [command for command in commands if command[0] != "drop"]
        required, _ = change(required, commands)
    return required, changed


def answered(comment, reaction):
    """Whether the bot gave this answer. Anyone can react, so check who did."""
    return comment["reactions"][reaction] > 0 and any(
        given["user"]["login"] == BOT
        for given in api("issues/comments/%d/reactions?content=%s" % (comment["id"], reaction)))


def edited(comment):
    return comment["updated_at"] != comment["created_at"] and last_edit(comment) is not None


def last_edit(comment):
    """When the text of a comment changed. Hiding one also moves its updated_at."""
    reply = subprocess.run(["gh", "api", "graphql", "-f", "id=" + comment["node_id"], "-f",
                            "query=query($id: ID!) { node(id: $id) { ... on IssueComment { lastEditedAt } } }"],
                           check=True, text=True, stdout=subprocess.PIPE).stdout
    return json.loads(reply)["data"]["node"]["lastEditedAt"]


def verdict(required, states, changed=False):
    """(state, description) of the gate, from the state of each item."""
    if changed:
        return "failure", "A /ci comment was edited: delete it and write a new one"
    if not required:
        return "success", "Nothing is required"
    waiting = [item for item in required if states.get(item) != "success"]
    if not waiting:
        return "success", "All %d required selections passed" % len(required)
    failed = [item for item in waiting if states.get(item) in ("failure", "error")]
    text = "%d of %d passed; " % (len(required) - len(waiting), len(required))
    text += ("failed: " + ", ".join(failed)) if failed else ("waiting for: " + ", ".join(waiting))
    return "failure" if failed else "pending", text[:140]


# --- The pull request ------------------------------------------------------

def set_status(sha, context, state, description, url=None):
    api("statuses/" + sha, "POST", context=context, state=state, description=description,
        target_url=url or run_url())


def run_url():
    return "%s/%s/actions/runs/%s" % tuple(
        os.environ.get(name, "") for name in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"))


def last_runs(sha):
    """{commit status: (run, state)} of the last run that was started for each,
    whichever run ends last."""
    last = {}
    for status in api("commits/%s/statuses?per_page=100" % sha):  # newest first
        run = re.search(r"/actions/runs/(\d+)$", status["target_url"] or "")
        if status["creator"]["login"] == BOT and run and int(run[1]) > last.get(status["context"], (0, ""))[0]:
            last[status["context"]] = (int(run[1]), status["state"])
    return last


def item_states(sha):
    """The state of each item that was required on this commit."""
    return {status.removeprefix(REQUIRE): state for status, (_, state) in last_runs(sha).items()
            if status.startswith(REQUIRE)}


def required_by(number, before=None):
    """The requirements() of a pull request, or of its comments before one."""
    return requirements([comment for comment in api("issues/%d/comments?per_page=100" % number)
                         if before is None or comment["id"] < before["id"]])


def required_on(sha, number):
    """The requirements() of this pull request and every other open one with the
    same head: a status belongs to the commit, so they share the gate."""
    same = {pull["number"] for pull in api("pulls?state=open&per_page=100") if pull["head"]["sha"] == sha}
    read = [required_by(each) for each in sorted(same | {number})]
    return list(dict.fromkeys(item for required, _ in read for item in required)), any(changed for _, changed in read)


def publish_gate(number):
    """Set the gate, then look again: another command may have changed it meanwhile.
    If that fails, an earlier success may be outdated, so it is withdrawn."""
    sha = published = None
    try:
        while True:
            sha = api("pulls/%d" % number)["head"]["sha"]
            required, changed = required_on(sha, number)
            current = (sha, *verdict(required, item_states(sha), changed))
            if current == published:
                return
            set_status(sha, GATE, *current[1:], url=pull_url(number))
            print("%s: %s" % current[1:], flush=True)
            published = current
    except BaseException:
        if sha:
            set_status(sha, GATE, "error", "What is required could not be read: run the failed job again")
        raise


def pull_url(number):
    return "%s/%s/pull/%d" % (os.environ.get("GITHUB_SERVER_URL", ""), os.environ.get("GITHUB_REPOSITORY", ""), number)


# --- The jobs of ci-command.yml --------------------------------------------

def asked(commands):
    """{item: commit status} of what these commands run by name."""
    statuses = {}
    for verb, items in commands:
        for item in items if verb != "drop" else []:
            if verb != "run" or item not in statuses:
                statuses[item] = (RUN if verb == "run" else REQUIRE) + item
    return statuses


def planned(comment, number, sha):
    """({commit status: titles of its jobs}, groups of jobs) of a comment on this commit. Raises
    ValueError with the reason if any part of it is wrong."""
    commands = parse(comment["body"])
    required, unknown = change(required_by(number, before=comment)[0], commands)
    if unknown:
        raise ValueError("not required, so there is nothing to retry or drop: " + ", ".join(unknown))
    wanted = asked(commands)
    if ("retry", []) in commands:
        states = item_states(sha)
        wanted.update({item: REQUIRE + item for item in required if states.get(item) != "success"})
    groups, (found, others) = [], tests.find_cases()
    for item in wanted:
        word, release = item.split(" on ")
        groups.append((item, tests.select([word], found, others, release), release))
    groups = tests.divide(groups, found)
    titles = {status: [job["title"] for job in tests.jobs_of(groups) if job["title"].startswith(item + " / ")] for item, status in wanted.items()}
    # finish gets the titles as one argument. They come from the outputs and not
    # from the file with the plan, which the code of the pull request can replace.
    statuses = json.dumps(titles)
    tests.check_outputs(tests.outline(groups), statuses)
    if len(statuses.encode()) >= tests.ARGUMENT:
        raise ValueError("this needs more jobs than one comment can have: ask for less at a time")
    return titles, groups


def accept(event, head_directory):
    """Check a new comment at once, before its tests wait for their turn. Refuses
    all of it or none."""
    comment, number = event["comment"], event["issue"]["number"]
    pull, sha = api("pulls/%d" % number), checked_out(head_directory)
    tests.ROOT = head_directory
    try:
        commands = parse(comment["body"])
        if not commands:
            return
        if comment["author_association"] not in TRUSTED:
            raise ValueError("only collaborators can start CI")
        if pull["state"] != "open":
            raise ValueError("this pull request is closed")
        if (pull["head"]["repo"] or {}).get("full_name") != os.environ["GITHUB_REPOSITORY"]:
            raise ValueError("this pull request comes from a fork, whose code gets no /ci run")
        wanted, _ = planned(comment, number, sha)
    except ValueError as error:
        api("issues/comments/%d/reactions" % comment["id"], "POST", content="confused")
        api("issues/%d/comments" % number, "POST", body="`/ci` refused: %s." % error)
        publish_gate(number)
        print("refused:", error)
        return
    api("issues/comments/%d/reactions" % comment["id"], "POST", content="eyes")
    # An earlier result of what is asked for by name no longer counts. "retry"
    # alone is about what has none: that is settled when its turn comes.
    for status in asked(commands).values():
        set_status(sha, status, "pending", "Waiting for its turn")
    publish_gate(number)
    tests.write_output("accepted", "true" if wanted else "false")


def start(event, head_directory, output):
    """Plan the runs of an accepted comment for the commit that is now the newest,
    and write the jobs to the file output."""
    comment, number = event["comment"], event["issue"]["number"]
    sha, tests.ROOT = checked_out(head_directory), head_directory
    try:
        wanted, groups = planned(comment, number, sha)
    except ValueError as error:  # the tests or the comments have changed since
        for status in asked(parse(comment["body"])).values():
            set_status(sha, status, "error", str(error)[:140])
        api("issues/%d/comments" % number, "POST", body="`%s` did not start on %s: %s." % (
            "; ".join(command_lines(comment["body"])), sha, error))
        publish_gate(number)
        sys.exit("did not start: %s" % error)
    for status in wanted:
        set_status(sha, status, "pending", "Running")
    publish_gate(number)
    tests.write_output("sha", sha)
    tests.save(groups, output)
    tests.write_output("groups", tests.outline(groups))
    tests.write_output("statuses", json.dumps(wanted))


def checked_out(directory):
    """The commit whose tests are planned, and which the run therefore tests."""
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=directory, check=True, text=True,
                          stdout=subprocess.PIPE).stdout.strip()


def finish(number, sha, statuses):
    """Publish each item's result from the jobs of this run, then the gate.
    statuses names the jobs that were planned for each: GitHub does not list
    those that a cancelled run never created."""
    this, last = int(os.environ["GITHUB_RUN_ID"]), last_runs(sha)
    ended = {job["name"].removeprefix(CALLED): job["conclusion"] for job in all_jobs(this)}
    for status, titles in statuses.items():
        if last.get(status, (0, ""))[0] > this:
            print("a later run decides", status)
            continue
        results = [ended.get(title) for title in titles]
        passed = bool(results) and all(result == "success" for result in results)
        failed = "failure" in results
        set_status(sha, status, "success" if passed else "failure" if failed else "error",
                   "%d of %d jobs passed" % (results.count("success"), len(results)))
    publish_gate(number)


def all_jobs(run):
    reply = subprocess.run(["gh", "api", "--paginate", "--slurp",
                            "%s/actions/runs/%s/jobs?per_page=100&filter=latest" % (REPO, run)],
                           check=True, text=True, stdout=subprocess.PIPE).stdout
    return [job for page in json.loads(reply) for job in page["jobs"]]


def tested_commit(jobs):
    """The commit that a /ci run tests, or None if it has not named it yet. Such
    a run is left alone: it waits for its turn, or checks the head itself."""
    named = [match[1] for match in (re.fullmatch(CALLED + "Commit ([0-9a-f]{40})", job["name"]) for job in jobs) if match]
    return named[0] if named else None


def cancel_superseded(number):
    """Cancel the /ci runs of this pull request's earlier commits. Events arrive
    late and out of order, so the head is not taken from the event: it is read
    for each run, after the commit of that run."""
    for state in ("queued", "in_progress", "waiting", "pending"):
        runs = api("actions/workflows/ci-command.yml/runs?event=issue_comment&per_page=100&status=" + state)
        for run in runs["workflow_runs"]:
            if run["display_title"] != "#%d" % number:
                continue
            commit = tested_commit(all_jobs(run["id"]))
            if commit and commit != api("pulls/%d" % number)["head"]["sha"]:
                print("cancelling", run["html_url"], flush=True)
                try:
                    api("actions/runs/%d/cancel" % run["id"], "POST")
                except subprocess.CalledProcessError:
                    print("it had already ended")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, text in (("accept", "check a new comment"), ("start", "plan the runs of an accepted comment")):
        child = commands.add_parser(name, help=text)
        child.add_argument("--head-directory", required=True, help="checkout of the pull request, read as data")
        if name == "start":
            child.add_argument("--output", required=True, help="write the jobs to this file")
    child = commands.add_parser("gate", help="set the gate again after a comment has changed")
    child.add_argument("--pull", type=int, required=True)
    child = commands.add_parser("push", help="give the pull requests of a branch their gate again")
    child.add_argument("--head", required=True, help="owner:branch")
    for name in ("current", "finish"):
        child = commands.add_parser(name)
        child.add_argument("--pull", type=int, required=True)
        child.add_argument("--sha", required=True)
        if name == "finish":
            child.add_argument("--statuses", required=True)
    args = parser.parse_args(argv)
    if args.command in ("accept", "start"):
        with open(os.environ["GITHUB_EVENT_PATH"], encoding="utf-8") as event:
            event, head = json.load(event), tests.Path(args.head_directory).resolve()
        accept(event, head) if args.command == "accept" else start(event, head, args.output)
    elif args.command == "gate":
        publish_gate(args.pull)
    elif args.command == "current":
        current = api("pulls/%d" % args.pull)["head"]["sha"] == args.sha
        tests.write_output("current", "true" if current else "false")
    elif args.command == "finish":
        finish(args.pull, args.sha, json.loads(args.statuses))
    else:
        # The event names no pull request of a fork, so look them up by branch.
        for pull in api("pulls?state=open&per_page=100&head=" + quote(args.head, safe="")):
            publish_gate(pull["number"])
            cancel_superseded(pull["number"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
