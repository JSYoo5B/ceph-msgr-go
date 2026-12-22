#!/usr/bin/env python3
"""Strict parser and authorization for `/ci` pull-request commands.

Run by .github/workflows/ci-command.yml and ci-command-request.yml from the
default branch. Every input arrives through environment variables, never
through shell interpolation of the comment. The tool decides only whether a
request is acceptable and which selectors it names; resolving the names
against the tested revision's catalog is tools/scenario_plan.py's job.

Grammar (one command per comment, on its own line):

    /ci run|require|drop <selector> [<selector> ...]
    /ci retry

A selector is `all`, `group:<group>`, `arch:<architecture>` or a scenario
identifier made of [A-Za-z0-9._-]. `arch:` chooses the runner architecture
of the named rows; which architectures exist and what an architecture
request may select is the planner's decision (tools/scenario_plan.py
ARCHITECTURES), so this parser only admits the form. Lines inside fenced code blocks or block quotes are ignored, so
quoting an earlier command never runs it. A comment without a `/ci` line is not
a command and is ignored silently; a malformed or ambiguous command is refused
with an explanation.

  ci_command.py parse    env COMMENT_BODY AUTHOR_ASSOCIATION IS_PULL_REQUEST
  ci_command.py request  comment or default-branch manual selection
  ci_command.py pull     env HEAD_REPO BASE_REPO HEAD_SHA PR_STATE
  ci_command.py notice   env COMMAND SELECTORS REFUSAL REQUEST_SOURCE SERVE_RESULT RUN_URL

`notice` prints the announcement for a request whose queued pipeline ended
without publishing its own final status (nothing for a comment that is not
a command), so a request canceled by the full request queue is never silent.
"""
import os
import re
import sys

TRUSTED_ASSOCIATIONS = ("OWNER", "MEMBER", "COLLABORATOR")
MAX_SELECTORS = 20
# GitHub's concurrency queue (queue: max): one running and at most this many
# pending jobs per group; later arrivals are canceled.
QUEUE_PENDING_LIMIT = 100
SELECTOR = re.compile(r"^(all|group:[a-z0-9][a-z0-9-]*|arch:[a-z0-9]+|[a-z0-9][a-z0-9._-]*)$")
SHA = re.compile(r"^[0-9a-f]{40}$")
PR_NUMBER = re.compile(r"^[1-9][0-9]{0,9}$")
USAGE = "usage: `/ci run|require|drop <selectors>` or `/ci retry` on its own line"


class CommandError(Exception):
    """The comment is a command, but it is refused."""


def command_lines(body):
    """Lines that start a command, outside code fences and block quotes."""
    found, fence = [], None
    for raw in body.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        line = raw.rstrip()
        marker = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
        if fence is not None:
            if (marker and marker[1][0] == fence[0]
                    and len(marker[1]) >= len(fence) and not marker[2].strip()):
                fence = None
            continue
        if marker:
            fence = marker[1]
            continue
        if line.startswith(">"):
            continue
        if line == "/ci" or line.startswith("/ci ") or line.startswith("/ci\t"):
            found.append(line)
    return found


def parse_command(body):
    """Return the verb and ordered, de-duplicated selectors, or None."""
    lines = command_lines(body)
    if not lines:
        return None
    if len(lines) > 1:
        raise CommandError("more than one /ci command in one comment; " + USAGE)
    parts = lines[0].split()
    if parts == ["/ci", "retry"]:
        return "retry", []
    if len(parts) < 3 or parts[0] != "/ci" or parts[1] not in ("run", "require", "drop"):
        raise CommandError("unsupported command; " + USAGE)
    selectors = []
    for selector in parts[2:]:
        if not SELECTOR.match(selector) or len(selector) > 160:
            raise CommandError("invalid selector %r; %s" % (selector[:40], USAGE))
        if selector not in selectors:
            selectors.append(selector)
    if len(selectors) > MAX_SELECTORS:
        raise CommandError("at most %d selectors per command" % MAX_SELECTORS)
    return parts[1], selectors


def parse_comment(body):
    """Parse the selector list for an advisory request."""
    command = parse_command(body)
    if command is None:
        return None
    if command[0] != "run":
        raise CommandError("only /ci run is advisory")
    return command[1]


def authorize(association, is_pull_request):
    """Return a refusal reason, or None when the commenter may request a run."""
    if not is_pull_request:
        return "commands are accepted only on pull requests"
    if association not in TRUSTED_ASSOCIATIONS:
        return "only repository owners, members and collaborators can request runs"
    return None


def check_pull(head_repo, base_repo, head_sha, state):
    """Return a refusal reason for a pull request that cannot be tested, else None."""
    if state != "open":
        return "the pull request is %s, not open" % (state or "in an unknown state")
    if not head_repo or head_repo != base_repo:
        return "pull requests from forks are not supported"
    if not SHA.match(head_sha or ""):
        return "the pull request head is not a full commit identifier"
    return None


def write_output(**values):
    path = os.environ.get("GITHUB_OUTPUT")
    lines = []
    for name, value in values.items():
        value = str(value)
        if "\n" in value or "\r" in value:
            raise ValueError("output %s must be a single line" % name)
        lines.append("%s=%s\n" % (name, value))
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.writelines(lines)
    else:
        sys.stdout.writelines(lines)


def run_parse(env):
    try:
        command = parse_command(env.get("COMMENT_BODY", ""))
    except CommandError as error:
        write_output(command="refused", selectors="", reason=str(error))
        return 0
    if command is None:
        write_output(command="none", selectors="", reason="")
        return 0
    reason = authorize(env.get("AUTHOR_ASSOCIATION", ""), env.get("IS_PULL_REQUEST") == "true")
    if reason:
        write_output(command="refused", selectors="", reason=reason)
        return 0
    verb, selectors = command
    write_output(command="accepted", verb=verb, selectors=" ".join(selectors), reason="")
    return 0


def run_request(env):
    """Normalize both entry points before any PR/API lookup or test execution.

    GitHub requires repository write access for workflow_dispatch. Manual
    control is additionally restricted to the default branch, never a PR ref.
    Comment requests retain their independent association/PR authorization.
    """
    number, target = "", "pull"
    try:
        event = env.get("GITHUB_EVENT_NAME")
        if event == "workflow_dispatch":
            branch = env.get("DISPATCH_BRANCH", "")
            target = branch or "develop"
            default = env.get("DEFAULT_BRANCH")
            if not default or env.get("GITHUB_REF") != "refs/heads/" + default:
                raise CommandError("manual selection must use the default branch workflow")
            supplied = env.get("DISPATCH_PR", "")
            if branch and (branch not in ("develop", "main") or supplied):
                raise CommandError("choose a pull request or one branch (develop or main)")
            if supplied:
                if not PR_NUMBER.fullmatch(supplied):
                    raise CommandError("pull_request must be a positive PR number or empty for branch selection")
                number, target = supplied, "pull"
            selection = env.get("DISPATCH_SELECTORS", "")
            if not selection.strip() or len(selection) > 4096 or "\n" in selection or "\r" in selection:
                raise CommandError("selectors must be one nonempty line of at most 20 scenario/check selectors")
            verb, selectors = "run", parse_comment("/ci run " + selection)
        elif event == "issue_comment":
            command = parse_command(env.get("COMMENT_BODY", ""))
            if command is None:
                write_output(command="none", selectors="", number="", target=target, reason="")
                return 0
            verb, selectors = command
            supplied = env.get("ISSUE_NUMBER", "")
            if not PR_NUMBER.fullmatch(supplied):
                raise CommandError("the comment has no valid pull request number")
            number = supplied
            reason = authorize(env.get("AUTHOR_ASSOCIATION", ""), env.get("IS_PULL_REQUEST") == "true")
            if reason:
                raise CommandError(reason)
        else:
            raise CommandError("unsupported CI request event")
    except CommandError as error:
        write_output(command="refused", selectors="", number=number, target=target, reason=str(error))
        return 0
    write_output(command="accepted", verb=verb, selectors=" ".join(selectors), number=number, target=target, reason="")
    return 0


def run_pull(env):
    reason = env.get("PULL_LOOKUP_ERROR") or check_pull(env.get("HEAD_REPO"), env.get("BASE_REPO"), env.get("HEAD_SHA"), env.get("PR_STATE"))
    write_output(pull="refused" if reason else "accepted", reason=reason or "")
    return 0


def notice(command, selectors, refusal, source, serve_result, run_url):
    """The announcement for a request that ended without its own result.

    Empty when the comment is not a command, so ordinary comments that
    mention /ci never get a reply.
    """
    result = serve_result or "unknown"
    if command == "refused":
        return ("The CI selection request (%s) was refused: %s.\n\n"
                "Its queued request job concluded `%s` before it published this refusal. "
                "No test code was executed.\n\nRun: %s\n" % (source, refusal, result, run_url))
    if command != "accepted":
        return ""
    return ("The CI selection request `%s` (%s) ended without a result: its queued request job "
            "concluded `%s` before it published a request-specific status.\n\n"
            "Requests on one pull request share one queue: one request runs and at most %d are "
            "pending. GitHub cancels a request that arrives while the queue is full, and canceling "
            "the run also cancels a pending request. Nothing in this run is a result for this request, "
            "and a pending `ci-command/run-*` status it may have left is not one; post the command "
            "again to request it.\n\n"
            "Run: %s\n" % (selectors, source, result, QUEUE_PENDING_LIMIT, run_url))


def run_notice(env):
    sys.stdout.write(notice(env.get("COMMAND", ""), env.get("SELECTORS", ""), env.get("REFUSAL", ""),
                            env.get("REQUEST_SOURCE", ""), env.get("SERVE_RESULT", ""), env.get("RUN_URL", "")))
    return 0


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    commands = {"parse": run_parse, "request": run_request, "pull": run_pull, "notice": run_notice}
    if len(argv) != 1 or argv[0] not in commands:
        print(__doc__, file=sys.stderr)
        return 2
    return commands[argv[0]](os.environ)


if __name__ == "__main__":
    sys.exit(main())
