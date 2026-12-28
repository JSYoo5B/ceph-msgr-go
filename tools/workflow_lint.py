#!/usr/bin/env python3
"""Validate the repository's concurrency queues before running actionlint.

The pinned tool rejects GitHub's concurrency.queue key. Check each allowed
mapping and replace just its queue line with a blank line so all other
checks and diagnostic line numbers stay intact.
"""
import argparse
from pathlib import Path
import re
import subprocess
import sys

# The Go listings this tool runs: (subcommands that run Go, or None for every
# invocation; the module directories Go loads). tools/test_workflow_toolchains.py
# reads this declaration to require a Go that can list those modules.
# Here: the pinned Go tool runs under the product toolchain.
GO_LISTING = (None, (".",))

ACTIONLINT = "github.com/rhysd/actionlint/cmd/actionlint@v1.7.12"
GROUP = "ci-command-${{ github.event.issue.number || inputs.pull_request || inputs.branch || 'develop' }}"
QUEUE_KEY = re.compile(r"^\s*-?\s*['\"]?queue['\"]?\s*:")
PUBLISH = "required-requested-ci"
QUEUES = {
    "ci-command.yml": {"serve": GROUP},
    "ci-command-request.yml": {"request": PUBLISH, "report": PUBLISH},
    "requested-ci-gate.yml": {"evaluate": PUBLISH},
}
WORKFLOW_CONCURRENCY = re.compile(r"""^['"]?concurrency['"]?\s*:""")
NATIVE_WORKFLOWS = {"native-scenarios.yml", "platform-checks.yml", "automated-native.yml",
                    "automated-native-verdict.yml"}
LOCAL_CALL = re.compile(r"""^ +['"]?uses['"]?\s*:\s*['"]?\./\.github/workflows/([\w.-]+)['"]?\s*(?:#.*)?$""")
NATIVE_JOBS = {
    "native-scenarios.yml": ("ceph",),
    "platform-checks.yml": ("race", "windows-ceph"),
    "msgr-capture-poc.yml": ("live",),
    "rgw-native.yml": ("native",),
}


def job_range(lines, job):
    jobs = [i for i, line in enumerate(lines) if line.rstrip() == "jobs:"]
    if len(jobs) != 1:
        raise ValueError("expected exactly one jobs mapping")
    end = next((i for i in range(jobs[0] + 1, len(lines)) if re.match(r"^[^ #\n]", lines[i])), len(lines))
    owners = [i for i in range(jobs[0] + 1, end) if lines[i].rstrip() == "  %s:" % job]
    if len(owners) != 1:
        raise ValueError("expected exactly one %s job" % job)
    start = owners[0] + 1
    end = next((i for i in range(start, end) if re.match(r"^  [^ #\n]", lines[i])), end)
    return range(start, end)


def check_native_jobs(name, source):
    lines = source.splitlines()
    if name in NATIVE_WORKFLOWS and any(WORKFLOW_CONCURRENCY.match(line) for line in lines):
        raise ValueError(f"{name} must not serialize native runs with workflow concurrency")

    # A group on the calling job holds the whole matrix, even when each
    # runner job is independent. Include callers of the automatic wrapper.
    jobs = set(NATIVE_JOBS.get(name, ()))
    owner = None
    for line in lines:
        if re.match(r"^  [^ #]", line):
            owner = line.strip().removesuffix(":")
        call = LOCAL_CALL.match(line)
        if call and call[1] in NATIVE_WORKFLOWS:
            if not owner:
                raise ValueError("expected a job for the native workflow call")
            jobs.add(owner)
    for job in jobs:
        for index in job_range(lines, job):
            if re.match(r"""^ +['"]?concurrency['"]?\s*:""", lines[index]):
                raise ValueError(f"{job} must request a runner without job concurrency")


def queue_entry(lines, job, group):
    owner = job or "workflow"
    indent = "    " if job else ""
    indexes = job_range(lines, job) if job else range(len(lines))
    starts = [i for i in indexes if lines[i].startswith(indent + "concurrency:")]
    if len(starts) != 1 or lines[starts[0]].rstrip() != indent + "concurrency:":
        raise ValueError("%s needs one block concurrency mapping without anchors" % owner)
    entries = {}
    queue_line = None
    for i in range(starts[0] + 1, indexes.stop):
        line = lines[i]
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith(indent + " "):
            break
        match = re.fullmatch(indent + r"  (group|cancel-in-progress|queue): (.+)\n?", line)
        if match is None or match[1] in entries:
            raise ValueError("%s concurrency needs unique scalar entries" % owner)
        entries[match[1]] = match[2]
        if match[1] == "queue":
            queue_line = i
    if entries != {"group": group, "cancel-in-progress": "false", "queue": "max"}:
        raise ValueError("%s requires group %s, cancel-in-progress: false and queue: max" % (owner, group))
    return queue_line


def queue_source(name, source):
    lines = source.splitlines(keepends=True)
    if any(WORKFLOW_CONCURRENCY.match(line) for line in lines):
        raise ValueError("%s must queue jobs only" % name)
    allowed = {queue_entry(lines, job, group) for job, group in QUEUES[name].items()}
    if {i for i, line in enumerate(lines) if QUEUE_KEY.match(line)} != allowed:
        raise ValueError("unexpected queue outside declared concurrency mappings")
    for i in allowed:
        lines[i] = "\n" if lines[i].endswith("\n") else ""
    return "".join(lines)


def command_queue_source(source):
    return queue_source("ci-command.yml", source)


def lint(root):
    # Token modes and inheritance are checked by tools/quality/workflowcheck.
    command = ["go", "run", ACTIONLINT, "-shellcheck=", "-pyflakes=",
               "-ignore", '^unexpected key "cache-mode" for "job" section']
    result = 0
    for path in sorted((root / ".github/workflows").glob("*")):
        if path.suffix not in (".yml", ".yaml"):
            continue
        source = path.read_text(encoding="utf-8")
        try:
            check_native_jobs(path.name, source)
            if path.name in QUEUES:
                source = queue_source(path.name, source)
        except ValueError as error:
            print(f"{path}: {error}", file=sys.stderr)
            result = 1
            continue
        checked = subprocess.run(command + ["-stdin-filename", str(path), "-"],
                                 input=source, text=True, cwd=root, check=False)
        if checked.returncode:
            result = 1
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    args = parser.parse_args()
    return lint(args.root)


if __name__ == "__main__":
    sys.exit(main())
