#!/usr/bin/env python3
"""Validate the CI request queue before running the pinned actionlint.

GitHub supports concurrency.queue, while actionlint v1.7.12 rejects that key. Only the concurrency mapping of
ci-command.yml's serve job is adapted. Its three scalar entries must be
explicit, unique and match this repository's queue policy: the per-PR group,
cancel-in-progress: false (queue: max with cancel-in-progress: true is a
GitHub validation error) and queue: max. A workflow-level concurrency mapping
and any other queue key are refused. The remaining workflow is passed
byte-for-byte to actionlint, with the queue line replaced by an empty line to
preserve diagnostic line numbers.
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
GROUP = "ci-command-${{ github.event.issue.number || inputs.pull_request || 'main' }}"
QUEUE_JOB = "serve"
QUEUE_KEY = re.compile(r"^\s*-?\s*['\"]?queue['\"]?\s*:")


def command_queue_source(source):
    lines = source.splitlines(keepends=True)
    if any(re.match(r"^['\"]?concurrency['\"]?\s*:", line) for line in lines):
        raise ValueError("ci-command must not have workflow-level concurrency; the serve job holds the request queue")
    jobs = [i for i, line in enumerate(lines) if line.rstrip() == "jobs:"]
    if len(jobs) != 1:
        raise ValueError("ci-command needs exactly one jobs mapping")
    owners = [i for i in range(jobs[0] + 1, len(lines)) if lines[i].rstrip() == "  %s:" % QUEUE_JOB]
    if len(owners) != 1:
        raise ValueError("ci-command needs exactly one %s job" % QUEUE_JOB)
    end = next((i for i in range(owners[0] + 1, len(lines))
                if re.match(r"^\S", lines[i]) or re.match(r"^  [^ #\n]", lines[i])), len(lines))
    starts = [i for i in range(owners[0] + 1, end) if re.match(r"^\s*concurrency\s*:", lines[i])]
    if len(starts) != 1 or lines[starts[0]].rstrip() != "    concurrency:":
        raise ValueError("the %s job needs exactly one block concurrency mapping without anchors" % QUEUE_JOB)
    start = starts[0]
    entries = {}
    queue_line = None
    for i in range(start + 1, end):
        line = lines[i]
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith("     "):
            break
        match = re.fullmatch(r"      (group|cancel-in-progress|queue): (.+)\n?", line)
        if match is None or match[1] in entries:
            raise ValueError("the %s job's concurrency needs unique, six-space-indented scalar entries" % QUEUE_JOB)
        entries[match[1]] = match[2]
        if match[1] == "queue":
            queue_line = i
    expected = {"group": GROUP, "cancel-in-progress": "false", "queue": "max"}
    if entries != expected:
        raise ValueError("the %s job requires its PR group, cancel-in-progress: false and queue: max" % QUEUE_JOB)
    # Only this one entry is removed. Any other queue key in the file stays
    # an error, and other workflow files are never adapted.
    if [i for i, line in enumerate(lines) if QUEUE_KEY.match(line)] != [queue_line]:
        raise ValueError("ci-command may set queue only in the %s job's concurrency" % QUEUE_JOB)
    lines[queue_line] = "\n" if lines[queue_line].endswith("\n") else ""
    return "".join(lines)


def lint(root):
    # Token modes and inheritance are checked by tools/quality/workflowcheck.
    command = ["go", "run", ACTIONLINT, "-shellcheck=", "-pyflakes=",
               "-ignore", '^unexpected key "cache-mode" for "job" section']
    result = 0
    for path in sorted((root / ".github/workflows").glob("*")):
        if path.suffix not in (".yml", ".yaml"):
            continue
        source = path.read_text(encoding="utf-8")
        if path.name == "ci-command.yml":
            try:
                source = command_queue_source(source)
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
