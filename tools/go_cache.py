#!/usr/bin/env python3
"""Locate a job's Go module and build caches and name their cache entry.

Workflows never let actions/setup-go cache (`cache: false`): its restore
extracts into whatever the job's module cache already holds, so a second
cached installation, or one after `go install`, fails with tar's
`Cannot open: File exists`, and its post step saves on every event, pull
requests and `/ci run` requests included. Instead a job runs

    go_cache.py locate <family>

in the root of the checkout it tests, once, right after its first setup-go
and before any step runs Go, restores
the outputs with one actions/cache/restore step, and saves them with
actions/cache/save only from the default branch's push or schedule runs.
tools/test_workflow_go_cache.py checks that layout in every workflow.

The locator always comes from the workflow's own revision, never from the
tested checkout: a job that checks out another revision (a `/ci run`
request's pull request head, the periodic plan's main) runs a copy taken
from `github.workflow_sha`, because that revision may predate this file. The
key still hashes the tested checkout's go.mod and go.sum files: the
dependency files are read from the working directory (--root), not from
beside this script.

Outputs (appended to $GITHUB_OUTPUT, or printed without it):

- path: GOMODCACHE and GOCACHE of the active toolchain, one per line. Both
  are shared by every toolchain the job installs later, so one restore
  serves all of them.
- key: go-v1-<family>-<OS>-<arch>[-<image>]-<go version>-<dependency hash>.
  The family names the job whose content the entry holds; the version is
  the toolchain active at the restore (later toolchains are part of the
  family); the hash covers every tracked go.mod and go.sum, with line
  endings normalized so a Windows checkout hashes like the others.
- prefix: the key up to the version, the restore key that lets a run seed
  its caches from an older entry of the same family and runner image.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid

# The Go listings this tool runs: (subcommands that run Go, or None for every
# invocation; the module directories Go loads). tools/test_workflow_toolchains.py
# reads this declaration. Here `locate` runs `go env` in the tested checkout's
# root; a workflow step that only copies this file runs no Go.
GO_LISTING = (("locate",), (".",))

# This repository, for tests; a run hashes --root (the working directory).
ROOT = Path(__file__).resolve().parents[1]
VERSION = "v1"
FAMILY = re.compile(r"[a-z0-9][a-z0-9.-]*")


def dependency_files(root):
    listed = subprocess.run(["git", "ls-files", "-z", "--", "go.mod", "go.sum", "*/go.mod", "*/go.sum"],
                            cwd=root, check=True, capture_output=True).stdout
    return sorted(name for name in listed.decode("utf-8").split("\0") if name)


def dependency_hash(root, names):
    digest = hashlib.sha256()
    for name in names:
        content = (root / name).read_bytes().replace(b"\r\n", b"\n")
        digest.update(name.encode("utf-8") + b"\0" + hashlib.sha256(content).hexdigest().encode("ascii") + b"\n")
    return digest.hexdigest()[:32]


def go_environment(root):
    output = subprocess.run(["go", "env", "-json", "GOMODCACHE", "GOCACHE", "GOVERSION"],
                            cwd=root, check=True, capture_output=True, text=True).stdout
    return json.loads(output)


def outputs(family, environ, go_env, digest):
    """{path, key, prefix} for a family on this runner."""
    if not FAMILY.fullmatch(family):
        raise ValueError("family %r is not lower-case letters, digits, dots and dashes" % family)
    runner = [environ.get("RUNNER_OS", ""), environ.get("RUNNER_ARCH", "")]
    if not all(runner):
        raise ValueError("RUNNER_OS and RUNNER_ARCH are required")
    if environ.get("ImageOS"):
        runner.append(environ["ImageOS"])
    paths = [go_env.get("GOMODCACHE", ""), go_env.get("GOCACHE", "")]
    if not all(paths) or go_env.get("GOCACHE") == "off":
        raise ValueError("go env reports no module or build cache")
    if not re.fullmatch(r"go\d+\.\d+(?:\.\d+)?", go_env.get("GOVERSION", "")):
        raise ValueError("go env reports no release version: %r" % go_env.get("GOVERSION"))
    prefix = "-".join(["go", VERSION, family] + runner) + "-"
    return {"path": "\n".join(paths), "key": prefix + go_env["GOVERSION"] + "-" + digest, "prefix": prefix}


def github_output(values):
    """GITHUB_OUTPUT text; every value may span lines."""
    text = ""
    for name, value in values.items():
        delimiter = "EOF_" + uuid.uuid4().hex
        text += "%s<<%s\n%s\n%s\n" % (name, delimiter, value, delimiter)
    return text


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    locate = sub.add_parser("locate", help="write path, key and prefix outputs")
    locate.add_argument("family")
    locate.add_argument("--root", type=Path, default=Path("."),
                        help="the tested checkout whose go.mod/go.sum files key the entry (default: .)")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    values = outputs(args.family, os.environ, go_environment(root), dependency_hash(root, dependency_files(root)))
    for name, value in values.items():
        print("%s: %s" % (name, value.replace("\n", ", ")))
    target = os.environ.get("GITHUB_OUTPUT")
    if target:
        with open(target, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(github_output(values))
    return 0


if __name__ == "__main__":
    sys.exit(main())
