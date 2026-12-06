#!/usr/bin/env python3
"""Locate, measure and prune a job's Go module and build caches.

Workflows never let actions/setup-go cache (`cache: false`): its restore
extracts into whatever the job's module cache already holds, so a second
cached installation, or one after `go install`, fails with tar's
`Cannot open: File exists`, and its post step saves on every event, pull
requests and `/ci run` requests included. Instead a job runs

    go_cache.py locate <family>

in the root of the checkout it tests, once, right after its first setup-go
and before any step runs Go, restores the outputs with one
actions/cache/restore step, and saves them with actions/cache/save only from
a trusted default-branch run. tools/test_workflow_go_cache.py checks that
layout in every workflow.

Lifecycle:

- Trust. A save needs the default branch (`github.ref`), a push, schedule
  or manual dispatch event, and a tested checkout whose HEAD (the `revision`
  output) is the event's own commit (`github.sha`). A pull request never
  saves, and a `/ci run` request or a dispatch that tests another revision
  (a pull request head) fails the revision binding, so only default-branch
  code populates the entries every pull request reads.
- Producer and recovery. Each family has one writing job, and a family that
  pull requests read, or that follows source revisions, is written by a
  workflow that runs on every push to the default branch, without a path
  filter. A lost entry is therefore written again by the next
  default-branch push (or at once by a manual dispatch on the default
  branch); the weekly schedule is only a backstop. A miss always falls back
  to a cold build: restore never fails a job.
- Dependency families (every family not in REVISION_FAMILIES) key the entry
  by runner, toolchain and go.mod/go.sum contents; a writer saves only when
  that exact key is absent.
- Revision families (REVISION_FAMILIES: the Basic CI product and fixture
  jobs, whose fixture family native jobs also read) add the tested
  revision, so every trusted default-branch revision can publish the build
  outputs it compiled even when go.mod/go.sum are unchanged. A restore
  falls back to the newest entry with the same toolchain and dependency
  files, then to any entry of the family: unchanged packages and
  already-downloaded module versions are reused, changed packages rebuild
  (Go's build cache keys on source, compiler and flags) and newly required
  module versions are downloaded. The writer saves only when the job added
  build outputs or modules (`census report` counts them), and a separate
  job with `actions: write` then deletes the family's older default-branch
  entries (`prune`), so one entry per family stays in the repository's
  bounded cache storage. Go trims build outputs it has not used for five
  days.
  Jobs reading a revision family run `go test` with -count=1, so a restored
  result never stands in for a test execution.

`census record <state>` right after the restore and `census report <state>`
after the job's Go work count what the restore provided and what the job
downloaded and compiled, apart from test time, in the job summary and the
`downloaded`, `compiled` and `added` outputs.

The locator always comes from the workflow's own revision, never from the
tested checkout: a job that checks out another revision (a `/ci run`
request's pull request head, the periodic plan's main) runs a copy taken
from `github.workflow_sha`, because that revision may predate this file. The
key still hashes the tested checkout's go.mod and go.sum files and names its
revision: both are read from the working directory (--root), not from
beside this script.

`locate` outputs (appended to $GITHUB_OUTPUT, or printed without it):

- path: GOMODCACHE and GOCACHE of the active toolchain, one per line. Both
  are shared by every toolchain the job installs later, so one restore
  serves all of them.
- key: go-v1-<family>-<OS>-<arch>[-<image>]-<go version>-<dependency hash>,
  followed by -<revision> for a revision family. The family names the job
  whose content the entry holds; the version is the toolchain active at the
  restore (later toolchains are part of the family); the hash covers every
  tracked go.mod and go.sum, with line endings normalized so a Windows
  checkout hashes like the others.
- prefix: the restore keys, one per line, most specific first: for a
  revision family the key up to the revision, then the key up to the
  version (the family's scope on this runner image); for a dependency
  family only the latter.
- revision: the tested checkout's HEAD commit, for the save's trust check.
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
REVISION = re.compile(r"[0-9a-f]{40}")
# Families whose entry follows the tested revision (see the lifecycle above).
REVISION_FAMILIES = frozenset({"basic", "fixture"})
# A revision family's key: its scope, then version, dependency hash, revision.
REVISION_KEY = re.compile(r"(go-%s-[a-z0-9][a-z0-9.-]*-.+-)go\d+\.\d+(?:\.\d+)?-[0-9a-f]{32}-[0-9a-f]{40}" % VERSION)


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


def head_revision(root):
    return subprocess.run(["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True,
                          text=True).stdout.strip()


def go_environment(root):
    output = subprocess.run(["go", "env", "-json", "GOMODCACHE", "GOCACHE", "GOVERSION"],
                            cwd=root, check=True, capture_output=True, text=True).stdout
    return json.loads(output)


def outputs(family, environ, go_env, digest, revision):
    """{path, key, prefix, revision} for a family on this runner."""
    if not FAMILY.fullmatch(family):
        raise ValueError("family %r is not lower-case letters, digits, dots and dashes" % family)
    if not REVISION.fullmatch(revision):
        raise ValueError("revision %r is not a full commit id" % revision)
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
    scope = "-".join(["go", VERSION, family] + runner) + "-"
    key = scope + go_env["GOVERSION"] + "-" + digest
    prefixes = [scope]
    if family in REVISION_FAMILIES:
        prefixes.insert(0, key + "-")
        key += "-" + revision
    return {"path": "\n".join(paths), "key": key, "prefix": "\n".join(prefixes), "revision": revision}


def snapshot(modules, build):
    """{"modules": {zip: bytes}, "build": {entry: bytes}}: the downloaded
    module archives and the build cache entries (Go's <xx>/<hash>-a action
    records and -d outputs) present now; a missing directory is empty."""
    def walk(top, wanted):
        found = {}
        top = Path(top)
        if not top.is_dir():
            return found
        for directory, _, names in os.walk(top):
            for name in names:
                if wanted(name):
                    path = Path(directory) / name
                    try:
                        found[path.relative_to(top).as_posix()] = path.stat().st_size
                    except OSError:
                        pass
        return found
    return {"modules": walk(Path(modules) / "cache" / "download", lambda name: name.endswith(".zip")),
            "build": walk(build, lambda name: name.endswith(("-a", "-d")))}


def census(before, after):
    """What a job found restored and what it added: the summary values."""
    def changes(kind):
        old, new = before[kind], after[kind]
        added = [name for name in new if name not in old]
        return {"restored": len(old), "restored_bytes": sum(old.values()),
                "added": len(added), "added_bytes": sum(new[name] for name in added),
                "removed": sum(1 for name in old if name not in new)}
    modules, build = changes("modules"), changes("build")
    # A build action is its -a record; its output (-d) is counted in bytes.
    actions = lambda names: sum(1 for name in names if name.endswith("-a"))
    build["actions"] = actions(name for name in after["build"] if name not in before["build"])
    build["restored_actions"] = actions(before["build"])
    return {"modules": modules, "build": build,
            "downloaded": modules["added"], "compiled": build["actions"],
            "added": modules["added"] + build["added"]}


def census_summary(result):
    modules, build = result["modules"], result["build"]
    mib = lambda count: "%.1f MiB" % (count / 1048576)
    return "\n".join([
        "### Go cache work",
        "",
        "| | Restored | Added by this job | Removed by Go's trim |",
        "| --- | ---: | ---: | ---: |",
        "| Module downloads (zip) | %d (%s) | %d (%s) | %d |" % (
            modules["restored"], mib(modules["restored_bytes"]), modules["added"], mib(modules["added_bytes"]),
            modules["removed"]),
        "| Build actions (compile, vet, link, test results) | %d | %d | |" % (
            build["restored_actions"], build["actions"]),
        "| Build cache files | %d (%s) | %d (%s) | %d |" % (
            build["restored"], mib(build["restored_bytes"]), build["added"], mib(build["added_bytes"]),
            build["removed"]),
        "",
    ])


def revision_scope(key):
    """The family scope of a revision family's key, or ValueError."""
    match = REVISION_KEY.fullmatch(key)
    if not match:
        raise ValueError("%r is not a revision family's key" % key)
    return match.group(1)


def superseded(entries, keep, ref):
    """Ids of the cache entries a saved revision key replaces: entries of its
    family scope on the same ref created before it. Nothing when the kept
    entry is not listed (its save did not complete), so a family is never
    left without an entry."""
    scope = revision_scope(keep)
    kept = [entry for entry in entries if entry["key"] == keep and entry["ref"] == ref]
    if not kept:
        return []
    created = min(entry["created_at"] for entry in kept)
    return sorted(entry["id"] for entry in entries
                  if entry["ref"] == ref and entry["key"].startswith(scope) and entry["key"] != keep
                  and entry["created_at"] < created)


def listed_entries(repository, ref, scope):
    """The repository's cache entries on ref whose key starts with scope."""
    output = subprocess.run(
        ["gh", "api", "--paginate", "-X", "GET", "repos/%s/actions/caches" % repository,
         "-f", "ref=" + ref, "-f", "key=" + scope, "-f", "per_page=100",
         "--jq", ".actions_caches[] | [.id, .key, .ref, .created_at] | @tsv"],
        check=True, capture_output=True, text=True).stdout
    entries = []
    for line in output.splitlines():
        if line:
            identifier, key, entry_ref, created = line.split("\t")
            entries.append({"id": int(identifier), "key": key, "ref": entry_ref, "created_at": created})
    return entries


def prune(repository, ref, keys, list_entries=listed_entries, delete=None):
    """Delete what each saved key supersedes; returns the deleted ids."""
    if delete is None:
        def delete(identifier):
            subprocess.run(["gh", "api", "-X", "DELETE", "repos/%s/actions/caches/%d" % (repository, identifier)],
                           check=True, capture_output=True)
    deleted = []
    for key in keys:
        entries = list_entries(repository, ref, revision_scope(key))
        found = superseded(entries, key, ref)
        if not any(entry["key"] == key for entry in entries):
            print("%s is not listed on %s; nothing deleted for its family" % (key, ref))
        for identifier in found:
            delete(identifier)
            print("deleted cache %d, superseded by %s" % (identifier, key))
        deleted += found
    return deleted


def github_output(values):
    """GITHUB_OUTPUT text; every value may span lines."""
    text = ""
    for name, value in values.items():
        delimiter = "EOF_" + uuid.uuid4().hex
        text += "%s<<%s\n%s\n%s\n" % (name, delimiter, value, delimiter)
    return text


def write_outputs(values):
    target = os.environ.get("GITHUB_OUTPUT")
    if target:
        with open(target, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(github_output(values))


def cache_paths(environ):
    """GOMODCACHE and GOCACHE from GO_CACHE_PATHS, the located `path`."""
    paths = [line for line in environ.get("GO_CACHE_PATHS", "").splitlines() if line.strip()]
    if len(paths) != 2:
        raise ValueError("GO_CACHE_PATHS must hold the located module and build cache paths")
    return paths


def run_census(action, state):
    current = snapshot(*cache_paths(os.environ))
    if action == "record":
        state.write_text(json.dumps(current), encoding="utf-8")
        print("restored: %d module downloads, %d build cache files"
              % (len(current["modules"]), len(current["build"])))
        return 0
    result = census(json.loads(state.read_text(encoding="utf-8")), current)
    text = census_summary(result)
    print(text)
    print(json.dumps(result, sort_keys=True))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(text + "\n")
    write_outputs({name: str(result[name]) for name in ("downloaded", "compiled", "added")})
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    locate = sub.add_parser("locate", help="write path, key, prefix and revision outputs")
    locate.add_argument("family")
    locate.add_argument("--root", type=Path, default=Path("."),
                        help="the tested checkout whose go.mod/go.sum files and HEAD key the entry (default: .)")
    count = sub.add_parser("census", help="record the restored caches, or report what the job added to them")
    count.add_argument("action", choices=("record", "report"))
    count.add_argument("state", type=Path, help="the recorded snapshot (outside the caches)")
    remove = sub.add_parser("prune", help="delete the entries saved revision keys supersede")
    remove.add_argument("--repository", required=True)
    remove.add_argument("--ref", required=True)
    remove.add_argument("keys", nargs="*", help="saved revision keys; empty ones are ignored")
    args = parser.parse_args(argv)
    if args.command == "census":
        try:
            return run_census(args.action, args.state)
        except (OSError, ValueError, KeyError) as error:
            # A measurement never fails the job; without its outputs the
            # writer saves as if the job had added outputs.
            print("::warning::Go cache census %s failed: %s" % (args.action, error))
            return 0
    if args.command == "prune":
        prune(args.repository, args.ref, [key for key in args.keys if key])
        return 0
    root = args.root.resolve()
    values = outputs(args.family, os.environ, go_environment(root), dependency_hash(root, dependency_files(root)),
                     head_revision(root))
    for name, value in values.items():
        print("%s: %s" % (name, value.replace("\n", ", ")))
    write_outputs(values)
    return 0


if __name__ == "__main__":
    sys.exit(main())
