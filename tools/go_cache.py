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
  bounded cache storage. Before that save, `trim <state>` deletes the build
  cache entries older than an hour before the job (by age, see below), so
  an entry holds about one revision's work instead of every output of the
  last five days (Go's own trim limit): restoring outputs no later build
  uses costs transfer time in
  every job that reads the family and storage the other families share.
  Jobs reading a revision family run `go test` with -count=1, so a restored
  result never stands in for a test execution.

Isolated namespaces. A manual dispatch on the default branch may name a
namespace (GO_CACHE_NAMESPACE, from the dispatch input go_cache_namespace).
Its keys start with go-v1+<namespace>- instead of go-v1-, so they never
match a production key or restore prefix, and production keys never match
its prefixes: a namespaced run restores and saves only that namespace's
entries, under the same trust rules, and the prune job deletes only that
namespace's superseded entries. This demonstrates the lifecycle (empty
namespace, trusted writer, warm consumer, loss, recovery) without touching
the entries pull requests read. `drop --repository <owner/name> --namespace
<namespace>` deletes every default-branch entry of one namespace and
refuses anything else, so a namespace can be lost on purpose; it needs a
token with actions: write and is never run by a workflow.

`census record <state>` right after the restore and `census report <state>`
after the job's Go work count what the restore provided and what the job
downloaded and compiled, apart from test time, in the job summary and the
`downloaded`, `compiled` and `added` outputs. Those count cache files,
not compiler runs: an action record is written for compile, vet, link and
test results alike.

`trim <state>` relies on the time `census record` noted. Go refreshes a
build cache entry's modification time whenever a build uses it, unless it
did so within the last hour (cmd/go/internal/cache, mtimeInterval), and a
restore keeps the archived times. The trim keeps every entry inside that
age window (the record's time less the hour and a margin) and deletes the
older ones: action records, outputs and cached executables alike, only in
Go's two-hex-digit entry directories. Retention is by age, not by use: an
entry the job never touched survives if a run wrote or used it within the
window, so revisions saved less than an hour apart can carry each other's
outputs. One exception keeps an older output: Go writes a new action
record without touching an output file that already holds the same bytes,
so an output a kept record names stays whatever its age. The module cache
is kept whole. A trim that fails warns and leaves the cache whole.

`probe <module directory>...` counts compiler work itself. Run with the
toolchain that builds those modules, after the restore and before the
job's Go work, it asks `go build -n ./...` in each directory which
packages of the build graph the restored cache cannot supply: the
compiler invocations a build would run now, by package, out of the
graph's packages (`go list -deps ./...`). `-n` compiles nothing and
writes no build cache entry, but loading the packages downloads any module
version the module cache lacks, as the build would: the probe counts those
downloads (module zips and bytes) and its own elapsed time, so the build
after it has a stated starting state, with those modules already present.
The census, recorded before the probe, still counts them among the job's
downloads. The probe covers the `go build` graph, not test binaries or the
race variant. It reports in the job summary and the `would_compile`,
`packages` and `probe_downloaded` outputs, and like the census never fails
the job.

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
- key: go-v1[+<namespace>]-<family>-<OS>-<arch>[-<image>]-<go version>-<dependency hash>,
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
import shutil
import subprocess
import sys
import time
import uuid

# The Go listings this tool runs: (subcommands that run Go, or None for every
# invocation; the module directories Go loads). tools/test_workflow_toolchains.py
# reads this declaration. Here `locate` runs `go env` in the tested checkout's
# root; a workflow step that only copies this file runs no Go. `probe` lists
# the module directories its arguments name, so it is not declared here: a
# job runs it with the toolchain that builds those modules.
GO_LISTING = (("locate",), (".",))

# This repository, for tests; a run hashes --root (the working directory).
ROOT = Path(__file__).resolve().parents[1]
VERSION = "v1"
FAMILY = re.compile(r"[a-z0-9][a-z0-9.-]*")
NAMESPACE = re.compile(r"[a-z0-9]{1,24}")
REVISION = re.compile(r"[0-9a-f]{40}")
# Families whose entry follows the tested revision (see the lifecycle above).
REVISION_FAMILIES = frozenset({"basic", "fixture"})
# A revision family's key: its scope (with any namespace), then version,
# dependency hash, revision.
REVISION_KEY = re.compile(r"(go-%s(?:\+[a-z0-9]{1,24})?-[a-z0-9][a-z0-9.-]*-.+-)go\d+\.\d+(?:\.\d+)?-[0-9a-f]{32}-[0-9a-f]{40}" % VERSION)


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


def key_version(environ):
    """go-v1, or go-v1+<namespace> for an isolated namespace."""
    namespace = environ.get("GO_CACHE_NAMESPACE", "")
    if not namespace:
        return "go-" + VERSION
    if not NAMESPACE.fullmatch(namespace):
        raise ValueError("namespace %r is not 1 to 24 lower-case letters and digits" % namespace)
    return "go-%s+%s" % (VERSION, namespace)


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
    scope = "-".join([key_version(environ), family] + runner) + "-"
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
        if top is None or not Path(top).is_dir():
            return found
        top = Path(top)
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


# Go refreshes an entry's modification time on use only when it is at least
# this old (cmd/go/internal/cache mtimeInterval); TRIM_MARGIN allows for the
# time between the census record and the job's first Go command.
USED_INTERVAL = 3600
TRIM_MARGIN = 60
ENTRY_DIRECTORY = re.compile(r"[0-9a-f]{2}")


def trim(build, recorded):
    """Delete the build cache entries (Go's <xx>/<hash>-a records and -d
    outputs, files or cached-executable directories) older than the age
    window of a job that started at `recorded`, except an output a retained
    record names, and count what stays and goes."""
    cutoff = recorded - USED_INTERVAL - TRIM_MARGIN
    result = {"kept": 0, "kept_bytes": 0, "referenced": 0, "referenced_bytes": 0, "deleted": 0, "deleted_bytes": 0}
    top = Path(build)
    if not top.is_dir():
        return result
    entries = []
    for directory in sorted(top.iterdir()):
        if not ENTRY_DIRECTORY.fullmatch(directory.name) or not directory.is_dir():
            continue
        for entry in sorted(directory.iterdir()):
            if not entry.name.endswith(("-a", "-d")):
                continue
            try:
                info = entry.stat()
                size = sum(path.stat().st_size for path in entry.rglob("*") if path.is_file()) \
                    if entry.is_dir() else info.st_size
            except OSError:
                continue
            entries.append((entry, size, info.st_mtime >= cutoff))
    # Go writes a new action record without touching an output file whose
    # bytes are already cached (cmd/go/internal/cache copyFile), so a
    # retained record may name an output older than the window.
    referenced = set()
    for entry, _, recent in entries:
        if recent and entry.name.endswith("-a"):
            try:
                fields = entry.read_text(encoding="ascii", errors="replace").split()
            except OSError:
                continue
            if len(fields) >= 3 and fields[0] == "v1" and re.fullmatch(r"[0-9a-f]{64}", fields[2]):
                referenced.add("%s/%s-d" % (fields[2][:2], fields[2]))
    for entry, size, recent in entries:
        name = "%s/%s" % (entry.parent.name, entry.name)
        if recent or name in referenced:
            kind = "kept" if recent else "referenced"
            result[kind] += 1
            result[kind + "_bytes"] += size
            continue
        try:
            if entry.is_dir():
                shutil.rmtree(entry)
            else:
                entry.unlink()
        except OSError:
            continue
        result["deleted"] += 1
        result["deleted_bytes"] += size
    return result


def trim_summary(result):
    mib = lambda count: "%.1f MiB" % (count / 1048576)
    return "\n".join([
        "### Go build cache trim",
        "",
        "Before the save: kept %d entries (%s) used or written within the age window, which also keeps unused "
        "entries written by runs up to an hour before this job; kept %d older outputs (%s) that a kept action "
        "record names; deleted %d entries (%s)."
        % (result["kept"], mib(result["kept_bytes"]), result["referenced"], mib(result["referenced_bytes"]),
           result["deleted"], mib(result["deleted_bytes"])),
        "",
    ])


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


def delete_entry(repository):
    def delete(identifier):
        subprocess.run(["gh", "api", "-X", "DELETE", "repos/%s/actions/caches/%d" % (repository, identifier)],
                       check=True, capture_output=True)
    return delete


def prune(repository, ref, keys, list_entries=listed_entries, delete=None):
    """Delete what each saved key supersedes; returns the deleted ids."""
    if delete is None:
        delete = delete_entry(repository)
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


def drop(repository, namespace, list_entries=listed_entries, delete=None):
    """Delete every entry of an isolated namespace on ref; returns the ids."""
    if not NAMESPACE.fullmatch(namespace or ""):
        raise ValueError("namespace %r is not 1 to 24 lower-case letters and digits" % namespace)
    if delete is None:
        delete = delete_entry(repository)
    branch = subprocess.check_output(
        ["gh", "api", "repos/" + repository, "--jq", ".default_branch"], text=True).strip()
    if not branch or branch == "null":
        raise ValueError("missing repository default branch")
    ref = "refs/heads/" + branch
    scope = key_version({"GO_CACHE_NAMESPACE": namespace}) + "-"
    # The listing filters by prefix already; check again, so nothing outside
    # the namespace is deleted whatever the listing returns.
    found = sorted(entry["id"] for entry in list_entries(repository, ref, scope)
                   if entry["key"].startswith(scope) and entry["ref"] == ref)
    for identifier in found:
        delete(identifier)
        print("deleted cache %d of namespace %s" % (identifier, namespace))
    if not found:
        print("namespace %s has no entry on %s" % (namespace, ref))
    return found


# `go build -n` prints each command with joinUnambiguously (Go go1.25.0 and
# go1.27.4, src/cmd/go/internal/work/shell.go): an argument is printed as
# strconv.Quote gives it when it contains a space, ( ) > ; or anything
# Quote escapes. A Windows tool path, `...\pkg\tool\windows_amd64\compile.exe`,
# has backslashes, so it is printed quoted with each backslash doubled; a
# path without such characters is printed bare. The compiler is the first
# word of its line either way.
COMPILE = re.compile(r'(?:"(?:[^"\\]|\\.)*(?:/|\\\\)compile(?:\.exe)?"|(?:[^\s"]*[/\\])?compile(?:\.exe)?)'
                     r'\s.*?\s-p\s+(\S+)')


def compiled_packages(text):
    """The import paths `go build -n` would compile, one per invocation.

    The compiler's -p is `main` for every command package, so each
    invocation takes the import path of the package header `go build`
    prints before that package's commands (`#`, `# <import path>`, `#`),
    and -p only where no header precedes it."""
    lines = text.splitlines()
    found, header = [], None
    for index, line in enumerate(lines):
        if line == "#" and index + 2 < len(lines) and lines[index + 1].startswith("# ") and lines[index + 2] == "#":
            header = lines[index + 1][2:]
            continue
        match = COMPILE.match(line)
        if match:
            found.append(header or match.group(1))
            header = None
    return found


def run_go(directory, arguments):
    return subprocess.run(["go"] + arguments, cwd=directory, check=True, capture_output=True, text=True)


def probe(directories, run=run_go, clock=time.monotonic):
    """{"modules": {directory: {"packages": n, "compile": [import paths]}},
    "downloaded": zips, "downloaded_bytes": bytes, "seconds": elapsed}: the
    plan, and the module downloads the probe's package loading performed."""
    modules = run(directories[0], ["env", "GOMODCACHE"]).stdout.strip()
    before = snapshot(modules, None)["modules"]
    start = clock()
    result = {}
    for directory in directories:
        graph = [line for line in run(directory, ["list", "-deps", "./..."]).stdout.splitlines() if line]
        # -n prints the commands to stderr.
        planned = run(directory, ["build", "-n", "./..."])
        result[directory] = {"packages": len(graph),
                             "compile": sorted(compiled_packages(planned.stderr + planned.stdout))}
    seconds = clock() - start
    after = snapshot(modules, None)["modules"]
    added = [name for name in after if name not in before]
    return {"modules": result, "downloaded": len(added), "downloaded_bytes": sum(after[name] for name in added),
            "seconds": round(seconds, 1)}


def probe_summary(result, listed=40):
    lines = ["### Go compile probe", "",
             "Compiler invocations `go build -n ./...` plans with the restored caches, before the job's Go work.", "",
             "| Module | Packages in the build graph | Would compile | Need no compiler run |",
             "| --- | ---: | ---: | ---: |"]
    for directory, found in result["modules"].items():
        count = len(found["compile"])
        lines.append("| %s | %d | %d | %d |" % (directory, found["packages"], count, found["packages"] - count))
    lines += ["", "The probe took %.1f s and downloaded %d module zips (%.1f MiB) that the module cache lacked; "
              "the steps after it start with them." % (result["seconds"], result["downloaded"],
                                                       result["downloaded_bytes"] / 1048576)]
    for directory, found in result["modules"].items():
        if found["compile"]:
            shown = found["compile"][:listed]
            more = len(found["compile"]) - len(shown)
            lines += ["", "Would compile in %s: %s%s" % (directory, ", ".join("`%s`" % name for name in shown),
                                                          " and %d more" % more if more else "")]
    return "\n".join(lines + [""])


def run_probe(directories):
    result = probe(directories)
    text = probe_summary(result)
    print(text)
    print(json.dumps(result, sort_keys=True))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(text + "\n")
    planned = result["modules"].values()
    write_outputs({"would_compile": str(sum(len(found["compile"]) for found in planned)),
                   "packages": str(sum(found["packages"] for found in planned)),
                   "probe_downloaded": str(result["downloaded"])})
    return 0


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
    recorded = time.time()
    current = snapshot(*cache_paths(os.environ))
    if action == "record":
        state.write_text(json.dumps(dict(current, recorded=recorded)), encoding="utf-8")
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


def run_trim(state):
    recorded = json.loads(state.read_text(encoding="utf-8"))["recorded"]
    if not isinstance(recorded, (int, float)):
        raise ValueError("the census record holds no start time")
    result = trim(cache_paths(os.environ)[1], recorded)
    text = trim_summary(result)
    print(text)
    print(json.dumps(result, sort_keys=True))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8", newline="\n") as handle:
            handle.write(text + "\n")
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
    cut = sub.add_parser("trim", help="delete the build cache entries older than the job's age window, before a save")
    cut.add_argument("state", type=Path, help="the snapshot `census record` wrote")
    remove = sub.add_parser("prune", help="delete the entries saved revision keys supersede")
    remove.add_argument("--repository", required=True)
    remove.add_argument("--ref", required=True)
    remove.add_argument("keys", nargs="*", help="saved revision keys; empty ones are ignored")
    lose = sub.add_parser("drop", help="delete every default-branch entry of one isolated namespace")
    lose.add_argument("--repository", required=True)
    lose.add_argument("--namespace", required=True)
    plan = sub.add_parser("probe", help="count the compiler invocations a build would run with the restored caches")
    plan.add_argument("directories", nargs="+", help="module directories whose ./... the job builds")
    args = parser.parse_args(argv)
    if args.command == "probe":
        try:
            return run_probe(args.directories)
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            print("::warning::Go compile probe failed: %s" % error)
            return 0
    if args.command == "drop":
        drop(args.repository, args.namespace)
        return 0
    if args.command == "census":
        try:
            return run_census(args.action, args.state)
        except (OSError, ValueError, KeyError) as error:
            # A measurement never fails the job; without its outputs the
            # writer saves as if the job had added outputs.
            print("::warning::Go cache census %s failed: %s" % (args.action, error))
            return 0
    if args.command == "trim":
        try:
            return run_trim(args.state)
        except (OSError, ValueError, KeyError) as error:
            # The save then keeps the whole cache, as before trimming existed.
            print("::warning::Go build cache trim failed: %s" % error)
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
