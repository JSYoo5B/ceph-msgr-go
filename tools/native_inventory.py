#!/usr/bin/env python3
"""Record what one native job still owns after its fixture runner ended.

The native workflow (.github/workflows/native-scenarios.yml) copies this file
from its own trusted revision, like the result gate, and runs it twice:

  native_inventory.py snapshot --directory DIR
      just before the runner step: lists the Docker engine's containers,
      networks and volumes, creates the run's private temporary directory
      DIR/native-owned-tmp and a random process token, and writes them to
      DIR/cleanup-before.json. It prints tmpdir= and token= for
      $GITHUB_OUTPUT; the runner step passes them to the runner as TMPDIR
      and NATIVE_OWNER_TOKEN.
  native_inventory.py record --directory DIR [--runner-exited EPOCH]
      right after the runner step: lists the engine again, reads the
      sessions announced in DIR/ceph-tests.log, and writes
      DIR/cleanup-inventory.json with the verdict. native_terminal.py
      copies that verdict into result.json as native_cleanup.

What the job owns:

- Docker containers, networks and volumes labelled with a Testcontainers
  session (org.testcontainers.sessionId) announced in the log
  ("Testcontainers session: <id>", integration/fixture/session.go). The
  session is derived from a process's parent, so every process that creates
  resources announces its own: the runner, and a routed RGW checkpoint's
  go test child (rgwNativeStartFixture). The provider and the fixture label
  every container, network and volume they create with that session. The session's own reaper container
  (org.testcontainers.reaper=true) is the one owned container allowed to
  remain: it removes itself and its session's resources once the runner's
  connection has been closed for its reconnection timeout.
- Entries left in the private TMPDIR: the fixture's IPC directory
  (os.MkdirTemp, integration/fixture/main.go), its ownership files and
  anything else the runner or its children left behind.
- Processes whose environment still carries the run's token: the runner,
  the test binaries it starts on the host and their children.

Neither the workflow nor the fixture takes a lock outside the private
directory, so locks have no class of their own.

Another run's resources never count: a resource that existed at the
snapshot, or whose session label was present at the snapshot, is ignored.
A resource created since the snapshot whose session was not announced, or
which has no session label, cannot be attributed to this job; it is listed
as unattributed and makes the record inconclusive, never a leak.

Verdicts:

- leaked: an owned resource other than the reaper remains; the record lists
  each one. A leak is a leak whatever else could not be observed.
- inconclusive: nothing owned was seen to remain, but the inventory could
  not establish that: no snapshot, no announced session, a failed listing
  of any kind (the kinds that were listed still count), an unattributed
  resource, an announced session that already existed at the snapshot
  (whose resources are then treated as another run's), no process table,
  or a record finished REAPER_WINDOW seconds or more after the runner
  exited (or with no exit time), when the reaper may already have removed
  leftovers.
- verified: none of the above.

Limits: images, the build and module caches and files outside the private
TMPDIR are not owned resources. A child that drops NATIVE_OWNER_TOKEN from
its environment is outside this record, and a process that creates
resources without announcing its session leaves them unattributed, so the
record is inconclusive rather than verified.
"""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

SCHEMA_VERSION = 1
BEFORE = "cleanup-before.json"
RECORD = "cleanup-inventory.json"
LOG = "ceph-tests.log"
TMPDIR = "native-owned-tmp"
TOKEN_VARIABLE = "NATIVE_OWNER_TOKEN"
SESSION_LABEL = "org.testcontainers.sessionId"
REAPER_LABEL = "org.testcontainers.reaper"
# The reaper's default reconnection timeout (testcontainers/ryuk 0.14.0,
# RYUK_RECONNECTION_TIMEOUT): it removes a session's resources this long
# after the session's last connection closed.
REAPER_WINDOW = 10.0
# Kept in step with sessionMarkerPrefix in integration/fixture/session.go.
SESSION_MARKER = re.compile(r"(?m)^Testcontainers session: ([0-9a-f]{64}|[0-9a-f-]{36})\r?$")
KINDS = ("containers", "networks", "volumes")
DOCKER_TIMEOUT = 60

_LABELS = ('"session":{{json (.Label "%s")}},"reaper":{{json (.Label "%s")}}'
           % (SESSION_LABEL, REAPER_LABEL))
LISTINGS = {
    "containers": (["docker", "container", "ls", "--all", "--no-trunc", "--format"],
                   '{"id":{{json .ID}},"name":{{json .Names}},"image":{{json .Image}},'
                   '"status":{{json .Status}},' + _LABELS + '}'),
    "networks": (["docker", "network", "ls", "--no-trunc", "--format"],
                 '{"id":{{json .ID}},"name":{{json .Name}},' + _LABELS + '}'),
    "volumes": (["docker", "volume", "ls", "--format"],
                '{"id":{{json .Name}},"name":{{json .Name}},' + _LABELS + '}'),
}


class InventoryError(Exception):
    pass


def docker_resources(run=subprocess.run):
    """({kind: [resource]}, [error]) of the whole engine. A kind whose
    listing fails is left out with its error; the other kinds' observations
    are kept, so a leak seen in one listing survives another's failure."""
    result, errors = {}, []
    for kind, (argv, template) in LISTINGS.items():
        try:
            result[kind] = _listing(kind, argv + [template], run)
        except InventoryError as error:
            errors.append(str(error))
    return result, errors


def _listing(kind, argv, run):
    try:
        done = run(argv, capture_output=True, text=True, timeout=DOCKER_TIMEOUT, check=False)
    except (OSError, subprocess.SubprocessError) as error:
        raise InventoryError("docker %s listing: %s" % (kind, error)) from error
    if done.returncode != 0:
        raise InventoryError("docker %s listing exited %d: %s"
                             % (kind, done.returncode, done.stderr.strip()[:500]))
    items = []
    for line in done.stdout.splitlines():
        if not line.strip():
            continue
        try:
            item = json.loads(line)
        except ValueError as error:
            raise InventoryError("docker %s listing: undecodable line %r" % (kind, line[:200])) from error
        if not isinstance(item, dict) or not isinstance(item.get("id"), str) or not item["id"]:
            raise InventoryError("docker %s listing: no identity in %r" % (kind, line[:200]))
        items.append(item)
    return items


def owned_processes(token, proc=Path("/proc"), own_pid=None):
    """Processes whose initial environment carries TOKEN_VARIABLE=token.

    InventoryError without a process table. A process that exits during the
    scan, or whose environment this user may not read (another user's), is
    skipped: the runner and its children run as this user."""
    if not proc.is_dir():
        raise InventoryError("no process table at %s" % proc)
    needle = ("%s=%s" % (TOKEN_VARIABLE, token)).encode()
    own_pid = os.getpid() if own_pid is None else own_pid
    found = []
    for entry in sorted(proc.iterdir(), key=lambda p: p.name):
        if not entry.name.isdigit() or int(entry.name) == own_pid:
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue
        if needle not in environ.split(b"\0"):
            continue
        try:
            command = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace").strip()
        except OSError:
            command = ""
        found.append({"pid": int(entry.name), "command": command[:300]})
    return found


def leftover_paths(directory):
    """Sorted entry names left in the private TMPDIR; InventoryError if unreadable."""
    try:
        return sorted(entry.name for entry in Path(directory).iterdir())
    except OSError as error:
        raise InventoryError("private TMPDIR %s: %s" % (directory, error)) from error


def announced_sessions(log_text):
    return sorted(set(SESSION_MARKER.findall(log_text)))


def classify(before, after, announced, paths, processes, runner_exited, finished, problems=()):
    """The cleanup record of one job.

    before: the snapshot's {kind: [resource]} or None; after: the current
    {kind: [resource]} or None; a kind missing from either was not listed
    (its error in problems), and the kinds that were listed still count.
    announced: the sessions the runner and its checkpoint processes
    announced; paths and processes: the
    leftovers found, or None when they could not be read (reason in
    problems); runner_exited: epoch seconds or None; finished: epoch seconds
    of this inventory."""
    reasons = list(problems)
    leaked = {kind: [] for kind in KINDS + ("paths", "processes")}
    unattributed, reapers = [], []
    ignored = {"preexisting": 0, "foreign_session": 0}
    claimed = set(announced)
    if before is None:
        reasons.append("no pre-run snapshot of the engine")
    else:
        reasons.extend("no pre-run listing of %s" % kind for kind in KINDS if kind not in before)
    if after is None:
        reasons.append("no listing of the engine after the runner")
    else:
        reasons.extend("no listing of %s after the runner" % kind for kind in KINDS if kind not in after)
    before_ids = set()
    before_sessions = set()
    for kind in KINDS:
        for item in (before or {}).get(kind, []):
            before_ids.add((kind, item["id"]))
            if item.get("session"):
                before_sessions.add(item["session"])
    # A session that already had resources at the snapshot is another
    # run's, whatever the log says: its resources are never this job's leak.
    for session in sorted(claimed & before_sessions):
        reasons.append("announced session %s already had resources at the snapshot" % session)
    claimed -= before_sessions
    if not claimed:
        # Without an announced session of its own no labelled resource can
        # be this job's, so an empty owned set would establish nothing.
        reasons.append("the runner announced no Testcontainers session")
    if after is not None:
        for kind in KINDS:
            for item in after.get(kind, []):
                session = item.get("session") or ""
                if (kind, item["id"]) in before_ids:
                    ignored["preexisting"] += 1
                elif session in claimed:
                    entry = dict(item, kind=kind)
                    if kind == "containers" and item.get("reaper") == "true":
                        reapers.append(entry)
                    else:
                        leaked[kind].append(entry)
                elif session and session in before_sessions:
                    ignored["foreign_session"] += 1
                else:
                    unattributed.append(dict(item, kind=kind))
    if unattributed:
        reasons.append("%d resource(s) created during the job carry no announced session"
                       % len(unattributed))
    if paths is not None:
        leaked["paths"] = list(paths)
    if processes is not None:
        leaked["processes"] = list(processes)
    any_leak = any(leaked.values())
    if not any_leak:
        if runner_exited is None:
            reasons.append("no runner exit time: the reaper may have removed leftovers before the inventory")
        elif finished - runner_exited >= REAPER_WINDOW:
            reasons.append("inventory finished %.1f s after the runner exited, not within the reaper's %.0f s"
                           % (finished - runner_exited, REAPER_WINDOW))
    verdict = "leaked" if any_leak else ("inconclusive" if reasons else "verified")
    return {
        "schema_version": SCHEMA_VERSION,
        "verdict": verdict,
        "reasons": reasons,
        "announced_sessions": sorted(set(announced)),
        "leaked": leaked,
        "unattributed": unattributed,
        "reapers": reapers,
        "ignored": ignored,
        "runner_exited": runner_exited,
        "finished": finished,
        "reaper_window_seconds": REAPER_WINDOW,
    }


def snapshot(directory, list_resources=docker_resources, now=time.time):
    root = Path(directory)
    tmpdir = root / TMPDIR
    tmpdir.mkdir(mode=0o700)
    token = secrets.token_hex(16)
    # A failed listing is recorded, not raised: the runner still gets its
    # private TMPDIR and token, and the record names the missing kind.
    docker, errors = list_resources()
    state = {"schema_version": SCHEMA_VERSION, "taken": now(), "token": token,
             "tmpdir": str(tmpdir), "docker": docker, "docker_errors": errors}
    path = root / BEFORE
    with path.open("x") as handle:
        json.dump(state, handle, indent=2)
        handle.write("\n")
    return state


def record(directory, runner_exited=None, list_resources=docker_resources,
           processes=owned_processes, now=time.time):
    root = Path(directory)
    problems = []
    before = token = tmpdir = None
    try:
        state = json.loads((root / BEFORE).read_text())
        before, token, tmpdir = state["docker"], state["token"], state["tmpdir"]
        problems.extend("pre-run %s" % error for error in state.get("docker_errors", []))
    except (OSError, ValueError, KeyError, TypeError) as error:
        problems.append("pre-run snapshot unreadable: %s" % error)
        before = None
    after, errors = list_resources()
    problems.extend(errors)
    try:
        announced = announced_sessions((root / LOG).read_text(errors="replace"))
    except OSError as error:
        problems.append("runner log unreadable: %s" % error)
        announced = []
    paths = found = None
    if tmpdir is not None:
        try:
            paths = leftover_paths(tmpdir)
        except InventoryError as error:
            problems.append(str(error))
        try:
            found = processes(token)
        except InventoryError as error:
            problems.append(str(error))
    result = classify(before, after, announced, paths, found, runner_exited, now(), problems)
    path = root / RECORD
    with path.open("x") as handle:
        json.dump(result, handle, indent=2)
        handle.write("\n")
    return result


def epoch(text):
    """--runner-exited: empty (the step never got there) or epoch seconds."""
    if text == "":
        return None
    if not re.fullmatch(r"[1-9][0-9]{0,11}", text):
        raise argparse.ArgumentTypeError("not epoch seconds: %r" % text)
    return int(text)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    first = sub.add_parser("snapshot")
    first.add_argument("--directory", required=True)
    last = sub.add_parser("record")
    last.add_argument("--directory", required=True)
    last.add_argument("--runner-exited", type=epoch, default=None)
    args = parser.parse_args(argv)
    if args.command == "snapshot":
        try:
            state = snapshot(args.directory)
        except OSError as error:
            print("native_inventory: %s" % error, file=sys.stderr)
            return 1
        print("tmpdir=%s" % state["tmpdir"])
        print("token=%s" % state["token"])
        return 0
    result = record(args.directory, args.runner_exited)
    print("Native cleanup: %s" % result["verdict"])
    for reason in result["reasons"]:
        print("  %s" % reason)
    for kind, items in result["leaked"].items():
        for item in items:
            print("  leaked %s: %s" % (kind, json.dumps(item, sort_keys=True)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
