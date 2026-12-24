#!/usr/bin/env python3
"""Forward one native job's matrix to the fixture runner's environment.

The native workflow (.github/workflows/native-scenarios.yml) copies this file
from its own trusted revision before it checks out the tested commit, and runs

  MATRIX_JSON='<the job's matrix>' native_env.py -- sh integration/run.sh

for the runner only: it execs the command with its own environment plus the
job's fixture inputs, so a row's parameters reach the tested runner and never
the environment of a trusted step (the result gate, the evidence collector
or the terminal recorder). This module is the one reading of a matrix into
that environment: scenario_plan.py validate refuses the row parameters it
cannot forward (parameter_problem), scenario_plan.py env prints its result for
a documented reproduction, and the fixture module's catalog tests ask it for
every row they pass through loadProfile (`serve`).

A row parameter p (a lower-case name) reaches the fixture as
CEPH_MSGR_TEST_<P>, its value unchanged, and only when the matrix sets it;
the fixture owns its default. Which parameters exist is the fixture's own
decision: loadEnvironmentProfile refuses a CEPH_MSGR_TEST_ name that no input
of loadProfile reads, and validate passes every row through that admission.
A new fixture input is declared with defineInput
(integration/fixture/input.go) beside the code that reads it, and the rows
set it; it edits nothing here, no workflow line and no field of profile.

The parameters that the workflow bound before this rule (LEGACY) keep their
names and fallbacks exactly; that set is frozen and a new parameter never
joins it (tools/test_native_env.py).

  native_env.py -- COMMAND [ARG ...]   exec COMMAND with MATRIX_JSON's fixture inputs
  native_env.py image                  print the pinned fixture reference
  native_env.py serve                  one JSON matrix per input line, one JSON answer per output line
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

PREFIX = "CEPH_MSGR_TEST_"
PARAMETER = re.compile(r"[a-z][a-z0-9_]{0,63}")

# The declared Ceph releases: one pinned patch per release family. This file is
# the only definition; it is read from this module's own directory, so every
# copy of this module travels with its copy of the file.
RELEASES_FILE = "ceph_releases.json"
RELEASE_FIELDS = {"number", "version", "commit", "image"}


def load_releases(path):
    """(reference family, {family: release}) of a definition file."""
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    problems = release_problems(document)
    if problems:
        raise ValueError("; ".join(problems))
    return document["reference"], {name: dict(entry, family=name) for name, entry in document["releases"].items()}


def release_problems(document):
    """Why a definition is not one consistent pin per family."""
    if not isinstance(document, dict) or set(document) != {"reference", "releases"} or not isinstance(document["releases"], dict):
        return ["the release definition has reference and releases"]
    problems = []
    if not isinstance(document["reference"], str) or document["reference"] not in document["releases"]:
        problems.append("the reference family %r is not declared" % document["reference"])
    for name, entry in document["releases"].items():
        if not re.fullmatch(r"[a-z]{1,32}", name) or not isinstance(entry, dict) or set(entry) != RELEASE_FIELDS:
            problems.append("release %r has not exactly the fields %s" % (name, ", ".join(sorted(RELEASE_FIELDS))))
            continue
        if type(entry["number"]) is not int or not 1 <= entry["number"] <= 255 or not re.fullmatch(r"%s\.2\.(0|[1-9][0-9]*)" % entry["number"], str(entry["version"])):
            problems.append("%s: version %r is not a stable patch of release %r" % (name, entry["version"], entry["number"]))
        if not isinstance(entry["commit"], str) or not re.fullmatch(r"[0-9a-f]{40}", entry["commit"]):
            problems.append("%s: commit %r is not a full SHA" % (name, entry["commit"]))
        if not re.fullmatch(r"quay\.io/ceph/ceph:v%s@sha256:[0-9a-f]{64}" % re.escape(str(entry["version"])), str(entry["image"])):
            problems.append("%s: image %r is not version %s by digest" % (name, entry["image"], entry["version"]))
    for field in ("number", "commit", "image"):
        values = [str(entry[field]).split("@")[-1] for entry in document["releases"].values() if isinstance(entry, dict) and field in entry]
        if len(values) != len(set(values)):
            problems.append("two families share one %s" % field)
    return problems


REFERENCE, RELEASES = load_releases(Path(__file__).with_name(RELEASES_FILE))
COMMIT = RELEASES[REFERENCE]["commit"]
IMAGE = RELEASES[REFERENCE]["image"]
# The row parameter that selects another family than the reference. It is not
# "family", which is the IP family (LEGACY).
RELEASE_PARAM = "ceph"

# Frozen: the matrix parameters the workflow bound one line each before
# forwarding became a rule, in that order, with their variable and fallback.
# These variables are always set, as those lines set them. A new parameter
# never joins this table; it is forwarded by the rule above.
LEGACY = {
    "image": ("CEPH_MSGR_TEST_IMAGE", IMAGE),
    "key": ("CEPH_MSGR_TEST_KEY_TYPE", ""),
    "service": ("CEPH_MSGR_TEST_SERVICE_CIPHER", ""),
    "family": ("CEPH_MSGR_TEST_IP_FAMILY", ""),
    "stress": ("CEPH_MSGR_STRESS_DURATION", ""),
    "managers": ("CEPH_MSGR_TEST_MGR_COUNT", "2"),
    "osd": ("CEPH_MSGR_TEST_OSD", "0"),
    "osd_profile": ("CEPH_MSGR_TEST_OSD_PROFILE", "legacy-v6"),
    "osd_cache_pools": ("CEPH_MSGR_TEST_OSD_CACHE_POOLS", "0"),
    "mgr_service": ("CEPH_MSGR_TEST_MGR_SERVICE", "0"),
    "mds_fresh": ("CEPH_MSGR_TEST_MDS_FRESH", "0"),
    "mds_commands": ("CEPH_MSGR_TEST_MDS_COMMANDS", "0"),
    "mds_sessions": ("CEPH_MSGR_TEST_MDS_SESSIONS", "0"),
    "mds_cephfs": ("CEPH_MSGR_TEST_MDS_CEPHFS", "0"),
    "mds_cephfs_ranks": ("CEPH_MSGR_TEST_MDS_CEPHFS_RANKS", "0"),
    "mds_cephfs_ranks_replay": ("CEPH_MSGR_TEST_MDS_CEPHFS_RANKS_REPLAY", "0"),
    "mds_cephfs_completion": ("CEPH_MSGR_TEST_MDS_CEPHFS_COMPLETION", "0"),
    "mds_cephfs_data": ("CEPH_MSGR_TEST_MDS_CEPHFS_DATA", "0"),
    "rbd": ("CEPH_MSGR_TEST_RBD", "0"),
    "mon_ping": ("CEPH_MSGR_TEST_MON_PING", "0"),
    "rgw_native": ("CEPH_MSGR_TEST_RGW_NATIVE", "0"),
    "test_run": ("CEPH_MSGR_TEST_RUN", ""),
    "test_sequence": ("CEPH_MSGR_TEST_SEQUENCE", ""),
    "capabilities": ("CEPH_MSGR_TEST_CAPABILITIES", ""),
    "osd_store": ("CEPH_MSGR_TEST_OSD_STORE", "memstore"),
    "osd_replicas": ("CEPH_MSGR_TEST_OSD_REPLICAS", "1"),
    "osd_soak": ("CEPH_MSGR_TEST_OSD_SOAK", ""),
    "runtime": ("CEPH_MSGR_TEST_RUNTIME", "container"),
    "race": ("CEPH_MSGR_TEST_RACE", "0"),
    "expiry": ("CEPH_MSGR_TEST_EXPIRE_TICKETS", "0"),
    "idle": ("CEPH_MSGR_TEST_IDLE_SESSIONS", "0"),
    "auth_epoch": ("CEPH_MSGR_TEST_AUTH_EPOCH", "0"),
    "native_mgr_preparation": ("CEPH_MSGR_TEST_NATIVE_MGR_PREPARATION", "0"),
    "short_tickets": ("CEPH_MSGR_TEST_SHORT_TICKETS", "0"),
    "mode_rejection": ("CEPH_MSGR_TEST_MODE_REJECTION", ""),
    "mode": ("CEPH_MSGR_TEST_CONNECTION_MODE", "secure"),
    "mapped": ("CEPH_MSGR_TEST_MAPPED_IPV6", "0"),
}
LEGACY_NAMES = {name: param for param, (name, _) in LEGACY.items()}

# Matrix keys that describe the job, never a fixture input: the planner's own
# (a fixed check's marker, the first row, the rows and the row count of a
# fixture sequence, a long row's job budget, scenario_plan.py
# LONG_ROW_MINUTES, and an architecture request's runner architecture,
# scenario_plan.py ARCHITECTURES), the display release (the image selects
# the daemon) and osd_native_clients=1, with which a row asks the workflow
# to stage the native OSD clients (tools/osd_native_clients.py). A row may
# set release and osd_native_clients; it may not set a planner key.
PLANNER_KEYS = frozenset({"check", "scenario", "scenarios", "sequence_rows", "job_minutes", "arch"})
UNFORWARDED = PLANNER_KEYS | {"release", "osd_native_clients"}

# The fixture inputs the workflow's run step sets itself: the diagnostics
# directory, and the paths of the staged native OSD clients
# (osd_native_clients.CLIENTS), empty for a job that stages none. No row
# parameter may name one; the step's own value reaches the runner unchanged.
RESERVED = frozenset({"CEPH_MSGR_TEST_DIAGNOSTICS", "CEPH_MSGR_TEST_WRITESAME_ORACLE",
                      "CEPH_MSGR_TEST_U64_XATTR_ORACLE", "CEPH_MSGR_TEST_SPARSE_READ_ORACLE",
                      "CEPH_MSGR_TEST_MAPEXT_ORACLE"})


class ForwardingError(Exception):
    pass


def variable(param):
    """The variable that carries a row parameter, or None if it is not one."""
    if param in LEGACY:
        return LEGACY[param][0]
    if param in UNFORWARDED or not isinstance(param, str) or not PARAMETER.fullmatch(param):
        return None
    return PREFIX + param.upper()


def parameter_problem(param):
    """Why a catalog row cannot set param, or None when it can."""
    if not isinstance(param, str) or not PARAMETER.fullmatch(param):
        return "a parameter is a lower-case name of letters, digits and underscores"
    if param in PLANNER_KEYS:
        return "the planner sets it"
    if param in LEGACY or param in UNFORWARDED:
        return None
    name = variable(param)
    if name in RESERVED:
        return "%s is set by the native workflow itself" % name
    if name in LEGACY_NAMES:
        return "%s is the variable of parameter %s" % (name, LEGACY_NAMES[name])
    return None


def selected_release(out):
    """Read the fixture selection and verify it against the staged definitions."""
    pin = json.loads((Path(out) / "ceph-release.json").read_text())
    if not isinstance(pin, dict) or RELEASES.get(pin.get("family")) != pin:
        raise ValueError("fixture release differs from its definition")
    return pin


# The fixture stages this module beside its selection before running any
# oracle. Offline consumers use the repository reference.
ORACLE_RELEASE = (selected_release(Path(__file__).parent) if Path(__file__).with_name("ceph-release.json").exists()
                  else RELEASES[REFERENCE])
REFERENCE_VERSION = RELEASES[REFERENCE]["version"]


def daemon_version(pin):
    return "ceph version {version} ({commit}) {family} (stable)".format(**pin)


REFERENCE_DAEMON = daemon_version(RELEASES[REFERENCE])


def run_release(out, version=None):
    """Validate both daemon version and source before emitting a receipt."""
    pin = selected_release(out)
    if version is None:
        version = (Path(out) / "daemon-version").read_text()
    if len(version) > 512 or version.strip() != daemon_version(pin):
        raise ValueError("daemon version differs from the selected Ceph release")
    return pin


def names_release(pin, version, name):
    """Check VersionHook metadata, including historical patches on the same line."""
    return (name == pin["family"] and isinstance(version, str)
            and bool(re.fullmatch(r"%d\.2\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?" % pin["number"], version)))


def release(params):
    """The declared release a row or job runs on: the reference family's, or
    the one its ceph parameter names. A row never names the reference."""
    name = params.get(RELEASE_PARAM)
    if RELEASE_PARAM not in params:
        if any(params.get("image") == pin["image"] for family, pin in RELEASES.items() if family != REFERENCE):
            raise ForwardingError("a non-reference image requires its declared Ceph family")
        return RELEASES[REFERENCE]
    if not isinstance(name, str) or name == REFERENCE or name not in RELEASES:
        raise ForwardingError("%s=%s is not one of %s" % (RELEASE_PARAM, name, ", ".join(sorted(set(RELEASES) - {REFERENCE}))))
    if params.get("image", RELEASES[name]["image"]) != RELEASES[name]["image"]:
        raise ForwardingError("%s=%s runs on its declared image only" % (RELEASE_PARAM, name))
    return RELEASES[name]


def environment(matrix):
    """{variable: value} that the runner receives for one job's matrix: the
    frozen LEGACY variables first, in their order, then every other
    forwarded parameter in name order."""
    if not isinstance(matrix, dict):
        raise ForwardingError("a job's matrix is a JSON object")
    for param, value in matrix.items():
        if param in UNFORWARDED:
            continue
        problem = parameter_problem(param)
        if problem:
            raise ForwardingError("matrix parameter %r cannot be forwarded: %s" % (param, problem))
        if not isinstance(value, str):
            raise ForwardingError("matrix parameter %s is not a string" % param)
    result = {name: matrix.get(param) or fallback for param, (name, fallback) in LEGACY.items()}
    pin = release(matrix)
    if RELEASE_PARAM in matrix:
        result[LEGACY["image"][0]] = pin["image"]
    for param in sorted(matrix.keys() - LEGACY.keys() - UNFORWARDED):
        result[variable(param)] = matrix[param]
    return result


def runner_environment(base, matrix):
    """base with the job's fixture inputs added; a variable base already sets
    (the workflow's own, RESERVED) is never replaced."""
    forwarded = environment(matrix)
    present = sorted(set(forwarded) & set(base))
    if present:
        raise ForwardingError("the step already sets %s" % ", ".join(present))
    return dict(base, **forwarded)


def serve(lines, output):
    for line in lines:
        try:
            answer = {"environment": environment(json.loads(line))}
        except (ValueError, ForwardingError) as error:
            answer = {"error": str(error)}
        output.write(json.dumps(answer) + "\n")
        output.flush()


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv == ["image"]:
        print(IMAGE)
        return 0
    if argv == ["serve"]:
        serve(sys.stdin, sys.stdout)
        return 0
    if len(argv) < 2 or argv[0] != "--":
        print(__doc__, file=sys.stderr)
        return 2
    try:
        env = runner_environment(dict(os.environ), json.loads(os.environ["MATRIX_JSON"]))
    except KeyError:
        print("native_env: MATRIX_JSON is not set", file=sys.stderr)
        return 2
    except (ValueError, ForwardingError) as error:
        print("native_env: %s" % error, file=sys.stderr)
        return 2
    sys.stdout.flush()
    if os.name == "nt":
        # Windows has no exec that replaces the process: os.execvpe starts a
        # new one and ends this one at once, so the caller would not see the
        # runner's status. Run it and return its status instead.
        return subprocess.call(argv[1:], env=env)
    os.execvpe(argv[1], argv[1:], env)


if __name__ == "__main__":
    sys.exit(main())
