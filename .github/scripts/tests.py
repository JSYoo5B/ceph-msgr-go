#!/usr/bin/env python3
"""Pick native tests by name, make jobs of them, run one job.

A native test names the cluster it needs in its doc comment. One line is one run:

  //ceph:cluster key_type=aes osd=1     run this test on such a cluster
  //mixed:cluster ceph=19.2.8 peers_ceph=17.2.8   run on two pinned releases
  //ceph:suite ip_family=6              run every test that such a cluster can serve
  func TestCephNameIntegration(t *testing.T) {

A test without a line runs in the suites of its area, or where run= names it. It
may skip only in a suite with partial=1, so it cannot skip everywhere unnoticed.

A word name=value reaches the fixture as CEPH_MSGR_TEST_NAME=value, and the
fixture owns the defaults (integration/fixture/profile.go and defineInput).
These words are for this script instead:

  since=20               the first Ceph release that can run it, with the reason above
  manual=1               a long run; only by name
  partial=1              a suite that cannot serve every test of its area
  osd_native_clients=1   compare with the C++ clients (tools/osd_native_clients.py)

A test that others start, such as one in a suite, names its first release itself:
testcluster.NeedsCeph(t, 20) is its first statement.

The clusters of a file that imports a package of daemon/, or lies in one, start
with Tentacle without since=: SPEC.md supports the daemon roles from there on. So
do those of a test with ErasureOptimized in its name, for the optimized
erasure-coded pools that Tentacle introduced.

Files are named after what they are about, and so are the jobs. The start of a
name that three files share is a topic, and each topic is one job for each
connection mode:

  osd_erasure_copyfrom_chunks_test.go  osd erasure copyfrom (secure)
  rbd_journal_trim_test.go             rbd journal (crc)
  osd_upmap_test.go                    osd (secure), with the other single files
  osd_erasure_failover_long_test.go    osd erasure failover (secure), alone
  //ceph:suite in osd_test.go          osd suites ipv6 replicated failures (secure)

The suites of an area are one job for each kind of cluster in SUITE_KINDS. A file
named *_long_test.go is a job of its own. A job takes about 20 minutes, whoever
asks for it and however many others there are.

A selection is a list of words. Each is one of

  smoke           a short test of every area
  mixed           the automatic mixed clusters with this MON patch
  all             everything that is not manual
  osd, rbd, ...   the tests of this area
  TestCephOSD*    a test name or a pattern of names, manual tests included

Try it locally:

  tests.py list osd                          what the words mean
  tests.py list --changed origin/develop     what a pull request runs, and why
  tests.py run TestCephMapWait* --release 20.2.4
"""
import argparse
import collections
import fnmatch
import functools
import http.client
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]

# The packages of native tests.
PACKAGES = ("client/control", "daemon/mgr", "integration", "integration/fixture")
AREAS = ("mon", "mgr", "osd", "mds", "rbd", "rgw")  # mon is also for what has no other

# Keep the encoder pins intact when a comparison moves the full CI run.
PINNED = json.loads((ROOT / "tools/ceph_releases.json").read_text(encoding="utf-8"))
PINNED.update(json.loads((ROOT / "integration/fixture/ci_patches.json").read_text(encoding="utf-8")))
IMAGES = {pin["version"]: pin["image"] for key in ("releases", "ci", "probes") for pin in PINNED[key].values()}
DEFAULT = PINNED["releases"][PINNED["reference"]]["version"]
FULL = {**PINNED["releases"], **PINNED["ci"]}
RELEASES = {DEFAULT: AREAS, **{pin["version"]: AREAS for pin in reversed(FULL.values())}}
PROBES = [pin["version"] for pin in PINNED["probes"].values()]
# Older supported patches remain selectable by name. They never expand "all".
FIRST = ("17.2.8", "18.2.7", "19.2.8", "20.2.4", "21.2.2")
NUMBERS = {release["number"] for release in PINNED["releases"].values()}

SAME_AREA = {"cephfs": "mds"}
SMOKE = re.compile(r"TestCeph(MapWait|MonRole|MgrServiceRegistration|MgrDaemonControl|OSDIO"
                   r"|OSDReplicatedPG|OSDReplyV8|OSDRequestV9|OSDRoleControl|MDSSessions|MDSCephFSData|MDSCephFSInodeRequests"
                   r"|MDSCephFSMultiReconnect|MDSRoleControl|RBDGroupSnapshot)?Integration|TestRGWNativeCheckpointIntegration")
# Erasure-coded pools have allow_ec_optimizations from Tentacle on. A test that
# creates one with it says so in its name.
ERASURE_OPTIMIZED_SINCE = 20
# SPEC.md supports the daemon roles from Tentacle on, and earlier releases only for
# clients. A test of a role uses the packages of daemon/.
DAEMON_ROLES_SINCE = 20
LOCAL_IMPORT = re.compile(r'^(?:import )?\s*(?:\w+ )?"github\.com/JSYoo5B/ceph-msgr-go/([\w/]+)"', re.MULTILINE)
USES_DAEMON_ROLE = re.compile(r'^(?:import )?\s*(?:\w+ )?"github\.com/JSYoo5B/ceph-msgr-go/daemon/', re.MULTILINE)
FOR_THIS_SCRIPT = ("since", "manual", "partial", "osd_native_clients")
# These tests require the Go assertions even without the C++ clients. The clients
# are built for the default release only.
WITH_NATIVE_CLIENT = re.compile(r"TestCephOSD(WriteSame|U64Xattr|SparseRead|SnapshotSparseRead|SnapshotMapExt)Integration")

# What tells the suites of an area apart in the names of their jobs: the word of a
# //ceph:suite line that starts with this, and what the name says for it.
SUITE_KINDS = {"key_type=aes": "aes", "service_cipher=": "mixed ciphers", "ip_family=6": "ipv6", "runtime=host": "host", "race=1": "race",
               "osd_replicas=3": "replicated", "suite_part=failures": "failures", "suite_part=operations": "operations", "osd_soak=": "soak"}

RUNNER = "ubuntu-24.04"
MATRIX = 256         # the jobs that GitHub accepts in one matrix; a run can have several
OUTPUTS = 1000000    # bytes in UTF-16 that GitHub accepts as the outputs of one job
ARGUMENT = 131072    # bytes that Linux accepts in one variable or argument
RUNNERS = 32         # of the account that one run takes at a time
TOPIC_FILES = 3      # that share the start of their names
CASE_MINUTES = 40    # the slowest suite needs 23
JOB_MINUTES = 170    # below the job timeout in the workflows
CHANGED_CASES = 25   # of changed test files in one push; a test of the suites needs 21


# --- What exists -----------------------------------------------------------

def mixed_patches(words):
    """Resolve the two pinned images against the full CI patches, leaving probes alone."""
    roles = {key: value for key, value in words.items() if key.endswith("_ceph")}
    if not roles and "ceph" not in words:
        return {}
    primary = words.get("ceph")
    if not roles or primary not in IMAGES:
        raise ValueError("a mixed cluster needs a pinned ceph= and a peer")
    for role, patch in roles.items():
        if patch not in IMAGES or role not in {"peers_ceph", "mgr_ceph", "osd_ceph", "mds_ceph", "oracle_ceph",
                                               "destination_ceph", "rgw_ceph", "upgrade_ceph"}:
            raise ValueError("unknown mixed image %s=%s" % (role, patch))
        gap = number(primary) - number(patch)
        if abs(gap) > 2 or gap < 0 and role not in {"destination_ceph", "upgrade_ceph", "oracle_ceph"}:
            raise ValueError("unsupported %s=%s with MON %s" % (role, patch, primary))
    if "destination_ceph" in roles and (len(roles) != 1 or words.get("capabilities") != "rbd-mirror"
                                        or min(map(number, (primary, roles["destination_ceph"]))) < 19):
        raise ValueError("a second site requires the Squid or later RBD mirror checkpoint")
    if "rgw_ceph" in roles and (len(roles) != 1 or words.get("rgw_native") != "1" or number(roles["rgw_ceph"]) < 19):
        raise ValueError("a separate gateway requires an RGW checkpoint on Squid or later")
    if "upgrade_ceph" in roles and (len(roles) != 1 or number(primary) not in (17, 19)
                                    or number(roles["upgrade_ceph"]) != number(primary) + 2):
        raise ValueError("unsupported upgrade path")
    if len({primary, *roles.values()}) != 2:
        raise ValueError("a mixed case must name two different patches")
    # Follow the full patch of each family when CI advances independently
    # of the retained encoder pins. A manual run can still name the old pin.
    def current(patch):
        return max((r for r in RELEASES if number(r) == number(patch) and r in IMAGES), key=version, default=patch)
    resolved = {key: current(value) for key, value in {"ceph": primary, **roles}.items()}
    if len(set(resolved.values())) != 2:
        raise ValueError("mixed images resolve to the same patch")
    return resolved


class Case:
    """One test on one cluster, or one suite."""
    def __init__(self, test, path, suite, words, needs=0, since=0):
        self.test, self.path, self.suite = test, path, suite
        self.name = " ".join([test, *(["suite"] if suite else []), *words])
        self.words = dict(word.split("=", 1) for word in words)
        self.mixed = mixed_patches(self.words)
        if self.mixed and "manual" in self.words:
            self.mixed = {key: self.words[key] for key in self.mixed}
        elif self.mixed:
            self.words.update(self.mixed)
            self.name = " ".join([test, *("%s=%s" % item for item in self.words.items())])
        self.area = area_of(path)
        self.kinds = [kind for start, kind in SUITE_KINDS.items() if any(word.startswith(start) for word in words)]
        self.manual = "manual" in self.words
        self.since = max(since, ERASURE_OPTIMIZED_SINCE if "ErasureOptimized" in test else 0,
                         first_release(self.words.get("since")))         # of the cluster
        self.needs = needs                                               # of the test itself, by NeedsCeph

    def runs_on(self, release):
        return (self.area in areas_on(release) and self.since <= number(release)
                and self.words.get("ceph", release) == release)


# A test without a //ceph: line, which runs in the clusters of others.
Other = collections.namedtuple("Other", "path needs", defaults=[0])


def number(release):
    return int(release.split(".")[0])


def version(release):
    return tuple(map(int, release.split(".")))


def pinned_before(release):
    """The last full or first supported patch that is not later than this patch of the same
    release, or None if the tests do not run on it."""
    if not re.fullmatch(r"[0-9]+\.2\.[0-9]+", release):
        return None
    return max((pinned for pinned in (*RELEASES, *FIRST) if number(pinned) == number(release) and version(pinned) <= version(release)),
               key=version, default=None)


def areas_on(release):
    """The areas that run on a patch: those of the pinned one before it."""
    if release in RELEASES or release in FIRST:
        return RELEASES.get(release, AREAS)
    pinned = pinned_before(release)
    if not pinned:
        raise ValueError("the tests run on Ceph %s and later patches of these releases, not on %r" % (", ".join(FIRST), release))
    return RELEASES.get(pinned, AREAS)


@functools.cache
def published(major):
    """The tags of a Ceph release in its registry, without their v. If they
    cannot be read, this is an error: a missing patch and an unknown one differ."""
    try:
        found = set()
        for page in range(1, 6):  # a limit for a list that does not end
            with urllib.request.urlopen("https://quay.io/api/v1/repository/ceph/ceph/tag/?onlyActiveTags=true&limit=100"
                                        "&page=%d&filter_tag_name=like:v%d.2." % (page, major), timeout=10) as reply:
                answer = json.load(reply)
            tags, more = answer["tags"], answer["has_additional"]
            if not isinstance(tags, list) or not all(isinstance(tag["name"], str) for tag in tags) or not isinstance(more, bool):
                raise ValueError("its answer is not a list of tags")
            found.update(tag["name"].removeprefix("v") for tag in tags)
            if not more:
                return found
        raise ValueError("too many pages")
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as error:
        raise ValueError("the Ceph registry could not be read (%s), so only %s can run now" % (
            getattr(error, "reason", error), ", ".join(RELEASES))) from error


def first_release(text):
    """The number of a release that since= or NeedsCeph names, or 0 for none."""
    if text is not None and text not in map(str, NUMBERS):
        raise ValueError("%s is no Ceph release of tools/ceph_releases.json" % text)
    return int(text or 0)


def area_of(path, default="mon"):
    """The first word of the path that names an area, the file name first."""
    path = Path(path)
    for part in (path.name, *reversed(path.parts[:-1])):
        for word in re.split(r"[_.\-]", part):
            word = SAME_AREA.get(word, word)
            if word in AREAS:
                return word
    return default


def is_native(name):
    return re.fullmatch(r"Test(Ceph|RGWNative)\w*Integration", name) is not None


# Comment workflows parse PR sources with the base branch's planner.
# Keep mixed pairs out of the grammar of single-release planners.
DIRECTIVE = re.compile(r"^//(?:ceph|mixed):", re.MULTILINE)
DECLARATION = re.compile(r"^//(ceph|mixed):(cluster|suite)((?: \w+=\S+)*)$", re.MULTILINE)


def find_cases():
    """({name: Case}, {test: Other})"""
    cases, others = {}, {}
    for path in (path for package in PACKAGES for path in sorted((ROOT / package).glob("*_test.go"))):
        source, path = path.read_text(encoding="utf-8"), path.relative_to(ROOT).as_posix()
        limits = dict(re.findall(r"^func (Test\w+)\(t \*testing\.T\) \{\n(?:\t//.*\n)*\ttestcluster\.NeedsCeph\(t, (\d+)\)",
                                 source, re.MULTILINE))
        if len(limits) != source.count("NeedsCeph(") or not all(map(is_native, limits)):
            raise ValueError(path + ": NeedsCeph must be the first statement of a native test")
        since = DAEMON_ROLES_SINCE if path.startswith("daemon/") or USES_DAEMON_ROLE.search(source) else 0
        lines = len(DIRECTIVE.findall(source))
        for doc, name in re.findall(r"((?:^//.*\n)*)^func (Test\w+)\(\w+ \*testing\.T\)", source, re.MULTILINE):
            needs = first_release(limits.get(name))
            found = DECLARATION.findall(doc)
            if len(found) != len(DIRECTIVE.findall(doc)) or found and not is_native(name):
                raise ValueError("%s: %s has a wrong cluster or suite declaration" % (path, name))
            lines -= len(found)
            for namespace, kind, words in found:
                case = Case(name, path, kind == "suite", words.split(), needs, since)
                if bool(case.mixed) != (namespace == "mixed"):
                    raise ValueError("%s: %s needs //%s:cluster" % (path, name, "mixed" if case.mixed else "ceph"))
                if case.mixed and (case.suite or not case.runs_on(case.words["ceph"]) or case.needs > number(case.words["ceph"])):
                    raise ValueError("unsupported mixed cluster " + case.name)
                if case.name in cases:
                    raise ValueError("%s: %s is declared twice" % (path, case.name))
                cases[case.name] = case
            if is_native(name) and not found:
                others[name] = Other(path, needs)
        if lines:
            raise ValueError(path + ": a cluster or suite declaration belongs to no native test")
    return cases, others


# --- What to run -----------------------------------------------------------

def select(words, cases, others, release=DEFAULT):
    """{case name: why} for a selection. A word that starts no test on this
    release is an error, and so is one that names a test or an area that does not
    run there. smoke, all and an area mean the tests that do. A name also chooses
    the cases that run a test without its own.

    Every way to name a release comes through here, so this is where a patch that
    is too early or not published is refused."""
    chosen, areas = {}, areas_on(release)
    if release not in RELEASES and release not in FIRST and release not in published(number(release)):
        raise ValueError("the Ceph registry has no " + release)
    for word in words:
        named, late = [], set()
        if word == "smoke":
            found = [name for name, case in cases.items() if is_smoke(case) and case.area in areas]
        elif word == "mixed":
            found = [name for name, case in cases.items() if case.mixed and not case.manual and case.area in areas]
        elif word == "all":
            found = [name for name, case in cases.items() if not case.manual and case.area in areas]
        elif word.startswith("Test"):
            own = [name for name, case in cases.items() if fnmatch.fnmatchcase(case.test, word)]
            found = [name for name in cases if name == word] + own
            named = [test for test in others if fnmatch.fnmatchcase(test, word)]
            starts = {test: cases_running(test, others[test].path, cases, release) for test in named}
            # A test that some of its clusters can run is not late.
            late = {cases[name].test for name in found}.difference(cases[name].test for name in found if cases[name].since <= number(release))
            late |= {cases[name].test for name in own if cases[name].needs > number(release)}
            late |= {test for test in named if others[test].needs > number(release) or not starts[test]}
            found += [case.name for test in named for case in starts[test]]
        else:
            found = [name for name, case in cases.items() if case.area == word and not case.manual]
        absent = sorted({cases[name].area for name in found}.union(area_of(others[test].path) for test in named).difference(areas))
        if absent:
            raise ValueError("%s needs %s, and %s runs only %s" % (word, ", ".join(absent), release, ", ".join(areas)))
        if late:
            raise ValueError("%s needs a later release than %s for %s" % (word, release, ", ".join(sorted(late))))
        if not found and not named:
            raise ValueError("no test matches " + repr(word))
        found = [name for name in found if cases[name].runs_on(release)]
        if not found:
            raise ValueError("%s has no test that runs on %s" % (word, release))
        for name in found:
            chosen.setdefault(name, word)
    return chosen


def probe_cases(cases):
    """One declared client cluster per operation, without suites or shared runs."""
    wanted = {"TestCephIntegration", "TestCephMapWaitIntegration", "TestCephOSDReplicatedPGIntegration",
              "TestCephMDSSessionsIntegration"}
    oldest = min(map(number, PROBES))
    chosen = [case for case in cases.values() if case.test in wanted and not case.suite and not case.manual
              and "run" not in case.words and case.words.get("ip_family", "4") == "4"
              and max(case.since, case.needs) <= oldest]
    if len(chosen) != len(wanted) or {case.test for case in chosen} != wanted:
        raise ValueError("expected exactly one dial, map, replicated I/O and CephFS session probe")
    return [case.name for case in chosen]


def is_document(path):
    return path.endswith(".md") or path == "LICENSE"


def cases_running(test, path, cases, release=DEFAULT):
    """The cases for a test without a //ceph: line: those whose run= matches it,
    or else the suites of its area. Only those that start by this release count, so
    the suites have the test where every case that names it starts later."""
    started = [case for case in cases.values() if not case.mixed and case.since <= number(release)]
    return [case for case in started if not case.manual and re.search(case.words.get("run", "(?!)"), test)] \
        or [case for case in started if case.suite and case.area == area_of(path)]


def tests_served(case, cases, others, release=DEFAULT):
    """The tests without a //ceph: line that this suite may not skip."""
    if not case.suite or "partial" in case.words:
        return set()
    return {test for test, other in others.items() if case in cases_running(test, other.path, cases, release)}


def is_smoke(case):
    return not case.mixed and SMOKE.fullmatch(case.test) is not None and not case.suite


def select_changed(paths, cases, others, release=DEFAULT):
    """{case name: why} for a pull request that changes these paths: smoke, and
    the eligible cases of the changed test files (one sample over the cap).

    A push never runs a whole area, which takes hours. /ci require does that for
    the change that needs it. Nobody named smoke here, so a release without a
    smoke test in its areas runs only the changed files.
    """
    select([], cases, others, release)  # refuses a release that the tests do not run on
    chosen, own = {name: "smoke" for name, case in cases.items() if is_smoke(case) and case.runs_on(release)}, {}
    if all(is_document(path) for path in paths):
        return {}
    for path in paths:
        found = [case for case in cases.values() if case.path == path]
        found += [case for test, other in others.items() if other.path == path for case in cases_running(test, path, cases, release)]
        for case in found:
            if not case.manual and case.runs_on(release) and case.name not in chosen:
                own.setdefault(case.name, path)
    if len(own) > CHANGED_CASES:
        # Keep one changed case. Prefer a single test to a suite, a job
        # that can run alongside smoke, then a smaller OSD topology. Break
        # ties by name so reruns and local plans agree.
        busy = {entry["name"] for entry in split(chosen, cases, release)}
        shared = {name for entry in split(own, cases, release) if entry["name"] in busy for name in entry["cases"]}
        sample = min(own, key=lambda name: (cases[name].suite, name in shared, "osd_replicas" in cases[name].words, name))
        print("::notice::Sampled 1 of %d changed cases beyond smoke (limit %d). "
              "Ask for more with /ci require." % (len(own), CHANGED_CASES), file=sys.stderr)
        own = {sample: own[sample]}
    return {**chosen, **own}


def changed_plan(paths, cases, others, releases):
    """Add only matching mixed rows, including those outside the smoke release."""
    chosen = {release: select_changed(paths, cases, others, release) for release in releases}
    fixture = next((path for path in paths if not is_document(path) and
                    (path.startswith(("integration/fixture/", "internal/testcluster/"))
                     or path in {"integration/cluster.sh", "integration/osd-fixture.sh", "tools/native_env.py"})), None)
    for name, case in cases.items():
        if not case.mixed or case.manual:
            continue
        shared = next((other.path for test, other in others.items()
                       if other.path in paths and re.search(case.words.get("run", "(?!)"), test)), None)
        if fixture or shared or case.path in paths:
            chosen.setdefault(case.words["ceph"], {})[name] = fixture or shared or case.path
    return chosen


def native_areas(cases, others, release):
    """Areas that run each file. A run= can put a test in a different area
    from its file name."""
    native = collections.defaultdict(set)
    for case in cases.values():
        if not case.manual and case.runs_on(release):
            native[case.path].add(case.area)
    for test, other in others.items():
        native[other.path].update(case.area for case in cases_running(test, other.path, cases, release))
    return native


def affected_areas(paths, cases, others, release):
    """Areas to suggest, never a selection. Helpers can affect every
    native area in their package regardless of the file name. The fixture
    starts every cluster, while only the fixture tests RGW directly."""
    native = native_areas(cases, others, release)
    by_package = collections.defaultdict(set)
    for peer, areas in native.items():
        by_package[Path(peer).parent.as_posix()].update(areas)
    product = set(AREAS) - {"rgw"}
    packages, affected = set(), set()
    for path in paths:
        if is_document(path):
            continue
        package = Path(path).parent.as_posix()
        area = area_of(path, None)
        # Helpers can share a file with native cases and serve any area
        # in the package. The fixture also launches tests in other packages.
        if path.startswith("integration/fixture/") or path == "integration/run.sh":
            affected.update(AREAS)
        elif path.endswith("_test.go"):
            affected.update(by_package[package])
        elif path.startswith("integration/") or path.endswith(("_oracle.py", "_native.py")) or path == "tools/native_env.py":
            affected.update({area} if area else product)
        elif path in ("go.mod", "go.sum"):
            affected.update(product)
        elif path.endswith(".go") and not path.startswith(("tools/", ".github/")):
            packages.add(package)

    # For example, RBD and CephFS data tests import client/osd. Also
    # include direct users of helper packages such as internal/testcluster.
    if not packages:
        return affected
    users = collections.defaultdict(set)
    for path, areas in native.items():
        source = (ROOT / path).read_text(encoding="utf-8")
        for package in LOCAL_IMPORT.findall(source):
            users[package].update(areas)
    for package in packages:
        role = area_of(package, None)
        if role:
            affected.update(users[package] | {role})
        elif package.startswith(("client/", "daemon/")) or "test" in package:
            affected.update(users[package] or product)
        else:
            # Imports alone miss indirect users of shared lower layers.
            affected.update(product)
    return affected


def plan_summary(paths, cases, others, chosen, release):
    """Only suggest areas with automatic cases outside this plan."""
    affected = affected_areas(paths, cases, others, release)
    lines = []
    for area in areas_on(release):
        if area not in affected:
            continue
        eligible = {name for name, case in cases.items() if case.area == area and not case.manual and case.runs_on(release)}
        missing = eligible.difference(chosen)
        if missing:
            command = "/ci require " + area + (" on " + release if release != DEFAULT else "")
            lines.append("- %s: %d of %d cases outside the plan. `%s`" % (area, len(missing), len(eligible), command))
    if not lines:
        return ""
    return "\n".join(["### Affected native areas on Ceph " + release, "",
                      "To require a full area, comment on the pull request.", "", *lines, ""])


def changed_paths(base):
    return subprocess.run(["git", "diff", "--name-only", "--no-renames", base + "...HEAD"], cwd=ROOT,
                          check=True, capture_output=True, text=True).stdout.split("\n")[:-1]


# --- The jobs --------------------------------------------------------------

def job(names, title, release, runner=RUNNER):
    """One job. It prints this, so it holds all that a rerun needs."""
    names = sorted(names)
    # Periodic jobs can sample several topics. Keep every peer patch
    # visible even when the job did not come through split().
    peers = {value for name in names for key, _, value in (word.partition("=") for word in name.split())
             if key.endswith("_ceph") and value != release and value not in title}
    if peers:
        title += " with " + ", ".join(sorted(peers, key=version))
    return {"name": title, "cases": names, "release": release, "runner": runner}


def topics(paths):
    """{path: topic}. A topic is the longest start of a file name that
    TOPIC_FILES files share, and it begins with the area. The topic of a file
    named *_long_test.go is its whole name before that."""
    words, starts = {}, collections.Counter()
    for path in paths:
        area = area_of(path)
        name = re.sub(r"^integration_|(_integration)?(_long)?_test\.go$", "", Path(path).name).split("_")
        if SAME_AREA.get(name[0], name[0]) == area:
            name = name[1:]
        words[path] = [area, *name]
        starts.update(tuple(words[path][:end]) for end in range(2, len(words[path]) + 1))
    return {path: " ".join(name if path.endswith("_long_test.go") else max((name[:end] for end in range(2, len(name) + 1) if starts[tuple(name[:end])] >= TOPIC_FILES),
                               key=len, default=name[:1])) for path, name in words.items()}


def split(chosen, cases, release, runner=RUNNER):
    """One job for each topic, or kind of suite, and connection mode. If a job
    takes more than about 20 minutes, name some of its files after a topic of
    their own, or name a long file *_long_test.go."""
    named, members = topics({case.path for case in cases.values()}), collections.defaultdict(list)
    for name in chosen:
        case = cases[name]
        topic = " ".join([case.area, "suites", *case.kinds]) if case.suite else named[case.path]
        if case.mixed:
            topic += " with " + next(v for v in case.mixed.values() if v != release)
        members["%s (%s)" % (topic, case.words.get("connection_mode", "secure"))].append(name)
    return [job(names, title, release, runner) for title, names in sorted(members.items())]


def matrix(groups):
    """The jobs of one matrix, from (group, jobs) pairs. GitHub shows each job
    as "workflow / group / name", such as "Tests / 20.2.6 / osd role (crc)", and
    saves its artifact as "20.2.6 osd role (crc)"."""
    entries = [{**entry, "title": group + " / " + entry["name"], "artifact": artifact_name(group + " " + entry["name"])}
               for group, jobs in groups for entry in jobs]
    if len(entries) > MATRIX:
        raise ValueError("%d jobs are more than the %d of one matrix" % (len(entries), MATRIX))
    return entries


def artifact_name(text):
    """The text with every character that an artifact may not have in its name as
    %XX. Two texts never get one name: a job finds its entry of the plan by it."""
    return re.sub(r'[%"<>|*?:/\\\r\n]', lambda found: "%%%02X" % ord(found[0]), text)


def file_name(text):
    """The text without what a file in an artifact may not have in its name."""
    return re.sub(r'["<>|*?:/\\]+', "_", text)


def divide(groups, cases, runner=RUNNER):
    """The groups of a run, from (group, chosen, release) tuples. Each group is a
    matrix of its own in native-jobs.yml, so MATRIX does not limit the run. All
    groups run at once and share RUNNERS by their number of jobs."""
    planned = [{"name": group, "jobs": matrix([(group, split(chosen, cases, release, runner))])} for group, chosen, release in groups]
    planned = [group for group in planned if group["jobs"]]
    if len(planned) > MATRIX:  # they are a matrix too
        raise ValueError("%d selections are more than the %d of one run" % (len(planned), MATRIX))
    total = sum(len(group["jobs"]) for group in planned)
    shares = [max(1, RUNNERS * len(group["jobs"]) // total) for group in planned]
    while sum(shares) > max(RUNNERS, len(shares)):
        shares[shares.index(max(shares))] -= 1
    planned = [{**group, "parallel": share} for group, share in zip(planned, shares)]
    check_outputs(outline(planned))
    return planned


def outline(groups):
    """What the matrices of a run need, as JSON. The cases are most of a plan and
    do not fit in the outputs of a job, so save hands them over in a file."""
    return json.dumps([{**group, "jobs": [{key: entry[key] for key in ("name", "runner", "artifact")} for entry in group["jobs"]]}
                       for group in groups])


def save(groups, path):
    """The jobs of a plan with all that they need, for native-jobs.yml."""
    Path(path).write_text(json.dumps(jobs_of(groups)) + "\n", encoding="utf-8")


def check_outputs(*texts):
    if sum(len(text.encode("utf-16-le")) for text in texts) > OUTPUTS:
        raise ValueError("this needs more jobs than one run can have: ask for less at a time")


def jobs_of(groups):
    return [entry for group in groups for entry in group["jobs"]]


def plan(chosen, cases, runner=RUNNER):
    """The groups that run the chosen cases of each release."""
    return divide([(release, names, release) for release, names in chosen.items()], cases, runner)


# --- Running one job -------------------------------------------------------

def case_environment(case, release):
    """What the fixture reads for this case (integration/fixture/profile.go)."""
    words = {name: value for name, value in case.words.items() if name not in FOR_THIS_SCRIPT}
    if release in PROBES:
        # The older images lack the AES256K bootstrap options.
        words.setdefault("key_type", "aes")
    if not case.suite:
        words.setdefault("run", "^%s$" % case.test)
    return {"CEPH_MSGR_TEST_" + name.upper(): value for name, value in {"ceph": release, **words}.items()}


def pull(image, attempts=4):
    """docker pull with retries: a registry error must not look like a test failure."""
    for attempt in range(1, attempts + 1):
        if subprocess.run(["docker", "pull", "--quiet", image], stdout=subprocess.DEVNULL).returncode == 0:
            return
        if attempt < attempts:
            time.sleep(5 * attempt)
    raise SystemExit("cannot pull " + image)


def docker_resources():
    commands = (("container", "ls", "--all"), ("network", "ls"), ("volume", "ls"))
    return {command[0] + " " + name for command in commands
            for name in subprocess.run(["docker", *command, "--quiet"], check=True,
                                       capture_output=True, text=True).stdout.split()}


def leftovers(before, seconds=60):
    """What the tests left behind once Ryuk had time to remove it."""
    deadline = time.monotonic() + seconds
    while (left := docker_resources() - before) and time.monotonic() < deadline:
        time.sleep(2)
    return sorted(left)


def native_clients():
    """The fixture inputs that name the C++ clients of the default release. They
    are built once, in a container of its image, and kept."""
    sys.path.insert(0, str(ROOT / "tools"))
    import osd_native_clients
    return osd_native_clients.prepared(ROOT, Path.home() / ".cache/ceph-msgr-native-clients")


def read_results(lines, case, compared, served=()):
    """(problems, skipped tests, {test: the release it needs}) of the output of one case.

    The fixture first says which tests each package selects. Each of them needs a
    result. A test may skip because of testcluster.NeedsCeph, and the third value
    names it. For another reason only a suite may skip some, but not the tests that
    it has to serve: other areas have clusters for the rest."""
    selected, results, problems, late = [case.test] if case.words.get("rgw_native") else [], {}, [], {}
    for line in lines:
        announced = re.match(r"Ceph test suite \w+ selects \d+ top-level tests: (.*)", line)
        if announced:
            selected += announced[1].split()
        limited = re.match(r" +\S+_test\.go:\d+: (\S+) needs Ceph (\d+), and the cluster runs ", line)
        if limited:
            late[limited[1]] = int(limited[2])
        result = re.match(r"( *)--- (PASS|FAIL|SKIP): (\S+)", line)
        if result and result[1] and result[2] != "PASS":
            problems.append("%s: %s" % (result[3], result[2].lower()))
        elif result and not result[1]:
            results[result[3]] = result[2]
        if compared and "C++ comparison omitted:" in line:
            problems.append(line.strip())
    for test in selected:
        result = results.get(test, "no result")
        needs_client = WITH_NATIVE_CLIENT.fullmatch(test) is not None
        may_skip = test in late or case.suite and not needs_client and test not in served
        if result != "PASS" and not (result == "SKIP" and may_skip):
            problems.append("%s: %s" % (test, result.lower()))
    if "PASS" not in results.values() and not problems:
        problems.append("no test passed")
    return problems, sorted(test for test, result in results.items() if result == "SKIP" and test not in late), late


def run_case(case, release, evidence, deadline, served=()):
    """Start the cluster of one case and run its tests. Returns its record."""
    compared = "osd_native_clients" in case.words and release == DEFAULT
    environment = {name: value for name, value in os.environ.items() if not name.startswith("CEPH_MSGR_")}
    # An exported tree has no Git metadata. The soak fixture validates
    # this revision and checks it against HEAD when running in a checkout.
    if "osd_soak" in case.words and "CEPH_MSGR_TEST_SOURCE_SHA" in os.environ:
        environment["CEPH_MSGR_TEST_SOURCE_SHA"] = os.environ["CEPH_MSGR_TEST_SOURCE_SHA"]
    environment.update(case_environment(case, release), CEPH_MSGR_TEST_DIAGNOSTICS=str(evidence),
                       CEPH_MSGR_JOB_DEADLINE=str(int(deadline)), **(native_clients() if compared else {}))
    print("\n=== %s on %s" % (case.name, release), flush=True)
    started, lines = time.monotonic(), []
    with subprocess.Popen(["sh", "integration/run.sh"], cwd=ROOT, env=environment, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace") as process:
        for line in process.stdout:
            print(line, end="", flush=True)
            lines.append(line)
    problems, skipped, late = read_results(lines, case, compared, served)
    if process.returncode and not problems:
        problems.append("the fixture exited with %d" % process.returncode)
    return {"result": "fail" if problems else "pass", "seconds": round(time.monotonic() - started),
            "problems": problems, "skipped": skipped, "late": late, "output": lines}


def evidence_names(names, cases):
    """{case name: directory}: the test, and what tells its clusters apart if the
    job starts several."""
    found = {}
    for name in names:
        case = cases[name]
        others = [cases[other].name.split() for other in names if cases[other].test == case.test]
        own = [word for word in name.split()[1:] if not all(word in words for words in others)]
        found[name] = file_name(" ".join([case.test, *own]))[:150]
    return found


def fresh_directory(release):
    """A new place for what the tests save on a desk. The fixture refuses to
    write over the files of an earlier run."""
    (ROOT / "artifacts").mkdir(exist_ok=True)
    directory = tempfile.mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-") + release + "-", dir=ROOT / "artifacts")
    print("what the tests save is in", directory, flush=True)
    return Path(directory)


def pull_images(entry, cases):
    release = entry["release"]
    patches = {release}
    for name in entry["cases"]:
        case = cases[name]
        if case.mixed:
            if case.words["ceph"] != release:
                raise ValueError("job for %s contains a mixed case for %s" % (release, case.words["ceph"]))
            patches.update(case.mixed.values())
    for patch in sorted(patches):
        pull(IMAGES.get(patch, "quay.io/ceph/ceph:v" + patch))


def run(entry, cases, others, output=None, *, local=False):
    """Run one job. Returns the problems, one line each."""
    release = entry["release"]
    ends = float("inf") if local else time.time() + JOB_MINUTES * 60
    pull_images(entry, cases)
    evidence = Path(output).resolve().parent if output else fresh_directory(release)
    before, records, problems = docker_resources(), {}, []
    directories = evidence_names(entry["cases"], cases)
    for name in entry["cases"]:
        minutes = JOB_MINUTES if cases[name].manual else CASE_MINUTES
        directory = evidence / directories[name]
        directory.mkdir(parents=True, exist_ok=True)
        records[name] = run_case(cases[name], release, directory, min(ends, time.time() + minutes * 60),
                                 tests_served(cases[name], cases, others, release))
        problems += [name + ": " + problem for problem in records[name]["problems"]]
    # On a desk other work looks like a leftover.
    if os.environ.get("CI"):
        problems += ["left behind: " + item for item in leftovers(before)]
    report(entry, records, problems)
    if output:
        kept = {name: {"result": record["result"], "seconds": record["seconds"]} for name, record in records.items()}
        finished = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        Path(output).write_text(json.dumps({**entry, "finished": finished, "results": kept}, indent=1) + "\n", encoding="utf-8")
    return problems


def report(entry, records, problems):
    """Say what failed where a reader looks first: annotations and the summary."""
    heading = entry["release"] + " " + entry["name"]
    lines = ["### %s: %s" % (heading, "failed" if problems else "passed"), ""]
    for name, record in records.items():
        lines.append("- %s: %s, %d s" % (name, record["result"], record["seconds"])
                     + (", %d skipped" % len(record["skipped"]) if record["skipped"] else "")
                     + "".join(", without %s, which needs Ceph %d" % test for test in sorted(record["late"].items())))
    for name, record in records.items():
        if record["problems"]:
            rerun = "run '%s' --release %s" % (name, entry["release"])
            if entry["release"] in PROBES:
                rerun = "job " + shlex.quote(json.dumps({**entry, "cases": [name]}))
            lines += ["", "<details><summary>%s</summary>" % name, "", *("- " + problem for problem in record["problems"]), "",
                      "Run it again: `python3 .github/scripts/tests.py %s`" % rerun, "",
                      "```", "".join(record["output"][-60:]).rstrip(), "```", "</details>"]
    write_summary("\n".join(lines) + "\n")
    for problem in problems:
        print(("::error title=%s::%s" if os.environ.get("CI") else "%s: %s") % (heading, problem), flush=True)


# --- Commands --------------------------------------------------------------

def write_summary(text):
    if text and os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(text)


def write_output(name, value):
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write("%s=%s\n" % (name, value))
    else:
        print(value)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for command, text in (("list", "print the chosen tests"), ("plan", "print the jobs of a CI run"),
                          ("run", "run the chosen tests here")):
        child = commands.add_parser(command, help=text)
        child.add_argument("words", nargs="*", help="smoke, mixed, all, an area, or a test name pattern")
        child.add_argument("--release", action="append", help="Ceph release, or all for %s; default %s" % (", ".join(RELEASES), DEFAULT))
        if command != "run":
            child.add_argument("--changed", metavar="BASE", help="what a pull request onto BASE runs")
        if command == "plan":
            child.add_argument("--runner", default=RUNNER)
            child.add_argument("--output", help="write the jobs to this file, and only the outline of the groups to the outputs of the step")
    child = commands.add_parser("job", help="run one job of a plan")
    child.add_argument("json", help="one entry of the plan")
    child.add_argument("--output", help="write the results to this file, and what the tests saved beside it")
    child = commands.add_parser("env", help="print what the fixture reads for one case, to start its cluster by hand")
    child.add_argument("case", help="a name that list prints")
    child.add_argument("--release", default=DEFAULT)
    commands.add_parser("probes", help="print the advisory jobs before wire changes")
    commands.add_parser("cases", help="print every case, and the cases of the other tests, as JSON for the tests of the fixture")
    args = parser.parse_args(argv)
    cases, others = find_cases()
    if args.command == "probes":
        names = probe_cases(cases)
        entries = matrix((release, [job(names, "client upgrade", release)]) for release in PROBES)
        write_output("probes", json.dumps(entries))
        return 0
    if args.command == "job":
        return 1 if run(json.loads(args.json), cases, others, args.output) else 0
    if args.command == "cases":
        print(json.dumps({"cases": [{"name": case.name, "test": case.test, "since": case.since, "env": case_environment(case, DEFAULT)}
                                    for case in cases.values()],
                          "others": {test: [case.name for case in cases_running(test, other.path, cases)] for test, other in others.items()},
                          "needs": {**{case.test: case.needs for case in cases.values()}, **{test: other.needs for test, other in others.items()}}}))
        return 0
    if args.command == "env":
        if args.case not in cases:
            parser.error("no case " + repr(args.case))
        try:
            select([args.case], cases, others, args.release)
        except ValueError as error:
            parser.error(str(error))
        for name, value in case_environment(cases[args.case], args.release).items():
            print("export %s='%s'" % (name, value))
        return 0
    releases = [r for value in args.release or [DEFAULT] for r in (RELEASES if value == "all" else (value,))]
    groups = []
    try:
        if args.command != "run" and args.changed:
            paths = changed_paths(args.changed)
            chosen = changed_plan(paths, cases, others, releases)
            for release, names in chosen.items():
                summary = plan_summary(paths, cases, others, names, release)
                if summary and args.command == "list":
                    print(summary)
                else:
                    write_summary(summary)
        elif not args.words:
            parser.error("name the tests")
        else:
            chosen = {release: select(args.words, cases, others, release) for release in releases}
        if args.command == "plan":
            groups = plan(chosen, cases, args.runner)
    except ValueError as error:
        parser.error(str(error))
    if args.command == "list":
        for release, names in chosen.items():
            for name in sorted(names, key=lambda name: (cases[name].area, name)):
                print("%-4s %s   (%s)" % (cases[name].area, name, names[name]))
            print("%d tests on %s" % (len(names), release))
        return 0
    if args.command == "run":
        jobs = [job(chosen[release], "%d tests" % len(chosen[release]), release) for release in releases]
        return 1 if any([run(entry, cases, others, local=True) for entry in jobs]) else 0
    if args.output:
        save(groups, args.output)
    write_output("groups", outline(groups) if args.output else json.dumps(groups))
    return 0


if __name__ == "__main__":
    sys.exit(main())
