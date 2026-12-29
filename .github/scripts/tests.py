#!/usr/bin/env python3
"""Pick native tests by name, make jobs of them, run one job.

A native test names the cluster it needs in its doc comment. One line is one run:

  //ceph:cluster key_type=aes osd=1     run this test on such a cluster
  //ceph:suite ip_family=6              run every test that such a cluster can serve
  func TestCephNameIntegration(t *testing.T) {

A word name=value reaches the fixture as CEPH_MSGR_TEST_NAME=value, and the
fixture owns the defaults (integration/fixture/profile.go and defineInput).
These words are for this script instead:

  since=19               the first Ceph release that can run it
  until=20               the last one
  needs=auth_epoch       only the patches whose MON has an authentication epoch
  manual=1               a long run; only by name
  osd_native_clients=1   compare with the C++ clients (tools/osd_native_clients.py)

Files are named after what they are about, and so are the jobs. The start of a
name that three files share is a topic, and each topic is one job for each
connection mode:

  osd_erasure_copyfrom_pairs_test.go   osd erasure copyfrom (secure)
  rbd_journal_trim_test.go             rbd journal (crc)
  osd_upmap_test.go                    osd (secure), with the other single files
  //ceph:suite in osd_test.go          osd suites (secure)

A selection is a list of words. Each is one of

  smoke           a short test of every area
  all             everything that is not manual
  osd, rbd, ...   the tests of this area
  TestCephOSD*    a test name or a pattern of names, manual tests included

Try it locally:

  tests.py list osd                          what the words mean
  tests.py list --changed origin/develop     what a pull request runs, and why
  tests.py run TestCephMapWait* --release 19.2.8
"""
import argparse
import collections
import fnmatch
import functools
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]

# Supported releases. Pull requests to develop use the first one. Any other
# published patch can be named too; published_releases() asks the registry.
# Quincy is not here because the clients refuse it (issue 950).
DECLARED = json.loads((ROOT / "tools/ceph_releases.json").read_text(encoding="utf-8"))
IMAGES = {release["version"]: release["image"] for name, release in sorted(
    DECLARED["releases"].items(), key=lambda item: (item[0] != DECLARED["reference"], -item[1]["number"]))}
RELEASES = tuple(IMAGES)
# These images have no ceph-dencoder, and the first three no Python 3.7. The
# fixture needs both (issue 967).
TOO_OLD = ("18.2.0", "18.2.1", "18.2.2", "18.2.4", "19.2.0")
OLDEST, NEWEST = (end(release["number"] for release in DECLARED["releases"].values()) for end in (min, max))

# The packages of native tests.
PACKAGES = ("client/control", "daemon/mgr", "integration", "integration/fixture")
AREAS = ("mon", "mgr", "osd", "mds", "rbd", "rgw")  # mon is also for what has no other
SAME_AREA = {"cephfs": "mds"}
SMOKE = re.compile(r"TestCeph(MapWait|MonRole|MgrServiceRegistration|MgrDaemonControl|OSDIO"
                   r"|OSDReplicatedPG|OSDReplyV8|OSDRequestV9|OSDRoleControl|MDSSessions|MDSCephFSData|MDSCephFSInodeRequests"
                   r"|MDSCephFSMultiReconnect|MDSRoleControl|RBDGroupSnapshot)?Integration|TestRGWNativeCheckpointIntegration")
FOR_THIS_SCRIPT = ("since", "until", "needs", "manual", "osd_native_clients")
# These compare the Go client with a C++ client and skip without it.
WITH_NATIVE_CLIENT = re.compile(r"TestCephOSD(WriteSame|U64Xattr|SparseRead|SnapshotSparseRead|SnapshotMapExt)Integration")

RUNNER = "ubuntu-24.04"
MATRIX = 256         # the jobs that GitHub accepts in one matrix
TOPIC_FILES = 3      # that share the start of their names
CASE_MINUTES = 40    # the slowest suite needs 27
JOB_MINUTES = 170    # below the job timeout in the workflows


# --- What exists -----------------------------------------------------------

class Case:
    """One test on one cluster, or one suite."""
    def __init__(self, test, path, suite, words):
        self.test, self.path, self.suite = test, path, suite
        self.name = " ".join([test, *(["suite"] if suite else []), *words])
        self.words = dict(word.split("=", 1) for word in words)
        self.area = area_of(path)
        self.since = int(self.words.get("since", OLDEST))
        self.until = int(self.words.get("until", NEWEST))
        self.manual = "manual" in self.words
        self.needs = self.words.get("needs")
        if self.needs not in (None, "auth_epoch"):
            raise ValueError("%s: %s needs an unknown %s" % (path, test, self.needs))

    def runs_on(self, release):
        # The patches that brought aes256k keys also brought the authentication epoch.
        return self.since <= major(release) <= self.until and (self.needs is None or has_aes256k(release))

    def size(self):
        """Cases that differ only in keys, modes and addresses have the same size."""
        return self.test, self.suite, *(self.words.get(word) for word in ("run", "osd_replicas", "suite_part"))


def area_of(path):
    """The first word of the path that names an area, the file name first."""
    path = Path(path)
    for part in (path.name, *reversed(path.parts[:-1])):
        for word in re.split(r"[_.\-]", part):
            word = SAME_AREA.get(word, word)
            if word in AREAS:
                return word
    return "mon"


def is_native(name):
    return re.fullmatch(r"Test(Ceph|RGWNative)\w*Integration", name) is not None


# A test without a //ceph: line: it runs in the clusters of others, and skips
# before the release that its testcluster.NeedsCeph names.
Other = collections.namedtuple("Other", "path since")


def find_cases():
    """({name: Case}, {test: Other})"""
    cases, others = {}, {}
    for path in (path for package in PACKAGES for path in sorted((ROOT / package).glob("*_test.go"))):
        source, path = path.read_text(encoding="utf-8"), path.relative_to(ROOT).as_posix()
        for doc, name in re.findall(r"((?:^//.*\n)*)^func (Test\w+)\(\w+ \*testing\.T\)", source, re.MULTILINE):
            found = re.findall(r"^//ceph:(cluster|suite)((?: \w+=\S+)*)$", doc, re.MULTILINE)
            if len(found) != len(re.findall("^//ceph:", doc, re.MULTILINE)) or found and not is_native(name):
                raise ValueError("%s: %s has a wrong //ceph: line" % (path, name))
            for kind, words in found:
                case = Case(name, path, kind == "suite", words.split())
                if case.name in cases:
                    raise ValueError("%s: %s is declared twice" % (path, case.name))
                cases[case.name] = case
            if is_native(name) and not found:
                needs = re.search(r"^func %s\(.*\{\n(?:(?!\}).*\n)*?\t(?:testcluster\.)?NeedsCeph\(\w+, (\d+)\)" % name, source, re.MULTILINE)
                others[name] = Other(path, int(needs[1]) if needs else OLDEST)
    return cases, others


# --- What to run -----------------------------------------------------------

def select(words, cases, others, release=RELEASES[0]):
    """{case name: why} for a selection. An unknown word is an error. A name also
    chooses the cases that run a test without its own, if the release can."""
    chosen = {}
    for word in words:
        if word == "smoke":
            found = [name for name, case in cases.items() if SMOKE.fullmatch(case.test) and not case.suite]
        elif word == "all":
            found = [name for name, case in cases.items() if not case.manual]
        elif word.startswith("Test"):
            found = [name for name, case in cases.items() if name == word or fnmatch.fnmatchcase(case.test, word)]
            named = {test: other for test, other in others.items() if fnmatch.fnmatchcase(test, word)}
            found += [case.name for test, other in named.items() if other.since <= major(release)
                      for case in cases_running(test, other.path, cases)]
            if named and not found:
                raise ValueError("%s has no test that runs on %s" % (word, release))
        else:
            found = [name for name, case in cases.items() if case.area == word and not case.manual]
        if not found:
            raise ValueError("no test matches " + repr(word))
        for name in found:
            chosen.setdefault(name, word)
    return chosen


def is_document(path):
    return path.endswith(".md") or path == "LICENSE"


def cases_running(test, path, cases):
    """The cases for a test without a //ceph: line: those whose run= matches it,
    or else the suites of its area."""
    return [case for case in cases.values() if not case.manual and re.search(case.words.get("run", "(?!)"), test)] \
        or [case for case in cases.values() if case.suite and case.area == area_of(path)]


def select_changed(paths, cases, others):
    """{case name: why} for a pull request that changes these paths.

    A file of native tests runs its own cases, and those of other files for its
    tests without one. Any other source runs its whole area.
    """
    if all(is_document(path) for path in paths):
        return {}
    chosen = select(["smoke"], cases, others)
    for path in paths:
        if is_document(path) or re.match(r"\.|Makefile|docs/|tools/(quality|msgrcap)/|tools/(test_.*|.*_native_encoder\..*)", path):
            continue  # tooling and text: smoke shows that the tooling still works
        found = [case for case in cases.values() if case.path == path]
        found += [case for test, other in others.items() if other.path == path for case in cases_running(test, path, cases)]
        if not found and path.endswith("_test.go") and (str(Path(path).parent) not in PACKAGES[:-1]):
            continue  # Code checks run it
        for case in found or [case for case in cases.values() if case.area == area_of(path)]:
            if not case.manual:
                chosen.setdefault(case.name, path)
    return chosen


def changed_paths(base):
    return subprocess.run(["git", "diff", "--name-only", "--no-renames", base + "...HEAD"], cwd=ROOT,
                          check=True, capture_output=True, text=True).stdout.split("\n")[:-1]


# --- The jobs --------------------------------------------------------------

def job(names, title, release, runner=RUNNER):
    """One job. It prints this, so it holds all that a rerun needs."""
    return {"name": title, "cases": sorted(names), "release": release, "runner": runner}


def runnable(chosen, cases, release):
    """The chosen cases that this release runs, from {case name: why}.

    The default release gets every key, mode and address of a test, and so does
    a test that was chosen by name. Otherwise one case of each size is enough.
    Periodic runs the rest. A patch without aes256k keys has the same cluster
    for some cases, which then run once."""
    distinct = {}
    for name in sorted(chosen):
        case = cases[name]
        if case.runs_on(release):
            every = release == RELEASES[0] or chosen[name].startswith("Test")
            distinct.setdefault((case.suite, *sorted(case_environment(case, release).items())) if every else case.size(), name)
    return list(distinct.values())


def topics(paths):
    """{path: topic}. A topic is the longest start of a file name that
    TOPIC_FILES files share, and it begins with the area."""
    words, starts = {}, collections.Counter()
    for path in paths:
        area = area_of(path)
        name = re.sub(r"^integration_|(_integration)?_test\.go$", "", Path(path).name).split("_")
        if SAME_AREA.get(name[0], name[0]) == area:
            name = name[1:]
        words[path] = [area, *name]
        starts.update(tuple(words[path][:end]) for end in range(2, len(words[path]) + 1))
    return {path: " ".join(max((name[:end] for end in range(2, len(name) + 1) if starts[tuple(name[:end])] >= TOPIC_FILES),
                               key=len, default=name[:1])) for path, name in words.items()}


def split(chosen, cases, release, runner=RUNNER):
    """One job for each topic and connection mode. If a job takes too long, name
    some of its files after a topic of their own."""
    named, members = topics({case.path for case in cases.values()}), collections.defaultdict(list)
    for name in runnable(chosen, cases, release):
        case = cases[name]
        topic = case.area + " suites" if case.suite else named[case.path]
        members["%s (%s)" % (topic, case.words.get("connection_mode", "secure"))].append(name)
    return [job(names, title, release, runner) for title, names in sorted(members.items())]


def major(release):
    return int(release.split(".")[0])


def matrix(groups):
    """The matrix of a workflow, from (group, jobs) pairs. GitHub shows each job
    as "workflow / group / name", such as "Tests / 20.2.6 / osd role (crc)", and
    saves its artifact as "20.2.6 osd role (crc)"."""
    entries = [{**entry, "title": group + " / " + entry["name"], "artifact": file_name(group + " " + entry["name"])}
               for group, jobs in groups for entry in jobs]
    if len(entries) > MATRIX:
        raise ValueError("%d jobs are more than the %d of one run" % (len(entries), MATRIX))
    return entries


def file_name(text):
    """The text without what an artifact may not have in a name."""
    return re.sub(r'["<>|*?:/\\]+', "_", text)


def plan(chosen, cases, runner=RUNNER):
    """The matrix that runs the chosen cases of each release."""
    return matrix((release, split(names, cases, release, runner)) for release, names in chosen.items())


# --- Running one job -------------------------------------------------------

def has_aes256k(release):
    """Older patches have no aes256k keys."""
    version = [int(part) for part in release.split(".")]
    return version >= [20, 2, 4] or [19, 2, 6] <= version < [20]


def case_environment(case, release):
    """What the fixture reads for this case (integration/fixture/profile.go)."""
    words = {name: value for name, value in case.words.items() if name not in FOR_THIS_SCRIPT}
    if not has_aes256k(release):
        words.update(key_type="aes", service_cipher="aes")
    if not case.suite:
        words.setdefault("run", "^%s$" % case.test)
    return {"CEPH_MSGR_TEST_" + name.upper(): value for name, value in {"ceph": release, **words}.items()}


@functools.cache
def published_releases():
    """Every patch that the registry has for a supported release and that the
    fixture can start, oldest first."""
    found = set()
    for release in range(OLDEST, max(map(major, RELEASES)) + 1):
        page, more = 1, True
        while more:
            url = ("https://quay.io/api/v1/repository/ceph/ceph/tag/?onlyActiveTags=true&limit=100&page=%d"
                   "&filter_tag_name=like:v%d.2." % (page, release))
            with urllib.request.urlopen(url, timeout=30) as reply:
                answer = json.load(reply)
            found |= {tag["name"][1:] for tag in answer["tags"] if re.fullmatch(r"v%d\.2\.\d+" % release, tag["name"])}
            page, more = page + 1, answer["has_additional"]
    return sorted(found - set(TOO_OLD), key=lambda release: [int(part) for part in release.split(".")])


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


def read_results(lines, case, compared):
    """(problems, skipped tests) of the output of one case.

    The fixture first says which tests each package selects. Each of them needs a
    result. Any test may skip itself on a release that is too early for it
    (testcluster.NeedsCeph). Only a suite may skip others: its cluster cannot
    serve every test."""
    selected, results, problems = [case.test] if case.words.get("rgw_native") else [], {}, []
    running, too_early = "", set()
    for line in lines:
        started = re.match(r"=== (?:RUN|NAME|CONT) +(\S+)", line)
        if started:
            running = started[1]
        elif re.match(r" +\S+_test\.go:\d+: needs Ceph \d+; the cluster runs ", line):
            too_early.add(running)
        announced = re.match(r"Ceph test suite \w+ selects \d+ top-level tests: (.*)", line)
        if announced:
            selected += announced[1].split()
        result = re.match(r"( *)--- (PASS|FAIL|SKIP): (\S+)", line)
        if result and result[2] == "SKIP" and result[3] in too_early:
            results[result[3]] = "SKIP"
        elif result and result[1] and result[2] != "PASS":
            problems.append("%s: %s" % (result[3], result[2].lower()))
        elif result and not result[1]:
            results[result[3]] = result[2]
    for test in selected:
        result = results.get(test, "no result")
        may_skip = test in too_early or case.suite and not (compared and WITH_NATIVE_CLIENT.fullmatch(test))
        if result != "PASS" and not (result == "SKIP" and may_skip):
            problems.append("%s: %s" % (test, result.lower()))
    if "PASS" not in results.values() and not problems:
        problems.append("no test passed")
    return problems, sorted(test for test, result in results.items() if result == "SKIP")


def run_case(case, release, evidence, deadline):
    """Start the cluster of one case and run its tests. Returns its record."""
    compared = "osd_native_clients" in case.words and release == RELEASES[0]
    environment = {name: value for name, value in os.environ.items() if not name.startswith("CEPH_MSGR_")}
    environment.update(case_environment(case, release), CEPH_MSGR_TEST_DIAGNOSTICS=str(evidence),
                       CEPH_MSGR_JOB_DEADLINE=str(int(deadline)), **(native_clients() if compared else {}))
    print("\n=== %s on %s" % (case.name, release), flush=True)
    started, lines = time.monotonic(), []
    with subprocess.Popen(["sh", "integration/run.sh"], cwd=ROOT, env=environment, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace") as process:
        for line in process.stdout:
            print(line, end="", flush=True)
            lines.append(line)
    problems, skipped = read_results(lines, case, compared)
    if process.returncode and not problems:
        problems.append("the fixture exited with %d" % process.returncode)
    return {"result": "fail" if problems else "pass", "seconds": round(time.monotonic() - started),
            "problems": problems, "skipped": skipped, "output": lines}


def evidence_names(names, cases):
    """{case name: directory}: the test, and what tells its clusters apart if the
    job starts several."""
    found = {}
    for name in names:
        case = cases[name]
        others = [cases[other].words.items() for other in names if cases[other].test == case.test]
        own = ["=".join(word) for word in case.words.items() if not all(word in words for words in others)]
        found[name] = file_name(" ".join([case.test, *own]))[:150]
    return found


def fresh_directory(release):
    """A new place for what the tests save on a desk. The fixture refuses to
    write over the files of an earlier run."""
    (ROOT / "artifacts").mkdir(exist_ok=True)
    directory = tempfile.mkdtemp(prefix=time.strftime("%Y%m%d-%H%M%S-") + release + "-", dir=ROOT / "artifacts")
    print("what the tests save is in", directory, flush=True)
    return Path(directory)


def run(entry, cases, output=None):
    """Run one job. Returns the problems, one line each."""
    release, ends = entry["release"], time.time() + JOB_MINUTES * 60
    pull(IMAGES.get(release, "quay.io/ceph/ceph:v" + release))
    evidence = Path(output).resolve().parent if output else fresh_directory(release)
    before, records, problems = docker_resources(), {}, []
    directories = evidence_names(entry["cases"], cases)
    for name in entry["cases"]:
        minutes = JOB_MINUTES if cases[name].manual else CASE_MINUTES
        directory = evidence / directories[name]
        directory.mkdir(parents=True, exist_ok=True)
        records[name] = run_case(cases[name], release, directory, min(ends, time.time() + minutes * 60))
        problems += [name + ": " + problem for problem in records[name]["problems"]]
    # On a desk other work looks like a leftover.
    if os.environ.get("CI"):
        problems += ["left behind: " + item for item in leftovers(before)]
    report(entry, records, problems)
    if output:
        kept = {name: {"result": record["result"], "seconds": record["seconds"]} for name, record in records.items()}
        Path(output).write_text(json.dumps({**entry, "results": kept}, indent=1) + "\n", encoding="utf-8")
    return problems


def report(entry, records, problems):
    """Say what failed where a reader looks first: annotations and the summary."""
    heading = entry["release"] + " " + entry["name"]
    lines = ["### %s: %s" % (heading, "failed" if problems else "passed"), ""]
    lines += ["- %s: %s, %d s%s" % (name, record["result"], record["seconds"], ", %d skipped" % len(record["skipped"])
                                    if record["skipped"] else "") for name, record in records.items()]
    for name, record in records.items():
        if record["problems"]:
            lines += ["", "<details><summary>%s</summary>" % name, "", *("- " + problem for problem in record["problems"]), "",
                      "Run it again: `python3 .github/scripts/tests.py run '%s' --release %s`" % (name, entry["release"]), "",
                      "```", "".join(record["output"][-60:]).rstrip(), "```", "</details>"]
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write("\n".join(lines) + "\n")
    for problem in problems:
        print(("::error title=%s::%s" if os.environ.get("CI") else "%s: %s") % (heading, problem), flush=True)


# --- Commands --------------------------------------------------------------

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
        child.add_argument("words", nargs="*", help="smoke, all, an area, or a test name pattern")
        child.add_argument("--release", action="append", help="Ceph release, or all; default " + RELEASES[0])
        if command != "run":
            child.add_argument("--changed", metavar="BASE", help="what a pull request onto BASE runs")
        if command == "plan":
            child.add_argument("--runner", default=RUNNER)
    child = commands.add_parser("job", help="run one job of a plan")
    child.add_argument("json", help="one entry of the plan")
    child.add_argument("--output", help="write the results to this file, and what the tests saved beside it")
    child = commands.add_parser("env", help="print what the fixture reads for one case, to start its cluster by hand")
    child.add_argument("case", help="a name that list prints")
    child.add_argument("--release", default=RELEASES[0])
    commands.add_parser("cases", help="print every case, and the cases of the other tests, as JSON for the tests of the fixture")
    args = parser.parse_args(argv)
    cases, others = find_cases()
    if args.command == "job":
        return 1 if run(json.loads(args.json), cases, args.output) else 0
    if args.command == "cases":
        print(json.dumps({"cases": [{"name": case.name, "test": case.test, "since": case.since,
                                     "env": case_environment(case, RELEASES[0])} for case in cases.values()],
                          "others": {test: [case.name for case in cases_running(test, other.path, cases)]
                                     for test, other in others.items()}}))
        return 0
    if args.command == "env":
        if args.case not in cases:
            parser.error("no case " + repr(args.case))
        for name, value in case_environment(cases[args.case], args.release).items():
            print("export %s='%s'" % (name, value))
        return 0
    releases = [r for value in args.release or RELEASES[:1] for r in (RELEASES if value == "all" else (value,))]
    try:
        if args.command != "run" and args.changed:
            chosen = dict.fromkeys(releases, select_changed(changed_paths(args.changed), cases, others))
        else:
            chosen = {release: select(args.words, cases, others, release) for release in releases}
    except ValueError as error:
        parser.error(str(error))
    if args.command == "list":
        chosen = chosen[releases[0]]
        for name in sorted(chosen, key=lambda name: (cases[name].area, name)):
            print("%-4s %s   (%s)" % (cases[name].area, name, chosen[name]))
        print("%d tests" % len(chosen))
        return 0
    if args.command == "run":
        if not args.words:
            parser.error("name the tests to run")
        jobs = [job(names, "%d tests" % len(names), release) for release in releases if (names := runnable(chosen[release], cases, release))]
        return 1 if not jobs or any([run(entry, cases) for entry in jobs]) else 0
    write_output("jobs", json.dumps(plan(chosen, cases, args.runner)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
