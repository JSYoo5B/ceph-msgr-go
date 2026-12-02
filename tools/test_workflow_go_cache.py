"""Every workflow restores Go caches once per job and saves them only from
the default branch.

actions/setup-go's own cache restored GOMODCACHE and GOCACHE (`go env`) on
every invocation, whatever cache-dependency-path chose for the key, so a job
with two cached installations extracted a second archive over the module
files the first one had restored, and a job that ran `go install` before a
cached installation did the same: tar failed with `Cannot open: File exists`
and exit code 2, the action logged only a warning and the job went on
without that cache (Basic CI 46115279523 and 46112041149, periodic
46260501378, Code quality 46863801834). Its post step then saved the job's
caches on every event: a pull request into its own merge-ref scope, which no
other pull request can read, and a `/ci run` request (issue_comment or
dispatch, which run in the default branch's scope) caches built from the
requested pull request revision into the scope every pull request reads.

The layout this test requires instead (tools/go_cache.py):

- every actions/setup-go step sets `cache: false`, and no step uses the
  combined actions/cache action, whose post step saves on any event;
- a job restores Go caches at most once: its first setup-go, then
  `tools/go_cache.py locate <family>`, then one actions/cache/restore of the
  located path, key and restore-key prefix, before any other step;
- a job saves them at most once, after that restore, with the same path and
  key, only on the default branch's push or schedule events (TRUSTED), only
  when the restore was not an exact hit, and never when the job failed or was
  cancelled;
- each family has one writing job, and every family a job restores is
  written by some job, so no restore waits on an entry nothing creates;
- the locator comes from the workflow's own revision. A job whose checkouts
  all take the event's revision (the workflow's own) may run the
  workspace's `tools/go_cache.py`. A job that checks out another revision
  (`inputs.ref`, a pull request head, `main`) runs a copy from a checkout of
  `github.workflow_sha`: directly from that checkout's path, or copied from
  it to $RUNNER_TEMP before the tested checkout. The tested revision may
  predate the locator; a `/ci run` request for such a head would otherwise
  fail before its fixture starts.

Go cache steps that bypass the helper (an actions/cache step whose path
names the module or build cache) are refused.
"""
import re
import unittest
from pathlib import Path

from test_workflow_toolchains import jobs, steps

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

TRUSTED = ("github.ref == 'refs/heads/main' && "
           "(github.event_name == 'push' || github.event_name == 'schedule')")
RESTORED = "steps.go_cache_restore.outputs.cache-hit != 'true'"
WITH = {"path": "${{ steps.go_cache.outputs.path }}", "key": "${{ steps.go_cache.outputs.key }}"}
PREFIX = "${{ steps.go_cache.outputs.prefix }}"
GO_PATHS = re.compile(r"go/pkg/mod|go-build|GOMODCACHE|GOCACHE|steps\.go_cache\.outputs")


def field(step, key):
    """A top-level key of a step (its first line or an 8-space line)."""
    match = re.search(r"(?m)^(?:        )?%s: ?(.*?)\s*$" % re.escape(key), step)
    return match.group(1) if match else None


def inputs(step):
    """The `with:` mapping of a step, single-line values only."""
    block = re.search(r"(?ms)^        with:\n(.*?)(?=^        \S|\Z)", step)
    if not block:
        return {}
    return dict(re.findall(r"(?m)^          ([\w-]+): ?(.*?)\s*$", block.group(1)))


def uses(step, action):
    value = field(step, "uses")
    return bool(value) and value.startswith(action + "@")


def is_go_cache(step):
    return GO_PATHS.search(inputs(step).get("path", "")) is not None


LOCATE_COMMAND = re.compile(r"(?m)(\S*?)go_cache\.py\"? locate (.+?)\s*$")
WORKFLOW_SHA = "${{ github.workflow_sha }}"


def locate_family(step):
    match = LOCATE_COMMAND.search(step)
    return match.group(2) if match else None


def locator_problem(where, all_steps, index):
    """Why the locate step at index may run a locator the tested revision
    lacks; None when its source is the workflow's own revision."""
    source = LOCATE_COMMAND.search(all_steps[index]).group(1).lstrip('"')
    before = all_steps[:index]
    checkouts = [inputs(s) for s in before if uses(s, "actions/checkout")]
    trusted = {c.get("path") for c in checkouts if c.get("ref") == WORKFLOW_SHA and c.get("path")}
    if source == "tools/":
        if any("ref" in c for c in checkouts):
            return "%s: runs the tested checkout's locator after checking out another revision" % where
        return None
    if source == "$RUNNER_TEMP/":
        copied = any(re.search(r"(?m)^\s*cp (\S+)/tools/go_cache\.py \"\$RUNNER_TEMP/go_cache\.py\"\s*$", s)
                     and re.search(r"(?m)^\s*cp (\S+)/tools/go_cache\.py", s).group(1) in trusted
                     for s in before)
        if copied:
            return None
    elif source.endswith("/tools/") and source[:-len("/tools/")] in trusted:
        return None
    return "%s: runs a locator that no checkout of the workflow's revision provides" % where


def job_problems(name, job_name, job):
    """(problems, restored family or None, written family or None)."""
    where = "%s %s" % (name, job_name)
    result = []
    all_steps = steps(job)
    setups = [i for i, s in enumerate(all_steps) if uses(s, "actions/setup-go")]
    locates = [i for i, s in enumerate(all_steps) if locate_family(s) is not None]
    restores = [i for i, s in enumerate(all_steps)
                if (uses(s, "actions/cache/restore") or uses(s, "actions/cache")) and is_go_cache(s)]
    saves = [i for i, s in enumerate(all_steps)
             if (uses(s, "actions/cache/save") or uses(s, "actions/cache")) and is_go_cache(s)]
    for i, step in enumerate(all_steps):
        if uses(step, "actions/setup-go") and inputs(step).get("cache") != "false":
            result.append("%s: setup-go step %d caches automatically" % (where, i + 1))
        if uses(step, "actions/cache"):
            result.append("%s: step %d uses actions/cache, which saves on every event" % (where, i + 1))
    for what, found in (("locates", locates), ("restores", restores), ("saves", saves)):
        if len(found) > 1:
            result.append("%s %s Go caches %d times" % (where, what, len(found)))
    family = locate_family(all_steps[locates[0]]) if locates else None
    restored = written = None
    if restores:
        index = restores[0]
        step = all_steps[index]
        expected = dict(WITH, **{"restore-keys": PREFIX})
        if field(step, "id") != "go_cache_restore" or inputs(step) != expected:
            result.append("%s: the Go cache restore is not one restore of the located path, key and prefix" % where)
        if not setups or not locates or index != setups[0] + 2 or locates[0] != setups[0] + 1 \
                or field(all_steps[locates[0]], "id") != "go_cache":
            result.append("%s: the Go cache restore does not directly follow the first setup-go and its locate step"
                          % where)
        restored = family
        problem = locator_problem(where, all_steps, locates[0]) if locates else None
        if problem:
            result.append(problem)
    elif locates:
        result.append("%s: locates Go caches it never restores" % where)
    if saves:
        index = saves[0]
        step = all_steps[index]
        condition = field(step, "if") or ""
        if not restores or index < restores[0]:
            result.append("%s: saves Go caches it did not restore first" % where)
        if inputs(step) != WITH:
            result.append("%s: the Go cache save does not save the located path under the located key" % where)
        if not condition.startswith(TRUSTED + " && ") or RESTORED not in condition:
            result.append("%s: the Go cache save is not limited to default-branch push or schedule runs "
                          "without an exact restore" % where)
        if re.search(r"\b(?:always|failure|cancelled)\(\)", condition) or field(step, "continue-on-error"):
            result.append("%s: the Go cache save runs or fails without the job's checks passing" % where)
        written = family
    return result, restored, written


def problems(workflows):
    """{file name: text} -> every violation of the layout above."""
    result = []
    readers = {}
    writers = {}
    for name, text in sorted(workflows.items()):
        for job_name, job in jobs(text):
            found, restored, written = job_problems(name, job_name, job)
            result += found
            where = "%s %s" % (name, job_name)
            if written is not None:
                writers.setdefault(written, []).append(where)
            elif restored is not None:
                readers.setdefault(restored, []).append(where)
    for family, where in sorted(writers.items()):
        if len(where) > 1:
            result.append("Go cache family %s has %d writers: %s" % (family, len(where), ", ".join(where)))
    for family, where in sorted(readers.items()):
        if family not in writers:
            result.append("Go cache family %s is restored by %s but no job writes it" % (family, ", ".join(where)))
    return result


def repository():
    return {path.name: path.read_text(encoding="utf-8") for path in sorted(WORKFLOWS.glob("*.yml"))}


SETUP = """      - uses: actions/setup-go@v
        with:
          go-version: '%s'
          cache: false
"""
LOCATE = """      - name: Locate the Go caches
        id: go_cache
        run: python3 tools/go_cache.py locate %s
"""
RESTORE = """      - name: Restore the Go caches
        id: go_cache_restore
        uses: actions/cache/restore@v
        with:
          path: ${{ steps.go_cache.outputs.path }}
          key: ${{ steps.go_cache.outputs.key }}
          restore-keys: ${{ steps.go_cache.outputs.prefix }}
"""
SAVE = """      - name: Save the Go caches from the default branch
        if: %s && %s
        uses: actions/cache/save@v
        with:
          path: ${{ steps.go_cache.outputs.path }}
          key: ${{ steps.go_cache.outputs.key }}
""" % (TRUSTED, RESTORED)
TOOLS = "      - run: python3 -m unittest discover -s tools -p 'test_*.py'\n"
PRODUCT = "      - run: go test ./...\n"
# A /ci run job: the tested revision, then the locator from the workflow's.
TESTED = ("jobs:\n  unit:\n    steps:\n      - uses: actions/checkout@v\n        with:\n"
          "          ref: ${{ inputs.ref }}\n"
          "      - uses: actions/checkout@v\n        with:\n          ref: ${{ github.workflow_sha }}\n"
          "          path: .go-cache-locator\n"
          + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE + PRODUCT + SAVE).replace(
    "python3 tools/go_cache.py", "python3 .go-cache-locator/tools/go_cache.py")
COPIED = ("jobs:\n  native:\n    steps:\n      - uses: actions/checkout@v\n        with:\n"
          "          ref: ${{ github.workflow_sha }}\n          path: .trusted\n"
          "      - run: |\n          cp .trusted/tools/go_cache.py \"$RUNNER_TEMP/go_cache.py\"\n"
          "      - uses: actions/checkout@v\n        with:\n          ref: ${{ inputs.ref }}\n"
          + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE + PRODUCT).replace(
    "python3 tools/go_cache.py", "python3 \"$RUNNER_TEMP/go_cache.py\"")

# Basic CI's product job as this test requires it, and as it was before:
# two cached installations, the second restoring over the first.
BASIC = ("jobs:\n  basic:\n    steps:\n      - uses: actions/checkout@v\n"
         + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE + TOOLS + SETUP % "1.25.0" + PRODUCT + SAVE)
READER = ("jobs:\n  native:\n    steps:\n      - uses: actions/checkout@v\n"
          + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE + PRODUCT)
OLD_BASIC = """jobs:
  basic:
    steps:
      - uses: actions/checkout@v
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
          cache-dependency-path: integration/fixture/go.sum
      - run: python3 -m unittest discover -s tools -p 'test_*.py'
      - uses: actions/setup-go@v
        with:
          go-version: '1.25.0'
      - run: go test ./...
"""
# Code quality's vulnerability job before this test: the scanner install
# filled the module cache before the cached installation restored over it.
OLD_VULNERABILITIES = """jobs:
  vulnerabilities:
    steps:
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
          cache: false
      - run: go install golang.org/x/vuln/cmd/govulncheck@v1.9.0
      - uses: actions/setup-go@v
        with:
          go-version: ${{ matrix.go }}
          cache-dependency-path: |
            go.sum
            integration/fixture/go.sum
"""


class WorkflowGoCacheTest(unittest.TestCase):
    def test_the_repository_workflows_follow_the_layout(self):
        workflows = repository()
        self.assertEqual(problems(workflows), [])
        # The jobs this issue was about restore once, and the Linux fixture
        # family they and the native jobs read has its default-branch writer.
        restored = {}
        for name, text in workflows.items():
            for job_name, job in jobs(text):
                _, family, written = job_problems(name, job_name, job)
                restored[(name, job_name)] = (family, written)
        self.assertEqual(restored[("ci.yml", "basic")], ("basic", "basic"))
        self.assertEqual(restored[("ci.yml", "fixture-static")], ("fixture", "fixture"))
        self.assertEqual(restored[("platform-checks.yml", "unit")][1], "platform-unit-${{ matrix.go }}")
        self.assertEqual(restored[("code.yml", "vulnerabilities")][1], "vuln-${{ matrix.id }}")
        for reader in (("native-scenarios.yml", "ceph"), ("rgw-native.yml", "native"), ("periodic.yml", "plan")):
            self.assertEqual(restored[reader], ("fixture", None))

    def test_the_example_layouts_pass(self):
        self.assertEqual(problems({"ci.yml": BASIC}), [])
        self.assertEqual(problems({"ci.yml": BASIC, "n.yml": READER}), [])
        uncached = "jobs:\n  poc:\n    steps:\n" + SETUP % "1.25.0" + PRODUCT + SETUP % "1.27.x" + PRODUCT
        self.assertEqual(problems({"p.yml": uncached}), [])

    def test_the_old_double_restores_are_refused(self):
        self.assertEqual(problems({"ci.yml": OLD_BASIC}),
                         ["ci.yml basic: setup-go step 2 caches automatically",
                          "ci.yml basic: setup-go step 4 caches automatically"])
        self.assertEqual(problems({"code.yml": OLD_VULNERABILITIES}),
                         ["code.yml vulnerabilities: setup-go step 3 caches automatically"])
        combined = BASIC.replace("actions/cache/restore@v", "actions/cache@v")
        self.assertIn("ci.yml basic: step 4 uses actions/cache, which saves on every event", problems({"ci.yml": combined}))

    def test_a_second_or_late_restore_is_refused(self):
        twice = BASIC.replace(PRODUCT, RESTORE.replace("go_cache_restore", "again") + PRODUCT, 1)
        self.assertIn("ci.yml basic restores Go caches 2 times", problems({"ci.yml": twice}))
        late = BASIC.replace(LOCATE % "basic" + RESTORE + TOOLS, TOOLS + LOCATE % "basic" + RESTORE)
        self.assertEqual(problems({"ci.yml": late}),
                         ["ci.yml basic: the Go cache restore does not directly follow the first setup-go "
                          "and its locate step"])
        # Restoring for the second toolchain is as late as after a go install.
        second = BASIC.replace(LOCATE % "basic" + RESTORE, "").replace(
            SETUP % "1.25.0", SETUP % "1.25.0" + LOCATE % "basic" + RESTORE)
        self.assertEqual(problems({"ci.yml": second}),
                         ["ci.yml basic: the Go cache restore does not directly follow the first setup-go "
                          "and its locate step"])
        literal = BASIC.replace(PRODUCT, "      - uses: actions/cache/restore@v\n        with:\n"
                                         "          path: ~/go/pkg/mod\n          key: k\n" + PRODUCT, 1)
        self.assertIn("ci.yml basic restores Go caches 2 times", problems({"ci.yml": literal}))
        unrestored = BASIC.replace(RESTORE, "").replace(SAVE, "")
        self.assertEqual(problems({"ci.yml": unrestored}), ["ci.yml basic: locates Go caches it never restores"])
        other_key = BASIC.replace("          restore-keys: ${{ steps.go_cache.outputs.prefix }}\n",
                                  "          restore-keys: go-\n")
        self.assertEqual(problems({"ci.yml": other_key}),
                         ["ci.yml basic: the Go cache restore is not one restore of the located path, key and prefix"])

    def test_an_untrusted_or_unconditional_save_is_refused(self):
        refused = ["ci.yml basic: the Go cache save is not limited to default-branch push or schedule runs "
                   "without an exact restore"]
        for condition in ("github.ref == 'refs/heads/main' && " + RESTORED,
                          "github.event_name != 'pull_request' && " + RESTORED,
                          "(github.event_name == 'push' || github.event_name == 'schedule') && " + RESTORED,
                          TRUSTED):
            with self.subTest(condition=condition):
                save = BASIC.replace("        if: %s && %s\n" % (TRUSTED, RESTORED), "        if: %s\n" % condition)
                self.assertEqual(problems({"ci.yml": save}), refused)
        always = BASIC.replace(RESTORED, RESTORED + " && always()")
        self.assertEqual(problems({"ci.yml": always}),
                         ["ci.yml basic: the Go cache save runs or fails without the job's checks passing"])
        missing = BASIC.replace("        if: %s && %s\n" % (TRUSTED, RESTORED), "")
        self.assertEqual(problems({"ci.yml": missing}), refused)
        other = BASIC.replace("          key: ${{ steps.go_cache.outputs.key }}\n" + "", "          key: other\n")
        self.assertIn("ci.yml basic: the Go cache save does not save the located path under the located key",
                      problems({"ci.yml": other}))
        early = BASIC.replace(SAVE, "").replace(RESTORE, SAVE + RESTORE)
        self.assertIn("ci.yml basic: saves Go caches it did not restore first", problems({"ci.yml": early}))

    def test_the_locator_comes_from_the_workflow_revision(self):
        self.assertEqual(problems({"t.yml": TESTED}), [])
        self.assertEqual(problems({"t.yml": TESTED, "n.yml": COPIED}), [])
        # The layout of #327's first head: the tested revision's own locator,
        # which a head from before the locator does not have.
        tested = TESTED.replace("python3 .go-cache-locator/tools/go_cache.py", "python3 tools/go_cache.py")
        self.assertEqual(problems({"t.yml": tested}),
                         ["t.yml unit: runs the tested checkout's locator after checking out another revision"])
        unrelated = TESTED.replace("path: .go-cache-locator", "path: .elsewhere")
        untrusted = TESTED.replace("ref: ${{ github.workflow_sha }}", "ref: ${{ inputs.ref }}")
        uncopied = COPIED.replace("cp .trusted/tools/go_cache.py", "cp tools/go_cache.py")
        for name, text in (("t.yml", unrelated), ("t.yml", untrusted), ("n.yml", uncopied)):
            with self.subTest(text=text):
                job = "unit" if name == "t.yml" else "native"
                found = problems({name: text, "w.yml": BASIC} if name == "n.yml" else {name: text})
                self.assertIn("%s %s: runs a locator that no checkout of the workflow's revision provides"
                              % (name, job), found)

    def test_family_ownership(self):
        self.assertEqual(problems({"n.yml": READER}),
                         ["Go cache family basic is restored by n.yml native but no job writes it"])
        self.assertEqual(problems({"a.yml": BASIC, "b.yml": BASIC}),
                         ["Go cache family basic has 2 writers: a.yml basic, b.yml basic"])


if __name__ == "__main__":
    unittest.main()
