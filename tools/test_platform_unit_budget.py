"""The platform unit job runs the whole tools suite and the product checks
on every OS and Go row within a budget that covers each phase.

The reusable workflow .github/workflows/platform-checks.yml runs the fixed
check `unit` for the periodic run and for `/ci run`. Each of its six rows
(Linux, macOS and Windows; Go 1.25.0 and 1.27.x) runs, in this order:

- the complete tools suite, merge proof included, under Go 1.27.x, which can
  list the fixture module (Go 1.26). Basic CI moves the merge proof to its
  fixture job (CEPH_MSGR_MERGE_PROOF_JOB, test_merge_proof.py); this job
  defers it to no one, so every platform runs it;
- then the matrix Go, checked to be the active toolchain, the product unit
  tests, vet and the pure-Go dependency policy.

The job limit is the bound of the tools suite step plus the bound of the
product unit test step plus a reserve for every other step (checkout, both
setup-go installs, the one Go cache restore and the scheduled save, the
toolchain check, vet, the dependency policy, the failure upload and the post
steps). The observed reserve below was measured when each row ran two cached
setup-go installs; tools/test_workflow_go_cache.py now requires one explicit
restore instead. Each part must exceed the
longest duration observed for it by HEADROOM. Before this check the job had
one 15-minute limit for all of it, and macOS and Windows rows were cancelled
at that limit after or during a passing tools suite.

Observed durations come from the step timestamps of the jobs API for all
unit rows of attempt 1 of runs 50653228907, 50714976615, 51033050630,
51306997302 and 51915177015 (six rows each):

- tools suite step: 486 to 672 s on Linux, 587 to 999 s on macOS and 944 to
  1459 s on Windows when it finished; the Windows 1.27.x row of 51915177015
  was still running at its 25-minute bound and was stopped after 1508 s, so
  1508 s is a lower bound of the worst case;
- product unit test step: 23 to 107 s;
- every other step of a row together: 14 to 94 s.

All of these runs predate the merge proof that runs its two long parts side
by side and the tools tests that parse each module and hash each payload
once. The bound keeps its margin over the longer suite until hosted rows of
the shorter one replace these numbers.

The suite grows with every registration and its duration varies by runner
(944 to 1508 s for the same Windows row across these runs), so the margin is
a ratio, not a fixed number of seconds. Raise a bound with new observations;
do not lower HEADROOM to fit one.
"""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "platform-checks.yml"

OSES = ["ubuntu-24.04", "macos-15", "windows-2025"]
GOS = ["1.25.0", "1.27.x"]
SUITE = "-m unittest discover -s tools -p 'test_*.py'"
PRODUCT_TESTS = "go test -json -fullpath ./..."
# SUITE's pattern matches tools/test_merge_proof.py; these variables of that
# module move the proof to another job or skip it.
DEFERRING = ("CEPH_MSGR_MERGE_PROOF_JOB", "CEPH_MSGR_MERGE_PROOF_NESTED")

# Longest observed seconds (see the module documentation) and the ratio each
# bound must exceed them by.
OBSERVED_TOOLS = 1508
OBSERVED_PRODUCT_TESTS = 107
OBSERVED_OTHER_STEPS = 94
HEADROOM = 1.5


def job(text, name):
    text = text.replace("\r\n", "\n")
    start = re.search(r"(?m)^  %s:\n" % re.escape(name), text)
    if not start:
        return None
    end = re.search(r"(?m)^  \S", text[start.end():])
    return text[start.end():start.end() + end.start()] if end else text[start.end():]


def steps(job_text):
    return re.split(r"(?m)^      - ", job_text)[1:]


def minutes(text, indent):
    found = re.findall(r"(?m)^%stimeout-minutes: (\S+)\s*$" % (" " * indent), text)
    return [int(value) if value.isdigit() else value for value in found]


def problems(text):
    """Why the unit job of a platform workflow text misses a platform,
    a phase, the merge proof or its budget; [] when it does not."""
    unit = job(text, "unit")
    if unit is None:
        return ["no unit job"]
    result = []
    if not re.search(r"(?m)^    if: contains\(fromJSON\(inputs\.matrix\)\.fixed, 'unit'\)\s*$", unit):
        result.append("unit is not selected as the fixed check unit")
    for key, expected in (("os", OSES), ("go", GOS)):
        listed = re.search(r"(?m)^        %s: \[(.*)\]\s*$" % key, unit)
        values = [value.strip().strip("'\"") for value in listed.group(1).split(",")] if listed else None
        if values != expected:
            result.append("matrix %s is not %s" % (key, expected))
    if not re.search(r"(?m)^      fail-fast: false\s*$", unit):
        result.append("one failing row cancels the others")
    if "continue-on-error" in unit:
        result.append("a unit step or row may fail without failing the job")
    for variable in DEFERRING:
        if variable in text:
            result.append("%s moves or skips the merge proof" % variable)

    # The phases, in order: (description, predicate on a step).
    phases = [
        # Its Go cache restore follows it (tools/test_workflow_go_cache.py).
        ("setup-go 1.27.x for the tools suite",
         lambda s: "uses: actions/setup-go@" in s and re.search(r"go-version: '1\.27\.x'", s)),
        ("the whole tools suite", lambda s: SUITE in s),
        ("setup-go of the matrix Go", lambda s: "uses: actions/setup-go@" in s and "go-version: ${{ matrix.go }}" in s),
        ("the matrix Go check", lambda s: "MATRIX_GO: ${{ matrix.go }}" in s),
        ("the product unit tests", lambda s: PRODUCT_TESTS in s),
        ("go vet", lambda s: "go vet ./..." in s),
        ("the dependency policy", lambda s: "tools/product_dependencies.py" in s),
    ]
    all_steps = steps(unit)
    position = -1
    found = {}
    for what, matches in phases:
        indexes = [index for index, step in enumerate(all_steps) if matches(step)]
        if len(indexes) != 1:
            result.append("%s runs %d times, not once" % (what, len(indexes)))
            continue
        if indexes[0] <= position:
            result.append("%s runs out of order" % what)
        position = indexes[0]
        found[what] = all_steps[indexes[0]]
    suite = found.get("the whole tools suite", "")
    if re.search(r" -k\b| -k=", suite):
        result.append("the tools suite deselects tests")
    if re.search(r"(?m)^        if:", suite):
        result.append("the tools suite step is conditional")

    # The budget.
    job_limit = minutes(unit, 4)
    bounded = [(index, minutes(step, 8)) for index, step in enumerate(all_steps) if minutes(step, 8)]
    tools_limit = minutes(suite, 8)
    product_limit = minutes(found.get("the product unit tests", ""), 8)
    if len(job_limit) != 1 or not isinstance(job_limit[0], int):
        return result + ["the job has no fixed timeout-minutes"]
    for limit, what in ((tools_limit, "the tools suite step"), (product_limit, "the product unit test step")):
        if len(limit) != 1 or not isinstance(limit[0], int):
            return result + ["%s has no fixed timeout-minutes" % what]
    if len(bounded) != 2:
        result.append("steps other than the tools suite and product unit tests carry their own bound")
    reserve = job_limit[0] - tools_limit[0] - product_limit[0]
    for what, seconds, observed in (("the tools suite step", tools_limit[0] * 60, OBSERVED_TOOLS),
                                    ("the product unit test step", product_limit[0] * 60, OBSERVED_PRODUCT_TESTS),
                                    ("the reserve of the other steps", reserve * 60, OBSERVED_OTHER_STEPS)):
        if seconds < HEADROOM * observed:
            result.append("%s has %d s, less than %.1f x the observed %d s" % (what, seconds, HEADROOM, observed))
    return result


# The unit job of this workflow before this check: one 15-minute limit for
# the whole row, no step bound.
OLD_UNIT = """jobs:
  unit:
    if: contains(fromJSON(inputs.matrix).fixed, 'unit')
    strategy:
      fail-fast: false
      matrix:
        os: [ubuntu-24.04, macos-15, windows-2025]
        go: ['1.25.0', '1.27.x']
    runs-on: ${{ matrix.os }}
    timeout-minutes: 15
    steps:
      - uses: actions/checkout@v
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
          cache-dependency-path: integration/fixture/go.sum
      - name: Test CI diagnostic tools
        run: |
          "$DIAGNOSTIC_PYTHON" -m unittest discover -s tools -p 'test_*.py'
      - uses: actions/setup-go@v
        with:
          go-version: ${{ matrix.go }}
      - name: Check the matrix Go is the active toolchain
        env:
          MATRIX_GO: ${{ matrix.go }}
        run: go version
      - name: Unit tests with per-test failure annotations
        id: unit_tests
        run: |
          go test -json -fullpath ./... > "$RUNNER_TEMP/go-tests.jsonl" 2>&1
      - run: go vet ./...
      - name: Enforce pure-Go product dependency policy
        run: '"$DIAGNOSTIC_PYTHON" tools/product_dependencies.py'

  fixture-tools:
    if: contains(fromJSON(inputs.matrix).fixed, 'fixture-tools')
"""
BOUNDED_UNIT = OLD_UNIT.replace("    timeout-minutes: 15\n", "    timeout-minutes: 50\n").replace(
    "      - name: Test CI diagnostic tools\n", "      - name: Test CI diagnostic tools\n        timeout-minutes: 40\n").replace(
    "        id: unit_tests\n", "        id: unit_tests\n        timeout-minutes: 5\n")


class PlatformUnitBudgetTest(unittest.TestCase):
    def test_the_workflow_unit_job_passes(self):
        self.assertEqual(problems(WORKFLOW.read_text(encoding="utf-8")), [])

    def test_the_bounded_example_passes(self):
        self.assertEqual(problems(BOUNDED_UNIT), [])

    def test_the_old_single_limit_is_refused(self):
        self.assertEqual(problems(OLD_UNIT), ["the tools suite step has no fixed timeout-minutes"])
        raised = OLD_UNIT.replace("    timeout-minutes: 15\n", "    timeout-minutes: 50\n")
        self.assertEqual(problems(raised), ["the tools suite step has no fixed timeout-minutes"])

    def test_a_short_bound_or_reserve_is_refused(self):
        self.assertEqual(problems(BOUNDED_UNIT.replace("        timeout-minutes: 40\n", "        timeout-minutes: 25\n")),
                         ["the tools suite step has 1500 s, less than 1.5 x the observed 1508 s"])
        self.assertEqual(problems(BOUNDED_UNIT.replace("    timeout-minutes: 50\n", "    timeout-minutes: 46\n")),
                         ["the reserve of the other steps has 60 s, less than 1.5 x the observed 94 s"])
        self.assertEqual(problems(BOUNDED_UNIT.replace("        timeout-minutes: 5\n", "        timeout-minutes: 1\n")),
                         ["the product unit test step has 60 s, less than 1.5 x the observed 107 s"])
        expression = BOUNDED_UNIT.replace("    timeout-minutes: 50\n", "    timeout-minutes: ${{ matrix.minutes }}\n")
        self.assertEqual(problems(expression), ["the job has no fixed timeout-minutes"])

    def test_a_bound_on_another_step_is_refused(self):
        # A third bound would come out of the reserve the other steps share.
        vet = BOUNDED_UNIT.replace("      - run: go vet ./...\n", "      - run: go vet ./...\n        timeout-minutes: 1\n")
        self.assertEqual(problems(vet), ["steps other than the tools suite and product unit tests carry their own bound"])

    def test_a_deferred_or_narrowed_merge_proof_is_refused(self):
        deferred = BOUNDED_UNIT.replace("        run: |\n          \"$DIAGNOSTIC_PYTHON\" -m",
                                        "        env:\n          CEPH_MSGR_MERGE_PROOF_JOB: fixture-static\n"
                                        "        run: |\n          \"$DIAGNOSTIC_PYTHON\" -m")
        self.assertEqual(problems(deferred), ["CEPH_MSGR_MERGE_PROOF_JOB moves or skips the merge proof"])
        narrowed = BOUNDED_UNIT.replace("-p 'test_*.py'", "-p 'test_*.py' -k Schedule")
        self.assertEqual(problems(narrowed), ["the tools suite deselects tests"])
        removed = re.sub(r"(?ms)^      - name: Test CI diagnostic tools\n.*?(?=^      - )", "", BOUNDED_UNIT)
        self.assertEqual(problems(removed)[0], "the whole tools suite runs 0 times, not once")

    def test_a_missing_row_or_phase_order_is_refused(self):
        self.assertEqual(problems(BOUNDED_UNIT.replace("os: [ubuntu-24.04, macos-15, windows-2025]",
                                                       "os: [ubuntu-24.04, windows-2025]")),
                         ["matrix os is not %s" % OSES])
        self.assertEqual(problems(BOUNDED_UNIT.replace("go: ['1.25.0', '1.27.x']", "go: ['1.27.x']")),
                         ["matrix go is not %s" % GOS])
        self.assertEqual(problems(BOUNDED_UNIT.replace("fail-fast: false", "fail-fast: true")),
                         ["one failing row cancels the others"])
        # The tools suite under the matrix Go: Go 1.25.0 cannot list the fixture module.
        first = "      - uses: actions/setup-go@v\n        with:\n          go-version: '1.27.x'\n" \
                "          cache-dependency-path: integration/fixture/go.sum\n"
        moved = BOUNDED_UNIT.replace(first, "").replace("      - name: Check the matrix Go", first + "      - name: Check the matrix Go")
        self.assertIn("the whole tools suite runs out of order", problems(moved))


if __name__ == "__main__":
    unittest.main()
