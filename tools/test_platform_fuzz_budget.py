"""The platform fuzz job runs the whole tools suite, compiled fuzz discovery
and every registered fuzz target at the CI fuzz time within a budget that
covers each phase.

The reusable workflow .github/workflows/platform-checks.yml runs the fixed
check `fuzz` for the periodic run and for `/ci run`. Its one Linux row runs,
in this order:

- the complete tools suite, merge proof included, under Go 1.27.x (nothing
  defers the proof; see tools/test_platform_unit_budget.py);
- tools/fuzz_targets.py run: compiled discovery compared with the registered
  inventory (.github/scenarios/fuzz-targets.json), then every registered
  target, one after another, for CI_FUZZTIME each, bounded per target by
  TARGET_GO_TIMEOUT and TARGET_PROCESS_TIMEOUT;
- the upload of the fuzz results and target event logs, whatever happened.

The job limit is the bound of the tools suite step plus the bound of the fuzz
runner step plus a reserve for every other step (checkout, setup-go, the Go
cache restore and the scheduled save, the merge proof failure upload, the
evidence upload and the post steps). Each part must exceed the longest duration observed for it by
HEADROOM; the fuzz runner's part grows with the number of registered targets.
Before this check the job had one 20-minute limit for all of it, and the
periodic run 46260501378 was cancelled at that limit just after its last
target passed.

Observed durations come from the step timestamps of the jobs API and the
timestamped job logs of the periodic fuzz jobs of runs 42471693228,
43707334578, 45018133357 and 46260501378 (attempt 1 each, 26 targets each),
and, for the tools suite, the Linux unit rows of the same command on the same
runner image in 46260501378/1, 46617509124/1, 46637055311/1,
46680993278/1, 46710254093/1, 46716019325/1 and 46722167588/1:

- tools suite step: 37 to 629 s in the fuzz job (the suite gained the merge
  proof between 43707334578 and 45018133357), 442 to 671 s in the Linux
  unit rows;
- compiled discovery, from the start of the runner step to its "Verified"
  line: 3 to 31 s;
- the targets after discovery: 549.5 to 561.1 s for 26 targets, at most
  21.6 s per target on average (each fuzzes 20 s; the first one of a run,
  which builds the cache, takes up to 33.2 s);
- every other step of the job together: at most 83 s (setup-go took 78 s in
  42471693228).

Raise a bound with new observations; do not lower HEADROOM to fit one, and
do not shorten CI_FUZZTIME or drop targets to fit a bound.
"""
import math
import re
import unittest

import fuzz_targets
import test_platform_unit_budget as unit_budget

WORKFLOW = unit_budget.WORKFLOW
SUITE = "python3 -m unittest discover -s tools -p 'test_*.py'"
RUNNER = 'python3 tools/fuzz_targets.py run --output "$RUNNER_TEMP/fuzz-results"'
EVIDENCE = "path: ${{ runner.temp }}/fuzz-results/"

# Longest observed seconds (see the module documentation) and the ratio each
# bound must exceed them by.
OBSERVED_TOOLS = 671
OBSERVED_DISCOVERY = 31
OBSERVED_SECONDS_PER_TARGET = 22
OBSERVED_OTHER_STEPS = 83
HEADROOM = unit_budget.HEADROOM


def runner_seconds(targets):
    """The fuzz runner time to budget for this many registered targets."""
    return OBSERVED_DISCOVERY + OBSERVED_SECONDS_PER_TARGET * targets


def problems(text, targets):
    """Why the fuzz job of a platform workflow text misses a phase, a target
    or its budget for this many registered targets; [] when it does not."""
    fuzz = unit_budget.job(text, "fuzz")
    if fuzz is None:
        return ["no fuzz job"]
    result = []
    if not re.search(r"(?m)^    if: contains\(fromJSON\(inputs\.matrix\)\.fixed, 'fuzz'\)\s*$", fuzz):
        result.append("fuzz is not selected as the fixed check fuzz")
    if not re.search(r"(?m)^    runs-on: ubuntu-latest\s*$", fuzz):
        result.append("fuzz does not run on ubuntu-latest")
    if "continue-on-error" in fuzz:
        result.append("a fuzz step may fail without failing the job")
    for variable in unit_budget.DEFERRING:
        if variable in fuzz:
            result.append("%s moves or skips the merge proof" % variable)

    # The phases, in order: (description, predicate on a step).
    phases = [
        ("setup-go 1.27.x", lambda s: "uses: actions/setup-go@" in s and re.search(r"go-version: '1\.27\.x'", s)),
        ("the whole tools suite", lambda s: SUITE in s),
        ("the fuzz runner", lambda s: "tools/fuzz_targets.py" in s),
        ("the fuzz evidence upload", lambda s: "uses: actions/upload-artifact@" in s and EVIDENCE in s),
    ]
    all_steps = unit_budget.steps(fuzz)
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
    runner = found.get("the fuzz runner", "")
    if runner and not re.search(r"(?m)^        run: %s\s*$" % re.escape(RUNNER), runner):
        # Exactly the command: no --fuzztime (CI_FUZZTIME is the default), no
        # target selection, verify before run.
        result.append("the fuzz runner is not exactly %s" % RUNNER)
    for what in ("the whole tools suite", "the fuzz runner"):
        if re.search(r"(?m)^        if:", found.get(what, "")):
            result.append("%s step is conditional" % what)
    evidence = found.get("the fuzz evidence upload", "")
    if evidence and not re.search(r"(?m)^        if: always\(\)\s*$", evidence):
        result.append("the fuzz evidence upload does not run always()")

    # The budget.
    job_limit = unit_budget.minutes(fuzz, 4)
    bounded = [index for index, step in enumerate(all_steps) if unit_budget.minutes(step, 8)]
    tools_limit = unit_budget.minutes(suite, 8)
    runner_limit = unit_budget.minutes(runner, 8)
    if len(job_limit) != 1 or not isinstance(job_limit[0], int):
        return result + ["the job has no fixed timeout-minutes"]
    for limit, what in ((tools_limit, "the tools suite step"), (runner_limit, "the fuzz runner step")):
        if len(limit) != 1 or not isinstance(limit[0], int):
            return result + ["%s has no fixed timeout-minutes" % what]
    if len(bounded) != 2:
        result.append("steps other than the tools suite and fuzz runner carry their own bound")
    reserve = job_limit[0] - tools_limit[0] - runner_limit[0]
    for what, seconds, observed in (("the tools suite step", tools_limit[0] * 60, OBSERVED_TOOLS),
                                    ("the fuzz runner step for %d targets" % targets, runner_limit[0] * 60,
                                     runner_seconds(targets)),
                                    ("the reserve of the other steps", reserve * 60, OBSERVED_OTHER_STEPS)):
        if seconds < HEADROOM * observed:
            result.append("%s has %d s, less than %.1f x the observed %d s" % (what, seconds, HEADROOM, observed))
    return result


# The fuzz job of this workflow before this check: one 20-minute limit for
# the whole job, no step bound.
OLD_FUZZ = """jobs:
  fuzz:
    if: contains(fromJSON(inputs.matrix).fixed, 'fuzz')
    runs-on: ubuntu-latest
    timeout-minutes: 20
    steps:
      - uses: actions/checkout@v
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
      - name: Test development crash metadata selection
        id: tools_suite
        env:
          CEPH_MSGR_MERGE_PROOF_EVIDENCE: ${{ runner.temp }}/merge-proof
        run: python3 -m unittest discover -s tools -p 'test_*.py'
      - name: Preserve failed merge proof runs
        if: failure() && steps.tools_suite.outcome == 'failure'
        uses: actions/upload-artifact@v
        with:
          path: ${{ runner.temp }}/merge-proof/
      - name: Run every registered compiled fuzz target
        run: python3 tools/fuzz_targets.py run --output "$RUNNER_TEMP/fuzz-results"
      - name: Preserve fuzz execution evidence
        if: always()
        uses: actions/upload-artifact@v
        with:
          name: fuzz-results
          path: ${{ runner.temp }}/fuzz-results/

  windows-ceph:
    if: contains(fromJSON(inputs.matrix).fixed, 'windows-ceph')
"""
BOUNDED_FUZZ = OLD_FUZZ.replace("    timeout-minutes: 20\n", "    timeout-minutes: 45\n").replace(
    "        id: tools_suite\n", "        id: tools_suite\n        timeout-minutes: 20\n").replace(
    "      - name: Run every registered compiled fuzz target\n",
    "      - name: Run every registered compiled fuzz target\n        timeout-minutes: 20\n")


class PlatformFuzzBudgetTest(unittest.TestCase):
    def test_the_workflow_fuzz_job_passes_for_every_registered_target(self):
        targets = len(fuzz_targets.inventory(fuzz_targets.ROOT))
        self.assertEqual(problems(WORKFLOW.read_text(encoding="utf-8"), targets), [])

    def test_the_runner_keeps_the_ci_fuzz_time_and_per_target_bounds(self):
        # The budget assumes 20 s of fuzzing per target; a shorter time would
        # fit the bound by fuzzing less. Each target's own bounds stay above
        # it, so a stalled target is recorded as a timeout, not as a pass.
        self.assertEqual(fuzz_targets.CI_FUZZTIME, "20s")
        self.assertEqual(fuzz_targets.TARGET_GO_TIMEOUT, "90s")
        self.assertEqual(fuzz_targets.TARGET_PROCESS_TIMEOUT, 120)

    def test_the_bounded_example_passes(self):
        self.assertEqual(problems(BOUNDED_FUZZ, 26), [])

    def test_the_old_single_limit_is_refused(self):
        self.assertEqual(problems(OLD_FUZZ, 26), ["the tools suite step has no fixed timeout-minutes"])
        raised = OLD_FUZZ.replace("    timeout-minutes: 20\n", "    timeout-minutes: 45\n")
        self.assertEqual(problems(raised, 26), ["the tools suite step has no fixed timeout-minutes"])

    def test_a_short_bound_or_reserve_is_refused(self):
        tools = BOUNDED_FUZZ.replace("        id: tools_suite\n        timeout-minutes: 20\n",
                                     "        id: tools_suite\n        timeout-minutes: 15\n")
        self.assertEqual(problems(tools, 26), ["the tools suite step has 900 s, less than 1.5 x the observed 671 s"])
        self.assertEqual(problems(BOUNDED_FUZZ.replace("    timeout-minutes: 45\n", "    timeout-minutes: 41\n"), 26),
                         ["the reserve of the other steps has 60 s, less than 1.5 x the observed 83 s"])
        runner = BOUNDED_FUZZ.replace("fuzz target\n        timeout-minutes: 20\n", "fuzz target\n        timeout-minutes: 14\n")
        self.assertEqual(problems(runner.replace("    timeout-minutes: 45\n", "    timeout-minutes: 39\n"), 26),
                         ["the fuzz runner step for 26 targets has 840 s, less than 1.5 x the observed 603 s"])
        expression = BOUNDED_FUZZ.replace("    timeout-minutes: 45\n", "    timeout-minutes: ${{ inputs.minutes }}\n")
        self.assertEqual(problems(expression, 26), ["the job has no fixed timeout-minutes"])

    def test_the_runner_bound_grows_with_the_registered_targets(self):
        # 20 minutes cover 34 targets at the observed rate, not 35.
        largest = max(n for n in range(1, 100) if 1200 >= HEADROOM * runner_seconds(n))
        self.assertEqual(largest, 34)
        self.assertEqual(problems(BOUNDED_FUZZ, 34), [])
        self.assertEqual(problems(BOUNDED_FUZZ, 35),
                         ["the fuzz runner step for 35 targets has 1200 s, less than 1.5 x the observed 801 s"])

    def test_a_bound_on_another_step_is_refused(self):
        setup = BOUNDED_FUZZ.replace("          go-version: '1.27.x'\n",
                                     "          go-version: '1.27.x'\n        timeout-minutes: 1\n")
        self.assertEqual(problems(setup, 26), ["steps other than the tools suite and fuzz runner carry their own bound"])

    def test_a_deferred_or_narrowed_tools_suite_is_refused(self):
        deferred = BOUNDED_FUZZ.replace("          CEPH_MSGR_MERGE_PROOF_EVIDENCE:",
                                        "          CEPH_MSGR_MERGE_PROOF_JOB: fixture-static\n"
                                        "          CEPH_MSGR_MERGE_PROOF_EVIDENCE:")
        self.assertEqual(problems(deferred, 26), ["CEPH_MSGR_MERGE_PROOF_JOB moves or skips the merge proof"])
        narrowed = BOUNDED_FUZZ.replace("-p 'test_*.py'", "-p 'test_*.py' -k Fuzz")
        self.assertEqual(problems(narrowed, 26), ["the tools suite deselects tests"])
        removed = re.sub(r"(?ms)^      - name: Test development crash metadata selection\n.*?(?=^      - )", "", BOUNDED_FUZZ)
        self.assertEqual(problems(removed, 26)[0], "the whole tools suite runs 0 times, not once")

    def test_a_shortened_selected_or_conditional_runner_is_refused(self):
        expected = ["the fuzz runner is not exactly %s" % RUNNER]
        self.assertEqual(problems(BOUNDED_FUZZ.replace("--output", "--fuzztime 1s --output"), 26), expected)
        self.assertEqual(problems(BOUNDED_FUZZ.replace("fuzz_targets.py run", "fuzz_targets.py verify"), 26), expected)
        conditional = BOUNDED_FUZZ.replace("fuzz target\n        timeout-minutes: 20\n",
                                           "fuzz target\n        if: github.event_name == 'schedule'\n"
                                           "        timeout-minutes: 20\n")
        self.assertEqual(problems(conditional, 26), ["the fuzz runner step is conditional"])

    def test_lost_evidence_or_a_soft_failure_is_refused(self):
        self.assertEqual(problems(BOUNDED_FUZZ.replace("        if: always()\n", "        if: success()\n"), 26),
                         ["the fuzz evidence upload does not run always()"])
        self.assertEqual(problems(BOUNDED_FUZZ.replace("path: ${{ runner.temp }}/fuzz-results/", "path: x"), 26),
                         ["the fuzz evidence upload runs 0 times, not once"])
        soft = BOUNDED_FUZZ.replace("fuzz target\n", "fuzz target\n        continue-on-error: true\n")
        self.assertEqual(problems(soft, 26), ["a fuzz step may fail without failing the job"])
        moved = BOUNDED_FUZZ.replace("    runs-on: ubuntu-latest\n", "    runs-on: macos-latest\n")
        self.assertEqual(problems(moved, 26), ["fuzz does not run on ubuntu-latest"])


if __name__ == "__main__":
    unittest.main()
