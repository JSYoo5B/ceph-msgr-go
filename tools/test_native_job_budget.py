"""Check native job limits, first-attempt deadlines and the qualification retry.

Jobs staging native OSD clients reserve a build before cache lookup. Only
a rebuild extends the fixture deadline, once for both attempts combined.
"""
import re
import time
import unittest
from pathlib import Path

import posix_bash
import scenario_plan as plan
import osd_native_clients

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "native-scenarios.yml"
FIXTURE_BUDGET = ROOT / "integration" / "fixture" / "job_budget.go"


def job_text():
    text = WORKFLOW.read_text(encoding="utf-8")
    return text[text.index("\n  ceph:\n"):]


def step(text, name):
    start = text.index("      - name: %s\n" % name)
    end = text.find("\n      - ", start + 1)
    return text[start:] if end < 0 else text[start:end]


class NativeJobBudgetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # An explicit, probed Bash: on Windows a bare "bash" is the WSL
        # launcher, which runs no block without an installed distribution.
        cls.bash = posix_bash.resolve()

    def test_job_limit_covers_one_build_and_each_attempt(self):
        text = job_text()
        run = step(text, "Real MON, MGR and opt-in OSD protocol verification")
        build = step(text, "Build the native OSD clients")
        minutes = plan.OSD_CLIENT_BUILD_MINUTES
        self.assertGreaterEqual(minutes * 60 - osd_native_clients.PACKAGE_SECONDS, 10 * 60)
        self.assertIn("timeout-minutes: %d\n" % minutes, build)
        self.assertIn("if: matrix.osd_native_clients == '1' && steps.clients_cached.outputs.ready != 'true'", build)
        self.assertIn("BUILD_MINUTES: ${{ steps.clients_build.outcome == 'success' && %d || 0 }}" % minutes, run)
        self.assertIn("JOB_STARTED: ${{ steps.job_clock.outputs.started }}", run)
        self.assertIn("RELEASE_RETRY: ${{ inputs.release_retry }}", run)

        def budget(attempts, extra):
            return ("matrix.job_minutes == '90' && %d || matrix.test_sequence && %d || %d"
                    % (90 * attempts + extra, 120 * attempts + extra, 45 * attempts + extra))

        def limits(extra):
            return "(inputs.release_retry && (%s) || (%s))" % (budget(2, extra), budget(1, extra))

        self.assertIn("ATTEMPT_MINUTES: ${{ %s }}" % budget(1, 0), run)
        timeout = text.split("    timeout-minutes: >-\n", 1)[1].split("\n    env:", 1)[0]
        self.assertEqual(" ".join(timeout.split()),
                         "${{ matrix.osd_native_clients == '1' && %s || %s }}" % (limits(minutes), limits(0)))

    def test_the_clock_starts_before_every_other_step(self):
        text = job_text()
        steps = re.findall(r"(?m)^      - (?:name|uses): (.+)$", text)
        self.assertEqual(steps[0], "Start the job budget clock")
        clock = step(text, "Start the job budget clock")
        self.assertIn("id: job_clock", clock)
        self.assertIn('echo "started=$(date +%s)" >> "$GITHUB_OUTPUT"', clock)

    def test_the_deadline_keeps_the_post_run_reserve_and_reaches_the_runner(self):
        run = step(job_text(), "Real MON, MGR and opt-in OSD protocol verification")
        reserve = re.findall(r"(?m)^          POST_RUN_RESERVE=(\d+)$", run)
        self.assertEqual(len(reserve), 1)
        self.assertGreaterEqual(int(reserve[0]), 60)
        export = "export CEPH_MSGR_JOB_DEADLINE=$((JOB_STARTED + (BUILD_MINUTES + ATTEMPT_MINUTES) * 60 - POST_RUN_RESERVE))"
        self.assertEqual(run.count(export), 1)
        self.assertLess(run.index(export), run.index("integration/run.sh"))
        fixture = FIXTURE_BUDGET.read_text(encoding="utf-8")
        self.assertIn('const jobDeadlineEnv = "CEPH_MSGR_JOB_DEADLINE"', fixture)

    def deadline_block(self):
        """The run step's lines from the reserve through the deadline check."""
        run = step(job_text(), "Real MON, MGR and opt-in OSD protocol verification")
        lines = [line[10:] for line in run.splitlines()]
        start = next(i for i, line in enumerate(lines) if line.startswith("POST_RUN_RESERVE="))
        retry = next(i for i, line in enumerate(lines) if "export RETRY_DEADLINE=" in line)
        end = next(i for i in range(retry, len(lines)) if lines[i] == "fi")
        return "\n".join(lines[start:end + 1])

    def run_block(self, started, minutes, built=0, retry=False):
        script = self.deadline_block() + '\nprintf "%s %s" "$CEPH_MSGR_JOB_DEADLINE" "${RETRY_DEADLINE:-}"'
        return self.bash.run(script, {"JOB_STARTED": started, "ATTEMPT_MINUTES": minutes,
                                      "BUILD_MINUTES": str(built), "RELEASE_RETRY": str(retry).lower()})

    def test_build_allowance_extends_only_the_first_window(self):
        reserve = int(re.search(r"POST_RUN_RESERVE=(\d+)", self.deadline_block())[1])
        # Reproduce a 17-minute build. The job clock must still include
        # all other setup, and a cache hit gets no extra fixture time.
        started = int(time.time()) - 17 * 60
        for minutes in (45, 90, 120):
            for built in (0, plan.OSD_CLIENT_BUILD_MINUTES):
                for retry in (False, True):
                    with self.subTest(minutes=minutes, built=built, retry=retry):
                        result = self.run_block(str(started), str(minutes), built, retry)
                        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                        first = started + (minutes + built) * 60 - reserve
                        expected = [first, first + minutes * 60] if retry else [first]
                        self.assertEqual(list(map(int, result.stdout.split())), expected)

    def test_retry_cannot_hide_a_spent_first_window(self):
        started = int(time.time()) - 80 * 60
        result = self.run_block(str(started), "45", plan.OSD_CLIENT_BUILD_MINUTES, True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("the job budget is spent", result.stdout)

    def test_a_missing_clock_or_a_spent_budget_stops_before_the_runner(self):
        now = int(time.time())
        malformed = "is not a positive integer"
        for started, minutes, reason in (("", "45", malformed), ("x", "45", malformed), ("0", "45", malformed),
                                         (str(now), "", malformed), (str(now), "0", malformed),
                                         (str(now), "-5", malformed), (str(now), "45x", malformed),
                                         (str(now - 45 * 60), "45", "the job budget is spent")):
            with self.subTest(started=started, minutes=minutes):
                result = self.run_block(started, minutes)
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("::error::", result.stdout)
                self.assertIn(reason, result.stdout)


if __name__ == "__main__":
    unittest.main()
