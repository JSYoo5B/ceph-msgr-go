"""A fixture double drives both the first gate and a single-parent retry."""
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import native_inventory
import native_test_results
import release_retry


FIRST = """Running Ceph test suite: api
--- PASS: TestStable (0.1s)
--- FAIL: TestLost (0.2s)
FAIL
api container suite exit=1: Ceph suite failed
exit status 1
"""
SNAPSHOT = {"selector": "^TestStable$|^TestLost$", "expected": [["api", "TestStable"], ["api", "TestLost"]]}
RETRY = {"selector": "^TestLost$", "expected": [["api", "TestLost"]]}


class Retry(unittest.TestCase):
    def test_incomplete_abnormal_or_non_test_failures_never_retry(self):
        def eligible(log):
            return release_retry.failed_parents(native_test_results.verify(SNAPSHOT, log), log)
        self.assertEqual(eligible(FIRST), [("api", "TestLost")])
        for log in (FIRST + "PASS\n", FIRST.replace("PASS", "SKIP"), FIRST.replace("FAIL\n", ""),
                    FIRST.replace("TestStable", "TestOther"), FIRST + "panic: oops\n",
                    FIRST + "signal: killed\n", FIRST + "fatal error: stack overflow\n",
                    FIRST + "api container suite exit=137: killed\n", FIRST + "SIGSEGV: crash\n",
                    FIRST + "FAIL pkg [build failed]\n", FIRST + "fixture cleanup: failure\n",
                    FIRST + "--- FAIL: TestLost (0.2s)\n"):
            with self.subTest(log=log):
                self.assertFalse(eligible(log))

    def test_reaper_must_disappear(self):
        class Docker:
            stdout = "acdc\n"
        with self.assertRaises(ValueError):
            release_retry.wait_for_removal({"reapers": [{"id": "acdc"}]}, lambda *a, **kw: Docker, lambda _: None)

    def test_first_failure_stays_and_only_the_second_verdict_decides(self):
        for passed in (True, False):
            with self.subTest(passed=passed), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                (root / "expected-tests.json").write_text(json.dumps(SNAPSHOT))
                (root / "ceph-tests.log").write_text(FIRST)
                (root / "ceph-diagnostics").mkdir()
                (root / "ceph-diagnostics" / "failure").write_text("retained")
                def inventory(directory, exited):
                    self.assertEqual(exited, 123)
                    (directory / native_inventory.RECORD).write_text('{"verdict":"verified"}')
                    return {"verdict": "verified", "reapers": []}
                def retry(command, stdout, stderr, env):
                    self.assertEqual(command, ["sh", "integration/run.sh"])
                    self.assertEqual(env["CEPH_MSGR_TEST_RUN"], RETRY["selector"])
                    self.assertEqual(env["CEPH_MSGR_JOB_DEADLINE"], "456")
                    status = "PASS" if passed else "FAIL"
                    stdout.write(("Running Ceph test suite: api\n--- %s: TestLost (0.2s)\n" % status).encode())
                    # Even exit zero may not turn a failed test into success.
                    return release_retry.subprocess.CompletedProcess(command, 0)
                env = dict(RELEASE_RETRY="true", RETRY_DEADLINE="456", GITHUB_OUTPUT=str(root / "output"),
                           MATRIX_JSON=json.dumps({"test_run": SNAPSHOT["selector"]}))
                with patch.dict(os.environ, env, clear=True), patch.object(native_inventory, "record", inventory), \
                        patch.object(native_test_results, "snapshot", return_value=RETRY), \
                        patch.object(release_retry.subprocess, "run", side_effect=retry) as runner:
                    self.assertEqual(release_retry.execute(root, 123), 0 if passed else 1)
                    runner.assert_called_once()
                self.assertEqual((root / "first-failure/ceph-tests.log").read_text(), FIRST)
                self.assertEqual((root / "first-failure/ceph-diagnostics/failure").read_text(), "retained")
                self.assertFalse(json.loads((root / "first-failure/native-tests.json").read_text())["passed"])
                self.assertEqual(json.loads((root / "release-retry.json").read_text()),
                                 {"failed": RETRY["expected"], "passed_on_retry": passed})
                self.assertEqual(json.loads((root / "native-tests.json").read_text())["passed"], passed)
