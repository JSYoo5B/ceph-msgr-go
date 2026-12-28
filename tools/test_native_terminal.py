from contextlib import redirect_stdout
import hashlib
import io
import json
import re
import os
import subprocess
import sys
from pathlib import Path
import tempfile
import unittest

import native_env
import native_inventory
import native_pull
import native_terminal


class TerminalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = dict(TESTED_SHA="a" * 40, CONTROLLER_SHA="b" * 40,
                        RUN_ID="23", RUN_ATTEMPT="1", SCENARIO="row",
                        RESULT="success", TEST_OUTCOME="success", IMAGE="image",
                        EXECUTION_SOURCE="linux-runner")
        (self.root / "expected-tests.json").write_text(json.dumps({
            "selector": "^TestNative$", "expected": [["api", "TestNative"]]}))

    def log(self, text):
        (self.root / "ceph-tests.log").write_text("Running Ceph test suite: api\n" + text)

    def record(self, **changes):
        return native_terminal.record(self.env | changes, self.root)

    def test_invalid_pull_history_is_interrupted(self):
        pulls = [dict(attempt=i, outcome="transport") for i in range(1, 7)]
        for entries in ([pulls[1]], pulls, [dict(pulls[0], outcome="skipped")]):
            with self.subTest(entries=entries):
                (self.root / "pull-fixture.json").write_text(json.dumps(entries))
                phases = native_terminal.preparation(self.env, self.root)
                self.assertEqual(phases["pulls"]["fixture"], [{"attempt": "unknown", "outcome": "interrupted"}])

    def test_completed(self):
        self.log("--- PASS: TestNative (1s)\n")
        result = self.record()
        self.assertTrue(result["accepted"])
        self.assertEqual(result["test_evidence"], "completed")
        # No cleanup inventory: cleanup is not established either way.
        self.assertEqual(result["native_cleanup"], "inconclusive")
        self.assertFalse((self.root / "scenario-result" / native_inventory.RECORD).exists())
        self.assertEqual(result["result_artifact_upload"], "unobserved")

    def test_only_a_matching_daemon_can_pass_an_explicit_release(self):
        pin = native_env.RELEASES["umbrella"]
        self.log("--- PASS: TestNative (1s)\n")
        manifest = self.root / native_terminal.FIXTURE_MANIFEST
        manifest.parent.mkdir()
        for index, observed in enumerate((None, native_env.RELEASES["squid"], pin)):
            if observed:
                manifest.write_text(json.dumps(dict(daemon_version=native_env.daemon_version(observed),
                                                    image=pin["image"])))
            result = self.record(PLANNED_CEPH="umbrella", IMAGE=pin["image"])
            self.assertEqual(result["accepted"], index == 2)
            (self.root / "scenario-result").rename(self.root / str(index))

    def test_cancelled_after_parent_pass_preserves_gate_without_acceptance(self):
        self.log("--- PASS: TestNative (1s)\n")
        result = self.record(TEST_OUTCOME="cancelled", RESULT="cancelled")
        self.assertTrue(result["test_gate_passed"])
        self.assertFalse(result["accepted"])
        self.assertEqual(result["test_result"], "cancelled")

    def test_no_required_verdict_cannot_pass(self):
        for text in ("=== RUN   TestNative\n", "--- PASS: TestOther (1s)\n",
                     "    --- PASS: TestNative/child (1s)\n"):
            with self.subTest(text=text):
                self.log(text)
                result = self.record()
                self.assertFalse(result["accepted"])
                self.assertEqual(result["test_result"], "unknown")
                self.assertEqual(result["result"], "failure")
                self.assertEqual(result["test_evidence"], "partial")
                for path in (self.root / "scenario-result").iterdir():
                    path.unlink()
                (self.root / "scenario-result").rmdir()

    def test_a_broad_run_cut_off_before_an_announced_test_is_partial(self):
        (self.root / "expected-tests.json").write_text(json.dumps({"selector": "", "expected": []}))
        announcement = "Ceph test suite api selects 2 top-level tests: TestNative TestLater\n"
        (self.root / "ceph-tests.log").write_text(announcement + "Running Ceph test suite: api\n--- PASS: TestNative (1s)\n")
        result = self.record(TEST_OUTCOME="failure", RESULT="failure")
        self.assertEqual(result["test_evidence"], "partial")
        self.assertFalse(result["test_gate_passed"])
        for path in (self.root / "scenario-result").iterdir():
            path.unlink()
        (self.root / "scenario-result").rmdir()
        (self.root / "ceph-tests.log").write_text(announcement + "Running Ceph test suite: api\n--- PASS: TestNative (1s)\n"
                                                  "--- SKIP: TestLater (0s)\n")
        result = self.record()
        self.assertEqual(result["test_evidence"], "completed")
        self.assertTrue(result["accepted"])

    def test_a_first_suite_exiting_before_the_announced_next_suite_is_partial(self):
        (self.root / "expected-tests.json").write_text(json.dumps({"selector": "", "expected": []}))
        # The fixture announces every suite before the first runs; the api
        # suite printed every verdict and exited, so the client suite never ran.
        (self.root / "ceph-tests.log").write_text(
            "Ceph test suite api selects 1 top-level tests: TestNative\n"
            "Ceph test suite client selects 1 top-level tests: TestClient\n"
            "Running Ceph test suite: api\n--- PASS: TestNative (1s)\nFAIL\n")
        result = self.record(TEST_OUTCOME="failure", RESULT="failure")
        self.assertEqual(result["test_evidence"], "partial")
        self.assertFalse(result["test_gate_passed"])
        self.assertFalse(result["accepted"])

    def test_missing_log(self):
        result = self.record()
        self.assertEqual(result["test_evidence"], "missing")
        self.assertFalse(result["accepted"])

    def test_missing_snapshot_cannot_pass(self):
        (self.root / "expected-tests.json").unlink()
        self.log("--- PASS: TestNative (1s)\n")
        self.assertFalse(self.record()["accepted"])

    def test_failed_test_is_completed_evidence(self):
        self.log("--- FAIL: TestNative (1s)\n")
        result = self.record(TEST_OUTCOME="failure", RESULT="failure")
        self.assertEqual(result["test_evidence"], "completed")
        self.assertEqual(result["test_result"], "failed")
        self.assertFalse(result["accepted"])

    def test_bundle_upload_and_cleanup_are_independent(self):
        self.log("--- PASS: TestNative (1s)\n")
        result = self.record(EVIDENCE_PILOT="true",
                             EVIDENCE_COLLECTION="success", EVIDENCE_UPLOAD="failure")
        self.assertEqual(result["test_result"], "passed")
        self.assertEqual(result["evidence_result"], "incomplete")
        # A validated evidence family no longer establishes cleanup.
        self.assertEqual(result["native_cleanup"], "inconclusive")
        self.assertFalse(result["accepted"])

    def test_complete_bundle_acceptance(self):
        self.log("--- PASS: TestNative (1s)\n")
        result = self.record(EVIDENCE_PILOT="true",
                             EVIDENCE_COLLECTION="success", EVIDENCE_UPLOAD="success")
        self.assertTrue(result["accepted"])
        self.assertEqual(result["result_artifact_upload"], "unobserved")

    def inventory(self, verdict):
        record = {"schema_version": 1, "verdict": verdict, "reasons": [], "leaked": {}}
        (self.root / native_inventory.RECORD).write_text(json.dumps(record))
        return record

    def test_cleanup_comes_from_the_inventory(self):
        self.log("--- PASS: TestNative (1s)\n")
        for verdict, accepted in (("verified", True), ("inconclusive", True), ("leaked", False)):
            with self.subTest(verdict=verdict):
                record = self.inventory(verdict)
                result = self.record()
                self.assertEqual(result["native_cleanup"], verdict)
                self.assertEqual(result["accepted"], accepted)
                self.assertEqual(result["result"], "success" if accepted else "failure")
                copy = self.root / "scenario-result" / native_inventory.RECORD
                self.assertEqual(json.loads(copy.read_text()), record)
                for path in (self.root / "scenario-result").iterdir():
                    path.unlink()
                (self.root / "scenario-result").rmdir()

    def test_an_unreadable_inventory_is_inconclusive(self):
        self.log("--- PASS: TestNative (1s)\n")
        for text in ("not json", json.dumps({"verdict": "clean"}), json.dumps([])):
            with self.subTest(text=text):
                (self.root / native_inventory.RECORD).write_text(text)
                self.assertEqual(self.record()["native_cleanup"], "inconclusive")
                for path in (self.root / "scenario-result").iterdir():
                    path.unlink()
                (self.root / "scenario-result").rmdir()

    def test_cli_records_missing_verdict_and_exits_unsuccessfully(self):
        self.log("=== RUN   TestNative\n")
        command = subprocess.run(
            [sys.executable, str(Path(native_terminal.__file__)),
             "--directory", str(self.root)], env=os.environ | self.env,
            capture_output=True, text=True, check=False)
        self.assertEqual(command.returncode, 1, command.stderr)
        result = json.loads((self.root / "scenario-result/result.json").read_text())
        self.assertEqual(result["result"], "failure")
        self.assertFalse(result["accepted"])

    def test_preserve_first_attempt(self):
        self.log("=== RUN   TestNative\n")
        first = self.record(RESULT="cancelled", TEST_OUTCOME="cancelled")
        with self.assertRaises(FileExistsError):
            self.record(RUN_ATTEMPT="2")
        second_dir = self.root / "attempt2"
        second_dir.mkdir()
        (second_dir / "expected-tests.json").write_bytes((self.root / "expected-tests.json").read_bytes())
        (second_dir / "ceph-tests.log").write_text(
            "Running Ceph test suite: api\n--- PASS: TestNative (1s)\n")
        second = native_terminal.record(self.env | {"RUN_ATTEMPT": "2"}, second_dir)
        self.assertTrue(second["accepted"])
        self.assertFalse(first["accepted"])
        self.assertEqual(json.loads((self.root / "scenario-result/result.json").read_text()), first)

    def test_preparation_failure_is_reported_without_a_runner_log(self):
        summary = self.root / "summary"
        (self.root / "pull-fixture.json").write_text('[{"attempt":1,"outcome":"http_4xx"}]')
        result = self.record(RESULT="failure", TEST_OUTCOME="skipped", GITHUB_STEP_SUMMARY=str(summary),
                             PREPARATION="image_restore failure success\nimage_pull failure failure")
        self.assertEqual(result["failed_preparation"], ["image_pull"])
        self.assertFalse(result["accepted"])
        self.assertIn("image_restore | failure | success", summary.read_text())
        self.assertIn("fixture pull 1: http_4xx", summary.read_text())

    def test_unclassified_pulls_stop_before_native_execution(self):
        for role, limit, phase, stream, cause in (
                ("fixture", 3, "image_pull", "stdout", "no space left on device"),
                ("reaper", 5, "reaper_pull", "stderr", "certificate signed by unknown authority")):
            with self.subTest(role=role):
                root = self.root / role
                root.mkdir()
                command = [sys.executable, "-c",
                           f"import sys; print('private: {cause}', file=sys.{stream}); sys.exit(7)"]
                with redirect_stdout(io.StringIO()) as log:
                    self.assertEqual(native_pull.pull(command, role, limit, root), 7)
                detail = f"{stream}: {cause}"
                self.assertEqual(log.getvalue(), f"{role} image pull 1/{limit}: other\n"
                                                 f"Docker diagnostic: {detail}\n")
                env = self.env | dict(RESULT="failure", TEST_OUTCOME="skipped",
                                      PREPARATION=f"{phase} failure failure")
                native_terminal.record(env, root)
                result = json.loads((root / "scenario-result/result.json").read_text())
                self.assertEqual(result["pulls"][role], [
                    dict(attempt=1, outcome="other", exit_code=7, diagnostic=detail)])
                self.assertEqual(result["failed_preparation"], [phase])
                self.assertEqual(result["test_result"], "skipped")
                self.assertEqual(result["test_evidence"], "missing")
                self.assertFalse(result["accepted"])

    def test_qualification_record_hashes_both_attempts_and_preserves_identity(self):
        self.log("--- PASS: TestNative (1s)\n")
        self.inventory("verified")
        first = self.root / "first-failure"
        first.mkdir()
        (first / "ceph-tests.log").write_text("original failure")
        (self.root / "release-retry.json").write_text('{"passed_on_retry":true}')
        result = self.record(QUALIFICATION="true", PREPARATION="image_restore failure success",
                             PULLED_IMAGE_ID="image-id", CLEANUP_OUTCOME="success")
        receipt = json.loads((self.root / "scenario-result/qualification-record.json").read_text())
        self.assertTrue(result["accepted"])
        self.assertEqual(receipt["result"], result)
        self.assertEqual(receipt["result"]["image_id"], "image-id")
        self.assertTrue(receipt["retry"]["passed_on_retry"])
        for path in ("first-failure/ceph-tests.log", "ceph-tests.log", "scenario-result/tests.json",
                     "scenario-result/cleanup-inventory.json", "scenario-result/result.json", "release-retry.json"):
            self.assertEqual(receipt["sha256"][path], hashlib.sha256((self.root / path).read_bytes()).hexdigest())

    def test_every_preparation_step_is_accounted_for(self):
        workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
        text = (workflows / "native-scenarios.yml").read_text()
        prep = text.split("      - name: Real MON", 1)[0]
        ids = re.findall(r"(?m)^        id: (.+)$", prep)
        self.assertEqual(len(ids), len(re.findall(r"(?m)^      - (?:uses|name): ", prep)))
        for name in ids:
            self.assertIn("%s ${{ steps.%s.outcome }} ${{ steps.%s.conclusion }}" % (name, name, name), text)
        self.assertRegex(text, r"retention_days:\n(?: +.*\n){3} +default: '30'")
        self.assertIn("QUALIFICATION: ${{ inputs.release_retry }}", text)
        # The record outlives an ordinary result for as long as release evidence.
        release = (workflows / "release.yml").read_text()
        self.assertIn("retention_days: ${{ needs.plan.outputs.mode == 'qualify' && '90' || '30' }}", release)
        for name in ("periodic", "ci-command-request"):
            plan = (workflows / (name + ".yml")).read_text().split("name: native-plan-")[1]
            self.assertIn("retention-days: 30", plan)
            self.assertNotIn("retention_days: '7'", plan)

    def test_workflow_attempt_identity_and_trusted_recorder(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/native-scenarios.yml").read_text()
        self.assertLess(workflow.index("cp .trusted-native/tools/native_terminal.py"),
                        workflow.index("ref: ${{ inputs.ref }}"))
        for prefix in ("scenario", "ceph-diagnostics", "native-success"):
            self.assertIn("name: " + prefix + "-${{ github.run_id }}-${{ github.run_attempt }}-", workflow)
        record = workflow[workflow.index("      - name: Record the scenario result"):]
        self.assertIn("if: always()", record)
        self.assertIn("if-no-files-found: error", record)


if __name__ == "__main__":
    unittest.main()
