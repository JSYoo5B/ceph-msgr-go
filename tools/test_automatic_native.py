"""Automatic native checks must neither broaden the baseline nor bypass its verdict."""
import copy
from itertools import product
import textwrap
import unittest
from unittest.mock import patch

import automatic_native as automatic
import ci_change_plan
import native_test_results
import native_verdict
import posix_bash
import scenario_plan
from test_scenario_plan_architectures import ARM64_ROWS
from test_workflow_toolchains import jobs

ROOT = scenario_plan.ROOT
WORKFLOWS = ROOT / ".github/workflows"


class AutomaticNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = scenario_plan.load_catalog()

    def test_baseline_requires_the_exact_parent(self):
        plan = automatic.build("baseline", self.rows)
        job, = scenario_plan.dispatched_jobs(plan)
        self.assertEqual(job["scenario"], automatic.BASELINE)
        name = "TestCephMgrServiceColdBootstrapIntegration"
        self.assertEqual(job["test_run"], "^" + name + "$")
        request = {"selector": job["test_run"], "expected": [["api", name]]}
        log = "Running Ceph test suite: api\n--- PASS: %s (1.00s)\n" % name
        self.assertTrue(native_test_results.verify(request, log)["passed"])
        for bad in ("PASS\n", log.replace("PASS", "SKIP"), log.replace(name, name + "/child")):
            self.assertFalse(native_test_results.verify(request, bad)["passed"])
        row = copy.deepcopy(next(row for row in self.rows if row["id"] == automatic.BASELINE))
        del row["params"]["test_run"]
        with self.assertRaisesRegex(ValueError, "exact test selector"):
            automatic.build("baseline", [row])

    def test_advisory_set_and_missing_results(self):
        arm = automatic.build("arm64", self.rows)
        entries = scenario_plan.dispatched_jobs(arm)
        self.assertCountEqual([job["scenario"] for job in entries], ARM64_ROWS)
        self.assertTrue(all(job["arch"] == "arm64" for job in entries))
        for plan in (arm, automatic.build("baseline", self.rows)):
            self.assertEqual(plan["batch_ids"], [0])
            problems, _ = native_verdict.verdict(plan, [], "a" * 40, 1, 1)
            self.assertTrue(any("has no result" in problem for problem in problems))

    def test_shared_slots_rotate_without_changing_the_matrix(self):
        with patch.dict("os.environ", GITHUB_RUN_NUMBER="11"):
            first = automatic.build("arm64", self.rows)["batches"][0]
        with patch.dict("os.environ", GITHUB_RUN_NUMBER="12"):
            second = automatic.build("arm64", self.rows)["batches"][0]
        self.assertEqual(first["include"], second["include"])
        self.assertCountEqual(first["slots"] + second["slots"], range(6))
        batch = {"include": list(range(scenario_plan.MATRIX_JOB_LIMIT))}
        scenario_plan.assign_slots(batch)
        self.assertEqual(len(batch["slots"]), len(batch["include"]))
        for start in range(0, len(batch["slots"]) - 5):
            self.assertCountEqual(batch["slots"][start:start + 6], range(6))

    def test_pending_limit_even_if_the_whole_matrix_queues(self):
        # Each workflow queue admits one batch. Take the worst contribution
        # to each runner slot independently over all sizes and rotations.
        peaks = {}
        for run in range(6):
            with patch.dict("os.environ", GITHUB_RUN_NUMBER=str(run)):
                for size in range(1, scenario_plan.MATRIX_JOB_LIMIT + 1):
                    batch = {"include": range(size)}
                    scenario_plan.assign_slots(batch)
                    slots = batch["slots"]
                    self.assertEqual(len(slots), size)
                    self.assertTrue(set(slots) <= set(range(6)))
                    queue = slots[0] if size <= 6 else ("large-a" if slots[0] < 3 else "large-b")
                    counts = peaks.setdefault(queue, [0] * 6)
                    for slot in range(6):
                        counts[slot] = max(counts[slot], slots.count(slot))
        self.assertEqual(len(peaks), 8)
        for counts in zip(*peaks.values()):
            self.assertLessEqual(sum(counts), 92)

    def test_baseline_aggregate_truth_table(self):
        text = (WORKFLOWS / "native-baseline.yml").read_text()
        self.assertIn("pull_request:", text)
        self.assertNotIn("paths:", text)
        workflow = dict(jobs(text))
        self.assertIn("change-plan.yml", workflow["changes"])
        self.assertIn("needs.changes.outputs.docs_only == 'false'", workflow["native"])
        job = workflow["baseline"]
        for required in ("name: Native baseline", "needs: [changes, native]", "if: always()",
                         "needs.changes.result", "needs.changes.outputs.docs_only", "needs.native.result"):
            self.assertIn(required, job)
        script = textwrap.dedent(job.split("run: |\n", 1)[1])
        bash = posix_bash.resolve()
        statuses = ("success", "skipped", "cancelled", "failure")
        for values in product(statuses, ("", "true", "false"), statuses):
            variables = dict(zip(("CLASSIFICATION", "DOCUMENTATION", "NATIVE"), values))
            accepted = values in (("success", "true", "skipped"), ("success", "false", "success"))
            self.assertEqual(bash.run(script, variables).returncode == 0, accepted, values)

    def test_shared_gate_and_arm_triggers(self):
        for name, selection in (("native-baseline", "baseline"), ("native-arm64", "arm64")):
            source = (WORKFLOWS / (name + ".yml")).read_text()
            self.assertIn("cancel-in-progress: true", source)
            self.assertIn("github.event.pull_request.number", source)
            self.assertIn("types: [opened, synchronize, reopened, edited]", source)
            job = dict(jobs(source))["native"]
            self.assertIn("uses: ./.github/workflows/automated-native.yml", job)
            self.assertIn("selection: " + selection, job)
            self.assertIn("cache-mode: read", job)
        arm = (WORKFLOWS / "native-arm64.yml").read_text()
        self.assertIn("schedule:", arm)
        self.assertIn("tools/automatic_native.py changes", arm)
        self.assertIn("needs.changes.outputs.selected == 'true'", arm)
        workflow = dict(jobs((WORKFLOWS / "automated-native.yml").read_text()))
        self.assertIn("tools/automatic_native.py", workflow["plan"])
        self.assertIn("native-scenarios.yml", workflow["ceph"])
        self.assertIn("baseline: ${{ inputs.selection == 'baseline' }}", workflow["ceph"])
        self.assertIn("ref: ${{ github.sha }}", workflow["ceph"])
        self.assertIn("if: always()", workflow["verdict"])
        self.assertIn("tools/native_verdict.py", workflow["verdict"])
        self.assertIn("native_test_results.py", (WORKFLOWS / "native-scenarios.yml").read_text())

    def test_pr_planners_and_verdict_use_the_event_base(self):
        for name, command in (("native-arm64", "automatic_native.py changes"),
                              ("change-plan", "ci_change_plan.py --event"),
                              ("automated-native", "automatic_native.py ")):
            source = (WORKFLOWS / (name + ".yml")).read_text()
            before = source[:source.index(command)]
            self.assertIn("fetch-depth: 0", before)
            self.assertIn("BASE_SHA: ${{ github.event.pull_request.base.sha }}", before)
            self.assertIn('git restore --source="$BASE_SHA" --worktree -- tools', before)
        verdict = dict(jobs(source))["verdict"]
        self.assertIn("ref: ${{ github.event_name == 'pull_request' && github.event.pull_request.base.sha || github.workflow_sha }}", verdict)

    def test_platform_inputs_include_new_files_and_modules(self):
        for directory in ("integration/fixture", "tools", ".github/workflows", ".github/actions", "internal/testcluster"):
            for path in (ROOT / directory).rglob("*"):
                if path.is_file():
                    self.assertTrue(automatic.platform_path(path.relative_to(ROOT).as_posix()), path)
        for path in ROOT.rglob("go.mod"):
            self.assertTrue(automatic.platform_path(path.relative_to(ROOT).as_posix()), path)
        for path in ("new/module/go.sum", "backend/link_arm64.go", "runtime/bootstrap.sh",
                     "tools/new_planner.py", "integration/fixture/new_image.go", ".github/actions/new/action.yml"):
            self.assertTrue(automatic.platform_path(path), path)
        self.assertFalse(automatic.platform_path("guide.md"))

    def test_removing_or_adding_architecture_logic_and_uncertain_diffs_run(self):
        self.assertTrue(automatic.arm_selected(ROOT, "schedule", "", ""))
        entry = {"path": "backend/link.go", "old_mode": "100644", "new_mode": "100644"}
        with patch.object(ci_change_plan, "changes", return_value=("merge", [entry])):
            for marker in (b"//go:build arm64", b"runtime.GOARCH", b"unsafe.Sizeof(x)", b"//scenario:row"):
                for blobs in ((marker, b""), (b"", marker), (b"", b"")):
                    with patch.object(ci_change_plan, "git", side_effect=blobs):
                        self.assertEqual(automatic.arm_selected(ROOT, "pull_request", "base", "head"),
                                         marker in blobs)
        with patch.object(ci_change_plan, "changes", side_effect=ValueError("unproven")):
            self.assertTrue(automatic.arm_selected(ROOT, "pull_request", "", ""))
