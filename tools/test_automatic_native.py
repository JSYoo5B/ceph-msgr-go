"""Automatic native checks must neither broaden the baseline nor bypass its verdict."""
import copy
from itertools import product
import json
from pathlib import Path
import sys
import tempfile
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

    def test_run_number_does_not_change_the_plan(self):
        for selection in ("baseline", "arm64"):
            with patch.dict("os.environ", GITHUB_RUN_NUMBER="11"):
                first = automatic.build(selection, self.rows)
            for number in ("12", "13"):
                with patch.dict("os.environ", GITHUB_RUN_NUMBER=number):
                    self.assertEqual(automatic.build(selection, self.rows), first)
            self.assertEqual(set(first["batches"][0]), {"batch", "include"})

    def test_one_workflow_runs_every_group(self):
        source = (WORKFLOWS / "native-baseline.yml").read_text()
        self.assertIn("types: [opened, synchronize, reopened]", source)
        self.assertIn("  schedule:\n    - cron:", source)
        self.assertNotIn("paths:", source)
        self.assertIn("cancel-in-progress: true", source)
        workflow = dict(jobs(source))
        self.assertEqual(set(workflow), {"plan", "baseline", "extended", "arm64", "required"})
        for group in ("baseline", "extended", "arm64"):
            for line in ("needs: plan", f"if: needs.plan.outputs.{group} != ''", "cache-mode: read", "ref: ${{ github.sha }}",
                         "uses: ./.github/workflows/native-scenarios.yml", f"matrix: ${{{{ needs.plan.outputs.{group} }}}}",
                         "pr_releases: ${{ needs.plan.outputs.releases }}"):
                self.assertIn(line + "\n", workflow[group])
        self.assertIn("native_test_results.py", (WORKFLOWS / "native-scenarios.yml").read_text())

    def test_only_the_baseline_is_required(self):
        job = dict(jobs((WORKFLOWS / "native-baseline.yml").read_text()))["required"]
        for line in ("name: Native baseline", "needs: [plan, baseline]", "if: always() && github.event_name == 'pull_request'"):
            self.assertIn(line + "\n", job)
        script = job.split("run: ")[1]
        for plan, baseline in product(("success", "skipped", "cancelled", "failure"), repeat=2):
            self.assertEqual(posix_bash.resolve().run(script, dict(PLAN=plan, BASELINE=baseline)).returncode == 0,
                             plan == baseline == "success", (plan, baseline))

    def test_selection_gives_each_group_its_own_batch(self):
        plan = dict(jobs((WORKFLOWS / "native-baseline.yml").read_text()))["plan"]
        script = textwrap.dedent(plan.split("id: select\n")[1].split("run: |\n")[1]).replace(
            'test "$(git rev-parse HEAD)" = "$GITHUB_SHA"\n', "")
        for event, selected, expected in (("pull_request", "true", {"baseline": 0, "extended": 1, "arm64": 2}),
                                          ("pull_request", "false", {"baseline": 0, "extended": 1}),
                                          ("schedule", "true", {"arm64": 2})):
            with self.subTest(event=event, selected=selected), tempfile.TemporaryDirectory() as directory:
                out = Path(directory) / "out"
                fake = ('python3() { if test "$1" = tools/automatic_native.py; then '
                        'if test "$2" = changes; then echo selected=%s; return; fi; '
                        '"$TEST_PYTHON" -c \'import sys; sys.path.insert(0, "tools"); import automatic_native as a, json, scenario_plan as s; '
                        'print(json.dumps(a.build(sys.argv[1], s.load_catalog(), tuple(a.EXTENDED.values()) if sys.argv[1] == "extended" else ())))\' "$2"; '
                        'else "$TEST_PYTHON" "$@"; fi; }\n' % selected)
                done = posix_bash.resolve().run("set -eo pipefail\n" + fake + script, dict(
                    GITHUB_EVENT_NAME=event, RUNNER_TEMP=directory, GITHUB_OUTPUT=str(out), TEST_PYTHON=sys.executable), cwd=ROOT)
                self.assertEqual(done.returncode, 0, done.stderr)
                groups = dict(line.split("=", 1) for line in out.read_text().splitlines())
                self.assertEqual({name: json.loads(value)["batch"] for name, value in groups.items()}, expected)
                for value in groups.values():
                    batch = json.loads(value)
                    self.assertEqual(len(batch["names"]), len(batch["include"]))

    def test_pr_planner_uses_the_event_base(self):
        plan = dict(jobs((WORKFLOWS / "native-baseline.yml").read_text()))["plan"]
        before = plan[:plan.index("tools/automatic_native.py")]
        self.assertIn("fetch-depth: 0", before)
        self.assertIn("BASE_SHA: ${{ github.event.pull_request.base.sha }}", before)
        self.assertIn('git restore --source="$BASE_SHA" --worktree -- tools', before)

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

    def test_extended_union_and_fallback(self):
        ids = automatic.EXTENDED
        for paths, areas in (
            (["client/control/client.go"], ["control"]),
            (["client/osd/backfill.go"], ["osd", "recovery"]),
            (["internal/proto/mds/reconnect.go"], ["mds", "recovery"]),
            (["client/osd/old.go", "client/mds/new.go"], ["osd", "mds"]),
            (["integration/fixture/main.go"], ids),
            (["internal/session/shared.go"], ids),
            (["unknown"], ids),
            ([], ids),
        ):
            entries = [{"path": path, "status": status} for path, status in zip(paths, "DA")]
            result = automatic.extended(entries)
            self.assertEqual(set(result), {ids[k] for k in areas})
            self.assertTrue(all(result.values()))
        doc = dict(path="README.md", status="M", old_mode="100644", new_mode="100644")
        self.assertEqual(automatic.extended([doc]), {})
        self.assertEqual(len(automatic.extended([doc, {"path": "unknown"}])), 4)
        plan = automatic.build("extended", self.rows, tuple(ids.values()))
        self.assertEqual(plan["batch_ids"], [0])
        self.assertNotIn(automatic.BASELINE, ids.values())
        with self.assertRaises(ValueError):
            automatic.build("extended", self.rows, ("all",))
