"""Keep pull requests bound to the current target and isolate unrelated runs."""
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1] / "workflows"


class CheckEvents(unittest.TestCase):
    def test_reopen_repeats_collection_and_both_plans(self):
        for workflow in ("ci", "code", "structural-collect", "benchmark-collect"):
            source = (ROOT / (workflow + ".yml")).read_text()
            with self.subTest(workflow=workflow):
                self.assertIn("on:\n  pull_request:\n    types: [opened, synchronize, reopened]\n", source)
                if not workflow.endswith("-collect"):
                    self.assertIn("  changes:\n    uses: ./.github/workflows/change-plan.yml", source)

    def test_checks_run_even_if_change_planning_fails(self):
        for workflow, jobs in (("ci", ("basic", "fixture-static")),
                               ("code", ("lint", "tooling", "vulnerabilities"))):
            source = (ROOT / (workflow + ".yml")).read_text()
            for job in jobs:
                with self.subTest(job=job):
                    body = source.split("\n  " + job + ":\n", 1)[1].split("\n\n", 1)[0]
                    needs = "[changes, lint-source]" if job == "lint" else "changes"
                    self.assertIn("    needs: " + needs + "\n", body)
                    self.assertIn("    if: ${{ !cancelled() }}\n", body)
                    self.assertNotIn("needs.changes.outputs", body)

    def test_event_isolation_and_independent_manual_runs(self):
        source = (ROOT / "ci.yml").read_text()
        self.assertIn("concurrency:\n  group: basic-${{ github.event_name }}-"
                      "${{ github.event.pull_request.number || github.event_name == 'push' && github.ref || github.run_id }}",
                      source)
        self.assertIn("  cancel-in-progress: true", source)

    def test_no_edit_run_or_edit_queue(self):
        for workflow in ("ci", "code", "native-baseline", "native-arm64", "native-extended", "structural-collect", "benchmark-collect"):
            with self.subTest(workflow=workflow):
                source = (ROOT / (workflow + ".yml")).read_text()
                group = source.split("concurrency:\n  group: ", 1)[1].splitlines()[0]
                self.assertIn("github.event.pull_request.number", group)
                self.assertIn("types: [opened, synchronize, reopened]", source)
                self.assertNotIn("edited", source)
                self.assertNotIn("-edit-", group)
                self.assertIn("cancel-in-progress: true", source)

    def test_maintained_pushes_and_pr_checkout(self):
        for workflow in ("ci", "code"):
            source = (ROOT / (workflow + ".yml")).read_text()
            with self.subTest(workflow=workflow):
                self.assertIn("  push:\n    branches: [develop, main, 'support/*']\n", source)
                # Default checkout uses the event SHA. Only pruning uses the workflow revision.
                self.assertNotIn("ref:", source.split("  go-cache-prune:\n")[0])
        plan = (ROOT / "change-plan.yml").read_text()
        self.assertIn("github.event.pull_request.head.repo.full_name != github.repository", plan)
