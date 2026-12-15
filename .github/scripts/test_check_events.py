"""Keep pull requests bound to the current target and isolate unrelated runs."""
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1] / "workflows"


class CheckEvents(unittest.TestCase):
    def test_retarget_repeats_collection_and_both_plans(self):
        for workflow in ("ci", "code", "structural-collect"):
            source = (ROOT / (workflow + ".yml")).read_text()
            with self.subTest(workflow=workflow):
                self.assertIn("on:\n  pull_request:\n    types: [opened, synchronize, reopened, edited]\n", source)
                if workflow != "structural-collect":
                    self.assertIn("  changes:\n    uses: ./.github/workflows/change-plan.yml", source)

    def test_event_isolation_and_independent_manual_runs(self):
        source = (ROOT / "ci.yml").read_text()
        self.assertIn("concurrency:\n  group: basic-${{ github.event_name }}-"
                      "${{ github.event.pull_request.number || github.event_name == 'push' && github.ref || github.run_id }}",
                      source)
        self.assertIn("  cancel-in-progress: true", source)
