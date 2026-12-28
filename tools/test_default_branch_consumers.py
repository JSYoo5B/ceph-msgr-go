"""Check event revision selection across a default switch and rollback."""
from pathlib import Path
import re
import unittest

from test_workflow_toolchains import jobs

GITHUB = Path(__file__).resolve().parents[1] / ".github"


def workflow(name):
    return (GITHUB / "workflows" / (name + ".yml")).read_text()


class DefaultBranchTests(unittest.TestCase):
    def test_dependabot_tracks_the_repository_default(self):
        config = (GITHUB / "dependabot.yml").read_text()
        self.assertCountEqual(re.findall(r"package-ecosystem: (\S+)", config), ["gomod", "github-actions"])
        self.assertNotIn("target-branch:", config)

    def test_arm_schedule_plans_and_runs_the_event_commit(self):
        arm = workflow("native-baseline")
        self.assertEqual(arm.count("- cron:"), 1)
        self.assertIn("  schedule:\n    - cron:", arm)
        plan = dict(jobs(arm))["plan"]
        self.assertIn("actions/checkout@", plan)
        self.assertNotRegex(plan, r"(?m)^ +ref:")
        self.assertIn("if: github.event_name == 'pull_request'", plan)
        self.assertIn('test "$(git rev-parse HEAD)" = "$GITHUB_SHA"', plan)
        self.assertIn("ref: ${{ github.sha }}", dict(jobs(arm))["arm64"])

    def test_manual_probes_inherit_the_dispatch_commit(self):
        for name in ("patch-discovery", "diagnostics-proof"):
            with self.subTest(name=name):
                caller = workflow(name)
                self.assertIn("on:\n  workflow_dispatch:\n\npermissions:", caller)
                self.assertIn("uses: ./.github/workflows/native-scenarios.yml", caller)
                self.assertNotRegex(caller, r"(?m)^ +ref:")
        self.assertIn("actions/checkout@", dict(jobs(workflow("patch-discovery")))["plan"])
        native = workflow("native-scenarios")
        ref = re.search(r"(?m)^      ref:\n(?:        .*\n)+", native)[0]
        self.assertIn("default: ''", ref)
        self.assertIn("ref: ${{ github.event_name == 'pull_request' && !inputs.release_retry && github.event.pull_request.base.sha || github.workflow_sha }}", native)
        self.assertIn("ref: ${{ inputs.ref }}", native)
        self.assertIn('TESTED_SHA: ${{ inputs.ref || github.sha }}\n        run: test "$(git rev-parse HEAD)" = "$TESTED_SHA"', native)
