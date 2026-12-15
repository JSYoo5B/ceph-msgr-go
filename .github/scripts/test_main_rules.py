"""The rollout compares policy, and requires PR-originated contexts."""
import ast
import copy
import json
import re
import unittest
from unittest.mock import patch

import main_rules
import scan_matrix


class MainRules(unittest.TestCase):
    def setUp(self):
        self.rules = json.loads(main_rules.DEFINITION.read_text())["rules"]

    def test_required_jobs(self):
        code = scan_matrix.WORKFLOW.read_text()
        lint = code.split("  lint:\n", 1)[1].split("  tooling:\n", 1)[0]
        self.assertNotIn("continue-on-error", lint)
        self.assertIn("name: Lint (${{ matrix.module }})", lint)
        self.assertIn('run: bash tools/check.sh lint "${{ matrix.module }}"', lint)
        self.assertIn("name: Vulnerabilities (${{ matrix.id }})", code)
        self.assertIn("name: Quality tooling tests", code)
        modules = ast.literal_eval(re.search(r"(?m)^        module: (\[.*\])$", lint)[1])
        expected = {"Build, lint and unit tests", "Fixture build and unit checks without a cluster", "Quality tooling tests"}
        expected.update({"Native baseline", "Required requested CI"})
        workflows = main_rules.DEFINITION.parents[1] / "workflows"
        self.assertIn("    name: Native baseline\n", (workflows / "native-baseline.yml").read_text())
        self.assertIn("context='Required requested CI'", (workflows / "requested-ci-gate.yml").read_text())
        expected.update("Lint (%s)" % m for m in modules)
        expected.update("Vulnerabilities (%s)" % r["id"] for r in scan_matrix.scans(code))
        self.assertEqual(main_rules.checks(self.rules), expected)
        pr = next(r for r in self.rules if r["type"] == "pull_request")
        self.assertEqual(pr["parameters"]["allowed_merge_methods"], ["merge"])

    def test_drift(self):
        live = copy.deepcopy(self.rules)
        for rule in live:
            rule["ruleset_id"] = 42
        statuses = next(r for r in live if r["type"] == "required_status_checks")["parameters"]["required_status_checks"]
        statuses.reverse()
        self.assertEqual(main_rules.normalized(live), main_rules.normalized(self.rules))
        statuses[0]["integration_id"] = 0
        self.assertNotEqual(main_rules.normalized(live), main_rules.normalized(self.rules))

    def test_delivery_ignores_dispatch_old_runs_and_other_pr(self):
        pr = {"number": 1, "base": {"ref": "main"}, "head": {"sha": "a"*40}}
        run = {"workflow_id": 8, "event": "pull_request", "head_sha": pr["head"]["sha"],
               "id": 10, "run_attempt": 1, "pull_requests": [pr]}
        runs = [run, dict(run, id=11), dict(run, id=12, event="workflow_dispatch"),
                dict(run, id=13, pull_requests=[dict(pr, number=2)])]
        with patch.object(main_rules, "pages", side_effect=[[{"workflow_runs": runs}], [{"jobs": [{"name": "quality"}]}]]) as pages:
            self.assertEqual(main_rules.missing(pr, {"quality", "lint"}), {"lint"})
            pages.assert_called_with("actions/runs/11/attempts/1/jobs?per_page=100")

    def test_native_job_and_requested_status_are_distinct(self):
        pr = {"number": 1, "base": {"ref": "main"}, "head": {"sha": "a"*40}}
        run = {"workflow_id": 8, "event": "pull_request", "head_sha": pr["head"]["sha"],
               "id": 10, "run_attempt": 1, "pull_requests": [pr],
               "path": ".github/workflows/native-baseline.yml"}
        baseline, requested = "Native baseline", "Required requested CI"
        status = {"context": requested, "creator": {"login": "github-actions[bot]"}, "state": "pending"}
        jobs = [{"jobs": [{"name": baseline}, {"name": requested}]}]
        for path, statuses, gaps in [
            (run["path"], [[], [status]], set()),
            (run["path"], [[dict(status, context=requested.upper())]], set()),
            (run["path"], [[]], {requested}),
            (run["path"], [[dict(status, creator={"login": "other"}), status]], {requested}),
            (run["path"], [[dict(status, context=requested.lower(), creator={"login": "other"})], [status]], {requested}),
            ("another.yml", [[status, dict(status, context=baseline)]], {baseline}),
        ]:
            with self.subTest(path=path, statuses=statuses):
                runs = [{"workflow_runs": [dict(run, path=path)]}]
                with patch.object(main_rules, "pages", side_effect=[runs, jobs, statuses]) as pages:
                    self.assertEqual(main_rules.missing(pr, {baseline, requested}), gaps)
                    pages.assert_called_with("commits/" + pr["head"]["sha"] + "/statuses?per_page=100")
