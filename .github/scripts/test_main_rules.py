"""The rollout compares policy, and requires PR-originated contexts."""
import ast
import copy
import io
import json
import re
import unittest
from unittest.mock import patch

import main_rules
import scan_matrix


class BranchPolicy(unittest.TestCase):
    registered = ["support/0.1"]

    def test_pr_paths(self):
        for base, head, repo, expected in (
            ("develop", "feature/topic", "fork/project", "development"),
            ("main", "develop", main_rules.REPOSITORY, "promotion"),
            ("support/0.1", "fix/backport", main_rules.REPOSITORY, "maintenance"),
        ):
            with self.subTest(base=base):
                self.assertEqual(main_rules.classify_pr(base, head, repo, self.registered), expected)

    def test_reject_ambiguous_or_unauthorized_pr(self):
        for base, head, repo in (
            ("main", "develop", "fork/ceph-msgr-go"),
            ("main", "develop", ""),
            ("main", "refs/heads/develop", main_rules.REPOSITORY),
            ("main", "feature", main_rules.REPOSITORY),
            ("main", "support/0.1", main_rules.REPOSITORY),
            ("support/0.2", "fix", main_rules.REPOSITORY),
            ("support/0.1", "develop", main_rules.REPOSITORY),
            ("develop", "release/0.2", main_rules.REPOSITORY),
            ("develop", "main", main_rules.REPOSITORY),
            ("develop", "bad..name", main_rules.REPOSITORY),
            ("release/0.2", "fix", main_rules.REPOSITORY),
        ):
            with self.subTest(base=base, head=head, repo=repo), self.assertRaises(ValueError):
                main_rules.classify_pr(base, head, repo, self.registered)

    def setUp(self):
        stable = dict(draft=False, prerelease=False, published_at="2026-12-22T00:00:00Z")
        self.releases = [
            dict(stable, tag_name="v0.1.10"),
            dict(stable, tag_name="v0.1.9"),
            dict(stable, tag_name="v0.2.0"),
            dict(stable, tag_name="v0.1.11", draft=True),
            dict(stable, tag_name="v0.1.12", prerelease=True),
            dict(stable, tag_name="v0.1.13-rc.1"),
        ]

    def test_patch_base_is_numeric_and_line_specific(self):
        for proposed in (None, "v0.1.10"):
            self.assertEqual(main_rules.patch_base("support/0.1", self.registered, self.releases,
                                                   patch_needed=True, proposed=proposed), "v0.1.10")
        for release in self.releases[1:]:
            tag = release["tag_name"]
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                main_rules.patch_base("support/0.1", self.registered, self.releases,
                                      patch_needed=True, proposed=tag)

    def test_patch_requires_explicit_need_registration_and_publication(self):
        for target, registered, needed, releases in (
            ("support/0.1", self.registered, False, self.releases),
            ("support/0.1", [], True, self.releases),
            ("support/0.01", ["support/0.01"], True, self.releases),
            ("support/1.0", ["support/1.0"], True, self.releases),
            ("support/0.1", self.registered, True, self.releases[2:]),
            ("support/0.1", self.registered, True, [dict(self.releases[0], published_at=None)]),
            ("support/0.1", self.registered, True, [{"tag_name": "v0.1.10"}]),
        ):
            with self.subTest(target=target, needed=needed), self.assertRaises(ValueError):
                main_rules.patch_base(target, registered, releases, patch_needed=needed)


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


class Delivery(unittest.TestCase):
    def setUp(self):
        self.pr = {"number": 1, "base": {"ref": "develop"}, "head": {"sha": "a"*40}}
        self.run = {"workflow_id": 8, "event": "pull_request", "head_sha": self.pr["head"]["sha"],
                    "id": 10, "run_attempt": 1, "pull_requests": [self.pr],
                    "path": ".github/workflows/code.yml"}
        self.job = {"id": 751, "name": "Quality tooling tests", "status": "completed", "conclusion": "success"}

    def test_latest_matching_pull_request_run_and_attempt(self):
        runs = [self.run, dict(self.run, id=141, run_attempt=3), dict(self.run, id=142, event="workflow_dispatch"),
                dict(self.run, id=143, pull_requests=[dict(self.pr, number=2)]),
                dict(self.run, id=144, pull_requests=[dict(self.pr, base={"ref": "other"})]),
                dict(self.run, id=145, head_sha="b"*40)]
        jobs = [{"jobs": []}, {"jobs": [self.job]}]
        with patch.object(main_rules, "pages", side_effect=[[{"workflow_runs": runs}], jobs]) as pages:
            evidence = main_rules.delivery(self.pr, {self.job["name"], "Lint (.)"})
            pages.assert_called_with("actions/runs/141/attempts/3/jobs?per_page=100")
        self.assertEqual(set(evidence), {self.job["name"]})
        for value in ("141", "3", "751", "success"):
            self.assertIn(value, evidence[self.job["name"]])

    def test_promotion_uses_the_push_that_checked_its_head(self):
        pr = dict(self.pr, base={"ref": "main"})
        pushed = dict(self.run, id=9, event="push", pull_requests=[])
        for runs, found in (([pushed], True), ([self.run], False), ([dict(pushed, head_sha="b"*40)], False)):
            with self.subTest(runs=runs), patch.object(main_rules, "pages", side_effect=[[{"workflow_runs": runs}], [{"jobs": [self.job]}]]):
                self.assertEqual(self.job["name"] in main_rules.delivery(pr, {self.job["name"]}), found)

    def test_each_job_must_come_from_its_own_workflow(self):
        expected = main_rules.checks(json.loads(main_rules.DEFINITION.read_text())["rules"]) - {"Required requested CI"}
        basic = {"Build, lint and unit tests", "Fixture build and unit checks without a cluster"}
        native = {"Native baseline"}
        jobs = [{"jobs": [dict(self.job, name=name, id=i, conclusion=None, status="in_progress")
                          for i, name in enumerate(sorted(expected), 100)]}]
        for workflow, names in [("ci", basic), ("code", expected - basic - native), ("native-baseline", native)]:
            with self.subTest(workflow=workflow):
                run = dict(self.run, path=f".github/workflows/{workflow}.yml")
                with patch.object(main_rules, "pages", side_effect=[[{"workflow_runs": [run]}], jobs]):
                    evidence = main_rules.delivery(self.pr, expected)
                self.assertEqual(set(evidence), names)
                for value in evidence.values():
                    self.assertIn("in_progress", value)

    def test_native_job_and_requested_status_are_distinct(self):
        baseline, requested = "Native baseline", "Required requested CI"
        status = {"id": 891, "context": requested, "creator": {"login": "github-actions[bot]"},
                  "state": "pending", "description": "Recording required CI"}
        success = dict(status, id=890, state="success", description="No requested CI is required")
        jobs = [{"jobs": [dict(self.job, name=baseline, conclusion="failure"), dict(self.job, name=requested, id=752)]}]
        run = dict(self.run, path=".github/workflows/native-baseline.yml")
        for statuses, latest in [
            ([[], [status, success]], status),
            ([[dict(success, context=requested.upper())]], success),
            ([[]], None),
            ([[dict(status, creator={"login": "other"}), success]], None),
            ([[dict(status, context=requested.lower(), creator={"login": "other"})], [success]], None),
        ]:
            with self.subTest(statuses=statuses):
                with patch.object(main_rules, "pages", side_effect=[[{"workflow_runs": [run]}], jobs, statuses]) as pages:
                    evidence = main_rules.delivery(self.pr, {baseline, requested})
                    pages.assert_called_with("commits/" + self.pr["head"]["sha"] + "/statuses?per_page=100")
                self.assertIn("failure", evidence[baseline])
                if latest:
                    self.assertIn(latest["state"], evidence[requested])
                    self.assertIn(str(latest["id"]), evidence[requested])
                else:
                    self.assertNotIn(requested, evidence)

    def test_unrelated_workflow_and_commit_status_cannot_supply_baseline(self):
        runs = [{"workflow_runs": [dict(self.run, path=".github/workflows/another.yml")]}]
        statuses = [[{"context": "Native baseline", "creator": {"login": "github-actions[bot]"}}]]
        with patch.object(main_rules, "pages", side_effect=[runs, statuses]):
            self.assertEqual(main_rules.delivery(self.pr, {"Native baseline", "Required requested CI"}), {})

    def test_ready_expects_the_checks_of_each_target(self):
        for base, baseline, candidate in (("develop", True, None), ("fix/other-topic", True, None),
                                          ("main", False, "main"), ("support/0.1", False, "support/0.1")):
            pr = dict(self.pr, base={"ref": base}, user={"login": "someone"})
            seen = []
            with self.subTest(base=base), patch("sys.argv", ["main_rules.py", "ready"]), \
                    patch.object(main_rules, "pages", return_value=[[pr]]), \
                    patch.object(main_rules, "delivery", side_effect=lambda pr, names: seen.append(names) or dict.fromkeys(names, "")), \
                    patch("sys.stdout", new_callable=io.StringIO):
                self.assertEqual(main_rules.main(), 0)
                self.assertEqual("Native baseline" in seen[0], baseline)
                self.assertEqual({name for name in seen[0] if name.startswith("Release candidate")},
                                 {f"Release candidate validated ({candidate})"} if candidate else set())

    def test_ready_reports_dependabot_delivery_separately_from_success(self):
        pr = dict(self.pr, user={"login": "dependabot[bot]"})
        evidence = {"Required requested CI": "status 891 pending Recording required CI"}
        for expected, code in [(set(evidence), 0), (set(evidence) | {"Native baseline"}, 1)]:
            with self.subTest(expected=expected), patch("sys.argv", ["main_rules.py", "ready"]), \
                    patch.object(main_rules, "pages", return_value=[[pr]]), \
                    patch.object(main_rules, "checks", return_value=expected), \
                    patch.object(main_rules, "delivery", return_value=evidence), \
                    patch("sys.stdout", new_callable=io.StringIO) as output:
                self.assertEqual(main_rules.main(), code)
                self.assertIn("Dependabot PR 1 " + pr["head"]["sha"], output.getvalue())
                self.assertIn("Required requested CI: status 891 pending", output.getvalue())
                self.assertIn("missing Native baseline" if code else "contexts present", output.getvalue())
