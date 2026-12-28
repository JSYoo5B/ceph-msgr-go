import copy
import unittest
from unittest.mock import patch

import main_rules as rules


class BranchRules(unittest.TestCase):
    def test_targets_and_rollback(self):
        support = "support/0.1"
        desired = {t: rules.desired(t, [support]) for t in ("develop", "main", support)}
        before = {"main": rules.json.loads(rules.DEFINITION.read_text())}
        for target, model in desired.items():
            extra = rules.checks(model["rules"]) - rules.checks(before["main"]["rules"])
            self.assertEqual(extra, set() if target == "develop" else {f"Release candidate validated ({target})"})
            # The matrix contains the baseline row, so a release branch does not wait for it.
            missing = rules.checks(before["main"]["rules"]) - rules.checks(model["rules"])
            self.assertEqual(missing, set() if target == "develop" else {"Native baseline"})
            status = model["rules"][-1]["parameters"]
            self.assertEqual(status["strict_required_status_checks_policy"], target == support)
            self.assertEqual(model["rules"][:-1], before["main"]["rules"][:-1])
        self.assertTrue(rules.policy_diff(before, desired))
        self.assertTrue(rules.policy_diff(desired, before))
        live = copy.deepcopy(desired)
        live["main"]["id"] = 8
        live["main"]["rules"].reverse()
        self.assertFalse(rules.policy_diff(live, desired))
        for key, value in (("bypass_actors", [{"actor_id": 5}]), ("enforcement", "disabled")):
            with patch.dict(live["main"], {key: value}):
                self.assertTrue(rules.policy_diff(live, desired))
        contexts = live[support]["rules"][-1]["parameters"]["required_status_checks"]
        contexts[-1]["integration_id"] = 1
        self.assertTrue(rules.policy_diff(live, desired))
        contexts.pop()
        self.assertTrue(rules.policy_diff(live, desired))
        with self.assertRaises(ValueError):
            rules.desired("support/0.2", [support])

    def test_main_only_commits_need_no_backmerge(self):
        model = rules.desired("main", [])
        pr = dict(number=5, head=dict(ref="develop", repo=dict(full_name=rules.REPOSITORY)), merge_commit_sha="a"*40)
        candidate = "Release candidate validated (main)"
        self.assertEqual(rules.workflow(candidate), ".github/workflows/release.yml")
        for missing in (set(), {candidate}):
            with patch("main_rules.pages", side_effect=[[[pr]]]), patch(
                    "main_rules.delivery", side_effect=lambda pr, expected: dict.fromkeys(expected - missing)):
                if missing:
                    with self.assertRaisesRegex(ValueError, "missing producers"):
                        rules.verify_producers("main", model, [])
                else:
                    rules.verify_producers("main", model, [])
