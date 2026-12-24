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
        check = dict(name="Release candidate validated (main)", head_sha="a"*40,
                     app=dict(id=15368), external_id="2:5:" + "a"*64)
        for app in (15368, 0):
            check["app"]["id"] = app
            with patch("main_rules.pages", side_effect=[[[pr]], [dict(check_runs=[check])],
                       [dict(event="workflow_run", path=".github/workflows/release.yml")]]), patch(
                       "main_rules.delivery", side_effect=lambda pr, expected: dict.fromkeys(expected)):
                if app:
                    rules.verify_producers("main", model, [])
                else:
                    with self.assertRaises(ValueError):
                        rules.verify_producers("main", model, [])
