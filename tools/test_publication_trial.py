import unittest
from unittest.mock import Mock, call, patch

import publication_trial as trial
import test_release_events as events


class Trial(unittest.TestCase):
    def test_retarget_edit_push_and_changed_head(self):
        source = events.Events()
        source.setUp()
        source.pr["base"]["ref"] = trial.TARGET
        source.env.update(GITHUB_EVENT_NAME="workflow_run", GITHUB_RUN_ATTEMPT="1")
        head = source.pr["head"]["sha"]
        commit = dict(tree="e"*40, parents=[events.BASE, head])
        def get(path):
            if path.startswith("pulls/"):
                return source.pr
            if path.startswith("git/ref"):
                return source.tip()
            if "/pulls?" in path:
                return [dict(source.pr, merged_at="now", merge_commit_sha="f"*40)]
            return dict(workflow_runs=[dict(id=42, run_attempt=1, status="completed", conclusion="success",
                        display_title=f"Trial edited {trial.TARGET} 8 {head}", event="workflow_run",
                        head_sha=events.CONTROLLER, path=trial.WORKFLOW)])
        with patch("promotion.commit", return_value=commit):
            event = source.signal("edited", {"base": {"ref": {"from": "develop"}}})
            pending = dict(source.pr, mergeable=None, merge_commit_sha=None)
            with patch("release.time.sleep") as sleep:
                before = trial.route(source.env, event, Mock(side_effect=[pending, source.pr, source.tip()]))
                sleep.assert_called_once_with(1)
                sleep.reset_mock()
                with self.assertRaisesRegex(ValueError, "unavailable"):
                    trial.route(source.env, event, Mock(return_value=pending))
                self.assertEqual(sleep.call_args_list, [call(n) for n in (1, 2, 4, 8)])
                changed = dict(source.pr, head=dict(source.pr["head"], sha="1"*40))
                with self.assertRaisesRegex(ValueError, "superseded"):
                    trial.route(source.env, event, Mock(side_effect=[pending, changed]))
                with self.assertRaisesRegex(ValueError, "unavailable"):
                    trial.route(source.env, event, Mock(side_effect=[dict(source.pr, mergeable=False)]))
            self.assertEqual(before["tested"], events.MERGE)
            with self.assertRaises(ValueError):
                trial.route(source.env, source.signal("edited", {"title": {}}), get)
            with patch.dict(source.pr["head"], sha="1"*40), self.assertRaises(ValueError):
                trial.route(source.env, event, get)
            env = dict(source.env, GITHUB_EVENT_NAME="push", GITHUB_SHA="f"*40, GITHUB_REF_PROTECTED="true")
            push = trial.route(env, dict(ref="refs/heads/"+trial.TARGET, after="f"*40,
                                         before=events.BASE, deleted=False), get)
            data = dict(before, attempt=1, scope="bounded", cleanup="verified")
            self.assertTrue(trial.reuse(push, "bounded", get, lambda *args: [data]))
            for changes in (dict(scope="mismatch"), dict(cleanup="leaked"), dict(attempt=2), dict(tree="0"*40)):
                with self.assertRaises(ValueError):
                    trial.reuse(push, "bounded", get, lambda *args: [dict(data, **changes)])
            with self.assertRaises(ValueError):
                trial.reuse(push, "bounded", get, lambda *args: [])
