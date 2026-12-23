"""Exercise trusted automatic qualification without dispatching a live run."""
import copy
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, call, patch

import release
from test_native_verdict import evaluate, truthy

BASE, HEAD, MERGE, CONTROLLER = (c * 40 for c in "abcd")
WORKFLOW = (release.planner.ROOT / release.WORKFLOW).read_text()


class Events(unittest.TestCase):
    def setUp(self):
        repo = dict(full_name=release.REPOSITORY)
        self.pr = dict(number=8, state="open", mergeable=True, merge_commit_sha=MERGE,
                       head=dict(ref="develop", sha=HEAD, repo=repo),
                       base=dict(ref="main", sha=BASE, repo=repo))
        self.env = dict(GITHUB_REPOSITORY=release.REPOSITORY, GITHUB_RUN_ID="42",
                        GITHUB_WORKFLOW_SHA=CONTROLLER, GITHUB_REF="refs/heads/main",
                        QUALIFICATION_STAGE="full", QUALIFICATION_SUPPORT="support/0.1")

    def tip(self, sha=BASE):
        return dict(ref="refs/heads/" + self.pr["base"]["ref"], object=dict(type="commit", sha=sha))

    def select(self, action="opened", changes=None, current=None, tip=None):
        data = dict(number=self.pr["number"], pull_request=self.pr, action=action, changes=changes or {})
        get = Mock(side_effect=[current or self.pr, tip or self.tip()])
        selected = release.select_event("pull_request_target", data, self.env, get)
        self.assertEqual(get.call_args_list, [call("pulls/%d" % self.pr["number"]),
                                             call("git/ref/heads/" + self.pr["base"]["ref"])])
        return selected

    def test_promotion_and_maintenance(self):
        for action in ("opened", "reopened", "synchronize"):
            event = self.select(action)
            self.assertEqual(event, dict(event="pull_request_target", controller=CONTROLLER,
                                         run_id="42", pull=8, action=action, target="main",
                                         base=BASE, head=HEAD, tested=MERGE, mode="qualify", stage="full"))
            for parents in ([BASE, HEAD], [HEAD, BASE], [BASE], [CONTROLLER, HEAD]):
                with patch("subprocess.check_output", return_value=" ".join(parents)):
                    if parents == [BASE, HEAD]:
                        release.bind_execution(event, MERGE, "qualify")
                    else:
                        with self.assertRaises(ValueError):
                            release.bind_execution(event, MERGE, "qualify")
        self.pr["head"]["repo"] = dict(full_name="contributor/fork")
        with self.assertRaises(ValueError):
            self.select()
        self.pr["base"]["ref"] = "support/0.1"
        self.pr["head"]["ref"] = "fix/patch"
        changes = dict(base=dict(ref={"from": "develop"}))
        self.assertEqual(self.select("edited", changes)["target"], "support/0.1")
        self.env["QUALIFICATION_SUPPORT"] = ""
        with self.assertRaises(ValueError):
            self.select("edited", changes)

    @patch("release.time.sleep")
    def test_stale_webhook_and_computing_merge(self, sleep):
        stale = dict(self.pr, merge_commit_sha=HEAD, mergeable=None)
        for action in ("synchronize", "edited"):
            payload = dict(action=action, number=8, pull_request=stale,
                           changes=dict(base=dict(ref={"from": "develop"})))
            get = Mock(side_effect=[stale, self.pr, self.tip()])
            selected = release.select_event("pull_request_target", payload, self.env, get)
            self.assertEqual(selected["tested"], MERGE)
            self.assertEqual(get.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        for value, count in ((False, 1), (None, 5)):
            get = Mock(return_value=dict(stale, mergeable=value))
            with self.assertRaisesRegex(ValueError, "unavailable"):
                release.select_event("pull_request_target", payload, self.env, get)
            self.assertEqual(get.call_count, count)
        changed = dict(self.pr, head=dict(self.pr["head"], sha=BASE))
        with self.assertRaisesRegex(ValueError, "superseded"):
            release.select_event("pull_request_target", payload, self.env, Mock(side_effect=[stale, changed]))

    def test_branch_tip_supersedes_stale_pr_metadata_on_both_targets(self):
        tip = "e" * 40
        for target, source in (("main", "develop"), ("support/0.1", "fix/topic")):
            self.pr["base"]["ref"] = target
            self.pr["head"]["ref"] = source
            for action in ("opened", "reopened", "synchronize", "edited"):
                for live_base in (BASE, tip):
                    with self.subTest(target=target, action=action, live_base=live_base):
                        current = copy.deepcopy(self.pr)
                        current["base"]["sha"] = live_base
                        event = self.select(action, dict(base=dict(ref={"from": "other"})),
                                            current=current, tip=self.tip(tip))
                        self.assertEqual((event["base"], event["head"], event["tested"]), (tip, HEAD, MERGE))
                        with patch("subprocess.check_output", return_value=f"{tip} {HEAD}"):
                            release.bind_execution(event, MERGE, "qualify")
                        with patch("subprocess.check_output", return_value=f"{BASE} {HEAD}"):
                            with self.assertRaisesRegex(ValueError, "parents"):
                                release.bind_execution(event, MERGE, "qualify")

    def test_invalid_tip_and_target_movement_at_verdict(self):
        for response in (self.tip("0" * 40), self.tip("main"), dict(self.tip(), ref="refs/heads/other"),
                         dict(self.tip(), object=dict(type="tag", sha=BASE))):
            with self.assertRaises(ValueError):
                self.select(tip=response)
        first = self.select("synchronize")
        moved = self.select("synchronize", tip=self.tip("e" * 40))
        with tempfile.TemporaryDirectory() as temp:
            plan = Path(temp) / "plan.json"
            plan.write_text(json.dumps(dict(execution=first, sha=MERGE, mode="qualify")))
            with patch.dict(os.environ, RELEASE_EXECUTION=json.dumps(moved)), self.assertRaisesRegex(
                    ValueError, "obsolete"):
                release.verdict(SimpleNamespace(sha=MERGE, mode="qualify", run=42, plan=plan))

    def test_overlapping_updates_and_unrelated_pr(self):
        for path, value in (("head.sha", BASE), ("head.ref", "topic"), ("base.ref", "develop"),
                            ("state", "closed"), ("number", 9)):
            current = copy.deepcopy(self.pr)
            owner, _, key = path.rpartition(".")
            (current[owner] if owner else current)[key] = value
            with self.subTest(path=path), self.assertRaises(ValueError):
                self.select(current=current)
        self.assertNotIn("concurrency:", WORKFLOW)
        first = self.select()
        self.pr["number"] = 9
        second = self.select()
        self.assertNotEqual(first, second)
        with tempfile.TemporaryDirectory() as temp:
            plan = Path(temp) / "plan.json"
            plan.write_text(json.dumps(dict(execution=first, sha=MERGE, mode="qualify")))
            with patch.dict(os.environ, RELEASE_EXECUTION=json.dumps(second)), self.assertRaisesRegex(
                    ValueError, "obsolete"):
                release.verdict(SimpleNamespace(sha=MERGE, mode="qualify", run=42, plan=plan))

    def test_publication_uses_exact_protected_push(self):
        self.env.update(GITHUB_REF_PROTECTED="true", GITHUB_SHA=CONTROLLER)
        for target in ("main", "support/0.1"):
            self.env["GITHUB_REF"] = "refs/heads/" + target
            payload = dict(ref=self.env["GITHUB_REF"], before=BASE, after=CONTROLLER, deleted=False)
            event = release.select_event("push", payload, self.env, None)
            self.assertEqual((event["tested"], event["base"], event["target"]), (CONTROLLER, BASE, target))
            for change in (dict(after=HEAD), dict(deleted=True), dict(ref="refs/heads/develop")):
                with self.assertRaises(ValueError):
                    release.select_event("push", payload | change, self.env, None)
            for change in (dict(GITHUB_REF_PROTECTED="false"), dict(QUALIFICATION_STAGE=""),
                           dict(GITHUB_WORKFLOW_SHA=HEAD)):
                with self.assertRaises(ValueError):
                    release.select_event("push", payload, self.env | change, None)

    def test_stages_and_text_edits(self):
        condition = WORKFLOW.split("    if: >-\n", 1)[1].split("    permissions:", 1)[0].strip()
        event = dict(action="edited")
        github = dict(event_name="pull_request_target", event=event, base_ref="support/0.1")
        for stage in ("", "plan", "full"):
            for field in ("title", "body", "base"):
                event["changes"] = {field: dict(ref={"from": "develop"})}
                context = dict(github=github, vars=dict(QUALIFICATION_STAGE=stage))
                self.assertEqual(truthy(evaluate(condition, context)), field == "base" and bool(stage))
        for field in ("title", "body"):
            with self.assertRaises(ValueError):
                self.select("edited", {field: {"from": "previous"}})
        self.env["QUALIFICATION_STAGE"] = "plan"
        self.assertEqual(self.select()["stage"], "plan")
        for mode in ("qualify", "rehearse", "replay"):
            payload = dict(inputs=dict(sha=HEAD, mode=mode))
            result = release.select_event("workflow_dispatch", payload, self.env, None)
            self.assertEqual((result["mode"], result["stage"], result["tested"]), (mode, "full", HEAD))

    def test_read_only_candidate_jobs_and_complete_plan(self):
        self.assertNotIn("docs_only", WORKFLOW)
        self.assertIn("types: [opened, reopened, synchronize, edited]", WORKFLOW)
        self.assertIn("branches: [main, 'support/0.*']", WORKFLOW)
        self.assertNotIn("write", WORKFLOW.split("  summary:")[0].replace("overwrite", ""))
        self.assertNotIn("persist-credentials: true", WORKFLOW)
        for job in ("native", "platform"):
            body = WORKFLOW.split("  " + job + ":\n")[1].split("\n\n")[0]
            self.assertIn("cache-mode: read", body)
            self.assertIn("ref: ${{ needs.plan.outputs.sha }}", body)
            self.assertIn("needs.plan.outputs.stage == 'full'", body)
        self.assertNotIn("path: candidate", WORKFLOW.split("  summary:")[1])
        self.assertIn("RELEASE_EXECUTION: ${{ steps.current.outputs.execution }}", WORKFLOW)
        catalog = release.planner.load_catalog_document()
        event = self.select()
        plan = release.build(event["tested"], catalog, event["mode"])
        release.validate_scope(plan, catalog)
        self.assertEqual(set(plan["fixed"]), set(release.CHECKS))
