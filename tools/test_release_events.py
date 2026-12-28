"""Exercise trusted automatic qualification without dispatching a live run."""
import json
import os
import re
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, call, patch

import candidate_check
import periodic
import release
from test_native_verdict import evaluate, truthy

BASE, HEAD, MERGE, CONTROLLER = (c * 40 for c in "abcd")
WORKFLOW = (release.planner.ROOT / release.WORKFLOW).read_text()
SIGNAL = (release.planner.ROOT / ".github/workflows/pr-target.yml").read_text()
GATE = (release.planner.ROOT / ".github/workflows/requested-ci-gate.yml").read_text()


class Events(unittest.TestCase):
    def setUp(self):
        repo = dict(full_name=release.REPOSITORY)
        self.pr = dict(number=8, state="open", mergeable=True, merge_commit_sha=MERGE,
                       head=dict(ref="develop", sha=HEAD, repo=repo),
                       base=dict(ref="main", sha=BASE, repo=repo))
        self.env = dict(GITHUB_REPOSITORY=release.REPOSITORY, GITHUB_RUN_ID="42",
                        GITHUB_WORKFLOW_SHA=MERGE, GITHUB_SHA=MERGE, GITHUB_REF="refs/heads/main",
                        QUALIFICATION_STAGE="full", QUALIFICATION_SUPPORT="support/0.1")

    def tip(self, sha=BASE):
        return dict(ref="refs/heads/" + self.pr["base"]["ref"], object=dict(type="commit", sha=sha))

    def signal(self, action, changes=None):
        number, head, base = self.pr["number"], self.pr["head"], self.pr["base"]
        github = dict(event=dict(number=number, action=action, changes=changes or {}), base_ref=base["ref"])
        title = re.sub(r"\$\{\{ (.*?) \}\}", lambda m: str(evaluate(m[1], dict(github=github))),
                       SIGNAL.split("run-name: ")[1].splitlines()[0])
        run = dict(id=17, event="pull_request", path=".github/workflows/pr-target.yml",
                   display_title=title, head_sha=head["sha"], head_branch=head["ref"],
                   repository=base["repo"], head_repository=head["repo"], pull_requests=[self.pr],
                   run_attempt=1)
        return dict(action="completed", workflow_run=run)

    def select(self, action="opened", parents=(BASE, HEAD)):
        get = Mock(return_value=dict(sha=MERGE, parents=[dict(sha=sha) for sha in parents]))
        selected = release.select_event("pull_request", dict(action=action, pull_request=self.pr), self.env, get)
        self.assertEqual(get.call_args_list, [call("git/commits/" + MERGE)])
        return selected

    def test_promotion_and_maintenance(self):
        for action in ("opened", "reopened", "synchronize"):
            event = self.select(action)
            self.assertEqual(event, dict(event="pull_request", controller=MERGE, run_id="42", pull=8, action=action, target="main",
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
        self.assertEqual(self.select()["target"], "support/0.1")
        self.env["QUALIFICATION_SUPPORT"] = ""
        with self.assertRaises(ValueError):
            self.select()

    def test_merged_target_tip_supersedes_stale_pr_metadata(self):
        event = self.select(parents=("e" * 40, HEAD))
        self.assertEqual((event["base"], event["head"], event["tested"]), ("e" * 40, HEAD, MERGE))
        # GitHub records the PR head, not the test merge, for the run and its jobs.
        self.assertEqual(release.run_head(event), HEAD)
        self.assertEqual(release.run_head(dict(event, event="push")), MERGE)

    def test_only_the_events_own_test_merge_is_a_candidate(self):
        for parents in ((HEAD, BASE), (BASE,), (BASE, HEAD, BASE), (BASE, CONTROLLER)):
            with self.subTest(parents=parents), self.assertRaisesRegex(ValueError, "parents"):
                self.select(parents=parents)
        for change in (dict(GITHUB_WORKFLOW_SHA=HEAD), dict(GITHUB_SHA=HEAD), dict(QUALIFICATION_STAGE="")):
            with self.subTest(change=change), patch.dict(self.env, change), self.assertRaises(ValueError):
                self.select()
        for action in ("edited", "closed", "labeled"):
            with self.subTest(action=action), self.assertRaisesRegex(ValueError, "unsupported event"):
                self.select(action)
        for path, value in (("head.ref", "topic"), ("base.ref", "develop")):
            owner, key = path.split(".")
            with self.subTest(path=path), patch.dict(self.pr[owner], {key: value}), self.assertRaises(ValueError):
                self.select()

    def test_overlapping_updates_and_unrelated_pr(self):
        # A new commit replaces the run of its PR and nothing else.
        group = re.search(r"(?m)^concurrency:\n  group: release-\$\{\{ (.*) \}\}\n  cancel-in-progress: true\n", WORKFLOW)[1]
        for payload, expected in ((dict(pull_request=dict(number=8)), 8), ({}, 42)):
            self.assertEqual(evaluate(group, dict(github=dict(event=payload, run_id=42))), expected)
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
        self.env.update(GITHUB_REF_PROTECTED="true", GITHUB_SHA=CONTROLLER, GITHUB_WORKFLOW_SHA=CONTROLLER)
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
        gate = GATE.split("    if: >-\n", 1)[1].split("    runs-on:", 1)[0].strip()
        for path in ("ci", "code", "native-baseline"):
            run = dict(path=f".github/workflows/{path}.yml", event="pull_request", display_title="text main 8")
            for action in ("requested", "completed"):
                github = dict(event_name="workflow_run", event=dict(action=action, workflow_run=run))
                self.assertEqual(truthy(evaluate(gate, dict(github=github))), action == "requested")
        for target, source, eligible in (("main", "develop", True), ("main", "topic", False),
                                         ("support/0.1", "topic", True), ("develop", "topic", False)):
            self.pr["base"]["ref"], self.pr["head"]["ref"] = target, source
            for stage in ("", "plan", "full"):
                for field in ("title", "body", "base", "opened", "reopened", "synchronize"):
                    edit = field in ("title", "body", "base")
                    event = self.signal("edited" if edit else field, {field: dict(ref={"from": "develop"})})
                    github = dict(event_name="workflow_run", event=event, repository=release.REPOSITORY)
                    self.assertEqual(truthy(evaluate(gate, dict(github=github))), field == "base")
                    event["workflow_run"]["event"] = "push"
                    self.assertFalse(truthy(evaluate(gate, dict(github=github))))
                if target == "develop":
                    continue  # The event's branch filter excludes it.
                github = dict(event_name="pull_request", base_ref=target, head_ref=source, repository=release.REPOSITORY,
                              event=dict(pull_request=self.pr))
                context = dict(github=github, vars=dict(QUALIFICATION_STAGE=stage))
                self.assertEqual(truthy(evaluate(condition, context)), eligible and bool(stage))
        self.pr["base"]["ref"], self.pr["head"]["ref"] = "main", "develop"
        self.env["QUALIFICATION_STAGE"] = "plan"
        self.assertEqual(self.select()["stage"], "plan")
        for mode in ("qualify", "rehearse", "replay"):
            payload = dict(inputs=dict(sha=HEAD, mode=mode))
            result = release.select_event("workflow_dispatch", payload, self.env, None)
            self.assertEqual((result["mode"], result["stage"], result["tested"]), (mode, "full", HEAD))

    def test_controllers_read_the_signal_name_only_on_completion(self):
        # GitHub creates the requested event before it evaluates the signal's
        # run name. That payload carries the PR title, which its author chooses.
        gate = GATE.split("    if: >-\n", 1)[1].split("    runs-on:", 1)[0].strip()
        retarget = self.signal("edited", dict(base=dict(ref={"from": "develop"})))
        for action, title, expected in (("completed", "edited main 8", True), ("requested", "edited main 8", False),
                                        ("requested", "ci: Rehearse evidence", False)):
            event = dict(action=action, workflow_run=dict(retarget["workflow_run"], display_title=title))
            github = dict(event_name="workflow_run", event=event)
            with self.subTest(action=action, title=title):
                self.assertEqual(truthy(evaluate(gate, dict(github=github))), expected)
        seen = set()
        for path in (release.planner.ROOT / ".github/workflows").glob("*.yml"):
            source = path.read_text(encoding="utf-8")
            if "workflow_run.display_title" in source and re.search(r"workflows: \[.*PR target", source):
                seen.add(path.stem)
                with self.subTest(path=path.name):
                    self.assertRegex(source, r"types: \[(requested, )?completed\]")
        self.assertEqual(seen, {"publication-trial", "requested-ci-gate"})

    def test_promotion_shows_its_matrix_and_one_required_check(self):
        self.assertIn("  pull_request:\n    branches: [main, 'support/0.*']\n    types: [opened, synchronize, reopened]\n", WORKFLOW)
        self.assertNotIn("workflow_run", WORKFLOW)
        summary = WORKFLOW.split("\n  summary:\n")[1]
        name = " ".join(summary.split("    name: >-\n")[1].split("    needs:")[0].split())[4:-3]
        condition = " ".join(summary.split("    if: >-\n")[1].split("    runs-on:")[0].split())
        event = self.select()
        for kind, result, stage, runs in (
                ("pull_request", "success", "full", True), ("pull_request", "success", "plan", True),
                # GitHub accepts a skipped required check, so this one must run and fail.
                ("pull_request", "skipped", "", True), ("pull_request", "failure", "", True),
                ("push", "success", "full", True), ("push", "success", "plan", False), ("push", "skipped", "", False)):
            context = dict(github=dict(event_name=kind, base_ref="main", run_attempt=2),
                           needs=dict(plan=dict(result=result, outputs=dict(stage=stage, mode="qualify", sha=MERGE))))
            with self.subTest(kind=kind, result=result, stage=stage):
                self.assertEqual(truthy(evaluate(condition, context)), runs)
                self.assertEqual(evaluate(name, context), candidate_check.context(event) if kind == "pull_request"
                                 else f"Qualification {MERGE} attempt 2")
        self.assertIn("types: [completed]", (release.planner.ROOT / ".github/workflows/publication-trial.yml").read_text())

    def test_run_name_identifies_the_candidate(self):
        name = " ".join(WORKFLOW.split("run-name: >-\n")[1].split("\non:")[0].split())
        github = dict(event_name="pull_request", base_ref="main", ref_protected=False, sha=MERGE,
                      event=dict(action="synchronize", number=8, pull_request=self.pr))
        title = re.sub(r"\$\{\{ (.*?) \}\}", lambda part: str(evaluate(
            part[1], dict(github=github, inputs={}, vars=dict(QUALIFICATION_STAGE="full")))), name)
        self.assertEqual(periodic.candidate_run(dict(event="pull_request", display_title=title)).groups(), ("main", "8", HEAD))

    def test_read_only_candidate_jobs_and_complete_plan(self):
        self.assertIn("types: [opened, reopened, synchronize, edited]", SIGNAL)
        self.assertIn("permissions: {}", SIGNAL)
        self.assertNotIn("uses:", SIGNAL)
        self.assertNotIn("pull_request_target", WORKFLOW)
        self.assertIn("github.event_name != 'pull_request' && needs.plan.outputs.mode", WORKFLOW)
        # The base of a promotion is the last release, whose tools do not fit this plan.
        native = release.planner.NATIVE_WORKFLOW.read_text()
        trusted = re.search(r"ref: \$\{\{ (.*) \}\}\n          path: \.trusted-native", native)[1]
        for retry, revision in ((True, MERGE), (False, BASE)):
            context = dict(github=dict(event_name="pull_request", workflow_sha=MERGE, event=dict(pull_request=self.pr)),
                           inputs=dict(release_retry=retry))
            self.assertEqual(evaluate(trusted, context), revision)
        for name in ("native-scenarios", "platform-checks"):
            source = (release.planner.ROOT / f".github/workflows/{name}.yml").read_text()
            candidates = re.findall(r"          ref: (.*)\n          allow-unsafe-pr-checkout: (.*)", source)
            self.assertTrue(candidates)
            ref = "inputs.ref"
            for revision, opt_in in candidates:
                self.assertEqual(revision, "${{ " + ref + " }}")
                self.assertEqual(opt_in, "${{ github.event_name == 'workflow_run' }}")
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
